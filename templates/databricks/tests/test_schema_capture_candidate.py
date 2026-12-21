"""Synthetic pinned capture ordering/content; no S3/MySQL/Cloud authority."""
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timezone
from hashlib import sha256
import io
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError, strict_json
from overseas_cdc.readiness import DirectorySnapshot
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.schema_evolve import Snapshot
from overseas_cdc import schema_capture_candidate as subject
import test_cloud_schedule as schedule
from test_schema_capture import CaptureDb
from test_overseas_cdc import source


class SyntheticIsolation(subject.SchemaCaptureIsolation):
    def __init__(self, log):
        self.log = log
    @contextmanager
    def hold(self, **kw):
        self.log.append(('enter', kw))
        try:
            yield
        finally:
            self.log.append(('exit', None))


class SyntheticS3:
    def __init__(self, log):
        self.log = log
        self.bodies = {}
        self.streams = []
        self.etag_override = None
        self.error = None
    def get_object(self, **kw):
        self.log.append(('get', kw))
        if self.error:
            raise self.error
        raw = self.bodies[kw['Key']]
        stream = io.BytesIO(raw)
        self.streams.append(stream)
        return dict(ETag=self.etag_override or 'object-etag', ContentLength=len(raw), Body=stream)


class PinnedSchemaCaptureCandidateTest(unittest.TestCase):
    def setUp(self):
        self.log = []
        self.request = schedule.request()
        self.config = schedule.input_config()
        self.specs = (schedule.DirectorySpec('b', 'data/a', 'business'),
                      schedule.DirectorySpec('b', 'schema/a', 'schema'))
        self.targets = ('c.s.cur', 'c.s.ods')
        self.s3 = SyntheticS3(self.log)
        row = deepcopy(source())
        row['evolved_table_comment'] = 'previous'
        row['evolved_columns_json'] = deepcopy(row['columns_json'])
        self.db = CaptureDb(row)
        self.snapshots = {}
        self.readiness = b''
        self.isolation = SyntheticIsolation(self.log)
        self.candidate = subject.PinnedSchemaCaptureCandidate(
            self.request.deployment_digest, self.request.dag_id, self.request.timezone,
            self.config, self.specs, 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', self.targets,
            self.s3, self.db, self.isolation)
        self.configure([])
        self.inspect_patch = patch.object(subject, 'inspect_directory', side_effect=self.inspect)
        self.recheck_patch = patch.object(subject, 'recheck_directory', side_effect=self.recheck)
        self.ingest_patch = patch.object(subject, 'ingest_events', side_effect=self.ingest)
        self.inspect_patch.start(); self.recheck_patch.start(); self.ingest_patch.start()
        self.addCleanup(self.inspect_patch.stop); self.addCleanup(self.recheck_patch.stop)
        self.addCleanup(self.ingest_patch.stop)
        self.ingested = []
    def event(self, ts=None, table='t'):
        return canonical(dict(source=dict(name='cdc.a', db='b', file='mysql-bin.000010', pos=30),
                              ts_ms=ts if ts is not None else int(datetime(2026,12,13,9,tzinfo=timezone.utc).timestamp()*1000),
                              databaseName='b', ddl='ALTER TABLE t ADD value VARCHAR(40)',
                              tableChanges=[dict(id='b.'+table, type='ALTER', table=dict(
                                  columns=deepcopy(self.db.row['columns_json']),
                                  primaryKeyColumnNames=['id'], comment='fixed A'))])).encode()
    def configure(self, bodies, req=None):
        self.request = req or self.request
        self.s3.bodies = {}
        receipts = []
        for row in schedule.input_receipts(self.request):
            objects = []
            if row['kind'] == 'schema':
                for n, raw in enumerate(bodies):
                    key = row['prefix'] + str(n) + '.json'
                    self.s3.bodies[key] = raw
                    objects.append((key, len(raw), 'object-etag'))
            marker = deepcopy(row['marker'])
            marker.update(file_count=len(objects), total_bytes=sum(o[1] for o in objects))
            snapshot = DirectorySnapshot(row['bucket'], row['prefix'], marker,
                                         ('done-etag', None, canonical(marker).encode()), tuple(objects))
            self.snapshots[row['prefix']] = snapshot
            receipts.append(dict(kind=row['kind'], **snapshot.summary(), objects=snapshot.objects))
        self.readiness = canonical(dict(directories=receipts)).encode()
    def inspect(self, s3, bucket, prefix, h, tz, extension):
        self.log.append(('inspect', prefix))
        return self.snapshots[prefix]
    def recheck(self, s3, snapshot, extension):
        self.log.append(('recheck', snapshot.prefix))
    def ingest(self, connection, events):
        self.log.append(('ingest', len(events)))
        self.ingested = deepcopy(events)
    def run_capture(self, **kw):
        return self.candidate.capture(request=kw.get('request', self.request),
                                      config_bytes=kw.get('config_bytes', self.config),
                                      readiness_bytes=kw.get('readiness_bytes', self.readiness))
    def no_mutation(self):
        self.assertNotIn('ingest', [x[0] for x in self.log])
        self.assertEqual(self.db.commits, 0)
    def test_empty_schema_requires_existing_baseline_not_empty_success(self):
        self.db.row = None
        with self.assertRaises(ContractError): self.run_capture()
        self.assertEqual(self.db.rollbacks, 1)
    def test_valid_empty_capture_has_every_table_no_publish_or_delta(self):
        result = strict_json(self.run_capture())
        self.assertEqual(result['tables'][0]['source_table'], 't')
        self.assertEqual(self.db.commits, 1)
        self.assertFalse(hasattr(self.candidate, 'capture_and_publish'))
        self.assertEqual(self.log[-1][0], 'exit')
    def test_valid_object_uses_ifmatch_complete_read_and_closes(self):
        self.configure([self.event()])
        result = strict_json(self.run_capture())
        self.assertEqual(result['request']['hour'], self.request.hour)
        self.assertEqual(len(self.ingested), 1)
        call = next(v for k,v in self.log if k == 'get')
        self.assertEqual(call['IfMatch'], 'object-etag')
        self.assertTrue(all(s.closed for s in self.s3.streams))
    def test_all_objects_parsed_before_first_metadata_mutation(self):
        self.configure([self.event(), self.event()])
        self.run_capture()
        kinds = [k for k,v in self.log]
        self.assertLess(max(i for i,k in enumerate(kinds) if k == 'get'), kinds.index('ingest'))
        self.assertEqual(kinds.count('recheck'), 4)
    def test_bad_later_object_has_no_prior_ingestion(self):
        self.configure([self.event(), b'{invalid'])
        with self.assertRaises(ContractError): self.run_capture()
        self.no_mutation()
        self.assertEqual(self.log[-1][0], 'exit')
    def test_raw_out_of_hour_even_foreign_database_is_rejected(self):
        value = json.loads(self.event(ts=0))
        value['databaseName'] = 'foreign'; value['tableChanges'][0]['id'] = 'foreign.t'
        self.configure([canonical(value).encode()])
        with self.assertRaises(ContractError): self.run_capture()
        self.no_mutation()
    def test_schema_hour_is_independent_not_assumed_equal_business_hour(self):
        req = replace(self.request, schema_hour='2026121308')
        ts = int(datetime(2026,12,13,8,tzinfo=timezone.utc).timestamp()*1000)
        self.configure([self.event(ts=ts)], req)
        result = strict_json(self.run_capture())
        self.assertNotEqual(result['request']['hour'], result['request']['schema_hour'])
    def test_unconfigured_source_rejected_before_metadata_mutation(self):
        self.configure([self.event(table='other')])
        with self.assertRaises(ContractError): self.run_capture()
        self.no_mutation()
    def test_replaced_object_rejected_and_stream_closed(self):
        self.configure([self.event()]); self.s3.etag_override = 'changed'
        with self.assertRaises(ContractError): self.run_capture()
        self.no_mutation(); self.assertTrue(self.s3.streams[0].closed)
    def test_get_failure_redacted_no_unconditional_retry(self):
        self.configure([self.event()]); self.s3.error = RuntimeError('secret-url')
        with self.assertRaises(ContractError) as caught: self.run_capture()
        self.assertNotIn('secret-url', str(caught.exception))
        self.assertEqual(sum(k=='get' for k,v in self.log), 1); self.no_mutation()
    def test_changed_live_receipt_rejected_before_object_reads(self):
        self.configure([self.event()])
        prefix = self.specs[1].root + '/hr=' + self.request.schema_hour + '/'
        self.snapshots[prefix] = replace(self.snapshots[prefix], marker_identity=('changed', None, b'{}'))
        with self.assertRaises(ContractError): self.run_capture()
        self.no_mutation(); self.assertNotIn('get', [k for k,v in self.log])
    def test_changed_directory_before_ingestion_rejected(self):
        self.configure([self.event()])
        with patch.object(subject, 'recheck_directory', side_effect=ContractError('changed')):
            with self.assertRaises(ContractError): self.run_capture()
        self.no_mutation()
    def test_changed_directory_after_commit_is_failure_not_rollback_claim(self):
        with patch.object(subject, 'recheck_directory', side_effect=[None, None, ContractError('changed')]):
            with self.assertRaises(ContractError): self.run_capture()
        self.assertEqual(self.db.commits, 1)
    def test_ingestion_failure_has_no_capture_or_success(self):
        with patch.object(subject, 'ingest_events', side_effect=ContractError('unsafe audit committed')):
            with self.assertRaises(ContractError): self.run_capture()
        self.assertEqual(self.db.commits, 0)
    def test_interruption_propagates_no_capture_or_success(self):
        with patch.object(subject, 'ingest_events', side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt): self.run_capture()
        self.assertEqual(self.db.commits, 0); self.assertEqual(self.log[-1][0], 'exit')
    def test_cross_deployment_dag_timezone_and_duck_request_preio_rejected(self):
        for req in (replace(self.request, deployment_digest='b'*64),
                    replace(self.request, dag_id='other'), replace(self.request, timezone='Asia/Shanghai'), object()):
            with self.subTest(req=req), self.assertRaises(ContractError): self.run_capture(request=req)
        self.assertEqual(self.log, [])
    def test_config_changed_or_mutable_preio_rejected(self):
        for raw in (b'{}', bytearray(self.config)):
            with self.subTest(raw=type(raw)), self.assertRaises(ContractError): self.run_capture(config_bytes=raw)
        self.assertEqual(self.log, [])
    def test_receipt_tamper_rejected_before_isolation_or_io(self):
        value = strict_json(self.readiness); value['directories'][1]['prefix'] = 'foreign/hr=2026121309/'
        with self.assertRaises(ContractError): self.run_capture(readiness_bytes=canonical(value).encode())
        self.assertEqual(self.log, [])
    def test_batch_bytes_rejected_before_isolation_or_get(self):
        self.configure([self.event()])
        with patch.object(subject, 'MAX_SCHEMA_BATCH_BYTES', 1):
            with self.assertRaises(ContractError): self.run_capture()
        self.assertEqual(self.log, [])
    def test_batch_events_rejected_before_metadata_mutation(self):
        self.configure([self.event(), self.event()])
        with patch.object(subject, 'MAX_SCHEMA_BATCH_EVENTS', 1):
            with self.assertRaises(ContractError): self.run_capture()
        self.no_mutation()
    def test_missing_typed_isolation_rejected_no_default(self):
        with self.assertRaises(ContractError): replace(self.candidate, isolation=object())
        self.assertEqual(self.log, [])
    def test_no_percall_target_spec_metastore_or_isolation_overrides(self):
        for key in ('target_tables','directories','metastore_id','isolation'):
            with self.subTest(key=key), self.assertRaises(TypeError):
                self.candidate.capture(request=self.request, config_bytes=self.config,
                                       readiness_bytes=self.readiness, **{key:object()})
        self.assertEqual(self.log, [])

    def test_suppressing_isolation_cannot_convert_failure_to_none_success(self):
        class Suppressing(subject.SchemaCaptureIsolation):
            @contextmanager
            def hold(self, **kw):
                try: yield
                except BaseException: pass
        candidate = replace(self.candidate, isolation=Suppressing())
        for error in (ContractError('primary'), KeyboardInterrupt()):
            with self.subTest(error=type(error)), patch.object(subject, 'ingest_events', side_effect=error):
                with self.assertRaises(type(error)) as caught:
                    candidate.capture(request=self.request, config_bytes=self.config, readiness_bytes=self.readiness)
                self.assertIs(caught.exception, error)
    def test_cleanup_error_does_not_mask_primary_interruption(self):
        class BrokenExit(subject.SchemaCaptureIsolation):
            @contextmanager
            def hold(self, **kw):
                try: yield
                finally: raise RuntimeError('cleanup-secret')
        candidate = replace(self.candidate, isolation=BrokenExit())
        error = KeyboardInterrupt()
        with patch.object(subject, 'ingest_events', side_effect=error):
            with self.assertRaises(KeyboardInterrupt) as caught:
                candidate.capture(request=self.request, config_bytes=self.config, readiness_bytes=self.readiness)
            self.assertIs(caught.exception, error)
    def test_isolation_exit_failure_after_capture_never_returns_success(self):
        class BrokenExit(subject.SchemaCaptureIsolation):
            @contextmanager
            def hold(self, **kw):
                yield
                raise ContractError('lost isolation')
        candidate = replace(self.candidate, isolation=BrokenExit())
        with self.assertRaises(ContractError):
            candidate.capture(request=self.request, config_bytes=self.config, readiness_bytes=self.readiness)
        self.assertEqual(self.db.commits, 1)
    def test_every_source_capture_required_partial_prior_commits_not_atomic(self):
        config = strict_json(self.config)
        config['tables'].append(dict(source_table='u', ods_table='c.s.ods_u', dwd_table='c.s.cur_u'))
        raw = canonical(config).encode()
        candidate = replace(self.candidate, config_bytes=raw,
                            target_tables=('c.s.cur','c.s.cur_u','c.s.ods','c.s.ods_u'))
        with self.assertRaises(ContractError):
            candidate.capture(request=self.request, config_bytes=raw, readiness_bytes=self.readiness)
        self.assertEqual(self.db.commits, 1); self.assertEqual(self.db.rollbacks, 1)
    def test_immutable_canonical_constructor_content_required(self):
        for kw in (dict(config_bytes=bytearray(self.config)), dict(directories=list(self.specs)),
                   dict(target_tables=tuple(reversed(self.targets))),
                   dict(metastore_id='AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA')):
            with self.subTest(kw=kw), self.assertRaises(ContractError): replace(self.candidate, **kw)
        self.assertEqual(self.log, [])
    def test_default_cloud_services_and_schema_entry_remain_unwired(self):
        from overseas_cdc import cloud_runtime
        import inspect
        text = inspect.getsource(cloud_runtime.services)
        self.assertIn('not implemented', text)
        path = Path(__file__).resolve().parents[1] / 'job_workflow_candidate/schema_entry.py'
        self.assertIn('UNWIRED', path.read_text(encoding='utf-8'))


if __name__ == '__main__': unittest.main()
