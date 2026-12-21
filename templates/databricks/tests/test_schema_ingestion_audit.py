"""Latest updated_at follows accepted source changes, not publication/retry.

SQL-shape/synthetic metadata tests; not MySQL timestamp or Cloud proof.
"""
from copy import deepcopy
from datetime import timedelta
from pathlib import Path
import json
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_ingestion import ingest_events,parse_records
import test_overseas_cdc as fixtures
from test_schema_ingestion_snapshot import IngestionDb


class RevisionAuditDb(IngestionDb):
    def execute(self,sql,params=()):
        previous=deepcopy(self.latest)
        super().execute(sql,params)
        if sql.startswith('UPDATE cdc_schema_latest'):
            self.latest=previous
            if 'version=version+1' in sql:
                self.latest.update(version=previous['version']+1,event_ts=params[0],table_comment=params[1],
                    primary_keys=json.loads(params[2]),columns_json=json.loads(params[3]),source_file=params[4],source_pos=params[5])
            else:self.latest.update(event_ts=params[0],source_file=params[1],source_pos=params[2])
            if 'updated_at=UTC_TIMESTAMP(3)' in sql:self.latest['updated_at']='accepted-source-time'


class SchemaIngestionAuditTest(unittest.TestCase):
    def scenario(self,changed=False):
        base=parse_records(json.dumps(fixtures.IngestionTest().event()).encode(),'schema/a.json','a','b')[0]
        latest=dict(base,version=7,evolved_version=6,evolved_table_comment='verified',evolved_primary_keys=['id'],
            evolved_columns_json=deepcopy(base['columns_json']),target_columns_json=[{'column_name':'id','target_type':'BIGINT'}],updated_at='initial-source-time')
        event=deepcopy(base);event.update(event_id='new-event',source_pos=2,event_ts=base['event_ts']+timedelta(seconds=1))
        if changed:event['columns_json'].append({'name':'value','typeName':'VARCHAR','length':40})
        return RevisionAuditDb(latest),event,deepcopy(latest)
    def test_new_structural_snapshot_updates_latest_audit_time(self):
        db,event,_=self.scenario(True);ingest_events(db,[event])
        self.assertEqual(db.latest['updated_at'],'accepted-source-time');self.assertEqual(db.latest['version'],8)
    def test_coordinate_only_snapshot_updates_latest_audit_time(self):
        db,event,_=self.scenario(False);ingest_events(db,[event])
        self.assertEqual(db.latest['updated_at'],'accepted-source-time');self.assertEqual(db.latest['version'],7)
    def test_both_generated_updates_set_utc_millisecond_audit(self):
        for changed in (True,False):
            with self.subTest(changed=changed):
                db,event,_=self.scenario(changed);ingest_events(db,[event])
                updates=[sql for sql,_ in db.sql if sql.startswith('UPDATE cdc_schema_latest')]
                self.assertEqual(len(updates),1);self.assertIn('updated_at=UTC_TIMESTAMP(3)',updates[0])
    def test_retry_same_coordinate_does_not_refresh_latest_audit(self):
        db,event,_=self.scenario(True);ingest_events(db,[event]);before=deepcopy(db.latest)
        updates=[q for q,_ in db.sql if q.startswith('UPDATE cdc_schema_latest')]
        ingest_events(db,[event]);self.assertEqual(db.latest,before)
        self.assertEqual([q for q,_ in db.sql if q.startswith('UPDATE cdc_schema_latest')],updates)
    def test_older_source_coordinate_keeps_audit_and_revision(self):
        db,event,before=self.scenario(True);event['source_pos']=0
        ingest_events(db,[event]);self.assertEqual(db.latest,before)
        self.assertFalse(any(q.startswith('UPDATE cdc_schema_latest') for q,_ in db.sql))
        self.assertIn(event['event_id'],db.history)
    def test_same_coordinate_conflict_rolls_back_without_audit_update(self):
        db,event,before=self.scenario(True);event['source_pos']=1
        with self.assertRaises(ContractError):ingest_events(db,[event])
        self.assertEqual(db.latest,before);self.assertEqual(db.history,{})
        self.assertEqual(db.rollbacks,1);self.assertEqual(db.commits,0)
    def test_accepted_source_never_overwrites_consumed_snapshot_or_target(self):
        for changed in (True,False):
            with self.subTest(changed=changed):
                db,event,before=self.scenario(changed);ingest_events(db,[event])
                for field in ('evolved_version','evolved_table_comment','evolved_primary_keys','evolved_columns_json','target_columns_json'):
                    self.assertEqual(db.latest[field],before[field])
    def test_same_snapshot_coordinate_advance_does_not_create_revision(self):
        db,event,before=self.scenario(False);ingest_events(db,[event])
        self.assertEqual(db.latest['version'],before['version'])
        self.assertEqual(db.latest['source_pos'],2);self.assertEqual(db.latest['event_ts'],event['event_ts'])
        self.assertIn(event['event_id'],db.history)


if __name__=='__main__':unittest.main()
