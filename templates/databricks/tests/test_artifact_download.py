"""Synthetic HTTP/archive integration: no live OAuth, Cloud or publication proof."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
from io import BytesIO
from urllib.error import HTTPError
from pathlib import Path
import gzip
import json
import stat
import sys
import tarfile
import tempfile
import unittest
import zipfile
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from job_workflow_candidate.artifact_download import (
    ArtifactPolicy, artifact_request, download_archive, unpack_artifacts, retrieve_task_artifacts)
from overseas_cdc.contracts import ContractError
from overseas_cdc.databricks_rest import DatabricksRestClient
from overseas_cdc.remote_jobs import canonical
from test_job_workflow import fixture, completed_fixture


def zipped(files):
    buffer = BytesIO()
    with zipfile.ZipFile(buffer, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
        for name, data in files:
            archive.writestr(name, data)
    return buffer.getvalue()


def tarred(files):
    buffer = BytesIO()
    with tarfile.open(fileobj=buffer, mode='w:gz') as archive:
        for name, data in files:
            info = tarfile.TarInfo(name); info.size = len(data)
            archive.addfile(info, BytesIO(data))
    return buffer.getvalue()


class Response:
    def __init__(self, data, status=200, length=None, close_error=False):
        self.data = BytesIO(data); self.status = status
        self.length = len(data) if length is None else length
        self.closed = False; self.close_error = close_error
    def getcode(self): return self.status
    def getheader(self, name, default=None):
        return str(self.length) if name.lower() == 'content-length' else default
    def getheaders(self): return [('Content-Length', str(self.length))]
    def read(self, size): return self.data.read(size)
    def close(self):
        self.closed = True
        if self.close_error: raise RuntimeError('secret-close')


class ArtifactDownloadTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.policy = ArtifactPolicy((('https://artifacts.example.test', '/approved/'),),
                                     ('x-artifact-key',), 'zip', self.root)
        self.release = fixture(); self.binding, self.remote, self.pairs = completed_fixture(self.release)
        self.task = self.remote['tasks'][1]; self.task_id = self.task['run_id']
        self.metadata = dict(run_id=self.task_id, job_id=self.binding.job_id, job_run_id=100,
                             attempt_number=0, original_attempt_run_id=self.task_id,
                             state=deepcopy(self.task['state']))
        self.output = dict(metadata=self.metadata, dbt_output=dict(
            artifacts_link='https://artifacts.example.test/approved/dbt.zip?signature=CAPABILITY_SECRET',
            artifacts_headers={'X-Artifact-Key': 'HEADER_SECRET'}))
        self.calls = []; self.downloads = []; self.observations = 0
        self.archive = zipped(list(zip(('target/manifest.json', 'target/run_results.json'),
                                     self.pairs[self.task['task_key']])))
        self.response = None

    def api(self, method, path, payload):
        self.calls.append((method, path, deepcopy(payload)))
        if path == '/api/2.2/jobs/get': return dict(job_id=self.binding.job_id, settings=self.release.settings())
        if path.endswith('/runs/get'):
            self.observations += 1; return deepcopy(self.remote)
        if path.endswith('/get-output'): return deepcopy(self.output)
        raise AssertionError('unexpected HTTP operation')

    def client(self):
        return DatabricksRestClient(host=self.release.databricks_host,
            workspace_id=self.release.workspace_id, job_id=self.release.job_id,
            settings_digest=sha256(canonical(self.release.settings()).encode()).hexdigest(),
            authenticate=lambda: (_ for _ in ()).throw(AssertionError('workspace OAuth forwarded')),
            transport=self.api)

    def download(self, request):
        self.downloads.append(request)
        self.response = Response(self.archive); return self.response

    def retrieve(self, **overrides):
        values = dict(client=self.client(), release=self.release, binding=self.binding,
                      parent_run_id=100, task_run_id=self.task_id, policy=self.policy,
                      transport=self.download)
        values.update(overrides); return retrieve_task_artifacts(**values)

    def receipts(self):
        return [json.loads(p.read_text(encoding='utf-8')) for p in self.root.glob('*/receipt.json')]

    def test_successful_original_task_download_and_private_retention(self):
        result = self.retrieve()
        self.assertEqual(result['status'], 'CONTENT_VERIFIED_NOT_PUBLISHED')
        attempt = Path(result['retention_directory'])
        self.assertEqual((attempt/'artifacts.archive').read_bytes(), self.archive)
        self.assertEqual((attempt/'manifest.json').read_bytes(), self.pairs[self.task['task_key']][0])
        self.assertEqual(self.observations, 2); self.assertTrue(self.response.closed)
        self.assertEqual([c[2] for c in self.calls if c[1].endswith('get-output')], [{'run_id': self.task_id}])
        self.assertTrue(all(method == 'GET' for method, _, _ in self.calls))

    def test_presigned_headers_not_workspace_oauth_and_no_capability_retention(self):
        result = self.retrieve(); request = self.downloads[0]
        self.assertEqual(request.get_header('X-artifact-key'), 'HEADER_SECRET')
        self.assertIsNone(request.get_header('Authorization'))
        text = (Path(result['retention_directory'])/'receipt.json').read_text(encoding='utf-8')
        for secret in ('CAPABILITY_SECRET', 'HEADER_SECRET', 'artifacts.example.test'):
            self.assertNotIn(secret, text); self.assertNotIn(secret, str(result))

    def test_repeated_retrieval_uses_fresh_attempt_and_output_lookup(self):
        a = self.retrieve(); b = self.retrieve()
        self.assertNotEqual(a['retention_directory'], b['retention_directory'])
        self.assertEqual(len([c for c in self.calls if c[1].endswith('get-output')]), 2)

    def test_tar_gzip_explicit_format_without_filesystem_extraction(self):
        pair = self.pairs[self.task['task_key']]
        archive = tarred([('target/manifest.json', pair[0]), ('target/run_results.json', pair[1])])
        self.assertEqual(unpack_artifacts(archive, 'tar.gz'), pair)
        with self.assertRaises(ContractError): unpack_artifacts(archive, 'zip')

    def test_fixed_policy_rejects_unapproved_url_path_and_endpoint(self):
        urls = ['http://artifacts.example.test/approved/dbt.zip',
            'https://artifacts.example.test.evil/approved/dbt.zip',
            'https://artifacts.example.test/approved-other/dbt.zip',
            'https://artifacts.example.test/approved/%2e%2e/dbt.zip',
            'https://artifacts.example.test/approved/../dbt.zip',
            'https://artifacts.example.test:443/approved/dbt.zip',
            'https://user:password@artifacts.example.test/approved/dbt.zip',
            'https://127.0.0.1/approved/dbt.zip',
            'https://artifacts.example.test/approved/dbt.zip#fragment',
            'https://artifacts.example.test/approved//dbt.zip']
        for url in urls:
            with self.subTest(url=url), self.assertRaises(ContractError):
                output = deepcopy(self.output); output['dbt_output']['artifacts_link'] = url
                artifact_request(output, self.policy)

    def test_header_injection_credentials_and_case_duplicates_rejected(self):
        for headers in [{'Authorization': 'secret'}, {'Cookie': 'secret'}, {'Host': 'evil'},
            {'X-Artifact-Key': 'x\r\nAuthorization: secret'}, {'Unknown': 'x'},
            {'X-Artifact-Key': 'x', 'x-artifact-key': 'y'}, {'X-Artifact-Key': None}]:
            with self.subTest(headers=list(headers)), self.assertRaises(ContractError):
                output = deepcopy(self.output); output['dbt_output']['artifacts_headers'] = headers
                artifact_request(output, self.policy)

    def test_policy_requires_explicit_archive_existing_root_and_safe_headers(self):
        for values in [dict(archive_format='auto'), dict(retention_root=self.root/'missing'),
                       dict(allowed_headers=('host',)), dict(endpoints=())]:
            with self.subTest(values=values), self.assertRaises(ContractError): replace(self.policy, **values)

    def test_parent_schema_unknown_or_boolean_task_ids_fail_before_output(self):
        for task in [100, 101, 999, True, 2**63]:
            with self.subTest(task=task), self.assertRaises(ContractError): self.retrieve(task_run_id=task)
        self.assertFalse(any(path.endswith('get-output') for _, path, _ in self.calls))
        self.assertFalse(self.downloads)

    def test_foreign_binding_fails_before_network(self):
        with self.assertRaises(ContractError):
            self.retrieve(binding=replace(self.binding, release_digest='a'*64))
        self.assertFalse(self.calls)

    def test_nonterminal_original_workflow_has_no_download(self):
        self.remote['state'] = dict(life_cycle_state='RUNNING')
        with self.assertRaises(ContractError): self.retrieve()
        self.assertFalse(self.downloads)

    def test_output_metadata_identity_retry_parent_and_missing_fields_rejected(self):
        original = deepcopy(self.metadata)
        for key, value in [('run_id', 100), ('job_run_id', 99), ('attempt_number', True),
                           ('original_attempt_run_id', 1), ('job_id', 999), ('run_id', None)]:
            self.output['metadata'] = dict(original, **{key: value})
            with self.subTest(key=key), self.assertRaises(ContractError): self.retrieve()
        self.assertFalse(self.downloads)
        self.assertTrue(all(r['status']=='RETRIEVAL_FAILED_NOT_PUBLISHED' for r in self.receipts()))

    def test_output_state_repair_and_pagination_drift_rejected(self):
        for changes in [dict(state=dict(life_cycle_state='TERMINATED', result_state='FAILED')),
                        dict(repair_history=[{}]), dict(has_more=True), dict(next_page_token='next')]:
            self.output['metadata'] = dict(self.metadata, **changes)
            with self.subTest(changes=changes), self.assertRaises(ContractError): self.retrieve()
        self.assertFalse(self.downloads)

    def test_http_status_partial_and_cleanup_failure_are_not_success(self):
        for response in [Response(b'x', status=403), Response(b'x', length=10),
                         Response(b'x', close_error=True)]:
            with self.subTest(status=response.status), self.assertRaises(ContractError):
                download_archive(artifact_request(self.output, self.policy), transport=lambda _:response)
            self.assertTrue(response.closed)

    def test_download_backend_error_is_redacted_and_retained(self):
        def failed(_): raise RuntimeError('CAPABILITY_SECRET HEADER_SECRET')
        with self.assertRaises(ContractError) as caught: self.retrieve(transport=failed)
        self.assertNotIn('CAPABILITY_SECRET', str(caught.exception))
        self.assertEqual(self.receipts()[0]['status'], 'RETRIEVAL_FAILED_NOT_PUBLISHED')

    def test_unsafe_archive_paths_duplicates_and_missing_pair_rejected(self):
        m, r = self.pairs[self.task['task_key']]
        variants = [[('../manifest.json', m), ('run_results.json', r)],
                    [('/manifest.json', m), ('run_results.json', r)],
                    [('x/manifest.json', m), ('y/manifest.json', m), ('run_results.json', r)],
                    [('manifest.json', m)], [('a/manifest.json', m), ('b/run_results.json', r)], [('target/./manifest.json', m), ('run_results.json', r)],
                    [('manifest.json', m), ('manifest.json', m), ('run_results.json', r)]]
        for files in variants:
            with self.subTest(names=[n for n, _ in files]), self.assertRaises(ContractError):
                unpack_artifacts(zipped(files), 'zip')

    def test_zip_symlink_and_tar_link_are_never_extracted(self):
        buffer = BytesIO()
        with zipfile.ZipFile(buffer, 'w') as archive:
            info = zipfile.ZipInfo('manifest.json'); info.external_attr = (stat.S_IFLNK | 0o777) << 16
            archive.writestr(info, b'target')
        with self.assertRaises(ContractError): unpack_artifacts(buffer.getvalue(), 'zip')
        buffer = BytesIO()
        with tarfile.open(fileobj=buffer, mode='w:gz') as archive:
            info = tarfile.TarInfo('manifest.json'); info.type = tarfile.SYMTYPE; info.linkname = '../secret'
            archive.addfile(info)
        with self.assertRaises(ContractError): unpack_artifacts(buffer.getvalue(), 'tar.gz')

    def test_invalid_archive_retains_original_bytes_without_publication(self):
        self.archive = b'not an archive'
        with self.assertRaises(ContractError): self.retrieve()
        attempt = next(self.root.iterdir())
        self.assertEqual((attempt/'artifacts.archive').read_bytes(), self.archive)
        self.assertEqual(self.receipts()[0]['status'], 'RETRIEVAL_FAILED_NOT_PUBLISHED')
        self.assertFalse((attempt/'manifest.json').exists())

    def test_failed_dbt_content_retained_even_on_successful_parent(self):
        manifest, result = self.pairs[self.task['task_key']]
        result = json.loads(result); result['results'][0]['status'] = 'error'
        self.archive = zipped([('manifest.json', manifest), ('run_results.json', canonical(result).encode())])
        with self.assertRaises(ContractError): self.retrieve()
        attempt = next(self.root.iterdir()); self.assertTrue((attempt/'run_results.json').is_file())
        self.assertEqual(self.receipts()[0]['status'], 'RETRIEVAL_FAILED_NOT_PUBLISHED')

    def test_failed_workflow_diagnostics_are_never_successful_build_or_publish(self):
        # Last warehouse task failure is consistent with all successful predecessors.
        self.task = self.remote['tasks'][-1]; self.task_id = self.task['run_id']
        self.task['state']['result_state'] = 'FAILED'; self.remote['state']['result_state'] = 'FAILED'
        self.output['metadata'] = dict(run_id=self.task_id, job_id=self.binding.job_id, job_run_id=100,
            original_attempt_run_id=self.task_id, attempt_number=0, state=deepcopy(self.task['state']))
        self.archive = zipped(list(zip(('manifest.json','run_results.json'), self.pairs[self.task['task_key']])))
        result = self.retrieve()
        self.assertEqual(result['status'], 'FAILED_WORKFLOW_DIAGNOSTICS_ONLY')
        self.assertNotIn('build_content', result)

    def test_parent_drift_after_download_retains_bytes_and_fails(self):
        api = self.api
        def drift(method, path, payload):
            result = api(method, path, payload)
            if path.endswith('/runs/get') and self.observations == 2:
                result['run_name'] = 'changed'
            return result
        client = self.client(); client.transport = drift
        with self.assertRaises(ContractError): self.retrieve(client=client)
        self.assertTrue(next(self.root.iterdir()).joinpath('manifest.json').exists())
        self.assertEqual(self.receipts()[0]['status'], 'RETRIEVAL_FAILED_NOT_PUBLISHED')

    def test_expanded_archive_member_limit_rejected(self):
        from unittest.mock import patch
        with patch('job_workflow_candidate.artifact_download.MAX_MEMBER', 10):
            with self.assertRaises(ContractError): unpack_artifacts(b'x'*11, 'zip')
        with patch('job_workflow_candidate.artifact_download.MAX_MEMBERS', 1):
            with self.assertRaises(ContractError): unpack_artifacts(self.archive, 'zip')


    def test_http_error_body_closed_and_primary_redacted(self):
        body = BytesIO(b'CAPABILITY_SECRET')
        error = HTTPError('https://artifacts.example.test/?CAPABILITY_SECRET', 403,
                          'CAPABILITY_SECRET', {}, body)
        def failed(_): raise error
        with self.assertRaises(ContractError) as caught:
            download_archive(artifact_request(self.output, self.policy), transport=failed)
        self.assertTrue(body.closed); self.assertNotIn('CAPABILITY_SECRET', str(caught.exception))

    def test_malformed_endpoint_policy_is_contract_failure(self):
        for endpoints in [([],), (('https://artifacts.example.test', None),),
                          (('https://artifacts.example.test',),)]:
            with self.subTest(endpoints=endpoints), self.assertRaises(ContractError):
                replace(self.policy, endpoints=endpoints)

    def test_task_interruption_preserved_with_partial_retention(self):
        interruption = KeyboardInterrupt('task interrupted')
        def stopped(_): raise interruption
        with self.assertRaises(KeyboardInterrupt) as caught:
            self.retrieve(transport=stopped)
        self.assertIs(caught.exception, interruption)
        self.assertEqual(self.receipts()[0]['status'], 'RETRIEVAL_FAILED_NOT_PUBLISHED')

    def test_unexpected_http_content_encoding_is_refused(self):
        response = Response(b'x')
        original = response.getheader
        response.getheader = lambda k, d=None: 'gzip' if k.lower()=='content-encoding' else original(k,d)
        with self.assertRaises(ContractError):
            download_archive(artifact_request(self.output, self.policy), transport=lambda _:response)
        self.assertTrue(response.closed)


    def test_independently_allowed_artifact_authorization_is_not_workspace_auth(self):
        self.output['dbt_output']['artifacts_headers'] = {'Authorization':'Bearer ARTIFACT_ONLY_SECRET'}
        policy = replace(self.policy, allowed_headers=('authorization',))
        result = self.retrieve(policy=policy)
        self.assertEqual(self.downloads[0].get_header('Authorization'), 'Bearer ARTIFACT_ONLY_SECRET')
        self.assertNotIn('ARTIFACT_ONLY_SECRET', str(result))

    def test_successful_workflow_contradictory_output_error_is_refused(self):
        self.output['error'] = 'CAPABILITY_SECRET'
        with self.assertRaises(ContractError): self.retrieve()
        self.assertFalse(self.downloads)
        self.assertNotIn('CAPABILITY_SECRET', str(self.receipts()))


if __name__ == '__main__': unittest.main()
