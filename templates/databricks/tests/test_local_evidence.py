"""Saved LOCAL evidence freshness only; no authenticity or integration claims."""
from pathlib import Path
import hashlib
import json
import shutil
import sys
import unittest
from uuid import uuid4
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from review_acceptance import verify_additional_local_evidence

class LocalEvidenceTest(unittest.TestCase):
    def setUp(self):
        workspace=Path(__file__).resolve().parents[3]
        self.root=workspace/'.cdc-review-tests'/uuid4().hex
        self.directory=self.root/'docs/review_evidence_20261214/example'
        self.directory.mkdir(parents=True)
        def cleanup():
            full=self.root.resolve()
            if not full.is_relative_to(workspace) or full==workspace:raise RuntimeError('unsafe cleanup')
            shutil.rmtree(full)
            if not any(self.root.parent.iterdir()):self.root.parent.rmdir()
        self.addCleanup(cleanup)
        (self.root/'source.py').write_text('SOURCE',encoding='utf8')
        self.spec=dict(path='example/result.json',cases=1,expected_report_scope='LOCAL_ONLY',expected_source_paths=['source.py'])
        self.report=dict(scope='LOCAL_ONLY',status='PASS',network_attempts=0,cases=[dict(id='example',status='PASS')],
                         source_sha256={'source.py':hashlib.sha256(b'SOURCE').hexdigest()})
    def verify(self):
        (self.directory/'result.json').write_text(json.dumps(self.report),encoding='utf8')
        return verify_additional_local_evidence(self.root,self.spec)
    def test_valid_content_is_explicitly_local_only(self):
        result=self.verify();self.assertEqual(result['status'],'PASS')
        self.assertIn('NOT_AUTHENTICATED_CLOUD',result['evidence_kind'])
    def test_stale_source_digest_blocks_local_evidence(self):
        (self.root/'source.py').write_text('CHANGED',encoding='utf8')
        with self.assertRaises(ValueError):self.verify()
    def test_false_or_failed_cases_do_not_prove_pass(self):
        for cases in [[],[dict(id='example',status='FAIL')]]:
            self.report['cases']=cases
            with self.subTest(cases=cases):
                with self.assertRaises(ValueError):self.verify()
    def test_network_attempts_or_boolean_zero_are_not_offline(self):
        for value in [1,False]:
            self.report['network_attempts']=value
            with self.subTest(value=value):
                with self.assertRaises(ValueError):self.verify()
    def test_scope_mismatch_and_empty_fingerprints_block(self):
        self.report['scope']='CLOUD_PASS'
        with self.assertRaises(ValueError):self.verify()
        self.report['scope']='LOCAL_ONLY';self.report['source_sha256']={}
        with self.assertRaises(ValueError):self.verify()
    def test_changed_fixture_is_detected(self):
        (self.directory/'fixture.parquet').write_bytes(b'CHANGED')
        self.report['fixture_sha256']={'fixture.parquet':hashlib.sha256(b'OLD').hexdigest()}
        with self.assertRaises(ValueError):self.verify()
    def test_partial_or_extra_source_coverage_is_rejected(self):
        (self.root/'second.py').write_bytes(b'SECOND')
        self.spec['expected_source_paths']=['source.py','second.py']
        with self.assertRaises(ValueError):self.verify()
        self.report['source_sha256']['second.py']=hashlib.sha256(b'SECOND').hexdigest()
        self.assertEqual(self.verify()['status'],'PASS')
        self.spec['expected_source_paths']=['source.py']
        with self.assertRaises(ValueError):self.verify()
    def test_required_source_inventory_missing_or_malformed_is_rejected(self):
        for expected in (None,[],{},'source.py',['source.py','source.py'],['../outside.py'],['/absolute.py'],[None],[' source.py']):
            self.spec['expected_source_paths']=expected
            with self.subTest(expected=expected),self.assertRaises(ValueError):self.verify()
        self.spec.pop('expected_source_paths')
        with self.assertRaises(ValueError):self.verify()

    def test_path_escape_is_rejected_before_read(self):
        self.spec['path']='../../outside.json'
        with self.assertRaises(ValueError):self.verify()
