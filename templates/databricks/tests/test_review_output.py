"""Review CLI output isolation; local files only, not authenticated acceptance."""
from contextlib import redirect_stdout, redirect_stderr
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import shutil
import sys
import unittest
from unittest.mock import patch
from uuid import uuid4
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import review_acceptance as review

class ReviewOutputTest(unittest.TestCase):
    def setUp(self):
        self.workspace = Path(__file__).resolve().parents[3]
        self.root = self.workspace / '.cdc-review-tests' / uuid4().hex
        self.evidence = self.root / 'docs/review_evidence_20261214'
        self.evidence.mkdir(parents=True)
        self.addCleanup(self.cleanup)
        self.registry_path = self.evidence / 'template_review_registry.json'
        self.registry = dict(rounds_completed=81, findings=[], additional_local_evidence=[],
                             required_gates=[dict(id='G'+str(n),status='PENDING',evidence=None) for n in range(1,11)])
        self.save_registry()
        self.source = self.root / 'templates/databricks/source.py'
        self.source.parent.mkdir(parents=True)
        self.source.write_bytes(b'x = 1\n')
        kafka=self.root/'templates/kafka-connector/kafka2s3-${instance_name}-${schema}.json'
        kafka.parent.mkdir(parents=True);kafka.write_bytes(b'{}\n')
        self.output = self.evidence / 'round81_template_review_local_result.json'
    def cleanup(self):
        full=self.root.resolve()
        if not full.is_relative_to(self.workspace) or full==self.workspace:raise RuntimeError('unsafe fixture cleanup')
        shutil.rmtree(full)
        if not any(self.root.parent.iterdir()):self.root.parent.rmdir()
    def save_registry(self):
        self.registry_path.write_text(json.dumps(self.registry)+'\n',encoding='utf-8')
    def suite(self):
        class ActualPass(unittest.TestCase):
            def test_ok(self):self.assertEqual(1,1)
        return unittest.TestSuite([ActualPass('test_ok')])
    def run_cli(self, output=True):
        self.stdout=io.StringIO()
        argv=['review_acceptance']+(['--output',str(self.output)] if output else [])
        with patch.object(review,'ROOT',self.root),patch.object(review,'REGISTRY',self.registry_path), \
             patch.object(sys,'argv',argv),patch.object(unittest.defaultTestLoader,'discover',return_value=self.suite()) as discovery, \
             redirect_stdout(self.stdout),redirect_stderr(io.StringIO()):
            self.discovery=discovery
            return review.main()
    def reject(self,target,raw=b'preserve original bytes'):
        target.parent.mkdir(parents=True,exist_ok=True)
        if not target.exists():target.write_bytes(raw)
        before=target.read_bytes()
        self.output=target
        with self.assertRaises(SystemExit):self.run_cli()
        self.discovery.assert_not_called()
        self.assertEqual(target.read_bytes(),before)
    def test_current_round_report_runs_actual_test_and_matches_fresh_sources(self):
        self.assertEqual(self.run_cli(),2)
        report=json.loads(self.output.read_text(encoding='utf-8'))
        self.assertEqual(report['tests_run'],1);self.assertEqual(report['local_status'],'PASS')
        self.assertEqual(report['status'],'NOT_ACCEPTED');self.assertEqual(report['rounds_completed'],81)
        self.assertEqual(report['source_sha256']['templates/databricks/source.py'],sha256(self.source.read_bytes()).hexdigest())
        self.assertEqual(self.source.read_bytes(),b'x = 1\n')
    def test_no_output_runs_without_writing_report(self):
        self.assertEqual(self.run_cli(output=False),2)
        self.assertFalse(self.output.exists());self.assertIn('NOT_ACCEPTED',self.stdout.getvalue())
    def test_template_and_scheme_document_outputs_rejected_before_discovery(self):
        for name in ['templates/databricks/source.py','templates/airflow/dag.py','templates/dbt/databricks_cdc/models/a.sql','docs/proposal.md']:
            with self.subTest(name=name):self.reject(self.root/name)
    def test_registry_output_rejected_without_changing_declarations(self):
        self.reject(self.registry_path)
    def test_dependency_report_and_fixture_outputs_rejected(self):
        for name in ['dependency/result.json','dependency/compile_a/manifest.json']:
            with self.subTest(name=name):self.reject(self.evidence/name)
    def test_historical_report_and_snapshot_outputs_rejected(self):
        for name in ['round80_template_review_local_result.json','round80_dependency_reports/index.json','round80_evidence_notes.md']:
            with self.subTest(name=name):self.reject(self.evidence/name)
    def test_future_or_alternate_current_output_is_not_a_new_checkpoint(self):
        for name in ['round82_template_review_local_result.json','round81_final_static_result.json','custom.json']:
            with self.subTest(name=name):self.reject(self.evidence/name)
    def test_outside_workspace_output_rejected_before_tests_or_write(self):
        outside=self.root.parent/(uuid4().hex+'.json');self.output=outside
        with self.assertRaises(SystemExit):self.run_cli()
        self.discovery.assert_not_called();self.assertFalse(outside.exists())
    def test_invalid_round_rejected_before_discovery_or_write(self):
        for value in [True,False,0,-1,'81',None]:
            self.registry['rounds_completed']=value;self.save_registry()
            with self.subTest(value=value),self.assertRaises(SystemExit):self.run_cli()
            self.discovery.assert_not_called();self.assertFalse(self.output.exists())
    def test_atomic_report_replace_does_not_mutate_real_hardlinked_source(self):
        os.link(self.source,self.output)
        self.assertTrue(self.source.samefile(self.output))
        self.assertEqual(self.run_cli(),2)
        self.assertEqual(self.source.read_bytes(),b'x = 1\n')
        self.assertFalse(self.source.samefile(self.output))
        self.assertEqual(json.loads(self.output.read_text(encoding='utf-8'))['local_status'],'PASS')
    def test_failed_atomic_replace_preserves_report_and_cleans_temporary_file(self):
        self.output.write_bytes(b'previous current report');before=set(self.evidence.iterdir())
        with patch.object(Path,'replace',side_effect=OSError('synthetic local atomic replace failure')):
            with self.assertRaises(OSError):self.run_cli()
        self.assertEqual(self.output.read_bytes(),b'previous current report')
        self.assertEqual(set(self.evidence.iterdir()),before)
    def test_duplicate_registry_json_rejected_before_discovery_or_output(self):
        raw=self.registry_path.read_text(encoding='utf-8').replace('"rounds_completed": 81','"rounds_completed": 80, "rounds_completed": 81')
        self.registry_path.write_text(raw,encoding='utf-8')
        with self.assertRaises(SystemExit):self.run_cli()
        self.discovery.assert_not_called();self.assertFalse(self.output.exists())
    def test_symlink_flag_for_current_output_rejected_before_discovery(self):
        # Synthetic recognition path; no claim of OS symlink or race verification.
        self.output.write_bytes(b'preserve output')
        original=Path.is_symlink
        with patch.object(Path,'is_symlink',lambda p:True if p==self.output else original(p)):
            with self.assertRaises(SystemExit):self.run_cli()
        self.discovery.assert_not_called();self.assertEqual(self.output.read_bytes(),b'preserve output')
    def test_current_output_directory_is_rejected_without_running_tests(self):
        self.output.mkdir()
        with self.assertRaises(SystemExit):self.run_cli()
        self.discovery.assert_not_called();self.assertTrue(self.output.is_dir())

if __name__=='__main__':unittest.main()
