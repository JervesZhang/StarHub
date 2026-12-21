"""Static CLI fixture reports are local saved-content tests, not authentication."""
from contextlib import redirect_stdout, redirect_stderr
from copy import deepcopy
from hashlib import sha256
import io
import json
from pathlib import Path
import sys
import shutil
from uuid import uuid4
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import validate_static
from review_acceptance import review_source_paths, verify_additional_local_evidence


DOC_NAMES = ['海外CDC-方案与模板多轮审核验收.md', '海外CDC-Airflow3-Cloud采购与实施基线.md',
             '海外CDC-Airflow3-Databricks-官方文档复核-20261214.md', 'MySQL CDC 海外 S3 Airflow dbt Databricks 实现方案.md']


class StaticCheckpointTest(unittest.TestCase):
    def setUp(self):
        workspace = Path(__file__).resolve().parents[3]
        self.root = workspace / '.cdc-review-tests' / uuid4().hex
        def cleanup():
            full = self.root.resolve()
            if not full.is_relative_to(workspace) or full == workspace:
                raise RuntimeError('unsafe fixture cleanup')
            shutil.rmtree(full)
            if not any(self.root.parent.iterdir()):
                self.root.parent.rmdir()
        self.addCleanup(cleanup)
        self.evidence = self.root / 'docs/review_evidence_20261214'
        self.evidence.mkdir(parents=True)
        for name in ['templates/airflow/dag.py', 'templates/databricks/source.py',
                     'templates/dbt/databricks_cdc/models/a.sql',
                     'templates/kafka-connector/kafka2s3-${instance_name}-${schema}.json']:
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text('x = 1\n' if path.suffix == '.py' else '{}\n', encoding='utf-8')
        for name in DOC_NAMES:
            (self.root / 'docs' / name).write_text('local fixture\n', encoding='utf-8')
        self.spec = dict(path='dependency/result.json', cases=1, expected_report_scope='LOCAL_ONLY',
                         expected_source_paths=['templates/databricks/source.py'])
        self.dependency = dict(scope='LOCAL_ONLY', status='PASS', network_attempts=0,
                               cases=[dict(id='case1', status='PASS')],
                               source_sha256={'templates/databricks/source.py': sha256((self.root / 'templates/databricks/source.py').read_bytes()).hexdigest()})
        self.registry = dict(rounds_completed=79,
                             findings=[dict(id='R1', status='CLOSED_LOCAL', regression='fixture.Test.test_ok')],
                             required_gates=[dict(id='G' + str(n), status='PENDING', evidence=None) for n in range(1, 11)],
                             additional_local_evidence=[self.spec])
        self.save_dependency()
        self.save_registry()
        self.report = dict(rounds_completed=79, status='NOT_ACCEPTED', local_status='PASS', tests_run=1,
                           failures=0, errors=0, skipped=0, expected_failures=0, unexpected_successes=0,
                           test_outcomes=[dict(test='fixture.Test.test_ok', outcome='PASS')],
                           regression_evidence=[dict(id='R1', regression='fixture.Test.test_ok', outcome='PASS', additional_regressions=[])],
                           additional_local_evidence=[verify_additional_local_evidence(self.root, self.spec)])
        self.report_path = self.evidence / 'round79_template_review_local_result.json'
        self.output = self.evidence / 'static_result.json'
        self.save_report()

    def write(self, path, value):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')

    def save_dependency(self):
        self.write(self.evidence / self.spec['path'], self.dependency)

    def save_registry(self):
        self.write(self.evidence / 'template_review_registry.json', self.registry)

    def save_report(self, path=None):
        self.report['source_sha256'] = {p.relative_to(self.root).as_posix(): sha256(p.read_bytes()).hexdigest()
                                       for p in review_source_paths(self.root)}
        self.write(path or self.report_path, self.report)
        # Before-fix reproductions supply a same-content legacy file to isolate
        # false PASS paths; fixed default must still select only the current round.
        self.write(self.evidence / 'template_review_local_result.json', self.report)

    def run_cli(self, *extra):
        with patch.object(validate_static, 'ROOT', self.root), patch.object(sys, 'argv', ['validate_static', '--output', str(self.output), *map(str, extra)]), \
             patch.object(validate_static.subprocess, 'run', return_value=type('GitResult', (), dict(returncode=0))()), \
             redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            exit_code = validate_static.main()
        return exit_code, json.loads(self.output.read_text(encoding='utf-8'))

    def assert_failed(self, *extra):
        exit_code, result = self.run_cli(*extra)
        self.assertEqual(exit_code, 1)
        self.assertEqual(result['status'], 'FAIL')
        self.assertTrue(result['errors'] or result.get('report_issues') or result['stale_sources'])
        return result

    def test_default_uses_current_registry_round_not_legacy_or_future_report(self):
        self.write(self.evidence / 'template_review_local_result.json', {'status': 'FAIL'})
        self.write(self.evidence / 'round999_template_review_local_result.json', {'status': 'FAIL'})
        exit_code, result = self.run_cli()
        self.assertEqual(exit_code, 0)
        self.assertEqual(result['status'], 'PASS')
        self.assertEqual(result['report_path'], self.report_path.relative_to(self.root).as_posix())
        self.assertEqual(result['report_sha256'], sha256(self.report_path.read_bytes()).hexdigest())
        self.assertEqual(len(result['additional_local_evidence']), 1)

    def test_explicit_current_report_is_supported_without_legacy_overwrite(self):
        alternate = self.evidence / 'explicit.json'
        self.save_report(alternate)
        (self.evidence / 'template_review_local_result.json').unlink()
        self.report_path.unlink()
        exit_code, result = self.run_cli('--report', alternate)
        self.assertEqual(exit_code, 0)
        self.assertEqual(result['report_path'], alternate.relative_to(self.root).as_posix())
        self.assertFalse((self.evidence / 'template_review_local_result.json').exists())

    def test_missing_current_report_does_not_fallback_to_legacy(self):
        self.save_report(self.evidence / 'template_review_local_result.json')
        self.report_path.unlink()
        self.assert_failed()

    def test_old_round_mismatch_rejected_even_with_current_source_hashes(self):
        self.report['rounds_completed'] = 78
        self.save_report()
        self.assert_failed()

    def test_changed_dependency_fixture_refused_even_when_primary_sources_match(self):
        fixture = self.evidence / 'dependency/fixture.parquet'
        fixture.write_bytes(b'old fixture')
        self.dependency['fixture_sha256'] = {'fixture.parquet': sha256(fixture.read_bytes()).hexdigest()}
        self.save_dependency()
        self.report['additional_local_evidence'] = [verify_additional_local_evidence(self.root, self.spec)]
        self.save_report()
        fixture.write_bytes(b'changed fixture')
        self.assert_failed()

    def test_new_dependency_report_requires_primary_report_digest_refresh(self):
        self.dependency['executed_at'] = 'changed local execution identity'
        self.save_dependency()
        self.assert_failed()
        self.report['additional_local_evidence'] = [verify_additional_local_evidence(self.root, self.spec)]
        self.save_report()
        self.assertEqual(self.run_cli()[0], 0)

    def test_missing_duplicate_and_extra_dependency_summary_cannot_pass(self):
        original = deepcopy(self.report)
        for values in ([], original['additional_local_evidence'] * 2,
                       original['additional_local_evidence'] + [dict(path='unknown', status='PASS')]):
            self.report = deepcopy(original)
            self.report['additional_local_evidence'] = values
            self.save_report()
            with self.subTest(values=values):
                self.assert_failed()

    def test_failed_or_network_dependency_cannot_be_hidden_by_saved_pass(self):
        original = deepcopy(self.dependency)
        for key, value in [('status', 'FAIL'), ('network_attempts', 1)]:
            self.dependency = deepcopy(original)
            self.dependency[key] = value
            self.save_dependency()
            with self.subTest(key=key):
                self.assert_failed()

    def test_missing_dependency_inventory_fails_not_vacuous_success(self):
        self.registry['additional_local_evidence'] = []
        self.save_registry()
        self.report['additional_local_evidence'] = []
        self.save_report()
        self.assert_failed()

    def test_test_counts_must_be_exact_nonboolean_and_match_full_outcomes(self):
        original = deepcopy(self.report)
        for key, value in [('tests_run', True), ('tests_run', 0), ('tests_run', 2),
                           ('failures', False), ('errors', -1), ('skipped', 0.0), ('rounds_completed', 79.0)]:
            self.report = deepcopy(original)
            self.report[key] = value
            self.save_report()
            with self.subTest(key=key, value=value):
                self.assert_failed()

    def test_failed_unclosed_outcome_and_failed_subtest_cannot_hide_in_zero_counters(self):
        for outcome in ({'test': 'fixture.Other.test_other', 'outcome': 'FAIL'},
                        {'test': 'fixture.Test.test_ok', 'subtest': 'bad row', 'outcome': 'FAIL'},
                        {'test': 'fixture.Other.test_other', 'subtest': 'orphan row', 'outcome': 'PASS'}):
            self.report['test_outcomes'] = [dict(test='fixture.Test.test_ok', outcome='PASS'), outcome]
            self.save_report()
            with self.subTest(outcome=outcome):
                self.assert_failed()

    def test_output_cannot_overwrite_report_registry_or_source(self):
        for target in [self.report_path, self.evidence / 'template_review_registry.json',
                       self.root / 'templates/databricks/source.py', self.evidence / self.spec['path']]:
            before = target.read_bytes()
            self.output = target
            with self.subTest(target=target), self.assertRaises(SystemExit):
                self.run_cli()
            self.assertEqual(target.read_bytes(), before)

    def test_historical_checkpoint_and_snapshot_output_cannot_be_overwritten(self):
        for target in (self.evidence / 'round78_final_static_result.json',
                       self.evidence / 'round78_dependency_reports/index.json'):
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(b'preserve historical evidence')
            self.output = target
            with self.subTest(target=target), self.assertRaises(SystemExit):
                self.run_cli()
            self.assertEqual(target.read_bytes(), b'preserve historical evidence')

    def test_duplicate_actual_test_or_invalid_gate_set_cannot_pass(self):
        original_report = deepcopy(self.report)
        original_registry = deepcopy(self.registry)
        self.report['test_outcomes'] *= 2
        self.save_report()
        self.assert_failed()
        self.report = original_report
        for gates in (original_registry['required_gates'][:-1],
                      original_registry['required_gates'] + [original_registry['required_gates'][0]],
                      [dict(g, evidence='caller approved') if g['id'] == 'G1' else g for g in original_registry['required_gates']]):
            self.registry = deepcopy(original_registry)
            self.registry['required_gates'] = gates
            self.save_registry()
            self.save_report()
            with self.subTest(gates=gates):
                self.assert_failed()

    def test_explicit_report_outside_evidence_is_rejected_without_read_or_write(self):
        outside = self.root / 'outside.json'
        self.save_report(outside)
        with self.assertRaises(SystemExit):
            self.run_cli('--report', outside)
        self.assertFalse(self.output.exists())

    def test_corrupt_or_nonobject_current_report_is_recorded_fail_closed(self):
        for raw in (b'{bad json', b'[]', b'{"status":"PASS","status":"NOT_ACCEPTED"}'):
            self.report_path.write_bytes(raw)
            with self.subTest(raw=raw):
                self.assert_failed()


if __name__ == '__main__':
    unittest.main()
