"""Mandatory default materialization gate, not an authenticated remote adapter."""
from pathlib import Path
import unittest

PROJECT = Path(__file__).resolve().parents[2] / 'dbt/databricks_cdc'


class MaterializationBoundaryTest(unittest.TestCase):
    def test_every_main_write_requires_non_optional_guard_boundary(self):
        raw = (PROJECT/'macros/cdc_replace.sql').read_text(encoding='utf-8')
        boundary = '{{ cdc_remote_prewrite(target, sql, mode) }}'
        self.assertEqual(raw.count(boundary), 1)
        self.assertLess(raw.index("statement('cdc_session_ansi'"), raw.index(boundary))
        self.assertLess(raw.index(boundary), raw.index("statement('main'"))
        self.assertEqual(raw.count('INSERT INTO'), 1)

    def test_bundled_guard_cannot_be_granted_by_caller_variables(self):
        raw = (PROJECT/'macros/cdc_remote_prewrite.sql').read_text(encoding='utf-8')
        self.assertIn("exceptions.raise_compiler_error('CDC remote prewrite integration is UNWIRED; no Delta write authorized')", raw)
        executable = raw[raw.index('{{ exceptions.'):raw.index('}}',raw.index('{{ exceptions.'))]
        self.assertNotIn('var(', executable)
        self.assertNotIn('return(', executable)
        self.assertNotIn('{% if', raw)

    def test_warehouse_flag_uses_exact_boolean_identity(self):
        raw = (PROJECT/'macros/cdc_replace.sql').read_text(encoding='utf-8')
        self.assertIn("var('cdc_full_history_confirmed', false) is sameas true", raw)
        self.assertNotIn("var('cdc_full_history_confirmed', false) == true", raw)

    def test_plan_and_release_do_not_self_grant_guard_receipts(self):
        from test_dbt_load_plan import fixture
        from overseas_cdc.dbt_load_plan import build_load_plan
        from overseas_cdc.contracts import strict_json
        value = strict_json(build_load_plan(**fixture()))
        for stage in value['stages']:
            variables = stage['variables']
            self.assertIs(variables['cdc_full_history_confirmed'], False)
            self.assertFalse({'cdc_prewrite_passed','cdc_guard_approved','cdc_guard_receipt'} & set(variables))
        from test_dbt_release import fixture as release_fixture
        release, _, binding, _ = release_fixture()
        self.assertNotIn('cdc_guard_receipt', release.commands(binding,100,101)[0])


if __name__ == '__main__':
    unittest.main()
