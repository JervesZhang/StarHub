"""Read-only dbt input bridge tests; synthetic API/SQLite, NOT installed hook/auth."""
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError, strict_json
from overseas_cdc.dbt_load_plan import build_load_plan
from overseas_cdc.dbt_stage_input import MODEL_PREFIXES, hydrate_stage, check_stage_prewrite, validate_compiled_model
from overseas_cdc.remote_release import RemoteWriteGuard
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.mysql_run_store import MySQLRunStore


class DbtStageInputTest(unittest.TestCase):
    def setup_case(self, *, model='ods_binlog', source='t', **options):
        # Lazy fixture imports avoid the existing scheduler/release fixture cycle.
        from test_dbt_load_plan import fixture
        from test_dbt_release import fixture as release_fixture
        from test_mysql_run_store import SqlShapeConnection
        self.inputs = fixture(**options)
        self.release, _, _, self.remote = release_fixture()
        self.release = replace(self.release, model=model)
        f = self.inputs['frozen']
        b = replace(f.binding, release_digest=self.release.digest)
        self.inputs['frozen'] = replace(f, binding=b)
        self.raw = build_load_plan(**self.inputs)
        self.source = source
        self.remote['job_parameters'] = b.job_parameters()
        self.remote['tasks'][0]['dbt_task'] = self.release.dbt_spec()
        self.remote['tasks'][0]['resolved_values']['dbt_task']['commands'] = self.release.commands(b, 100, 101)
        self.db = SqlShapeConnection()
        self.addCleanup(self.db.db.close)
        self.store = MySQLRunStore(self.db)
        self.store.bind_and_lease(b)
        self.store.record_run(b.digest, 100)
        self.api_calls = 0
        self.owner_calls = 0
        outer = self
        class Client:
            def inspect(self, run_id, **flags):
                outer.api_calls += 1
                outer.assertEqual(run_id, 100)
                outer.assertEqual(flags, {'include_history':True, 'include_resolved_values':True})
                return deepcopy(outer.remote)
        original = self.store.assert_prewrite_owner
        def owner(*args):
            self.owner_calls += 1
            return original(*args)
        self.store.assert_prewrite_owner = owner
        self.guard = RemoteWriteGuard(release=self.release, store=self.store, client=Client(),
                                      request=f.request, directories=self.inputs['directories'])
        hydrated = self.hydrate()
        self.variables = hydrated['variables']
        self.sql = '\n\n' + MODEL_PREFIXES[model] + self.variables['cdc_select_sql'] + '\n'
        self.relation = '.'.join('`'+part+'`' for part in self.variables['cdc_target_table'].split('.'))

    def hydrate(self, **changes):
        args = dict(raw=self.raw, independent_inputs=self.inputs, release=self.release,
                    source_table=self.source, run_id=100, task_run_id=101)
        args.update(changes)
        return hydrate_stage(**args)

    def check(self, **changes):
        args = dict(raw=self.raw, independent_inputs=self.inputs, guard=self.guard,
                    source_table=self.source, run_id=100, task_run_id=101,
                    actual_variables=self.variables, compiled_sql=self.sql, target_relation=self.relation)
        args.update(changes)
        return check_stage_prewrite(**args)

    def reject_before_io(self, **changes):
        with self.assertRaises(ContractError):
            self.check(**changes)
        self.assertEqual((self.api_calls, self.owner_calls), (0, 0))

    def test_single_stage_rebuilt_complete_vars_and_detached(self):
        self.setup_case()
        first = self.hydrate()
        self.assertEqual(first['stage']['source_table'], 't')
        self.assertEqual(first['stage']['model'], 'ods_binlog')
        self.assertEqual(first['variables']['cdc_binding_sha256'], self.inputs['frozen'].binding.digest)
        self.assertEqual(first['variables']['cdc_parent_run_id'], '100')
        self.assertEqual(first['variables']['cdc_task_run_id'], '101')
        first['variables']['cdc_primary_keys'].append('foreign')
        first['stage']['required_prewrite_checks'].clear()
        self.assertEqual(self.hydrate()['variables'], self.variables)
        self.assertTrue(self.hydrate()['stage']['required_prewrite_checks'])
        self.assertEqual((self.api_calls, self.owner_calls), (0, 0))

    def test_each_call_checks_remote_and_lease_no_grant(self):
        self.setup_case()
        for _ in range(2):
            result = self.check()
            self.assertEqual(result['scope'], 'SCOPED_DBT_CONTENT_AND_REMOTE_CHECK_ONLY_NOT_WRITE_AUTHORIZATION')
            self.assertEqual(result['remote_check']['scope'], 'COOPERATIVE_PREWRITE_CONTENT_AND_API_ONLY_NOT_COMMIT_PROOF')
            self.assertNotIn('approved', result)
            self.assertNotIn('authenticated', result)
            self.assertNotIn('variables', result)
        self.assertEqual((self.api_calls, self.owner_calls), (2, 2))

    def test_empty_mixed_transient_and_multi_do_not_skip_checks(self):
        for options in [{'empty':True}, {'mixed':True}, {'mixed':True,'transient':True}, {'multi':True,'source':'u'}]:
            with self.subTest(options=options):
                self.setup_case(**options)
                self.check()
                self.assertEqual((self.api_calls, self.owner_calls), (1, 1))
                self.assertIs(self.variables['cdc_full_history_confirmed'], False)

    def test_warehouse_remains_unapproved_without_baseline(self):
        self.setup_case(model='ods_warehouse')
        self.check()
        self.assertIs(self.variables['cdc_full_history_confirmed'], False)
        self.assertIn('complete_continuous_ODS_history_from_baseline', self.hydrate()['stage']['required_prewrite_checks'])
        for value in [True, 0, 0.0, 1, 'false', None]:
            variables = deepcopy(self.variables)
            variables['cdc_full_history_confirmed'] = value
            with self.assertRaises(ContractError):
                self.check(actual_variables=variables)
        self.assertEqual((self.api_calls, self.owner_calls), (1, 1))

    def test_arbitrary_sql_with_valid_suffix_is_rejected(self):
        self.setup_case()
        for prefix in ['DROP TABLE `c`.`s`.`ods`;\n', '-- attacker\n', 'SELECT 0;\n']:
            self.reject_before_io(compiled_sql=prefix+self.sql)
        self.reject_before_io(compiled_sql=self.variables['cdc_select_sql'])
        self.reject_before_io(compiled_sql=self.sql+'; DROP TABLE x')

    def test_interior_sql_change_and_comment_wrapper_drift_rejected(self):
        self.setup_case()
        self.reject_before_io(compiled_sql=self.sql.replace(' AS projected', ' AS other'))
        self.reject_before_io(compiled_sql=self.sql.replace('Preserve EVERY', 'Preserve SOME'))
        self.reject_before_io(compiled_sql=self.sql.replace('\n', '\r\n'))
        self.reject_before_io(compiled_sql=MODEL_PREFIXES['ods_warehouse']+self.variables['cdc_select_sql'])

    def test_foreign_model_source_relation_or_complete_vars_rejected(self):
        self.setup_case(multi=True)
        self.reject_before_io(source_table='missing')
        self.reject_before_io(source_table='u')
        for value in ['c.s.ods', '`c`.`s`.`cur`', '`c`.`foreign`.`ods`', None]:
            self.reject_before_io(target_relation=value)
        for field in self.variables:
            variables = deepcopy(self.variables)
            variables.pop(field)
            self.reject_before_io(actual_variables=variables)
        for field, value in [('cdc_select_sql','SELECT 1'), ('approved',True), ('cdc_target_table','c.s.ods_u')]:
            variables = dict(self.variables, **{field:value})
            self.reject_before_io(actual_variables=variables)

    def test_rehashed_modified_plan_not_independent_reconstruction(self):
        self.setup_case()
        plan = strict_json(self.raw)
        plan['stages'][0]['variables']['cdc_select_sql'] = 'SELECT 1'
        self.reject_before_io(raw=canonical(plan).encode('utf-8'))
        self.reject_before_io(raw=b' '+self.raw)

    def test_physical_or_footer_observation_change_not_reused(self):
        self.setup_case()
        changed = deepcopy(self.inputs)
        changed['physical_targets']['c.s.ods']['table_type'] = 'EXTERNAL'
        self.reject_before_io(independent_inputs=changed)
        changed = deepcopy(self.inputs)
        next(iter(changed['footers'].values()))['object'][2] = 'replaced'
        self.reject_before_io(independent_inputs=changed)

    def test_guard_context_fixed_independently_each_call(self):
        self.setup_case()
        self.guard.request = replace(self.guard.request, schema_hour='2026121308')
        self.reject_before_io()
        self.setup_case()
        self.guard.directories = tuple(reversed(self.guard.directories))
        self.reject_before_io()

    def test_release_and_run_identity_not_inferred_from_vars(self):
        self.setup_case()
        for changes in [dict(run_id=True), dict(task_run_id=100), dict(run_id=0),
                        dict(release=replace(self.release, catalog='other'))]:
            with self.subTest(changes=changes), self.assertRaises(ContractError):
                self.hydrate(**changes)
        self.assertEqual((self.api_calls, self.owner_calls), (0, 0))

    def test_terminal_drift_and_lost_lease_not_bypassed_by_valid_sql(self):
        self.setup_case()
        self.remote['state'] = {'life_cycle_state':'TERMINATED','result_state':'SUCCESS'}
        with self.assertRaises(ContractError):
            self.check()
        self.assertEqual((self.api_calls, self.owner_calls), (1, 0))
        self.setup_case()
        self.remote['tasks'][0]['dbt_task']['warehouse_id'] = 'fedcba9876543210'
        with self.assertRaises(ContractError):
            self.check()
        self.assertEqual((self.api_calls, self.owner_calls), (1, 0))
        self.setup_case()
        self.check()
        self.db.db.execute('UPDATE cdc_cloud_target_lease SET owner_binding=NULL')
        with self.assertRaises(ContractError):
            self.check()
        self.assertEqual((self.api_calls, self.owner_calls), (2, 2))

    def test_invalid_bridge_input_shapes_fail_closed(self):
        self.setup_case()
        for inputs in [None, {}, dict(self.inputs, approved=True)]:
            self.reject_before_io(independent_inputs=inputs)
        self.reject_before_io(guard=None)
        self.reject_before_io(actual_variables=dict(self.variables, invalid=object()))
        self.reject_before_io(actual_variables=dict(self.variables, invalid=float('nan')))
        for model, compiled, select in [([], 'SELECT 1','SELECT 1'), ('unknown', 'SELECT 1','SELECT 1'), ('ods_binlog',None,'SELECT 1'),
                                        ('ods_binlog',self.sql,' SELECT 1 ')]:
            with self.assertRaises(ContractError):
                validate_compiled_model(model, compiled, select)


if __name__ == '__main__':
    unittest.main()
