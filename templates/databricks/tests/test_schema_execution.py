"""Real candidate ordering on synthetic Delta/metadata/HTTP and SQLite owner SQL.

No Cloud/Databricks/MySQL isolation/authentication evidence. Fake physical hold
only exposes ordering and exception paths, never establishes production fencing.
"""
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import re
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError, strict_json
from overseas_cdc.mysql_run_store import MySQLRunStore
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.schema_evolve import DeltaTarget
from job_workflow_candidate.schema_execution import SchemaIsolation, execute_schema_candidate
from job_workflow_candidate.schema_context import schema_stage_content
from test_job_workflow_schema_context import schema_fixture
from test_job_workflow_read_context import running_fixture
from test_mysql_run_store import SqlShapeConnection, SqlShapeCursor
from test_delta_reconcile_preflight import physical


def execution_fixture():
    args, remote, calls = schema_fixture()
    f = args['frozen']; config = strict_json(f.config_bytes)
    for entry in config['tables']:
        entry.update(warehouse_mode='cur', warehouse_business_db='s')
    raw = canonical(config).encode(); schema = strict_json(f.schema_bytes)
    schema['config_sha256'] = sha256(raw).hexdigest(); schema_raw = canonical(schema).encode()
    args['frozen'] = replace(f, config_bytes=raw, schema_bytes=schema_raw,
        binding=replace(f.binding, config_digest=sha256(raw).hexdigest(), schema_snapshot_digest=sha256(schema_raw).hexdigest()))
    observed, task = running_fixture(args['release'], args['frozen'].binding, 'schema_evolve')
    for item in observed['tasks']:
        if item['task_key'] != 'schema_evolve':
            for field in ('run_id', 'attempt_number', 'resolved_values'):item.pop(field, None)
            item['state'] = dict(life_cycle_state='BLOCKED')
    remote.clear(); remote.update(observed); args['task_run_id'] = task
    return args, remote, calls


class Metadata:
    """Explicit multisource SQL routing/rollback stand-in, NOT MySQL proof."""
    def __init__(self, plan, events, ledger):
        self.connection = self; self.ledger = ledger; self.ledger_cursor = SqlShapeCursor(ledger)
        self.events = events; self.sources = {}; self.configs = {}; self.pending = {}
        self.updates = []; self.rowcount = 1; self.fail_progress = False; self.before_update = None
        for index, stage in enumerate(plan['stages']):
            name = stage['source'][2]; self.sources[name] = deepcopy(stage['snapshot']['source'])
            self.pending[name] = deepcopy(stage['snapshot']['history'])
            self.configs[name] = dict(id=index+1, src_instance='a', src_schema='b', src_table=name,
                table_mode='cur', business_db='s', pk_columns=['id'], track_columns=None,
                first_hour_key='2026121309', enabled=1, deleted_at=None, updated_at='fixed', evolved_schema_version=0)
    def get_autocommit(self):return self.ledger.get_autocommit()
    @property
    def server_status(self):return self.ledger.server_status
    def begin(self):self.ledger.begin(); self.old = deepcopy((self.sources, self.configs, self.pending)); self.events.append(('begin',))
    def commit(self):self.ledger.commit(); self.events.append(('commit',))
    def rollback(self):self.ledger.rollback(); self.sources, self.configs, self.pending = self.old; self.events.append(('rollback',))
    def cursor(self):return self
    def __enter__(self):return self
    def __exit__(self, *args):return False
    def execute(self, sql, params):
        self.is_ledger = 'cdc_cloud_run' in sql or 'cdc_cloud_target_lease' in sql
        if self.is_ledger:return self.ledger_cursor.execute(sql, params)
        self.sql = sql; self.params = params; self.events.append(('metadata', sql, params)); self.rowcount = 1
        if not sql.startswith('UPDATE'):return
        self.updates.append((sql, params))
        if self.before_update:self.before_update(sql, params)
        if sql.startswith('UPDATE cdc_dwd_table'):
            if self.fail_progress:raise RuntimeError('synthetic progress outage')
            name = next(n for n, c in self.configs.items() if c['id'] == params[1])
            self.configs[name]['evolved_schema_version'] = params[0]
        elif sql.startswith('UPDATE cdc_schema_latest SET evolved_version'):
            row = self.sources[params[7]]
            row.update(evolved_version=params[0], evolved_table_comment=params[1],
                evolved_primary_keys=json.loads(params[2]), evolved_columns_json=json.loads(params[3]), target_columns_json=json.loads(params[4]))
        elif sql.startswith('UPDATE cdc_schema_latest SET target_columns_json'):
            self.sources[params[3]]['target_columns_json'] = json.loads(params[0])
        elif sql.startswith('UPDATE cdc_schema_history'):
            name = params[-1]; event_id = params[2]
            for event in self.pending[name]:
                if event['id'] == event_id:event.update(schema_evolved=1, comment_synced=1)
        else:raise AssertionError('unexpected synthetic update')
    def fetchone(self):
        if self.is_ledger:return self.ledger_cursor.fetchone()
        if 'cdc_schema_history' in self.sql:
            return deepcopy(next((e for e in self.pending[self.params[3]] if e['id'] == self.params[0]), None))
        name = self.params[2]
        if 'cdc_dwd_table' in self.sql:return deepcopy(self.configs.get(name))
        if 'cdc_schema_latest' in self.sql:return deepcopy(self.sources.get(name))
        raise AssertionError('unexpected synthetic select')
    def fetchall(self):
        if 'cdc_schema_history' not in self.sql:raise AssertionError('unexpected synthetic fetchall')
        return deepcopy([e for e in self.pending[self.params[2]] if not e.get('schema_evolved') or not e.get('comment_synced')])


class Target(DeltaTarget):
    def __init__(self, plan, events):
        self.events = events; self.tables = {}; self.writes = []; self.after_write = None
        self.after_verify = None; self.verify_count = 0; self.requests = {}
        for stage in plan['stages']:
            for item in stage['targets']:
                self.requests[item['target_table']] = dict(columns=deepcopy(stage['columns']), system=item['system_columns'], comment=stage['snapshot']['source']['table_comment'] or '')
    def describe(self, fqn):self.events.append(('describe', fqn)); return deepcopy(self.tables.get(fqn))
    def execute(self, sql):
        self.events.append(('ddl', sql)); self.writes.append(sql)
        fqn = re.search(r'(?:TABLE|ON TABLE) (`[^`]+`\.`[^`]+`\.`[^`]+`)', sql).group(1).replace('`', '')
        if not sql.startswith('CREATE TABLE'):raise AssertionError('this fixture expects creates only')
        r = self.requests[fqn]; self.tables[fqn] = (dict(comment=r['comment']), physical(r['columns'], r['system']))
        if self.after_write:self.after_write(fqn, sql)
    def verify(self, *args):
        result = super().verify(*args); self.verify_count += 1; self.events.append(('verified', args[0]))
        if self.after_verify:self.after_verify(args[0], self.verify_count)
        return result


class Isolation(SchemaIsolation):
    def __init__(self, events):self.events = events; self.enter_hook = None; self.exit_hook = None; self.suppress = False
    @contextmanager
    def hold(self, **ids):
        self.events.append(('isolation_enter', ids))
        if self.enter_hook:self.enter_hook()
        try:yield
        except Exception:
            if not self.suppress:raise
        finally:
            self.events.append(('isolation_exit',))
            if self.exit_hook:self.exit_hook()


class SchemaExecutionTest(unittest.TestCase):
    def setUp(self):
        self.args, self.remote, self.calls = execution_fixture(); self.events = []
        self.plan = schema_stage_content(**{k:self.args[k] for k in ('frozen', 'directories', 'release')})
        self.db = SqlShapeConnection(); self.addCleanup(self.db.db.close); self.store = MySQLRunStore(self.db)
        self.store.bind_and_lease(self.args['frozen'].binding); self.store.record_run(self.args['frozen'].binding.digest, 100)
        self.metadata = Metadata(self.plan, self.events, self.db); self.store = MySQLRunStore(self.metadata); self.target = Target(self.plan, self.events); self.isolation = Isolation(self.events)
    def run_candidate(self, **kw):
        return execute_schema_candidate(**dict(self.args, store=self.store, metadata=self.metadata, target=self.target, isolation=self.isolation, **kw))
    def owners(self):return [r['owner_binding'] for r in self.db.rows('SELECT * FROM cdc_cloud_target_lease')]
    def assert_retained(self):
        self.assertEqual(set(self.owners()), {self.args['frozen'].binding.digest})
        self.assertEqual(self.db.rows('SELECT * FROM cdc_cloud_run')[0]['status'], 'SUBMITTED')
    def rebuild_config(self, change):
        f = self.args['frozen']; config = strict_json(f.config_bytes); change(config)
        raw = canonical(config).encode(); schema = strict_json(f.schema_bytes); schema['config_sha256'] = sha256(raw).hexdigest(); schema = canonical(schema).encode()
        self.args['frozen'] = replace(f, config_bytes=raw, schema_bytes=schema,
            binding=replace(f.binding, config_digest=sha256(raw).hexdigest(), schema_snapshot_digest=sha256(schema).hexdigest()))
    def test_pending_two_sources_four_managed_targets_fixed_publication(self):
        result = self.run_candidate()
        self.assertEqual(result['scope'], 'SCHEMA_EXECUTION_CONTENT_ONLY_NOT_CLOUD_ACCEPTANCE')
        self.assertEqual(result['fixed_versions'], [dict(source=['a','b','t'], version=2), dict(source=['a','b','u'], version=2)])
        self.assertEqual(len(self.target.writes), 4)
        self.assertTrue(all('USING DELTA' in s and 'LOCATION' not in s for s in self.target.writes))
        self.assertTrue(all(s['evolved_version'] == 2 for s in self.metadata.sources.values()))
        self.assertTrue(all(c['evolved_schema_version'] == 2 for c in self.metadata.configs.values()))
        self.assertTrue(all(e['schema_evolved'] == e['comment_synced'] == 1 for p in self.metadata.pending.values() for e in p))
        self.assertTrue(all(c[0] == 'GET' for c in self.calls)); self.assert_retained()
    def test_all_warehouse_config_reads_before_first_physical_read(self):
        self.run_candidate(); first = next(i for i,e in enumerate(self.events) if e[0] == 'describe')
        reads = [e for e in self.events[:first] if e[0] == 'metadata' and 'cdc_dwd_table' in e[1]]
        self.assertEqual([r[2][2] for r in reads], ['t', 'u'])
    def test_complete_final_target_set_before_first_metadata_update(self):
        self.run_candidate(); first = next(i for i,e in enumerate(self.events) if e[0] == 'metadata' and e[1].startswith('UPDATE'))
        self.assertEqual([e[1] for e in self.events[:first] if e[0] == 'verified'][-4:], ['c.s.ods','c.s.cur','c.s.ods_u','c.s.cur_u'])
        self.assertEqual(next(e[0] for e in self.events if e[0].startswith('isolation_')), 'isolation_enter'); self.assertEqual(self.events[-1][0], 'isolation_exit')
    def test_invalid_later_cur_config_refused_before_any_io(self):
        self.rebuild_config(lambda c:c['tables'][1].pop('warehouse_mode'))
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(self.calls, []); self.assertEqual(self.events, [])
    def test_missing_later_warehouse_row_refused_before_delta(self):
        del self.metadata.configs['u']
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(self.target.writes, []); self.assertFalse(self.target.tables); self.assert_retained()
    def test_disabled_later_warehouse_refused_before_delta(self):
        self.metadata.configs['u']['enabled'] = 0
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(self.target.writes, []); self.assertEqual(self.metadata.updates, [])
    def test_later_physical_type_conflict_blocks_first_create(self):
        r = self.target.requests['c.s.cur_u']; cols = physical(r['columns'], r['system']); cols[0]['full_data_type'] = 'DOUBLE'
        self.target.tables['c.s.cur_u'] = (dict(comment=r['comment']), cols)
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(self.target.writes, []); self.assertEqual(self.metadata.updates, [])
    def test_cancel_after_first_ddl_blocks_second_ddl_and_publication(self):
        self.target.after_write = lambda *a:self.remote['state'].update(life_cycle_state='TERMINATED', result_state='CANCELED')
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(len(self.target.writes), 1); self.assertEqual(self.metadata.updates, []); self.assert_retained()
    def test_lease_loss_after_first_ddl_blocks_second_without_reacquire(self):
        self.target.after_write = lambda *a:self.db.db.execute('UPDATE cdc_cloud_target_lease SET owner_binding=NULL')
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(len(self.target.writes), 1); self.assertEqual(self.metadata.updates, [])
        self.assertEqual(set(self.owners()), {None})
    def test_actual_task_identity_changes_between_ddls(self):
        def change(*a):next(t for t in self.remote['tasks'] if t['task_key'] == 'schema_evolve')['run_id'] += 1000
        self.target.after_write = change
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(len(self.target.writes), 1); self.assertEqual(self.metadata.updates, [])
    def test_intent_cannot_adopt_or_write(self):
        self.db.db.execute("UPDATE cdc_cloud_run SET status='INTENT',run_id=NULL")
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(self.events, [('begin',), ('rollback',)]); self.assertEqual(self.db.rows('SELECT * FROM cdc_cloud_run')[0]['status'], 'INTENT')
    def test_wrong_persistent_original_run_rejected_before_isolation(self):
        self.db.db.execute('UPDATE cdc_cloud_run SET run_id=999')
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(self.events, [('begin',), ('rollback',)])
    def test_partial_page_repair_or_nonrunning_schema_rejected(self):
        before = deepcopy(self.remote)
        for change in [lambda:self.remote.update(has_more=True), lambda:self.remote.update(repair_history=[dict(type='REPAIR')]),
                       lambda:next(t for t in self.remote['tasks'] if t['task_key'] == 'schema_evolve')['state'].update(life_cycle_state='TERMINATED', result_state='SUCCESS')]:
            self.remote.clear(); self.remote.update(deepcopy(before)); change()
            with self.subTest(remote=deepcopy(self.remote)), self.assertRaises(ContractError):self.run_candidate()
            self.assertEqual(self.events, [])
    def test_isolation_entry_failure_no_ddl_or_metadata(self):
        def fail():raise RuntimeError('synthetic physical hold unavailable')
        self.isolation.enter_hook = fail
        with self.assertRaises(RuntimeError):self.run_candidate()
        self.assertEqual(self.target.writes, []); self.assertEqual(self.metadata.updates, []); self.assert_retained()
    def test_fresh_owner_check_after_isolation_entry(self):
        self.isolation.enter_hook = lambda:self.remote['state'].update(life_cycle_state='TERMINATED', result_state='CANCELED')
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(self.target.writes, []); self.assertEqual(self.metadata.updates, [])
    def test_suppressed_failure_never_returns_success(self):
        self.isolation.suppress = True; self.metadata.configs['u']['enabled'] = 0
        with self.assertRaisesRegex(ContractError, 'incomplete isolated execution'):self.run_candidate()
        self.assertEqual(self.metadata.updates, []); self.assert_retained()
    def test_isolation_exit_failure_propagates_after_partial_commits(self):
        def fail():raise RuntimeError('synthetic lost isolation')
        self.isolation.exit_hook = fail
        with self.assertRaisesRegex(RuntimeError, 'lost isolation'):self.run_candidate()
        self.assertEqual(self.metadata.configs['u']['evolved_schema_version'], 2); self.assert_retained()
    def test_final_target_drift_prevents_all_metadata_updates(self):
        def drift(fqn, count):
            if count == 8:self.target.tables['c.s.ods'][1][0]['full_data_type'] = 'DOUBLE'
        self.target.after_verify = drift
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(len(self.target.writes), 4); self.assertEqual(self.metadata.updates, []); self.assert_retained()
    def test_cancel_during_final_observation_blocks_publication(self):
        self.target.after_verify = lambda fqn,count:self.remote['state'].update(life_cycle_state='TERMINATED', result_state='CANCELED') if count == 12 else None
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(self.metadata.updates, []); self.assert_retained()
    def test_new_latest_v_plus_one_never_copied_to_fixed_evolved(self):
        self.metadata.sources['t']['version'] = 3
        self.metadata.sources['t']['table_comment'] = 'new latest comment'
        result = self.run_candidate()
        self.assertEqual(result['fixed_versions'][0]['version'], 2)
        self.assertEqual(self.metadata.sources['t']['version'], 3); self.assertEqual(self.metadata.sources['t']['evolved_version'], 2)
        self.assertNotEqual(self.metadata.sources['t']['evolved_table_comment'], 'new latest comment')
    def test_late_pending_history_blocks_progress_no_success_or_release(self):
        row = deepcopy(self.metadata.sources['t']); row.update(id=99, source_pos=1, schema_evolved=0, comment_synced=0)
        self.metadata.pending['t'].append(row)
        with self.assertRaisesRegex(ContractError, 'late history'):self.run_candidate()
        self.assertEqual(self.metadata.sources['t']['evolved_version'], 2)
        self.assertEqual(self.metadata.configs['t']['evolved_schema_version'], 0); self.assert_retained()
    def test_future_history_unconsumed_and_fixed_progress_only(self):
        row = deepcopy(self.metadata.sources['t']); row.update(id=99, source_pos=999, schema_evolved=0, comment_synced=0)
        self.metadata.pending['t'].append(row); self.run_candidate()
        self.assertEqual(self.metadata.pending['t'][-1]['schema_evolved'], 0)
        self.assertEqual(self.metadata.configs['t']['evolved_schema_version'], 2)
    def test_schema_commit_progress_failure_retry_without_reset_or_new_ddl(self):
        self.metadata.fail_progress = True
        with self.assertRaisesRegex(RuntimeError, 'progress outage'):self.run_candidate()
        self.assertEqual(self.metadata.sources['t']['evolved_version'], 2)
        self.assertEqual(self.metadata.configs['t']['evolved_schema_version'], 0); self.assert_retained()
        self.metadata.fail_progress = False; count = len(self.target.writes); self.run_candidate()
        self.assertEqual(len(self.target.writes), count)
        self.assertTrue(all(c['evolved_schema_version'] == 2 for c in self.metadata.configs.values())); self.assert_retained()
    def test_owner_loss_inside_schema_transaction_rolls_back_before_progress(self):
        def lose(sql, params):
            if sql.startswith('UPDATE cdc_schema_history'):self.db.db.execute('UPDATE cdc_cloud_target_lease SET owner_binding=NULL')
        self.metadata.before_update = lose
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(self.metadata.sources['t']['evolved_version'], 0); self.assertEqual(self.metadata.configs['t']['evolved_schema_version'], 0)
        self.assert_retained()  # in-session mutation rolled back; not external concurrency proof
    def test_untyped_boolean_or_missing_runtime_rejected_before_io(self):
        for field in ('store', 'target', 'isolation'):
            for value in (None, True, {}):
                args = dict(self.args, store=self.store, metadata=self.metadata, target=self.target, isolation=self.isolation); args[field] = value
                with self.subTest(field=field, value=value), self.assertRaises(ContractError):execute_schema_candidate(**args)
                self.assertEqual(self.calls, []); self.assertEqual(self.events, [])
    def test_invalid_actual_ids_rejected_before_io(self):
        for parent, task in ((True,101), (100,100), (0,101), (100,2**63)):
            args = dict(self.args, parent_run_id=parent, task_run_id=task, store=self.store, metadata=self.metadata, target=self.target, isolation=self.isolation)
            with self.subTest(parent=parent, task=task), self.assertRaises(ContractError):execute_schema_candidate(**args)
            self.assertEqual(self.calls, []); self.assertEqual(self.events, [])
    def test_invalid_later_verified_content_prevents_any_metadata_commit(self):
        original = self.target.verify
        def invalid(*args):
            result = original(*args)
            if args[0] == 'c.s.cur_u':result[0]['target_type'] = 'DOUBLE'
            return result
        self.target.verify = invalid
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(self.metadata.updates, []); self.assert_retained()
    def test_ddl_failure_retains_partial_tables_and_retry_finishes(self):
        def fail(fqn, sql):
            if fqn == 'c.s.cur':raise RuntimeError('synthetic DDL response lost')
        self.target.after_write = fail
        with self.assertRaises(RuntimeError):self.run_candidate()
        self.assertEqual(len(self.target.writes), 2); self.assertEqual(self.metadata.updates, []); self.assert_retained()
        self.target.after_write = None; self.run_candidate()
        self.assertEqual(len(self.target.writes), 4); self.assert_retained()
    def test_entire_job_settings_revalidated_before_next_ddl(self):
        transport = self.args['client'].transport
        changed = []
        def drift(method, path, payload):
            result = transport(method, path, payload)
            if changed and 'settings' in result:result['settings']['tasks'][1]['max_retries'] = 9
            return result
        self.args['client'].transport = drift
        self.target.after_write = lambda *args:changed.append(True)
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(len(self.target.writes), 1); self.assertEqual(self.metadata.updates, []); self.assert_retained()
    def test_isolation_callback_cannot_modify_fixed_inputs_or_binding(self):
        def mutate():
            self.args['release'] = None
            self.args['frozen'] = None
        self.isolation.enter_hook = mutate
        result = self.run_candidate()
        self.assertEqual(len(result['target_tables']), 4)
    def test_owner_loss_inside_last_progress_rolls_back_last_transaction(self):
        def lose(sql, params):
            if sql.startswith('UPDATE cdc_dwd_table') and params[1] == 2:
                self.db.db.execute('UPDATE cdc_cloud_target_lease SET owner_binding=NULL')
        self.metadata.before_update = lose
        with self.assertRaises(ContractError):self.run_candidate()
        self.assertEqual(self.metadata.configs['u']['evolved_schema_version'], 0)
        self.assert_retained()  # same synthetic session rollback; no external lock proof
    def test_default_schema_entry_stays_unwired(self):
        from job_workflow_candidate.schema_entry import main
        with self.assertRaisesRegex(RuntimeError, 'UNWIRED'):main()
        self.assertEqual(self.events, [])

if __name__ == '__main__':unittest.main()
