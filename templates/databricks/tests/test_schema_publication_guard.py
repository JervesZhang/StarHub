"""Synthetic transaction ordering, NOT MySQL locking or remote fencing proof."""
import unittest
import test_schema_execution as fixtures
from overseas_cdc.contracts import ContractError
from overseas_cdc.mysql_run_store import MySQLRunStore
from test_mysql_run_store import SqlShapeConnection
from overseas_cdc.schema_evolve import publish, Snapshot
from overseas_cdc.warehouse_progress import capture_warehouse_fixed, publish_warehouse_fixed
from overseas_cdc.contracts import strict_json

class SchemaPublicationGuardTest(unittest.TestCase):
    def setUp(self):
        self.fx = fixtures.SchemaExecutionTest()
        self.fx.setUp(); self.addCleanup(self.fx.doCleanups)

    def test_owner_loss_inside_schema_update_rolls_back_that_publication(self):
        def lose(sql, params):
            if sql.startswith('UPDATE cdc_schema_latest'):
                self.fx.db.db.execute('UPDATE cdc_cloud_target_lease SET owner_binding=NULL')
        self.fx.metadata.before_update = lose
        with self.assertRaises(ContractError):self.fx.run_candidate()
        self.assertEqual(self.fx.metadata.sources['t']['evolved_version'], 0)
        self.assertEqual(self.fx.metadata.configs['t']['evolved_schema_version'], 0)

    def test_cancel_inside_history_update_rolls_back_schema_transaction(self):
        def cancel(sql, params):
            if sql.startswith('UPDATE cdc_schema_history'):
                self.fx.remote['state'].update(life_cycle_state='TERMINATED', result_state='CANCELED')
        self.fx.metadata.before_update = cancel
        with self.assertRaises(ContractError):self.fx.run_candidate()
        self.assertEqual(self.fx.metadata.sources['t']['evolved_version'], 0)
        self.assertTrue(all(e.get('schema_evolved', 0) == 0 for e in self.fx.metadata.pending['t']))

    def test_owner_loss_inside_progress_rolls_back_progress_not_prior_schema(self):
        def lose(sql, params):
            if sql.startswith('UPDATE cdc_dwd_table'):
                self.fx.db.db.execute('UPDATE cdc_cloud_target_lease SET owner_binding=NULL')
        self.fx.metadata.before_update = lose
        with self.assertRaises(ContractError):self.fx.run_candidate()
        self.assertEqual(self.fx.metadata.sources['t']['evolved_version'], 2)
        self.assertEqual(self.fx.metadata.configs['t']['evolved_schema_version'], 0)

    def test_cancel_last_progress_rolls_back_only_last_transaction(self):
        def cancel(sql, params):
            if sql.startswith('UPDATE cdc_dwd_table') and params[1] == 2:
                self.fx.remote['state'].update(life_cycle_state='TERMINATED', result_state='CANCELED')
        self.fx.metadata.before_update = cancel
        with self.assertRaises(ContractError):self.fx.run_candidate()
        self.assertEqual(self.fx.metadata.configs['t']['evolved_schema_version'], 2)
        self.assertEqual(self.fx.metadata.configs['u']['evolved_schema_version'], 0)

    def test_split_metadata_and_ledger_sessions_rejected_before_io(self):
        other = SqlShapeConnection(); self.addCleanup(other.db.close)
        self.fx.store = MySQLRunStore(other)
        with self.assertRaises(ContractError):self.fx.run_candidate()
        self.assertEqual(self.fx.calls, []); self.assertEqual(self.fx.events, [])

    def test_successful_guard_reuses_active_cursor_no_nested_begin(self):
        begins = []; original = self.fx.metadata.begin
        def begin():
            self.assertFalse(self.fx.db.db.in_transaction)
            begins.append(True); original()
        self.fx.metadata.begin = begin
        checks = []; guard = self.fx.store.assert_prewrite_owner_cursor
        def checked(cur, binding, run_id):
            self.assertTrue(self.fx.db.db.in_transaction)
            self.assertIs(cur, self.fx.metadata)
            result = guard(cur, binding, run_id); checks.append(True); return result
        self.fx.store.assert_prewrite_owner_cursor = checked
        self.fx.run_candidate()
        self.assertGreater(len(checks), len(begins)); self.assert_retained()

    def assert_retained(self):self.fx.assert_retained()

    def test_cursor_guard_wrong_connection_and_bad_identity_no_sql(self):
        db = SqlShapeConnection(); self.addCleanup(db.db.close)
        cur = db.cursor(); commands = len(self.fx.db.commands)
        for binding, run_id in ((True,100), (self.fx.args['frozen'].binding,True),
                               (self.fx.args['frozen'].binding,2**63)):
            with self.assertRaises(ContractError):self.fx.store.assert_prewrite_owner_cursor(cur,binding,run_id)
        with self.assertRaises(ContractError):
            self.fx.store.assert_prewrite_owner_cursor(cur,self.fx.args['frozen'].binding,100)
        self.assertEqual(len(self.fx.db.commands),commands); self.assertEqual(db.commands,[])

    def test_ledger_locks_precede_first_metadata_row_lock_each_publication(self):
        commands = []; execute = self.fx.metadata.execute
        def trace(sql, params):commands.append(sql); return execute(sql, params)
        self.fx.metadata.execute = trace
        self.fx.run_candidate()
        for i, sql in enumerate(commands):
            if sql.startswith(('UPDATE cdc_schema_', 'UPDATE cdc_dwd_table')):
                previous = commands[:i]
                ledger = max(j for j,s in enumerate(previous) if 'cdc_cloud_run' in s)
                leases = [s for s in previous[ledger+1:] if 'cdc_cloud_target_lease' in s]
                self.assertEqual(len(leases), len(self.fx.args['frozen'].binding.lease_keys))
                self.assertTrue(all(s.endswith('FOR UPDATE') for s in leases))

    def test_remote_error_after_write_rolls_back_publication(self):
        fail = []
        def mark(sql,params):
            if sql.startswith('UPDATE cdc_schema_latest'):fail.append(True)
        self.fx.metadata.before_update = mark
        transport = self.fx.args['client'].transport
        def request(*args):
            if fail:raise RuntimeError('synthetic GET outage inside transaction')
            return transport(*args)
        self.fx.args['client'].transport = request
        with self.assertRaises(RuntimeError):self.fx.run_candidate()
        self.assertEqual(self.fx.metadata.sources['t']['evolved_version'],0)
        self.assert_retained()

    def test_baseexception_at_final_guard_rolls_back_publication(self):
        fail = []
        def mark(sql,params):
            if sql.startswith('UPDATE cdc_schema_history'):fail.append(True)
        self.fx.metadata.before_update = mark
        transport = self.fx.args['client'].transport
        def request(*args):
            if fail:raise KeyboardInterrupt('synthetic abort')
            return transport(*args)
        self.fx.args['client'].transport = request
        with self.assertRaises(KeyboardInterrupt):self.fx.run_candidate()
        self.assertEqual(self.fx.metadata.sources['t']['evolved_version'],0)
        self.assert_retained()

    def test_publication_guard_before_first_schema_read(self):
        stage = self.fx.plan['stages'][0]; snapshot = Snapshot(stage['snapshot']['source'],tuple(stage['snapshot']['history']))
        columns = stage['columns']
        def reject(cur):
            self.assertIs(cur,self.fx.metadata); raise ContractError('guard rejects before metadata read')
        with self.assertRaises(ContractError):publish(self.fx.metadata,snapshot,columns,transaction_guard=reject)
        self.assertEqual(self.fx.metadata.updates,[])
        self.assertFalse(any(e[0]=='metadata' for e in self.fx.events))

    def test_invalid_guard_rejected_before_io_for_both_publications(self):
        stage = self.fx.plan['stages'][0]; snapshot = Snapshot(stage['snapshot']['source'],tuple(stage['snapshot']['history']))
        config = strict_json(self.fx.args['frozen'].config_bytes)
        captured = capture_warehouse_fixed(self.fx.metadata,config,config['tables'][0],snapshot)
        self.fx.events.clear()
        for guard in (True, {}, 'approved'):
            with self.subTest(guard=guard):
                with self.assertRaises(ContractError):publish(self.fx.metadata,snapshot,stage['columns'],transaction_guard=guard)
                with self.assertRaises(ContractError):publish_warehouse_fixed(self.fx.metadata,captured,stage['columns'],stage['columns'],transaction_guard=guard)
        self.assertEqual(self.fx.events,[])

if __name__ == '__main__':unittest.main()
