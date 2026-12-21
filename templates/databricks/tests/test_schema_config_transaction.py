"""Synthetic MySQL non-autocommit SELECT state, NOT real server/lock evidence.

Unlike the old Metadata stand-in, the first configuration SELECT starts a
transaction. Reject nested BEGIN so implicit MySQL commit cannot be hidden.
"""
import unittest
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
import test_schema_execution as execution


class SchemaConfigTransactionTest(unittest.TestCase):
    def setUp(self):
        self.fx = execution.SchemaExecutionTest()
        self.fx.setUp(); self.addCleanup(self.fx.doCleanups)
        self.reads = []; self.nested = []; self.fail_read = False
        original_begin = self.fx.metadata.begin
        original_execute = self.fx.metadata.execute
        def begin():
            if self.fx.db.db.in_transaction:
                self.nested.append(True)
                raise ContractError('synthetic nested BEGIN would implicitly commit MySQL reads')
            return original_begin()
        def execute(sql, params):
            if sql.startswith('SELECT * FROM cdc_dwd_table'):
                # InnoDB SELECT on the dedicated non-autocommit connection.
                if not self.fx.db.db.in_transaction:begin()
                self.reads.append((params[2], self.fx.db.db.in_transaction))
                if self.fail_read and params[2] == 'u':
                    raise RuntimeError('synthetic later configuration read failure')
            return original_execute(sql, params)
        self.fx.metadata.begin = begin; self.fx.metadata.execute = execute

    def test_config_select_transaction_closed_before_next_owner_check(self):
        result = self.fx.run_candidate()
        self.assertEqual(result['scope'], 'SCHEMA_EXECUTION_CONTENT_ONLY_NOT_CLOUD_ACCEPTANCE')
        self.assertEqual(self.nested, []); self.assertFalse(self.fx.db.db.in_transaction)
        self.fx.assert_retained()

    def test_both_config_reads_in_one_explicit_transaction(self):
        self.fx.run_candidate()
        reads = [i for i, e in enumerate(self.fx.events) if e[0] == 'metadata' and e[1].startswith('SELECT * FROM cdc_dwd_table')][:2]
        self.assertEqual(self.reads[:2], [('t', True), ('u', True)])
        before = self.fx.events[:reads[0]]
        self.assertEqual(before[-1], ('begin',))
        self.assertFalse(any(e[0] in ('begin', 'commit', 'rollback') for e in self.fx.events[reads[0]+1:reads[1]]))
        self.assertEqual(self.fx.events[reads[1]+1], ('commit',))

    def test_delta_reads_and_writes_never_use_config_transaction(self):
        describe = self.fx.target.describe; execute = self.fx.target.execute
        def checked_describe(*args):
            self.assertFalse(self.fx.db.db.in_transaction)
            return describe(*args)
        def checked_execute(*args):
            self.assertFalse(self.fx.db.db.in_transaction)
            return execute(*args)
        self.fx.target.describe = checked_describe; self.fx.target.execute = checked_execute
        self.fx.run_candidate(); self.assertEqual(len(self.fx.target.writes), 4)

    def test_later_config_read_error_rolls_back_before_any_delta(self):
        self.fail_read = True
        with self.assertRaisesRegex(RuntimeError, 'later configuration'):self.fx.run_candidate()
        self.assertEqual(self.fx.events[-2:], [('rollback',), ('isolation_exit',)])
        self.assertFalse(self.fx.db.db.in_transaction)
        self.assertEqual(self.fx.target.writes, []); self.assertFalse(self.fx.target.tables)
        self.assertEqual(self.fx.metadata.updates, []); self.fx.assert_retained()

    def test_later_missing_config_rolls_back_before_any_delta(self):
        del self.fx.metadata.configs['u']
        with self.assertRaises(ContractError):self.fx.run_candidate()
        self.assertEqual(self.fx.events[-2:], [('rollback',), ('isolation_exit',)])
        self.assertFalse(self.fx.db.db.in_transaction)
        self.assertEqual(self.fx.target.writes, []); self.assertEqual(self.fx.metadata.updates, [])

    def test_config_commit_failure_prevents_delta_and_retains_owner(self):
        commit = self.fx.metadata.commit
        def failed_commit():
            if len(self.reads) == 2:raise RuntimeError('synthetic config commit lost')
            return commit()
        self.fx.metadata.commit = failed_commit
        with self.assertRaisesRegex(RuntimeError, 'config commit lost'):self.fx.run_candidate()
        self.assertFalse(self.fx.db.db.in_transaction)
        self.assertEqual(self.fx.target.writes, []); self.assertEqual(self.fx.metadata.updates, [])
        self.fx.assert_retained()

    def test_cancellation_after_config_commit_blocks_first_delta(self):
        commit = self.fx.metadata.commit
        def cancel():
            result = commit()
            if len(self.reads) == 2:
                self.fx.remote['state'].update(life_cycle_state='TERMINATED', result_state='CANCELED')
            return result
        self.fx.metadata.commit = cancel
        with self.assertRaises(ContractError):self.fx.run_candidate()
        self.assertEqual(self.fx.target.writes, []); self.assertFalse(self.fx.target.tables)
        self.assertEqual(self.fx.metadata.updates, []); self.fx.assert_retained()


if __name__ == '__main__':unittest.main()
