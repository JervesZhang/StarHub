"""hi/di/hf/df SQL content contracts only; no SQL Warehouse execution."""
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.warehouse_modes_candidate import build_warehouse_mode_plan, SCOPE


class WarehouseModesCandidateTest(unittest.TestCase):
    def plan(self, mode='hi', **overrides):
        values = dict(mode=mode, ods_table='c.binlog.orders', target_table='c.warehouse.orders_' + str(mode),
                      columns=[dict(column_name='id', target_type='BIGINT'),
                               dict(column_name='value', target_type='STRING')],
                      primary_keys=['id'], hour_key='2026121423', baseline_hour='2026120100',
                      complete_history=True)
        values.update(overrides)
        return build_warehouse_mode_plan(**values)

    def test_all_four_modes_generate_partition_overwrite(self):
        for mode in ('hi', 'di', 'hf', 'df'):
            with self.subTest(mode=mode):
                plan = self.plan(mode)
                column = 'dh' if mode in ('hi', 'hf') else 'ds'
                value = '2026121423' if column == 'dh' else '20261214'
                self.assertEqual(plan.partition_column, column)
                self.assertEqual(plan.partition_value, value)
                self.assertIn(f"REPLACE WHERE `{column}`='{value}'", plan.overwrite_sql)
                self.assertEqual(plan.scope, SCOPE)

    def test_incremental_selects_only_window_changes(self):
        for mode, start in [('hi', '2026121423'), ('di', '2026121400')]:
            plan = self.plan(mode)
            self.assertIn('WHERE EXISTS (SELECT 1 FROM (SELECT * FROM', plan.select_sql)
            self.assertIn(f"WHERE __landing_hour>='{start}' AND __landing_hour<='2026121423') AS changed",
                          plan.select_sql)
            self.assertTrue(plan.select_sql.endswith('changed.`id`=replay_state.`id`)'))

    def test_late_older_coordinate_changes_use_key_membership_not_winner_hour(self):
        sql = self.plan('hi').select_sql
        self.assertNotIn("AS replay_state WHERE __landing_hour>=", sql)
        self.assertIn('WHERE EXISTS', sql)

    def test_composite_primary_keys_have_all_join_terms(self):
        plan = self.plan('di', primary_keys=['id', 'tenant'], columns=[
            dict(column_name='id', target_type='BIGINT'),
            dict(column_name='tenant', target_type='STRING')])
        self.assertIn('changed.`id`=replay_state.`id` AND changed.`tenant`=replay_state.`tenant`',
                      plan.select_sql)

    def test_full_snapshot_does_not_filter_unchanged_keys(self):
        for mode in ('hf', 'df'):
            self.assertTrue(self.plan(mode).select_sql.endswith('AS replay_state'))

    def test_history_is_bounded_before_ranking(self):
        sql = self.plan().select_sql
        self.assertIn("FROM (SELECT * FROM `c`.`binlog`.`orders` WHERE __landing_hour>='2026120100' "
                      "AND __landing_hour<='2026121423') AS fixed_history", sql)
        self.assertNotIn('FROM `c`.`binlog`.`orders`),', sql)

    def test_current_lifecycle_carry_and_tombstones_preserved(self):
        sql = self.plan('hf').select_sql
        self.assertIn("(__cdc_op='d') AS __is_deleted", sql)
        self.assertIn('PARTITION BY `id`,__source_epoch,__generation', sql)
        self.assertIn("named_struct('value',`value`)", sql)
        self.assertNotIn('WHERE __is_deleted=false', sql)

    def test_daily_window_respects_first_responsibility_hour(self):
        self.assertEqual(self.plan('di', baseline_hour='2026121416').window_start, '2026121416')

    def test_daily_modes_reject_partial_day(self):
        for mode in ('di', 'df'):
            with self.subTest(mode=mode), self.assertRaises(ContractError):
                self.plan(mode, hour_key='2026121416')

    def test_hour_modes_accept_any_responsibility_hour(self):
        for mode in ('hi', 'hf'):
            self.assertEqual(self.plan(mode, hour_key='2026121416').partition_value, '2026121416')

    def test_missing_or_false_history_content_rejected(self):
        for value in (False, None, 1, 'true'):
            with self.subTest(value=value), self.assertRaises(ContractError):
                self.plan(complete_history=value)

    def test_before_baseline_rejected(self):
        with self.assertRaises(ContractError):
            self.plan(baseline_hour='2026121500')

    def test_only_certified_utc_contract_supported(self):
        for timezone in ('Asia/Shanghai', None, ''):
            with self.subTest(timezone=timezone), self.assertRaises(ContractError):
                self.plan(timezone=timezone)

    def test_invalid_modes_rejected(self):
        for mode in ('cur', 'chain', 'HI', '', None):
            with self.subTest(mode=mode), self.assertRaises(ContractError):
                self.plan(mode=mode, target_table='c.s.t')

    def test_invalid_hours_rejected(self):
        for value in ('2026023023', '2026121424', None, 2026121423, '20261214'):
            with self.subTest(value=value), self.assertRaises(ContractError):
                self.plan(hour_key=value)

    def test_unsafe_identifiers_and_same_target_rejected(self):
        for target in ('c.s.t;DROP', 's.t', None, 'C.BINLOG.ORDERS'):
            with self.subTest(target=target), self.assertRaises(ContractError):
                self.plan(target_table=target)

    def test_invalid_columns_rejected(self):
        for name in ('dh', 'ds', '__landing_hour', '__latest', 'id;DROP'):
            with self.subTest(name=name), self.assertRaises(ContractError):
                self.plan(columns=[dict(column_name=name, target_type='STRING')], primary_keys=[name])
        with self.assertRaises(ContractError):
            self.plan(columns=[dict(column_name='id', target_type='BIGINT'),
                               dict(column_name='ID', target_type='BIGINT')])

    def test_bad_keys_and_types_rejected(self):
        for keys in ([], ['missing'], ['id', 'ID'], [None]):
            with self.subTest(keys=keys), self.assertRaises(ContractError):
                self.plan(primary_keys=keys)
        with self.assertRaises(ContractError):
            self.plan(columns=[dict(column_name='id', target_type='DECIMAL(99,2)')])

    def test_preflights_cover_history_lifecycle_and_partition_key(self):
        plan = self.plan('df')
        self.assertEqual(len(plan.preflight_sql), 4)
        self.assertIn("__cdc_op NOT IN ('c','u','d','r')", plan.preflight_sql[0])
        self.assertIn('count(DISTINCT __payload_hash)>1', plan.preflight_sql[1])
        self.assertIn("__previous_op='d'", plan.preflight_sql[2])
        self.assertIn('GROUP BY `ds`,`id` HAVING count(*)>1', plan.preflight_sql[3])

    def test_presence_and_revision_input_contract_checked(self):
        sql = self.plan().preflight_sql[0]
        self.assertIn('__present_columns IS NULL', sql)
        self.assertIn('__landing_revision IS NULL OR __landing_revision<1', sql)

    def test_output_keys_and_delete_marker_are_checked(self):
        sql = self.plan('df').preflight_sql[3]
        self.assertIn('`id` IS NULL', sql)
        self.assertIn("__is_deleted<>(__cdc_op='d')", sql)
        self.assertIn('UNION ALL', sql)

    def test_plan_is_immutable_content_not_a_write_operation(self):
        from dataclasses import FrozenInstanceError
        plan = self.plan()
        with self.assertRaises(FrozenInstanceError):
            plan.mode = 'hf'
        self.assertNotIn('LOCATION', plan.overwrite_sql)
        self.assertNotIn('CREATE TABLE', plan.overwrite_sql)

    def test_full_snapshot_never_reads_previous_target_partition(self):
        for mode in ('hf', 'df'):
            self.assertNotIn('`c`.`warehouse`', self.plan(mode).select_sql)

    def test_empty_input_is_still_replace_not_skip(self):
        self.assertIn('INSERT INTO', self.plan().overwrite_sql)
        self.assertNotIn('WHERE true', self.plan().overwrite_sql)
        self.assertNotIn('MERGE', self.plan().overwrite_sql)

    def test_examples_match_generator_and_are_nonexecuting(self):
        directory = Path(__file__).resolve().parents[1] / 'sql'
        for mode in ('hi', 'di', 'hf', 'df'):
            text = (directory / ('ods_warehouse_' + mode + '.sql')).read_text(encoding='utf-8')
            self.assertTrue(text.startswith('-- CANDIDATE CONTENT ONLY'))
            self.assertIn(self.plan(mode).overwrite_sql + ';', text)
            self.assertIn('NOT_WIRED_NOT_AUTHORIZED', text)


if __name__ == '__main__':
    unittest.main()
