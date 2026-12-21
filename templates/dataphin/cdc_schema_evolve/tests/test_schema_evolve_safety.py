"""Schema-change waiting and retry safety; fake clock/client, no live services."""

import importlib.util
import json
import logging
import os
import re
import sys
import unittest
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path
from unittest.mock import MagicMock, patch

_PATH = Path(__file__).resolve().parents[1] / "cdc_schema_evolve_template.py"
_SPEC = importlib.util.spec_from_file_location("schema_evolve_safety_template", _PATH)
evolve = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = evolve
_SPEC.loader.exec_module(evolve)

CFG = evolve.EnvConfig(
    instance_name="i012", src_schema="lute_os", src_tables=["orders"],
    bizdate="20261126", bizhour="18", sr_host="sr", mysql_host="mysql", mysql_user="test",
    schema_change_wait_timeout_sec=20, schema_change_warn_after_sec=10,
)
TABLE = evolve.ods_table_name(CFG, "orders")
REF = {"db": CFG.sr_db, "table": TABLE, "job_id": "101"}
COLS = [{"name": "id", "typeName": "INT", "position": 1},
        {"name": "fee", "typeName": "INT", "position": 2}]
DWD = evolve.DwdTableConfig("orders", "hi", "edw", ["id"], [], 720)


def job(state, job_id="101", table=TABLE, msg=""):
    return {"JobId": job_id, "TableName": table, "State": state, "Msg": msg}


class Clock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        assert seconds > 0, seconds
        self.sleeps.append(seconds)
        self.now += seconds


class FakeSR:
    def __init__(self, clock, snapshots=None, columns=None):
        self.clock = clock
        self.snapshots = snapshots or [[]]
        self.columns = list(columns or [("id", "INT"), ("fee", "INT")])
        self.registry = ["id"]
        self.registry_override = None
        self.job_reads = 0
        self.ops = []
        self.execute_delay = 0
        self.execute_error = None

    def fetchall(self, sql, params=None):
        self.ops.append((self.clock.now, "fetch", sql, params))
        if sql.startswith("SHOW ALTER"):
            if callable(self.snapshots):
                rows = self.snapshots(self.clock.now, self.job_reads)
            else:
                rows = self.snapshots[min(self.job_reads, len(self.snapshots) - 1)]
            self.job_reads += 1
            if isinstance(rows, Exception):
                raise rows
            return rows
        if "SELECT column_name" in sql:
            names = self.registry if self.registry_override is None else self.registry_override
            if isinstance(names, Exception):
                raise names
            return [{"column_name": n} for n in names]
        raise AssertionError(sql)

    def execute(self, sql, params=None):
        self.ops.append((self.clock.now, "execute", sql, params))
        if sql.startswith("ALTER"):
            self.clock.now += self.execute_delay
            if self.execute_error is not None:
                error = self.execute_error
                if isinstance(error, list):
                    error = error.pop(0) if error else None
                if error:
                    raise error
            for name, typ in re.findall(r"ADD COLUMN `([^`]+)` ([A-Z]+)", sql):
                if not any(n.lower() == name.lower() for n, _ in self.columns):
                    self.columns.append((name, typ))
            for name, typ in re.findall(r"MODIFY COLUMN `([^`]+)` (INT|BIGINT|LARGEINT)", sql):
                self.columns = [(n, typ if n == name else t) for n, t in self.columns]
        elif sql.startswith("DELETE"):
            self.registry = []
        return 1

    def execute_values(self, sql, values_sql, rows):
        self.ops.append((self.clock.now, "insert", sql, rows))
        self.registry = [r[3] for r in rows]

    def list_column_types(self, db, table):
        self.ops.append((self.clock.now, "columns", table, db))
        return list(self.columns)

    def list_column_comments(self, db, table):
        return {name: "" for name, _ in self.columns}

    def get_table_comment(self, db, table):
        return ""

    def tables_exist(self, db, tables):
        return set(tables)

    def structural_alters(self):
        return [op for op in self.ops if op[1] == "execute" and op[2].startswith("ALTER")]

    def deletes(self):
        return [op for op in self.ops if op[1] == "execute" and op[2].startswith("DELETE")]


class SafetyTest(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(patch.object(evolve.time, "monotonic", self.clock.monotonic))
        self.stack.enter_context(patch.object(evolve.time, "sleep", self.clock.sleep))
        self.stack.enter_context(patch.object(evolve.LOG, "level", logging.CRITICAL))

    def submitted(self, sr, **kwargs):
        defaults = dict(deadline=self.clock.now + 20, warn_after_sec=10)
        defaults.update(kwargs)
        return evolve._wait_submitted_schema_change_finished(sr, CFG.sr_db, TABLE, set(), **defaults)

    def reconcile(self, sr, ref=REF):
        return evolve._wait_schema_change_before_reconcile(sr, CFG, CFG.sr_db, TABLE, retry_job=ref)


class SubmittedWaitTest(SafetyTest):
    def test_default_30_minutes_warns_and_keeps_waiting_until_finished(self):
        sr = FakeSR(self.clock, lambda t, n: [] if n == 0 else [job("PENDING" if t < 2400 else "FINISHED")])
        with patch.object(evolve, "SCHEMA_CHANGE_POLL_INTERVAL_SEC", 600), self.assertLogs(evolve.LOG, "WARNING") as logs:
            result = evolve._execute_ddl_wait(sr, CFG.sr_db, TABLE, "ALTER TABLE t ADD COLUMN x INT")
        self.assertEqual(result, "101")
        self.assertEqual(self.clock.now, 2400)
        self.assertEqual(len(logs.output), 1)
        self.assertIn("continue waiting for FINISHED", logs.output[0])
        self.assertEqual(len(sr.structural_alters()), 1)

    def test_all_nonfinal_states_continue_including_finished_rewriting(self):
        for state in ("PENDING", "WAITING_TXN", "RUNNING", "FINISHED_REWRITING", "unexpected", ""):
            with self.subTest(state=state):
                sr = FakeSR(self.clock, [[job(state)], [job("FINISHED")]])
                start = self.clock.now
                self.assertEqual(self.submitted(sr), "101")
                self.assertEqual(self.clock.now - start, 5)

    def test_hard_limit_records_exact_job_and_does_not_replay(self):
        sr = FakeSR(self.clock, [[], [job("PENDING")]])
        with self.assertRaises(evolve.SchemaEvolutionSafetyError) as raised:
            evolve._execute_ddl_wait(sr, CFG.sr_db, TABLE, "ALTER TABLE t ADD COLUMN x INT", cfg=CFG)
        self.assertEqual(self.clock.now, 20)
        self.assertEqual(raised.exception.schema_change_job, REF)
        self.assertIn("state=pending", str(raised.exception))
        self.assertEqual(len(sr.structural_alters()), 1)

    def test_cancelled_is_immediate_failure(self):
        sr = FakeSR(self.clock, [[job("CANCELLED", msg="failure")]])
        with self.assertRaisesRegex(evolve.SchemaEvolutionSafetyError, "CANCELLED") as raised:
            self.submitted(sr)
        self.assertEqual(raised.exception.schema_change_job, REF)
        self.assertEqual(self.clock.now, 0)

    def test_idle_soft_warning_only_once_and_hard_limit_stays_bounded(self):
        sr = FakeSR(self.clock, [[job("PENDING")]])
        with self.assertLogs(evolve.LOG, "WARNING") as logs:
            with self.assertRaises(evolve.SchemaEvolutionSafetyError) as raised:
                self.reconcile(sr, ref=None)
        self.assertEqual(len(logs.output), 1)
        self.assertIn("continue waiting", logs.output[0])
        self.assertEqual(self.clock.now, 20)
        self.assertEqual(raised.exception.schema_change_job, REF)

    def test_history_finished_is_not_current_submission(self):
        sr = FakeSR(self.clock, [[job("FINISHED", "90")]])
        with self.assertRaisesRegex(evolve.SchemaEvolutionSafetyError, "not_visible") as raised:
            evolve._wait_submitted_schema_change_finished(sr, CFG.sr_db, TABLE, {"90"}, deadline=20)
        self.assertEqual(raised.exception.schema_change_job["before_job_ids"], ["90"])

    def test_not_visible_until_finished_succeeds(self):
        sr = FakeSR(self.clock, [[], [], [job("FINISHED")]])
        self.assertEqual(self.submitted(sr), "101")
        self.assertEqual(self.clock.now, 10)

    def test_missing_known_job_and_query_failure_never_succeed(self):
        for snapshots, expected in (([[]], "missing"), ([RuntimeError("unavailable")], "query_failed")):
            with self.subTest(expected=expected):
                sr = FakeSR(self.clock, snapshots)
                with self.assertRaisesRegex(evolve.SchemaEvolutionSafetyError, expected) as raised:
                    self.submitted(sr, submitted_job_id="101")
                self.assertEqual(raised.exception.schema_change_job, REF)

    def test_disappearing_tracked_job_not_treated_as_idle(self):
        sr = FakeSR(self.clock, [[job("PENDING")], []])
        with self.assertRaisesRegex(evolve.SchemaEvolutionSafetyError, "state=missing"):
            self.submitted(sr)

    def test_multiple_new_jobs_are_ambiguous(self):
        sr = FakeSR(self.clock, [[job("FINISHED"), job("PENDING", "102")]])
        with self.assertRaisesRegex(evolve.SchemaEvolutionSafetyError, "ambiguous") as raised:
            self.submitted(sr)
        self.assertEqual(raised.exception.schema_change_job["before_job_ids"], [])

    def test_new_job_after_tracking_is_also_ambiguous(self):
        sr = FakeSR(self.clock, [[job("PENDING")], [job("FINISHED"), job("PENDING", "102")]])
        with self.assertRaisesRegex(evolve.SchemaEvolutionSafetyError, "ambiguous") as raised:
            self.submitted(sr)
        self.assertEqual(raised.exception.schema_change_job, REF)

    def test_pre_submit_wait_and_execute_time_have_independent_post_budget(self):
        def snapshots(t, count):
            if count < 3:
                return [job("PENDING" if t < 10 else "FINISHED", "90")]
            return [job("FINISHED", "90"), job("PENDING" if t < 45 else "FINISHED")]
        sr = FakeSR(self.clock, snapshots)
        sr.execute_delay = 20
        result = evolve._execute_ddl_wait(sr, CFG.sr_db, TABLE, "ALTER TABLE t ADD COLUMN x INT", cfg=CFG)
        self.assertEqual(result, "101")
        self.assertEqual(self.clock.now, 45)  # submit at 10; return at 30; complete 15s later
        self.assertEqual(len(sr.structural_alters()), 1)

    def test_in_progress_rejection_retries_only_before_submission(self):
        sr = FakeSR(self.clock, [[], [], [job("FINISHED")]])
        sr.execute_error = [RuntimeError("another schema change"), None]
        self.assertEqual(evolve._execute_ddl_wait(sr, CFG.sr_db, TABLE, "ALTER TABLE t ADD COLUMN x INT", cfg=CFG), "101")
        self.assertEqual(len(sr.structural_alters()), 2)

    def test_connection_failure_preserves_snapshot_without_fallback(self):
        for exc in (ConnectionError("lost"), TimeoutError("timed out"),
                    evolve.pymysql.OperationalError(2013, "lost connection"),
                    evolve.pymysql.InterfaceError(0, "closed")):
            with self.subTest(exc=exc):
                sr = FakeSR(self.clock)
                sr.execute_error = exc
                with self.assertRaisesRegex(evolve.SchemaEvolutionSafetyError, "outcome unknown") as raised:
                    evolve._execute_ddl_wait(sr, CFG.sr_db, TABLE, "ALTER TABLE t ADD COLUMN x INT", cfg=CFG)
                self.assertEqual(len(sr.structural_alters()), 1)
                self.assertEqual(raised.exception.schema_change_job["before_job_ids"], [])

    def test_job_metadata_missing_id_fails_closed_with_submission_reference(self):
        sr = FakeSR(self.clock, [[{"TableName": TABLE, "State": "FINISHED"}]])
        with self.assertRaisesRegex(evolve.SchemaEvolutionSafetyError, "missing JobId") as raised:
            self.submitted(sr)
        self.assertEqual(raised.exception.schema_change_job["before_job_ids"], [])

    def test_show_query_is_scoped_and_handles_case_variants(self):
        sr = FakeSR(self.clock, [[{"job id": "101", "table name": TABLE, "state": "FINISHED"},
                                job("PENDING", "999", "different_table")]])
        self.assertEqual(self.submitted(sr), "101")
        self.assertIn("WHERE TableName =", sr.ops[0][2])


class RetryReconcileTest(SafetyTest):
    def test_existing_fields_original_pending_waits_before_read_without_registry_writes(self):
        sr = FakeSR(self.clock, [[job("PENDING")], [job("FINISHED")]])
        result = evolve.apply_alter_ods(sr, CFG, "orders", COLS, None, retry_job=REF)
        self.assertEqual(self.clock.now, 5)
        self.assertNotIn("registry_verified", result)
        self.assertEqual(result["errors"], [])
        self.assertEqual(sr.registry, ["id"])
        self.assertEqual(sr.structural_alters(), [])
        self.assertTrue(all(op[0] >= 5 for op in sr.ops if op[1] in {"columns", "insert"}))
        self.assertEqual(sr.deletes(), [])

    def test_finished_original_does_not_write_registry(self):
        sr = FakeSR(self.clock, [[job("FINISHED")]])
        result = evolve.apply_alter_ods(sr, CFG, "orders", COLS, None, retry_job=REF)
        self.assertNotIn("registry_verified", result)
        self.assertEqual(result["errors"], [])
        self.assertEqual(sr.structural_alters(), [])
        self.assertEqual(sr.deletes(), [])
        self.assertEqual(self.clock.now, 0)

    def test_cancelled_or_missing_original_blocks_even_when_fields_exist(self):
        for snapshots in ([[job("CANCELLED")]], [[]], [[job("FINISHED", "102")]]):
            with self.subTest(snapshots=snapshots):
                sr = FakeSR(self.clock, snapshots)
                with self.assertRaises(evolve.SchemaEvolutionSafetyError):
                    evolve.apply_alter_ods(sr, CFG, "orders", COLS, None, retry_job=REF)
                self.assertEqual(sr.deletes(), [])
                self.assertEqual(sr.structural_alters(), [])
                self.assertFalse(any(op[1] == "columns" for op in sr.ops))

    def test_no_old_note_still_waits_for_current_active_job(self):
        sr = FakeSR(self.clock, [[job("PENDING")], [job("FINISHED")]])
        result = evolve.apply_alter_ods(sr, CFG, "orders", COLS, None)
        self.assertNotIn("registry_verified", result)
        self.assertEqual(result["errors"], [])
        self.assertEqual(self.clock.now, 5)
        self.assertEqual(sr.structural_alters(), [])

    def test_active_job_disappearing_or_cancelled_blocks_reconcile(self):
        for final in ([], [job("CANCELLED")]):
            with self.subTest(final=final):
                sr = FakeSR(self.clock, [[job("PENDING")], final])
                with self.assertRaises(evolve.SchemaEvolutionSafetyError):
                    self.reconcile(sr, ref=None)

    def test_historical_cancelled_job_is_not_this_submission(self):
        sr = FakeSR(self.clock, [[job("CANCELLED", "90"), job("FINISHED")]])
        self.reconcile(sr)
        self.assertEqual(self.clock.now, 0)

    def test_retry_unresolved_snapshot_identifies_original_without_replaying(self):
        sr = FakeSR(self.clock, [[job("FINISHED", "90"), job("PENDING")],
                                [job("FINISHED", "90"), job("FINISHED")]])
        ref = {"db": CFG.sr_db, "table": TABLE, "before_job_ids": ["90"]}
        result = evolve.apply_alter_ods(sr, CFG, "orders", COLS, None, retry_job=ref)
        self.assertNotIn("registry_verified", result)
        self.assertEqual(result["errors"], [])
        self.assertEqual(sr.structural_alters(), [])

    def test_invalid_job_reference_never_reads_columns_or_deletes(self):
        for ref in ({**REF, "db": "other"}, {**REF, "table": "other"},
                    {**REF, "job_id": "bad"}, {**REF, "job_id": 101},
                    {**REF, "before_job_ids": []}, {"db": CFG.sr_db, "table": TABLE}):
            with self.subTest(ref=ref):
                sr = FakeSR(self.clock)
                with self.assertRaisesRegex(evolve.SchemaEvolutionSafetyError, "invalid or mismatched"):
                    self.reconcile(sr, ref=ref)
                self.assertEqual(sr.ops, [])

    def test_partial_existing_columns_adds_only_missing_columns(self):
        sr = FakeSR(self.clock, [[], [], [job("FINISHED")]], columns=[("id", "INT")])
        result = evolve.apply_alter_ods(sr, CFG, "orders", COLS, None)
        self.assertNotIn("registry_verified", result)
        self.assertEqual(result["errors"], [])
        self.assertEqual(len(sr.structural_alters()), 1)
        self.assertIn("ADD COLUMN `fee` INT", sr.structural_alters()[0][2])
        self.assertNotIn("ADD COLUMN `id`", sr.structural_alters()[0][2])




class PendingRetryTest(SafetyTest):
    def work(self, note=None):
        return dict(config=dict(evolved_version=0, target_columns_json=[]),
                    upstream=dict(version=1, columns_json=COLS, primary_keys=[], table_comment=""),
                    history_ids=[1], history_notes=[note], table="orders", mode=None)

    def run_metadata(self, sr, note=None):
        runtime = evolve.schema_metadata_runtime
        with (patch.object(runtime, "capture", return_value=self.work(note)),
              patch.object(evolve, "load_dwd_table_configs", return_value=[]),
              patch.object(runtime, "sync_comments", return_value=dict(verified=True, errors=[])),
              patch.object(runtime, "physical_targets", return_value=[{"column_name": "id"}]) as verify,
              patch.object(runtime, "recover_retained_types", return_value={}),
              patch.object(runtime, "publish") as publish,
              patch.object(runtime, "record_failure") as audit):
            sr.tables_exist = MagicMock(return_value={TABLE})
            failures = evolve.evolve_mysql_metadata(CFG, sr)
            return failures, verify, publish, audit

    def test_timeout_keeps_job_reference_and_does_not_publish(self):
        sr = FakeSR(self.clock, [[], [], [job("PENDING")]], columns=[("id", "INT")])
        failures, verify, publish, audit = self.run_metadata(sr)
        self.assertTrue(failures)
        publish.assert_not_called()
        self.assertEqual(audit.call_args.args[2].schema_change_job, REF)
        self.assertEqual(len(sr.structural_alters()), 1)
        self.assertEqual(sr.deletes(), [])

    def test_retry_finishes_original_without_duplicate_add(self):
        sr = FakeSR(self.clock, [[job("PENDING")], [job("FINISHED")]])
        failures, verify, publish, audit = self.run_metadata(sr, {"schema_change_job": REF})
        self.assertEqual(failures, [])
        verify.assert_called_once()
        publish.assert_called_once()
        audit.assert_not_called()
        self.assertEqual(sr.structural_alters(), [])
        self.assertEqual(sr.deletes(), [])

    def test_cancelled_or_missing_original_never_publishes(self):
        for snapshot in ([job("CANCELLED")], [], [job("FINISHED", "102")]):
            with self.subTest(snapshot=snapshot):
                sr = FakeSR(self.clock, [snapshot])
                failures, verify, publish, audit = self.run_metadata(sr, {"schema_change_job": REF})
                self.assertTrue(failures)
                publish.assert_not_called()
                self.assertEqual(audit.call_args.args[2].schema_change_job, REF)
                self.assertEqual(sr.structural_alters(), [])

    def test_invalid_previous_note_blocks_before_physical_reads(self):
        for note in ("{invalid", {"errors": ["submitted schema change FINISHED not confirmed ingestion_cdc.t job=None state=not_visible"]}):
            with self.subTest(note=note):
                sr = FakeSR(self.clock)
                failures, verify, publish, audit = self.run_metadata(sr, note)
                self.assertTrue(failures)
                publish.assert_not_called()
                self.assertEqual(sr.structural_alters(), [])
                self.assertFalse(any(op[1] == "columns" for op in sr.ops))

    def test_main_reports_failed_evolution_without_global_load_dependency(self):
        with (patch.object(evolve.EnvConfig, "from_env", return_value=CFG),
              patch.object(evolve, "StarRocksClient"),
              patch.object(evolve, "evolve_mysql_metadata", return_value=[("orders", "binlog", "failed")])):
            self.assertEqual(evolve.main(), 2)

    def test_note_parsing_structured_legacy_cancelled_and_empty(self):
        parse = evolve._retry_schema_change_job_from_note
        self.assertEqual(parse({"schema_change_job": REF}), REF)
        self.assertEqual(parse({"errors": f"submitted schema change CANCELLED {CFG.sr_db}.{TABLE} job=101 msg=bad"}), REF)
        for value in (None, "", "{}", {"errors": ["unsupported type"]}):
            with self.subTest(value=value):
                self.assertIsNone(parse(value))
        for value in ("[1]", "null", {"schema_change_job": None}, {"errors": [
                f"submitted schema change FINISHED not confirmed {CFG.sr_db}.{TABLE} job=101",
                f"submitted schema change FINISHED not confirmed {CFG.sr_db}.{TABLE} job=102"]}):
            with self.subTest(value=value), self.assertRaises(evolve.SchemaEvolutionSafetyError):
                parse(value)


class ConfigPropagationTest(SafetyTest):
    def test_configuration_defaults_and_optional_env_override(self):
        env = {"SRC_INSTANCE": "i012", "SRC_SCHEMA": "lute_os", "BIZDATE": "20261126",
               "BIZHOUR": "18", "SR_HOST": "sr", "SR_USER": "test", "SR_DB": "ingestion_cdc",
               "MYSQL_HOST": "mysql", "MYSQL_USER": "test"}
        with patch.dict(os.environ, env, clear=True), patch.object(evolve, "load_enabled_src_tables", return_value=["orders"]):
            cfg = evolve.EnvConfig.from_env()
            self.assertEqual(cfg.schema_change_wait_timeout_sec, 7200)
            self.assertEqual(cfg.schema_change_warn_after_sec, 1800)
            with patch.dict(os.environ, {"SCHEMA_CHANGE_WAIT_TIMEOUT_SEC": "10800", "schema_change_warn_after_sec": "2400"}):
                cfg = evolve.EnvConfig.from_env()
                self.assertEqual(cfg.schema_change_wait_timeout_sec, 10800)
                self.assertEqual(cfg.schema_change_warn_after_sec, 2400)
            with patch.dict(os.environ, {"SCHEMA_CHANGE_WAIT_TIMEOUT_SEC": "bad"}):
                with self.assertRaisesRegex(ValueError, "illegal int"):
                    evolve.EnvConfig.from_env()

    def test_platform_value_takes_precedence_and_blank_uses_default(self):
        with patch.dict(os.environ, {"SCHEMA_CHANGE_WAIT_TIMEOUT_SEC": "10800"}, clear=True):
            self.assertEqual(evolve.parse_int("9000", name="schema_change_wait_timeout_sec", default=7200), 9000)
            self.assertEqual(evolve.parse_int("", name="schema_change_wait_timeout_sec", default=7200), 7200)

    def test_configuration_limits_are_validated(self):
        CFG.validate()
        for changes in ({"schema_change_wait_timeout_sec": 0}, {"schema_change_wait_timeout_sec": -1},
                        {"schema_change_warn_after_sec": 0}, {"schema_change_warn_after_sec": -1},
                        {"schema_change_warn_after_sec": 20}, {"schema_change_warn_after_sec": 21}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                replace(CFG, **changes).validate()

    def test_ods_wrapper_passes_config(self):
        sr = FakeSR(self.clock)
        with patch.object(evolve, "_execute_ddl_wait") as execute:
            evolve._alter_ods_and_wait(sr, CFG, "orders", "sql")
        execute.assert_called_once_with(sr, CFG.sr_db, TABLE, "sql", cfg=CFG)

    def test_dwd_batch_and_fallback_add_and_widen_pass_config(self):
        sr = FakeSR(self.clock, columns=[("id", "INT")])
        def execute(*args, **kwargs):
            if "," in args[3]:
                raise RuntimeError("batch unsupported")
            return "101"
        with patch.object(evolve, "_execute_ddl_wait", side_effect=execute) as ddl:
            note = evolve.apply_alter_dwd(sr, CFG, DWD,
                [("id", "BIGINT"), ("a", "INT"), ("b", "INT"), ("c", "INT")], {}, None)
        self.assertFalse(note["errors"])
        self.assertGreaterEqual(ddl.call_count, 5)
        self.assertTrue(all(call.kwargs.get("cfg") is CFG for call in ddl.call_args_list))

    def test_dwd_batch_and_fallback_widens_pass_config(self):
        sr = FakeSR(self.clock)
        def execute(*args, **kwargs):
            if "," in args[3]:
                raise RuntimeError("batch unsupported")
            return "101"
        with patch.object(evolve, "_execute_ddl_wait", side_effect=execute) as ddl:
            note = evolve.apply_alter_dwd(sr, CFG, DWD, [("id", "BIGINT"), ("fee", "BIGINT")], {}, None)
        self.assertFalse(note["errors"])
        self.assertEqual(ddl.call_count, 3)
        self.assertTrue(all(call.kwargs.get("cfg") is CFG for call in ddl.call_args_list))

    def test_dwd_submitted_timeout_does_not_fallback_and_replay(self):
        physical = evolve.dwd_table_name(CFG, "orders", "hi")
        sr = FakeSR(self.clock, [[], [], [job("PENDING", table=physical)]], columns=[("id", "INT")])
        with self.assertRaises(evolve.SchemaEvolutionSafetyError):
            evolve.apply_alter_dwd(sr, CFG, DWD, [("id", "INT"), ("a", "INT"), ("b", "INT")], {}, None)
        self.assertEqual(len(sr.structural_alters()), 1)

    def test_dwd_no_diff_waits_for_active_job_before_read(self):
        physical = evolve.dwd_table_name(CFG, "orders", "hi")
        sr = FakeSR(self.clock, [[job("PENDING", table=physical)], [job("FINISHED", table=physical)]])
        note = evolve.apply_alter_dwd(sr, CFG, DWD, [("id", "INT"), ("fee", "INT")], {}, None)
        self.assertFalse(note["dwd_altered"])
        self.assertEqual(self.clock.now, 5)
        self.assertEqual(sr.structural_alters(), [])
        self.assertTrue(all(op[0] >= 5 for op in sr.ops if op[1] == "columns"))

    def test_chain_existing_column_waits_before_read_and_new_column_passes_config(self):
        dwd = replace(DWD, table_mode="chain")
        physical = evolve.dwd_table_name(CFG, "orders", "chain")
        sr = FakeSR(self.clock, [[job("PENDING", table=physical)], [job("FINISHED", table=physical)]],
                    columns=[("id", "INT"), (evolve.CHAIN_ROW_HASH_COL, "VARCHAR(32)")])
        evolve.ensure_chain_row_hash_column(sr, dwd, physical, cfg=CFG)
        self.assertEqual(self.clock.now, 5)
        self.assertEqual(sr.structural_alters(), [])
        sr.columns = [("id", "INT")]
        with patch.object(evolve, "_execute_ddl_wait") as execute:
            evolve.ensure_chain_row_hash_column(sr, dwd, physical, cfg=CFG)
        self.assertIs(execute.call_args.kwargs["cfg"], CFG)

    def test_sync_dwd_target_passes_config_to_chain(self):
        physical = evolve.dwd_table_name(CFG, "orders", "hi")
        sr = FakeSR(self.clock)
        with patch.object(evolve, "apply_alter_dwd", return_value={}), \
                patch.object(evolve, "apply_dwd_partition_live"), \
                patch.object(evolve, "ensure_chain_row_hash_column") as chain:
            evolve._sync_one_dwd_target(sr, CFG, DWD, [("id", "INT")], {}, None, {f"edw.{physical}"})
        chain.assert_called_once_with(sr, DWD, physical, cfg=CFG)


class CanonicalPhysicalTypeTest(unittest.TestCase):
    def test_matches_registry_audit_normalize_contract(self):
        runtime = evolve.schema_metadata_runtime
        cases = (
            ("bigint(20) unsigned", "LARGEINT"),
            ("BIGINT UNSIGNED", "LARGEINT"),
            ("largeint(40)", "LARGEINT"),
            ("bigint(20)", "BIGINT"),
            ("int(11)", "INT"),
            ("varchar(65533)", "STRING"),
            ("bool", "BOOLEAN"),
            ("decimal(20, 4)", "DECIMAL(20,4)"),
            ("int(11) unsigned", "INT(11)UNSIGNED"),
            ("bigint(19) unsigned", "BIGINT(19)UNSIGNED"),
        )
        for actual, expected in cases:
            with self.subTest(actual=actual):
                self.assertEqual(runtime._canonical_physical_type(actual), expected)


class MetadataCompatibleBooleanTinyintTest(unittest.TestCase):
    def test_legacy_tinyint1_boolean_mapping_is_kept_both_ways(self):
        # 历史 TINYINT(1)→BOOLEAN 误映射的实物，与修复后 TINYINT 映射双向兼容。
        self.assertTrue(evolve._metadata_compatible("BOOLEAN", "TINYINT"))
        self.assertTrue(evolve._metadata_compatible("TINYINT", "BOOLEAN"))
        self.assertTrue(evolve._metadata_compatible("BOOLEAN", "tinyint(4)"))
        self.assertFalse(evolve._metadata_compatible("BOOLEAN", "INT"))


if __name__ == "__main__":
    unittest.main()


class MissingTargetRetryTest(SafetyTest):
    def test_missing_target_does_not_bypass_original_failed_job_with_create(self):
        sr = FakeSR(self.clock, [[]])
        runtime = evolve.schema_metadata_runtime
        with (patch.object(runtime, "capture", return_value=PendingRetryTest.work(self, {"schema_change_job": REF})),
              patch.object(evolve, "load_dwd_table_configs", return_value=[]),
              patch.object(runtime, "record_failure"),
              patch.object(runtime, "publish") as publish,
              patch.object(evolve, "create_ods_table") as create):
            sr.tables_exist = MagicMock(return_value=set())
            failures = evolve.evolve_mysql_metadata(CFG, sr)
            self.assertTrue(failures)
            create.assert_not_called()
            publish.assert_not_called()
            sr.tables_exist.assert_not_called()
