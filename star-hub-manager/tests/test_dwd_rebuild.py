"""Minimal DWD rebuild semantics for a cold init round."""
from __future__ import annotations

import importlib.util
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

MODULE_PATH = Path(__file__).resolve().parents[2] / "templates/dataphin/cdc_dwd_load/cdc_dwd_load_template.py"
SPEC = importlib.util.spec_from_file_location("cdc_dwd_rebuild_under_test", MODULE_PATH)
dwd_mod = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = dwd_mod
SPEC.loader.exec_module(dwd_mod)


def config(hour="14"):
    return SimpleNamespace(
        bizdate="20261022", bizhour=hour, biz_hour_key=f"20261022{hour}",
        instance_name="i1", src_schema="db", sr_db="ods_db", datetime_shift_hours=0,
        max_workers=8,
        day_ts_sql="str_to_date('20261022', '%Y%m%d')",
        part_ts_sql=f"str_to_date('20261022{hour}', '%Y%m%d%H')",
    )


def table(mode, first="2026102214", source="2026010100"):
    return dwd_mod.DwdTableConfig("t1", mode, "biz_db", ["id"], [], first, source)


class DwdRebuildTest(unittest.TestCase):
    def test_rebuild_only_in_selected_modes_at_start_hour(self):
        for mode in ("hf", "df", "chain", "cur"):
            with self.subTest(mode=mode):
                self.assertTrue(dwd_mod.is_rebuild_hour(config(), table(mode)))
                self.assertFalse(dwd_mod.is_rebuild_hour(config("15"), table(mode)))
        for mode in ("di", "hi"):
            self.assertFalse(dwd_mod.is_rebuild_hour(config(), table(mode)))
        self.assertFalse(dwd_mod.is_rebuild_hour(config(), table("hf", None)))

    def test_hf_chain_rebuild_does_not_need_previous_hour(self):
        for mode in ("hf", "chain"):
            self.assertIsNone(dwd_mod.previous_dwd_requirement(config(), table(mode)))
            self.assertEqual(dwd_mod.previous_dwd_requirement(config("15"), table(mode)),
                             (f"dwd_{mode}", "2026102214"))
            self.assertIsNone(dwd_mod.previous_dwd_requirement(
                config(), table(mode, None, "2026102214")))
        self.assertIsNone(dwd_mod.previous_dwd_requirement(config("23"), table(
            "df", "2026102214")))
        self.assertIsNone(dwd_mod.previous_dwd_requirement(config(), table("cur")))

    def test_rebuilt_df_checks_entire_ods_day_but_di_keeps_access_hour(self):
        rebuilt = table("df", source="2026010100")
        initial = table("df", first="2026102214", source="2026102214")
        di = table("di", first="2026102214", source="2026010100")
        self.assertEqual(dwd_mod.day_first_hour_map([rebuilt]), {"t1": "2026010100"})
        self.assertEqual(dwd_mod.day_first_hour_map([initial]), {"t1": "2026102214"})
        self.assertEqual(dwd_mod.day_first_hour_map([di]), {"t1": "2026102214"})
        self.assertEqual(dwd_mod.day_first_hour_map([table("df", source=None)]),
                         {})
        self.assertEqual(dwd_mod.day_first_hour_map([table(
            "df", first="2026102213", source="2026102214"
        )]), {"t1": "2026102213"})

    def test_day_ods_readiness_uses_source_hour_after_rebuild(self):
        conn = mock.MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchall.return_value = [
            ("t1", f"20261022{hour:02d}") for hour in range(1, 24)
        ]
        rebuilt = table("df", source="2026010100")
        initial = table("df", source="2026102214")
        self.assertEqual(dwd_mod.query_day_ods_ready(
            config("23"), ["t1"], dwd_mod.day_first_hour_map([rebuilt]), conn=conn
        ), ([], ["t1"]))
        self.assertEqual(dwd_mod.query_day_ods_ready(
            config("23"), ["t1"], dwd_mod.day_first_hour_map([initial]), conn=conn
        ), (["t1"], []))
        self.assertEqual(dwd_mod.query_day_ods_ready(
            config("23"), ["t1"], dwd_mod.day_first_hour_map([table("df", source=None)]),
            conn=conn,
        ), ([], ["t1"]))

    def test_run_checks_di_and_rebuilt_df_independently_for_same_source(self):
        cfg = config("23")
        cfg.readiness_poll_interval_sec = 1
        cfg.readiness_wait_timeout_sec = 0
        cfg.continue_on_table_error = False
        di = table("di", first="2026102217")
        df = table("df", first="2026102214", source="2026010100")
        checked_hours = []

        def day_ready(_cfg, tables, first_hours):
            if not tables:
                return [], []
            self.assertEqual(tables, ["t1"])
            checked_hours.append(first_hours["t1"])
            return (["t1"], []) if first_hours["t1"] == "2026102217" else ([], ["t1"])

        def predecessor_ready(_cfg, ready):
            return ({(d.src_table, d.table_mode) for d in ready}, {})

        def load(_cfg, ready):
            self.assertEqual([d.table_mode for d in ready], ["di"])
            return [dwd_mod.TableLoadResult("t1", "di", "ok")]

        with mock.patch.object(dwd_mod, "binlog_schema_ready", return_value=True), \
             mock.patch.object(dwd_mod, "ensure_dwd_schema"), \
             mock.patch.object(dwd_mod, "query_prior_dwd_loads", return_value={}), \
             mock.patch.object(dwd_mod, "query_ods_ready", return_value=([], [])), \
             mock.patch.object(dwd_mod, "query_day_ods_ready", side_effect=day_ready), \
             mock.patch.object(dwd_mod, "query_previous_dwd_ready", side_effect=predecessor_ready), \
             mock.patch.object(dwd_mod, "load_dwd_tables", side_effect=load) as batch, \
             mock.patch.object(dwd_mod, "persist_load_records"):
            result = dwd_mod.run(cfg, [di, df])
        self.assertEqual(checked_hours, ["2026102217", "2026010100"])
        batch.assert_called_once()
        self.assertEqual([r.status for r in result], ["ok", "failed"])

    def test_non_rebuild_mode_and_following_hour_do_not_clear(self):
        sr = mock.MagicMock()
        for cfg, dwd in [(config(), table("di")), (config("15"), table("hf"))]:
            dwd_mod.clear_rebuild_table(sr, cfg, dwd)
        sr.execute.assert_not_called()

    def test_empty_source_still_clears_hf_cur_chain_before_skip(self):
        for mode in ("hf", "cur", "chain"):
            with self.subTest(mode=mode):
                sr = mock.MagicMock()
                sr.fetchall.return_value = []
                with mock.patch.object(dwd_mod, "StarRocksClient", return_value=sr), \
                     mock.patch.object(dwd_mod, "load_success_columns", return_value=["id"]):
                    result = dwd_mod._load_one_impl(config(), table(mode))
                self.assertEqual(result.status, "skipped")
                sr.execute.assert_called_once_with(
                    f"TRUNCATE TABLE `biz_db`.`ods_cdc_db__t1_i1_{mode}`")

    def test_df_clear_before_yesterday_backfill_even_with_no_snapshot_rows(self):
        sr = mock.MagicMock()
        sr.execute.side_effect = [0, 0]
        with mock.patch.object(dwd_mod, "StarRocksClient", return_value=sr), \
             mock.patch.object(dwd_mod, "load_success_columns", return_value=["id"]), \
             mock.patch.object(dwd_mod, "ensure_source_columns"), \
             mock.patch.object(dwd_mod, "load_datetime_shift_columns", return_value=set()), \
             mock.patch.object(dwd_mod, "build_di_df_first_access_sql", return_value="INSERT TEST"), \
             mock.patch.object(dwd_mod, "load_one", side_effect=dwd_mod._load_one_impl), \
             mock.patch.object(dwd_mod, "backfill_yesterday_r", side_effect=dwd_mod._backfill_yesterday_r_impl):
            result = dwd_mod._backfill_yesterday_r_impl(config(), table("df"))
        self.assertEqual(result.status, "skipped")
        self.assertEqual([call.args[0] for call in sr.execute.call_args_list],
                         ["TRUNCATE TABLE `biz_db`.`ods_cdc_db__t1_i1_df`", "INSERT TEST"])

    def test_df_at_23_clears_only_once_before_backfill_and_today(self):
        sr = mock.MagicMock()
        sr.execute.side_effect = [0, 0]
        sr.fetchall.return_value = []
        with mock.patch.object(dwd_mod, "StarRocksClient", return_value=sr), \
             mock.patch.object(dwd_mod, "load_success_columns", return_value=["id"]), \
             mock.patch.object(dwd_mod, "ensure_source_columns"), \
             mock.patch.object(dwd_mod, "load_datetime_shift_columns", return_value=set()), \
             mock.patch.object(dwd_mod, "build_di_df_first_access_sql", return_value="INSERT TEST"), \
             mock.patch.object(dwd_mod, "load_one", side_effect=dwd_mod._load_one_impl), \
             mock.patch.object(dwd_mod, "backfill_yesterday_r", side_effect=dwd_mod._backfill_yesterday_r_impl):
            result = dwd_mod.process_dwd_table(config("23"), table("df", "2026102223"))
        self.assertEqual(result.status, "skipped")
        self.assertEqual([call.args[0] for call in sr.execute.call_args_list],
                         ["TRUNCATE TABLE `biz_db`.`ods_cdc_db__t1_i1_df`", "INSERT TEST"])


if __name__ == "__main__":
    unittest.main()
