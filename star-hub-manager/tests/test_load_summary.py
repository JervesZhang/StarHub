"""上一小时加载汇总的责任表边界。"""

from __future__ import annotations

import unittest
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from app.services.load_records import summarize_load_records


class LoadSummaryResponsibilityTest(unittest.TestCase):
    @patch("app.services.load_records.cache.enabled_tables")
    def test_excludes_dwd_config_created_after_target_hour(self, enabled_tables):
        enabled_tables.return_value = [
            SimpleNamespace(
                instance_name="i012",
                schema_name="lute_os",
                table_name="orders",
                first_hour_key="2026092012",
            )
        ]
        records = [
            SimpleNamespace(
                src_instance="i012",
                src_schema="lute_os",
                src_table="orders",
                layer="dwd_hi",
                status="ok",
            )
        ]
        dwd_configs = [
            SimpleNamespace(
                src_instance="i012",
                src_schema="lute_os",
                src_table="orders",
                table_mode="hi",
                first_hour_key=None,
                created_at=datetime(2026, 9, 20, 5, 30),
            ),
            SimpleNamespace(
                src_instance="i012",
                src_schema="lute_os",
                src_table="orders",
                table_mode="di",
                # di/df 的 first_hour_key 来自源表接入时间，不能代表 DWD 配置创建时间。
                first_hour_key="2026091800",
                created_at=datetime(2026, 9, 20, 7, 5),
            ),
            SimpleNamespace(
                src_instance="i012",
                src_schema="lute_os",
                src_table="orders",
                table_mode="hf",
                first_hour_key=None,
                created_at=datetime(2026, 9, 20, 7, 10),
            ),
        ]
        record_result = MagicMock()
        record_result.all.return_value = records
        dwd_result = MagicMock()
        dwd_result.all.return_value = dwd_configs
        db = MagicMock()
        db.scalars.side_effect = [record_result, dwd_result]

        result = summarize_load_records(db, biz_hour_key="2026092014")

        self.assertEqual(result["layers"]["dwd"], {
            "ok": 1,
            "failed": 0,
            "skipped": 0,
            "total": 1,
            "enabled": 1,
        })
        self.assertEqual(result["by_schema"][0]["dwd_enabled"], 1)

    @patch("app.services.load_records.cache.enabled_tables")
    def test_includes_dwd_config_starting_at_target_hour(self, enabled_tables):
        enabled_tables.return_value = [
            SimpleNamespace(
                instance_name="i012",
                schema_name="lute_os",
                table_name="orders",
                first_hour_key="2026092012",
            )
        ]
        config = SimpleNamespace(
            src_instance="i012",
            src_schema="lute_os",
            src_table="orders",
            table_mode="hi",
            first_hour_key="2026092014",
            created_at=datetime(2026, 9, 20, 6, 30),
        )
        record_result = MagicMock()
        record_result.all.return_value = []
        dwd_result = MagicMock()
        dwd_result.all.return_value = [config]
        db = MagicMock()
        db.scalars.side_effect = [record_result, dwd_result]

        result = summarize_load_records(db, biz_hour_key="2026092014")

        self.assertEqual(result["layers"]["dwd"]["enabled"], 1)
        self.assertEqual(result["by_schema"][0]["dwd_enabled"], 1)


if __name__ == "__main__":
    unittest.main()

def test_daily_mode_excluded_even_at_last_hour():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session
    from app.models import CdcDwdTable, CdcLoadRecord
    engine = create_engine("sqlite://")
    for model in (CdcDwdTable, CdcLoadRecord):
        model.__table__.create(engine)
    source = dict(src_instance="i", src_schema="sales", src_table="orders")
    table = SimpleNamespace(instance_name="i", schema_name="sales", table_name="orders", first_hour_key=None)
    now = datetime(2026, 9, 18)
    with Session(engine) as db, patch("app.services.load_records.cache.enabled_tables", return_value=[table]):
        db.add(CdcDwdTable(**source, table_mode="di", business_db="sales", pk_columns=["id"], enabled=1, created_at=now, updated_at=now))
        db.add(CdcLoadRecord(**source, layer="dwd_di", biz_hour_key="20260920", status="ok", loaded_at=now))
        db.commit()
        before = summarize_load_records(db, biz_hour_key="2026092022")["layers"]["warehouse"]
        close = summarize_load_records(db, biz_hour_key="2026092023")["layers"]["warehouse"]
        assert before["enabled"] == before["ok"] == 0
        assert close["enabled"] == close["ok"] == 0
        from app.services.load_records import daily_load_summary
        daily = daily_load_summary(db, "20260920")
        assert daily["warehouse"]["enabled"] == daily["warehouse"]["ok"] == 1
        assert daily["by_schema"][0]["warehouse_ok"] == 1
        assert daily_load_summary(db, "20260921")["warehouse"]["ok"] == 0
