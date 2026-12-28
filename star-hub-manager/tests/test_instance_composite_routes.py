from __future__ import annotations

import unittest
from unittest.mock import MagicMock, patch

from fastapi import HTTPException

from app.routers import instances
from app.schemas import (
    DwdTableBatchCreate,
    DwdTableCreate,
    SchemaCreate,
    SchemaEnable,
    TablesPatch,
)


def ods(table: str = "orders", mode: str = "di") -> DwdTableCreate:
    return DwdTableCreate(
        src_table=table,
        table_mode=mode,
        business_db="ods",
        pk_columns=["id"],
    )


class CompositeInstanceRouteTest(unittest.TestCase):
    def setUp(self):
        self.db = MagicMock()

    def test_patch_preflight_failure_happens_before_any_mutation(self):
        body = TablesPatch(add=["orders"], ods_tables=[ods()])
        with (
            patch.object(instances, "_enabled_table_names", return_value=set()),
            patch.object(instances, "_preflight_ods_tables", side_effect=ValueError("bad ods")) as preflight,
            patch.object(instances.catalog, "patch_tables") as patch_tables,
            patch.object(instances, "_create_ods_tables") as create_ods,
        ):
            with self.assertRaises(HTTPException):
                instances.patch_tables("mysql_a", "sales", body, self.db, MagicMock())
        preflight.assert_called_once()
        patch_tables.assert_not_called()
        create_ods.assert_not_called()

    def test_patch_executes_onboarding_and_ods_in_one_backend_request(self):
        body = TablesPatch(add=["orders"], remove=["legacy"], skip_init_tables=["orders"], ods_tables=[ods()])
        events: list[str] = []
        with (
            patch.object(instances, "_enabled_table_names", return_value={"legacy"}),
            patch.object(instances, "_preflight_ods_tables", side_effect=lambda *a, **k: events.append("preflight")) as preflight,
            patch.object(instances.catalog, "patch_tables", side_effect=lambda *a, **k: events.append("onboard") or {"tables": ["orders"]}) as patch_tables,
            patch.object(instances, "_create_ods_tables", side_effect=lambda *a, **k: events.append("ods") or [{"src_table": "orders"}]),
        ):
            result = instances.patch_tables("mysql_a", "sales", body, self.db, MagicMock())
        self.assertEqual(["preflight", "onboard", "ods"], events)
        self.assertEqual(1, result["ods_created"])
        self.assertEqual([{"src_table": "orders"}], result["ods_tables"])
        preflight.assert_called_once_with(self.db, "mysql_a", "sales", body.ods_tables, {"orders"})
        patch_tables.assert_called_once_with(
            self.db, "mysql_a", "sales", ["orders"], ["legacy"], skip_init_tables=["orders"]
        )

    def test_skip_init_must_be_a_subset_of_selected_tables(self):
        for model, fields in (
            (SchemaCreate, {"schema_name": "sales", "tables": ["orders"]}),
            (SchemaEnable, {"tables": ["orders"]}),
            (TablesPatch, {"add": ["orders"], "remove": ["legacy"]}),
        ):
            with self.subTest(model=model.__name__):
                self.assertEqual(model(**fields).skip_init_tables, [])
                body = model(**fields, skip_init_tables=["orders", "orders"])
                self.assertEqual(body.skip_init_tables, ["orders"])
                with self.assertRaisesRegex(ValueError, "skip_init_tables"):
                    model(**fields, skip_init_tables=["legacy"])

    def test_patch_can_create_ods_for_existing_onboarded_table_without_connector_change(self):
        body = TablesPatch(ods_tables=[ods()])
        with (
            patch.object(instances, "_enabled_table_names", return_value={"orders"}),
            patch.object(instances, "_preflight_ods_tables"),
            patch.object(instances.catalog, "patch_tables") as patch_tables,
            patch.object(instances, "_create_ods_tables", return_value=[{"src_table": "orders"}]),
        ):
            result = instances.patch_tables("mysql_a", "sales", body, self.db, MagicMock())
        patch_tables.assert_not_called()
        self.assertFalse(result["queued"])
        self.assertEqual(1, result["ods_created"])

    def test_create_and_enable_preflight_before_connector_mutation(self):
        create_body = SchemaCreate(schema_name="sales", tables=["orders"], ods_tables=[ods()])
        enable_body = SchemaEnable(tables=["orders"], ods_tables=[ods()])
        with self.assertRaises(HTTPException) as raised:
            instances.create_schema("mysql_a", create_body, self.db, MagicMock())
        self.assertEqual(400, raised.exception.status_code)
        self.assertIn("POST /api/v1/jobs", str(raised.exception.detail))
        with self.assertRaises(HTTPException) as enable_raised:
            instances.enable_schema("mysql_a", "sales", enable_body, self.db, MagicMock())
        self.assertEqual(400, enable_raised.exception.status_code)
        self.assertIn("POST /api/v1/jobs/{job_id}/enable", str(enable_raised.exception.detail))

    def test_batch_dwd_create_preflights_and_creates_all_items_once(self):
        body = DwdTableBatchCreate(tables=[ods("orders"), ods("customers", "cur")])
        with (
            patch.object(instances, "_enabled_table_names", return_value={"orders", "customers"}),
            patch.object(instances, "_preflight_ods_tables") as preflight,
            patch.object(
                instances,
                "_create_ods_tables",
                return_value=[{"src_table": "orders"}, {"src_table": "customers"}],
            ) as create_ods,
            patch.object(instances, "attach_user_display_names", side_effect=lambda db, items, fields: items),
        ):
            result = instances.create_dwd_table_batch("mysql_a", "sales", body, self.db, MagicMock())
        preflight.assert_called_once_with(
            self.db,
            "mysql_a",
            "sales",
            body.tables,
            {"orders", "customers"},
        )
        create_ods.assert_called_once_with(self.db, "mysql_a", "sales", body.tables)
        self.assertEqual(2, result["created"])
        self.assertEqual(2, len(result["items"]))


if __name__ == "__main__":
    unittest.main()
