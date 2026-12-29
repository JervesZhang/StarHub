"""DWD first-hour lifecycle rules, verified against persisted metadata."""
from __future__ import annotations

from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from app.exceptions import ConflictError
from app.models import CdcConnector, CdcDwdTable, CdcSchema, CdcTable, HubS3Source, HubJobDag
from app.schemas import DwdTableCreate, DwdTableUpdate, SchemaCreate, SchemaEnable
from app.services import catalog, dwd_tables, init_connector, onboard_tasks
from app import tz

MODES = sorted(dwd_tables.DWD_MODES)
CREATED = datetime(2026, 12, 3, 7, 24)
NOW = datetime(2026, 12, 7, 2, 24)  # 10:24 in the partition timezone.
OLD = "2026120315"
SOURCE = "2026120710"
LATER = "2026120717"


class DwdFirstHourLifecycleTest(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite:///:memory:")
        for model in (CdcSchema, CdcTable, CdcDwdTable, CdcConnector, HubS3Source, HubJobDag):
            model.__table__.create(self.engine)
        # Production sessions also disable autoflush.
        self.db = Session(self.engine, autoflush=False)
        self.addCleanup(self.engine.dispose)
        self.addCleanup(self.db.close)
        self.db.add(
            HubS3Source(
                name="landing",
                region="ap-southeast-1",
                bucket="bucket",
                auth_mode="iam_role",
                created_by="tester",
                updated_by="tester",
                created_at=CREATED,
                updated_at=CREATED,
            )
        )
        self.db.commit()
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(patch.object(dwd_tables, "now_utc_naive", return_value=NOW))
        self.stack.enter_context(patch.object(catalog, "utcnow", return_value=NOW))
        self.stack.enter_context(patch.object(tz, "partition_tz", return_value=timezone(timedelta(hours=8))))
        self.stack.enter_context(patch.object(dwd_tables, "current_operator", return_value="tester"))
        self.enqueue = self.stack.enter_context(patch.object(dwd_tables, "register_dags"))
        self.offline = self.stack.enter_context(patch.object(dwd_tables, "pause_dag"))
        self.schema = CdcSchema(
            instance_name="i1", schema_name="db", server_id=184001, init_server_id=184002,
            enabled=1, created_at=CREATED, updated_at=CREATED,
        )
        self.db.add(self.schema)
        self.db.commit()

    def source(self, name="t1", hour=SOURCE, enabled=1, deleted=False):
        row = CdcTable(
            instance_name="i1", schema_name="db", table_name=name,
            first_hour_key=hour, enabled=enabled, created_at=CREATED, updated_at=CREATED,
            deleted_at=CREATED if deleted else None,
        )
        self.db.add(row)
        self.db.commit()
        return row

    def dwd(self, mode, hour=OLD, enabled=1, deleted=False, table="t1", instance="i1", schema="db"):
        row = CdcDwdTable(
            src_instance=instance, src_schema=schema, src_table=table, table_mode=mode,
            business_db="biz", pk_columns=["id"], first_hour_key=hour, enabled=enabled,
            created_at=CREATED, updated_at=CREATED,
            deleted_at=CREATED if deleted else None,
        )
        self.db.add(row)
        self.db.commit()
        return row

    def create(self, mode, table="t1", enabled=True):
        return dwd_tables.create_dwd_table(
            self.db, "i1", "db",
            DwdTableCreate(src_table=table, table_mode=mode, business_db="biz", pk_columns=["id"], enabled=enabled),
        )

    def persisted(self, row):
        self.db.commit()
        self.db.refresh(row)
        return row.first_hour_key

    def test_new_enabled_all_modes_use_current_source_not_created_at(self):
        source = self.source()
        for mode in MODES:
            with self.subTest(mode=mode):
                self.assertEqual(self.persisted(self.create(mode)), SOURCE)
        self.assertEqual(source.first_hour_key, SOURCE)
        self.assertEqual(source.created_at, CREATED)
        self.assertEqual(self.enqueue.call_count, len(MODES))

    def test_new_disabled_all_modes_defer_boundary_until_enable(self):
        self.source()
        for mode in MODES:
            with self.subTest(mode=mode):
                row = self.create(mode, enabled=False)
                self.assertIsNone(self.persisted(row))
                dwd_tables.update_dwd_table(self.db, "i1", "db", "t1", mode, DwdTableUpdate(enabled=True))
                self.assertEqual(self.persisted(row), SOURCE)
        self.assertEqual(self.enqueue.call_count, len(MODES))

    def test_unknown_source_never_falls_back_to_created_at_or_now(self):
        self.source("legacy", hour=None)
        self.source("deleted", deleted=True)
        for name in ("legacy", "deleted", "missing"):
            for mode in MODES:
                with self.subTest(source=name, mode=mode):
                    self.assertIsNone(self.persisted(self.create(mode, table=name)))

    def test_deleted_readd_and_disabled_reenable_advance_without_regression(self):
        for operation in ("readd", "reenable"):
            for index, (hour, expected) in enumerate(((OLD, SOURCE), (SOURCE, SOURCE), (LATER, LATER), (None, SOURCE))):
                name = f"t_{operation}_{index}"
                self.source(name)
                for mode in MODES:
                    with self.subTest(operation=operation, mode=mode, prior=hour):
                        row = self.dwd(mode, hour=hour, enabled=0, deleted=operation == "readd", table=name)
                        original_id = row.id
                        if operation == "readd":
                            result = self.create(mode, table=name)
                            self.assertEqual(result.id, original_id)
                        else:
                            dwd_tables.update_dwd_table(self.db, "i1", "db", name, mode, DwdTableUpdate(enabled=True))
                        self.assertEqual(self.persisted(row), expected)
                        self.assertEqual(row.enabled, 1)
                        self.assertIsNone(row.deleted_at)
                        self.assertEqual(row.created_at, CREATED)

    def test_actual_delete_then_readd_reuses_row_and_new_source_boundary(self):
        source = self.source(hour=OLD)
        for mode in MODES:
            row = self.create(mode)
            self.db.commit()
            original_id = row.id
            dwd_tables.delete_dwd_table(self.db, "i1", "db", "t1", mode)
            self.db.commit()
            source.first_hour_key = SOURCE
            self.db.commit()
            result = self.create(mode)
            self.assertEqual(result.id, original_id)
            self.assertEqual(self.persisted(result), SOURCE)

    def test_missing_source_boundary_preserves_existing_boundary_on_reactivation(self):
        for operation in ("readd", "reenable"):
            name = f"legacy_{operation}"
            self.source(name, hour=None)
            for mode in MODES:
                row = self.dwd(mode, hour=LATER, enabled=0, deleted=operation == "readd", table=name)
                if operation == "readd":
                    self.create(mode, table=name)
                else:
                    dwd_tables.update_dwd_table(self.db, "i1", "db", name, mode, DwdTableUpdate(enabled=True))
                self.assertEqual(self.persisted(row), LATER)

    def test_disabled_readd_preserves_boundary_then_calibrates_on_enable(self):
        self.source()
        for mode in MODES:
            with self.subTest(mode=mode):
                row = self.dwd(mode, enabled=0, deleted=True)
                self.create(mode, enabled=False)
                self.assertEqual(self.persisted(row), OLD)
                self.assertEqual(row.enabled, 0)
                self.assertIsNone(row.deleted_at)
                dwd_tables.update_dwd_table(
                    self.db, "i1", "db", "t1", mode, DwdTableUpdate(enabled=True)
                )
                self.assertEqual(self.persisted(row), SOURCE)
        self.assertEqual(self.enqueue.call_count, len(MODES))

    def test_unknown_source_and_null_dwd_stay_unknown_on_reactivation(self):
        self.source(hour=None)
        for mode in MODES:
            with self.subTest(mode=mode):
                row = self.dwd(mode, hour=None, enabled=0)
                dwd_tables.update_dwd_table(
                    self.db, "i1", "db", "t1", mode, DwdTableUpdate(enabled=True)
                )
                self.assertIsNone(self.persisted(row))

    def test_edits_disable_and_repeated_enable_do_not_change_first_hour(self):
        self.source()
        for mode in MODES:
            row = self.dwd(mode)
            for body in (DwdTableUpdate(business_db="biz"), DwdTableUpdate(enabled=True), DwdTableUpdate(enabled=False)):
                with self.subTest(mode=mode, body=body):
                    dwd_tables.update_dwd_table(self.db, "i1", "db", "t1", mode, body)
                    self.assertEqual(self.persisted(row), OLD)
        self.enqueue.assert_not_called()

    def test_conflicting_create_does_not_mutate_existing_start(self):
        self.source()
        for mode in MODES:
            row = self.dwd(mode)
            with self.assertRaises(ConflictError):
                self.create(mode)
            self.assertEqual(row.first_hour_key, OLD)
        self.enqueue.assert_not_called()

    def test_source_reonboarding_advances_all_live_modes_and_scopes_to_source(self):
        self.source(enabled=0)
        selected = []
        untouched = []
        for mode in MODES:
            selected.append(self.dwd(mode))
            selected.append(self.dwd(mode, hour=None, enabled=0, table="new_source"))
            untouched.append(self.dwd(mode, deleted=True, table="t1_deleted"))
            untouched.append(self.dwd(mode, table="other"))
            untouched.append(self.dwd(mode, instance="i2"))
            untouched.append(self.dwd(mode, schema="other_db"))
        deleted_source = self.source("t1_deleted", enabled=1, deleted=True)
        catalog._enable_tables(self.db, "i1", "db", ["t1", "new_source", "t1_deleted"], NOW)
        # Bulk UPDATE must synchronize already loaded rows in this session as well.
        self.assertTrue(all(row.first_hour_key == SOURCE for row in selected))
        self.db.commit()
        for row in selected:
            self.db.refresh(row)
            self.assertEqual(row.first_hour_key, SOURCE)
            self.assertEqual(row.enabled, 0 if row.src_table == "new_source" else 1)
            self.assertEqual(row.updated_at, NOW)
            self.assertEqual(row.updated_by, "tester")
        for row in untouched:
            self.db.refresh(row)
            self.assertEqual(row.first_hour_key, OLD)
        self.assertIsNone(deleted_source.deleted_at)
        self.assertEqual(deleted_source.first_hour_key, SOURCE)
        self.enqueue.assert_not_called()

    def test_source_reonboarding_never_rewinds_later_or_equal_dwd_start(self):
        self.source(enabled=0)
        rows = [self.dwd(mode, hour=LATER if i % 2 else SOURCE) for i, mode in enumerate(MODES)]
        before = [(row.first_hour_key, row.updated_at) for row in rows]
        catalog._enable_tables(self.db, "i1", "db", ["t1"], NOW)
        self.db.commit()
        self.assertEqual([(row.first_hour_key, row.updated_at) for row in rows], before)

    def test_already_enabled_source_does_not_advance_dwd_start(self):
        source = self.source(hour=OLD)
        rows = [self.dwd(mode) for mode in MODES]
        catalog._enable_tables(self.db, "i1", "db", ["t1"], NOW)
        self.db.commit()
        self.assertEqual(source.first_hour_key, OLD)
        self.assertTrue(all(row.first_hour_key == OLD for row in rows))

    def test_mixed_source_batch_advances_only_new_or_restarted_sources(self):
        current = self.source("current", hour=OLD)
        restarted = self.source("restarted", hour=OLD, enabled=0)
        selected = []
        unchanged = []
        for mode in MODES:
            selected.append(self.dwd(mode, enabled=0, table="restarted"))
            selected.append(self.dwd(mode, hour=None, table="new_source"))
            unchanged.append(self.dwd(mode, table="current"))
        catalog._enable_tables(
            self.db, "i1", "db", ["current", "restarted", "new_source"], NOW
        )
        self.db.commit()
        self.assertEqual(current.first_hour_key, OLD)
        self.assertEqual(restarted.first_hour_key, SOURCE)
        self.assertTrue(all(row.first_hour_key == SOURCE for row in selected))
        self.assertTrue(all(row.first_hour_key == OLD for row in unchanged))
        self.assertTrue(all(row.enabled == 0 for row in selected if row.src_table == "restarted"))
        self.enqueue.assert_not_called()

    def test_pending_dwd_config_is_advanced_when_queued_source_is_added(self):
        source = self.source(enabled=0, hour=OLD)
        for mode in MODES:
            self.create(mode)  # Not flushed: like composite requests with autoflush=False.
        catalog._enable_tables(self.db, "i1", "db", ["t1"], NOW)
        self.db.commit()
        rows = self.db.scalars(select(CdcDwdTable)).all()
        self.assertEqual(source.first_hour_key, SOURCE)
        self.assertEqual([row.first_hour_key for row in rows], [SOURCE] * len(MODES))

    def test_source_and_dwd_boundary_changes_rollback_together(self):
        source = self.source(enabled=0, hour=OLD)
        rows = [self.dwd(mode) for mode in MODES]
        catalog._enable_tables(self.db, "i1", "db", ["t1"], NOW)
        self.db.rollback()
        self.assertEqual(source.first_hour_key, OLD)
        self.assertEqual(source.enabled, 0)
        self.assertTrue(all(row.first_hour_key == OLD for row in rows))

    def test_running_hour_boundary_keeps_actual_audit_time_and_later_dwd_start(self):
        started = datetime(2026, 12, 8, 2, 59, 59)  # Beijing 10:59:59.
        enabled_at = datetime(2026, 12, 8, 3, 0, 1)  # Beijing 11:00:01.
        running_hour = "2026120810"
        source = self.source(enabled=0, hour=OLD)
        rows = [self.dwd(mode) for mode in MODES]
        later_rows = [self.dwd(mode, table="later", hour="2026120811") for mode in MODES]
        catalog._enable_tables(
            self.db, "i1", "db", ["t1", "later"], enabled_at, started_at=started
        )
        self.db.commit()
        self.assertEqual(source.first_hour_key, running_hour)
        self.assertEqual(source.created_at, CREATED)
        self.assertEqual(source.updated_at, enabled_at)
        new_source = self.db.scalars(select(CdcTable).where(CdcTable.table_name == "later")).one()
        self.assertEqual(new_source.first_hour_key, running_hour)
        self.assertEqual(new_source.created_at, enabled_at)
        self.assertEqual(new_source.updated_at, enabled_at)
        for row in rows:
            self.assertEqual(row.first_hour_key, running_hour)
            self.assertEqual(row.updated_at, enabled_at)
        for row in later_rows:
            self.assertEqual(row.first_hour_key, "2026120811")
            self.assertEqual(row.updated_at, CREATED)

    def test_queued_add_crossing_hour_aligns_source_and_all_dwd_modes_through_real_init(self):
        started = datetime(2026, 12, 8, 2, 59, 59)  # Beijing 10:59:59.
        enabled_at = datetime(2026, 12, 8, 3, 0, 1)  # Beijing 11:00:01.
        running_hour = "2026120810"
        sources = [
            self.source("restarted", enabled=0, hour=OLD),
            self.source("restored", enabled=1, deleted=True, hour=OLD),
        ]
        unchanged_source = self.source("current", hour=OLD)
        names = ["restarted", "restored", "new_source", "disabled_dwd"]
        selected = []
        untouched = []
        for name in names:
            selected.extend(
                self.dwd(mode, table=name, enabled=0 if name == "disabled_dwd" else 1)
                for mode in MODES
            )
        for mode in MODES:
            untouched.append(self.dwd(mode, table="current"))
            untouched.append(self.dwd(mode, table="restarted", instance="i2"))
            untouched.append(self.dwd(mode, table="restarted", schema="other_db"))
        deleted_dwd = self.dwd("di", table="disabled_dwd", instance="deleted", deleted=True)
        self.db.add(CdcConnector(
            name="cdc2kafka-i1-db", role="source_schema", instance_name="i1", schema_name="db",
            config_json={}, created_at=CREATED, updated_at=CREATED,
        ))
        self.db.commit()
        task = SimpleNamespace(
            id=1, instance_name="i1", schema_name="db", kind=onboard_tasks.KIND_ADD_TABLES,
            tables_json={"tables": names}, operator="tester", started_at=started,
        )
        # Exercise real source metadata changes AND the real init boundary reset.
        with ExitStack() as stack:
            stack.enter_context(patch.object(catalog, "utcnow", return_value=enabled_at))
            stack.enter_context(patch.object(catalog, "topic_settings_from_config", return_value=(1, 1)))
            stack.enter_context(patch.object(catalog, "ensure_business_topics", return_value={"errors": []}))
            stack.enter_context(patch.object(catalog, "audit"))
            stack.enter_context(patch.object(catalog.connect_client, "put_config"))
            create_connector = stack.enter_context(patch.object(init_connector.connect_client, "create_connector"))
            stack.enter_context(patch.object(init_connector, "require_source_offsets"))
            stack.enter_context(patch.object(init_connector, "_render_init_config", return_value={}))
            stack.enter_context(patch.object(init_connector, "require_schema_topics", return_value={"errors": []}))
            stack.enter_context(patch.object(init_connector, "_existing_state", return_value=None))
            stack.enter_context(patch.object(init_connector, "_drop_stale_offsets"))
            stack.enter_context(patch.object(init_connector, "_require_absent_offsets_cleared"))
            saved = stack.enter_context(patch.object(onboard_tasks, "_save_running_result"))
            onboard_tasks._run_init_batch(self.db, [task])
            self.db.commit()
        create_connector.assert_called_once_with(init_connector.init_source_name("i1", "db"), {})
        saved.assert_called_once()
        for name in names:
            row = self.db.scalars(select(CdcTable).where(CdcTable.table_name == name)).one()
            self.assertEqual(row.first_hour_key, running_hour)
            self.assertEqual(row.enabled, 1)
            self.assertIsNone(row.deleted_at)
            self.assertEqual(row.updated_at, enabled_at)
            self.assertEqual(row.created_at, CREATED if row in sources else enabled_at)
        for row in selected:
            self.assertEqual(row.first_hour_key, running_hour)
            self.assertEqual(row.enabled, 0 if row.src_table == "disabled_dwd" else 1)
            self.assertEqual(row.updated_at, enabled_at)
        self.assertEqual(unchanged_source.first_hour_key, OLD)
        self.assertEqual(unchanged_source.updated_at, CREATED)
        for row in [*untouched, deleted_dwd]:
            self.assertEqual(row.first_hour_key, OLD)
            self.assertEqual(row.updated_at, CREATED)
        init_row = self.db.scalars(select(CdcConnector).where(CdcConnector.role == "source_init")).one()
        self.assertEqual(init_row.desired_state, "RUNNING")
        self.assertEqual(init_row.created_at, enabled_at)
        self.enqueue.assert_not_called()

    def test_schema_enable_and_create_reonboarding_use_same_rule(self):
        # Covers the separate schema-level onboarding path, including soft-deleted sources.
        for operation in ("enable", "create"):
            with self.subTest(operation=operation):
                self.schema.enabled = 0
                self.schema.deleted_at = CREATED if operation == "create" else None
                name = f"source_{operation}"
                self.source(name, enabled=0, deleted=True)
                rows = [self.dwd(mode, table=name, hour=LATER if mode == "di" else OLD) for mode in MODES]
                tables = [name, "incremental"] if operation == "create" else [name]
                skip = ["incremental"] if operation == "create" else [name]
                kwargs = dict(tables=tables, skip_init_tables=skip, kafka_hosts="kafka:9092", oss_endpoint="oss.example", oss_bucket="bucket", oss_region="region")
                body = SchemaEnable(**kwargs) if operation == "enable" else SchemaCreate(schema_name="db", **kwargs)
                with ExitStack() as stack:
                    stack.enter_context(patch.object(catalog, "get_instance", return_value=SimpleNamespace(name="i1", db_host="mysql", db_port=3306, db_user="cdc", db_password="secret")))
                    stack.enter_context(patch.object(catalog, "ensure_schema_server_ids", return_value=(184001, 184002)))
                    stack.enter_context(patch.object(catalog, "render_role", return_value={}))
                    stack.enter_context(patch.object(catalog, "ensure_business_topics", return_value={"errors": []}))
                    stack.enter_context(patch.object(catalog, "topic_settings_from_config", return_value=(1, 3)))
                    stack.enter_context(patch.object(catalog, "_create_or_replace_connector"))
                    stack.enter_context(patch.object(catalog, "upsert_connector_row"))
                    stack.enter_context(patch.object(catalog.connect_client, "create_connector"))
                    enqueue = stack.enter_context(patch.object(catalog, "enqueue_create_schema_task", return_value=SimpleNamespace(id=1)))
                    stack.enter_context(patch("app.services.dag_registry.replace_job_dags", return_value=[]))
                    stack.enter_context(patch.object(catalog, "audit"))
                    stack.enter_context(patch.object(catalog, "task_out", return_value={"id": 1}))
                    if operation == "enable":
                        result = catalog.enable_schema(self.db, "i1", "db", body, invalidate=False)
                        enqueue.assert_not_called()
                        self.assertIsNone(result["onboard_task"])
                    else:
                        result = catalog._upsert_schema(self.db, "i1", body, invalidate=False)
                        enqueue.assert_called_once_with(self.db, "i1", "db", [name])
                    self.assertEqual(result["tables"], tables)
                self.db.commit()
                self.assertEqual([row.first_hour_key for row in rows], [LATER if mode == "di" else SOURCE for mode in MODES])


    def test_restore_retains_success_and_refuses_target_identity_changes(self):
        from app.models import CdcLoadRecord
        CdcLoadRecord.__table__.create(self.engine)
        self.source()
        for mode in MODES:
            row = self.dwd(mode, deleted=True)
            row.evolved_version = 7
            row.evolved_table_comment = "retained"
            row.evolved_primary_keys = ["id"]
            row.evolved_columns_json = [{"name": "id", "position": 1, "typeName": "BIGINT"}]
            row.target_columns_json = [{"column_name": "id", "target_type": "BIGINT",
                                        "source_type": "BIGINT", "column_comment": ""}]
            row.last_evolved_at = CREATED
            record = CdcLoadRecord(src_instance="i1", src_schema="db", src_table="t1",
                                   layer="dwd_" + mode, biz_hour_key=OLD, status="ok", loaded_at=CREATED)
            self.db.add(record)
            self.db.commit()
            restored = self.create(mode)
            self.db.commit()
            self.assertEqual(restored.evolved_version, 7)
            self.assertEqual(restored.last_evolved_at, CREATED)
            self.assertEqual(restored.target_columns_json[0]["source_type"], "BIGINT")
            self.assertEqual(self.db.get(CdcLoadRecord, record.id).status, "ok")
            for body in (DwdTableUpdate(business_db="other"), DwdTableUpdate(pk_columns=["other"])):
                with self.assertRaises(ConflictError):
                    dwd_tables.update_dwd_table(self.db, "i1", "db", "t1", mode, body)
            dwd_tables.delete_dwd_table(self.db, "i1", "db", "t1", mode)
            self.db.commit()
            with self.assertRaises(ConflictError):
                dwd_tables.create_dwd_table(self.db, "i1", "db", DwdTableCreate(
                    src_table="t1", table_mode=mode, business_db="other", pk_columns=["id"]))
            self.assertEqual(row.evolved_version, 7)
            self.assertEqual(row.last_evolved_at, CREATED)


if __name__ == "__main__":
    unittest.main()
