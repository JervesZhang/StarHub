from __future__ import annotations

from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from sqlalchemy import create_engine, select, text
from sqlalchemy.orm import Session

from app.queries import get_by_business_key
from app.connect_client import ConnectError
from app.exceptions import DownstreamRefError
from app.models import (
    CdcConnector,
    CdcConnectorTemplate,
    CdcDwdTable,
    CdcInstance,
    HubJob,
    CdcAuditLog,
    CdcSchema,
    CdcSchemaOnboardTask,
    CdcServerIdAllocation,
    CdcTable,
)
from app.schemas import ConnectorCreate, SchemaCreate, SchemaEnable, TemplateCreate, TemplateUpdate
from app.routers import status as status_router
from app.services import catalog, init_connector, onboard_tasks, templates as template_service
from app.services.cache import CachedConnector, CachedInstance, CachedSchema, CatalogSnapshot
from app.services.server_ids import (
    ROLE_SOURCE_INIT,
    ROLE_SOURCE_INSTANCE,
    ROLE_SOURCE_SCHEMA,
    allocate_server_id,
    ensure_instance_server_id,
    ensure_schema_server_ids,
)
from app.services.source_connectors import (
    delete_instance_source_preserving_offsets,
    shared_members,
    sync_instance_source,
)
from app.templating import (
    ROLE_PLACEHOLDERS,
    SOURCE_MODE_INSTANCE,
    SOURCE_MODE_SCHEMA,
)


_NOW = datetime(2026, 9, 23, 8, 0, 0)


def _instance(name: str = "mysql_a") -> CdcInstance:
    return CdcInstance(
        name=name,
        db_host="mysql.internal",
        db_port=3306,
        db_user="cdc",
        db_password="secret",
        instance_source_server_id=384_001,
        created_by="tester",
        updated_by="tester",
        created_at=_NOW,
        updated_at=_NOW,
    )


def _schema(
    name: str,
    mode: str,
    *,
    enabled: int = 1,
    server_id: int = 184001,
    init_server_id: int | None = None,
) -> CdcSchema:
    return CdcSchema(
        instance_name="mysql_a",
        schema_name=name,
        server_id=server_id,
        init_server_id=(
            init_server_id if init_server_id is not None else 1_000_000_000 + server_id
        ),
        enabled=enabled,
        source_connector_mode=mode,
        created_by="tester",
        updated_by="tester",
        created_at=_NOW,
        updated_at=_NOW,
    )


def _table(schema: str, name: str, *, enabled: int = 1) -> CdcTable:
    return CdcTable(
        instance_name="mysql_a",
        schema_name=schema,
        table_name=name,
        enabled=enabled,
        first_hour_key="2026092316",
        created_at=_NOW,
        updated_at=_NOW,
    )


class HybridSourceSchemaTest(unittest.TestCase):
    def test_requests_default_to_schema_mode(self):
        self.assertEqual(SOURCE_MODE_SCHEMA, SchemaCreate(schema_name="sales", tables=["orders"]).source_connector_mode)
        self.assertEqual(SOURCE_MODE_SCHEMA, SchemaEnable(tables=["orders"]).source_connector_mode)
        self.assertEqual(
            SOURCE_MODE_INSTANCE,
            SchemaCreate(
                schema_name="sales",
                tables=["orders"],
                source_connector_mode="instance",
            ).source_connector_mode,
        )

    def test_source_instance_role_is_accepted_by_api_and_template_service(self):
        connector = ConnectorCreate(
            name="cdc2kafka-mysql_a",
            config={},
            instance_name="mysql_a",
            role="source_instance",
        )
        created = TemplateCreate(
            name="custom_instance_source",
            role="source_instance",
            config={},
        )
        updated = TemplateUpdate(role="source_instance")

        self.assertEqual("source_instance", connector.role)
        self.assertEqual("source_instance", created.role)
        self.assertEqual("source_instance", updated.role)
        self.assertIn("source_instance", template_service.ALLOWED_ROLES)

    def test_connector_status_schema_filter_includes_each_instance_shared_source(self):
        schemas = [
            CachedSchema("mysql_a", "sales", 184001, True, "", "", _NOW, _NOW, 1000184001, SOURCE_MODE_INSTANCE),
            CachedSchema("mysql_b", "sales", 184002, True, "", "", _NOW, _NOW, 1000184002, SOURCE_MODE_INSTANCE),
        ]
        instances = {
            name: CachedInstance(name, "host", 3306, "u", "p", "", "", _NOW, _NOW, sid)
            for name, sid in (("mysql_a", 384001), ("mysql_b", 384002))
        }
        connectors = {
            f"cdc2kafka-{name}": CachedConnector(
                f"cdc2kafka-{name}", ROLE_SOURCE_INSTANCE, name, None, "RUNNING", {}, _NOW, _NOW
            )
            for name in instances
        }
        snap = CatalogSnapshot(instances, schemas, [], connectors, 0.0)
        with (
            patch.object(status_router.cache, "get_catalog", return_value=snap),
            patch.object(status_router.cache, "get_status_map", return_value={}),
        ):
            rows = status_router.list_connector_status(instance=None, schema="sales", db=MagicMock())

        self.assertEqual(
            ["cdc2kafka-mysql_a", "cdc2kafka-mysql_b"],
            [row["name"] for row in rows],
        )

    def test_instance_template_is_single_task_and_uses_aggregate_placeholders(self):
        path = Path(__file__).parents[2] / "templates" / "kafka-connector" / "cdc2kafka-${instance_name}.json"
        raw = path.read_text(encoding="utf-8")
        self.assertIn('"tasks.max": "1"', raw)
        self.assertIn('"database.include.list": "${database_include_list}"', raw)
        self.assertIn('"table.include.list": "${table_include_list}"', raw)
        self.assertNotIn("${schema}", raw)

    def test_schema_templates_use_aggregate_table_placeholder(self):
        template_dir = Path(__file__).parents[2] / "templates" / "kafka-connector"
        for filename in (
            "cdc2kafka-${instance_name}-${schema}.json",
            "cdc2kafka-init-${instance_name}-${schema}.json",
        ):
            with self.subTest(filename=filename):
                raw = (template_dir / filename).read_text(encoding="utf-8")
                self.assertIn(
                    '"table.include.list": "${table_include_list}"', raw
                )
                self.assertNotIn("${table_name_1}", raw)
                self.assertNotIn("${table_name_2}", raw)

        for role in ("source", "source_init"):
            self.assertIn("table_include_list", ROLE_PLACEHOLDERS[role])
            self.assertNotIn("table_name_1", ROLE_PLACEHOLDERS[role])
            self.assertNotIn("table_name_2", ROLE_PLACEHOLDERS[role])


class SharedSourceAggregationTest(unittest.TestCase):
    def setUp(self):
        topics = patch(
            "app.services.source_connectors.require_schema_topics",
            return_value={"created": [], "existing": [], "errors": []},
        )
        self.require_schema_topics = topics.start()
        self.addCleanup(topics.stop)
        catalog_topics = patch.object(catalog, "require_schema_topics", return_value={"errors": []})
        self.catalog_require_schema_topics = catalog_topics.start()
        self.addCleanup(catalog_topics.stop)
        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        for table in (
            CdcInstance.__table__,
            HubJob.__table__,
            CdcAuditLog.__table__,
            CdcSchema.__table__,
            CdcTable.__table__,
            CdcDwdTable.__table__,
            CdcConnector.__table__,
            CdcConnectorTemplate.__table__,
            CdcServerIdAllocation.__table__,
        ):
            table.create(self.engine)
        self.db = Session(self.engine)
        self.addCleanup(self.db.close)
        self.db.add(_instance())
        self.db.add_all(
            [
                _schema("small_a", SOURCE_MODE_INSTANCE, server_id=184001),
                _schema("small_b", SOURCE_MODE_INSTANCE, server_id=184002),
                _schema("large", SOURCE_MODE_SCHEMA, server_id=184003),
                _schema("disabled", SOURCE_MODE_INSTANCE, enabled=0, server_id=184004),
                _table("small_a", "orders"),
                _table("small_b", "customers"),
                _table("small_b", "disabled_table", enabled=0),
                _table("large", "events"),
                _table("disabled", "ignored"),
            ]
        )
        self.db.add(
            CdcConnectorTemplate(
                name="source_instance",
                role="source_instance",
                name_pattern="cdc2kafka-${instance_name}",
                config_json={
                    "connector.class": "io.debezium.connector.mysql.MySqlConnector",
                    "database.hostname": "${db_host}",
                    "database.port": "${db_port}",
                    "database.user": "${db_user}",
                    "database.password": "${db_password}",
                    "database.server.id": "${db_server_id}",
                    "topic.prefix": "cdc.${instance_name}",
                    "database.include.list": "${database_include_list}",
                    "table.include.list": "${table_include_list}",
                    "schema.history.internal.kafka.bootstrap.servers": "${kafka_hosts}",
                    "schema.history.internal.kafka.topic": "schema-changes.${instance_name}",
                    "topic.creation.default.partitions": "${topic_partitions_num}",
                    "tasks.max": "1",
                },
                remark="test",
                created_by="tester",
                updated_by="tester",
                created_at=_NOW,
                updated_at=_NOW,
            )
        )
        self.db.commit()

    @patch("app.services.source_connectors.connect_client.create_connector")
    def test_shared_schema_topics_are_included_in_caller_audit(self, create):
        schema_topics = {"created": ["schema-changes.mysql_a", "cdc.mysql_a"], "existing": [], "errors": []}
        self.require_schema_topics.return_value = schema_topics
        result = {"created": ["cdc.mysql_a.small_a.orders"], "existing": [], "errors": []}
        sync_instance_source(
            self.db, get_by_business_key(self.db, CdcInstance, "mysql_a"),
            kafka_hosts="kafka:9092", topics_result=result,
        )
        self.assertEqual(
            ["cdc.mysql_a.small_a.orders", "schema-changes.mysql_a", "cdc.mysql_a"],
            result["created"],
        )

    @patch("app.services.source_connectors.connect_client.put_config")
    @patch("app.services.source_connectors.connect_client.get_config", return_value={})
    @patch("app.services.source_connectors.connect_client.create_connector")
    def test_schema_topic_failure_blocks_shared_source_writes(self, create, get_config, put):
        from app.exceptions import KafkaTopicError

        self.require_schema_topics.side_effect = KafkaTopicError("history denied")
        instance = get_by_business_key(self.db, CdcInstance, "mysql_a")
        with self.assertRaisesRegex(KafkaTopicError, "history denied"):
            sync_instance_source(self.db, instance, kafka_hosts="kafka:9092")
        create.assert_not_called()
        put.assert_not_called()
        self.db.add(CdcConnector(
            name="cdc2kafka-mysql_a", role=ROLE_SOURCE_INSTANCE,
            instance_name="mysql_a", schema_name=None, desired_state="RUNNING",
            config_json={"topic.prefix": "cdc.mysql_a"},
            created_at=_NOW, updated_at=_NOW,
        ))
        self.db.flush()
        with self.assertRaisesRegex(KafkaTopicError, "history denied"):
            sync_instance_source(self.db, instance)
        create.assert_not_called()
        put.assert_not_called()

    def test_shared_members_exclude_schema_mode_disabled_schema_and_disabled_tables(self):
        self.assertEqual(
            (["small_a", "small_b"], ["small_a.orders", "small_b.customers"]),
            shared_members(self.db, "mysql_a"),
        )

    @patch("app.services.source_connectors.connect_client.put_config")
    @patch("app.services.source_connectors.connect_client.get_config")
    @patch("app.services.source_connectors.connect_client.create_connector")
    def test_first_member_creates_then_later_members_update_one_connector(
        self, create, get_config, put
    ):
        name, created = sync_instance_source(self.db, get_by_business_key(self.db, CdcInstance, "mysql_a"), kafka_hosts="kafka:9092")
        self.assertEqual("secret", create.call_args.args[1]["database.password"])
        stored = get_by_business_key(self.db, CdcConnector, name)
        self.require_schema_topics.assert_called_once_with(stored.config_json)
        self.assertEqual("${db_password}", stored.config_json["database.password"])
        raw = self.db.scalar(text("SELECT config_json FROM cdc_connector WHERE name=:n"), {"n": name})
        self.assertIn("${db_password}", raw)
        self.assertNotIn("secret", raw)
        self.db.expire(stored)
        self.assertEqual(
            "schema-changes.mysql_a",
            self.require_schema_topics.call_args.args[0]["schema.history.internal.kafka.topic"],
        )
        self.assertEqual("cdc2kafka-mysql_a", name)
        self.assertTrue(created)
        cfg = create.call_args.args[1]
        self.assertEqual("small_a,small_b", cfg["database.include.list"])
        self.assertEqual("small_a.orders,small_b.customers", cfg["table.include.list"])
        self.assertEqual("1", cfg["tasks.max"])
        self.db.flush()
        get_config.side_effect = lambda _name: dict(create.call_args.args[1])

        self.db.add(_table("small_a", "payments"))
        self.db.flush()
        name2, created2 = sync_instance_source(self.db, get_by_business_key(self.db, CdcInstance, "mysql_a"))
        self.assertEqual(name, name2)
        self.assertFalse(created2)
        put.assert_called_once()
        updated = put.call_args.args[1]
        self.assertEqual("secret", updated["database.password"])
        self.assertEqual("${db_password}", stored.config_json["database.password"])
        self.assertEqual("small_a.orders,small_a.payments,small_b.customers", updated["table.include.list"])
        self.assertEqual(1, len(self.db.scalars(select(CdcConnector)).all()))

    @patch("app.services.catalog.cache.invalidate_catalog")
    @patch("app.services.catalog.audit")
    @patch("app.services.catalog._create_or_replace_connector", return_value=True)
    def test_generic_instance_source_cannot_override_catalog_membership(
        self, create, _audit, _invalidate
    ):
        body = ConnectorCreate(
            name="cdc2kafka-mysql_a",
            role=ROLE_SOURCE_INSTANCE,
            instance_name="mysql_a",
            config={
                "connector.class": "mysql",
                "database.password": "${db_password}",
                "database.include.list": "rogue",
                "table.include.list": "rogue.secret",
                "database.server.id": "999999",
                "tasks.max": "9",
            },
        )

        for invalid in ("secret", "custom", "${db_user}"):
            bad = body.model_copy(update={"config": {**body.config, "database.password": invalid}})
            with self.assertRaisesRegex(ValueError, "database.password"):
                catalog.create_connector(self.db, bad)
        create.assert_not_called()
        row = catalog.create_connector(self.db, body)

        self.assertEqual("small_a,small_b", row.config_json["database.include.list"])
        self.assertEqual(
            "small_a.orders,small_b.customers",
            row.config_json["table.include.list"],
        )
        self.assertEqual("384001", row.config_json["database.server.id"])
        self.assertEqual("1", row.config_json["tasks.max"])
        self.assertEqual("${db_password}", row.config_json["database.password"])
        self.assertEqual({**row.config_json, "database.password": "secret"}, create.call_args.args[1])
        with patch.object(catalog.connect_client, "put_config") as put:
            for invalid in ({"database.password": "custom"}, {"options": {"retries": 2}}, {"list": []}):
                with self.assertRaises(ValueError):
                    catalog.put_connector_config(self.db, body.name, invalid)
            put.assert_not_called()
            catalog.put_connector_config(self.db, body.name, {"database.password": ""})
            self.assertEqual("secret", put.call_args.args[1]["database.password"])
            self.assertEqual("${db_password}", row.config_json["database.password"])

    @patch("app.services.catalog.cache.invalidate_catalog")
    @patch("app.services.catalog.audit")
    @patch("app.services.catalog._create_or_replace_connector")
    def test_generic_schema_source_is_rejected_for_instance_mode_schema(
        self, create, _audit, _invalidate
    ):
        body = ConnectorCreate(
            name="cdc2kafka-mysql_a-small_a",
            role=ROLE_SOURCE_SCHEMA,
            instance_name="mysql_a",
            schema_name="small_a",
            config={"connector.class": "mysql", "database.server.id": "999999"},
        )

        with self.assertRaisesRegex(ValueError, "uses instance source"):
            catalog.create_connector(self.db, body)
        create.assert_not_called()

    @patch("app.services.source_connectors.connect_client.put_config")
    @patch("app.services.source_connectors.connect_client.get_config")
    def test_shared_source_actual_config_is_restored_when_database_rolls_back(
        self, get_config, put
    ):
        stored = {
            "database.server.id": "384001",
            "database.include.list": "small_a",
            "table.include.list": "small_a.orders",
            "tasks.max": "1",
        }
        actual = {**stored, "custom": "externally-managed"}
        get_config.return_value = actual
        row = CdcConnector(
            name="cdc2kafka-mysql_a",
            role=ROLE_SOURCE_INSTANCE,
            instance_name="mysql_a",
            schema_name=None,
            desired_state="RUNNING",
            config_json=stored,
            created_at=_NOW,
            updated_at=_NOW,
        )
        self.db.add(row)
        self.db.commit()
        self.db.info["external_rollback_enabled"] = True

        sync_instance_source(self.db, get_by_business_key(self.db, CdcInstance, "mysql_a"))
        self.assertEqual(1, put.call_count)
        self.db.rollback()

        self.assertEqual(2, put.call_count)
        self.assertEqual(actual, put.call_args_list[-1].args[1])

    @patch("app.services.source_connectors.connect_client.delete_connector")
    @patch("app.services.source_connectors.connect_client.put_config")
    @patch("app.services.source_connectors.connect_client.get_config")
    def test_shared_source_created_by_put_is_deleted_when_database_rolls_back(
        self, get_config, put, delete
    ):
        get_config.side_effect = ConnectError("missing", status_code=404)
        row = CdcConnector(
            name="cdc2kafka-mysql_a",
            role=ROLE_SOURCE_INSTANCE,
            instance_name="mysql_a",
            schema_name=None,
            desired_state="RUNNING",
            config_json={"database.server.id": "384001"},
            created_at=_NOW,
            updated_at=_NOW,
        )
        self.db.add(row)
        self.db.commit()
        self.db.info["external_rollback_enabled"] = True

        sync_instance_source(self.db, get_by_business_key(self.db, CdcInstance, "mysql_a"))
        put.assert_called_once()
        self.db.rollback()

        delete.assert_called_once_with(row.name)

    @patch("app.services.source_connectors.connect_client.delete_connector")
    @patch("app.services.source_connectors.connect_client.create_connector")
    def test_new_shared_source_is_deleted_when_database_rolls_back(self, create, delete):
        self.db.info["external_rollback_enabled"] = True

        name, created = sync_instance_source(
            self.db, get_by_business_key(self.db, CdcInstance, "mysql_a"), kafka_hosts="kafka:9092"
        )
        self.assertTrue(created)
        self.db.rollback()

        create.assert_called_once()
        delete.assert_called_once_with(name)

    @patch("app.services.source_connectors.connect_client.put_config")
    @patch("app.services.source_connectors.connect_client.get_config")
    @patch("app.services.source_connectors.connect_client.create_connector")
    def test_conflict_reuse_restores_actual_config_on_database_rollback(
        self, create, get_config, put
    ):
        old = {"database.server.id": "812345", "custom": "external"}
        create.side_effect = ConnectError("exists", status_code=409)
        get_config.return_value = old
        self.db.info["external_rollback_enabled"] = True

        sync_instance_source(
            self.db, get_by_business_key(self.db, CdcInstance, "mysql_a"), kafka_hosts="kafka:9092"
        )
        self.assertEqual(1, put.call_count)
        self.db.rollback()

        self.assertEqual(2, put.call_count)
        self.assertEqual(old, put.call_args_list[-1].args[1])

    @patch("app.services.source_connectors.connect_client.delete_connector")
    @patch("app.services.source_connectors.connect_client.create_connector")
    def test_commit_clears_new_shared_source_rollback_action(self, create, delete):
        self.db.info["external_rollback_enabled"] = True

        sync_instance_source(
            self.db, get_by_business_key(self.db, CdcInstance, "mysql_a"), kafka_hosts="kafka:9092"
        )
        self.db.commit()
        self.db.rollback()

        create.assert_called_once()
        delete.assert_not_called()

    @patch("app.services.source_connectors.connect_client.delete_offsets")
    @patch("app.services.source_connectors.connect_client.stop")
    @patch("app.services.source_connectors.connect_client.create_connector")
    @patch("app.services.source_connectors.connect_client.delete_connector")
    @patch("app.services.source_connectors.connect_client.get_config")
    def test_last_shared_source_delete_preserves_offsets_and_rolls_back(
        self, get_config, delete, create, stop, delete_offsets
    ):
        previous = {
            "database.server.id": "384001",
            "database.include.list": "small_a",
            "table.include.list": "small_a.orders",
            "tasks.max": "1",
        }
        get_config.return_value = previous
        self.db.info["external_rollback_enabled"] = True
        self.db.begin()

        self.assertTrue(
            delete_instance_source_preserving_offsets(self.db, "cdc2kafka-mysql_a")
        )
        delete.assert_called_once_with("cdc2kafka-mysql_a")
        stop.assert_not_called()
        delete_offsets.assert_not_called()

        self.db.rollback()
        create.assert_called_once_with("cdc2kafka-mysql_a", previous)

    def test_onboard_init_failure_rolls_back_shared_source_include_list(self):
        previous = {
            "database.server.id": "384001",
            "database.include.list": "small_a,small_b",
            "table.include.list": "small_a.orders,small_b.customers",
            "tasks.max": "1",
        }
        self.db.add(
            CdcConnector(
                name="cdc2kafka-mysql_a",
                role=ROLE_SOURCE_INSTANCE,
                instance_name="mysql_a",
                schema_name=None,
                desired_state="RUNNING",
                config_json=previous,
                created_at=_NOW,
                updated_at=_NOW,
            )
        )
        dwd_rows = [
            CdcDwdTable(
                src_instance="mysql_a", src_schema="small_a", src_table="payments",
                table_mode=mode, business_db="biz", pk_columns=["id"],
                first_hour_key="2026092216", enabled=0 if mode == "di" else 1,
                created_at=_NOW, updated_at=_NOW,
            )
            for mode in ("hi", "di", "hf", "df", "chain", "cur")
        ]
        self.db.add_all(dwd_rows)
        self.db.commit()
        self.db.info["external_rollback_enabled"] = True
        task = SimpleNamespace(
            id=1,
            started_at=_NOW,
            instance_name="mysql_a",
            schema_name="small_a",
            kind=onboard_tasks.KIND_ADD_TABLES,
            tables_json={"tables": ["payments"]},
            operator="tester",
        )

        with (
            patch.object(catalog, "utcnow", return_value=_NOW),
            patch.object(catalog, "topic_settings_from_config", return_value=(1, 3)),
            patch.object(catalog, "ensure_business_topics", return_value={"errors": []}),
            patch("app.services.init_connector.require_source_offsets"),
            patch(
                "app.services.init_connector.start_init_round",
                side_effect=RuntimeError("init failed"),
            ),
            patch("app.services.source_connectors.connect_client.put_config") as put,
            patch(
                "app.services.source_connectors.connect_client.get_config",
                return_value=previous,
            ),
        ):
            with self.assertRaisesRegex(RuntimeError, "init failed"):
                onboard_tasks._run_init_batch(self.db, [task])
            with self.db.no_autoflush:
                self.assertTrue(all(row.first_hour_key == "2026092316" for row in dwd_rows))
            self.db.rollback()

        self.assertEqual(2, put.call_count)
        self.assertIn("small_a.payments", put.call_args_list[0].args[1]["table.include.list"])
        self.assertEqual(previous, put.call_args_list[1].args[1])
        self.assertIsNone(get_by_business_key(self.db, CdcTable, ("mysql_a", "small_a", "payments")))

        self.assertTrue(all(row.first_hour_key == "2026092216" for row in dwd_rows))
        self.assertTrue(all(row.enabled == (0 if row.table_mode == "di" else 1) for row in dwd_rows))

    @patch("app.services.source_connectors.connect_client.put_config")
    @patch("app.services.source_connectors.connect_client.get_config")
    def test_existing_shared_source_reapplies_allocated_server_id(self, get_config, put):
        row = CdcConnector(
            name="cdc2kafka-mysql_a",
            role=ROLE_SOURCE_INSTANCE,
            instance_name="mysql_a",
            schema_name=None,
            desired_state="RUNNING",
            config_json={
                "database.server.id": "999999",
                "database.include.list": "small_a",
                "table.include.list": "small_a.orders",
            },
            created_at=_NOW,
            updated_at=_NOW,
        )
        self.db.add(row)
        self.db.flush()
        get_config.return_value = dict(row.config_json)

        sync_instance_source(self.db, get_by_business_key(self.db, CdcInstance, "mysql_a"))

        self.assertEqual("384001", put.call_args.args[1]["database.server.id"])
        self.assertEqual("384001", row.config_json["database.server.id"])


class InstanceSourceCompatibilityTest(unittest.TestCase):
    def setUp(self):
        topics = patch(
            "app.services.source_connectors.require_schema_topics",
            return_value={"created": [], "existing": [], "errors": []},
        )
        self.require_schema_topics = topics.start()
        self.addCleanup(topics.stop)
        catalog_topics = patch.object(catalog, "require_schema_topics", return_value={"errors": []})
        self.catalog_require_schema_topics = catalog_topics.start()
        self.addCleanup(catalog_topics.stop)
        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        for table in (
            CdcInstance.__table__,
            CdcSchema.__table__,
            CdcConnector.__table__,
            CdcServerIdAllocation.__table__,
        ):
            table.create(self.engine)
        self.db = Session(self.engine)
        self.addCleanup(self.db.close)
        self.db.add(_instance())
        self.db.add(_schema("sales", SOURCE_MODE_SCHEMA, server_id=700_001, init_server_id=700_002))
        self.db.flush()

    @patch("app.services.catalog.cache.invalidate_catalog")
    @patch("app.services.catalog.audit")
    @patch("app.services.catalog.connect_client.put_config")
    def test_instance_source_credentials_are_updated_with_schema_sources(self, put, _audit, _invalidate):
        self.db.add_all([
            CdcConnector(
                name="cdc2kafka-mysql_a",
                role=ROLE_SOURCE_INSTANCE,
                instance_name="mysql_a",
                schema_name=None,
                desired_state="RUNNING",
                config_json={"database.hostname": "old", "database.server.id": "384001"},
                created_at=_NOW,
                updated_at=_NOW,
            ),
            CdcConnector(
                name="cdc2kafka-mysql_a-sales",
                role=ROLE_SOURCE_SCHEMA,
                instance_name="mysql_a",
                schema_name="sales",
                desired_state="RUNNING",
                config_json={"database.hostname": "old", "database.server.id": "700001"},
                created_at=_NOW,
                updated_at=_NOW,
            ),
        ])
        self.db.flush()
        body = SimpleNamespace(
            db_host="new.mysql", db_port=3307, db_user="new_user",
            db_password="new_secret", extra=None
        )

        catalog.update_instance(self.db, "mysql_a", body)

        self.assertEqual(2, put.call_count)
        applied = {call.args[0]: call.args[1] for call in put.call_args_list}
        self.assertEqual("new.mysql", applied["cdc2kafka-mysql_a"]["database.hostname"])
        self.assertEqual("new_secret", applied["cdc2kafka-mysql_a"]["database.password"])
        for conn in self.db.scalars(select(CdcConnector)):
            self.assertEqual("${db_password}", conn.config_json["database.password"])

        put.reset_mock()
        put.side_effect = [None, RuntimeError("PUT failed"), None]
        body.db_password = "next_secret"
        with self.assertRaisesRegex(RuntimeError, "PUT failed"):
            catalog.update_instance(self.db, "mysql_a", body)
        first, failed, restored = put.call_args_list
        self.assertEqual("next_secret", first.args[1]["database.password"])
        self.assertEqual("next_secret", failed.args[1]["database.password"])
        self.assertEqual(first.args[0], restored.args[0])
        self.assertEqual("new_secret", restored.args[1]["database.password"])

    @patch("app.services.catalog.audit")
    @patch("app.services.catalog.connect_client.put_config")
    def test_credential_update_compensates_transaction_rollback(self, put, _audit):
        self.db.info["external_rollback_enabled"] = True
        name = "cdc2kafka-mysql_a-sales"
        self.db.add(CdcConnector(
            name=name, role=ROLE_SOURCE_SCHEMA, instance_name="mysql_a", schema_name="sales",
            desired_state="RUNNING", created_at=_NOW, updated_at=_NOW,
            config_json={"database.hostname": "old", "database.password": "${db_password}"},
        ))
        self.db.commit()
        body = SimpleNamespace(db_host="new", db_port=None, db_user=None, db_password="rotated", extra=None)
        catalog.update_instance(self.db, "mysql_a", body)
        self.db.flush()
        self.db.rollback()
        self.assertEqual(2, put.call_count)
        self.assertEqual("rotated", put.call_args_list[0].args[1]["database.password"])
        self.assertEqual((name, {"database.hostname": "old", "database.password": "secret"}), put.call_args.args)

        put.reset_mock()
        catalog.update_instance(self.db, "mysql_a", body)
        self.db.commit()
        self.db.begin()
        self.db.rollback()
        self.assertEqual(1, put.call_count)

    @patch("app.services.catalog.audit")
    @patch("app.services.catalog.connect_client.put_config")
    def test_config_put_rollback_restores_resolved_password(self, put, _audit):
        self.db.info["external_rollback_enabled"] = True
        name = "cdc2kafka-mysql_a-sales"
        self.db.add(CdcConnector(
            name=name, role=ROLE_SOURCE_SCHEMA, instance_name="mysql_a", schema_name="sales",
            desired_state="RUNNING", created_at=_NOW, updated_at=_NOW,
            config_json={"database.password": "${db_password}", "tasks.max": "1"},
        ))
        self.db.commit()
        catalog.put_connector_config(self.db, name, {"heartbeat.interval.ms": "500"})
        self.db.rollback()
        self.assertEqual(2, put.call_count)
        self.assertEqual((name, {"database.password": "secret", "tasks.max": "1"}), put.call_args.args)

    @patch("app.services.catalog.connect_client.put_config")
    def test_credential_update_preflights_all_sources_before_put(self, put):
        from app.exceptions import KafkaTopicError

        for name, role in (("cdc2kafka-mysql_a-sales", ROLE_SOURCE_SCHEMA), ("cdc2kafka-init-mysql_a-sales", ROLE_SOURCE_INIT)):
            self.db.add(CdcConnector(
                name=name, role=role, instance_name="mysql_a", schema_name="sales",
                desired_state="RUNNING", config_json={"schema.history.internal.kafka.topic": name + ".history"},
                created_at=_NOW, updated_at=_NOW,
            ))
        self.db.flush()
        self.catalog_require_schema_topics.side_effect = [{"errors": []}, KafkaTopicError("history denied")]
        body = SimpleNamespace(db_host=None, db_port=None, db_user=None, db_password="new_secret", extra=None)
        with self.assertRaisesRegex(KafkaTopicError, "history denied"):
            catalog.update_instance(self.db, "mysql_a", body)
        self.assertEqual(2, self.catalog_require_schema_topics.call_count)
        put.assert_not_called()

    @patch("app.services.catalog.lock_schema_row")
    @patch("app.services.catalog.list_alive_dwd_keys", return_value=[])
    @patch("app.services.catalog.raise_if_running_add")
    @patch("app.services.catalog.drop_tables_from_pending")
    @patch("app.services.catalog.connect_client.put_config")
    def test_removing_schema_table_preflights_before_put(self, put, _drop, _running, _dwd, _lock):
        from app.exceptions import KafkaTopicError

        CdcTable.__table__.create(self.engine)
        CdcSchemaOnboardTask.__table__.create(self.engine)
        self.db.add_all([_table("sales", "orders"), _table("sales", "customers")])
        self.db.add(CdcConnector(
            name="cdc2kafka-mysql_a-sales", role=ROLE_SOURCE_SCHEMA,
            instance_name="mysql_a", schema_name="sales", desired_state="RUNNING",
            config_json={"table.include.list": "sales.customers,sales.orders", "topic.prefix": "cdc.mysql_a"},
            created_at=_NOW, updated_at=_NOW,
        ))
        self.db.flush()
        self.catalog_require_schema_topics.side_effect = KafkaTopicError("history denied")
        with self.assertRaisesRegex(KafkaTopicError, "history denied"):
            catalog.patch_tables(self.db, "mysql_a", "sales", [], ["customers"])
        self.catalog_require_schema_topics.assert_called_once()
        put.assert_not_called()

    @patch("app.services.catalog._create_or_replace_connector")
    @patch("app.services.catalog.connect_client.put_config")
    def test_schema_topic_failure_blocks_generic_create_and_update(self, put, create):
        from app.exceptions import KafkaTopicError

        self.catalog_require_schema_topics.side_effect = KafkaTopicError("history denied")
        body = ConnectorCreate(
            name="cdc2kafka-mysql_a-sales", role=ROLE_SOURCE_SCHEMA,
            instance_name="mysql_a", schema_name="sales",
            config={"topic.prefix": "cdc.mysql_a"},
        )
        with self.assertRaisesRegex(KafkaTopicError, "history denied"):
            catalog.create_connector(self.db, body)
        create.assert_not_called()
        row = CdcConnector(
            name=body.name, role=body.role, instance_name="mysql_a", schema_name="sales",
            desired_state="RUNNING", config_json={"topic.prefix": "cdc.mysql_a"},
            created_at=_NOW, updated_at=_NOW,
        )
        self.db.add(row)
        self.db.flush()
        with self.assertRaisesRegex(KafkaTopicError, "history denied"):
            catalog.put_connector_config(self.db, row.name, {"heartbeat.interval.ms": "1000"})
        put.assert_not_called()

    @patch("app.services.catalog.cache.invalidate_catalog")
    @patch("app.services.catalog.audit")
    @patch("app.services.catalog._create_or_replace_connector", return_value=True)
    def test_generic_create_cannot_override_allocated_source_id(self, create, _audit, _invalidate):
        body = ConnectorCreate(
            name="cdc2kafka-mysql_a-sales",
            role=ROLE_SOURCE_SCHEMA,
            instance_name="mysql_a",
            schema_name="sales",
            config={"connector.class": "mysql", "database.server.id": "999999"},
        )

        row = catalog.create_connector(self.db, body)

        self.assertEqual("700001", row.config_json["database.server.id"])
        self.assertEqual("700001", create.call_args.args[1]["database.server.id"])

    @patch("app.services.catalog.cache.invalidate_catalog")
    @patch("app.services.catalog.audit")
    @patch("app.services.catalog.connect_client.put_config")
    def test_generic_update_keeps_legacy_name_but_cannot_override_source_id(self, put, _audit, _invalidate):
        row = CdcConnector(
            name="legacy-custom-source",
            role=ROLE_SOURCE_SCHEMA,
            instance_name="mysql_a",
            schema_name="sales",
            desired_state="RUNNING",
            config_json={"connector.class": "mysql", "database.server.id": "700001"},
            created_at=_NOW,
            updated_at=_NOW,
        )
        self.db.add(row)
        self.db.flush()

        updated = catalog.put_connector_config(
            self.db, row.name, {"database.server.id": "999999", "heartbeat.interval.ms": "1000"}
        )

        self.assertEqual("700001", updated.config_json["database.server.id"])
        self.assertEqual("700001", put.call_args.args[1]["database.server.id"])
        self.assertEqual("1000", put.call_args.args[1]["heartbeat.interval.ms"])

    def test_generic_create_rejects_duplicate_noncanonical_source_name(self):
        body = ConnectorCreate(
            name="another-source",
            role=ROLE_SOURCE_SCHEMA,
            instance_name="mysql_a",
            schema_name="sales",
            config={"connector.class": "mysql"},
        )
        with self.assertRaisesRegex(ValueError, "source name must be cdc2kafka-mysql_a-sales"):
            catalog.create_connector(self.db, body)

    @patch("app.services.catalog.connect_client.delete_connector")
    def test_shared_source_cannot_be_deleted_while_enabled_schema_references_it(self, delete):
        schema = get_by_business_key(self.db, CdcSchema, ("mysql_a", "sales"))
        schema.source_connector_mode = SOURCE_MODE_INSTANCE
        shared = CdcConnector(
            name="cdc2kafka-mysql_a",
            role=ROLE_SOURCE_INSTANCE,
            instance_name="mysql_a",
            schema_name=None,
            desired_state="RUNNING",
            config_json={"database.server.id": "384001", "tasks.max": "1"},
            created_at=_NOW,
            updated_at=_NOW,
        )
        self.db.add(shared)
        self.db.flush()

        with self.assertRaises(DownstreamRefError):
            catalog.delete_connector(self.db, shared.name)

        delete.assert_not_called()


class SharedSourceCompensationTest(unittest.TestCase):
    def _run_enable_failure(self, topic_error=None):
        db = MagicMock()
        schema_row = _schema("sales", SOURCE_MODE_SCHEMA, enabled=0)
        shared = CdcConnector(
            name="cdc2kafka-mysql_a",
            role="source_instance",
            instance_name="mysql_a",
            schema_name=None,
            desired_state="RUNNING",
            config_json={
                "database.include.list": "existing",
                "table.include.list": "existing.orders",
                "tasks.max": "1",
            },
            created_at=_NOW,
            updated_at=_NOW,
        )
        schema_sink = CdcConnector(
            name="kafka2s3-schema_changes",
            role="schema_sink",
            instance_name="__global__",
            schema_name=None,
            desired_state="RUNNING",
            config_json={},
            created_at=_NOW,
            updated_at=_NOW,
        )

        def get(model, key):
            if model is CdcSchema:
                return schema_row
            if model is CdcTable:
                return None
            if model is CdcConnector and key == shared.name:
                return shared
            if model is CdcConnector:
                return schema_sink
            return None

        db.scalar.side_effect = lambda statement: get(
            statement.column_descriptions[0]["entity"],
            next(iter(statement.compile().params.values())),
        )
        body = SchemaEnable(
            tables=["orders"],
            source_connector_mode="instance",
            kafka_hosts="kafka:9092",
        )
        with (
            patch.object(catalog, "get_instance", return_value=_instance()),
            patch.object(
                catalog,
                "ensure_schema_server_ids",
                return_value=(schema_row.server_id, schema_row.init_server_id),
            ),
            patch.object(catalog, "render_role", return_value={}),
            patch.object(catalog, "ensure_business_topics", return_value={"errors": []}),
            patch.object(catalog, "topic_settings_from_config", return_value=(1, 3)),
            patch(
                "app.services.s3_sources.resolve_unique_source",
                return_value=SimpleNamespace(bucket="bucket", region="cn-test"),
            ),
            patch.object(
                catalog, "sync_instance_source",
                return_value=(shared.name, False), side_effect=topic_error,
            ),
            patch.object(catalog, "_create_or_replace_connector", side_effect=RuntimeError("sink failed")),
            patch.object(catalog.connect_client, "put_config") as put_config,
        ):
            error = topic_error or RuntimeError("sink failed")
            with self.assertRaisesRegex(type(error), str(error)):
                catalog.enable_schema(db, "mysql_a", "sales", body)

        return shared, put_config

    def test_existing_shared_source_is_restored_when_sink_creation_fails(self):
        shared, put_config = self._run_enable_failure()
        put_config.assert_called_once_with(shared.name, shared.config_json)

    def test_connect_read_failure_does_not_issue_rollback_put(self):
        _, put_config = self._run_enable_failure(ConnectError("read denied", status_code=403))
        put_config.assert_not_called()

    def test_schema_topic_failure_does_not_rollback_put(self):
        from app.exceptions import KafkaTopicError

        _, put_config = self._run_enable_failure(KafkaTopicError("history denied"))
        put_config.assert_not_called()


class UnifiedServerIdAllocationTest(unittest.TestCase):
    def setUp(self):
        topics = patch(
            "app.services.source_connectors.require_schema_topics",
            return_value={"created": [], "existing": [], "errors": []},
        )
        self.require_schema_topics = topics.start()
        self.addCleanup(topics.stop)
        catalog_topics = patch.object(catalog, "require_schema_topics", return_value={"errors": []})
        self.catalog_require_schema_topics = catalog_topics.start()
        self.addCleanup(catalog_topics.stop)
        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        for table in (
            CdcInstance.__table__,
            CdcSchema.__table__,
            CdcConnector.__table__,
            CdcServerIdAllocation.__table__,
        ):
            table.create(self.engine)
        self.db = Session(self.engine)
        self.addCleanup(self.db.close)
        instance = _instance()
        instance.instance_source_server_id = None
        self.db.add(instance)
        self.db.flush()

    def test_three_source_roles_share_one_global_sequence_and_stable_keys(self):
        schema_id, init_id = ensure_schema_server_ids(
            self.db,
            instance_name="mysql_a",
            schema_name="sales",
        )
        instance_id = ensure_instance_server_id(
            self.db, get_by_business_key(self.db, CdcInstance, "mysql_a")
        )
        self.db.flush()

        self.assertEqual([184_000, 184_001, 184_002], [schema_id, init_id, instance_id])
        self.assertEqual(3, len({schema_id, init_id, instance_id}))
        self.assertEqual(
            (schema_id, init_id),
            ensure_schema_server_ids(
                self.db,
                instance_name="mysql_a",
                schema_name="sales",
            ),
        )
        self.assertEqual(
            instance_id,
            ensure_instance_server_id(self.db, get_by_business_key(self.db, CdcInstance, "mysql_a")),
        )

        rows = self.db.scalars(
            select(CdcServerIdAllocation).order_by(CdcServerIdAllocation.id)
        ).all()
        self.assertEqual(
            [
                ("source:mysql_a:sales", ROLE_SOURCE_SCHEMA, "mysql_a", "sales"),
                ("source_init:mysql_a:sales", ROLE_SOURCE_INIT, "mysql_a", "sales"),
                ("instance_source:mysql_a", ROLE_SOURCE_INSTANCE, "mysql_a", None),
            ],
            [
                (row.purpose, row.connector_role, row.instance_name, row.schema_name)
                for row in rows
            ],
        )

    def test_schema_allocation_requires_and_locks_parent_instance(self):
        self.db.delete(get_by_business_key(self.db, CdcInstance, "mysql_a"))
        self.db.flush()

        with self.assertRaisesRegex(KeyError, "instance not found: mysql_a"):
            ensure_schema_server_ids(
                self.db, instance_name="mysql_a", schema_name="orphan"
            )

    def test_legacy_preferred_id_conflict_is_rejected(self):
        allocated = allocate_server_id(
            self.db,
            role=ROLE_SOURCE_SCHEMA,
            instance_name="mysql_a",
            schema_name="sales",
            preferred_id=900_001,
        )
        self.assertEqual(900_001, allocated)

        with self.assertRaisesRegex(RuntimeError, "already allocated"):
            allocate_server_id(
                self.db,
                role=ROLE_SOURCE_INIT,
                instance_name="mysql_a",
                schema_name="sales",
                preferred_id=900_001,
            )

    def test_init_connector_uses_allocated_init_id_without_offset(self):
        schema = _schema(
            "sales",
            SOURCE_MODE_SCHEMA,
            server_id=700_001,
            init_server_id=700_002,
        )
        self.db.add(schema)
        self.db.add(
            CdcConnector(
                name="cdc2kafka-mysql_a-sales",
                role="source",
                instance_name="mysql_a",
                schema_name="sales",
                desired_state="RUNNING",
                config_json={
                    "schema.history.internal.kafka.bootstrap.servers": "kafka:9092",
                    "topic.creation.default.partitions": "3",
                },
                created_at=_NOW,
                updated_at=_NOW,
            )
        )
        self.db.flush()

        with patch.object(
            init_connector,
            "render_role",
            side_effect=lambda _db, _role, mapping: {
                "database.server.id": mapping["db_server_id"]
            },
        ):
            config = init_connector._render_init_config(
                self.db, "mysql_a", "sales", ["orders"]
            )

        self.assertEqual("700002", config["database.server.id"])
        allocation = self.db.scalar(
            select(CdcServerIdAllocation).where(
                CdcServerIdAllocation.purpose == "source_init:mysql_a:sales"
            )
        )
        self.assertIsNotNone(allocation)
        self.assertEqual(700_002, allocation.id)




if __name__ == "__main__":
    unittest.main()
