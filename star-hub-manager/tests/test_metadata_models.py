"""离线验证手工 SQL 与 ORM 对齐，以及自增主键下的业务键查询和启动行为。"""

from __future__ import annotations

import asyncio
from datetime import date, datetime
from pathlib import Path
import re
import unittest
from unittest.mock import AsyncMock, Mock, patch

from sqlalchemy import UniqueConstraint, create_engine, event
from sqlalchemy.dialects import mysql
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session
from sqlalchemy.schema import CreateTable

from app.db import Base
from app.models import CdcSchema, CdcUser
from app.queries import _BUSINESS_KEY_COLUMNS, get_by_business_key
from app.soft_delete import is_alive, mark_deleted, revive

_SCHEMA = Path(__file__).resolve().parents[1] / "sql" / "mysql_schema.sql"
_TABLE_PATTERN = re.compile(
    r"^CREATE TABLE IF NOT EXISTS (\w+) \(\n(.*?)^\) ([^\n]+)", re.M | re.S
)
_COLUMN_PATTERN = re.compile(
    r"^\s+(\w+)\s+(\w+(?:\(\d+\))?(?: UNSIGNED)?)"
    r"(?: CHARACTER SET \w+ COLLATE \w+)?\s+(NOT NULL|NULL)([^\n]*)", re.M
)
_NOW = datetime(2026, 11, 9, 8, 0, 0)


class ManualMetadataContractTest(unittest.TestCase):
    def test_sql_and_models_have_matching_tables_columns_and_id_primary_keys(self):
        tables = {m[1]: m for m in _TABLE_PATTERN.finditer(_SCHEMA.read_text(encoding="utf-8"))}
        self.assertEqual(set(Base.metadata.tables), set(tables))
        for name, table in Base.metadata.tables.items():
            with self.subTest(table=name):
                block = tables[name]
                columns = {m[1]: m for m in _COLUMN_PATTERN.finditer(block[2])}
                self.assertEqual(set(table.columns.keys()), set(columns))
                self.assertEqual(["id"], list(table.primary_key.columns.keys()))
                self.assertIs(True, table.c.id.autoincrement)
                ddl = str(CreateTable(table).compile(dialect=mysql.dialect()))
                self.assertRegex(ddl, r"\bid BIGINT(?: UNSIGNED)? NOT NULL[^\n]*\bAUTO_INCREMENT\b")
                self.assertRegex(columns["id"][0], r"BIGINT(?: UNSIGNED)?\s+NOT NULL AUTO_INCREMENT")
                self.assertEqual(["id"], re.findall(r"PRIMARY KEY \(([^)]+)\)", block[2]))
                self.assertRegex(block[3], r"COMMENT='[^']+';")
                for column in table.columns:
                    with self.subTest(column=column.name):
                        definition = columns[column.name]
                        sql_type = re.match(
                            r"^\s+\w+\s+(.*?)\s+(?:NOT NULL|NULL)\b", definition[0]
                        )[1].upper().replace("INTEGER", "INT")
                        orm_type = column.type.compile(dialect=mysql.dialect()).upper().replace("INTEGER", "INT")
                        self.assertEqual(sql_type, orm_type)
                        self.assertEqual(definition[3] == "NULL", column.nullable)
                        self.assertRegex(definition[4], r"COMMENT '[^']+'")

    def test_business_keys_remain_unique_in_sql_and_models(self):
        tables = {m[1]: m for m in _TABLE_PATTERN.finditer(_SCHEMA.read_text(encoding="utf-8"))}
        for model, columns in _BUSINESS_KEY_COLUMNS.items():
            with self.subTest(model=model.__name__):
                names = tuple(column.key for column in columns)
                constraints = {
                    tuple(constraint.columns.keys())
                    for constraint in model.__table__.constraints
                    if isinstance(constraint, UniqueConstraint)
                }
                self.assertIn(names, constraints)
                self.assertRegex(
                    tables[model.__tablename__][2],
                    r"UNIQUE KEY \w+ \(" + re.escape(", ".join(names)) + r"\)",
                )

    def test_sql_and_models_have_matching_unique_constraints(self):
        tables = {m[1]: m for m in _TABLE_PATTERN.finditer(_SCHEMA.read_text(encoding="utf-8"))}
        for name, table in Base.metadata.tables.items():
            with self.subTest(table=name):
                sql_constraints = {
                    tuple(column.strip() for column in columns.split(","))
                    for columns in re.findall(r"UNIQUE KEY \w+ \(([^)]+)\)", tables[name][2])
                }
                orm_constraints = {
                    tuple(constraint.columns.keys())
                    for constraint in table.constraints
                    if isinstance(constraint, UniqueConstraint)
                }
                orm_constraints |= {
                    tuple(index.columns.keys()) for index in table.indexes if index.unique
                }
                self.assertEqual(sql_constraints, orm_constraints)

    def test_schema_includes_current_connector_templates_and_role_seeds(self):
        from scripts.gen_template_seed import seed_block

        sql = _SCHEMA.read_text(encoding="utf-8")
        self.assertEqual([_SCHEMA], list(_SCHEMA.parent.glob("*.sql")))
        self.assertIn("USE starhub_metadata;", sql)
        self.assertIn(seed_block(), sql)
        self.assertEqual(5, sql.count("INSERT INTO cdc_connector_template "))
        for role in ("admin", "user", "data_governance"):
            self.assertIn(f"('{role}',", sql.split("INSERT INTO cdc_role (", 1)[1].split(";", 1)[0])
        self.assertIn("INSERT INTO cdc_role_permission ", sql)

    def test_seed_refresh_only_updates_the_marked_block(self):
        from tempfile import TemporaryDirectory
        from scripts import gen_template_seed as generator

        with TemporaryDirectory() as directory:
            path = Path(directory) / "mysql_schema.sql"
            path.write_text(f"before\n{generator.BEGIN}\noutdated\n{generator.END}\nafter\n", encoding="utf-8")
            with patch.object(generator, "SCHEMA", path):
                generator.main()
                generator.main()
            self.assertEqual([path], list(path.parent.iterdir()))
            self.assertEqual(f"before\n{generator.seed_block()}after\n", path.read_text(encoding="utf-8"))

    def test_schema_has_indexes_required_by_models(self):
        tables = {m[1]: m[2] for m in _TABLE_PATTERN.finditer(_SCHEMA.read_text(encoding="utf-8"))}
        for name, table in Base.metadata.tables.items():
            for index in table.indexes:
                with self.subTest(table=name, index=index.name):
                    match = re.search(r"^\s+(?:UNIQUE )?KEY " + re.escape(index.name) + r" \((.*)\)", tables[name], re.M)
                    self.assertIsNotNone(match)
                    names = re.sub(r"\(\d+\)", "", match[1]).split(",")
                    self.assertEqual(list(index.columns.keys()), [col.strip() for col in names])


class BusinessKeyQueryTest(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        Base.metadata.create_all(self.engine)
        self.addCleanup(self.engine.dispose)

    def test_jdbc_region_lookup_and_encrypted_storage_on_fresh_database(self):
        from sqlalchemy import text
        from app.services import jdbc_sources

        with Session(self.engine) as db:
            body = dict(region="sg", host="warehouse", database="public_dw", user="reader", password="test-secret")
            result = jdbc_sources.create_source_row(db, body)
            self.assertEqual(result["region"], "sg")
            self.assertEqual(result["password"], jdbc_sources.MASK)
            stored = db.scalar(text("SELECT db_password FROM hub_jdbc_source WHERE region='sg'"))
            self.assertTrue(stored.startswith("enc:v1:"))
            db.expire_all()
            self.assertEqual(jdbc_sources.get_source(db, "sg").db_password, body["password"])
            self.assertEqual(jdbc_sources.list_sources(db)[0]["region"], "sg")

    def _row(self, model, *, key_suffix=""):
        values = {}
        for column in model.__table__.columns:
            if column.name == "id" or column.nullable or column.default is not None:
                continue
            if column.name.endswith("_json") or column.name in {"pk_columns", "track_columns"}:
                value = [] if column.name == "pk_columns" else {}
            elif column.name.endswith("_at") or column.name in {"collect_ts", "check_ts", "event_ts"}:
                value = _NOW
            elif column.name == "partition_dt":
                value = date(2026, 11, 9)
            elif column.name in {"server_id", "init_server_id"}:
                value = 184000 if column.name == "server_id" else 184001
            elif column.type.compile(dialect=mysql.dialect()).upper() in {"INT", "INTEGER", "BIGINT", "TINYINT"}:
                value = 1
            else:
                value = column.name + key_suffix
            values[column.name] = value
        return model(**values)

    def test_all_changed_models_lookup_by_business_key_not_physical_id(self):
        for model, columns in _BUSINESS_KEY_COLUMNS.items():
            with self.subTest(model=model.__name__), Session(self.engine) as db:
                row = self._row(model)
                # A numeric-looking business key must not be interpreted as an id.
                for column in columns:
                    setattr(row, column.key, "42")
                db.add(row)
                db.commit()
                self.assertEqual(1, row.id)
                values = tuple(getattr(row, column.key) for column in columns)
                key = values[0] if len(values) == 1 else values
                self.assertIs(row, get_by_business_key(db, model, key))
                self.assertIs(row, db.get(model, row.id))
                missing = tuple("missing" for _ in columns)
                self.assertIsNone(get_by_business_key(db, model, missing))

    def test_soft_deleted_rows_can_be_revived_without_changing_their_id(self):
        for model, columns in _BUSINESS_KEY_COLUMNS.items():
            if not hasattr(model, "deleted_at"):
                continue
            with self.subTest(model=model.__name__), Session(self.engine) as db:
                row = self._row(model)
                db.add(row)
                db.commit()
                row_id = row.id
                key = tuple(getattr(row, column.key) for column in columns)
                mark_deleted(row, _NOW)
                db.commit()
                db.expunge_all()
                deleted = get_by_business_key(db, model, key)
                self.assertIsNotNone(deleted)
                self.assertFalse(is_alive(deleted))
                self.assertEqual(row_id, deleted.id)
                revive(deleted, _NOW)
                db.commit()
                db.expunge_all()
                revived = get_by_business_key(db, model, key)
                self.assertTrue(is_alive(revived))
                self.assertEqual(row_id, revived.id)

    def test_original_business_keys_still_reject_duplicate_rows(self):
        for model in _BUSINESS_KEY_COLUMNS:
            with self.subTest(model=model.__name__), Session(self.engine) as db:
                db.add_all([self._row(model), self._row(model)])
                with self.assertRaises(IntegrityError):
                    db.commit()
                db.rollback()

    def test_business_key_locking_keeps_row_lock_and_does_not_filter_by_id(self):
        db = Mock(spec=Session)
        get_by_business_key(db, CdcUser, "alice", with_for_update=True)
        statement = db.scalar.call_args.args[0]
        sql = str(statement.compile(dialect=mysql.dialect()))
        self.assertIn("cdc_user.username =", sql)
        self.assertNotIn("WHERE cdc_user.id", sql)
        self.assertIn("FOR UPDATE", sql)

    def test_business_key_lock_options_preserve_empty_dict_and_flags(self):
        for option, expected in (
            ({}, "FOR UPDATE"),
            ({"nowait": True}, "FOR UPDATE NOWAIT"),
            ({"skip_locked": True}, "FOR UPDATE SKIP LOCKED"),
            (False, None),
        ):
            with self.subTest(option=option):
                db = Mock(spec=Session)
                get_by_business_key(db, CdcUser, "alice", with_for_update=option)
                statement = db.scalar.call_args.args[0]
                sql = str(statement.compile(dialect=mysql.dialect()))
                if expected is None:
                    self.assertNotIn("FOR UPDATE", sql)
                else:
                    self.assertIn(expected, sql)

    def test_composite_business_key_requires_all_components(self):
        with Session(self.engine) as db:
            with self.assertRaises(ValueError):
                get_by_business_key(db, CdcSchema, "schema_only")


class MysqlMetadataUpsertTest(unittest.TestCase):
    def test_status_and_readiness_upserts_do_not_insert_or_update_the_physical_id(self):
        from app.models import CdcConnectorStatus, CdcPartitionReadiness
        from app.services import monitor, readiness
        from app.services.cache import CachedStatus

        db = Mock(spec=Session)
        monitor._upsert_statuses(db, [CachedStatus(
            connector_name="source_a",
            connector_state="RUNNING",
            healthy=True,
            tasks_json=[],
            worker_id=None,
            error_trace=None,
            http_error=None,
            checked_at=_NOW,
        )])
        status_statement = db.execute.call_args.args[0]
        readiness._upsert_readiness(db, [{
            "src_instance": "mysql_a",
            "src_schema": "db_a",
            "src_table": "orders",
            "biz_hour_key": "2026110908",
            "partition_dt": _NOW.date(),
            "partition_hr": "08",
            "check_ts": _NOW,
        }])
        readiness_statement = db.execute.call_args.args[0]
        for model, statement in (
            (CdcConnectorStatus, status_statement),
            (CdcPartitionReadiness, readiness_statement),
        ):
            with self.subTest(model=model.__name__):
                sql = str(statement.compile(dialect=mysql.dialect()))
                insert_sql, update_sql = sql.split(" ON DUPLICATE KEY UPDATE ", 1)
                self.assertNotRegex(insert_sql, r"\bid\b")
                self.assertNotRegex(update_sql, r"\bid\b")
                for column in _BUSINESS_KEY_COLUMNS[model]:
                    self.assertIn(column.key, insert_sql)


class ManualMetadataStartupTest(unittest.TestCase):
    def setUp(self):
        from app import main

        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        self.statements = []
        self.addCleanup(self.engine.dispose)
        self.addCleanup(main.cache.invalidate_catalog)
        self.addCleanup(main.cache.invalidate_status)

        @event.listens_for(self.engine, "before_cursor_execute")
        def record(_connection, _cursor, statement, _parameters, _context, _executemany):
            self.statements.append(statement)

    async def _startup(self):
        from app import main

        with (
            patch.object(main, "session_factory", return_value=lambda: Session(self.engine)),
            patch.object(main, "_periodic", new_callable=AsyncMock),
            patch.object(main, "_collect_eval_loop", new_callable=AsyncMock),
            patch.object(main, "close_client"),
        ):
            async with main.lifespan(main.app):
                pass

    def _assert_no_structure_sql(self):
        self.assertTrue(self.statements)
        for statement in self.statements:
            self.assertNotRegex(statement.upper(), r"\b(CREATE|ALTER|DROP|PRAGMA|SHOW)\b")
            self.assertNotIn("information_schema", statement.lower())
            self.assertNotIn("sqlite_master", statement.lower())
            self.assertNotRegex(statement.lower(), r"update (cdc_instance|cdc_connector) set (db_password|config_json)")

    def test_startup_performs_no_ddl_or_schema_inspection(self):
        Base.metadata.create_all(self.engine)  # Test setup only, never application startup.
        self.statements.clear()
        asyncio.run(self._startup())
        self._assert_no_structure_sql()

    def test_startup_does_not_repair_missing_metadata_tables(self):
        with self.assertLogs("star-hub-manager", level="ERROR"), self.assertRaises(OperationalError):
            asyncio.run(self._startup())
        self._assert_no_structure_sql()
