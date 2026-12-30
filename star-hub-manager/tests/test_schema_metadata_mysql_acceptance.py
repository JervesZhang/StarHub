"""Opt-in real MySQL acceptance. Never use the configured application database.

Set CDC_METADATA_LIVE_TESTS=1 and CDC_METADATA_TEST_DSN=mysql+pymysql://...
The runner creates/drops ONLY a unique cdc_schema_acceptance_<uuid> database.
"""
import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.engine import make_url
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker
from app.db import _set_mysql_utc
from app.models import CdcInstance, CdcSchema, CdcTable, CdcDwdTable, CdcSchemaLatest, CdcSchemaHistory
from app.services import schema_metadata as meta
from tests.test_schema_metadata_store import NOW, COLS, TARGET, onboard, source_event

pytestmark = pytest.mark.skipif(os.environ.get("CDC_METADATA_LIVE_TESTS") != "1",
                                reason="explicit live MySQL acceptance not authorized/configured")


@pytest.fixture
def live():
    dsn = os.environ.get("CDC_METADATA_TEST_DSN")
    if not dsn:
        pytest.fail("CDC_METADATA_TEST_DSN is required for explicit live acceptance")
    url = make_url(dsn)
    if url.drivername != "mysql+pymysql":
        pytest.fail("acceptance requires mysql+pymysql")
    name = "cdc_schema_acceptance_" + uuid.uuid4().hex
    admin = create_engine(url.set(database=None), isolation_level="AUTOCOMMIT")
    engine = None
    try:
        with admin.connect() as c:
            c.exec_driver_sql("CREATE DATABASE " + name + " CHARACTER SET utf8mb4")
        engine = create_engine(url.set(database=name))
        event.listen(engine, "connect", _set_mysql_utc)
        for model in (CdcInstance, CdcSchema, CdcTable, CdcDwdTable, CdcSchemaLatest, CdcSchemaHistory):
            model.__table__.create(engine)
        with Session(engine) as db:
            onboard(db, modes=("cur", "chain", "hi", "di", "hf", "df"))
            meta.ingest_source_events(db, [source_event()])
            db.commit()
        yield engine
    finally:
        if engine is not None:
            engine.dispose()
        # Name is created locally, never taken from DSN or application config.
        assert name.startswith("cdc_schema_acceptance_") and len(name) == 54
        with admin.connect() as c: c.exec_driver_sql("DROP DATABASE IF EXISTS " + name)
        admin.dispose()


def test_real_mysql_utc_atomic_publish_and_stale_capture(live):
    with live.connect() as connection:
        assert connection.exec_driver_sql("SELECT @@session.time_zone").scalar_one() == "+00:00"
    verified = dict(structure_verified=True, comments_verified=True, now=NOW)
    with Session(live) as db:
        work = meta.capture_binlog_work(db, *meta.binlog_candidates(db)[0])
        with pytest.raises(ValueError):
            meta.publish_binlog_success(db, work, TARGET[:1], **verified)
        db.rollback()
        assert db.scalar(select(CdcTable)).evolved_version == 0
        assert db.scalar(select(CdcSchemaHistory)).schema_evolved == 0
        meta.publish_binlog_success(db, work, TARGET, **verified)
        db.commit()
        table = db.scalar(select(CdcTable))
        for config in db.scalars(select(CdcDwdTable)).all():
            target = meta.capture_warehouse_work(config, table)
            meta.publish_warehouse_success(db, target, TARGET, **verified)
        db.commit()
        latest = db.scalar(select(CdcSchemaLatest))
        assert latest.event_ts == NOW
        assert table.updated_at == NOW
        configs = db.scalars(select(CdcDwdTable)).all()
        assert len(configs) == 6
        assert all(meta.warehouse_load_ready(config, table, latest) for config in configs)
        newer = meta.SourceSchemaEvent("next", "i1", "db", "t1", NOW, "ALTER", COLS, ["id"],
                                       table_comment="new", source_file="mysql-bin.000009", source_pos=20)
        meta.ingest_source_events(db, [newer])
        db.commit()
        with pytest.raises(ValueError, match="no longer current"):
            meta.publish_binlog_success(db, work, TARGET, **verified)
        db.rollback()
        assert table.evolved_version == 1
        assert latest.version == 2
        assert not any(meta.warehouse_load_ready(config, table, latest) for config in configs)


def test_real_mysql_lock_timeout_retries_whole_transaction(live):
    retried = threading.Event()
    observed = []

    def operation(db):
        db.connection().exec_driver_sql("SET SESSION innodb_lock_wait_timeout=1")
        if observed:
            retried.set()
        try:
            return db.scalar(select(CdcTable.table_name).with_for_update())
        except OperationalError as exc:
            observed.append(exc.orig.args[0])
            raise

    with ThreadPoolExecutor(max_workers=1) as pool:
        with Session(live) as holder:
            holder.scalar(select(CdcTable).with_for_update())
            future = pool.submit(meta.run_metadata_transaction, sessionmaker(live), operation)
            assert retried.wait(8), "expected a retry after MySQL lock timeout"
        assert future.result(timeout=10) == "t1"
    assert 1205 in observed


def test_real_mysql_deadlock_retries_whole_transaction(live):
    with Session(live) as db:
        db.add(CdcInstance(name="i2", db_host="localhost", db_port=3306, db_user="cdc", db_password="",
                           created_at=NOW, updated_at=NOW))
        db.commit()
    barrier = threading.Barrier(2)
    observed = []

    def worker(first, second):
        attempt = 0

        def operation(db):
            nonlocal attempt
            attempt += 1
            db.scalar(select(CdcInstance).where(CdcInstance.name == first).with_for_update())
            if attempt == 1:
                barrier.wait(timeout=10)
            try:
                db.scalar(select(CdcInstance).where(CdcInstance.name == second).with_for_update())
            except OperationalError as exc:
                observed.append(exc.orig.args[0])
                raise
            return attempt

        return meta.run_metadata_transaction(sessionmaker(live), operation)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(worker, "i1", "i2"), pool.submit(worker, "i2", "i1")]
        attempts = [f.result(timeout=30) for f in futures]
    assert 1213 in observed and max(attempts) > 1
