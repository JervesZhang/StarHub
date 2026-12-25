"""Opt-in real MySQL acceptance. Never use the configured application database.

Set CDC_METADATA_LIVE_TESTS=1 and CDC_METADATA_TEST_DSN=mysql+pymysql://...
The runner creates/drops ONLY a unique cdc_schema_acceptance_<uuid> database.
"""
import importlib.util
import os
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
import pymysql
import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session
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
        for model in (CdcInstance,CdcSchema,CdcTable,CdcDwdTable,CdcSchemaLatest,CdcSchemaHistory):
            model.__table__.create(engine)
        with Session(engine,expire_on_commit=False) as db:
            onboard(db,modes=("cur","chain","hi","di","hf","df"))
            meta.ingest_source_events(db,[source_event()]);db.commit()
        path = Path(__file__).resolve().parents[2] / "templates/dataphin/cdc_schema_evolve/cdc_schema_evolve_template.py"
        spec = importlib.util.spec_from_file_location("live_metadata_evolve",path)
        module = importlib.util.module_from_spec(spec);sys.modules[spec.name]=module;spec.loader.exec_module(module)
        cfg = SimpleNamespace(mysql_host=url.host or "localhost",mysql_port=url.port or 3306,
              mysql_user=url.username,mysql_password=url.password or "",mysql_db=name,
              instance_name="i1",src_schema="db")
        yield engine,module.schema_metadata_runtime,cfg
    finally:
        if engine is not None: engine.dispose()
        # Name is created locally, never taken from DSN or application config.
        assert name.startswith("cdc_schema_acceptance_") and len(name)==54
        with admin.connect() as c: c.exec_driver_sql("DROP DATABASE IF EXISTS " + name)
        admin.dispose()


def test_real_mysql_utc_atomic_publish_and_stale_capture(live):
    engine,runtime,cfg = live
    with engine.connect() as connection:
        assert connection.exec_driver_sql("SELECT @@session.time_zone").scalar_one() == "+00:00"
    assert runtime.transaction(cfg,lambda cur: (cur.execute("SELECT @@session.time_zone AS tz"),cur.fetchone())[1])["tz"] == "+00:00"
    work = runtime.capture(cfg,"t1")
    invalid = TARGET[:1]
    with pytest.raises(ValueError): runtime.publish(cfg,work,invalid)
    with Session(engine) as db:
        assert db.scalar(select(CdcTable)).evolved_version == 0
        assert db.scalar(select(CdcSchemaHistory)).schema_evolved == 0
    runtime.publish(cfg,work,TARGET)
    for mode in ("cur","chain","hi","di","hf","df"):
        runtime.publish(cfg,runtime.capture(cfg,"t1",mode),TARGET)
        assert runtime.load_success(cfg,"t1",mode)["evolved_version"] == 1
    with Session(engine) as db:
        assert db.scalar(select(CdcSchemaLatest)).event_ts == NOW
        assert db.scalar(select(CdcTable)).updated_at == NOW
        newer = meta.SourceSchemaEvent("next","i1","db","t1",NOW,"ALTER",COLS,["id"],
                 table_comment="new",source_file="mysql-bin.000009",source_pos=20)
        meta.ingest_source_events(db,[newer]);db.commit()
    with pytest.raises(ValueError): runtime.publish(cfg,work,TARGET)
    with Session(engine) as db:
        assert db.scalar(select(CdcTable)).evolved_version == 1
        assert db.scalar(select(CdcSchemaLatest)).version == 2


def test_real_mysql_lock_timeout_retries_whole_transaction(live,monkeypatch):
    _,runtime,cfg = live
    original = runtime.connect
    holder = original(cfg)
    with holder.cursor() as cur: cur.execute("SELECT * FROM cdc_table FOR UPDATE")
    retried = threading.Event()
    observed = []
    calls = []
    def connection(*args):
        c = original(*args)
        with c.cursor() as cur: cur.execute("SET SESSION innodb_lock_wait_timeout=1")
        calls.append(c)
        if len(calls) >= 2: retried.set()
        return c
    monkeypatch.setattr(runtime,"connect",connection)
    def operation(cur):
        try:
            cur.execute("SELECT * FROM cdc_table FOR UPDATE")
            return cur.fetchone()["table_name"]
        except pymysql.OperationalError as exc:
            observed.append(exc.args[0]);raise
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(runtime.transaction,cfg,operation)
            assert retried.wait(8),"expected an actual MySQL 1205 and a new transaction"
            holder.commit()
            assert future.result(timeout=10) == "t1"
        assert 1205 in observed and len(calls) >= 2
    finally:
        holder.rollback();holder.close()


def test_real_mysql_deadlock_retries_whole_transaction(live):
    engine,runtime,cfg = live
    with Session(engine) as db:
        db.add(CdcInstance(name="i2",db_host="localhost",db_port=3306,db_user="cdc",db_password="",
                           created_at=NOW,updated_at=NOW));db.commit()
    barrier = threading.Barrier(2)
    observed = []
    def worker(first,second):
        attempt = 0
        def operation(cur):
            nonlocal attempt
            attempt += 1
            cur.execute("SELECT name FROM cdc_instance WHERE name=%s FOR UPDATE",(first,))
            if attempt == 1: barrier.wait(timeout=10)
            try:
                cur.execute("SELECT name FROM cdc_instance WHERE name=%s FOR UPDATE",(second,))
            except pymysql.OperationalError as exc:
                observed.append(exc.args[0]);raise
            return attempt
        return runtime.transaction(cfg,operation)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(worker,"i1","i2"),pool.submit(worker,"i2","i1")]
        attempts = [f.result(timeout=30) for f in futures]
    assert 1213 in observed and max(attempts)>1



@pytest.mark.parametrize("stale", [False, True])
def test_real_mysql_ledger_revalidates_bound_snapshot_in_its_transaction(live, stale):
    engine, runtime, cfg = live
    runtime.publish(cfg, runtime.capture(cfg, "t1"), TARGET)
    _, bound = runtime.bind_load(cfg, "t1")
    with engine.begin() as c:
        c.exec_driver_sql("CREATE TABLE acceptance_ledger (status VARCHAR(20)) ENGINE=InnoDB")
        if stale:
            c.exec_driver_sql("UPDATE cdc_schema_latest SET version=2")
    result = SimpleNamespace(table="t1", status="ok", _schema_metadata_success=bound,
                             clear_mode="", rows_hint=0)
    connection = runtime.connect(cfg, pymysql.cursors.Cursor)
    connection.autocommit(True)
    def write(c):
        with c.cursor() as cur:
            cur.execute("INSERT INTO acceptance_ledger(status) VALUES (%s)", (result.status,))
    try:
        runtime.persist_bound(cfg, [result], write, connection)
        assert connection.get_autocommit() is True
        with engine.connect() as c:
            assert c.exec_driver_sql("SELECT status FROM acceptance_ledger").scalar() == ("failed" if stale else "ok")
    finally:
        connection.close()


def test_real_mysql_ledger_write_failure_rolls_back(live):
    engine, runtime, cfg = live
    runtime.publish(cfg, runtime.capture(cfg, "t1"), TARGET)
    _, bound = runtime.bind_load(cfg, "t1")
    with engine.begin() as c:
        c.exec_driver_sql("CREATE TABLE acceptance_ledger (status VARCHAR(20)) ENGINE=InnoDB")
    result = SimpleNamespace(table="t1", status="ok", _schema_metadata_success=bound)
    def write(c):
        with c.cursor() as cur:
            cur.execute("INSERT INTO acceptance_ledger(status) VALUES ('ok')")
        raise RuntimeError("ledger failure")
    with pytest.raises(RuntimeError, match="ledger failure"):
        runtime.persist_bound(cfg, [result], write)
    with engine.connect() as c:
        assert c.exec_driver_sql("SELECT COUNT(*) FROM acceptance_ledger").scalar() == 0
