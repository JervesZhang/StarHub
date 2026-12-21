"""Opt-in actual StarRocks DDL/comments for six modes, never application databases."""
import os
import uuid
from dataclasses import replace
import pytest
from sqlalchemy.engine import make_url
from test_schema_metadata_runtime import EVOLVE, COLS, TARGETS

pytestmark = pytest.mark.skipif(os.environ.get("CDC_METADATA_SR_LIVE_TESTS") != "1",
                               reason="explicit live StarRocks acceptance not authorized/configured")


@pytest.fixture
def warehouse():
    dsn = os.environ.get("CDC_METADATA_SR_TEST_DSN")
    if not dsn: pytest.fail("CDC_METADATA_SR_TEST_DSN is required")
    url = make_url(dsn)
    if url.drivername != "mysql+pymysql": pytest.fail("use mysql+pymysql for StarRocks MySQL protocol")
    name = "cdc_schema_acceptance_" + uuid.uuid4().hex
    cfg = EVOLVE.EnvConfig("i1","db",["t1"],"20261215","10",url.host or "localhost",
          sr_port=url.port or 9030,sr_user=url.username or "root",sr_password=url.password or "",
          sr_db=name,replication_num=1,schema_change_wait_timeout_sec=120)
    sr = EVOLVE.StarRocksClient(cfg)
    try:
        for db in (name,name+"_dev"): sr.execute("CREATE DATABASE " + EVOLVE.quote_ident(db))
        yield sr,cfg,name
    finally:
        assert name.startswith("cdc_schema_acceptance_") and len(name)==54
        for db in (name+"_dev",name): sr.execute("DROP DATABASE IF EXISTS " + EVOLVE.quote_ident(db))
        sr.close()


@pytest.mark.parametrize("mode",["cur","chain","hi","di","hf","df"])
def test_actual_mode_ddl_wait_and_empty_comments_in_both_databases(warehouse,mode):
    sr,cfg,db = warehouse
    runtime = EVOLVE.schema_metadata_runtime
    dwd = EVOLVE.DwdTableConfig("t1",mode,db,["id"],[],72)
    physical = EVOLVE.dwd_table_name(cfg,"t1",mode)
    types = [(c["column_name"],c["target_type"]) for c in TARGETS]
    existing = set()
    for target_db in (db,db+"_dev"):
        current = replace(dwd,business_db=target_db)
        EVOLVE._sync_one_dwd_target(sr,cfg,current,types,{"id":"old","ts":"old"},"old",existing)
        updated = COLS+[dict(name="added",position=3,typeName="INT",comment="")]
        EVOLVE._sync_one_dwd_target(sr,cfg,current,types+[("added","INT")],
                                   {"id":"key","ts":"time","added":""},"",existing)
        wait = lambda: EVOLVE._wait_schema_change_before_reconcile(sr,cfg,target_db,physical)
        wait()
        runtime.sync_comments(sr,cfg,target_db,physical,updated,"",wait)
        verified = runtime.physical_targets(sr,target_db,physical,updated,None,EVOLVE.map_mysql_to_sr,
                       EVOLVE._metadata_compatible,"",exclude_columns=EVOLVE.DWD_TECH_COLUMNS)
        assert {c["column_name"] for c in verified} == {"id","ts","added"}
        assert sr.get_table_comment(target_db,physical) == ""
