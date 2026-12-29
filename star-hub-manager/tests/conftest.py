"""pytest 公共装置：让 sqlite 内存库能承载 MySQL 模型，供涉及真实 SQL 的单测使用。

两处方言差异需要在此抹平（只影响测试，生产仍是 MySQL 原生 DDL）：
1. `mysql.TINYINT` 无法在 sqlite 上编译 → 映射为 INTEGER。
2. sqlite 只把 `INTEGER PRIMARY KEY` 视作 rowid 别名（即自增），`BIGINT` 不生效，
   而模型的自增主键声明为 BigInteger → 映射为 INTEGER，使 AUTO_INCREMENT 语义一致。

测试仍用 `unittest.TestCase` 风格，各用例自建内存库；此处只做全局类型注册。
MySQL 专有的 `INSERT ... ON DUPLICATE KEY UPDATE` 无法在 sqlite 上执行，
涉及该语句的函数改用纯函数单测覆盖。
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from sqlalchemy import BigInteger
from sqlalchemy.dialects.mysql import TINYINT
from sqlalchemy.ext.compiler import compiles

collect_ignore = [
    "test_dataphin_basic.py",
    "test_dataphin_tasks.py",
    "test_dataphin_republish.py",
    "test_dataphin_failure_retry.py",
    "test_dataphin_readiness_schedule_check.py",
    "test_republish_dataphin_readiness.py",
]


@pytest.fixture(autouse=True)
def _starhub_cdc_defaults(monkeypatch):
    """CDC 单测不依赖已登记 S3 源与 hub_dag 表。"""
    fake = SimpleNamespace(name="landing", bucket="bucket", region="ap-southeast-1")
    # Unit tests must never write audit records to a configured deployment DB.
    monkeypatch.setattr("app.services.audit.write_event", lambda *args, **kwargs: None)
    monkeypatch.setattr("app.audit_middleware.write_event", lambda *args, **kwargs: None)
    monkeypatch.setattr("app.services.cdc_job_config.refresh_cdc_job", lambda *args, **kwargs: None)
    monkeypatch.setattr("app.services.cdc_job_config.lock_cdc_job_for_edit", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        "app.services.s3_sources.resolve_cdc_source",
        lambda *args, **kwargs: fake,
    )
    monkeypatch.setattr(
        "app.services.dag_registry.register_dags",
        lambda *args, **kwargs: [],
    )
    monkeypatch.setattr(
        "app.services.dag_registry.replace_job_dags",
        lambda *args, **kwargs: [],
    )
    monkeypatch.setattr(
        "app.services.dag_registry.pause_job_dags",
        lambda *args, **kwargs: None,
    )
    monkeypatch.setattr(
        "app.services.dag_registry.pause_dag",
        lambda *args, **kwargs: None,
    )


@compiles(TINYINT, "sqlite")
def _compile_tinyint_sqlite(_type, _compiler, **_kw) -> str:
    """sqlite 无 TINYINT：降级为 INTEGER。"""
    return "INTEGER"


@compiles(BigInteger, "sqlite")
def _compile_bigint_sqlite(_type, _compiler, **_kw) -> str:
    """sqlite 仅 `INTEGER PRIMARY KEY` 自增：BIGINT 需降级为 INTEGER 才有 AUTO_INCREMENT 语义。"""
    return "INTEGER"
