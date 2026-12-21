from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

import app.db as db_module


@pytest.mark.parametrize("dialect", ["mysql", "sqlite"])
def test_engine_uses_configured_pool_limits(dialect):
    settings = SimpleNamespace(
        mysql_dsn="mysql+pymysql://user:pass@db/meta",
        mysql_pool_size=12,
        mysql_max_overflow=18,
        mysql_pool_timeout_sec=7.5,
        mysql_pool_recycle_sec=1800,
    )
    engine = Mock()
    engine.dialect.name = dialect
    factory = Mock()
    old_engine, old_factory = db_module._engine, db_module._SessionLocal
    db_module._engine = None
    db_module._SessionLocal = None
    try:
        with (
            patch.object(db_module, "get_settings", return_value=settings),
            patch.object(db_module, "create_engine", return_value=engine) as create_engine,
            patch.object(db_module, "sessionmaker", return_value=factory) as sessionmaker,
            patch.object(db_module.event, "listen") as listen,
        ):
            assert db_module.get_engine() is engine
            assert db_module.session_factory() is factory

        create_engine.assert_called_once_with(
            settings.mysql_dsn,
            pool_pre_ping=True,
            pool_recycle=1800,
            pool_size=12,
            max_overflow=18,
            pool_timeout=7.5,
            pool_use_lifo=True,
        )
        if dialect == "mysql":
            listen.assert_called_once_with(engine, "connect", db_module._set_mysql_utc)
        else:
            listen.assert_not_called()
        sessionmaker.assert_called_once_with(
            bind=engine,
            autoflush=False,
            autocommit=False,
            info={"external_rollback_enabled": True},
        )
    finally:
        db_module._engine = old_engine
        db_module._SessionLocal = old_factory
