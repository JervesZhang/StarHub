import logging
from collections.abc import Callable, Generator

from sqlalchemy import create_engine, event
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from app.config import get_settings


LOG = logging.getLogger("star-hub-manager.db")
_EXTERNAL_ROLLBACK_ENABLED = "external_rollback_enabled"
_EXTERNAL_ROLLBACK_ACTIONS = "external_rollback_actions"


def register_external_rollback(db: Session, action: Callable[[], None]) -> None:
    """Run an idempotent external-system compensation if this DB tx rolls back."""
    if db.info.get(_EXTERNAL_ROLLBACK_ENABLED):
        db.info.setdefault(_EXTERNAL_ROLLBACK_ACTIONS, []).append(action)


@event.listens_for(Session, "after_commit")
def _clear_external_rollback_actions(db: Session) -> None:
    db.info.pop(_EXTERNAL_ROLLBACK_ACTIONS, None)


@event.listens_for(Session, "after_rollback")
def _run_external_rollback_actions(db: Session) -> None:
    actions = db.info.pop(_EXTERNAL_ROLLBACK_ACTIONS, [])
    for action in reversed(actions):
        try:
            action()
        except Exception:  # noqa: BLE001 - preserve the original DB failure
            LOG.exception("external rollback compensation failed")


class Base(DeclarativeBase):
    pass


_engine = None
_SessionLocal = None


def _set_mysql_utc(dbapi_connection, _connection_record) -> None:
    """Use UTC for this application's MySQL session, not the server globally.

    This aligns SQL-generated CURRENT_TIMESTAMP/NOW() with UTC-naive values
    from app.tz. It affects all tables using this connection; DATETIME values
    themselves are not timezone-converted, and historical rows are unchanged.
    """
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute("SET SESSION time_zone = '+00:00'")
    finally:
        cursor.close()


def get_engine():
    global _engine, _SessionLocal
    if _engine is None:
        settings = get_settings()
        _engine = create_engine(
            settings.mysql_dsn,
            pool_pre_ping=True,
            pool_recycle=settings.mysql_pool_recycle_sec,
            pool_size=settings.mysql_pool_size,
            max_overflow=settings.mysql_max_overflow,
            pool_timeout=settings.mysql_pool_timeout_sec,
            pool_use_lifo=True,
        )
        if _engine.dialect.name == "mysql":
            event.listen(_engine, "connect", _set_mysql_utc)
        _SessionLocal = sessionmaker(
            bind=_engine,
            autoflush=False,
            autocommit=False,
            info={_EXTERNAL_ROLLBACK_ENABLED: True},
        )
    return _engine


def session_factory() -> sessionmaker:
    get_engine()
    return _SessionLocal


def get_db() -> Generator[Session, None, None]:
    db = session_factory()()
    try:
        yield db
        had_writes = bool(db.new or db.dirty or db.deleted)
        db.commit()
        if had_writes:
            from app.services.cache import cache

            cache.invalidate_catalog()
            cache.invalidate_status()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
