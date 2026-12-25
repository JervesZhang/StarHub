import asyncio
import json

from sqlalchemy.exc import TimeoutError as SqlAlchemyTimeoutError

from app.http_errors import http_from_exc
from app.main import app, database_pool_timeout_handler


def test_pool_timeout_maps_to_service_unavailable():
    response = http_from_exc(SqlAlchemyTimeoutError("pool exhausted"))

    assert response.status_code == 503
    assert response.detail == "database connection pool exhausted"


def test_pool_timeout_has_a_concrete_app_handler():
    exc = SqlAlchemyTimeoutError("pool exhausted")

    response = asyncio.run(database_pool_timeout_handler(None, exc))

    assert app.exception_handlers[SqlAlchemyTimeoutError] is database_pool_timeout_handler
    assert response.status_code == 503
    assert json.loads(response.body) == {"detail": "database connection pool exhausted"}
