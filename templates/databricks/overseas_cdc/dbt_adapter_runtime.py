"""Unwired independent dbt runtime registry; not configurable by vars/env/receipt.

Must eventually authenticate approved release/RunAs, retrieve immutable inputs,
prove S3/schema/baseline/barriers and physical fencing using real deployments.
This implementation performs no I/O and cannot authorize even local writes.
"""
from contextlib import contextmanager
from .contracts import ContractError


@contextmanager
def services(cli_identities):
    raise ContractError('CDC adapter runtime registry UNWIRED; no authenticated hydration or write authorized')
    yield  # pragma: no cover; no context/approval can be yielded by default
