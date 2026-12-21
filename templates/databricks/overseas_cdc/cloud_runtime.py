"""UNWIRED procurement integration boundary. Never turn this into flag-based approval.

The deployed immutable bundle must implement approved bootstrap/release lookup,
Airflow3 Connection.get + Secret Backend, TLS DictCursor MySQL execution DB,
SDK OAuth M2M REST, S3Hook readiness, schema ingestion and authenticated immutable
input publication. No secrets/XCom authority, local Worker/dbt, or readiness API.
Context manager must close connections on every poke/error/reschedule. cloud_assembly.assemble_workflow supplies an explicit multi-source candidate
with persistent hourly slots, full-map validation and whole original-run checks;
legacy assemble has no workflow fallback. These are content/resource candidates;
this registry entry stays unwired until independent approval + InputAuthority and
remote guard/publication are implemented. Real Cloud/Airflow DAG serialization/
import and all integration gates remain pending.
"""
from contextlib import contextmanager
from .contracts import ContractError


@contextmanager
def services(deployment_digest):
    raise ContractError('Cloud runtime wiring and independently approved deployment registry not implemented')
    yield  # pragma: no cover; keeps this an actual contextmanager, not an approval flag
