"""Pinned hourly schema capture CANDIDATE; NOT an authenticated InputAuthority.

No remote publication, Delta writes, independent approval or default Cloud wiring.
A deployed isolation implementation must exclude producer mutation and all schema
metadata writers throughout the scope. This file supplies no such implementation;
synthetic hold/receipt/content checks do not establish freeze or source coverage.
Ingestion and per-table capture use separate transactions, not batch atomicity.
A failure after ingestion can leave committed audit/metadata and must propagate.
"""
from abc import ABC, abstractmethod
from copy import deepcopy
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256

from .cloud_schedule import DirectorySpec, HourlyRequest
from .contracts import ContractError
from .readiness import inspect_directory, read_snapshot_object, recheck_directory
from .readiness_input import validate_readiness_input
from .remote_jobs import canonical
from .schema_evolve import capture
from .schema_ingestion import ingest_events, parse_records
from .schema_input import configured_tables, schema_input_bytes

# Bounded LOCAL candidate policy, not certified production capacity.
MAX_SCHEMA_BATCH_BYTES = 16 * 1024 * 1024
MAX_SCHEMA_BATCH_EVENTS = 10000


class SchemaCaptureIsolation(ABC):
    """Required protected deployment seam, not a boolean/no-op/lease authority.

    hold must maintain exclusive producer and schema-metadata scope, verify source
    hour coverage/baselines, and propagate interruption/lost exclusion. A local
    advisory lock alone is insufficient. Real implementation and G3/G4/G8 are open.
    """
    @abstractmethod
    def hold(self, *, request, config_bytes, readiness_bytes):
        raise NotImplementedError


@dataclass(frozen=True)
class PinnedSchemaCaptureCandidate:
    """Fixed deployment selection; capture bytes only, never capture_and_publish.

    Constructor inputs must come from protected deployment code, not run conf or
    receipt-derived directory/target specs. A self-declared digest is not approval.
    The caller must publish immutable inputs with remote access verification before
    any controller prepare/remote write can be enabled. This is not that authority.
    """
    deployment_digest: str
    dag_id: str
    timezone: str
    config_bytes: bytes
    directories: tuple
    metastore_id: str
    target_tables: tuple
    s3: object
    metadata: object
    isolation: SchemaCaptureIsolation

    def __post_init__(self):
        # Typed request validation reuses the fixed DAG/timezone/digest contract.
        HourlyRequest(self.dag_id, 'capture-contract', '2026121309', '2026121309',
                      self.timezone, self.deployment_digest)
        if not isinstance(self.config_bytes, bytes):
            raise ContractError('immutable fixed capture config bytes required')
        configured_tables(self.config_bytes, self.target_tables)
        if (not isinstance(self.directories, tuple) or not self.directories or
                any(not isinstance(d, DirectorySpec) for d in self.directories) or
                {d.kind for d in self.directories} != {'business', 'schema'} or
                len({(d.bucket, d.root) for d in self.directories}) != len(self.directories)):
            raise ContractError('distinct fixed business/schema capture specs required')
        if not isinstance(self.isolation, SchemaCaptureIsolation):
            raise ContractError('explicit deployed schema capture isolation required')
        # Validate full metastore/target content without I/O or snapshot recapture.
        from .remote_jobs import JobBinding
        binding = JobBinding(region='capture', dag_id=self.dag_id, hour='2026121309',
                   release_digest='0' * 64, job_id=1, workspace_id=1,
                   metastore_id=self.metastore_id, target_tables=self.target_tables,
                   config_digest=sha256(self.config_bytes).hexdigest(),
                   readiness_digest='0' * 64, schema_snapshot_digest='0' * 64)
        if (binding.metastore_id != self.metastore_id or
                binding.target_tables != self.target_tables):
            raise ContractError('canonical fixed metastore and target ordering required')

    def capture(self, *, request, config_bytes, readiness_bytes):
        if (not isinstance(request, HourlyRequest) or
                (request.deployment_digest, request.dag_id, request.timezone) !=
                (self.deployment_digest, self.dag_id, self.timezone) or
                config_bytes != self.config_bytes or not isinstance(config_bytes, bytes)):
            raise ContractError('request/config differs from fixed schema capture deployment')
        # Reject mismatched, malformed or oversized receipts BEFORE isolation/I/O.
        receipt = validate_readiness_input(readiness_bytes, request=request,
                                          directories=self.directories)
        config, entries = configured_tables(self.config_bytes, self.target_tables)
        total = sum(obj[1] for row in receipt['directories'] if row['kind'] == 'schema'
                    for obj in row['objects'])
        if total > MAX_SCHEMA_BATCH_BYTES:
            raise ContractError('schema capture batch byte budget exceeded')
        with self._isolated(request=request, config_bytes=self.config_bytes,
                                 readiness_bytes=readiness_bytes):
            snapshots = []
            # Reconstruct from actual inspections, NEVER receipt-derived identities.
            for spec, expected in zip(self.directories, receipt['directories']):
                h = request.hour if spec.kind == 'business' else request.schema_hour
                snapshot = inspect_directory(self.s3, spec.bucket, spec.root + '/hr=' + h + '/',
                                             h, request.timezone,
                                             '.parquet' if spec.kind == 'business' else '.json')
                actual = dict(kind=spec.kind, **snapshot.summary(), objects=snapshot.objects)
                if canonical(actual) != canonical(expected):
                    raise ContractError('live directory differs from fixed capture receipt')
                snapshots.append((spec, snapshot))
            events = []
            # Parse EVERY pinned object before the FIRST metadata mutation.
            for spec, snapshot in snapshots:
                if spec.kind != 'schema':
                    continue
                for key in snapshot.keys:
                    raw = read_snapshot_object(self.s3, snapshot, key, MAX_SCHEMA_BATCH_BYTES)
                    parsed = parse_records(raw, key, config['instance'], config['database'],
                                           expected_hour=request.schema_hour,
                                           expected_timezone=request.timezone)
                    if len(events) + len(parsed) > MAX_SCHEMA_BATCH_EVENTS:
                        raise ContractError('schema capture batch event budget exceeded')
                    if any(event['table_name'] not in entries for event in parsed):
                        raise ContractError('schema capture event source outside fixed table scope')
                    events.extend(deepcopy(parsed))
            self._recheck(snapshots)
            # Existing ingestion preserves unsafe audit and short per-source commits.
            # Empty input still requires a real pre-existing baseline for EVERY table.
            ingest_events(self.metadata, events)
            fixed = {name: capture(self.metadata, (config['instance'], config['database'], name))
                     for name in entries}
            raw = schema_input_bytes(request=request, config_bytes=self.config_bytes,
                                     readiness_bytes=readiness_bytes,
                                     metastore_id=self.metastore_id,
                                     target_tables=self.target_tables, snapshots=fixed)
            self._recheck(snapshots)
            return raw  # Content only: no publication, write authorization or lease release.

    def _recheck(self, snapshots):
        for spec, snapshot in snapshots:
            recheck_directory(self.s3, snapshot,
                              '.parquet' if spec.kind == 'business' else '.json')

    @contextmanager
    def _isolated(self, **kwargs):
        # Do not let an invalid deployment context turn interruption/failure into
        # None/success or replace the original failure with cleanup diagnostics.
        primary = None
        try:
            with self.isolation.hold(**kwargs):
                try:
                    yield
                except BaseException as error:
                    primary = error
                    raise
        except BaseException:
            if primary is not None:
                raise primary from None
            raise
        if primary is not None:
            raise primary from None
