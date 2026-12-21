"""Fixed deployment-registry -> workflow assembly candidate, NOT a trust root.

All constructor inputs (approval, active generation, revocations, bundles,
authority, dependencies and clock) must come from independently protected
immutable deployment code. Never construct this from DAG conf, XCom, Parameters,
Variable/Connection payloads, S3 done, a self-declared digest or import path.
This supplies no approval issuance, signing, freshness attestation, InputAuthority
implementation, remote per-write authorization, fencing or production acceptance.
Default cloud_runtime.services deliberately remains UNWIRED.
"""
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
import time

from .cloud_assembly import RuntimeSpec, assemble_workflow, digest
from .contracts import ContractError
from job_workflow_candidate.cloud import validate_workflow_mapping
from job_workflow_candidate.release import WorkflowRelease

MAX_APPROVAL_SECONDS = 7 * 24 * 60 * 60
MAX_EPOCH = 2**63 - 1


def epoch(value):
    if type(value) is not int or not 0 <= value <= MAX_EPOCH:
        raise ContractError('exact nonnegative deployment epoch required')


@dataclass(frozen=True)
class DeploymentApproval:
    dag_id: str
    runtime_digest: str
    generation: int
    not_before_epoch: int
    expires_epoch: int

    def __post_init__(self):
        if (not isinstance(self.dag_id, str) or not self.dag_id or len(self.dag_id) > 512
                or self.dag_id != self.dag_id.strip()
                or any(ord(c) < 32 or ord(c) == 127 for c in self.dag_id)):
            raise ContractError('fixed deployment DAG identity required')
        digest(self.runtime_digest)
        if type(self.generation) is not int or not 1 <= self.generation <= MAX_EPOCH:
            raise ContractError('exact positive deployment generation required')
        epoch(self.not_before_epoch)
        epoch(self.expires_epoch)
        if not 0 < self.expires_epoch - self.not_before_epoch <= MAX_APPROVAL_SECONDS:
            raise ContractError('bounded half-open deployment approval interval required')


@dataclass(frozen=True)
class RuntimeBundle:
    runtime_bytes: bytes
    release_bytes: bytes
    config_bytes: bytes
    ca_bytes: bytes

    def __post_init__(self):
        if any(type(raw) is not bytes or not raw or len(raw) > 1024 * 1024
               for raw in (self.runtime_bytes, self.release_bytes, self.config_bytes, self.ca_bytes)):
            raise ContractError('bounded immutable deployment bundle bytes required')

    def validate(self, approval):
        if not isinstance(approval, DeploymentApproval):
            raise ContractError('fixed deployment approval descriptor required')
        spec = RuntimeSpec.from_bytes(self.runtime_bytes, approval.runtime_digest)
        if spec.dag_id != approval.dag_id:
            raise ContractError('deployment approval and runtime DAG differ')
        release = WorkflowRelease.from_bytes(self.release_bytes, spec.release_digest)
        validate_workflow_mapping(release, self.config_bytes, spec.target_tables)
        if release.region != spec.region or release.databricks_host != spec.databricks_host:
            raise ContractError('fixed deployment release endpoint/region differs')
        if (sha256(self.config_bytes).hexdigest() != spec.config_digest
                or sha256(self.ca_bytes).hexdigest() != spec.mysql_ca_digest):
            raise ContractError('fixed deployment config/CA bytes differ')
        return spec


@dataclass(frozen=True)
class ApprovedRuntimeRegistry:
    """One fixed active deployment; no per-task approval/bundle/authority override.

    Retiring/revoking/changing generation requires a new independently published
    registry snapshot. An old snapshot can still be replayed unless the deployment
    platform enforces current snapshot selection. This class cannot prove that.
    Approval is checked before resource acquisition and again before yielding.
    Expiration is NOT cancellation/release of persistent leases. A long-running
    remote Job still needs independently wired per-write authority and recovery.
    """
    approval: DeploymentApproval
    bundle: RuntimeBundle
    deployment_dag_id: str
    active_generation: int
    active_runtime_digest: str
    revoked_runtime_digests: tuple[str, ...]
    authority: object
    dependencies: object = None
    clock: object = None

    def __post_init__(self):
        if not isinstance(self.approval, DeploymentApproval) or not isinstance(self.bundle, RuntimeBundle):
            raise ContractError('fixed approval and bundle required')
        digest(self.active_runtime_digest)
        if (self.deployment_dag_id != self.approval.dag_id
                or type(self.active_generation) is not int
                or self.active_generation != self.approval.generation
                or self.active_runtime_digest != self.approval.runtime_digest):
            raise ContractError('fixed active deployment DAG/generation/digest mismatch')
        if (not isinstance(self.revoked_runtime_digests, tuple)
                or len(set(self.revoked_runtime_digests)) != len(self.revoked_runtime_digests)):
            raise ContractError('immutable unique deployment revocation tuple required')
        for value in self.revoked_runtime_digests:
            digest(value)
        if not callable(getattr(self.authority, 'capture_and_publish', None)):
            raise ContractError('fixed InputAuthority implementation required')
        if self.clock is not None and not callable(self.clock):
            raise ContractError('fixed deployment clock required')
        # Complete bundle preflight, not merely matching a caller-supplied hash.
        self.bundle.validate(self.approval)

    def _select(self, deployment_digest):
        digest(deployment_digest)
        if (deployment_digest != self.active_runtime_digest
                or deployment_digest in self.revoked_runtime_digests):
            raise ContractError('deployment is not the fixed active unrevoked runtime')
        try:
            now = self.clock() if self.clock is not None else int(time.time())
            epoch(now)
        except Exception:
            raise ContractError('deployment clock unavailable or invalid') from None
        if not self.approval.not_before_epoch <= now < self.approval.expires_epoch:
            raise ContractError('deployment approval outside half-open validity interval')
        return self.bundle.validate(self.approval)

    @contextmanager
    def services(self, deployment_digest):
        spec = self._select(deployment_digest)
        with assemble_workflow(spec=spec, release_bytes=self.bundle.release_bytes,
                config_bytes=self.bundle.config_bytes, ca_bytes=self.bundle.ca_bytes,
                authority=self.authority, dependencies=self.dependencies) as controller:
            # Connections can be slow: no controller exposed after approval expiry.
            self._select(deployment_digest)
            yield controller
