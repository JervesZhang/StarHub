"""Fixed registry candidate tests; synthetic authority/resources, no Cloud proof."""
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.approved_runtime_candidate import (DeploymentApproval, RuntimeBundle,
    ApprovedRuntimeRegistry, MAX_APPROVAL_SECONDS)
from overseas_cdc.cloud_runtime import services as unwired_services
from overseas_cdc.cloud_schedule import DirectorySpec, DirectoryPending
from overseas_cdc.contracts import ContractError
from overseas_cdc.remote_jobs import canonical
from test_cloud_assembly import runtime_fixture, Dependencies
from test_job_workflow import fixture


def registry_fixture():
    release = fixture()
    base, _, _, ca = runtime_fixture()
    config = canonical(dict(instance='i', database='d', tables=[dict(source_table=s.source_table,
        ods_table=s.ods_target, dwd_table=s.warehouse_target) for s in release.sources])).encode()
    spec = replace(base, release_digest=release.digest, config_digest=sha256(config).hexdigest(),
        target_tables=release.targets, databricks_host=release.databricks_host,
        directories=tuple(DirectorySpec('b', kind+'/'+s.source_table, kind)
            for s in release.sources for kind in ('business', 'schema')))
    bundle = RuntimeBundle(canonical(spec.document()).encode(), canonical(release.document()).encode(), config, ca)
    approval = DeploymentApproval(spec.dag_id, spec.digest, 2, 1000, 2000)
    dependencies = Dependencies(spec)
    authority = types.SimpleNamespace(capture_and_publish=lambda **kw:b'{}')
    registry = ApprovedRuntimeRegistry(approval, bundle, spec.dag_id, 2, spec.digest, (),
        authority, dependencies, lambda:1500)
    return registry, spec, dependencies


class ApprovedRuntimeCandidateTest(unittest.TestCase):
    def setUp(self):
        self.registry, self.spec, self.deps = registry_fixture()

    def test_fixed_workflow_assembles_and_closes_without_local_dbt(self):
        with self.registry.services(self.spec.digest) as controller:
            self.assertEqual(controller.release.targets, self.spec.target_tables)
            self.assertEqual(controller.deployment_digest, self.spec.digest)
        self.assertEqual(self.deps.db.closed, 1)
        self.assertEqual(self.deps.s3_client.closed, 1)

    def test_default_runtime_stays_unwired_and_no_network(self):
        with patch('overseas_cdc.cloud_assembly.AirflowDependencies.connection') as connection:
            with self.assertRaises(ContractError):
                with unwired_services(self.spec.digest):pass
            connection.assert_not_called()

    def test_unknown_digest_rejected_before_credentials(self):
        with self.assertRaises(ContractError):
            with self.registry.services('f'*64):pass
        self.assertEqual(self.deps.calls, [])

    def test_revoked_digest_rejected_before_credentials(self):
        registry = replace(self.registry, revoked_runtime_digests=(self.spec.digest,))
        with self.assertRaises(ContractError):
            with registry.services(self.spec.digest):pass
        self.assertEqual(self.deps.calls, [])

    def test_expiry_boundary_rejected_before_credentials(self):
        registry = replace(self.registry, clock=lambda:2000)
        with self.assertRaises(ContractError):
            with registry.services(self.spec.digest):pass
        self.assertEqual(self.deps.calls, [])

    def test_not_before_boundary_inclusive(self):
        with replace(self.registry, clock=lambda:1000).services(self.spec.digest):pass
        self.assertEqual(self.deps.db.closed, 1)

    def test_before_validity_rejected_before_credentials(self):
        with self.assertRaises(ContractError):
            with replace(self.registry, clock=lambda:999).services(self.spec.digest):pass
        self.assertEqual(self.deps.calls, [])

    def test_boolean_float_clock_rejected_before_credentials(self):
        for value in (True, 1500.0, '1500', -1, 2**63):
            with self.subTest(value=value), self.assertRaises(ContractError):
                with replace(self.registry, clock=lambda:value).services(self.spec.digest):pass
        self.assertEqual(self.deps.calls, [])

    def test_clock_failure_redacted_and_no_credentials(self):
        def fail():raise RuntimeError('SYNTHETIC_SECRET')
        with self.assertRaises(ContractError) as caught:
            with replace(self.registry, clock=fail).services(self.spec.digest):pass
        self.assertNotIn('SYNTHETIC_SECRET', str(caught.exception))
        self.assertEqual(self.deps.calls, [])

    def test_generation_mismatch_cannot_select_older_deployment(self):
        for generation in (1, 3, True):
            with self.subTest(generation=generation), self.assertRaises(ContractError):
                replace(self.registry, active_generation=generation)
        self.assertEqual(self.deps.calls, [])

    def test_active_digest_mismatch_rejected_at_construction(self):
        with self.assertRaises(ContractError):replace(self.registry, active_runtime_digest='f'*64)
        self.assertEqual(self.deps.calls, [])

    def test_deployment_dag_mismatch_rejected_at_construction(self):
        with self.assertRaises(ContractError):replace(self.registry, deployment_dag_id='other')
        self.assertEqual(self.deps.calls, [])

    def test_approval_dag_mismatch_rejected_against_runtime(self):
        approval = replace(self.registry.approval, dag_id='other')
        with self.assertRaises(ContractError):self.registry.bundle.validate(approval)
        self.assertEqual(self.deps.calls, [])

    def test_runtime_hash_tamper_rejected_at_preflight(self):
        bundle = replace(self.registry.bundle, runtime_bytes=b' '+self.registry.bundle.runtime_bytes)
        with self.assertRaises(ContractError):replace(self.registry, bundle=bundle)
        self.assertEqual(self.deps.calls, [])

    def test_release_config_ca_tamper_rejected_at_preflight(self):
        for field in ('release_bytes', 'config_bytes', 'ca_bytes'):
            bundle = replace(self.registry.bundle, **{field:getattr(self.registry.bundle,field)+b' '})
            with self.subTest(field=field), self.assertRaises(ContractError):replace(self.registry, bundle=bundle)
        self.assertEqual(self.deps.calls, [])

    def test_self_consistent_changed_config_cannot_select_fixed_runtime(self):
        config = self.registry.bundle.config_bytes.replace(b'"d"', b'"other"')
        spec = replace(self.spec, config_digest=sha256(config).hexdigest())
        bundle = replace(self.registry.bundle, config_bytes=config, runtime_bytes=canonical(spec.document()).encode())
        with self.assertRaises(ContractError):replace(self.registry, bundle=bundle)
        self.assertEqual(self.deps.calls, [])

    def test_self_consistent_wrong_mapping_rejected_by_full_release_scope(self):
        config = self.registry.bundle.config_bytes.replace(b'"d"', b'"other"')
        spec = replace(self.spec, config_digest=sha256(config).hexdigest())
        bundle = replace(self.registry.bundle, config_bytes=config, runtime_bytes=canonical(spec.document()).encode())
        approval = replace(self.registry.approval, runtime_digest=spec.digest)
        with self.assertRaises(ContractError):
            replace(self.registry, bundle=bundle, approval=approval, active_runtime_digest=spec.digest)
        self.assertEqual(self.deps.calls, [])

    def test_self_consistent_host_and_region_drift_rejected_before_credentials(self):
        for fields in (dict(databricks_host='https://other.invalid'), dict(region='eu-west-1')):
            spec = replace(self.spec, **fields)
            bundle = replace(self.registry.bundle, runtime_bytes=canonical(spec.document()).encode())
            approval = replace(self.registry.approval, runtime_digest=spec.digest)
            with self.subTest(fields=fields), self.assertRaises(ContractError):
                replace(self.registry, bundle=bundle, approval=approval, active_runtime_digest=spec.digest)
        self.assertEqual(self.deps.calls, [])

    def test_bundle_does_not_allow_mutable_or_oversize_bytes(self):
        for value in (bytearray(b'{}'), b'', b'x'*(1024*1024+1)):
            with self.subTest(kind=type(value).__name__), self.assertRaises(ContractError):
                replace(self.registry.bundle, config_bytes=value)

    def test_approval_exact_integer_bounded_interval(self):
        for fields in (dict(generation=True), dict(not_before_epoch=True), dict(expires_epoch=1500.0),
                dict(expires_epoch=1000), dict(expires_epoch=1000+MAX_APPROVAL_SECONDS+1)):
            with self.subTest(fields=fields), self.assertRaises(ContractError):replace(self.registry.approval, **fields)

    def test_revocations_are_immutable_unique_canonical_digests(self):
        for values in ([self.spec.digest], (self.spec.digest,self.spec.digest), ('F'*64,)):
            with self.subTest(values=values), self.assertRaises(ContractError):
                replace(self.registry, revoked_runtime_digests=values)

    def test_no_authority_or_clock_import_path(self):
        for fields in (dict(authority='evil.module'), dict(authority=object()), dict(clock='evil.clock')):
            with self.subTest(fields=fields), self.assertRaises(ContractError):replace(self.registry, **fields)
        self.assertEqual(self.deps.calls, [])

    def test_task_cannot_supply_approval_bundle_authority_or_clock(self):
        for field in ('approval', 'bundle', 'authority', 'clock', 'generation'):
            with self.subTest(field=field), self.assertRaises(TypeError):
                self.registry.services(self.spec.digest, **{field:object()})
        self.assertEqual(self.deps.calls, [])

    def test_expiry_during_resource_acquisition_never_yields_and_closes(self):
        times = iter((1999, 2000))
        registry = replace(self.registry, clock=lambda:next(times))
        yielded = False
        with self.assertRaises(ContractError):
            with registry.services(self.spec.digest):yielded = True
        self.assertFalse(yielded)
        self.assertEqual(self.deps.db.closed, 1)
        self.assertEqual(self.deps.s3_client.closed, 1)

    def test_task_error_redacted_and_closes(self):
        with self.assertRaises(ContractError) as caught:
            with self.registry.services(self.spec.digest):raise RuntimeError('SYNTHETIC_SECRET')
        self.assertNotIn('SYNTHETIC_SECRET', str(caught.exception))
        self.assertEqual(self.deps.db.closed, 1)
        self.assertEqual(self.deps.s3_client.closed, 1)

    def test_directory_pending_preserved_without_automatic_lease_release(self):
        with self.assertRaises(DirectoryPending):
            with self.registry.services(self.spec.digest):raise DirectoryPending('missing done')
        self.assertEqual(self.deps.db.closed, 1)
        self.assertEqual(self.deps.s3_client.closed, 1)

    def test_interrupt_preserved_and_resources_close(self):
        with self.assertRaises(KeyboardInterrupt):
            with self.registry.services(self.spec.digest):raise KeyboardInterrupt()
        self.assertEqual(self.deps.db.closed, 1)
        self.assertEqual(self.deps.s3_client.closed, 1)


if __name__ == '__main__':unittest.main()
