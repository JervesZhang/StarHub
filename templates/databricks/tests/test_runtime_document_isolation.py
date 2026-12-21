"""Detached runtime document content; no independent approval or Cloud proof."""
from hashlib import sha256
from pathlib import Path
import sys
import types
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from overseas_cdc.cloud_assembly import RuntimeSpec, assemble, assemble_workflow
from overseas_cdc.remote_jobs import canonical
from test_cloud_assembly import runtime_fixture, Dependencies
from test_approved_runtime_candidate import registry_fixture


class RuntimeDocumentIsolationTest(unittest.TestCase):
    def setUp(self):
        self.spec, self.release, self.config, self.ca = runtime_fixture()
        self.original = canonical(self.spec.document())
        self.digest = self.spec.digest
        self.directories = tuple((d.bucket, d.root, d.kind) for d in self.spec.directories)

    def assert_fixed(self):
        self.assertEqual(tuple((d.bucket, d.root, d.kind) for d in self.spec.directories), self.directories)
        self.assertEqual(canonical(self.spec.document()), self.original)
        self.assertEqual(self.spec.digest, self.digest)

    def test_exported_root_cannot_mutate_fixed_directory(self):
        self.spec.document()['directories'][0]['root'] = 'changed/[glob]'
        self.assert_fixed()

    def test_exported_bucket_cannot_mutate_fixed_directory(self):
        self.spec.document()['directories'][0]['bucket'] = 'foreign-bucket'
        self.assert_fixed()

    def test_exported_kind_cannot_bypass_constructor_scope(self):
        self.spec.document()['directories'][0]['kind'] = 'schema'
        self.assert_fixed()

    def test_separate_exports_do_not_share_directory_dictionaries(self):
        first, second = self.spec.document(), self.spec.document()
        for a, b, fixed in zip(first['directories'], second['directories'], self.spec.directories):
            self.assertIsNot(a, b)
            self.assertIsNot(a, fixed.__dict__)
        first['directories'][1].clear()
        self.assertEqual(canonical(second), self.original)
        self.assert_fixed()

    def test_export_edit_does_not_change_canonical_runtime_digest(self):
        exported = self.spec.document()
        exported['directories'][0].update(bucket='other', root='other', kind='schema')
        self.assertNotEqual(sha256(canonical(exported).encode()).hexdigest(), self.digest)
        self.assertEqual(self.spec.digest, self.digest)

    def test_legacy_assembly_retains_fixed_scope_after_export_edit(self):
        deps = Dependencies(self.spec)
        self.spec.document()['directories'][0]['root'] = 'other'
        authority = types.SimpleNamespace(capture_and_publish=lambda **kw: b'{}')
        with assemble(spec=self.spec, release_bytes=self.release, config_bytes=self.config,
                      ca_bytes=self.ca, authority=authority, dependencies=deps) as controller:
            observed = tuple((d.bucket, d.root, d.kind) for d in controller.directories)
        self.assertEqual(observed, self.directories)
        self.assertEqual(deps.db.closed, 1)
        self.assertEqual(deps.s3_client.closed, 1)

    def test_workflow_assembly_retains_revalidated_bundle_scope(self):
        registry, _, deps = registry_fixture()
        spec = registry.bundle.validate(registry.approval)
        before = tuple((d.bucket, d.root, d.kind) for d in spec.directories)
        spec.document()['directories'][0]['root'] = 'other'
        with assemble_workflow(spec=spec, release_bytes=registry.bundle.release_bytes,
                config_bytes=registry.bundle.config_bytes, ca_bytes=registry.bundle.ca_bytes,
                authority=registry.authority, dependencies=deps) as controller:
            observed = tuple((d.bucket, d.root, d.kind) for d in controller.directories)
        self.assertEqual(observed, before)
        self.assertEqual(deps.db.closed, 1)
        self.assertEqual(deps.s3_client.closed, 1)

    def test_top_level_export_edits_are_detached(self):
        exported = self.spec.document()
        exported['dag_id'] = 'other'
        exported['target_tables'] = ('other.schema.table',)
        exported['directories'].append({'bucket': 'other', 'root': 'other', 'kind': 'schema'})
        self.assert_fixed()

    def test_original_canonical_bytes_roundtrip_unchanged(self):
        raw = self.original.encode('utf-8')
        parsed = RuntimeSpec.from_bytes(raw, self.digest)
        self.assertEqual(parsed, self.spec)
        self.assertEqual(parsed.digest, self.digest)

    def test_removing_exported_members_cannot_change_runtime(self):
        exported = self.spec.document()
        exported['directories'].clear()
        exported.clear()
        self.assert_fixed()


if __name__ == '__main__':
    unittest.main()
