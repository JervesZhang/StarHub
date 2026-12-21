"""Static, stdlib-only tests for non-secret manager ConfigMap templates."""
import ast
import json
from pathlib import Path
import re
import unittest

ASSETS = Path(__file__).resolve().parents[1]
ROOT = ASSETS.parents[1]


def config_data(text):
    first = text.split("\n---\n", 1)[0]
    body = first.split("\ndata:\n", 1)[1]
    pairs = []
    for line in body.splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        match = re.fullmatch(r'  ([A-Z][A-Z0-9_]*): (".*")', line)
        if not match:
            raise AssertionError("ConfigMap values must be quoted strings: " + line)
        pairs.append((match.group(1), json.loads(match.group(2))))
    if len(pairs) != len(dict(pairs)):
        raise AssertionError("Duplicate ConfigMap key")
    return dict(pairs)


class ManagerConfigMapTests(unittest.TestCase):
    def setUp(self):
        self.manifest = (ASSETS / "cdc-manager.yaml").read_text(encoding="utf-8")
        self.config = (ASSETS / "cdc-manager-config.yaml").read_text(encoding="utf-8")
        self.data = config_data(self.config)
        self.tree = ast.parse((ROOT / "cdc-manager/app/config.py").read_text(encoding="utf-8"))
        self.fields = {n.target.id: n.value for n in ast.walk(self.tree)
                       if isinstance(n, ast.AnnAssign) and isinstance(n.target, ast.Name)}

    def test_values_are_strings_and_application_recognizes_every_key(self):
        self.assertTrue(all(isinstance(v, str) for v in self.data.values()))
        self.assertLessEqual(set(self.data) - {"CDC_MANAGER_HOST", "CDC_MANAGER_PORT"},
                             {key.upper() for key in self.fields})

    def test_default_values_match_current_settings(self):
        for key, value in self.data.items():
            if key in {"CDC_MANAGER_HOST", "CDC_MANAGER_PORT", "KAFKA_CONNECT_URL", "SCHEMA_REGISTRY_URL"}:
                continue
            node = self.fields[key.lower()]
            if isinstance(node, ast.Call):
                node = next(kw.value for kw in node.keywords if kw.arg == "default")
            default = ast.literal_eval(node)
            if isinstance(default, bool):
                expected = str(default).lower()
            elif isinstance(default, float) and default.is_integer():
                expected = str(int(default))
            else:
                expected = str(default)
            self.assertEqual(value, expected, key)

    def test_sensitive_and_shared_keys_are_not_duplicated(self):
        excluded = {"MYSQL_DSN", "AUTH_SECRET", "CREDENTIAL_SECRET",
                    "AUTH_BOOTSTRAP_USER", "AUTH_BOOTSTRAP_PASSWORD", "AUTH_BOOTSTRAP_DISPLAY_NAME",
                    "STARROCKS_USER", "STARROCKS_PASSWORD", "DATAPHIN_ACCESS_KEY_ID",
                    "DATAPHIN_ACCESS_KEY_SECRET", "FEISHU_WEBHOOK_URL", "FEISHU_WEBHOOK_SECRET",
                    "KAFKA_BOOTSTRAP", "CONNECT_OFFSETS_TOPIC"}
        self.assertFalse(excluded & set(self.data))
        self.assertIn("name: cdc-manager-secrets", self.manifest)
        self.assertIn("name: kafka-common", self.manifest)
        self.assertIn("name: cdc-manager-config", self.manifest)

    def test_standalone_template_matches_default_namespace_and_is_isolated(self):
        example_path = ASSETS / "examples/cdc-manager-config.example.yaml"
        example = example_path.read_text(encoding="utf-8")
        header = self.config.replace("__CDC_NAMESPACE__", "rootdata-prod")
        self.assertEqual(example[example.index("apiVersion:"):].rstrip(), header.rstrip())
        self.assertEqual(config_data(example), config_data(header))
        self.assertNotIn(example_path, list(ASSETS.glob("*.yaml")))

    def test_workload_only_references_independently_managed_configuration(self):
        self.assertEqual(re.findall(r"(?m)^kind: (\S+)$", self.manifest), ["Service", "Deployment"])
        self.assertEqual(re.findall(r"(?m)^kind: (\S+)$", self.config), ["ConfigMap"])
        self.assertNotIn("\ndata:", self.manifest)
        self.assertIn("            - configMapRef:\n                name: cdc-manager-config", self.manifest)
        self.assertIn("            - secretRef:\n                name: cdc-manager-secrets", self.manifest)

    def test_secret_template_includes_dataphin_credentials_recognized_by_settings(self):
        text = (ASSETS / "examples/cdc-manager-secrets.example.yaml").read_text(encoding="utf-8")
        pairs = re.findall(r"(?m)^  ([A-Z][A-Z0-9_]*): ('[^\n]*')$", text.split("\nstringData:\n", 1)[1])
        values = {key: ast.literal_eval(value) for key, value in pairs}
        self.assertEqual(len(pairs), len(values), "Duplicate Secret key")
        self.assertEqual(set(values), {
            "MYSQL_DSN", "AUTH_SECRET", "CREDENTIAL_SECRET", "AUTH_BOOTSTRAP_USER",
            "AUTH_BOOTSTRAP_PASSWORD", "AUTH_BOOTSTRAP_DISPLAY_NAME", "STARROCKS_USER",
            "STARROCKS_PASSWORD", "DATAPHIN_ACCESS_KEY_ID", "DATAPHIN_ACCESS_KEY_SECRET",
        })
        self.assertLessEqual(set(values), {key.upper() for key in self.fields})
        self.assertEqual(values["DATAPHIN_ACCESS_KEY_ID"], "REPLACE_WITH_DATAPHIN_ACCESS_KEY_ID")
        self.assertEqual(values["DATAPHIN_ACCESS_KEY_SECRET"], "REPLACE_WITH_RAW_DATAPHIN_ACCESS_KEY_SECRET")

    def test_secret_template_matches_kite_guide(self):
        template = (ASSETS / "examples/cdc-manager-secrets.example.yaml").read_text(encoding="utf-8")
        guide = (ROOT / "docs/通过 Kite 创建 cdc-manager Secret.md").read_text(encoding="utf-8")
        yaml_block = re.search(r"(?ms)^```yaml\n(.*?)^```$", guide)
        self.assertIsNotNone(yaml_block)
        self.assertEqual(yaml_block.group(1).rstrip(), template.rstrip())
        self.assertIn("完整模板含 **10 个 key**", guide)
        for key in ("DATAPHIN_ACCESS_KEY_ID", "DATAPHIN_ACCESS_KEY_SECRET"):
            self.assertIn("| `" + key + "` |", guide)

    def test_dataphin_credentials_are_excluded_from_non_secret_package_inputs(self):
        example = ASSETS / "examples/cdc-manager-secrets.example.yaml"
        package_inputs = list(ASSETS.glob("*.yaml"))
        self.assertNotIn(example, package_inputs)
        for path in package_inputs:
            text = path.read_text(encoding="utf-8")
            self.assertNotRegex(text, r"(?m)^kind: Secret$")
            for key in ("DATAPHIN_ACCESS_KEY_ID", "DATAPHIN_ACCESS_KEY_SECRET"):
                self.assertNotIn(key, text, path.name)
        config_example = (ASSETS / "examples/cdc-manager-config.example.yaml").read_text(encoding="utf-8")
        self.assertNotIn("DATAPHIN_ACCESS_KEY_ID", config_data(config_example))
        self.assertNotIn("DATAPHIN_ACCESS_KEY_SECRET", config_data(config_example))

    def test_integrations_remain_disabled_and_tls_verification_is_not_skipped(self):
        for key in ("DATAPHIN_ENABLED", "STARROCKS_SYNC_READINESS", "DATAPHIN_IGNORE_SSL", "ERP_IGNORE_SSL"):
            self.assertEqual(self.data[key], "false", key)
        for key in ("STARROCKS_HOST", "ERP_API_BASE_URL", "OSS_ENDPOINT", "OSS_BUCKET"):
            self.assertEqual(self.data[key], "", key)
        self.assertEqual(self.data["AUTH_ENABLED"], "true")
        self.assertEqual(self.data["PARTITION_TIMEZONE"], "Asia/Shanghai")


if __name__ == "__main__":
    unittest.main()
