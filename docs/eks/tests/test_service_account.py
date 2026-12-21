"""Static checks for S3 identity guidance; no AWS or cluster calls."""
from pathlib import Path
import re
import unittest

ASSETS = Path(__file__).resolve().parents[1]
DOCS = ASSETS.parent


class ServiceAccountGuidanceTests(unittest.TestCase):
    def test_irsa_example_is_isolated_and_has_no_credentials(self):
        example = ASSETS / "examples/kafka-connect-serviceaccount-irsa.example.yaml"
        text = example.read_text(encoding="utf-8")
        self.assertEqual(re.findall(r"(?m)^kind: (\S+)$", text), ["ServiceAccount"])
        self.assertIn("  namespace: rootdata-prod", text)
        self.assertIn("  name: kafka-connect", text)
        self.assertIn('eks.amazonaws.com/role-arn: "REPLACE_APPROVED_S3_IAM_ROLE_ARN"', text)
        self.assertNotIn(example, list(ASSETS.glob("*.yaml")))
        self.assertNotIn("AWS_ACCESS_KEY_ID", text)
        self.assertNotIn("automountServiceAccountToken: false", text)

    def test_s3_guide_distinguishes_identity_binding_and_real_plugin_verification(self):
        text = (DOCS / "通过 Kite 配置 Kafka Connect S3 ServiceAccount.md").read_text(encoding="utf-8")
        for required in ("$env:CONNECT_SERVICE_ACCOUNT = 'xxx'", "--reuse-connect-service-account",
                         "spec.template.spec", "同一 Namespace", "不重复导入", "不使用 IRSA 注解模板",
                         "association 是 AWS EKS 资源", "真实 S3 Sink", "两个 Worker", "1.12.746",
                         "不要打印 token", "OSS 和 AWS S3 身份不能混用"):
            self.assertIn(required, text)

    def test_kite_powershell_flow_reuses_the_approved_account(self):
        text = (DOCS / "通过 Kite 部署 AWS EKS CDC 组件.md").read_text(encoding="utf-8")
        powershell = re.search(r"(?ms)^~~~powershell\n(.*?)^~~~$", text.replace(chr(96) * 3, "~~~"))
        self.assertIsNotNone(powershell)
        self.assertIn("$env:CONNECT_SERVICE_ACCOUNT = 'xxx'", powershell.group(1))
        self.assertIn("prepare-kite.py", powershell.group(1))
        self.assertIn("--reuse-connect-service-account", powershell.group(1))
        self.assertIn("不要因为复用一个 SA 就跳过整份 02-base", text)


if __name__ == "__main__":
    unittest.main()
