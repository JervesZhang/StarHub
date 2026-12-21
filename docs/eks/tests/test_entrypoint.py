"""Offline checks for opt-in existing-gateway and alternative ALB entrypoints."""
import json
from pathlib import Path
import re
import unittest

ASSETS = Path(__file__).resolve().parents[1]
ROOT = ASSETS.parents[1]
TGB = ASSETS / "examples/cdc-external-alb-targetgroupbindings.example.yaml"
INGRESS = ASSETS / "examples/cdc-internal-alb-ingress.example.yaml"
GATEWAY = ASSETS / "examples/cdc-existing-gateway-ingress.example.yaml"
GUIDE = ROOT / "docs/通过 Kite 配置 CDC 内网 ALB 域名访问.md"


def documents(text):
    return re.split(r"(?m)^---\s*\n", text)


class PrivateEntrypointTests(unittest.TestCase):
    def setUp(self):
        self.tgb = TGB.read_text(encoding="utf-8")
        self.ingress = INGRESS.read_text(encoding="utf-8")
        self.gateway = GATEWAY.read_text(encoding="utf-8")
        self.guide = GUIDE.read_text(encoding="utf-8")

    def test_external_alb_uses_only_two_tg_bindings_not_an_ingress(self):
        docs = documents(self.tgb)
        self.assertEqual(len(docs), 2)
        for doc in docs:
            self.assertRegex(doc, r"(?m)^apiVersion: elbv2.k8s.aws/v1beta1$")
            self.assertRegex(doc, r"(?m)^kind: TargetGroupBinding$")
            self.assertRegex(doc, r"(?m)^  namespace: rootdata-prod$")
            self.assertRegex(doc, r"(?m)^  targetType: ip$")
        self.assertNotIn("alb.ingress.kubernetes.io/", self.tgb)

    def test_tg_binding_service_ports_match_existing_service_not_pod_port(self):
        refs = re.findall(r"  serviceRef:\n    name: ([a-z-]+)\n    port: (\d+)", self.tgb)
        self.assertEqual(refs, [("cdc-manager-front", "80"), ("cdc-manager", "8080")])
        for name, port in refs:
            manifest = (ASSETS / (name + ".yaml")).read_text(encoding="utf-8")
            service = documents(manifest)[0]
            self.assertEqual(re.search(r"(?m)^      port: (\d+)$", service).group(1), port)
            self.assertIn("containerPort: 8080", manifest)
        self.assertIn("前端 80、后端 8080", self.guide)

    def test_external_target_groups_are_distinct_and_platform_owns_networking(self):
        arns = re.findall(r'(?m)^  targetGroupARN: "([^"]+)"$', self.tgb)
        self.assertEqual(arns, ["REPLACE_FRONT_TARGET_GROUP_ARN", "REPLACE_MANAGER_TARGET_GROUP_ARN"])
        self.assertEqual(len(set(arns)), 2)
        self.assertNotRegex(self.tgb, r"(?m)^  networking:")
        self.assertIn("不得复用其他应用", self.guide)
        self.assertIn("TCP 8080", self.guide)

    def test_optional_ingress_is_private_https_and_requires_approved_inputs(self):
        self.assertRegex(self.ingress, r"(?m)^apiVersion: networking.k8s.io/v1$")
        self.assertRegex(self.ingress, r"(?m)^kind: Ingress$")
        self.assertIn("alb.ingress.kubernetes.io/scheme: internal", self.ingress)
        self.assertIn("alb.ingress.kubernetes.io/target-type: ip", self.ingress)
        listeners = re.search(r"listen-ports: '([^']+)'", self.ingress).group(1)
        self.assertEqual(json.loads(listeners), [{"HTTP": 80}, {"HTTPS": 443}])
        self.assertIn("alb.ingress.kubernetes.io/ssl-redirect: '443'", self.ingress)
        for placeholder in ("REPLACE_REGIONAL_ACM_CERTIFICATE_ARN", "REPLACE_ALB_SUBNET_A",
                            "REPLACE_ALB_SUBNET_B", "REPLACE_APPROVED_CORPORATE_CIDRS",
                            "REPLACE_ACTUAL_ALB_INGRESS_CLASS"):
            self.assertIn(placeholder, self.ingress)
        for unsafe in ("internet-facing", "0.0.0.0/0", "::/0", "group.name"):
            self.assertNotIn(unsafe, self.ingress)

    def test_ingress_routes_two_hosts_to_existing_services_without_rewriting(self):
        hosts = re.findall(r'(?m)^    - host: "([^"]+)"$', self.ingress)
        self.assertEqual(hosts, ["REPLACE_FRONT_HOST", "REPLACE_API_HOST"])
        refs = re.findall(r"                name: ([a-z-]+)\n                port:\n                  number: (\d+)", self.ingress)
        self.assertEqual(refs, [("cdc-manager-front", "80"), ("cdc-manager", "8080")])
        self.assertEqual(re.findall(r"(?m)^          - path: (.+)$", self.ingress), ["/", "/api"])
        self.assertIn("healthcheck-path: /health", self.ingress)
        self.assertNotIn("alb.ingress.kubernetes.io/actions.", self.ingress)
        front = (ASSETS / "cdc-manager-front-config.yaml").read_text(encoding="utf-8")
        self.assertIn("location = /health {", front)
        self.assertIn("proxy_pass http://cdc-manager.__CDC_NAMESPACE__.svc.cluster.local:8080;", front)

    def test_entrypoint_templates_remain_outside_default_package_inputs(self):
        inputs = list(ASSETS.glob("*.yaml"))
        self.assertNotIn(TGB, inputs)
        self.assertNotIn(INGRESS, inputs)
        self.assertNotIn(GATEWAY, inputs)
        for path in (TGB, INGRESS, GATEWAY):
            self.assertNotRegex(path.read_text(encoding="utf-8"), r"(?m)^kind: (Namespace|Secret|Deployment|Service)$")
        self.assertIn("不加入", self.guide)
        self.assertIn("render.py", self.guide)
        self.assertIn("三种架构按需选择，不叠加到同一 CDC 入口", self.guide)

    def test_existing_gateway_uses_two_named_nginx_ingresses(self):
        docs = documents(self.gateway)
        self.assertEqual(len(docs), 2)
        names = []
        for doc in docs:
            self.assertRegex(doc, r"(?m)^apiVersion: networking.k8s.io/v1$")
            self.assertRegex(doc, r"(?m)^kind: Ingress$")
            self.assertRegex(doc, r"(?m)^  namespace: rootdata-prod$")
            self.assertRegex(doc, r"(?m)^  ingressClassName: nginx$")
            names.append(re.search(r"(?m)^  name: ([a-z-]+)$", doc).group(1))
        self.assertEqual(names, ["cdc-manager-front-ingress", "cdc-manager-ingress"])

    def test_existing_gateway_routes_service_ports_without_path_rewrite(self):
        hosts = re.findall(r'(?m)^    - host: "([^"]+)"$', self.gateway)
        self.assertEqual(hosts, ["REPLACE_FRONT_HOST", "REPLACE_API_HOST"])
        self.assertEqual(re.findall(r"(?m)^          - path: (.+)$", self.gateway), ["/", "/api"])
        self.assertEqual(re.findall(r"(?m)^            pathType: (.+)$", self.gateway), ["Prefix", "Prefix"])
        refs = re.findall(r"                name: ([a-z-]+)\n                port:\n                  number: (\d+)", self.gateway)
        self.assertEqual(refs, [("cdc-manager-front", "80"), ("cdc-manager", "8080")])
        for name, port in refs:
            service = documents((ASSETS / (name + ".yaml")).read_text(encoding="utf-8"))[0]
            self.assertEqual(re.search(r"(?m)^      port: (\d+)$", service).group(1), port)
        self.assertNotIn("rewrite-target", self.gateway)

    def test_existing_gateway_does_not_create_lb_or_guess_platform_tls(self):
        for marker in ("alb.ingress.kubernetes.io/", "TargetGroupBinding", "defaultBackend:",
                       "annotations:", "  tls:", "secretName:"):
            self.assertNotIn(marker, self.gateway)
        self.assertIn("IngressClass.spec.controller", self.gateway)
        self.assertIn("不要直接 Apply 此精简示例覆盖 TLS/annotations", self.gateway)

    def test_guide_preserves_existing_gateway_and_requires_platform_verification(self):
        self.assertIn("不要直接 Apply 精简模板覆盖现有配置", self.guide)
        self.assertIn("截图未展示 backend/path", self.guide)
        self.assertIn("不能仅凭 ELB 域名断定它是 ALB 还是 NLB", self.guide)
        self.assertIn("不导入方案 A 的业务 TGB", self.guide)
        self.assertIn("IngressClass.spec.controller", self.guide)
        self.assertIn("社区 `ingress-nginx`", self.guide)
        self.assertIn("2026 年 3 月", self.guide)
        self.assertIn("Kite v0.12.2", self.guide)
        self.assertIn("无需执行下面的 ALB/TGB 创建步骤", self.guide)

    def test_guide_does_not_claim_cors_or_external_aws_resources_are_created_by_kite(self):
        self.assertIn("还没有 ConfigMap 可配置的来源列表", self.guide)
        self.assertIn("不是通过 Ingress 再创建一个 ALB", self.guide)
        self.assertIn("专线不自动提供私有 DNS 转发", self.guide)
        self.assertIn("不要将它当作 EKS Auto Mode API 模板", self.guide)
        self.assertIn("两个不同 AZ", self.guide)
        manager = (ASSETS / "cdc-manager.yaml").read_text(encoding="utf-8")
        self.assertIn("replicas: 1", manager)
        self.assertIn("type: Recreate", manager)


if __name__ == "__main__":
    unittest.main()
