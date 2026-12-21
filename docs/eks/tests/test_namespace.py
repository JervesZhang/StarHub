"""Offline regression tests; Python standard library only, no cluster access.

Run: python -B -m unittest discover -s docs/eks/tests -v
"""
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest


ASSETS = Path(__file__).resolve().parents[1]
MANIFESTS = ("base.yaml", "kafka-topics-job.yaml", "schema-registry.yaml", "kafka-connect.yaml", "cdc-manager-config.yaml", "cdc-manager.yaml", "cdc-manager-front-config.yaml", "cdc-manager-front.yaml")
JOB = "cdc-internal-topics-test-20261111"


class NamespaceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="cdc-namespace-tests-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.env = dict(os.environ)
        self.env.pop("CDC_NAMESPACE", None)
        self.env.pop("CONNECT_SERVICE_ACCOUNT", None)
        self.env.update({
            "PYTHONDONTWRITEBYTECODE": "1",
            "CONNECT_IMAGE": "example.test/connect:7.7.0-dbz2.7.4",
            "SCHEMA_REGISTRY_IMAGE": "example.test/registry:7.7.0",
            "KAFKA_ADMIN_IMAGE": "example.test/admin:7.7.0",
            "CDC_MANAGER_IMAGE": "example.test/manager@sha256:" + "a" * 64,
            "CDC_MANAGER_FRONT_IMAGE": "example.test/front@sha256:" + "b" * 64,
            "KAFKA_BOOTSTRAP": "broker1.test:9092,broker2.test:9092,broker3.test:9092",
        })

    def run_script(self, name, *args):
        return subprocess.run(
            [sys.executable, "-B", str(ASSETS / name), *map(str, args)],
            env=self.env, capture_output=True, text=True, encoding="utf-8", errors="replace",
        )

    def render(self, namespace=None):
        source = self.root / "rendered"
        args = [source] + ([] if namespace is None else ["--namespace", namespace])
        result = self.run_script("render.py", *args)
        self.assertEqual(result.returncode, 0, result.stderr)
        return source

    def prepare(self, source, namespace=None, job=JOB):
        output = self.root / "kite"
        args = [source, output, "--job-name", job]
        if namespace is not None:
            args += ["--namespace", namespace]
        result = self.run_script("prepare-kite.py", *args)
        return result, output

    def assert_scope(self, source, target):
        total = 0
        for filename in MANIFESTS:
            text = (source / filename).read_text(encoding="utf-8")
            self.assertNotRegex(text, r"__[A-Z][A-Z0-9_]*__")
            scopes = re.findall(r'(?m)^  namespace: "([^"]+)"$', text)
            self.assertTrue(scopes, filename)
            self.assertEqual(set(scopes), {target}, filename)
            total += len(scopes)
            if target != "cdc":
                self.assertNotIn(".cdc.svc.cluster.local", text)
            for dns_scope in re.findall(r"\.([a-z0-9-]+)\.svc\.cluster\.local\b", text):
                self.assertEqual(dns_scope, target)
        self.assertEqual(total, 26)
        self.assertIn(f'  name: "{target}"', (source / "base.yaml").read_text(encoding="utf-8"))

    def test_default_namespace_and_tag_images(self):
        source = self.render()
        self.assert_scope(source, "rootdata-prod")
        text = (source / "kafka-connect.yaml").read_text(encoding="utf-8")
        self.assertIn(self.env["CONNECT_IMAGE"], text)
        self.assertIn("$(POD_NAMESPACE)", text)

    def test_default_connect_service_account(self):
        source = self.render()
        self.assertIn('  name: "kafka-connect"', (source / "base.yaml").read_text(encoding="utf-8"))
        self.assertIn('      serviceAccountName: "kafka-connect"',
                      (source / "kafka-connect.yaml").read_text(encoding="utf-8"))

    def test_custom_connect_service_account_and_existing_account_reuse(self):
        self.env["CONNECT_SERVICE_ACCOUNT"] = "xxx"
        source = self.render("rootdata-stage")
        self.assertIn('  name: "xxx"', (source / "base.yaml").read_text(encoding="utf-8"))
        # Packaging must infer identity from reviewed files, not this changed environment.
        self.env["CONNECT_SERVICE_ACCOUNT"] = "other-account"
        output = self.root / "kite"
        result = self.run_script("prepare-kite.py", source, output, "--job-name", JOB,
                                 "--namespace", "rootdata-stage", "--reuse-connect-service-account")
        self.assertEqual(result.returncode, 0, result.stderr)
        base = (output / "02-base.yaml").read_text(encoding="utf-8")
        self.assertNotIn('  name: "xxx"', base)
        self.assertEqual(re.findall(r"(?m)^kind: (ServiceAccount)$", base), ["ServiceAccount"] * 4)
        self.assertEqual(re.findall(r"(?m)^kind: (ConfigMap)$", base), ["ConfigMap"] * 3)
        for name in ("schema-registry", "cdc-manager", "kafka-admin", "cdc-manager-front"):
            self.assertIn("  name: " + name + "\n", base)
        connect = (output / "05-kafka-connect.yaml").read_text(encoding="utf-8")
        self.assertIn('      serviceAccountName: "xxx"', connect)
        self.assertIn("  replicas: 2\n", connect)
        self.assertIn("kind: StatefulSet\n", connect)
        self.assertNotIn("other-account", "\n".join(path.read_text(encoding="utf-8") for path in output.glob("*.yaml")))
        self.assertIn("reuse existing; excluded from 02-base.yaml", result.stdout)

    def test_custom_connect_account_without_reuse_is_included(self):
        self.env["CONNECT_SERVICE_ACCOUNT"] = "connect.s3"
        source = self.render()
        result, output = self.prepare(source)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('  name: "connect.s3"', (output / "02-base.yaml").read_text(encoding="utf-8"))
        self.assertIn('      serviceAccountName: "connect.s3"',
                      (output / "05-kafka-connect.yaml").read_text(encoding="utf-8"))

    def test_invalid_connect_account_fails_before_writing(self):
        for index, name in enumerate(("", "UPPER", "has_space", "-bad", "bad-", "a..b",
                                      "a" * 64, ("a." * 126) + "aa", "bad\nname", " bad")):
            with self.subTest(name=name):
                self.env["CONNECT_SERVICE_ACCOUNT"] = name
                output = self.root / str(index)
                result = self.run_script("render.py", output)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("CONNECT_SERVICE_ACCOUNT", result.stderr)
                self.assertFalse(output.exists())

    def test_connect_account_mismatch_rejected_before_packaging(self):
        self.env["CONNECT_SERVICE_ACCOUNT"] = "xxx"
        source = self.render()
        connect = source / "kafka-connect.yaml"
        connect.write_text(connect.read_text(encoding="utf-8").replace(
            'serviceAccountName: "xxx"', 'serviceAccountName: "mismatched"'), encoding="utf-8")
        result, output = self.prepare(source)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Connect ServiceAccount must match exactly one", result.stderr)
        self.assertFalse(output.exists())

    def test_duplicate_connect_account_rejected_before_packaging(self):
        self.env["CONNECT_SERVICE_ACCOUNT"] = "schema-registry"
        source = self.render()
        result, output = self.prepare(source)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Connect ServiceAccount must match exactly one", result.stderr)
        self.assertFalse(output.exists())

    def test_two_connect_workers_survive_render_and_kite_packaging(self):
        source = self.render("rootdata-stage")
        result, output = self.prepare(source, "rootdata-stage")
        self.assertEqual(result.returncode, 0, result.stderr)
        for directory, filename in ((ASSETS, "kafka-connect.yaml"),
                                    (source, "kafka-connect.yaml"),
                                    (output, "05-kafka-connect.yaml")):
            with self.subTest(directory=str(directory)):
                text = (directory / filename).read_text(encoding="utf-8")
                objects = text.split("\n---\n")
                workload = next(obj for obj in objects if "kind: StatefulSet\n" in obj)
                budget = next(obj for obj in objects if "kind: PodDisruptionBudget\n" in obj)
                self.assertIn("  serviceName: kafka-connect-headless\n", workload)
                self.assertRegex(workload, r"(?m)^  replicas: 2$")
                self.assertIn("$(POD_NAME).kafka-connect-headless.$(POD_NAMESPACE)", workload)
                self.assertRegex(budget, r"(?m)^  maxUnavailable: 1$")
                for prefix in ("CONFIG", "OFFSET", "STATUS"):
                    self.assertIn(f'  CONNECT_{prefix}_STORAGE_REPLICATION_FACTOR: "3"', text)
        registry = (output / "04-schema-registry.yaml").read_text(encoding="utf-8")
        manager = (output / "06-cdc-manager.yaml").read_text(encoding="utf-8")
        job = (output / "03-kafka-topics-job.yaml").read_text(encoding="utf-8")
        self.assertIn("kind: StatefulSet\n", registry)
        self.assertRegex(registry, r"(?m)^  replicas: 2$")
        self.assertIn("kind: Deployment\n", manager)
        self.assertRegex(manager, r"(?m)^  replicas: 1$")
        self.assertIn("--replication-factor 3", job)
        self.assertIn("min.insync.replicas=2", job)

    def test_all_four_services_use_soft_az_spread(self):
        source = self.render("rootdata-stage")
        result, output = self.prepare(source, "rootdata-stage")
        self.assertEqual(result.returncode, 0, result.stderr)
        for app, filename, prepared in (
            ("kafka-connect", "kafka-connect.yaml", "05-kafka-connect.yaml"),
            ("schema-registry", "schema-registry.yaml", "04-schema-registry.yaml"),
            ("cdc-manager", "cdc-manager.yaml", "06-cdc-manager.yaml"),
            ("cdc-manager-front", "cdc-manager-front.yaml", "07-cdc-manager-front.yaml"),
        ):
            for directory, name in ((ASSETS, filename), (source, filename), (output, prepared)):
                with self.subTest(app=app, directory=str(directory)):
                    text = (directory / name).read_text(encoding="utf-8")
                    workload = next(obj for obj in text.split("\n---\n")
                                    if re.search(r"(?m)^kind: (StatefulSet|Deployment)$", obj))
                    self.assertEqual(workload.count("      topologySpreadConstraints:\n"), 1)
                    self.assertRegex(workload, (
                        r"      topologySpreadConstraints:\n"
                        r"        - maxSkew: 1\n"
                        r"          topologyKey: topology\.kubernetes\.io/zone\n"
                        r"(?:          #[^\n]*\n)*"
                        r"          whenUnsatisfiable: ScheduleAnyway\n"
                        r"          labelSelector:\n"
                        r"            matchLabels:\n"
                        r"              app: " + re.escape(app) + r"\n"))
                    self.assertNotIn("whenUnsatisfiable: DoNotSchedule", workload)
                    self.assertIn("          value: rootdata\n          effect: NoSchedule\n", workload)
                    if app in ("kafka-connect", "schema-registry"):
                        self.assertIn("        podAntiAffinity:\n"
                                      "          requiredDuringSchedulingIgnoredDuringExecution:\n", workload)
                        self.assertIn("              topologyKey: kubernetes.io/hostname\n", workload)
                    if app == "cdc-manager":
                        self.assertRegex(workload, r"(?m)^  replicas: 1$")
                        self.assertIn("    type: Recreate\n", workload)

    def test_front_config_workload_and_custom_namespace(self):
        source = self.render("rootdata-stage")
        result, output = self.prepare(source, "rootdata-stage")
        self.assertEqual(result.returncode, 0, result.stderr)
        config = (output / "02-cdc-manager-front-config.yaml").read_text(encoding="utf-8")
        front = (output / "07-cdc-manager-front.yaml").read_text(encoding="utf-8")
        self.assertEqual(re.findall(r"(?m)^kind: (\S+)$", config), ["ConfigMap"])
        self.assertEqual(re.findall(r"(?m)^kind: (\S+)$", front),
                         ["Service", "Deployment", "PodDisruptionBudget"])
        self.assertIn("proxy_pass http://cdc-manager.rootdata-stage.svc.cluster.local:8080;", config)
        self.assertNotIn("svc.cluster.local:8080/;", config)
        for value in ("location /api/", "location = /health", "location = /healthz",
                      "try_files $uri $uri/ /index.html;", "pid /tmp/nginx.pid;", "listen 8080;"):
            self.assertIn(value, config)
        self.assertIn(self.env["CDC_MANAGER_FRONT_IMAGE"], front)
        self.assertIn("          command: [nginx]", front)
        self.assertIn('/etc/cdc-manager-front/nginx.conf', front)
        self.assertIn("            name: cdc-manager-front-config", front)
        self.assertIn("            readOnlyRootFilesystem: true", front)
        self.assertRegex(front, r"(?m)^  replicas: 2$")
        self.assertIn("      affinity:\n        podAntiAffinity:\n"
                      "          preferredDuringSchedulingIgnoredDuringExecution:", front)
        self.assertEqual(front.count("              path: /healthz"), 3)
        base = (output / "02-base.yaml").read_text(encoding="utf-8")
        self.assertEqual(base.count("kind: ServiceAccount"), 5)
        self.assertIn("  name: cdc-manager-front\n", base)

    def test_service_routes_and_ports_match_in_source_render_and_kite(self):
        for namespace in ("rootdata-prod", "rootdata-stage"):
            source = self.root / ("rendered-" + namespace)
            result = self.run_script("render.py", source, "--namespace", namespace)
            self.assertEqual(result.returncode, 0, result.stderr)
            output = self.root / ("kite-" + namespace)
            result = self.run_script("prepare-kite.py", source, output,
                                     "--job-name", JOB, "--namespace", namespace)
            self.assertEqual(result.returncode, 0, result.stderr)
            for directory, scope, packaged in ((ASSETS, "__CDC_NAMESPACE__", False),
                                               (source, namespace, False),
                                               (output, namespace, True)):
                with self.subTest(namespace=namespace, directory=str(directory)):
                    def read(name, exported):
                        return (directory / (exported if packaged else name)).read_text(encoding="utf-8")

                    manager_config = read("cdc-manager-config.yaml", "02-cdc-manager-config.yaml")
                    connect = read("kafka-connect.yaml", "05-kafka-connect.yaml")
                    registry = read("schema-registry.yaml", "04-schema-registry.yaml")
                    manager = read("cdc-manager.yaml", "06-cdc-manager.yaml")
                    front = read("cdc-manager-front.yaml", "07-cdc-manager-front.yaml")
                    front_config = read("cdc-manager-front-config.yaml", "02-cdc-manager-front-config.yaml")
                    connect_url = f"http://kafka-connect.{scope}.svc.cluster.local:8083"
                    registry_url = f"http://schema-registry.{scope}.svc.cluster.local:8081"
                    manager_url = f"http://cdc-manager.{scope}.svc.cluster.local:8080"
                    self.assertIn(f'  KAFKA_CONNECT_URL: "{connect_url}"', manager_config)
                    self.assertIn(f'  SCHEMA_REGISTRY_URL: "{registry_url}"', manager_config)
                    for converter in ("KEY", "VALUE"):
                        self.assertIn(f'  CONNECT_{converter}_CONVERTER_SCHEMA_REGISTRY_URL: "{registry_url}"', connect)
                    self.assertEqual(front_config.count(f"proxy_pass {manager_url};"), 2)
                    self.assertNotIn(f"proxy_pass {manager_url}/;", front_config)
                    self.assertIn("                name: cdc-manager-config", manager)
                    for app, text, port, container_port in (
                        ("kafka-connect", connect, 8083, 8083),
                        ("schema-registry", registry, 8081, 8081),
                        ("cdc-manager", manager, 8080, 8080),
                        ("cdc-manager-front", front, 80, 8080),
                    ):
                        documents = text.split("\n---\n")
                        service = next(doc for doc in documents if "kind: Service\n" in doc
                                       and f"  name: {app}\n" in doc)
                        workload = next(doc for doc in documents if "kind: StatefulSet\n" in doc
                                        or "kind: Deployment\n" in doc)
                        self.assertNotIn("clusterIP: None", service)
                        self.assertNotIn("publishNotReadyAddresses: true", service)
                        self.assertIn(f"    app: {app}\n", service)
                        self.assertIn(f"      port: {port}\n", service)
                        port_name = "rest" if app == "kafka-connect" else "http"
                        self.assertRegex(service, rf"(?m)^      targetPort: {port_name}$")
                        self.assertIn(f"            - name: {port_name}\n", workload)
                        self.assertIn(f"        app: {app}\n", workload)
                        self.assertIn(f"              containerPort: {container_port}\n", workload)
                    self.assertIn("$(POD_NAME).kafka-connect-headless.$(POD_NAMESPACE).svc.cluster.local", connect)
                    self.assertIn("$(POD_NAME).schema-registry-headless.$(POD_NAMESPACE).svc.cluster.local", registry)

    def test_missing_front_image_rejected_before_render(self):
        self.env.pop("CDC_MANAGER_FRONT_IMAGE")
        target = self.root / "missing-front"
        result = self.run_script("render.py", target)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("CDC_MANAGER_FRONT_IMAGE", result.stderr)
        self.assertFalse(target.exists())

    def test_embedded_front_configmap_rejected(self):
        source = self.render()
        file = source / "cdc-manager-front.yaml"
        config = (source / "cdc-manager-front-config.yaml").read_text(encoding="utf-8")
        file.write_text(config + "\n---\n" + file.read_text(encoding="utf-8"), encoding="utf-8")
        result, output = self.prepare(source)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("only Service, Deployment and PodDisruptionBudget", result.stderr)
        self.assertFalse(output.exists())

    def test_front_config_dns_mismatch_rejected(self):
        source = self.render()
        file = source / "cdc-manager-front-config.yaml"
        file.write_text(file.read_text(encoding="utf-8").replace(
            ".rootdata-prod.svc.cluster.local", ".other.svc.cluster.local"), encoding="utf-8")
        result, output = self.prepare(source)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Service DNS Namespace mismatch", result.stderr)
        self.assertFalse(output.exists())

    def test_environment_namespace(self):
        self.env["CDC_NAMESPACE"] = "rootdata-stage"
        self.assert_scope(self.render(), "rootdata-stage")

    def test_cli_overrides_environment(self):
        self.env["CDC_NAMESPACE"] = "INVALID_ENV"
        self.assert_scope(self.render("rootdata-custom"), "rootdata-custom")

    def test_only_newly_rendered_namespace_format_accepted(self):
        source = self.render()
        file = source / "base.yaml"
        original = file.read_text(encoding="utf-8")
        for scalar in ("rootdata-prod", "'rootdata-prod'"):
            with self.subTest(scalar=scalar):
                file.write_text(original.replace('  name: "rootdata-prod"', "  name: " + scalar, 1), encoding="utf-8")
                result, output = self.prepare(source)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(output.exists())

    def test_namespace_length_boundaries(self):
        for target in ("a", "a" * 63):
            with self.subTest(target=target):
                self.assert_scope(self.render(target), target)

    def test_invalid_namespace_creates_no_output(self):
        output = self.root / "rejected"
        for value in ("", " ", "Rootdata-prod", "-bad", "bad-", "bad_name", "bad.name", "bad/name", "bad\n", "a" * 64):
            with self.subTest(value=value):
                result = self.run_script("render.py", output, "--namespace", value)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(output.exists())

    def test_explicit_empty_environment_is_not_default(self):
        self.env["CDC_NAMESPACE"] = ""
        result = self.run_script("render.py", self.root / "empty")
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse((self.root / "empty").exists())

    def test_missing_image_creates_no_output(self):
        self.env.pop("CONNECT_IMAGE")
        result = self.run_script("render.py", self.root / "missing")
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse((self.root / "missing").exists())

    def test_source_directory_protected(self):
        before = {p.name: p.read_bytes() for p in ASSETS.glob("*.yaml")}
        for output in (ASSETS, ASSETS / "forbidden-test-output"):
            result = self.run_script("render.py", output)
            self.assertNotEqual(result.returncode, 0)
        self.assertEqual(before, {p.name: p.read_bytes() for p in ASSETS.glob("*.yaml")})
        self.assertFalse((ASSETS / "forbidden-test-output").exists())

    def test_prepared_files_only_split_namespace_and_name_job(self):
        source = self.render("rootdata-prod")
        # Preparation must infer the rendered scope, ignoring a different terminal environment.
        self.env["CDC_NAMESPACE"] = "different-environment"
        result, output = self.prepare(source)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(list(output.glob("*.yaml"))), 9)
        base = re.split(r"(?m)^---[ \t]*\n", (source / "base.yaml").read_text(encoding="utf-8"))
        self.assertEqual((output / "01-namespace.yaml").read_text(encoding="utf-8"), base[0].rstrip()+"\n")
        self.assertEqual((output / "02-base.yaml").read_text(encoding="utf-8"), "---\n".join(base[1:]).rstrip()+"\n")
        for original, prepared in (("cdc-manager-config.yaml", "02-cdc-manager-config.yaml"), ("schema-registry.yaml", "04-schema-registry.yaml"), ("kafka-connect.yaml", "05-kafka-connect.yaml"), ("cdc-manager.yaml", "06-cdc-manager.yaml"), ("cdc-manager-front-config.yaml", "02-cdc-manager-front-config.yaml"), ("cdc-manager-front.yaml", "07-cdc-manager-front.yaml")):
            self.assertEqual((source / original).read_text(encoding="utf-8"), (output / prepared).read_text(encoding="utf-8"))
        job = (output / "03-kafka-topics-job.yaml").read_text(encoding="utf-8")
        self.assertIn("  name: " + JOB, job)
        self.assertNotIn("  generateName:", job)

    def test_registry_service_links_disabled_in_source_render_and_kite_package(self):
        source = self.render()
        result, output = self.prepare(source)
        self.assertEqual(result.returncode, 0, result.stderr)
        for file in (ASSETS / "schema-registry.yaml", source / "schema-registry.yaml",
                     output / "04-schema-registry.yaml"):
            with self.subTest(file=file):
                text = file.read_text(encoding="utf-8")
                self.assertRegex(text, r"    spec:\n(?:      #[^\n]*\n)*      enableServiceLinks: false\n      serviceAccountName: schema-registry")
                self.assertNotRegex(text, r"(?m)^\s+(?:name: )?SCHEMA_REGISTRY_PORT(?::|$)")
                self.assertIn('  SCHEMA_REGISTRY_LISTENERS: "http://0.0.0.0:8081"', text)
                self.assertIn("name: schema-registry-config", text)
                self.assertIn("name: kafka-common", text)

    def test_plaintext_configmaps_and_remaining_secrets(self):
        source = self.render()
        result, output = self.prepare(source)
        self.assertEqual(result.returncode, 0, result.stderr)
        base = (output / "02-base.yaml").read_text(encoding="utf-8")
        self.assertEqual(base.count("kind: ConfigMap"), 3)
        self.assertIn("  name: connect-kafka-client-files", base)
        self.assertIn("  name: kafka-admin-client", base)
        self.assertIn("  kafka.properties: |\n    security.protocol=PLAINTEXT", base)
        self.assertIn("  client.properties: |\n    security.protocol=PLAINTEXT", base)
        connect = (output / "05-kafka-connect.yaml").read_text(encoding="utf-8")
        registry = (output / "04-schema-registry.yaml").read_text(encoding="utf-8")
        job = (output / "03-kafka-topics-job.yaml").read_text(encoding="utf-8")
        manager = (output / "06-cdc-manager.yaml").read_text(encoding="utf-8")
        for prefix in ("CONNECT", "CONNECT_PRODUCER", "CONNECT_CONSUMER", "CONNECT_ADMIN"):
            self.assertIn(f'  {prefix}_SECURITY_PROTOCOL: "PLAINTEXT"', connect)
        self.assertIn('  SCHEMA_REGISTRY_KAFKASTORE_SECURITY_PROTOCOL: "PLAINTEXT"', registry)
        self.assertNotIn("connect-kafka-auth", connect)
        self.assertNotIn("schema-registry-kafka-auth", registry)
        self.assertIn("          configMap:\n            name: connect-kafka-client-files", connect)
        self.assertIn("          configMap:\n            name: kafka-admin-client", job)
        self.assertNotIn("          secret:", connect + job)
        self.assertIn("mountPath: /etc/kafka-connect/secrets", connect)
        self.assertIn("--command-config /etc/kafka-admin/client.properties", job)
        self.assertIn("name: cdc-manager-secrets", manager)
        self.assertIn("name: connect-storage-credentials\n                optional: true", connect)
        self.assertNotIn("kind: Secret", "\n".join(p.read_text(encoding="utf-8") for p in output.glob("*.yaml")))

    def test_all_workloads_tolerate_platform_taint(self):
        source = self.render("rootdata-stage")
        result, output = self.prepare(source, "rootdata-stage")
        self.assertEqual(result.returncode, 0, result.stderr)
        toleration = ("      tolerations:\n        - key: role\n          operator: Equal\n"
                      "          value: rootdata\n          effect: NoSchedule\n")
        for original, prepared in (("kafka-topics-job.yaml", "03-kafka-topics-job.yaml"),
                                   ("schema-registry.yaml", "04-schema-registry.yaml"),
                                   ("kafka-connect.yaml", "05-kafka-connect.yaml"),
                                   ("cdc-manager.yaml", "06-cdc-manager.yaml"),
                                   ("cdc-manager-front.yaml", "07-cdc-manager-front.yaml")):
            for directory, name in ((ASSETS, original), (source, original), (output, prepared)):
                with self.subTest(directory=str(directory), file=name):
                    text = (directory / name).read_text(encoding="utf-8")
                    self.assertEqual(text.count(toleration), 1)
                    self.assertRegex(text, r'(?m)^    spec:\n(?:      #[^\n]*\n|      enableServiceLinks: false\n)*      serviceAccountName: (?:"[^"\n]+"|[a-z0-9.-]+)\n      tolerations:')
                    self.assertNotIn("nodeSelector:", text)

    def test_explicit_namespace_assertion(self):
        result, output = self.prepare(self.render(), "rootdata-prod")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(output.exists())

    def test_namespace_assertion_mismatch_rejected(self):
        result, output = self.prepare(self.render(), "another-namespace")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("rerender", result.stderr)
        self.assertFalse(output.exists())

    def test_inconsistent_scope_or_dns_rejected(self):
        source = self.render()
        file = source / "kafka-connect.yaml"
        original = file.read_text(encoding="utf-8")
        for changed in (
            original.replace('  namespace: "rootdata-prod"', '  namespace: "other"', 1),
            original.replace('  namespace: "rootdata-prod"\n', "", 1),
            original.replace(".rootdata-prod.svc.cluster.local", ".cdc.svc.cluster.local", 1),
        ):
            with self.subTest(change=changed[:30]):
                file.write_text(changed, encoding="utf-8")
                result, output = self.prepare(source)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(output.exists())

    def test_secret_and_unrendered_input_rejected(self):
        result, output = self.prepare(ASSETS)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(output.exists())
        source = self.render()
        file = source / "cdc-manager.yaml"
        file.write_text(file.read_text(encoding="utf-8")+"\n---\napiVersion: v1\nkind: Secret\nmetadata:\n  name: never-export\n", encoding="utf-8")
        result, output = self.prepare(source)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(output.exists())

    def test_embedded_manager_configmap_is_rejected(self):
        source = self.render()
        file = source / "cdc-manager.yaml"
        config = (source / "cdc-manager-config.yaml").read_text(encoding="utf-8")
        file.write_text(config + "\n---\n" + file.read_text(encoding="utf-8"), encoding="utf-8")
        result, output = self.prepare(source)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("only Service and Deployment", result.stderr)
        self.assertFalse(output.exists())

    def test_missing_independent_configmap_is_rejected(self):
        source = self.render()
        (source / "cdc-manager-config.yaml").unlink()
        result, output = self.prepare(source)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(output.exists())

    def test_configmap_scope_and_dns_mismatch_rejected(self):
        source = self.render()
        file = source / "cdc-manager-config.yaml"
        original = file.read_text(encoding="utf-8")
        for changed in (
            original.replace('  namespace: "rootdata-prod"', '  namespace: "other"', 1),
            original.replace(".rootdata-prod.svc.cluster.local", ".other.svc.cluster.local", 1),
        ):
            with self.subTest(change=changed):
                file.write_text(changed, encoding="utf-8")
                result, output = self.prepare(source)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(output.exists())

    def test_nonempty_output_never_overwritten(self):
        source = self.render()
        output = self.root / "kite"
        output.mkdir()
        sentinel = output / "keep.txt"
        sentinel.write_text("unchanged", encoding="utf-8")
        result, _ = self.prepare(source)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(sentinel.read_text(encoding="utf-8"), "unchanged")
        self.assertEqual(list(output.iterdir()), [sentinel])

    def test_invalid_job_name_creates_no_output(self):
        source = self.render()
        for value in ("", "Bad", "cdc-internal-topics-A", "cdc-internal-topics-a-", "cdc-internal-topics-"+"a"*45):
            with self.subTest(job=value):
                result, output = self.prepare(source, job=value)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
