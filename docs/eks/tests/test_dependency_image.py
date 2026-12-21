"""Offline dependency-image contract tests (stdlib only; no Docker/network)."""
import ast
from pathlib import Path
import re
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
DOCKERFILES = (ROOT / "cdc-manager/Dockerfile", ROOT / "docs/eks/cdc-manager.Dockerfile")
GUIDE = ROOT / "docs/cdc-manager 依赖基础镜像构建指导.md"


def dependency_stage(text):
    return text.split("FROM ${PYTHON_BASE} AS dependencies", 1)[1].split(
        "FROM ${DEPENDENCIES_IMAGE} AS runtime", 1)[0]


def runtime_stage(text):
    return text.split("FROM ${DEPENDENCIES_IMAGE} AS runtime", 1)[1]


class DependencyImageTests(unittest.TestCase):
    def setUp(self):
        self.files = {path: path.read_text(encoding="utf-8") for path in DOCKERFILES}

    def test_default_direct_build_and_external_dependency_override(self):
        for path, text in self.files.items():
            with self.subTest(path=path):
                self.assertIn("ARG PYTHON_BASE=python:3.11-slim", text)
                self.assertIn("ARG DEPENDENCIES_IMAGE=dependencies", text.split("FROM", 1)[0])
                self.assertNotRegex(text, r"(?m)^# syntax=")
                self.assertEqual(re.findall(r"(?m)^FROM (.+)$", text), [
                    "${PYTHON_BASE} AS dependencies", "${DEPENDENCIES_IMAGE} AS runtime"])

    def test_dependency_stage_only_installs_dependencies_and_records_versions(self):
        for path, text in self.files.items():
            with self.subTest(path=path):
                stage = dependency_stage(text)
                self.assertIn("ARG PIP_INDEX_URL=https://pypi.org/simple", stage)
                self.assertIn('python -m pip install --no-cache-dir --index-url "${PIP_INDEX_URL}" -r requirements.txt', stage)
                self.assertIn("python -m pip check", stage)
                self.assertIn("python -m pip freeze --all > resolved-requirements.txt", stage)
                self.assertEqual(re.findall(r"(?m)^COPY .+$", stage), ["COPY requirements.txt ./requirements.txt"])
                self.assertNotIn("USER ", stage)
                self.assertNotIn("CMD ", stage)

    def test_default_and_eks_dependency_stages_match(self):
        stages = [dependency_stage(text) for text in self.files.values()]
        self.assertEqual(stages[0], stages[1])

    def test_runtime_never_installs_and_preserves_execution_contract(self):
        for path, text in self.files.items():
            with self.subTest(path=path):
                stage = runtime_stage(text)
                self.assertNotIn("pip install", stage)
                self.assertNotIn("PIP_INDEX_URL", stage)
                self.assertIn("python -m pip check", stage)
                self.assertIn("python -m compileall -q /app/app /app/run.py /app/scripts", stage)
                self.assertIn("USER 10001:10001", stage)
                self.assertIn('CMD ["python", "run.py"]', stage)
                for source in ("app", "sql", "scripts"):
                    self.assertIn(f"COPY {source} ./{source}", stage)
                self.assertIn("COPY run.py ./run.py", stage)
                self.assertNotIn("workers", stage)

    def test_guard_accepts_lf_crlf_and_bom_but_rejects_stale_input(self):
        for path, text in self.files.items():
            with self.subTest(path=path):
                script = re.search(r'RUN python -c "([^"\n]+)"', runtime_stage(text)).group(1)
                ast.parse(script)
                for baseline, current, succeeds in (
                    (b"fastapi>=0.115.0\n", b"fastapi>=0.115.0\n", True),
                    (b"fastapi>=0.115.0\r\n", b"fastapi>=0.115.0\n", True),
                    (b"\xef\xbb\xbffastapi>=0.115.0\n", b"fastapi>=0.115.0\r\n", True),
                    (b"fastapi>=0.115.0\n", b"fastapi>=0.116.0\n", False),
                ):
                    # Emulate Path.read_text universal-newline/utf-8-sig behavior.
                    values = [value.decode("utf-8-sig").replace("\r\n", "\n").replace("\r", "\n")
                              for value in (baseline, current)]
                    with patch.object(Path, "read_text", side_effect=values) as reader:
                        with self.assertRaises(SystemExit) as caught:
                            exec(compile(script, "<dockerfile-guard>", "exec"), {})
                        self.assertEqual(caught.exception.code == 0, succeeds)
                        self.assertEqual(reader.call_count, 2)
                        for call in reader.call_args_list:
                            self.assertEqual(call.kwargs, {"encoding": "utf-8-sig"})
                        if not succeeds:
                            self.assertIn("rebuild the dependencies image", str(caught.exception.code))

    def test_missing_dependency_manifest_fails_closed(self):
        for path, text in self.files.items():
            with self.subTest(path=path):
                script = re.search(r'RUN python -c "([^"\n]+)"', runtime_stage(text)).group(1)
                with patch.object(Path, "read_text", side_effect=FileNotFoundError("dependency manifest missing")):
                    with self.assertRaises(FileNotFoundError):
                        exec(compile(script, "<dockerfile-guard>", "exec"), {})

    def test_build_guides_use_two_steps_and_do_not_deploy_dependency_image(self):
        text = GUIDE.read_text(encoding="utf-8")
        self.assertIn("--target dependencies", text)
        self.assertIn('"DEPENDENCIES_IMAGE=$DEPS_IMAGE"', text)
        self.assertIn('"DEPENDENCIES_IMAGE=$DEPENDENCIES_IMAGE"', text)
        self.assertIn("resolved-requirements.txt", text)
        self.assertIn("CDC_MANAGER_IMAGE", text)
        self.assertIn("最终业务镜像", text)
        eks = (ROOT / "docs/cdc-manager EKS 生产部署.md").read_text(encoding="utf-8")
        self.assertIn('"DEPENDENCIES_IMAGE=$DEPENDENCIES_IMAGE"', eks)
        self.assertIn("请先按依赖基础镜像指导", eks)


if __name__ == "__main__":
    unittest.main()
