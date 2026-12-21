"""Current document checkpoint must agree with the live candidate registry."""
import json
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[3]


class CurrentReviewBannerTest(unittest.TestCase):
    def check_banner(self, filename):
        registry = json.loads((ROOT / 'docs/review_evidence_20261214/template_review_registry.json').read_text(encoding='utf-8'))
        document = (ROOT / 'docs' / filename).read_text(encoding='utf-8')
        banner = next(line for line in document.splitlines() if '最新检查点' in line)
        match = re.search(r'最新检查点：第(\d+)轮', banner)
        self.assertIsNotNone(match)
        self.assertEqual(int(match[1]), registry['rounds_completed'])
        project = (ROOT / 'templates/databricks/dbt_adapter_candidate/pyproject.toml').read_text(encoding='utf-8')
        version = re.search(r'^version\s*=\s*"([^"]+)"', project, re.MULTILINE)[1]
        self.assertIn('adapter' + version, banner)
        for boundary in ['NOT_ACCEPTED', 'I01–I07 OPEN', 'G1–G10', 'UNWIRED']:
            self.assertIn(boundary, banner)

    def test_implementation_current_checkpoint(self):
        self.check_banner('MySQL CDC 海外 S3 Airflow dbt Databricks 实现方案.md')

    def test_cloud_baseline_current_checkpoint(self):
        self.check_banner('海外CDC-Airflow3-Cloud采购与实施基线.md')

    def test_official_review_current_checkpoint(self):
        self.check_banner('海外CDC-Airflow3-Databricks-官方文档复核-20261214.md')

    def test_acceptance_current_checkpoint(self):
        self.check_banner('海外CDC-方案与模板多轮审核验收.md')


if __name__ == '__main__':
    unittest.main()
