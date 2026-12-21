"""Static evidence coverage negative tests, not production authentication."""
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from validate_static import source_fingerprint_issues


class StaticIntegrityTest(unittest.TestCase):
    def setUp(self):self.expected={'templates/a.py':'a'*64,'templates/b.sql':'b'*64}
    def test_complete_exact_fingerprints_pass(self):
        self.assertEqual(source_fingerprint_issues(self.expected,dict(self.expected)),[])
    def test_empty_or_partial_coverage_is_not_fresh(self):
        for saved in ({},{'templates/a.py':'a'*64}):
            with self.subTest(saved=saved):self.assertTrue(source_fingerprint_issues(self.expected,saved))
    def test_stale_extra_or_malformed_fingerprints_fail(self):
        for saved in (None,[],{'templates/a.py':'a'*64,'templates/b.sql':'c'*64},
                      dict(self.expected,extra='c'*64),{'templates/a.py':None,'templates/b.sql':'b'*64}):
            with self.subTest(saved=saved):self.assertTrue(source_fingerprint_issues(self.expected,saved))
    def test_missing_expected_inventory_cannot_pass(self):
        for expected in ({},[],None):
            with self.subTest(expected=expected):self.assertTrue(source_fingerprint_issues(expected,{}))


if __name__=='__main__':unittest.main()
