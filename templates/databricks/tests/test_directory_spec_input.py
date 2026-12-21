"""Fixed directory path regressions; synthetic, not S3 permission or Cloud proof."""
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.cloud_schedule import DirectorySpec
from overseas_cdc.contracts import ContractError

class DirectorySpecInputTest(unittest.TestCase):
    def test_root_must_not_make_every_uri_a_glob_or_escape(self):
        for root in ['data/[table]','data/a[b','data/a]b','data/a\x00b','data/a\nb','data/a\x7fb']:
            with self.subTest(root=root),self.assertRaises(ContractError):DirectorySpec('b',root,'business')
    def test_bucket_identity_cannot_contain_whitespace_or_control(self):
        for bucket in [' b','b ','b\nname','b\x00name']:
            with self.subTest(bucket=bucket),self.assertRaises(ContractError):DirectorySpec(bucket,'data/a','schema')
    def test_existing_literal_unicode_roots_and_empty_part_rules_preserved(self):
        self.assertEqual(DirectorySpec('b','data/数据','business').root,'data/数据')
        for root in ['', '/data','data/', 'data//a','data/../a','data/./a','data/*','data/?','data/{a}','data/a\\b','data/hr=2026121309']:
            with self.subTest(root=root),self.assertRaises(ContractError):DirectorySpec('b',root,'business')

if __name__=='__main__':unittest.main()
