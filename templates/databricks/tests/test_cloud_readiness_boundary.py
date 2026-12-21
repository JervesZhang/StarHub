"""Readiness content boundary regressions; synthetic, NOT S3 freeze or authority."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.remote_jobs import canonical
import test_cloud_schedule as schedule

class CloudReadinessBoundaryTest(unittest.TestCase):
    receipt=schedule.CloudScheduleTest.receipt
    def setUp(self):schedule.CloudScheduleTest.setUp(self)
    def test_arbitrary_readiness_cannot_capture_or_freeze(self):
        for raw in [b'{}',b'{"directories":[]}',b'{"approved":true}',b'{"directories":[{"kind":"business"}]}']:
            with patch.object(self.controller,'readiness',return_value=raw):
                with self.subTest(raw=raw),self.assertRaises(ContractError):self.controller.prepare(self.req)
            self.assertIsNone(self.slots.load(self.req));self.assertEqual(self.captures,[])
            self.assertEqual(self.client.submit_calls,0);self.assertFalse(self.runs.owners)
    def test_rehashed_invalid_readiness_slot_cannot_resume_or_submit(self):
        plan=self.controller.prepare(self.req);self.captures.clear()
        for raw in [b'{}',b'{"directories":[]}']:
            schema=schedule.captured_inputs(self.req,self.controller.config_bytes,raw)
            forged=replace(plan,readiness_bytes=raw,schema_bytes=schema,binding=replace(plan.binding,
                readiness_digest=sha256(raw).hexdigest(),schema_snapshot_digest=sha256(schema).hexdigest()))
            with patch.object(self.slots,'load',return_value=forged),patch.object(self.controller,'readiness',return_value=raw):
                for stage in [self.controller.prepare,self.controller.poll]:
                    with self.subTest(raw=raw,stage=stage.__name__),self.assertRaises(ContractError):stage(self.req)
            self.assertEqual(self.captures,[]);self.assertEqual(self.client.submit_calls,0);self.assertFalse(self.runs.owners)

if __name__=='__main__':unittest.main()
