"""Cloud preparation input content boundary; synthetic only, not authority proof."""
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
import test_cloud_schedule as schedule

class CloudInputBoundaryTest(unittest.TestCase):
    receipt=schedule.CloudScheduleTest.receipt
    def setUp(self):schedule.CloudScheduleTest.setUp(self)
    def test_arbitrary_schema_json_cannot_be_frozen_or_submitted(self):
        for raw in [b'{}',b'{"kind":"schema"}',b'{"approved":true}',b'{"version":1,"tables":[]}']:
            with patch.object(self.authority,'capture_and_publish',return_value=raw):
                with self.subTest(raw=raw),self.assertRaises(ContractError):self.controller.prepare(self.req)
            self.assertIsNone(self.slots.load(self.req));self.assertEqual(self.client.submit_calls,0)
            self.assertFalse(self.runs.owners)
    def test_rehashed_invalid_schema_slot_cannot_resume_or_submit(self):
        plan=self.controller.prepare(self.req)
        raw=b'{"schema":true}'
        forged=replace(plan,schema_bytes=raw,binding=replace(plan.binding,schema_snapshot_digest=sha256(raw).hexdigest()))
        with patch.object(self.slots,'load',return_value=forged):
            for stage in [self.controller.prepare,self.controller.poll]:
                with self.subTest(stage=stage.__name__),self.assertRaises(ContractError):stage(self.req)
        self.assertEqual(self.client.submit_calls,0);self.assertFalse(self.runs.owners)

if __name__=='__main__':unittest.main()
