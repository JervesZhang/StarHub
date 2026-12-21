"""Direct readiness request binding, synthetic fixtures only, NOT Cloud/S3 auth."""
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError,strict_json
import test_cloud_schedule as legacy
import test_job_workflow_cloud as workflow


class ReadinessRequestBindingTest(unittest.TestCase):
    def setup_controller(self,kind):
        if kind=='legacy':
            legacy.CloudScheduleTest.setUp(self)
            self.addCleanup(self.db.db.close)
            self.request=self.req
            self.controller.expected_dag_id=self.request.dag_id
            self.controller.expected_timezone=self.request.timezone
        else:
            workflow.WorkflowCloudTest.setUp(self)
        return self.controller,self.request

    receipt=legacy.CloudScheduleTest.receipt

    def check_rejected(self,kind,field,value):
        controller,request=self.setup_controller(kind)
        altered=SimpleNamespace(**request.__dict__) if field=='type' else replace(request,**{field:value})
        calls=[]
        def receipt(spec,s3,req):
            calls.append((spec.kind,req))
            return deepcopy(next(row for row in self.receipts if row['kind']==spec.kind and row['prefix'].split('/hr=')[0]==spec.root))
        # A receipt exception after I/O is too late. Both successful lookups and
        # later content mismatch must be prevented before the first backend call.
        error=None
        with patch('overseas_cdc.cloud_schedule.DirectorySpec.receipt',receipt):
            try:controller.readiness(altered)
            except ContractError as caught:error=caught
        self.assertEqual(calls,[],'unbound readiness request reached S3 receipt boundary')
        self.assertIsNotNone(error,'unbound request was accepted as readiness')
        self.assertEqual(self.captures,[])
        self.assertEqual(self.db.db.execute('SELECT count(*) FROM cdc_cloud_schedule_slot').fetchone()[0],0)
        self.assertFalse(self.runs.owners)

    def check_valid(self,kind):
        controller,request=self.setup_controller(kind);calls=[]
        def receipt(spec,s3,req):
            calls.append((spec.kind,req))
            return deepcopy(next(row for row in self.receipts if row['kind']==spec.kind and row['prefix'].split('/hr=')[0]==spec.root))
        with patch('overseas_cdc.cloud_schedule.DirectorySpec.receipt',receipt):
            raw=controller.readiness(request)
        self.assertEqual(raw,legacy.canonical({'directories':self.receipts}).encode('utf-8'))
        self.assertEqual([kind for kind,req in calls],[spec.kind for spec in controller.directories])
        self.assertTrue(all(req==request for kind,req in calls))
        self.assertEqual(self.captures,[])
        self.assertEqual(self.db.db.execute('SELECT count(*) FROM cdc_cloud_schedule_slot').fetchone()[0],0)
        self.assertFalse(self.runs.owners)

    def test_legacy_changed_deployment_rejected_before_receipt(self):self.check_rejected('legacy','deployment_digest','b'*64)
    def test_legacy_foreign_dag_rejected_before_receipt(self):self.check_rejected('legacy','dag_id','foreign_dag')
    def test_legacy_foreign_timezone_rejected_before_receipt(self):self.check_rejected('legacy','timezone','Asia/Tokyo')
    def test_legacy_duck_request_rejected_before_receipt(self):self.check_rejected('legacy','type',None)
    def test_legacy_valid_readiness_remains_read_only(self):self.check_valid('legacy')
    def test_workflow_changed_deployment_rejected_before_receipt(self):self.check_rejected('workflow','deployment_digest','b'*64)
    def test_workflow_foreign_dag_rejected_before_receipt(self):self.check_rejected('workflow','dag_id','foreign_dag')
    def test_workflow_foreign_timezone_rejected_before_receipt(self):self.check_rejected('workflow','timezone','Asia/Tokyo')
    def test_workflow_duck_request_rejected_before_receipt(self):self.check_rejected('workflow','type',None)
    def test_workflow_valid_readiness_remains_read_only(self):self.check_valid('workflow')

if __name__=='__main__':unittest.main()
