"""Synthetic GetRun retry identities; not real Job execution evidence."""
import unittest
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.remote_jobs import RunRecord, inspect_outcome
from test_remote_jobs import binding

class RetryIdentityTest(unittest.TestCase):
    def setUp(self):
        self.b=binding();self.r=RunRecord(self.b,100,'SUBMITTED')
        self.remote=dict(run_id=100,job_id=42,job_parameters=self.b.job_parameters(),
                         state={'life_cycle_state':'TERMINATED','result_state':'SUCCESS'})
    def test_run_retry_cannot_be_accepted_as_original_success(self):
        for value in [1,-1,True,'0',None]:
            with self.subTest(value=value),self.assertRaises(ContractError):
                inspect_outcome(dict(self.remote,attempt_number=value),self.r,self.b)
    def test_original_attempt_id_cannot_change(self):
        for value in [99,True,'100',None]:
            with self.subTest(value=value),self.assertRaises(ContractError):
                inspect_outcome(dict(self.remote,original_attempt_run_id=value),self.r,self.b)
    def test_task_retries_require_explicit_recovery(self):
        with self.assertRaises(ContractError):
            inspect_outcome(dict(self.remote,tasks=[{'task_key':'writer','run_id':101,'attempt_number':1}]),self.r,self.b)
    def test_unsupported_submit_run_not_run_now(self):
        with self.assertRaises(ContractError):
            inspect_outcome(dict(self.remote,run_type='SUBMIT_RUN'),self.r,self.b)
    def test_original_attempt_zero_remains_supported(self):
        remote=dict(self.remote,attempt_number=0,original_attempt_run_id=100,run_type='JOB_RUN')
        self.assertEqual(inspect_outcome(remote,self.r,self.b),'REMOTE_SUCCEEDED')

    def test_incomplete_has_more_run_cannot_be_accepted(self):
        with self.assertRaises(ContractError):
            inspect_outcome(dict(self.remote,has_more=True),self.r,self.b)
