"""Fake REST payloads only: no credentials or live calls."""
from hashlib import sha256
from urllib.request import Request
import unittest
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.databricks_rest import DatabricksRestClient,NoRedirect
from test_remote_jobs import binding

class RestCandidateTest(unittest.TestCase):
    def setUp(self):
        self.calls=[];self.settings={'name':'cdc','tasks':[{'task_key':'dbt'}]}
        self.page=dict(run_id=100,job_id=42,state={'life_cycle_state':'RUNNING'},job_parameters=[])
        self.client=DatabricksRestClient(host='https://approved.example',workspace_id=1,job_id=42,
            settings_digest=sha256(canonical(self.settings).encode()).hexdigest(),authenticate=lambda:{},transport=self.transport)
    def transport(self,method,path,payload):
        self.calls.append((method,path,payload))
        if path.endswith('/jobs/get'):return dict(job_id=42,settings=self.settings)
        if path.endswith('/run-now'):return {'run_id':100}
        return dict(self.page)
    def submit(self):
        b=binding();return self.client.submit(job_id=42,idempotency_token=b.token,job_parameters=b.job_parameters())
    def test_approved_job_settings_checked_before_submit(self):
        self.assertEqual(self.submit(),100);self.assertEqual(self.calls[0][0],'GET');self.assertEqual(self.calls[1][0],'POST')
    def test_mutated_job_definition_blocks_submit(self):
        self.settings['name']='changed'
        with self.assertRaises(ContractError):self.submit()
        self.assertEqual(len(self.calls),1)
    def test_wrong_workspace_or_token_blocks_before_network(self):
        self.client.workspace_id=2
        with self.assertRaises(ContractError):self.submit()
        self.assertEqual(self.calls,[])
    def test_unsafe_workspace_urls_rejected(self):
        for host in ['http://approved.example','https://u:p@approved.example','https://approved.example/?o=1','https://approved.example/api','https://approved.example/#x']:
            with self.subTest(host=host):
                with self.assertRaises(ContractError):DatabricksRestClient(host=host,workspace_id=1,job_id=42,settings_digest='a'*64,authenticate=lambda:{})
    def test_redirect_cannot_send_auth_to_other_host(self):
        with self.assertRaises(ContractError):NoRedirect().redirect_request(Request('https://approved.example'),None,302,'redirect',{},'https://other.example')
    def test_inspect_sends_history_and_resolved_flags(self):
        self.client.inspect(100,include_history=True,include_resolved_values=True)
        self.assertEqual(self.calls[0][2],dict(run_id=100,include_history='true',include_resolved_values='true'))
    def test_get_run_pagination_combines_parameters(self):
        def transport(method,path,payload):
            if 'page_token' not in payload:return dict(self.page,next_page_token='page2',job_parameters=[{'name':'a','value':'1'}])
            return dict(self.page,job_parameters=[{'name':'b','value':'2'}])
        self.client.transport=transport
        result=self.client.inspect(100,include_history=True,include_resolved_values=True)
        self.assertNotIn('next_page_token',result);self.assertEqual(len(result['job_parameters']),2)
    def test_repeated_page_token_blocks(self):
        self.page['next_page_token']='repeat'
        with self.assertRaises(ContractError):self.client.inspect(100,include_history=True,include_resolved_values=True)
    def test_page_identity_mismatch_blocks(self):
        self.page['run_id']=101
        with self.assertRaises(ContractError):self.client.inspect(100,include_history=True,include_resolved_values=True)
    def test_job_definition_partial_page_blocks(self):
        self.client.transport=lambda *a:dict(job_id=42,settings=self.settings,next_page_token='more')
        with self.assertRaises(ContractError):self.submit()
    def test_invalid_run_id_blocks_without_new_token(self):
        original=self.transport
        self.client.transport=lambda m,p,q:dict(run_id=True) if p.endswith('/run-now') else original(m,p,q)
        with self.assertRaises(ContractError):self.submit()
    def test_inspect_requires_history_true(self):
        with self.assertRaises(ContractError):self.client.inspect(100,include_history=False,include_resolved_values=True)
    def test_second_page_repair_is_preserved(self):
        self.client.transport=lambda m,p,q:dict(self.page,repair_history=[{'type':'REPAIR'}]) if 'page_token' in q else dict(self.page,next_page_token='p2')
        result=self.client.inspect(100,include_history=True,include_resolved_values=True)
        self.assertEqual(result['repair_history'],[{'type':'REPAIR'}])
    def test_state_change_between_pages_fails(self):
        self.client.transport=lambda m,p,q:dict(self.page,state={'life_cycle_state':'TERMINATED','result_state':'SUCCESS'}) if 'page_token' in q else dict(self.page,next_page_token='p2')
        with self.assertRaises(ContractError):self.client.inspect(100,include_history=True,include_resolved_values=True)

    def test_oauth_host_validated_before_sdk_can_discover_endpoints(self):
        import sys,types
        from unittest.mock import patch
        calls=[]
        core=types.ModuleType('databricks.sdk.core')
        core.Config=lambda **kw:(calls.append(kw),None)[1]
        with patch.dict(sys.modules,{'databricks':types.ModuleType('databricks'),'databricks.sdk':types.ModuleType('databricks.sdk'),'databricks.sdk.core':core}):
            with self.assertRaises(ContractError):DatabricksRestClient.oauth_m2m(host='http://unsafe.example',workspace_id=1,job_id=42,settings_digest='a'*64,client_id='x',client_secret='secret')
        self.assertEqual(calls,[])
    def test_invalid_url_port_is_contract_error(self):
        with self.assertRaises(ContractError):DatabricksRestClient(host='https://approved.example:bad',workspace_id=1,job_id=42,settings_digest='a'*64,authenticate=lambda:{})
    def test_first_run_page_invalid_arrays_rejected_by_adapter(self):
        self.page['tasks']={}
        with self.assertRaises(ContractError):self.client.inspect(100,include_history=True,include_resolved_values=True)

    def http_response(self, raw):
        from unittest.mock import patch
        class Response:
            def __enter__(self): return self
            def __exit__(self,*args): pass
            def getheader(self,name): return None
            def close(self): pass
            def read(self,size):
                value = getattr(self, 'remaining', raw)
                self.remaining = value[size:]
                return value[:size]
        class Opener:
            def open(self,*args,**kwargs): return Response()
        self.client.authenticate=lambda:{'Authorization':'Bearer test-only'}
        with patch('overseas_cdc.databricks_rest.build_opener',return_value=Opener()):
            return self.client._http('GET','/api/2.2/jobs/runs/get',{'run_id':100})

    def test_duplicate_json_identity_cannot_overwrite_failed_run(self):
        for raw in [b'{"run_id":999,"run_id":100}',
                    b'{"state":{"result_state":"FAILED","result_state":"SUCCESS"}}']:
            with self.subTest(raw=raw):
                with self.assertRaises(ContractError): self.http_response(raw)

    def test_nonfinite_json_is_not_remote_evidence(self):
        for raw in [b'{"value":NaN}', b'{"value":Infinity}',b'{"value":1e999}']:
            with self.subTest(raw=raw):
                with self.assertRaises(ContractError): self.http_response(raw)

    def test_strict_http_json_keeps_valid_native_payload(self):
        self.assertEqual(self.http_response(b'{"run_id":100,"job_parameters":[]}'),
                         {'run_id':100,'job_parameters':[]})

    def test_disappeared_status_between_pages_blocks(self):
        first=dict(self.page,status={'state':'RUNNING'},next_page_token='p2')
        self.client.transport=lambda m,p,q: dict(self.page) if 'page_token' in q else first
        with self.assertRaises(ContractError): self.client.inspect(100,include_history=True,include_resolved_values=True)

    def test_new_status_between_pages_blocks(self):
        self.client.transport=lambda m,p,q: dict(self.page,status={'state':'TERMINATED',
          'termination_details':{'code':'SUCCESS','type':'SUCCESS'}}) if 'page_token' in q else dict(self.page,next_page_token='p2')
        with self.assertRaises(ContractError): self.client.inspect(100,include_history=True,include_resolved_values=True)

    def test_auth_refresh_errors_are_redacted_contract_errors(self):
        secret='TEST_ONLY_OAUTH_SECRET_NEVER_LOG'
        def fail():raise RuntimeError(secret)
        self.client.authenticate=fail
        with self.assertRaises(ContractError) as caught:self.client._http('GET','/api/2.2/jobs/get',{'job_id':42})
        self.assertNotIn(secret,str(caught.exception))
        self.assertTrue(caught.exception.__suppress_context__)

    def test_sdk_config_errors_are_redacted_contract_errors(self):
        from types import ModuleType
        from unittest.mock import patch
        module=ModuleType('databricks.sdk.core')
        def fail(**kwargs):raise ValueError('TEST_ONLY_SECRET_IN_SDK_CONFIG')
        module.Config=fail
        with patch.dict(sys.modules,{'databricks.sdk.core':module}):
            with self.assertRaises(ContractError) as caught:
                DatabricksRestClient.oauth_m2m(host='https://approved.example',workspace_id=1,job_id=42,
                    settings_digest='a'*64,client_id='TEST_ONLY_CLIENT',client_secret='TEST_ONLY_SECRET_IN_SDK_CONFIG')
        self.assertNotIn('TEST_ONLY_SECRET_IN_SDK_CONFIG',str(caught.exception))
        self.assertTrue(caught.exception.__suppress_context__)

    def test_invalid_bearer_headers_block_before_request(self):
        from unittest.mock import patch
        for headers in [{'Authorization':'Bearer '},{'Authorization':'Bearer    '},
                        {'Authorization':'Bearer TEST_ONLY\r\nInjected: yes'},
                        {'Authorization':'Bearer TEST_ONLY','Other':1},
                        {'Authorization':'Bearer TEST_ONLY','Other':'bad\nheader'}]:
            with self.subTest(headers=headers),patch('overseas_cdc.databricks_rest.Request') as request:
                self.client.authenticate=lambda:headers
                with self.assertRaises(ContractError):self.client._http('GET','/api/2.2/jobs/get',{'job_id':42})
                request.assert_not_called()

    def test_sdk_authenticator_shape_is_validated(self):
        from types import ModuleType,SimpleNamespace
        from unittest.mock import patch
        module=ModuleType('databricks.sdk.core');module.Config=lambda **kwargs:SimpleNamespace(authenticate=None)
        with patch.dict(sys.modules,{'databricks.sdk.core':module}):
            with self.assertRaises(ContractError):
                DatabricksRestClient.oauth_m2m(host='https://approved.example',workspace_id=1,job_id=42,
                    settings_digest='a'*64,client_id='TEST_ONLY_CLIENT',client_secret='TEST_ONLY_SECRET')

    def test_paged_run_release_identity_changes_block(self):
        fields={'git_source':{'git_snapshot':{'used_commit':'1'*40}},'attempt_number':0,
                'original_attempt_run_id':100,'run_type':'JOB_RUN'}
        for field,value in fields.items():
            with self.subTest(field=field):
                self.client.transport=lambda m,p,q:dict(self.page,**{field:value}) if 'page_token' in q else dict(self.page,next_page_token='p2')
                with self.assertRaises(ContractError):self.client.inspect(100,include_history=True,include_resolved_values=True)

    def test_every_non_array_run_header_is_stable_across_pages(self):
        # Later-page override or cancellation evidence must never be discarded.
        mutations={
            'trigger':'FILE_ARRIVAL', 'trigger_info':{'type':'FILE_ARRIVAL'},
            'overriding_parameters':{'python_params':['foreign']}, 'schedule':{'pause_status':'UNPAUSED'},
            'iterations':[{'run_id':999}], 'run_name':'foreign', 'creator_user_name':'foreign',
            'start_time':123, 'run_duration':456,
        }
        for field,value in mutations.items():
            for mode in ('added','removed','changed'):
                with self.subTest(field=field,mode=mode):
                    first=dict(self.page,next_page_token='p2');second=dict(self.page)
                    if mode=='added':second[field]=value
                    elif mode=='removed':first[field]=value
                    else:first[field]='original';second[field]=value
                    self.client.transport=lambda m,p,q:second if 'page_token' in q else first
                    with self.assertRaises(ContractError):
                        self.client.inspect(100,include_history=True,include_resolved_values=True)

    def test_stable_non_array_headers_allow_canonical_nested_key_order(self):
        first=dict(self.page,trigger='ONE_TIME',trigger_info={'a':1,'b':2},next_page_token='p2')
        second=dict(self.page,trigger='ONE_TIME',trigger_info={'b':2,'a':1})
        self.client.transport=lambda m,p,q:second if 'page_token' in q else first
        result=self.client.inspect(100,include_history=True,include_resolved_values=True)
        self.assertEqual(result['trigger_info'],{'a':1,'b':2})

    def test_has_more_without_next_token_is_incomplete(self):
        self.page['has_more']=True
        with self.assertRaises(ContractError):self.client.inspect(100,include_history=True,include_resolved_values=True)
