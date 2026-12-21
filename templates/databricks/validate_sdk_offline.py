"""Real installed SDK contract with mocked discovery/token; NOT OAuth acceptance.

No user resources or real credentials. Denies socket connects. Patching token()
cannot certify refresh, identity, endpoint TLS, permissions, or Cloud integration.
"""
from __future__ import annotations
import argparse
from datetime import datetime, timezone
from hashlib import sha256
import importlib.metadata
import json
from pathlib import Path
import socket
import sys
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[2]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args();output=args.output_dir.resolve()
    if not output.is_relative_to(ROOT):parser.error('workspace evidence output required')
    sys.path.insert(0,str(args.dependency_dir.resolve()))
    sys.path.insert(0,str(Path(__file__).resolve().parent))
    from databricks.sdk import oauth
    from overseas_cdc.databricks_rest import DatabricksRestClient
    from overseas_cdc.contracts import ContractError
    attempts=[]
    def deny(*a,**kw):attempts.append('DENIED');raise RuntimeError('network forbidden')
    options=dict(host='https://offline.invalid',workspace_id=1,job_id=42,settings_digest='a'*64,
                 client_id='OFFLINE_NOT_A_CLIENT',client_secret='OFFLINE_NOT_A_SECRET')
    endpoints=oauth.OidcEndpoints(authorization_endpoint='https://offline.invalid/oidc/v1/authorize',
                                 token_endpoint='https://offline.invalid/oidc/v1/token')
    cases=[]
    with patch.object(socket.socket,'connect',deny),patch.object(socket.socket,'connect_ex',deny),patch('socket.create_connection',deny):
        with patch('databricks.sdk.config.get_workspace_endpoints',return_value=endpoints) as discovery:
            with patch.object(oauth.ClientCredentials,'token',return_value=oauth.Token('OFFLINE_TOKEN',token_type='Bearer')) as token:
                client=DatabricksRestClient.oauth_m2m(**options)
                headers=client.authenticate()
                checks=dict(callable_authenticator=callable(client.authenticate),
                            bearer_shape=headers=={'Authorization':'Bearer OFFLINE_TOKEN'},
                            fixed_discovery_host=discovery.call_args.args==('https://offline.invalid',),
                            token_called=token.called)
                cases.append(dict(id='actual_sdk_config_authenticate_shape',status='PASS' if all(checks.values()) else 'FAIL',checks=checks))
            secret='OFFLINE_NOT_A_SECRET'
            with patch.object(oauth.ClientCredentials,'token',side_effect=RuntimeError(secret)):
                try:client._http('GET','/api/2.2/jobs/get',{'job_id':42});safe=False
                except ContractError as error:safe=secret not in str(error) and error.__suppress_context__
                cases.append(dict(id='actual_sdk_refresh_error_redacted',status='PASS' if safe else 'FAIL'))
            with patch.object(oauth.ClientCredentials,'token',return_value=oauth.Token('',token_type='Bearer')):
                try:client._http('GET','/api/2.2/jobs/get',{'job_id':42});blocked=False
                except ContractError:blocked=True
                cases.append(dict(id='actual_sdk_empty_token_blocks',status='PASS' if blocked else 'FAIL'))
        with patch('databricks.sdk.config.get_workspace_endpoints') as discovery:
            try:DatabricksRestClient.oauth_m2m(**dict(options,host='http://offline.invalid'));blocked=False
            except ContractError:blocked=True
            cases.append(dict(id='invalid_host_before_sdk_discovery',status='PASS' if blocked and not discovery.called else 'FAIL'))
    sources=[Path(__file__).resolve(),ROOT/'templates/databricks/overseas_cdc/databricks_rest.py']
    report=dict(executed_at=datetime.now(timezone.utc).isoformat(),versions={'databricks-sdk':importlib.metadata.version('databricks-sdk')},
                environment='isolated_local_candidate_not_cloud_BOM',scope='REAL_SDK_WITH_MOCKED_DISCOVERY_AND_TOKEN_ONLY',
                status='PASS' if all(c['status']=='PASS' for c in cases) and not attempts else 'FAIL',
                network_attempts=len(attempts),cases=cases,
                source_sha256={p.relative_to(ROOT).as_posix():sha256(p.read_bytes()).hexdigest() for p in sources},
                installed_sdk_source_sha256={p.as_posix():sha256((args.dependency_dir.resolve()/p).read_bytes()).hexdigest()
                    for p in map(Path,['databricks/sdk/config.py','databricks/sdk/credentials_provider.py','databricks/sdk/oauth.py'])},
                not_proven=['real OAuth identity/refresh/TLS', 'SDK discovery/token endpoint egress policy',
                            'approved Cloud BOM/DAG', 'workspace/Run As/UC', 'G1-G10 acceptance'])
    output.mkdir(parents=True,exist_ok=True)
    (output/'sdk_offline_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf8')
    print(json.dumps({k:v for k,v in report.items() if k not in ('source_sha256','cases')},ensure_ascii=False))
    return 0 if report['status']=='PASS' else 1


if __name__=='__main__':sys.exit(main())
