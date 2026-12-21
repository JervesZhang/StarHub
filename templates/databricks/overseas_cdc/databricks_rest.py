"""Read-only/RunNow OAuth REST adapter candidate; not Cloud procurement acceptance.

Use a pinned official Databricks SDK Config(auth_type='oauth-m2m') for refresh.
No cancel/repair/delete/fresh-run fallback. A job settings preflight is NOT a fence
against edits between preflight and submit: an immutable deployed release and the
remote pre-write guard/Run As authorization remain mandatory integration gates.
"""
from __future__ import annotations
from hashlib import sha256
import json
import re
import math
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, build_opener, HTTPRedirectHandler
from urllib.error import HTTPError

from .contracts import ContractError
from .remote_jobs import canonical


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,req,fp,code,msg,headers,newurl):
        raise ContractError('Databricks redirect refused; authentication cannot leave approved host')


MAX_HTTP_BODY_BYTES = 16 * 1024 * 1024


def close_http_response(response, *, primary=None):
    if response is None:
        return
    try:
        response.close()
    except BaseException as error:
        if primary is not None:
            return  # preserve primary protocol failure or task interruption
        if isinstance(error, Exception):
            raise ContractError('Databricks response cleanup failed; no successful observation') from None
        raise


def read_http_body(response):
    """Bounded full body, not a parseable-prefix observation.

    HTTPResponse.read(amt) does not always reject a premature Content-Length EOF.
    Read to EOF explicitly and check original framing before accepting JSON.
    Chunked framing is decoded/validated by the stdlib; dual framing is refused.
    No authenticated endpoint, retry, or physical commit is proven here.
    """
    length = None
    getheaders = getattr(response, 'getheaders', None)
    if callable(getheaders):
        headers = getheaders()
        lengths = [v for k, v in headers if k.lower() == 'content-length']
        encodings = [v for k, v in headers if k.lower() == 'transfer-encoding']
    else:
        getheader = getattr(response, 'getheader', None)
        lengths = [getheader('Content-Length')] if callable(getheader) else []
        encodings = [getheader('Transfer-Encoding')] if callable(getheader) else []
        lengths = [v for v in lengths if v is not None]
        encodings = [v for v in encodings if v is not None]
    if (len(lengths) > 1 or len(encodings) > 1 or (lengths and encodings) or
            (encodings and (not isinstance(encodings[0], str) or encodings[0].strip().lower() != 'chunked'))):
        raise ContractError('ambiguous Databricks HTTP response framing; no partial evidence')
    if lengths:
        value = lengths[0]
        if (not isinstance(value, str) or len(value) > 20 or
                not re.fullmatch(r'[0-9]+', value.strip())):
            raise ContractError('invalid Databricks HTTP Content-Length')
        length = int(value.strip())
        if length > MAX_HTTP_BODY_BYTES:
            raise ContractError('Databricks response size limit; no partial evidence')
    chunks = []
    size = 0
    while True:
        chunk = response.read(min(64 * 1024, MAX_HTTP_BODY_BYTES + 1 - size))
        if not isinstance(chunk, bytes):
            raise ContractError('Databricks HTTP body bytes required')
        if not chunk:
            break
        size += len(chunk)
        if size > MAX_HTTP_BODY_BYTES:
            raise ContractError('Databricks response size limit; no partial evidence')
        chunks.append(chunk)
    if length is not None and size != length:
        raise ContractError('incomplete Databricks HTTP response body; no partial evidence')
    return b''.join(chunks)


class DatabricksRestClient:
    def __init__(self,*,host,workspace_id,job_id,settings_digest,authenticate,transport=None):
        if not isinstance(host,str):raise ContractError('approved HTTPS workspace host required')
        try:
            parsed=urlsplit(host);port=parsed.port
        except ValueError:
            raise ContractError('invalid HTTPS workspace URL') from None
        if (parsed.scheme!='https' or not parsed.hostname or parsed.username or parsed.password or
            port or parsed.query or parsed.fragment or parsed.path not in ('','/') or
            not re.fullmatch(r'[A-Za-z0-9.-]+',parsed.hostname)):
            raise ContractError('approved HTTPS workspace host required; no URL credentials/query/path')
        if any(type(v) is not int or v<1 for v in (workspace_id,job_id)):
            raise ContractError('fixed physical workspace and job ids required')
        if not isinstance(settings_digest,str) or not re.fullmatch('[0-9a-f]{64}',settings_digest):
            raise ContractError('approved immutable Job settings SHA256 required')
        if not callable(authenticate):raise ContractError('refreshing OAuth authenticator required')
        self.host='https://'+parsed.hostname.lower()
        self.workspace_id,self.job_id=workspace_id,job_id
        self.settings_digest,self.authenticate=settings_digest,authenticate
        self.transport=transport or self._http

    @classmethod
    def oauth_m2m(cls,*,host,workspace_id,job_id,settings_digest,client_id,client_secret):
        # Secrets injected from approved Secret Backend; never serialize Config/headers.
        adapter=cls(host=host,workspace_id=workspace_id,job_id=job_id,settings_digest=settings_digest,
                    authenticate=lambda: {})  # validate before SDK discovery/network
        if any(not isinstance(v,str) or not v for v in (client_id,client_secret)):
            raise ContractError('Secret Backend supplied OAuth client credentials required')
        try:
            from databricks.sdk.core import Config
            config=Config(host=adapter.host,client_id=client_id,client_secret=client_secret,auth_type='oauth-m2m')
            authenticate=config.authenticate
        except Exception:
            # SDK errors can include configuration/Secret Backend values. Do not chain/log them.
            raise ContractError('OAuth M2M SDK configuration failed; verify approved SDK/host/Secret Backend') from None
        if not callable(authenticate):raise ContractError('SDK refreshing OAuth authenticator required')
        adapter.authenticate=authenticate
        return adapter

    def _http(self,method,path,payload):
        try:
            headers=self.authenticate()
        except Exception:
            raise ContractError('OAuth refresh failed; preserve intent/run/leases and retry safely') from None
        if (not isinstance(headers,dict) or any(not isinstance(k,str) or not re.fullmatch(r'[A-Za-z0-9-]+',k) or
            not isinstance(v,str) or any(ord(c)<32 or ord(c)==127 for c in v) for k,v in headers.items()) or
            not isinstance(headers.get('Authorization'),str) or
            not re.fullmatch(r'Bearer [A-Za-z0-9._~+/=-]+',headers['Authorization'])):
            raise ContractError('valid nonempty OAuth Bearer headers required')
        headers=dict(headers,Accept='application/json')
        body=None
        if method=='GET':
            url=self.host+path+'?'+urlencode(payload)
        else:
            url=self.host+path;body=canonical(payload).encode();headers['Content-Type']='application/json'
        request=Request(url,data=body,headers=headers,method=method)
        response = None
        primary = None
        try:
            response = build_opener(NoRedirect()).open(request, timeout=90)
            raw = read_http_body(response)
        except BaseException as error:
            primary = error
            if isinstance(error, HTTPError):
                # HTTPError owns the unread error response. Never read/log its
                # payload, or let a cleanup failure replace the HTTP outcome.
                close_http_response(error, primary=error)
                code = error.code
                status = str(code) if type(code) is int and 100 <= code <= 599 else 'error'
                raise ContractError('Databricks HTTP ' + status + '; no fresh-run fallback') from None
            if isinstance(error, ContractError):
                raise
            if isinstance(error, Exception):
                raise ContractError('Databricks network/protocol response uncertain; preserve intent/run/leases and retry same token') from None
            raise
        finally:
            close_http_response(response, primary=primary)
        def unique_keys(pairs):
            value={}
            for key,item in pairs:
                if key in value: raise ValueError('duplicate JSON member')
                value[key]=item
            return value
        def finite_float(value):
            number=float(value)
            if not math.isfinite(number): raise ValueError('nonfinite JSON number')
            return number
        def reject_constant(value): raise ValueError('nonstandard JSON constant')
        try:result=json.loads(raw.decode('utf-8'),object_pairs_hook=unique_keys,
                              parse_float=finite_float,parse_constant=reject_constant)
        except (ValueError,UnicodeError,RecursionError):raise ContractError('invalid Databricks JSON response') from None
        if not isinstance(result,dict):raise ContractError('Databricks API response must be object')
        return result

    def _call(self,method,path,payload):
        result=self.transport(method,path,payload)
        if not isinstance(result,dict):raise ContractError('Databricks API response must be object')
        return result

    def inspect_settings(self):
        """Read complete pinned settings. Content fingerprint is NOT edit fencing."""
        job_id=self.job_id
        job=self._call('GET','/api/2.2/jobs/get',{'job_id':job_id})
        if type(job.get('job_id')) is not int or job['job_id']!=job_id or not isinstance(job.get('settings'),dict):
            raise ContractError('Job settings/identity unavailable')
        if job.get('next_page_token') or job.get('has_more'):
            raise ContractError('Job settings pagination not supported; no partial release fingerprint')
        if sha256(canonical(job['settings']).encode()).hexdigest()!=self.settings_digest:
            raise ContractError('Job definition differs from approved immutable release')
        return dict(job['settings'])

    def submit(self,*,job_id,idempotency_token,job_parameters):
        if type(job_id) is not int or job_id!=self.job_id:raise ContractError('approved Job id mismatch')
        if not isinstance(idempotency_token,str) or not re.fullmatch('[0-9a-f]{64}',idempotency_token):
            raise ContractError('stable binding token required')
        if not isinstance(job_parameters,dict) or job_parameters.get('cdc_binding_sha256')!=idempotency_token or job_parameters.get('cdc_workspace_id')!=str(self.workspace_id):
            raise ContractError('fixed workspace/binding parameters mismatch')
        if any(not isinstance(k,str) or not isinstance(v,str) for k,v in job_parameters.items()):
            raise ContractError('string Job parameters required')
        self.inspect_settings()
        result=self._call('POST','/api/2.2/jobs/run-now',dict(job_id=job_id,idempotency_token=idempotency_token,job_parameters=job_parameters))
        run_id=result.get('run_id')
        if type(run_id) is not int or run_id<1:raise ContractError('invalid RunNow id; preserve intent/leases')
        return run_id

    def inspect(self,run_id,*,include_history,include_resolved_values):
        if type(run_id) is not int or run_id<1 or include_history is not True or include_resolved_values is not True:
            raise ContractError('exact run id, history and resolved values required')
        query=dict(run_id=run_id,include_history='true',include_resolved_values='true')
        first=None;pages=set()
        for _ in range(20):
            page=self._call('GET','/api/2.2/jobs/runs/get',query)
            if type(page.get('run_id')) is not int or page['run_id']!=run_id or type(page.get('job_id')) is not int or page['job_id']!=self.job_id:
                raise ContractError('paged run/workspace Job identity mismatch')
            for field in ('tasks','job_clusters','job_parameters','repair_history'):
                if not isinstance(page.get(field,[]),list):raise ContractError('invalid GetRun array page')
            if first is None:first=dict(page)
            else:
                # All non-array envelope content must remain exactly stable.
                # A fixed allowlist silently lost later-page trigger/override and
                # unknown identity evidence. Array/pagination fields alone merge.
                # Volatile metrics also fail closed: caller may re-inspect, never
                # continue with a synthetic first-page-only parent observation.
                arrays={'tasks','job_clusters','job_parameters','repair_history'}
                pagination={'next_page_token','has_more'}
                header=lambda value:{k:v for k,v in value.items() if k not in arrays|pagination}
                if canonical(header(page))!=canonical(header(first)):
                    raise ContractError('run changed during paged inspection; retry without release')
                for field in ('tasks','job_clusters','job_parameters','repair_history'):
                    values=page.get(field,[])
                    if not isinstance(values,list) or not isinstance(first.get(field,[]),list):
                        raise ContractError('invalid GetRun array page')
                    first[field]=first.get(field,[])+values
            token=page.get('next_page_token')
            if token is None or token=='':
                if page.get('has_more'):
                    raise ContractError('GetRun has_more without continuation; no partial evidence')
                first.pop('next_page_token',None);first.pop('has_more',None);return first
            if not isinstance(token,str) or token in pages:raise ContractError('invalid/repeated GetRun page token')
            pages.add(token);query=dict(query,page_token=token)
        raise ContractError('GetRun pagination budget exceeded; no partial evidence')
