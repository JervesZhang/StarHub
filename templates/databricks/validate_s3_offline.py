"""Real pinned boto3/botocore Stubber/StreamingBody, no S3/network/Cloud proof."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import sha256
import importlib.metadata
import io
import json
from pathlib import Path
import socket
import sys
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[2]
SCOPE='REAL_BOTO3_BOTOCORE_STUBBER_STREAMING_BODY_ONLY_NOT_S3_AUTH_OR_FREEZE'
SOURCE_NAMES=sorted({p.relative_to(ROOT).as_posix() for root in [
    ROOT/'templates/databricks/overseas_cdc',ROOT/'templates/databricks/job_workflow_candidate']
    for p in root.rglob('*.py') if '__pycache__' not in p.parts} | {
    'templates/databricks/validate_s3_offline.py',
    'templates/databricks/tests/test_input_publication_candidate.py',
    'templates/databricks/tests/test_cloud_schedule.py',
    'templates/databricks/tests/test_job_workflow.py',
    'templates/databricks/tests/test_overseas_cdc.py',
    'templates/databricks/tests/test_s3_body_lifecycle.py'})

B='offline-bucket';P='data/a/hr=2026121309/';H='2026121309'

class ShortRaw(io.BytesIO):
    """Short underlying reads; the actual botocore wrapper is not mocked."""
    def __init__(self,raw):super().__init__(raw);self.read_calls=[];self.read_lengths=[];self.close_calls=0
    def read(self,n=-1):
        self.read_calls.append(n)
        raw=super().read(min(n,13) if n>=0 else n)
        self.read_lengths.append(len(raw))
        return raw
    def close(self):self.close_calls+=1;super().close()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args();dep=args.dependency_dir.resolve();out=args.output_dir.resolve()
    if not dep.is_relative_to(ROOT) or not out.is_relative_to(ROOT/'docs/review_evidence_20261214'):
        parser.error('isolated workspace dependencies and evidence output required')
    sys.path.insert(0,str(dep));sys.path.insert(0,str(Path(__file__).resolve().parent))
    import boto3
    from botocore.stub import Stubber
    from botocore.response import StreamingBody
    from botocore.exceptions import ClientError
    from overseas_cdc.contracts import ContractError
    from overseas_cdc.cloud_schedule import DirectorySpec,DirectoryPending,HourlyRequest
    from overseas_cdc.readiness import DirectorySnapshot,inspect_directory,recheck_directory,read_snapshot_object
    from overseas_cdc.readiness_input import validate_readiness_input
    from overseas_cdc.remote_jobs import canonical
    from overseas_cdc.schema_ingestion import parse_records
    versions={n:importlib.metadata.version(n) for n in ['boto3','botocore','s3transfer','jmespath','urllib3','python-dateutil','six']}
    expected_versions={'boto3':'1.40.76','botocore':'1.40.76','s3transfer':'0.14.0','jmespath':'1.0.1','urllib3':'2.8.0','python-dateutil':'2.9.0.post0','six':'1.17.0'}
    if versions!=expected_versions:parser.error('fixed reviewed SDK and transitive candidates required')
    if not Path(boto3.__file__).resolve().is_relative_to(dep):parser.error('actual isolated boto3 required')
    attempts=[];cases=[];streams=[]
    def deny(*a,**kw):attempts.append('DENIED');raise RuntimeError('network forbidden')
    def marker(count=1,size=4):return dict(hour=H,timezone='UTC',revision=1,file_count=count,total_bytes=size,completed_at='2026-12-13T10:00:00Z')
    def get(stub,*,prefix=P,value=None,etag='done',suffix=b'',length_delta=0):
        raw=canonical(value if value is not None else marker()).encode()+suffix
        stream=ShortRaw(raw);streams.append(stream)
        body=StreamingBody(stream,len(raw)+length_delta)
        stub.add_response('get_object',dict(Body=body,ContentLength=len(raw)+length_delta,ETag=etag,VersionId='v'),dict(Bucket=B,Key=prefix+'done.json'))
        return stream
    def page(stub,*,prefix=P,files=None,truncated=False,token=None,previous=None):
        response=dict(Contents=files if files is not None else [dict(Key=prefix+'a.parquet',Size=4,ETag='file')],IsTruncated=truncated)
        if token is not None:response['NextContinuationToken']=token
        expected=dict(Bucket=B,Prefix=prefix)
        if previous is not None:expected['ContinuationToken']=previous
        stub.add_response('list_objects_v2',response,expected)
    def inspect(s3):return inspect_directory(s3,B,P,H,'UTC','.parquet')
    def rejects(fn,kind):
        try:fn()
        except kind:return
        raise AssertionError('expected rejection, not partial success')
    @contextmanager
    def sdk(region='ap-southeast-1'):
        client=boto3.client('s3',region_name=region,endpoint_url='https://offline.invalid',
            aws_access_key_id='OFFLINE_NOT_A_KEY',aws_secret_access_key='OFFLINE_NOT_A_SECRET')
        try:
            with Stubber(client) as stub:
                yield client,stub
                stub.assert_no_pending_responses()
        finally:client.close()
    def run(name,fn):
        try:fn();cases.append(dict(id=name,status='PASS'))
        except Exception as error:cases.append(dict(id=name,status='FAIL',error_type=type(error).__name__,error=str(error)[:1000]))
    with patch.object(socket.socket,'connect',deny),patch.object(socket.socket,'connect_ex',deny),patch('socket.create_connection',deny):
        def short_complete():
            with sdk() as (s,stub):
                a=get(stub);page(stub);b=get(stub);value=inspect(s)
                assert value.marker==marker() and value.objects==((P+'a.parquet',4,'file'),)
                assert a.close_calls==b.close_calls==1 and len(a.read_calls)>2
                assert a.closed
                assert a.read_calls[-1]>0 and a.read_lengths[-1]==0
                assert sum(a.read_lengths)==len(canonical(marker()).encode()) and all(0<n<=65536 for n in a.read_calls)
        run('actual_streaming_body_short_read_eof_and_close',short_complete)
        def paginated_receipts():
            with sdk() as (s,stub):
                get(stub);page(stub,files=[],truncated=True,token='token-1');page(stub,previous='token-1');get(stub)
                business=inspect(s)
                prefix='schema/a/hr='+H+'/'
                get(stub,prefix=prefix,value=marker(0,0));page(stub,prefix=prefix,files=[]);get(stub,prefix=prefix,value=marker(0,0))
                schema=inspect_directory(s,B,prefix,H,'UTC','.json')
                specs=(DirectorySpec(B,'data/a','business'),DirectorySpec(B,'schema/a','schema'))
                request=HourlyRequest('dag','run',H,H,'UTC','a'*64)
                raw=canonical(dict(directories=[dict(kind=k,**v.summary(),objects=v.objects) for k,v in [('business',business),('schema',schema)]])).encode()
                assert validate_readiness_input(raw,request=request,directories=specs)['directories'][1]['objects']==[]
        run('actual_paginator_continuation_empty_schema_receipt_validation',paginated_receipts)
        for code,status,kind,name in [('NoSuchKey',404,DirectoryPending,'actual_head_404_only_pre_freeze_pending'),('AccessDenied',403,ClientError,'actual_head_403_not_pending')]:
            def head(code=code,status=status,kind=kind):
                with sdk() as (s,stub):
                    stub.add_client_error('head_object',service_error_code=code,http_status_code=status,expected_params=dict(Bucket=B,Key=P+'done.json'))
                    rejects(lambda:DirectorySpec(B,'data/a','business').receipt(s,HourlyRequest('dag','run',H,H,'UTC','a'*64)),kind)
            run(name,head)
        def race():
            with sdk() as (s,stub):
                stub.add_response('head_object',{},dict(Bucket=B,Key=P+'done.json'))
                stub.add_client_error('get_object',service_error_code='NoSuchKey',http_status_code=404,expected_params=dict(Bucket=B,Key=P+'done.json'))
                rejects(lambda:DirectorySpec(B,'data/a','business').receipt(s,HourlyRequest('dag','run',H,H,'UTC','a'*64)),ClientError)
        run('actual_get_404_after_head_not_pending',race)
        def trailing():
            with sdk() as (s,stub):a=get(stub,suffix=b' {}');rejects(lambda:inspect(s),ContractError);assert a.closed
        run('actual_streaming_body_trailing_json_before_paginator',trailing)
        def incomplete():
            with sdk() as (s,stub):a=get(stub,length_delta=1);rejects(lambda:inspect(s),ContractError);assert a.closed
        run('actual_streaming_body_content_length_eof_failure',incomplete)
        def changed():
            with sdk() as (s,stub):get(stub);page(stub);get(stub,etag='replaced');rejects(lambda:inspect(s),ContractError)
        run('actual_second_done_identity_change_rejected',changed)
        def recheck():
            with sdk() as (s,stub):
                get(stub);page(stub);get(stub);value=inspect(s)
                get(stub);page(stub,files=[dict(Key=P+'a.parquet',Size=4,ETag='replaced')]);get(stub)
                rejects(lambda:recheck_directory(s,value,'.parquet'),ContractError)
        run('actual_recheck_same_size_etag_replacement_rejected',recheck)
        def service_error():
            with sdk() as (s,stub):
                get(stub);page(stub,files=[],truncated=True,token='next')
                stub.add_client_error('list_objects_v2',service_error_code='AccessDenied',http_status_code=403,expected_params=dict(Bucket=B,Prefix=P,ContinuationToken='next'))
                rejects(lambda:inspect(s),ClientError)
        run('actual_paginator_service_error_no_partial_receipt',service_error)
        def repeated():
            with sdk() as (s,stub):
                get(stub);page(stub,files=[],truncated=True,token='next');page(stub,files=[],truncated=True,token='next',previous='next')
                rejects(lambda:inspect(s),ContractError)
        run('actual_paginator_repeated_token_rejected',repeated)
        def budget():
            with sdk() as (s,stub):get(stub,value=marker(201,804));rejects(lambda:inspect(s),ContractError)
        run('actual_marker_budget_rejected_before_list_api',budget)
        schema_prefix='schema/a/hr='+H+'/'
        schema_key=schema_prefix+'events.json'
        schema_raw=b'{"candidate":true}\n'
        fixed=DirectorySnapshot(B,schema_prefix,{},('done',None,b'{}'),((schema_key,len(schema_raw),'"fixed"'),))
        schema_params=dict(Bucket=B,Key=schema_key,IfMatch='"fixed"')
        def schema_get(stub,*,etag='"fixed"',declared=None,raw=schema_raw):
            stream=ShortRaw(raw);streams.append(stream)
            size=len(schema_raw) if declared is None else declared
            stub.add_response('get_object',dict(Body=StreamingBody(stream,size),ContentLength=size,ETag=etag),schema_params)
            return stream
        def schema_complete():
            with sdk() as (s,stub):
                stream=schema_get(stub)
                assert read_snapshot_object(s,fixed,schema_key,1024)==schema_raw
                assert stream.closed and stream.close_calls==1 and stream.read_lengths[-1]==0
        run('actual_schema_get_ifmatch_full_eof_close',schema_complete)
        def schema_precondition():
            with sdk() as (s,stub):
                stub.add_client_error('get_object',service_error_code='PreconditionFailed',http_status_code=412,expected_params=schema_params)
                rejects(lambda:read_snapshot_object(s,fixed,schema_key,1024),ContractError)
        run('actual_schema_get_412_no_unconditional_retry',schema_precondition)
        def schema_etag():
            with sdk() as (s,stub):
                stream=schema_get(stub,etag='"changed"')
                rejects(lambda:read_snapshot_object(s,fixed,schema_key,1024),ContractError)
                assert stream.closed and not stream.read_calls
        run('actual_schema_get_changed_etag_no_body_read',schema_etag)
        def schema_size():
            with sdk() as (s,stub):
                stream=schema_get(stub,declared=len(schema_raw)+1)
                rejects(lambda:read_snapshot_object(s,fixed,schema_key,1024),ContractError)
                assert stream.closed and not stream.read_calls
        run('actual_schema_get_changed_length_no_body_read',schema_size)
        def schema_short():
            with sdk() as (s,stub):
                stream=schema_get(stub,raw=b'{}')
                rejects(lambda:read_snapshot_object(s,fixed,schema_key,1024),ContractError)
                assert stream.closed and stream.read_calls
        run('actual_schema_get_matching_metadata_short_body_no_input',schema_short)
        def parse_schema_stream(*,ts,changes=None,db='b'):
            value=dict(source=dict(name='cdc.a'),ts_ms=ts,databaseName=db,tableChanges=[] if changes is None else changes)
            raw=canonical(value).encode()+b'\n'
            fixed=DirectorySnapshot(B,schema_prefix,{},('done',None,b'{}'),((schema_key,len(raw),'"fixed"'),))
            with sdk() as (s,stub):
                stream=ShortRaw(raw);streams.append(stream)
                stub.add_response('get_object',dict(Body=StreamingBody(stream,len(raw)),ContentLength=len(raw),ETag='"fixed"'),schema_params)
                body=read_snapshot_object(s,fixed,schema_key,1024)
                assert stream.closed
                return parse_records(body,schema_key,'a','b',expected_hour=H,expected_timezone='UTC')
        start_ms=1797152400000 # 2026-12-13T09:00:00Z; verify below, not a business watermark.
        assert datetime.fromtimestamp(start_ms/1000,timezone.utc).isoformat()=='2026-12-13T09:00:00+00:00'
        def wrong_empty():rejects(lambda:parse_schema_stream(ts=0),ContractError)
        run('actual_schema_stream_empty_changes_wrong_hour_rejected',wrong_empty)
        def wrong_foreign():
            changes=[dict(id='"other"."t"',type='CREATE',table=dict(columns=[],primaryKeyColumnNames=[]))]
            rejects(lambda:parse_schema_stream(ts=0,changes=changes,db='other'),ContractError)
        run('actual_schema_stream_foreign_database_wrong_hour_rejected',wrong_foreign)
        def same_empty():assert parse_schema_stream(ts=start_ms)==[]
        run('actual_schema_stream_same_hour_empty_changes_no_fake_schema',same_empty)
        def same_foreign():
            changes=[dict(id='"other"."t"',type='CREATE',table=dict(columns=[],primaryKeyColumnNames=[]))]
            assert parse_schema_stream(ts=start_ms,changes=changes,db='other')==[]
        run('actual_schema_stream_same_hour_foreign_database_filtered',same_foreign)
        def exclusive_end():rejects(lambda:parse_schema_stream(ts=start_ms+3600000),ContractError)
        run('actual_schema_stream_exclusive_hour_end_rejected',exclusive_end)
        sys.path.insert(0,str(ROOT/'templates/databricks/tests'))
        from dataclasses import replace
        from test_input_publication_candidate import InputPublicationCandidateTest
        context=InputPublicationCandidateTest();context.setUp()
        frozen=context.frozen;raw=frozen.to_json().encode();digest=sha256(raw).hexdigest()
        artifact_key='job-inputs/v1/'+digest+'.json'
        put_params=dict(Bucket='runtime-inputs',Key=artifact_key,Body=raw,
            ExpectedBucketOwner='123456789012',IfNoneMatch='*',ContentType='application/json',
            ChecksumAlgorithm='SHA256',ServerSideEncryption='aws:kms',SSEKMSKeyId=context.kms)
        response=dict(VersionId='version-1',ETag='"opaque-etag"',ServerSideEncryption='aws:kms',SSEKMSKeyId=context.kms)
        def artifact_get(stub,*,pinned=True,content=raw,version='version-1'):
            stream=ShortRaw(content);streams.append(stream)
            params=dict(Bucket='runtime-inputs',Key=artifact_key,ExpectedBucketOwner='123456789012')
            if pinned:params.update(VersionId='version-1',IfMatch='"opaque-etag"')
            result=dict(response,Body=StreamingBody(stream,len(content)),ContentLength=len(content))
            result['VersionId']=version
            stub.add_response('get_object',result,params)
            return stream
        def artifact_publish_read():
            with sdk('us-east-1') as (client,stub):
                publisher=replace(context.publisher,s3=client)
                stub.add_response('put_object',response,put_params);stream=artifact_get(stub)
                ref=publisher.publish(frozen=frozen)
                stream2=artifact_get(stub)
                assert publisher.read(frozen=frozen,published=ref)==frozen
                assert stream.closed and stream2.closed and ref.sha256==digest
        run('actual_input_conditional_put_version_kms_owner_then_pinned_read',artifact_publish_read)
        def artifact_existing():
            with sdk('us-east-1') as (client,stub):
                stub.add_client_error('put_object',service_error_code='PreconditionFailed',http_status_code=412,expected_params=put_params)
                stream=artifact_get(stub,pinned=False)
                ref=replace(context.publisher,s3=client).publish(frozen=frozen)
                assert ref.version_id=='version-1' and stream.closed
        run('actual_input_412_existing_full_bytes_version_capture',artifact_existing)
        def artifact_409():
            with sdk('us-east-1') as (client,stub):
                stub.add_client_error('put_object',service_error_code='ConditionalRequestConflict',http_status_code=409,expected_params=put_params)
                rejects(lambda:replace(context.publisher,s3=client).publish(frozen=frozen),ContractError)
        run('actual_input_409_no_unconditional_put_get_retry',artifact_409)
        def artifact_changed():
            with sdk('us-east-1') as (client,stub):
                stub.add_response('put_object',response,put_params)
                stream=artifact_get(stub,version='changed')
                rejects(lambda:replace(context.publisher,s3=client).publish(frozen=frozen),ContractError)
                assert stream.closed and not stream.read_calls
        run('actual_input_wrong_version_rejected_before_body_read_closed',artifact_changed)
        def artifact_content_changed():
            with sdk('us-east-1') as (client,stub):
                stub.add_response('put_object',response,put_params)
                stream=artifact_get(stub,content=b'x'*len(raw))
                rejects(lambda:replace(context.publisher,s3=client).publish(frozen=frozen),ContractError)
                assert stream.closed and stream.read_calls[-1]>0 and stream.read_lengths[-1]==0
        run('actual_input_same_length_etag_different_bytes_rejected_at_eof',artifact_content_changed)
        class LifecycleRaw(ShortRaw):
            def __init__(self,read_error=None,close_error=None):
                super().__init__(b'');self.read_error=read_error;self.close_error=close_error
            def read(self,n=-1):
                if self.read_error is not None:raise self.read_error
                return super().read(n)
            def close(self):
                super().close()
                if self.close_error is not None:raise self.close_error
        from overseas_cdc.readiness import read_object_body
        def actual_lifecycle_primary():
            primary=KeyboardInterrupt('original');stream=LifecycleRaw(primary,SystemExit('cleanup'));streams.append(stream)
            body=StreamingBody(stream,0)
            try:read_object_body(dict(Body=body,ContentLength=0),16)
            except KeyboardInterrupt as error:assert error is primary
            else:raise AssertionError('original interruption must propagate')
            assert stream.closed and stream.close_calls==1
        run('actual_streaming_body_primary_interrupt_survives_cleanup',actual_lifecycle_primary)
        def actual_lifecycle_backend():
            stream=LifecycleRaw(OSError('SECRET'),KeyboardInterrupt());streams.append(stream)
            try:read_object_body(dict(Body=StreamingBody(stream,0),ContentLength=0),16)
            except ContractError as error:assert 'SECRET' not in str(error)
            else:raise AssertionError('backend error must refuse input')
            assert stream.closed and stream.close_calls==1
        run('actual_streaming_body_backend_error_redacted_cleanup_interrupt',actual_lifecycle_backend)
        def actual_lifecycle_metadata():
            stream=LifecycleRaw(close_error=KeyboardInterrupt());streams.append(stream)
            with sdk() as (client,stub):
                stub.add_response('get_object',dict(Body=StreamingBody(stream,0),ContentLength=0,ETag='changed'),schema_params)
                rejects(lambda:read_snapshot_object(client,fixed,schema_key,1024),ContractError)
            assert stream.closed and stream.close_calls==1 and not stream.read_calls
        run('actual_schema_metadata_failure_survives_stream_cleanup_interrupt',actual_lifecycle_metadata)
    out.mkdir(parents=True,exist_ok=True)
    fixtures={};provenance={}
    for name in ['botocore/response.py','botocore/paginate.py','botocore/stub.py','botocore/client.py','boto3/session.py']:
        raw=(dep/name).read_bytes();destination=out/'installed_source'/name;destination.parent.mkdir(parents=True,exist_ok=True);destination.write_bytes(raw)
        relative=destination.relative_to(out).as_posix();fixtures[relative]=sha256(raw).hexdigest();provenance[relative]=(dep/name).relative_to(ROOT).as_posix()
    receipt=dict(versions=versions,scope='LOCAL_PINNED_INSTALL_SOURCE_RECEIPT_NOT_CLOUD_BOM_OR_AUTHENTICATION',source_provenance=provenance)
    p=out/'candidate_install_receipt.json';p.write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n',encoding='utf-8');fixtures[p.name]=sha256(p.read_bytes()).hexdigest()
    report=dict(executed_at=datetime.now(timezone.utc).isoformat(),status='PASS' if len(cases)==30 and all(c['status']=='PASS' for c in cases) and not attempts and all(s.closed for s in streams) else 'FAIL',
        scope=SCOPE,environment='REAL_LOCAL_PINNED_SDK_SYNTHETIC_RESPONSES_NOT_CLOUD',versions=versions,network_attempts=len(attempts),cases=cases,
        source_sha256={n:sha256((ROOT/n).read_bytes()).hexdigest() for n in SOURCE_NAMES},fixture_sha256=fixtures,
        not_proven=['Vendor Cloud Airflow/Amazon provider BOM and imports','S3 authenticated HTTP, IAM, KMS, endpoint and cross-account permissions',
            'Producer completeness/immutable input/version retention/freezing or checksum authentication','Physical MySQL/Delta/schema coverage/baseline/quality or G1-G10 acceptance'])
    (out/'s3_offline_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({k:v for k,v in report.items() if k not in ('source_sha256','fixture_sha256')},ensure_ascii=False))
    return 0 if report['status']=='PASS' else 1

if __name__=='__main__':sys.exit(main())
