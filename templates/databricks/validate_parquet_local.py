"""Actual local PyArrow Parquet fixtures only; never a deployed Sink/S3/Delta PASS."""
from __future__ import annotations
import argparse
from datetime import datetime,timezone
from decimal import Decimal
from hashlib import sha256
import importlib.metadata
import json
from pathlib import Path
import socket
import sys
ROOT=Path(__file__).resolve().parents[2]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dependency-dir',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args();output=args.output_dir.resolve()
    if not output.is_relative_to(ROOT):parser.error('workspace evidence output required')
    sys.path.insert(0,str(args.dependency_dir.resolve()))
    sys.path.insert(0,str(Path(__file__).resolve().parent))
    import pyarrow as pa
    import pyarrow.parquet as pq
    from overseas_cdc.worker import input_selects,arrow_type
    from overseas_cdc.loading_sql import parquet_select
    from overseas_cdc.readiness import DirectorySnapshot
    from overseas_cdc.contracts import ContractError
    attempts=[]
    def deny(*a,**kw):attempts.append('DENIED');raise RuntimeError('network forbidden')
    socket.socket.connect=deny;socket.socket.connect_ex=deny;socket.create_connection=deny
    output.mkdir(parents=True,exist_ok=True)
    source_type=pa.struct([('name',pa.string()),('db',pa.string()),('table',pa.string()),
                           ('file',pa.string()),('pos',pa.int64()),('row',pa.int32()),('ts_ms',pa.int64())])
    source=dict(name='cdc.a',db='b',table='t',file='mysql-bin.000001',pos=10,row=0,ts_ms=1797152400000)
    columns=[dict(column_name='id',target_type='BIGINT'),dict(column_name='value',target_type='STRING')]
    config=dict(source_epoch=1,source_binlog_prefix='mysql-bin.',expected_source_name='cdc.a',
                expected_database='b',expected_table='t',homogeneous_event_schema_confirmed=True)
    cases=[];files={}
    def create(name,business,records):
        row=pa.struct(business)
        schema=pa.schema([('before',row),('after',row),('op',pa.string()),('source',source_type)])
        path=output/(name+'.parquet');pq.write_table(pa.Table.from_pylist(records,schema=schema),path)
        files['root/hr=2026121309/'+path.name]=path
        return path
    old=create('missing_field',[('id',pa.int64())],[dict(before={'id':1},after={'id':1},op='u',source=source)])
    null=create('explicit_null',[('id',pa.int64()),('value',pa.string())],[dict(before={'id':1,'value':'was'},after={'id':1,'value':None},op='u',source=source)])
    mixed=create('mixed_fabricated_null',[('id',pa.int64()),('value',pa.string())],
                 [dict(before={'id':1},after={'id':1},op='u',source=source),
                  dict(before={'id':2,'value':'was'},after={'id':2,'value':None},op='u',source=source)])
    class LocalObjects:
        def download_fileobj(self,bucket,key,stream):stream.write(files[key].read_bytes())
    def select(paths,conf=config,cols=columns):
        objects=tuple((key,path.stat().st_size,sha256(path.read_bytes()).hexdigest()) for key,path in files.items() if path in paths)
        snapshot=DirectorySnapshot('local-only','root/hr=2026121309/',dict(hour='2026121309',revision=1),('fixture','v',b'{}'),objects)
        return input_selects(LocalObjects(),snapshot,cols,conf)
    sql=select([old,null]);oldsql,newsql=sql
    checks=dict(real_files=len(sql)==2,missing_field_typed_null='CAST(NULL AS STRING)' in oldsql,
                missing_presence="array('id')" in oldsql,
                explicit_null_not_coalesced='coalesce(' not in newsql.lower(),
                explicit_presence="array('id','value')" in newsql,
                null_roundtrip=pq.read_table(null).to_pylist()[0]['after']['value'] is None)
    cases.append(dict(id='separate_schema_and_explicit_null',status='PASS' if all(checks.values()) else 'FAIL',checks=checks))
    try:select([mixed],dict(config,homogeneous_event_schema_confirmed=False));blocked=False
    except ContractError:blocked=True
    mixed_rows=pq.read_table(mixed).to_pylist()
    checks=dict(mixed_guard_blocks=blocked,both_original_absent_and_explicit_null_decode_as_none=all(r['after']['value'] is None for r in mixed_rows))
    cases.append(dict(id='mixed_schema_cannot_prove_event_presence',status='PASS' if all(checks.values()) else 'FAIL',checks=checks,
                      limitation='PyArrow fixture proves the information-loss risk, not actual BACKWARD Sink behavior. Keep flag false without producer evidence.'))
    from datetime import date
    logical=create('logical',[('id',pa.int64()),('value',pa.decimal128(10,2)),('ts',pa.timestamp('us',tz='UTC')),('dt',pa.date32())],
                   [dict(before=None,after=dict(id=1,value=Decimal('1.25'),ts=datetime(2026,12,13,9,tzinfo=timezone.utc),dt=date(2026,12,13)),op='c',source=source)])
    logical_columns=columns[:1]+[dict(column_name='value',target_type='DECIMAL(10,2)'),dict(column_name='ts',target_type='TIMESTAMP'),dict(column_name='dt',target_type='DATE')]
    try:select([logical],cols=logical_columns);blocked=False
    except ContractError:blocked=True
    projected=select([logical],dict(config,column_expressions={'value':'{value}','ts':'{value}','dt':'{value}'}),logical_columns)[0]
    checks=dict(default_logical_blocked=blocked,explicit_projection_generated=all(x in projected for x in ['DECIMAL(10,2)','TIMESTAMP','DATE']),
                decimal_roundtrip=pq.read_table(logical).to_pylist()[0]['after']['value']==Decimal('1.25'))
    cases.append(dict(id='logical_encoding_guard',status='PASS' if all(checks.values()) else 'FAIL',checks=checks,
                      limitation='No Databricks timezone/decimal engine execution or temporal encoding certification.'))
    sources=[Path(__file__).resolve()]+[ROOT/'templates/databricks/overseas_cdc'/name for name in ['worker.py','loading_sql.py','readiness.py','contracts.py','schema_evolve.py']]
    report=dict(executed_at=datetime.now(timezone.utc).isoformat(),pyarrow_version=importlib.metadata.version('pyarrow'),
                status='PASS' if all(c['status']=='PASS' for c in cases) and not attempts else 'FAIL',
                scope='REAL_LOCAL_PARQUET_FOOTER_AND_PROJECTION_ONLY_NOT_CONFLUENT_S3_DELTA',network_attempts=len(attempts),cases=cases,
                fixture_sha256={p.name:sha256(p.read_bytes()).hexdigest() for p in files.values()},
                source_sha256={p.relative_to(ROOT).as_posix():sha256(p.read_bytes()).hexdigest() for p in sources},
                not_proven=['actual Sink 10.5.25 serialization','S3 versions/IAM/freeze','event-level schema presence','Databricks read_files/Delta execution','G5 acceptance'])
    (output/'parquet_local_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({k:v for k,v in report.items() if k not in ['source_sha256','fixture_sha256']},ensure_ascii=False))
    return 0 if report['status']=='PASS' else 1


if __name__=='__main__':sys.exit(main())
