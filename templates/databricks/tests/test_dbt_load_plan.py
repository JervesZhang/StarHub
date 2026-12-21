"""Two-stage load plan synthetic content tests; NOT footer/auth/Delta evidence."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError,strict_json
from overseas_cdc.dbt_load_plan import build_load_plan,validate_load_plan
from overseas_cdc.cloud_schedule import FrozenPlan,DirectorySpec
from overseas_cdc.remote_jobs import canonical
from overseas_cdc.schema_evolve import SYSTEM_COLUMNS,DWD_SYSTEM_COLUMNS,Snapshot
from overseas_cdc.schema_input import schema_input_bytes
from overseas_cdc.readiness import DirectorySnapshot
import test_cloud_schedule as schedule
from test_remote_jobs import binding
from test_overseas_cdc import CONFIG,COLUMNS,envelope,source


def fixture(empty=False, *, mixed=False, transient=False, multi=False):
    req=schedule.request();config=strict_json(schedule.input_config())
    config['business_source_name']='cdc.a';entry=config['tables'][0]
    entry.update(CONFIG,business_bucket='b',business_root='data/a')
    if multi:
        other=deepcopy(entry);other.update(source_table='u',expected_table='u',business_root='data/u',ods_table='c.s.ods_u',dwd_table='c.s.cur_u')
        config['tables'].append(other)
    config_bytes=canonical(config).encode('utf-8')
    receipts=schedule.input_receipts(req);footers={};physical={};snapshots={}
    directories=[DirectorySpec('b','data/a','business'),DirectorySpec('b','schema/a','schema')]
    for index,entry in enumerate(config['tables']):
        name=entry['source_table'];root=entry['business_root']
        objects=[] if empty else [[root+'/hr='+req.hour+'/a.parquet',4,'etag']]
        if mixed:objects.append([root+'/hr='+req.hour+'/b.parquet',8,'etag-b'])
        marker=deepcopy(receipts[0]['marker']);marker.update(file_count=len(objects),total_bytes=sum(o[1] for o in objects))
        snap=DirectorySnapshot('b',root+'/hr='+req.hour+'/',marker,('done-etag',None,canonical(marker).encode('utf-8')),tuple(tuple(o) for o in objects))
        receipt=dict(kind='business',**snap.summary(),objects=snap.objects)
        if index==0:receipts[0]=receipt
        else:receipts.append(receipt);directories.append(DirectorySpec('b',root,'business'))
        row=source();row['table_name']=name;row['evolved_columns_json']=deepcopy(row['columns_json']);row['evolved_table_comment']='previous'
        columns=deepcopy(COLUMNS);histories=()
        if transient:
            event=dict(deepcopy(row),id=7,source_pos=20,ddl_type='ALTER',ddl_sql='ALTER TABLE '+name+' ADD COLUMN transient BIGINT')
            event['columns_json'].append(dict(name='transient',typeName='BIGINT',typeExpression='BIGINT'))
            histories=(event,);columns.append(dict(column_name='transient',target_type='BIGINT'))
        snapshots[name]=Snapshot(row,histories)
        for i,o in enumerate(objects):
            footer=envelope(new=not mixed or i>0)
            if transient and i==0:
                for field in footer['fields']:
                    if field['name'] in ('before','after'):
                        field['type']=deepcopy(field['type']);field['type']['fields'].append(dict(name='transient',type='long'))
            footers['s3://b/'+o[0]]={'object':o,'schema':footer}
        for target,system in [(entry['ods_table'],SYSTEM_COLUMNS),(entry['dwd_table'],DWD_SYSTEM_COLUMNS)]:
            cols=[dict(column_name=c['column_name'],target_type=c['target_type']) for c in columns]
            cols += [dict(column_name=n,target_type=t) for n,t in system]
            physical[target]=dict(provider='delta',table_type='MANAGED',columns=list(reversed(cols)))
    readiness=canonical({'directories':receipts}).encode('utf-8')
    targets=tuple(sorted(physical));metastore=binding().metastore_id
    schema=schema_input_bytes(request=req,config_bytes=config_bytes,readiness_bytes=readiness,
        metastore_id=metastore,target_tables=targets,snapshots=snapshots)
    b=binding(hour=req.hour,dag_id=req.dag_id,config_digest=sha256(config_bytes).hexdigest(),
        readiness_digest=sha256(readiness).hexdigest(),schema_snapshot_digest=sha256(schema).hexdigest(),target_tables=targets)
    return dict(frozen=FrozenPlan(req,b,config_bytes,readiness,schema),directories=tuple(directories),
        footers=footers,physical_targets=physical,expected_runtime='candidate-sql-runtime')



class DbtLoadPlanTest(unittest.TestCase):
    def setUp(self):self.args=fixture()
    def value(self):return strict_json(build_load_plan(**self.args))
    def change_config(self,mutate):
        f=self.args['frozen'];config=strict_json(f.config_bytes);mutate(config)
        raw=canonical(config).encode('utf-8');schema=strict_json(f.schema_bytes);schema['config_sha256']=sha256(raw).hexdigest()
        schema=canonical(schema).encode('utf-8');b=replace(f.binding,config_digest=sha256(raw).hexdigest(),schema_snapshot_digest=sha256(schema).hexdigest())
        self.args['frozen']=FrozenPlan(f.request,b,raw,f.readiness_bytes,schema)
    def test_two_stage_vars_have_generated_sql_and_never_grant_history(self):
        before=deepcopy(self.args);v=self.value();self.assertEqual(self.args,before)
        self.assertEqual([s['model'] for s in v['stages']],['ods_binlog','ods_warehouse'])
        ods,cur=v['stages'];self.assertIn('read_files',ods['variables']['cdc_select_sql'])
        self.assertIn('FROM `c`.`s`.`ods`',cur['variables']['cdc_select_sql'])
        self.assertIn('named_struct',cur['variables']['cdc_select_sql']);self.assertEqual(cur['variables']['cdc_primary_keys'],['id'])
        for stage in v['stages']:
            self.assertIs(stage['variables']['cdc_full_history_confirmed'],False)
            self.assertEqual(stage['fixed_version'],11);self.assertEqual(stage['captured_history_ids'],[])
            self.assertNotIn('approved',stage)
    def test_physical_target_order_not_source_order(self):
        v=self.value()
        for s in v['stages']:
            expected=self.args['physical_targets'][s['target_table']]['columns']
            self.assertTrue(s['variables']['cdc_select_sql'].startswith('SELECT '+','.join('`'+c['column_name']+'`' for c in expected)+' FROM ('))
    def test_empty_hour_is_typed_zero_input_no_read_files_and_no_skip(self):
        v=strict_json(build_load_plan(**fixture(True)));self.assertEqual(len(v['stages']),2)
        query=v['stages'][0]['variables']['cdc_select_sql'];self.assertIn('WHERE false',query);self.assertNotIn('read_files',query)
        self.assertIn('CAST(NULL AS ARRAY<STRING>)',query)
    def test_exact_inputs_and_independent_reconstruction_reject_injected_sql(self):
        raw=build_load_plan(**self.args);self.assertEqual(validate_load_plan(raw,**self.args),strict_json(raw))
        for field,value in [('cdc_select_sql','SELECT secret'),('cdc_target_table','c.s.foreign'),('cdc_full_history_confirmed',True)]:
            document=strict_json(raw);document['stages'][0]['variables'][field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):validate_load_plan(canonical(document).encode('utf-8'),**self.args)
        with self.assertRaises(ContractError):validate_load_plan(b' '+raw,**self.args)
    def test_fixed_input_digests_and_request_must_match(self):
        for field in ['config_bytes','readiness_bytes','schema_bytes']:
            args=dict(self.args)
            with self.subTest(field=field),self.assertRaises(ContractError):
                args['frozen']=replace(args['frozen'],**{field:b'{}'})
                build_load_plan(**args)
        args=dict(self.args);f=args['frozen']
        with self.assertRaises(ContractError):
            args['frozen']=replace(f,binding=replace(f.binding,hour='2026121308'))
            build_load_plan(**args)
    def test_footer_missing_extra_or_replaced_identity_rejected(self):
        uri=next(iter(self.args['footers']))
        for mode in ['missing','extra','size','etag','key','boolean']:
            args=deepcopy(self.args);footers=args['footers']
            if mode=='missing':footers.clear()
            elif mode=='extra':footers['s3://b/foreign.parquet']=deepcopy(footers[uri])
            else:
                i={'key':0,'size':1,'etag':2,'boolean':1}[mode];footers[uri]['object'][i]={'key':'foreign','size':8,'etag':'changed','boolean':True}[mode]
            with self.subTest(mode=mode),self.assertRaises(ContractError):build_load_plan(**args)
    def test_directory_routing_cannot_be_self_derived_or_duplicate(self):
        for key,value in [('business_bucket','foreign'),('business_root','foreign'),('expected_database','foreign'),('expected_table','foreign'),('expected_source_name','foreign')]:
            self.args=fixture();self.change_config(lambda c:c['tables'][0].update({key:value}))
            with self.subTest(key=key),self.assertRaises(ContractError):build_load_plan(**self.args)
    def test_delta_managed_physical_columns_and_types_are_required(self):
        for field,value in [('provider','parquet'),('table_type','EXTERNAL'),('columns',[])]:
            args=deepcopy(self.args);args['physical_targets']['c.s.ods'][field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):build_load_plan(**args)
        for kind in ['missing','extra','case','type']:
            args=deepcopy(self.args);cols=args['physical_targets']['c.s.ods']['columns']
            if kind=='missing':cols.pop()
            elif kind=='extra':cols.append(dict(column_name='foreign',target_type='BIGINT'))
            elif kind=='case':cols.append(dict(column_name='ID',target_type='BIGINT'))
            else:cols[-1]['target_type']='INT'
            with self.subTest(kind=kind),self.assertRaises(ContractError):build_load_plan(**args)
    def test_invalid_envelope_and_presence_guard_fail_closed(self):
        uri=next(iter(self.args['footers']))
        args=deepcopy(self.args);args['footers'][uri]['schema']={'type':'struct','fields':[]}
        with self.assertRaises(ContractError):build_load_plan(**args)
        self.change_config(lambda c:c['tables'][0].update(homogeneous_event_schema_confirmed=False))
        with self.assertRaises(ContractError):build_load_plan(**self.args)
    def test_empty_hour_still_validates_static_projection_contract(self):
        for key,value in [('source_epoch',True),('source_epoch',0),('source_epoch','1'),
            ('source_binlog_prefix','mysql*'),('source_binlog_prefix',None),('homogeneous_event_schema_confirmed',False),
            ('column_expressions',[]),('column_expressions',{'id':'1; DROP TABLE x'}),
            ('column_expressions',{'foreign':'1'}),('source_row_expression','1; SELECT 2')]:
            self.args=fixture(True);self.change_config(lambda c:c['tables'][0].update({key:value}))
            with self.subTest(key=key,value=value),self.assertRaises(ContractError):build_load_plan(**self.args)
    def test_mixed_footers_use_exact_files_and_typed_missing_field(self):
        args=fixture(mixed=True);query=strict_json(build_load_plan(**args))['stages'][0]['variables']['cdc_select_sql']
        self.assertEqual(query.count('read_files('),2);self.assertIn('UNION ALL',query)
        for uri in args['footers']:self.assertIn(uri,query)
        self.assertIn('CAST(NULL AS STRING)',query);self.assertIn('p.`after`.`value`',query)
        args['footers'][next(iter(args['footers']))]['schema']['fields'][0]['type']['fields'].append(dict(name='unknown',type='long'))
        with self.assertRaises(ContractError):build_load_plan(**args)
    def test_transient_c_column_is_retained_in_both_stages(self):
        args=fixture(transient=True,mixed=True);plan=strict_json(build_load_plan(**args))
        for stage in plan['stages']:
            self.assertEqual(stage['captured_history_ids'],[7]);self.assertEqual(stage['fixed_version'],11)
            self.assertIn('`transient`',stage['variables']['cdc_select_sql'])
        ods=plan['stages'][0]['variables']['cdc_select_sql'];self.assertIn('p.`after`.`transient`',ods);self.assertIn('CAST(NULL AS BIGINT)',ods)
        args['physical_targets']['c.s.cur']['columns']=[c for c in args['physical_targets']['c.s.cur']['columns'] if c['column_name']!='transient']
        with self.assertRaises(ContractError):build_load_plan(**args)
    def test_multiple_sources_are_scoped_and_do_not_claim_global_barrier(self):
        args=fixture(multi=True);plan=strict_json(build_load_plan(**args))
        self.assertEqual(len(plan['stages']),4);self.assertEqual({s['source_table'] for s in plan['stages']},{'t','u'})
        for stage in plan['stages']:
            sql=stage['variables']['cdc_select_sql'];name=stage['source_table']
            if stage['model']=='ods_binlog':
                root='data/a' if name=='t' else 'data/u';self.assertIn('s3://b/'+root+'/',sql)
                self.assertNotIn('s3://b/'+('data/u' if name=='t' else 'data/a')+'/',sql)
            else:self.assertIn('FROM `c`.`s`.`'+('ods' if name=='t' else 'ods_u')+'`',sql)
            self.assertIs(stage['variables']['cdc_full_history_confirmed'],False)
        self.assertEqual(plan['scope'],'CONTENT_ONLY_NOT_APPROVED_EXECUTABLE_JOB_OR_PUBLICATION')
        self.assertNotIn('all_ods_barrier_passed',plan)
        self.args=args;self.change_config(lambda c:c['tables'][1].update(business_root='data/a'))
        with self.assertRaises(ContractError):build_load_plan(**self.args)
    def test_runtime_special_characters_are_content_not_command_authorization(self):
        args=fixture();args['expected_runtime']="runtime'$()";plan=strict_json(build_load_plan(**args))
        self.assertEqual(plan['stages'][0]['variables']['cdc_expected_runtime'],"runtime'$()")
        self.assertNotIn('commands',plan);self.assertNotIn('job_settings',plan)
    def test_runtime_and_observation_shapes_are_bounded(self):
        for field,value in [('expected_runtime',True),('expected_runtime',''),('expected_runtime','x\ny'),('footers',[]),('physical_targets',{})]:
            args=dict(self.args);args[field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):build_load_plan(**args)

if __name__=='__main__':unittest.main()
