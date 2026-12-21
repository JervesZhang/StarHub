"""Pending fixed-V warehouse progress: synthetic MySQL, NOT live/auth/DDL."""
from copy import deepcopy
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import overseas_cdc.warehouse_progress as progress
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_evolve import Snapshot
from test_warehouse_progress import FakeDb
from test_overseas_cdc import source,COLUMNS


def fixed_source():
    row=deepcopy(source());row['evolved_columns_json']=deepcopy(row['columns_json']);row['evolved_table_comment']='prior'
    return row


class FixedDb(FakeDb):
    def __init__(self):
        super().__init__();self.source=fixed_source();self.queries=[];self.pending_rows=[];self.on_begin=None
    def begin(self):
        super().begin()
        if self.on_begin:self.on_begin()
    def execute(self,sql,params):
        self.queries.append((sql,deepcopy(params)));super().execute(sql,params)
    def fetchall(self):return deepcopy(self.pending_rows)
    def publish_source(self,version=11):
        self.source['evolved_version']=version;self.source['evolved_columns_json']=deepcopy(fixed_source()['columns_json'])
        self.source['evolved_primary_keys']=['id'];self.source['evolved_table_comment']=fixed_source()['table_comment']
        self.source['target_columns_json']=deepcopy(COLUMNS)


class WarehouseFixedEvolutionTest(unittest.TestCase):
    def setUp(self):
        self.db=FixedDb();self.config={'instance':'a','database':'b'}
        self.entry={'source_table':'t','warehouse_mode':'cur','warehouse_business_db':'s','dwd_table':'c.s.t'}
        self.snapshot=Snapshot(fixed_source(),())
    def capture(self):
        if hasattr(progress,'capture_warehouse_fixed'):
            return progress.capture_warehouse_fixed(self.db,self.config,self.entry,self.snapshot)
        return progress.capture_warehouse(self.db,self.config,self.entry,self.snapshot.source)
    def publish(self,snapshot,binlog=None,warehouse=None):
        if hasattr(progress,'publish_warehouse_fixed'):
            return progress.publish_warehouse_fixed(self.db,snapshot,deepcopy(COLUMNS) if binlog is None else binlog,
                deepcopy(COLUMNS) if warehouse is None else warehouse)
        return progress.validate_warehouse(self.db,snapshot,True)
    def test_pending_v11_capture_before_delta_ddl_is_read_only(self):
        captured=self.capture()
        self.assertEqual((captured.version,captured.progress),(11,0));self.assertEqual(self.db.updates,[])
        self.assertTrue(all('cdc_dwd_table' in sql for sql,_ in self.db.queries))
    def test_current_v12_only_publishes_fixed_v11_warehouse_progress(self):
        captured=self.capture();self.db.publish_source();self.db.source['version']=12
        self.assertEqual(self.publish(captured),11);self.assertEqual(self.db.config['evolved_schema_version'],11)
        self.assertNotIn('SET evolved_schema_version=version',self.db.updates[0][0])
    def test_unpublished_binlog_blocks_warehouse_progress(self):
        captured=self.capture()
        with self.assertRaises(ContractError):self.publish(captured)
        self.assertEqual(self.db.updates,[])
    def test_wrong_warehouse_verified_type_blocks_before_transaction(self):
        captured=self.capture();self.db.publish_source();columns=deepcopy(COLUMNS);columns[0]['target_type']='DOUBLE'
        self.db.queries.clear()
        with self.assertRaises(ContractError):self.publish(captured,warehouse=columns)
        self.assertEqual(self.db.queries,[]);self.assertEqual(self.db.updates,[])
    def test_future_pending_history_does_not_advance_fixed_progress(self):
        captured=self.capture();self.db.publish_source();self.db.source['version']=12
        self.db.pending_rows=[dict(id=99,instance_name='a',database_name='b',table_name='t',source_file='mysql-bin.000010',source_pos=31)]
        self.assertEqual(self.publish(captured),11);self.assertEqual(self.db.config['evolved_schema_version'],11)

    def test_first_evolution_zero_consumed_version_is_supported(self):
        row=fixed_source();row.update(evolved_version=0,evolved_table_comment=None,evolved_primary_keys=None,evolved_columns_json=None,target_columns_json=None)
        self.snapshot=Snapshot(row,());captured=self.capture();self.db.publish_source()
        self.assertEqual(self.publish(captured),11)
    def test_read_callback_cannot_change_captured_input(self):
        original=self.db.fetchone
        def changed():
            self.snapshot.source['version']=12;self.entry['dwd_table']='c.s.foreign'
            return original()
        self.db.fetchone=changed;captured=self.capture()
        self.assertEqual((captured.version,captured.target_table),(11,'c.s.t'))
    def test_transaction_callback_cannot_change_publication_input(self):
        captured=self.capture();self.db.publish_source();binlog=deepcopy(COLUMNS);warehouse=deepcopy(COLUMNS)
        def changed():
            captured.snapshot.source['version']=12;captured.config['id']=99;binlog[0]['target_type']='DOUBLE';warehouse[0]['target_type']='DOUBLE'
        self.db.on_begin=changed
        self.assertEqual(self.publish(captured,binlog,warehouse),11);self.assertEqual(self.db.updates[0][1],(11,1,0))
    def test_typed_fixed_inputs_and_mapping_refused_before_read(self):
        for change in ['snapshot','mode','mapping','source','overrides']:
            config=deepcopy(self.config);entry=deepcopy(self.entry);snapshot=self.snapshot
            if change=='snapshot':snapshot={'source':fixed_source(),'history':[]}
            elif change=='mode':entry['warehouse_mode']='chain'
            elif change=='mapping':entry['warehouse_business_db']='other'
            elif change=='source':entry['source_table']='other'
            else:entry['type_overrides']=True
            with self.subTest(change=change),self.assertRaises(ContractError):progress.capture_warehouse_fixed(self.db,config,entry,snapshot)
            self.assertEqual(self.db.queries,[])
    def test_pending_config_id_enabled_deleted_pk_track_and_progress_validation(self):
        for field,value in [('id',True),('id',0),('id','1'),('enabled',True),('enabled',0),('deleted_at','removed'),
                            ('pk_columns',['other']),('track_columns',['id']),('evolved_schema_version',12),
                            ('evolved_schema_version',True),('evolved_schema_version',-1),('business_db','other')]:
            db=FixedDb();db.config[field]=value
            with self.subTest(field=field,value=value),self.assertRaises(ContractError):progress.capture_warehouse_fixed(db,self.config,self.entry,self.snapshot)
            self.assertEqual(db.updates,[])
    def test_missing_config_and_progress_do_not_auto_initialize(self):
        for change in ['missing','progress']:
            db=FixedDb()
            if change=='missing':db.config={}
            else:db.config.pop('evolved_schema_version')
            with self.subTest(change=change),self.assertRaises(ContractError):progress.capture_warehouse_fixed(db,self.config,self.entry,self.snapshot)
            self.assertEqual(db.updates,[])
    def test_invalid_both_layer_verified_arrays_refused_before_transaction(self):
        captured=self.capture();self.db.publish_source()
        for columns in [[],{},[dict(COLUMNS[0],column_comment='foreign'),COLUMNS[1]],COLUMNS+[COLUMNS[0]]]:
            for layer in ['binlog','warehouse']:
                self.db.queries.clear()
                with self.subTest(layer=layer,columns=columns),self.assertRaises(ContractError):self.publish(captured,**{layer:columns})
                self.assertEqual(self.db.queries,[]);self.assertEqual(self.db.updates,[])
    def test_two_target_orders_may_differ_but_published_binlog_order_must_match(self):
        captured=self.capture();self.db.publish_source()
        self.assertEqual(self.publish(captured,warehouse=list(reversed(COLUMNS))),11)
        self.db.config['evolved_schema_version']=0
        with self.assertRaises(ContractError):self.publish(captured,binlog=list(reversed(COLUMNS)))
        self.assertEqual(self.db.config['evolved_schema_version'],0)
    def test_fixed_published_evolved_snapshot_fields_must_match(self):
        for field,value in [('evolved_table_comment','foreign'),('evolved_columns_json',[]),('evolved_primary_keys',['value']),
                            ('target_columns_json',list(reversed(COLUMNS))),('instance_name','other')]:
            self.db=FixedDb();captured=self.capture();self.db.publish_source();self.db.source[field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):self.publish(captured)
            self.assertEqual(self.db.updates,[])
    def test_superseded_regressed_and_inexact_current_versions_block(self):
        for version,evolved in [(12,12),(10,10),(True,True),(12,11.),(12,'11'),(11,12)]:
            self.db=FixedDb();captured=self.capture();self.db.publish_source();self.db.source.update(version=version,evolved_version=evolved)
            with self.subTest(version=version,evolved=evolved),self.assertRaises(ContractError):self.publish(captured)
            self.assertEqual(self.db.updates,[])
    def test_late_history_before_or_equal_fixed_a_blocks_all_progress(self):
        for pos in [29,30]:
            self.db=FixedDb();captured=self.capture();self.db.publish_source();self.db.source['version']=12
            self.db.pending_rows=[dict(id=99,instance_name='a',database_name='b',table_name='t',source_file='mysql-bin.000010',source_pos=pos)]
            with self.subTest(pos=pos),self.assertRaises(ContractError):self.publish(captured)
            self.assertEqual(self.db.updates,[])
    def test_malformed_duplicate_foreign_history_refused(self):
        event=dict(id=99,instance_name='a',database_name='b',table_name='t',source_file='mysql-bin.000010',source_pos=31)
        for rows in [None,[{}],[dict(event,id=True)],[event,event],[dict(event,instance_name='other')],[dict(event,source_file='other.001')]]:
            self.db=FixedDb();captured=self.capture();self.db.publish_source();self.db.pending_rows=rows
            with self.subTest(rows=rows),self.assertRaises(ContractError):self.publish(captured)
            self.assertEqual(self.db.updates,[])
    def test_config_change_between_ddl_and_publish_blocks(self):
        for field,value in [('updated_at','new'),('enabled',0),('deleted_at','gone'),('id',2),('pk_columns',['value'])]:
            self.db=FixedDb();captured=self.capture();self.db.publish_source();self.db.config[field]=value
            with self.subTest(field=field),self.assertRaises(ContractError):self.publish(captured)
            self.assertEqual(self.db.updates,[])
    def test_progress_rejoin_no_reset_and_fixed_same_version_noop(self):
        self.db.config['evolved_schema_version']=8;captured=self.capture();self.db.publish_source()
        self.assertEqual(self.publish(captured),11);self.assertEqual(self.db.updates[0][1],(11,1,8))
        self.db.updates.clear();self.assertEqual(self.publish(captured),11);self.assertEqual(self.db.updates,[])
    def test_progress_regression_or_ahead_not_reset(self):
        for value in [7,12,True,-1]:
            self.db=FixedDb();self.db.config['evolved_schema_version']=8;captured=self.capture();self.db.publish_source()
            self.db.config['evolved_schema_version']=value
            with self.subTest(value=value),self.assertRaises(ContractError):self.publish(captured)
            self.assertEqual(self.db.updates,[])
    def test_guarded_update_failure_rolls_back_fixed_progress(self):
        captured=self.capture();self.db.publish_source();self.db.rowcount=0
        with self.assertRaises(ContractError):self.publish(captured)
        self.assertEqual(self.db.config['evolved_schema_version'],0);self.assertEqual(self.db.commits,0)
    def test_publication_only_updates_existing_dwd_progress_table(self):
        captured=self.capture();self.db.publish_source();self.publish(captured)
        self.assertEqual(len(self.db.updates),1);self.assertTrue(self.db.updates[0][0].startswith('UPDATE cdc_dwd_table SET'))
        self.assertNotIn('cdc_schema_latest SET',self.db.updates[0][0]);self.assertNotIn('readiness',str(self.db.queries))
    def test_default_cloud_schema_entry_remains_refused(self):
        from job_workflow_candidate.schema_entry import main
        with self.assertRaisesRegex(RuntimeError,'UNWIRED'):main()
    def test_reviewed_temporal_override_preserved_not_recomputed(self):
        row=fixed_source();row['columns_json'][1].update(typeName='TIMESTAMP',typeExpression='TIMESTAMP')
        row['evolved_columns_json']=deepcopy(row['columns_json']);row['target_columns_json'][1]['target_type']='TIMESTAMP'
        self.snapshot=Snapshot(row,());self.entry['type_overrides']={'value':'TIMESTAMP'}
        captured=self.capture();self.db.source=deepcopy(row);self.db.source.update(evolved_version=11,evolved_table_comment=row['table_comment'])
        columns=deepcopy(COLUMNS);columns[1].update(target_type='TIMESTAMP',source_type='TIMESTAMP')
        self.db.source['target_columns_json']=deepcopy(columns)
        self.assertEqual(self.publish(captured,columns,columns),11)
    def test_captured_object_must_be_typed_and_revalidated_before_transaction(self):
        captured=self.capture();self.db.publish_source();self.db.queries.clear()
        with self.assertRaises(ContractError):self.publish({})
        self.assertEqual(self.db.queries,[])
        captured.config['id']=True
        with self.assertRaises(ContractError):self.publish(captured)
        self.assertEqual(self.db.queries,[])

    def test_malformed_captured_config_is_contract_error_before_io(self):
        from dataclasses import replace
        captured=self.capture();self.db.queries.clear()
        for value in [None,[],"text",True]:
            with self.subTest(value=value),self.assertRaises(ContractError):
                self.publish(replace(captured,config=value))
            self.assertEqual(self.db.queries,[])
    def test_malformed_mutated_history_is_contract_error_before_io(self):
        captured=self.capture();self.db.queries.clear()
        object.__setattr__(captured.snapshot,'history',None)
        with self.assertRaises(ContractError):self.publish(captured)
        self.assertEqual(self.db.queries,[])
    def test_actual_schema_publish_then_fixed_warehouse_publish(self):
        from overseas_cdc.schema_evolve import publish
        import json
        original=self.db.execute
        def execute(sql,params):
            if sql.startswith('UPDATE cdc_schema_latest SET evolved_version='):
                self.db.sql=sql;self.db.queries.append((sql,deepcopy(params)));self.db.updates.append((sql,deepcopy(params)))
                self.db.source.update(evolved_version=params[0],evolved_table_comment=params[1],
                    evolved_primary_keys=json.loads(params[2]),evolved_columns_json=json.loads(params[3]),
                    target_columns_json=json.loads(params[4]))
            else:original(sql,params)
        self.db.execute=execute
        captured=self.capture();self.db.source['version']=12
        publish(self.db,captured.snapshot,deepcopy(COLUMNS))
        self.assertEqual(self.db.source['evolved_version'],11)
        self.assertEqual(self.db.config['evolved_schema_version'],0)
        self.assertEqual(self.publish(captured),11)
        self.assertEqual(self.db.config['evolved_schema_version'],11)
        self.assertEqual(self.db.commits,2)
    def test_partial_schema_commit_progress_failure_retry_does_not_reset(self):
        captured=self.capture();self.db.publish_source();self.db.rowcount=0
        with self.assertRaises(ContractError):self.publish(captured)
        self.assertEqual(self.db.source['evolved_version'],11)
        self.assertEqual(self.db.config['evolved_schema_version'],0)
        self.db.rowcount=1;self.assertEqual(self.publish(captured),11)
        self.assertEqual(self.db.config['evolved_schema_version'],11)
        self.assertEqual(self.db.source['evolved_version'],11)

if __name__=='__main__':unittest.main()
