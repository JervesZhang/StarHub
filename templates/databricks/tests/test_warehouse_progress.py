"""Warehouse configuration/progress fake DB contract tests; not MySQL/Delta."""
from copy import deepcopy
import unittest
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.warehouse_progress import capture_warehouse,validate_warehouse

class FakeDb:
    def __init__(self):
        from test_overseas_cdc import source
        self.source=deepcopy(source());self.source['evolved_version']=self.source['version']
        self.source['evolved_columns_json']=deepcopy(self.source['columns_json'])
        self.source['evolved_table_comment']=self.source['table_comment']
        self.config=dict(id=1,src_instance='a',src_schema='b',src_table='t',table_mode='cur',business_db='s',
                         pk_columns=['id'],track_columns=None,first_hour_key='2026121309',enabled=1,deleted_at=None,
                         updated_at='fixed',evolved_schema_version=0,last_evolved_at=None)
        self.pending=False;self.updates=[];self.rowcount=1;self.commits=0
    def begin(self):self.old=deepcopy(self.config)
    def commit(self):self.commits+=1
    def rollback(self):self.config=self.old
    def cursor(self):return self
    def __enter__(self):return self
    def __exit__(self,*a):pass
    def execute(self,sql,params):
        self.sql=sql
        if sql.startswith('UPDATE'):
            self.updates.append((sql,params));self.config['evolved_schema_version']=params[0]
    def fetchone(self):
        if 'cdc_schema_history' in self.sql:return {'id':99} if self.pending else None
        if 'cdc_schema_latest' in self.sql:return deepcopy(self.source)
        return deepcopy(self.config)

class WarehouseProgressTest(unittest.TestCase):
    def setUp(self):
        self.db=FakeDb();self.config={'instance':'a','database':'b'}
        self.entry={'source_table':'t','warehouse_mode':'cur','warehouse_business_db':'s','dwd_table':'c.s.t'}
    def capture(self,load=False):return capture_warehouse(self.db,self.config,self.entry,self.db.source,load)
    def test_new_mode_progress_zero_is_pending(self):
        snapshot=self.capture();self.assertEqual(snapshot.progress,0)
        with self.assertRaises(ContractError):self.capture(True)
    def test_publish_fixed_version_only_after_caller_reconcile(self):
        snapshot=self.capture();self.assertEqual(validate_warehouse(self.db,snapshot,True),11)
        self.assertEqual(self.db.config['evolved_schema_version'],11)
        self.assertEqual(self.db.source['evolved_version'],11)
        self.assertNotIn('SET evolved_version=version',self.db.updates[0][0])
    def test_equal_version_retry_is_read_only(self):
        self.db.config['evolved_schema_version']=11;snapshot=self.capture()
        validate_warehouse(self.db,snapshot,True);self.assertEqual(self.db.updates,[])
        self.capture(True)
    def test_disabled_deleted_mode_cannot_evolve_or_load(self):
        self.db.config['enabled']=0
        with self.assertRaises(ContractError):self.capture()
        self.db.config['enabled']=1;self.db.config['deleted_at']='removed'
        with self.assertRaises(ContractError):self.capture()
    def test_remove_rejoin_preserves_progress(self):
        self.db.config['evolved_schema_version']=8;self.db.config['enabled']=0
        with self.assertRaises(ContractError):self.capture()
        self.db.config['enabled']=1
        self.assertEqual(self.capture().progress,8)
        validate_warehouse(self.db,self.capture(),True);self.assertEqual(self.db.config['evolved_schema_version'],11)
    def test_source_v12_arrival_does_not_publish_v12(self):
        snapshot=self.capture();self.db.source['version']=12
        with self.assertRaises(ContractError):validate_warehouse(self.db,snapshot,True)
        self.assertEqual(self.db.config['evolved_schema_version'],0)
    def test_same_version_target_columns_change_blocks(self):
        snapshot=self.capture();self.db.source['target_columns_json'].append({'column_name':'extra'})
        with self.assertRaises(ContractError):validate_warehouse(self.db,snapshot,True)
    def test_late_history_blocks_progress(self):
        snapshot=self.capture();self.db.pending=True
        with self.assertRaises(ContractError):validate_warehouse(self.db,snapshot,True)
    def test_config_disable_during_remote_ddl_blocks_publish(self):
        snapshot=self.capture();self.db.config['enabled']=0
        with self.assertRaises(ContractError):validate_warehouse(self.db,snapshot,True)
    def test_config_updated_at_changed_blocks_old_attempt(self):
        snapshot=self.capture();self.db.config['updated_at']='new'
        with self.assertRaises(ContractError):validate_warehouse(self.db,snapshot,True)
    def test_target_database_or_pk_changes_rejected(self):
        self.db.config['business_db']='other'
        with self.assertRaises(ContractError):self.capture()
        self.db.config['business_db']='s';self.db.config['pk_columns']=['other']
        with self.assertRaises(ContractError):self.capture()
    def test_unsupported_mode_or_track_subset_rejected(self):
        self.entry['warehouse_mode']='chain'
        with self.assertRaises(ContractError):self.capture()
        self.entry['warehouse_mode']='cur';self.db.config['track_columns']=['id']
        with self.assertRaises(ContractError):self.capture()
    def test_missing_migration_or_progress_ahead_blocks(self):
        del self.db.config['evolved_schema_version']
        with self.assertRaises(ContractError):self.capture()
        self.db.config['evolved_schema_version']=12
        with self.assertRaises(ContractError):self.capture()
    def test_load_requires_own_convergence_at_completion(self):
        snapshot=self.capture()
        with self.assertRaises(ContractError):validate_warehouse(self.db,snapshot)
    def test_guarded_publish_failure_rolls_back(self):
        snapshot=self.capture();self.db.rowcount=0
        with self.assertRaises(ContractError):validate_warehouse(self.db,snapshot,True)
        self.assertEqual(self.db.config['evolved_schema_version'],0)
    def test_worker_wires_mode_capture_publish_and_load_recheck(self):
        import inspect
        # Static wiring follows the resource wrapper; behavioral tests exercise run.
        from overseas_cdc.worker import _run_with_s3
        code=inspect.getsource(_run_with_s3)
        self.assertIn('capture_warehouse(mysql, config, entry, row',code)
        self.assertIn('validate_warehouse(mysql, warehouse_snapshot, publish=True)',code)
        self.assertIn('validate_warehouse(mysql, warehouse_snapshot)',code)

    def test_wrong_physical_target_mapping_fails_before_ddl(self):
        self.entry['warehouse_business_db']='wrong'
        with self.assertRaises(ContractError):self.capture()
    def test_unconverged_source_blocks_mode(self):
        self.db.source['version']=12
        with self.assertRaises(ContractError):self.capture()
    def test_missing_config_row_or_source_fields_are_contract_errors(self):
        self.db.config={}
        with self.assertRaises(ContractError):self.capture()
        self.db.source={}
        with self.assertRaises(ContractError):self.capture()
    def test_config_key_identity_is_checked(self):
        self.db.config['table_mode']='chain'
        with self.assertRaises(ContractError):self.capture()
    def test_snapshot_nested_columns_are_independent_of_caller(self):
        snapshot=self.capture();self.db.source['evolved_columns_json'][0]['name']='changed'
        self.assertEqual(snapshot.source['evolved_columns_json'][0]['name'],'id')
    def test_progress_less_than_captured_value_fails(self):
        self.db.config['evolved_schema_version']=8;snapshot=self.capture()
        self.db.config['evolved_schema_version']=7
        with self.assertRaises(ContractError):validate_warehouse(self.db,snapshot,True)
