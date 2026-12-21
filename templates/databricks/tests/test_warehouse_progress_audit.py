"""Progress audit regression: SQL-shape + synthetic ON UPDATE, not live MySQL.

The existing domestic DDL has automatic updated_at; progress is not a config edit.
This fixture deliberately models that effect absent from the old FakeDb.
"""
from copy import deepcopy
from pathlib import Path
import re
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_evolve import Snapshot
from overseas_cdc.warehouse_progress import (capture_warehouse,validate_warehouse,
    capture_warehouse_fixed,publish_warehouse_fixed)
from test_warehouse_fixed_evolution import FixedDb,fixed_source
from test_overseas_cdc import COLUMNS


class AutomaticAuditDb(FixedDb):
    def execute(self,sql,params):
        super().execute(sql,params)
        if sql.startswith('UPDATE cdc_dwd_table SET '):
            # Synthetic MySQL ON UPDATE behavior only; no server/lock evidence.
            if not re.search(r'\bupdated_at\s*=\s*updated_at\b',sql,re.I):
                self.config['updated_at']='automatic-progress-timestamp'
            self.config['last_evolved_at']='progress-timestamp'


class WarehouseProgressAuditTest(unittest.TestCase):
    def scenario(self,fixed):
        db=AutomaticAuditDb();config={'instance':'a','database':'b'}
        entry={'source_table':'t','warehouse_mode':'cur','warehouse_business_db':'s','dwd_table':'c.s.t'}
        if fixed:
            captured=capture_warehouse_fixed(db,config,entry,Snapshot(fixed_source(),()))
            db.publish_source()
            publish=lambda:publish_warehouse_fixed(db,captured,deepcopy(COLUMNS),deepcopy(COLUMNS))
        else:
            db.publish_source()
            captured=capture_warehouse(db,config,entry,db.source)
            publish=lambda:validate_warehouse(db,captured,True)
        return db,captured,publish

    def test_fixed_progress_preserves_configuration_updated_at(self):
        db,_,publish=self.scenario(True)
        self.assertEqual(publish(),11)
        self.assertEqual(db.config['updated_at'],'fixed')
        self.assertEqual(db.config['last_evolved_at'],'progress-timestamp')

    def test_legacy_progress_preserves_configuration_updated_at(self):
        db,_,publish=self.scenario(False)
        self.assertEqual(publish(),11)
        self.assertEqual(db.config['updated_at'],'fixed')
        self.assertEqual(db.config['last_evolved_at'],'progress-timestamp')

    def test_fixed_frozen_retry_after_success_is_read_only(self):
        db,_,publish=self.scenario(True)
        self.assertEqual(publish(),11);updates=deepcopy(db.updates)
        audit=deepcopy(db.config)
        self.assertEqual(publish(),11)
        self.assertEqual(db.updates,updates);self.assertEqual(db.config,audit)

    def test_legacy_frozen_retry_after_success_is_read_only(self):
        db,_,publish=self.scenario(False)
        self.assertEqual(publish(),11);updates=deepcopy(db.updates)
        audit=deepcopy(db.config)
        self.assertEqual(publish(),11)
        self.assertEqual(db.updates,updates);self.assertEqual(db.config,audit)

    def test_fixed_generated_update_explicitly_preserves_updated_at(self):
        db,_,publish=self.scenario(True);publish()
        sql,params=db.updates[-1]
        self.assertRegex(sql,r'\bupdated_at\s*=\s*updated_at\b')
        self.assertIn('last_evolved_at=UTC_TIMESTAMP(3)',sql)
        self.assertEqual(params,(11,1,0))

    def test_legacy_generated_update_explicitly_preserves_updated_at(self):
        db,_,publish=self.scenario(False);publish()
        sql,params=db.updates[-1]
        self.assertRegex(sql,r'\bupdated_at\s*=\s*updated_at\b')
        self.assertIn('last_evolved_at=UTC_TIMESTAMP(3)',sql)
        self.assertEqual(params,(11,1,0))

    def test_real_config_timestamp_change_still_refuses_both_paths(self):
        for fixed in (True,False):
            with self.subTest(fixed=fixed):
                db,_,publish=self.scenario(fixed);db.config['updated_at']='operator-edit'
                with self.assertRaises(ContractError):publish()
                self.assertEqual(db.updates,[]);self.assertEqual(db.config['evolved_schema_version'],0)

    def test_config_edit_after_success_still_refuses_frozen_retry(self):
        for fixed in (True,False):
            with self.subTest(fixed=fixed):
                db,_,publish=self.scenario(fixed);publish();updates=deepcopy(db.updates)
                db.config['updated_at']='operator-edit'
                with self.assertRaises(ContractError):publish()
                self.assertEqual(db.updates,updates);self.assertEqual(db.config['evolved_schema_version'],11)

    def test_failed_progress_update_rolls_back_all_audit_fields(self):
        for fixed in (True,False):
            with self.subTest(fixed=fixed):
                db,_,publish=self.scenario(fixed);before=deepcopy(db.config);db.rowcount=0
                with self.assertRaises(ContractError):publish()
                self.assertEqual(db.config,before);self.assertEqual(db.source['evolved_version'],11)
                db.rowcount=1;self.assertEqual(publish(),11)
                self.assertEqual(db.config['updated_at'],before['updated_at'])

    def test_same_version_noop_does_not_refresh_progress_audit(self):
        for fixed in (True,False):
            with self.subTest(fixed=fixed):
                db,_,_=self.scenario(fixed);db.config.update(evolved_schema_version=11,last_evolved_at='prior-success')
                config={'instance':'a','database':'b'}
                entry={'source_table':'t','warehouse_mode':'cur','warehouse_business_db':'s','dwd_table':'c.s.t'}
                if fixed:
                    captured=capture_warehouse_fixed(db,config,entry,Snapshot(fixed_source(),()))
                    result=publish_warehouse_fixed(db,captured,deepcopy(COLUMNS),deepcopy(COLUMNS))
                else:
                    captured=capture_warehouse(db,config,entry,db.source)
                    result=validate_warehouse(db,captured,True)
                self.assertEqual(result,11);self.assertEqual(db.updates,[])
                self.assertEqual(db.config['last_evolved_at'],'prior-success')
                self.assertEqual(db.config['updated_at'],'fixed')


if __name__=='__main__':unittest.main()
