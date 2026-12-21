from copy import deepcopy
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from overseas_cdc.contracts import ContractError
from overseas_cdc.schema_evolve import Snapshot,publish
from test_overseas_cdc import source,COLUMNS,FakeMysql


class SchemaPublishPreflightTest(unittest.TestCase):
    """Actual publish algorithm with synthetic transaction; NOT physical proof."""
    def assert_pre_io_refused(self,columns=None,snapshot=None,overrides=None):
        db=FakeMysql()
        with self.assertRaises(ContractError):
            publish(db,snapshot or Snapshot(source(),()),columns if columns is not None else deepcopy(COLUMNS),**(dict(overrides=overrides) if overrides is not None else {}))
        self.assertEqual(db.calls,[])
        self.assertFalse(db.committed)

    def test_wrong_valid_type_cannot_publish_fixed_version(self):
        self.assert_pre_io_refused([dict(COLUMNS[0],target_type='DOUBLE'),COLUMNS[1]])
    def test_wrong_column_comment_cannot_publish_fixed_version(self):
        self.assert_pre_io_refused([dict(COLUMNS[0],column_comment='foreign'),COLUMNS[1]])
    def test_missing_comment_is_not_complete_verification(self):
        columns=deepcopy(COLUMNS);del columns[0]['column_comment'];self.assert_pre_io_refused(columns)
    def test_malformed_verified_container_is_contract_failure(self):
        for columns in [[],{},'text',[None],[{}]]:
            with self.subTest(columns=columns):self.assert_pre_io_refused(columns)
    def test_type_must_be_explicit_text_not_implicit_coercion(self):
        for typ in [None,True,123,{},[]]:
            with self.subTest(typ=typ):self.assert_pre_io_refused([dict(COLUMNS[0],target_type=typ),COLUMNS[1]])
    def test_comment_must_be_explicit_text_or_null(self):
        for comment in [True,123,{},[]]:
            with self.subTest(comment=comment):self.assert_pre_io_refused([dict(COLUMNS[0],column_comment=comment),COLUMNS[1]])
    def test_duplicate_case_alias_or_foreign_names_refused(self):
        for columns in [COLUMNS+[COLUMNS[0]],COLUMNS+[dict(COLUMNS[0],column_name='ID')],
                        [dict(COLUMNS[0],column_name='__reserved'),COLUMNS[1]],
                        [dict(COLUMNS[0],column_name='other'),COLUMNS[1]]]:
            with self.subTest(columns=columns):self.assert_pre_io_refused(columns)
    def test_snapshot_must_be_typed(self):
        self.assert_pre_io_refused(snapshot=dict(source=source(),history=[]))
    def test_invalid_snapshot_comment_refused_before_transaction(self):
        row=source();row['table_comment']=12;self.assert_pre_io_refused(snapshot=Snapshot(row,()))
    def test_fixed_snapshot_semantic_type_conflict_cannot_publish(self):
        row=source();row['evolved_columns_json']=[dict(row['columns_json'][0],typeName='INT',typeExpression='INT')]
        self.assert_pre_io_refused(snapshot=Snapshot(row,()))
    def test_invalid_captured_history_ids_refused_before_transaction(self):
        for ids in [[True],[0],['7'],[7,7]]:
            snapshot=Snapshot(source(),tuple(dict(source(),id=i) for i in ids))
            with self.subTest(ids=ids):self.assert_pre_io_refused(snapshot=snapshot)
    def test_ahead_history_cannot_be_published_as_covered(self):
        self.assert_pre_io_refused(snapshot=Snapshot(source(),(dict(source(),id=7,source_pos=31),)))
    def test_current_versions_must_be_exact_bounded_integers(self):
        for current in [dict(version=True,evolved_version=0),dict(version=12.,evolved_version=10),
                        dict(version='12',evolved_version=10),dict(version=12,evolved_version=True),
                        dict(version=12,evolved_version=-1),dict(version=12,evolved_version=13),{}]:
            db=FakeMysql();db.current=current
            with self.subTest(current=current),self.assertRaises(ContractError):publish(db,Snapshot(source(),()),COLUMNS)
            self.assertFalse(db.committed);self.assertTrue(db.rolled_back)
            self.assertFalse(any(sql.startswith('UPDATE') for sql,_ in db.calls))
    def test_transaction_callback_cannot_mutate_verified_or_fixed_snapshot(self):
        snapshot=Snapshot(source(),());columns=deepcopy(COLUMNS)
        class MutatingDb(FakeMysql):
            def begin(self):
                snapshot.source['table_comment']='changed';snapshot.source['version']=99
                columns[0]['target_type']='DOUBLE';columns[0]['column_comment']='changed'
        db=MutatingDb();publish(db,snapshot,columns)
        params=next(p for sql,p in db.calls if sql.startswith('UPDATE cdc_schema_latest'))
        self.assertEqual(params[:2],(11,'fixed A'))
        self.assertEqual(__import__('json').loads(params[4]),COLUMNS)
    def test_valid_reordered_columns_preserve_physical_order(self):
        db=FakeMysql();columns=list(reversed(deepcopy(COLUMNS)));publish(db,Snapshot(source(),()),columns)
        params=next(p for sql,p in db.calls if sql.startswith('UPDATE cdc_schema_latest'))
        self.assertEqual(__import__('json').loads(params[4]),columns);self.assertTrue(db.committed)
    def test_valid_current_v12_only_publishes_fixed_v11_and_explicit_c(self):
        db=FakeMysql();publish(db,Snapshot(source(),(dict(source(),id=7),)),COLUMNS)
        update=next(p for sql,p in db.calls if sql.startswith('UPDATE cdc_schema_latest'))
        self.assertEqual(update[0],11)
        history=next(p for sql,p in db.calls if sql.startswith('UPDATE cdc_schema_history'))
        self.assertEqual(history[2],7);self.assertTrue(db.committed)
    def test_valid_reviewed_override_not_silently_recomputed(self):
        row=source();row['columns_json'][1].update(typeName='TIMESTAMP',typeExpression='TIMESTAMP')
        columns=deepcopy(COLUMNS);columns[1].update(target_type='TIMESTAMP_NTZ',source_type='TIMESTAMP')
        row['target_columns_json']=deepcopy(columns)
        db=FakeMysql();publish(db,Snapshot(row,()),columns,overrides={'value':'TIMESTAMP_NTZ'})
        self.assertTrue(db.committed)
    def test_same_version_noop_refresh_and_rollback_contract_preserved(self):
        db=FakeMysql(evolved=11);db.rowcount=0;publish(db,Snapshot(source(),()),COLUMNS);self.assertTrue(db.committed)
        db=FakeMysql(fail_history=True)
        with self.assertRaises(RuntimeError):publish(db,Snapshot(source(),(dict(source(),id=7),)),COLUMNS)
        self.assertTrue(db.rolled_back);self.assertFalse(db.committed)

    def test_retained_removed_column_type_and_comment_still_must_match(self):
        row=source();row['columns_json']=row['columns_json'][:1]
        self.assert_pre_io_refused([COLUMNS[0],dict(COLUMNS[1],target_type='DOUBLE')],Snapshot(row,()))
        db=FakeMysql();publish(db,Snapshot(row,()),COLUMNS);self.assertTrue(db.committed)
    def test_transient_history_column_must_be_verified(self):
        event=dict(source(),id=7,columns_json=[*source()['columns_json'],dict(name='transient',typeName='BIGINT',typeExpression='BIGINT',comment='old')])
        snapshot=Snapshot(source(),(event,))
        self.assert_pre_io_refused(COLUMNS,snapshot)
        column=dict(column_name='transient',target_type='BIGINT',source_type='BIGINT',column_comment='old')
        self.assert_pre_io_refused([*COLUMNS,dict(column,column_comment='wrong')],snapshot)
        db=FakeMysql();db.history={7:event};publish(db,snapshot,[*COLUMNS,column]);self.assertTrue(db.committed)
    def test_same_version_refresh_cannot_replace_valid_types(self):
        db=FakeMysql(evolved=11)
        with self.assertRaises(ContractError):publish(db,Snapshot(source(),()),[dict(COLUMNS[0],target_type='DOUBLE'),COLUMNS[1]])
        self.assertEqual(db.calls,[])
    def test_invalid_override_mapping_fails_before_transaction(self):
        for overrides in [[],True,{'value':True},{'bad name':'STRING'},{'value':'STRING; DROP TABLE x'}]:
            with self.subTest(overrides=overrides):self.assert_pre_io_refused(overrides=overrides)
    def test_null_comment_normalization_preserves_input_and_result(self):
        row=source();row['table_comment']=None;columns=deepcopy(COLUMNS)
        for col in columns:col['column_comment']=None
        db=FakeMysql();publish(db,Snapshot(row,()),columns)
        params=next(p for sql,p in db.calls if sql.startswith('UPDATE cdc_schema_latest'))
        self.assertEqual(params[1],'');self.assertEqual(__import__('json').loads(params[4]),COLUMNS)
        self.assertTrue(all(c['column_comment'] is None for c in columns))
    def test_callback_mutation_of_history_ids_cannot_broaden_publication(self):
        snapshot=Snapshot(source(),(dict(source(),id=7),))
        class MutatingDb(FakeMysql):
            def begin(self):snapshot.history[0]['id']=99;snapshot.source['primary_keys']=['value']
        db=MutatingDb();publish(db,snapshot,COLUMNS)
        history=next(p for sql,p in db.calls if sql.startswith('UPDATE cdc_schema_history'))
        latest=next(p for sql,p in db.calls if sql.startswith('UPDATE cdc_schema_latest'))
        self.assertEqual(history[2],7);self.assertEqual(__import__('json').loads(latest[2]),['id'])

if __name__=='__main__':unittest.main()
