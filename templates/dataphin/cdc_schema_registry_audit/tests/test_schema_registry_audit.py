import importlib.util
import io
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

_PATH = Path(__file__).resolve().parents[1] / "cdc_schema_registry_audit_template.py"
_SPEC = importlib.util.spec_from_file_location("cdc_schema_registry_audit_template", _PATH)
audit = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = audit
_SPEC.loader.exec_module(audit)

REF = audit.TableRef("i001", "demo", "orders")
CFG = audit.EnvConfig(
    sr_host="sr", sr_port=9030, sr_user="root", sr_password="",
    sr_db="ingestion_cdc", mysql_host="mysql", mysql_port=3306,
    mysql_user="root", mysql_password="", mysql_db="lute_cdc_metadata",
)


class TypeNormalizationTest(unittest.TestCase):
    def test_starrocks_largeint_metadata_aliases(self):
        for raw in (
            "LARGEINT", "largeint(40)", " LargeInt ( 40 ) ",
            "bigint(20) unsigned", "BIGINT UNSIGNED",
            "  BiGiNt ( 20 )   UnSiGnEd  ", "bigint(20)\tunsigned\n",
        ):
            with self.subTest(raw=raw):
                self.assertEqual(audit.normalize_type_for_compare(raw), "LARGEINT")

    def test_signed_integer_display_widths(self):
        for raw, expected in (
            ("tinyint(4)", "TINYINT"), ("smallint(6)", "SMALLINT"),
            ("int(11)", "INT"), ("integer(11)", "INTEGER"),
            ("bigint(20)", "BIGINT"), ("bigint", "BIGINT"),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(audit.normalize_type_for_compare(raw), expected)

    def test_existing_string_and_boolean_aliases(self):
        for raw, expected in (
            ("STRING", "STRING"), ("varchar(65533)", "STRING"),
            ("bool", "BOOLEAN"), ("BOOLEAN", "BOOLEAN"),
            ("datetime", "DATETIME"), ("", ""),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(audit.normalize_type_for_compare(raw), expected)

    def test_other_unsigned_types_are_not_promoted(self):
        # The alias is specific to the confirmed StarRocks metadata display,
        # not a general MySQL unsigned-to-signed conversion.
        for raw, expected in (
            ("int(11) unsigned", "INT(11)UNSIGNED"),
            ("smallint(6) unsigned", "SMALLINT(6)UNSIGNED"),
            ("bigint(19) unsigned", "BIGINT(19)UNSIGNED"),
            ("bigint(20) unsigned zerofill", "BIGINT(20)UNSIGNEDZEROFILL"),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(audit.normalize_type_for_compare(raw), expected)

    def test_decimal_precision_and_varchar_length_are_preserved(self):
        for raw, expected in (
            ("decimal(20, 4)", "DECIMAL(20,4)"),
            ("decimal(20, 6)", "DECIMAL(20,6)"),
            ("varchar(64)", "VARCHAR(64)"),
            ("varchar(128)", "VARCHAR(128)"),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(audit.normalize_type_for_compare(raw), expected)



class OdsColumnMetadataTest(unittest.TestCase):
    def test_bare_decimal_recovers_only_explicit_numeric_metadata(self):
        for precision, scale, expected in ((8, 4, "DECIMAL(8,4)"), ("38", "18", "DECIMAL(38,18)"),
                                           (None, 4, "decimal"), (8, None, "decimal"),
                                           (0, 0, "decimal"), (8, 9, "decimal"), ("bad", 1, "decimal")):
            with self.subTest(precision=precision, scale=scale):
                row = dict(COLUMN_TYPE="decimal", NUMERIC_PRECISION=precision, NUMERIC_SCALE=scale)
                self.assertEqual(audit._ods_type_from_metadata(row), expected)

    def test_complete_type_is_never_overwritten_by_numeric_metadata(self):
        for raw in ("DECIMAL(20,4)", "bigint(20) unsigned", "tinyint(1)", "varchar(64)"):
            with self.subTest(raw=raw):
                self.assertEqual(audit._ods_type_from_metadata(dict(column_type=raw,
                    numeric_precision=38, numeric_scale=18)), raw)


class SuccessfulSnapshotAuditTest(unittest.TestCase):
    def success(self, typ="BIGINT", comment="key"):
        return dict(evolved_version=2, evolved_table_comment="orders", business_db="biz",
                    target_columns_json=[dict(column_name="id", target_type=typ, source_type=typ,
                                              column_comment=comment)])

    def rows(self, typ="bigint(20)", comment="key", **extra):
        return [dict(column_name="id", column_type=typ, column_comment=comment, **extra)]

    def check(self, rows=None, success=None, mode=None, table_rows=None):
        from unittest.mock import Mock
        sr = Mock()
        sr.fetchall.side_effect = [self.rows() if rows is None else rows,
                                   [{"table_comment": "orders"}] if table_rows is None else table_rows]
        audit.audit_physical_success(sr, "biz", REF.ods_table(), success or self.success(), mode)
        self.assertTrue(all("information_schema" in c.args[0] for c in sr.fetchall.call_args_list))
        sr.execute.assert_not_called()
        return sr

    def test_signed_integer_display_width_is_accepted(self):
        self.check()

    def test_largeint_confirmed_unsigned_metadata_alias_is_accepted(self):
        for raw in ("largeint(40)", "bigint(20) unsigned", "BIGINT UNSIGNED"):
            with self.subTest(raw=raw):
                self.check(self.rows(raw), self.success("LARGEINT"))

    def test_decimal_precision_is_reconstructed_before_compare(self):
        self.check(self.rows("decimal", numeric_precision=8, numeric_scale=4), self.success("DECIMAL(8,4)"))

    def test_precision_length_and_integer_semantic_changes_fail(self):
        for expected, actual in (("DECIMAL(8,4)", "DECIMAL(8,5)"), ("VARCHAR(64)", "VARCHAR(128)"),
                                 ("BOOLEAN", "tinyint(1)"), ("BIGINT", "bigint(20) unsigned"),
                                 ("LARGEINT", "bigint(20)"), ("DECIMAL(8,4)", "DECIMAL")):
            with self.subTest(expected=expected, actual=actual), self.assertRaises(ValueError):
                self.check(self.rows(actual), self.success(expected))

    def test_missing_extra_and_duplicate_business_columns_fail(self):
        for rows in ([], self.rows()+[dict(column_name="extra",column_type="INT",column_comment="")],
                     self.rows()+self.rows()):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                self.check(rows)

    def test_column_comment_mismatch_or_missing_fails(self):
        for comment in ("wrong", None):
            with self.subTest(comment=comment), self.assertRaises(ValueError):
                self.check(self.rows(comment=comment))

    def test_missing_or_mismatched_table_comment_fails(self):
        for rows in ([], [{"table_comment": "wrong"}], [{"table_comment": "orders"}]*2):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                self.check(table_rows=rows)

    def test_confirmed_empty_column_comment_is_not_unknown(self):
        self.check(self.rows(comment=""), self.success(comment=""))

    def test_all_six_modes_ignore_only_technical_columns(self):
        for mode in ("hi", "hf", "di", "df", "cur", "chain"):
            with self.subTest(mode=mode):
                rows = self.rows()+[dict(column_name=n, column_type="DATETIME",column_comment="")
                    for n in ("dh", "ds", "eff_start_ts", "eff_end_ts", "is_current", "__cdc_seq", "__etl_ts")]
                self.check(rows, mode=mode)

    def test_binlog_does_not_ignore_warehouse_business_names(self):
        with self.assertRaises(ValueError):
            self.check(self.rows()+[dict(column_name="ds",column_type="INT",column_comment="")])

    def test_main_checks_binlog_and_two_databases_for_each_mode_read_only(self):
        from unittest.mock import Mock
        sr = Mock()
        runtime = audit.schema_metadata_runtime
        modes = ["hi", "hf", "di", "df", "cur", "chain"]
        def transaction(_cfg, operation):
            cur = Mock()
            cur.fetchall.return_value = [{"table_mode": m} for m in modes]
            result = operation(cur)
            self.assertIn("cdc_dwd_table", cur.execute.call_args.args[0])
            return result
        with (patch.object(audit.EnvConfig,"from_env",return_value=CFG),
              patch.object(audit,"StarRocksClient",return_value=sr),
              patch.object(audit,"load_enabled_tables",return_value=[REF]),
              patch.object(runtime,"load_success",return_value=self.success()),
              patch.object(runtime,"transaction",side_effect=transaction),
              patch.object(audit,"audit_physical_success") as verify,
              redirect_stdout(io.StringIO())):
            self.assertEqual(audit.main(),0)
        self.assertEqual(verify.call_count,13)
        self.assertEqual([c.args[1] for c in verify.call_args_list], [CFG.sr_db]+["biz","biz_dev"]*6)
        sr.execute.assert_not_called()
        sr.close.assert_called_once()

    def test_failed_mode_does_not_skip_other_modes_or_emit_repair_sql(self):
        from unittest.mock import Mock
        sr = Mock()
        runtime = audit.schema_metadata_runtime
        with (patch.object(audit.EnvConfig,"from_env",return_value=CFG),
              patch.object(audit,"StarRocksClient",return_value=sr),
              patch.object(audit,"load_enabled_tables",return_value=[REF]),
              patch.object(runtime,"load_success",side_effect=[ValueError("pending"),ValueError("pending"),self.success()]),
              patch.object(runtime,"transaction",return_value=["hi","hf"]),
              patch.object(audit,"audit_physical_success") as verify,
              redirect_stdout(io.StringIO()) as output):
            self.assertEqual(audit.main(),2)
        self.assertEqual(verify.call_count,2)
        self.assertNotIn("INSERT INTO",output.getvalue())
        self.assertNotIn("REPAIR SQL",output.getvalue())
        sr.execute.assert_not_called()


if __name__ == "__main__":
    unittest.main()
