"""Actual Spark 3.5.3 execution of StarHub CDC projections and six warehouse modes.

Uses in-memory SQL fixtures. This does not certify Databricks/UC/Delta/S3 deployment.
"""
import argparse
from pathlib import Path
import json
import os
import sys
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dependency-dir", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.dependency_dir:
        sys.path.insert(0, str(args.dependency_dir.resolve()))
    from pyspark.sql import SparkSession
    from starhub_runtime.sql import warehouse_query
    from starhub_runtime.cdc_core.loading_sql import parquet_select, event_validation_queries, warehouse_lifecycle_query
    from starhub_runtime.cdc_core.contracts import table
    root = Path(__file__).resolve().parents[2]
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    with tempfile.TemporaryDirectory(prefix="starhub-spark-", dir=root) as scratch:
        (Path(scratch) / "warehouse").mkdir()
        spark = (SparkSession.builder.master("local[2]").appName("starhub-offline-validation")
            .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
            .config("spark.sql.shuffle.partitions", "2").config("spark.local.dir", scratch)
            .config("spark.sql.warehouse.dir", str(Path(scratch) / "warehouse"))
            .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            assert spark.version == "3.5.3", spark.version
            columns = [{"column_name": "id", "target_type": "BIGINT", "column_comment": ""},
                       {"column_name": "value", "target_type": "STRING", "column_comment": ""}]
            # Values cover UPDATE-to-NULL, field absence carry, DELETE and later CREATE.
            events = spark.sql("""SELECT id,value,__landing_hour,cast(1 as bigint) __landing_revision,
                cast(1 as bigint) __source_epoch,cast(1 as bigint) __source_file_number,
                cast(pos as bigint) __source_pos,cast(0 as bigint) __source_row,op __cdc_op,
                cast(pos as bigint) __cdc_ts_ms,cast(pos as string) __payload_hash,
                'fixture.parquet' __input_file,present __present_columns
                FROM VALUES
                  (cast(1 as bigint),'initial','2026122900',1,'c',array('id','value')),
                  (cast(1 as bigint),cast(null as string),'2026122901',2,'u',array('id','value')),
                  (cast(1 as bigint),cast(null as string),'2026122902',3,'u',array('id')),
                  (cast(1 as bigint),cast(null as string),'2026122903',4,'d',array('id')),
                  (cast(1 as bigint),'reborn','2026122904',5,'c',array('id','value')),
                  (cast(1 as bigint),'future','2026123000',6,'u',array('id','value')),
                  (cast(2 as bigint),'second','2026122900',7,'r',array('id','value'))
                AS fixture(id,value,__landing_hour,pos,op,present)""")
            events.createOrReplaceTempView("starhub_events")
            fqn = "starhub.ods.binlog"
            reference = "starhub_events"
            results = []
            for mode in ("cur", "chain", "hi", "di", "hf", "df"):
                query, predicate, extensions = warehouse_query(fqn, columns, ["id"], mode=mode,
                    baseline="2026122900", hour="2026122923", timezone="UTC")
                data = spark.sql(query.replace(table(fqn), reference)).collect()
                if mode == "chain":
                    first = sorted([r.asDict() for r in data if r["id"] == 1], key=lambda r:r["__source_pos"])
                    assert [r["value"] for r in first] == ["initial", None, None, "reborn"], first
                    assert [r["__is_deleted"] for r in first] == [False, False, True, False], first
                    assert first[-1]["__valid_to"] is None
                elif mode == "hi":
                    assert not data  # No keys changed in the final responsibility hour.
                else:
                    assert {r["id"]: r["value"] for r in data} == {1: "reborn", 2: "second"}
                assert all(r["value"] != "future" for r in data)
                results.append({"case": "warehouse_" + mode, "status": "PASS", "rows": len(data)})
            for hour, value, deleted in (("2026122901", None, False), ("2026122902", None, False), ("2026122903", None, True)):
                query, _, _ = warehouse_query(fqn, columns, ["id"], mode="cur", baseline="2026122900", hour=hour, timezone="UTC")
                row = next(r for r in spark.sql(query.replace(table(fqn), reference)).collect() if r["id"] == 1)
                assert row["value"] == value and row["__is_deleted"] is deleted
            results.append({"case": "null_absence_tombstone_and_recreation", "status": "PASS"})
            history = "SELECT * FROM " + reference + " WHERE __landing_hour<='2026122923'"
            for query in (*event_validation_queries(history, ["id"]), warehouse_lifecycle_query(history, ["id"])):
                assert spark.sql(query).limit(1).count() == 0
            invalid = history.replace("__landing_hour<=", "__cdc_op='u' AND __landing_hour<=")
            assert spark.sql(warehouse_lifecycle_query(invalid, ["id"])).limit(1).count() == 1
            results.append({"case": "event_quality_and_missing_baseline_failure", "status": "PASS"})
            raw = spark.sql("""SELECT 'u' op,named_struct('id',cast(1 as bigint),'value','before') before,
                named_struct('id',cast(1 as bigint),'value',cast(null as string)) after,
                named_struct('name','source','db','sales','table','orders','file','mysql-bin.000001',
                             'pos',cast(9 as bigint),'ts_ms',cast(100 as bigint),'row',cast(0 as bigint)) source""")
            raw.createOrReplaceTempView("starhub_raw")
            uri = "s3://execution-test/immutable.parquet"
            query = parquet_select(uri, raw.schema.jsonValue(), columns, "2026122901", 1,
                {"source_epoch": 1, "source_binlog_prefix": "mysql-bin.", "expected_source_name": "source",
                 "expected_database": "sales", "expected_table": "orders", "homogeneous_event_schema_confirmed": True})
            # Apache Spark executes the projection; Databricks' read_files TVF is
            # replaced only as an input relation by the identical typed fixture.
            query = query.split("\nFROM read_files(", 1)[0] + "\nFROM starhub_raw AS p"
            row = spark.sql(query).first()
            assert row["value"] is None and row["__cdc_op"] == "u"
            results.append({"case": "actual_typed_cdc_projection_preserves_null", "status": "PASS"})
            result = {"scope": "REAL_SPARK_SQL_NOT_DATABRICKS_DELTA_PUBLICATION", "spark_version": spark.version, "cases": results}
            if args.output:
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
            print(json.dumps(result, indent=2))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
