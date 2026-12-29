"""Synthetic deployment and five-template configurations; no real endpoints or secrets."""
from copy import deepcopy

from starhub_runtime.contracts import digest

PAIRS = (("cdc", "schema_load", "cdc_schema_load"), ("cdc", "binlog_load", "cdc_binlog_load"),
         ("cdc", "ods_load", "cdc_ods_load"), ("jdbc", "ods_load", "jdbc_ods_load"),
         ("api", "ods_load", "collect_ods_load"))


def settings(name):
    return {"git_source": {"git_commit": "a" * 40}, "tasks": [{"task_key": name,
        "notebook_task": {"notebook_path": "templates/databricks/starhub_job", "source": "GIT",
            "base_parameters": {"starhub_parent_run_id": "{{job.run_id}}", "starhub_task_run_id": "{{task.run_id}}",
                                "starhub_job_id": "{{job.id}}"}}}]}


def deployment():
    return {"version": 1, "environment": "dev", "datacenter": "sg", "aws_region": "ap-southeast-1",
            "execution_bucket": "starhub-execution-test", "execution_prefix": "starhub/execution/dev/",
            "aws_connection_id": "starhub_aws", "databricks_connection_id": "starhub_databricks",
            "databricks_host": "https://workspace.invalid", "metastore_id": "12345678-1234-1234-1234-123456789abc",
            "receipt_key_arn": "arn:aws:kms:ap-southeast-1:123456789012:key/test-key",
            "catalog": "starhub", "schema": "ods", "timeout_seconds": 10,
            "landings": {"landing": {"bucket": "landing-test", "prefix": "starhub/data_integration/", "producers": ["test-producer"]}},
            "jdbc_sources": {"source": {"database": "sales", "timezone": "Asia/Singapore", "url": "jdbc:mysql://source.invalid:9030/sales?useSSL=true&requireSSL=true&verifyServerCertificate=true",
                "user_secret": {"scope": "starhub", "key": "jdbc_user"}, "password_secret": {"scope": "starhub", "key": "jdbc_password"}}},
            "cdc_sources": {"source": {"databases": ["sales"], "source_epoch": 1, "binlog_prefix": "mysql-bin.",
                "baseline_hour": "2026122900", "metadata": {"host": "metadata.invalid", "database": "starhub", "ssl_ca": "/approved/ca.pem",
                    "user_secret": {"scope": "starhub", "key": "metadata_user"}, "password_secret": {"scope": "starhub", "key": "metadata_password"}}}},
            "jobs": {name: {"job_id": i + 1, "task_key": name, "git_commit": "a" * 40, "settings_sha256": digest(settings(name))}
                     for i, (_, _, name) in enumerate(PAIRS)}}


def configs():
    result = []
    for ingest, run, name in PAIRS:
        source = {"source_ref": "source", "instance": "source", "schema": "sales", "table": "orders",
                  "landing_path": "starhub/data_integration/" + ("schema/" if run == "schema_load" else "data/"),
                  "landing": {"bucket": "landing-test"}, "binlog_ods_table": "ods_orders_hi",
                  "registered_schema": [{"name": "id", "type": "BIGINT", "nullable": False}], "schema_version": 1,
                  "extract": {"mode": "table", "schema": "sales", "source_table": "orders"}}
        result.append({"config_version": 1, "publish_version": 2, "dag_id": name, "job_id": name,
            "ingest_type": ingest, "run_kind": run, "template_name": name, "template_version": "v1", "enabled": True,
            "schedule": {"cron": "5 * * * *", "timezone": "Asia/Singapore", "frequency": "hourly", "run_at": "05"},
            "retry": {"retries": 2, "retry_delay_sec": 60}, "source": source,
            "target": {"catalog": "starhub", "schema": "ods", "ods_table": "ods_orders_hi" if run == "binlog_load" else name,
                       "warehouse_mode": "cur", "pk_columns": ["id"]},
            "runtime": {"owner": "starhub", "tags": ["starhub", "starhub_publish_version:2"], "catchup": False,
                        "max_active_runs": 1, "pool": "starhub_default"},
            "extras": {"environment": "dev", "datacenter": "sg", "s3_source": "landing"}})
    return deepcopy(result)
