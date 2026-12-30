# Databricks notebook source
"""Fixed Git notebook task. Job settings pin this file, Git commit and parameter defaults."""
from pathlib import Path
import json
import os
import sys


def main(spark, dbutils):
    if "__file__" in globals():
        root = Path(__file__).resolve().parents[2]
    else:
        # Databricks notebooks use their Git folder as cwd and do not define __file__.
        root = next((p for p in (Path.cwd(), *Path.cwd().parents)
                     if (p / "templates/airflow/starhub_runtime/remote.py").is_file()), None)
        if root is None:
            raise RuntimeError("pinned Git notebook repository is not available")
    sys.path.insert(0, str(root / "templates" / "airflow"))
    from databricks.sdk import WorkspaceClient
    import boto3
    import pymysql
    from starhub_runtime.contracts import RuntimeFailure, digest, validate_deployment, workspace_host
    from starhub_runtime.execution import Storage
    from starhub_runtime.remote import RemoteRunner

    # Set by the reviewed Job/compute deployment, never a run-now parameter.
    spec = validate_deployment(json.loads(Path(os.environ["STARHUB_DEPLOYMENT_FILE"]).read_text(encoding="utf-8")))
    s3, kms = (boto3.client(name, region_name=spec["aws_region"]) for name in ("s3", "kms"))
    storage = Storage(s3, spec["execution_bucket"], spec["execution_prefix"])
    workspace = WorkspaceClient()
    if workspace_host(workspace.config.host) != workspace_host(spec["databricks_host"]):
        raise RuntimeFailure("remote Databricks workspace host drift")
    if workspace.metastores.current().metastore_id != spec["metastore_id"]:
        raise RuntimeFailure("remote Unity Catalog metastore drift")
    class Jobs:
        def call(self, method, path, **kwargs):
            return workspace.api_client.do(method, "/api/2.1/jobs/" + path, query=kwargs if method == "GET" else None,
                                           body=kwargs if method != "GET" else None)
    def secret(reference):
        return dbutils.secrets.get(scope=reference["scope"], key=reference["key"])
    def metadata(binding):
        return pymysql.connect(host=binding["host"], port=binding.get("port", 3306), database=binding["database"],
            user=secret(binding["user_secret"]), password=secret(binding["password_secret"]),
            ssl_ca=binding["ssl_ca"], ssl_verify_cert=True, ssl_verify_identity=True,
            connect_timeout=10, read_timeout=60, write_timeout=60, charset="utf8mb4",
            cursorclass=pymysql.cursors.DictCursor)
    from urllib.parse import urlsplit
    uri = urlsplit(dbutils.widgets.get("starhub_request_uri"))
    if uri.scheme != "s3" or uri.netloc != storage.bucket or not uri.path[1:].startswith(storage.root + "runs/") or not uri.path.endswith("/request.json"):
        raise ValueError("request URI outside trusted execution prefix")
    raw, _ = storage.read(uri.netloc, uri.path[1:])
    request = json.loads(raw)
    if digest(request) != dbutils.widgets.get("starhub_binding_sha256"):
        raise ValueError("request binding digest mismatch")
    runner = RemoteRunner(spec=spec, storage=storage, jobs=Jobs(), kms=kms, spark=spark,
                          secret=secret, metadata_connection=metadata)
    result = runner.run(request, run_id=int(dbutils.widgets.get("starhub_parent_run_id")),
                        task_run_id=int(dbutils.widgets.get("starhub_task_run_id")),
                        job_id=int(dbutils.widgets.get("starhub_job_id")))
    dbutils.notebook.exit(json.dumps(result, sort_keys=True, separators=(",", ":")))


if __name__ == "__main__":
    main(spark, dbutils)
