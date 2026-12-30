# StarHub JSON Factory and built-in runtime

The bundle implements five templates: `cdc_schema_load`, `cdc_binlog_load`, `cdc_ods_load`, `jdbc_ods_load`, and `collect_ods_load`. It includes concrete Databricks execution handlers and a reviewed code publication/rollback tool. Deployment and real vendor acceptance have not been performed.

The separate overseas CDC `cloud_runtime` candidate remains **UNWIRED / NOT_ACCEPTED**. StarHub reuses four unchanged pure CDC helpers without importing or enabling that boundary.

## Parsing and execution

Factory reads synchronized local `configs/<env>/current/*.json` only. DAG parsing performs no Manager, MySQL or S3 calls. DAGs start paused and carry the exact Manager publish version, timezone, retries, catchup=False and max_active_runs=1. Immutable configuration survives real Airflow serialization; JDBC window macros are resolved only by the runtime. Disabled configuration refuses task execution.

CDC di/df warehouse DAGs run daily and require signed successful publications for all 24 binlog hours, including empty hours; failed/missing hours or an unfinished source block the daily run. Incremental JDBC windows use natural business periods independently of cron delay; full extraction adds no automatic time predicate. Completed retries return verified historical results without moving publication pointers or taking a newer lease. Unverifiable completion raises an explicit recovery error.

Ordinary monthly schedules accept days 1–27. `month_day_mode=from_end` selects the Nth day counted from month end (N=1–27, N=1 is the last day). A registered `MonthlyFromEndTimetable` computes consecutive calendar boundaries, including leap February; `L-N` is its observation expression, not a croniter expression. Creation and schedule updates validate these settings before publication.

Manager validates every rendered schedule before querying Airflow or uploading configuration. Existing actual cron is checked against its previous published configuration. A running DAG with incorrect cron is paused and publication is blocked; valid updates hold running DAGs until all new versions and cron values are confirmed. Release and status sync share cron extraction and normalization.

Completion uses a CAS-protected `finalizing` lease with a unique finalizer and durable original index/latest ETags. Interrupted finalization reuses the original remote run and CAS expectations; overlapping old writers cannot replace a newer latest pointer. Damaged historical evidence reports `HistoricalExecutionUnconfirmed`, base, cause, unchanged latest and recovery required; missing artifacts include their S3 URI.

The default trusted code runtime is `starhub_runtime`; JSON cannot specify an import path. Task-time services use fixed Airflow Connections, Workspace/Metastore/Job/Git and target bindings. Every remote success needs a verified business commit, quality evidence, KMS signature and matching artifact. Unknown inputs, schema drift, ambiguous submission or invalid receipts fail and preserve target ownership.

## Code release and operations

`release_code.py` packages explicit files under immutable `_code/starhub_r_<24hex>/`, includes deployment.json and release.json hashes, and switches `code-current.json` by CAS only after upload. The stable bootstrap validates the local release before import. No code deployment writes or deletes Manager configs; no S3 delete operation is used. Review defaults to no external calls; actual publication and rollback require --execute and fixed Job/Workspace/Metastore preflight.

The artifact also contains a deterministic, verified `plugins.zip`, uploaded under `starhub/dags/_code/<namespace>/plugins.zip`. Install the matching plugin through MWAA's plugin mechanism before enabling from-end schedules; the code tool uploads the archive but does not update MWAA environment configuration. Factory checks that the installed plugin matches the bundled source. Verify plugin compatibility on rollback, and change configurations through Manager before reverting to code that lacks this timetable.

See [STARHUB_DEPLOYMENT.md](STARHUB_DEPLOYMENT.md) for the manifest schema, fixed Notebook parameters, runtime dependencies, IAM/Secrets, publication commands and explicit repair/release-unsubmitted recovery. See [delivery checklist](../../star-hub-manager/docs/starhub_dag_delivery_checklist.md) for scope and evidence.

## Validation and CI

```powershell
star-hub-manager/.venv/Scripts/python.exe -m pytest -q templates/airflow/tests
star-hub-manager/.venv/Scripts/python.exe templates/airflow/validate_starhub_bundle.py
# In an isolated Python 3.12 environment with JAVA_HOME set to JDK 17
python -m pip install -r templates/airflow/requirements-airflow-ci.txt
python -m pip check
$env:STARHUB_TEST_JDBC_JAR = (Resolve-Path ./mysql-connector-j-9.5.0.jar).Path
python templates/airflow/validate_starhub_airflow.py --output evidence/airflow.json
python templates/airflow/validate_starhub_spark.py --output evidence/spark.json
```

The real validators require their pinned dependencies (Airflow 3.3.1, Amazon Provider 9.34.0, Databricks Provider 7.18.1, aiofiles 24.1.0, JPype1 1.7.1 and Spark 3.5.3/Java 17). The bundle validator compiles Factory, runtime, plugin, Notebook and tools, checks Airflow discovery and byte-identical Manager/Factory contracts. The Airflow validator imports and serializes 14 configuration variants across five templates, including both daily CDC modes, four incremental JDBC periods and from-end monthly schedules. It checks 1,458 consecutive month-end boundaries, deserializes all 14 DAGs in a fresh process using installed plugins only, blocks network calls and exercises installed Provider endpoint construction. Spark validates actual SQL content; its read_files fixture does not establish Databricks Delta/UC publication acceptance. See [deployment prerequisites](STARHUB_DEPLOYMENT.md) for the worker preflight. The generated evidence also records Sensor behavior, offline provider calls and a real JVM JDBC rowset to Parquet round trip.

[Validation CI](../../.github/workflows/starhub-manager.yml) includes Manager/runtime tests, real Linux Airflow/Spark validators and frontend tests/build. [Reviewed release workflow](../../.github/workflows/starhub-code-release.yml) separates Python dependency environments, uses the locked frontend dependencies, retains artifacts/review plans and supports environment-gated OIDC publication/rollback. Workflows are authored and locally checked; no remote workflow run is claimed.
