"""Concrete Databricks notebook runtime for all five StarHub templates.

Secrets and Spark are injected by the fixed notebook entrypoint, never by DAG JSON.
The existing overseas_cdc.cloud_runtime boundary is not imported or enabled.
"""
from __future__ import annotations

import base64
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import uuid
import json
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from .contracts import RuntimeFailure, canonical, digest, validate_runtime_config
from .execution import MAX_OBJECT, error_code, freeze_inputs, schema_proof, require_daily_binlog, source_hour_receipt, verify_job
from .sql import jdbc_query, registered_columns, warehouse_query
from .cdc_core.contracts import decoded, ident, literal, source_lock, table
from .cdc_core.schema_ingestion import KEY_WHERE, ingest_events, parse_records
from .cdc_core.schema_evolve import (DWD_SYSTEM_COLUMNS, SYSTEM_COLUMNS, DeltaTarget, capture,
                                     desired_columns, publish)
from .cdc_core.loading_sql import (empty_select, event_validation_queries, parquet_select,
                                   warehouse_lifecycle_query)


class WarehouseTarget(DeltaTarget):
    def __init__(self, cursor, extensions):
        super().__init__(cursor)
        self.extensions = dict(extensions)

    def describe(self, fqn):
        result = super().describe(fqn)
        if result is None:
            return None
        info, columns = result
        for column in columns:
            name = column["column_name"]
            if name in self.extensions and column["full_data_type"].replace(" ", "").upper() != self.extensions[name]:
                raise RuntimeFailure("warehouse extension physical type differs")
        return info, [c for c in columns if c["column_name"] not in self.extensions]


class SparkCursor:
    def __init__(self, spark, guard):
        self.spark, self.guard, self.rows, self.description = spark, guard, [], []

    def execute(self, sql):
        self.guard()
        data = self.spark.sql(sql)
        self.description = [(f.name,) for f in data.schema.fields]
        self.rows = [tuple(row) for row in data.collect()]

    def fetchall(self):
        return self.rows


class RemoteRunner:
    def __init__(self, *, spec, storage, jobs, kms, spark, secret, metadata_connection):
        self.spec, self.storage, self.jobs, self.kms, self.spark = spec, storage, jobs, kms, spark
        self.secret, self.metadata_connection = secret, metadata_connection

    def guard(self):
        raw, _ = self.storage.read(self.storage.bucket, self.request["lease_key"])
        lease = json.loads(raw)
        if lease.get("owner") != self.request["base"] or lease.get("status") != "running":
            raise RuntimeFailure("remote target ownership lost")

    def frozen_bytes(self, item):
        uri = urlsplit(item["uri"])
        if uri.scheme != "s3" or uri.netloc != self.storage.bucket or not uri.path[1:].startswith(self.storage.root + "objects/"):
            raise RuntimeFailure("remote input is outside immutable execution storage")
        raw, _ = self.storage.read(uri.netloc, uri.path[1:], limit=MAX_OBJECT)
        if len(raw) != item["size"] or hashlib.sha256(raw).hexdigest() != item["sha256"]:
            raise RuntimeFailure("remote frozen input hash/size mismatch")
        return raw

    def commit(self, fqn, query, predicate):
        metadata = "starhub:" + self.request["base"] + ":data"
        history = self.spark.sql("DESCRIBE HISTORY " + table(fqn)).collect()
        prior = [r.asDict() for r in history if r.asDict().get("userMetadata") == metadata and r.asDict().get("operation") in {"WRITE", "MERGE"}]
        if len(prior) > 1:
            raise RuntimeFailure("execution has duplicate business commits")
        if prior:
            if int(history[0]["version"]) != int(prior[0]["version"]):
                raise RuntimeFailure("target changed after the bound commit")
            return int(prior[0]["version"])
        frame = self.spark.sql(query)
        physical = self.spark.table(fqn).columns
        if set(frame.columns) != set(physical):
            raise RuntimeFailure("projection does not match verified physical target")
        self.guard()
        # DataFrame transaction IDs deduplicate a submission/repair after an ambiguous commit.
        (frame.select(*physical).write.format("delta").mode("overwrite")
         .option("replaceWhere", predicate).option("txnAppId", self.request["base"])
         .option("txnVersion", "1").option("userMetadata", metadata).saveAsTable(fqn))
        self.guard()
        committed = [r.asDict() for r in self.spark.sql("DESCRIBE HISTORY " + table(fqn)).collect()
                     if r.asDict().get("userMetadata") == metadata and r.asDict().get("operation") in {"WRITE", "MERGE"}]
        if len(committed) != 1:
            raise RuntimeFailure("exact Delta business commit was not observed")
        return int(committed[0]["version"])

    def assert_no_rows(self, sql):
        if self.spark.sql(sql).limit(1).count():
            raise RuntimeFailure("data quality/event lifecycle validation failed")

    @contextmanager
    def metadata(self, instance):
        binding = self.spec["cdc_sources"][instance]
        connection = self.metadata_connection(binding["metadata"])
        try:
            self.guard()
            yield connection, binding
            self.guard()
        finally:
            connection.close()

    def schema_load(self, config):
        count, evidence = 0, []
        with self.metadata(config["source"]["instance"]) as (connection, binding):
            for item in self.request["inputs"]["files"]:
                raw = self.frozen_bytes(item)
                for database in binding["databases"]:
                    events = parse_records(raw, item["source_key"], config["source"]["instance"], database,
                                           expected_hour=self.request["interval"]["partition_key"],
                                           expected_timezone=config["schedule"]["timezone"])
                    self.guard()
                    ingest_events(connection, events)
                    count += len(events)
                    for event in events:
                        with connection.cursor() as cur:
                            cur.execute("SELECT event_id FROM cdc_schema_history WHERE event_id=%s", (event["event_id"],))
                            if not cur.fetchone():
                                raise RuntimeFailure("schema history publication is not visible")
                        evidence.append(event["event_id"])
        return {"committed": True, "commit_id": digest({"events": sorted(evidence), "binding": digest(self.request)}),
                "kind": "mysql_schema_history", "event_ids": sorted(evidence)}, {"schema_verified": True, "checks_passed": True, "row_count": count}

    def verify_schema_hour(self, config):
        proof = schema_proof(self.storage, self.kms, self.spec, config, self.request["interval"])
        if proof != self.request.get("schema_receipt_sha256"):
            raise RuntimeFailure("Schema publication changed after submission")

    def cdc_binlog(self, config):
        self.verify_schema_hour(config)
        source, fqn = config["source"], self.request["target"]
        with self.metadata(source["instance"]) as (connection, binding):
            key = (source["instance"], source["schema"], source["table"])
            if source["schema"] not in binding["databases"]:
                raise RuntimeFailure("CDC database is not allowlisted")
            with source_lock(connection, key, "target"):
                snapshot = capture(connection, key)
                columns = desired_columns(snapshot, binding.get("type_overrides", {}))
                target = DeltaTarget(SparkCursor(self.spark, self.guard))
                verified = target.reconcile(fqn, columns, table_comment=snapshot.source["table_comment"],
                                            before_ddl=lambda *args: self.guard())
                self.guard()
                publish(connection, snapshot, verified, overrides=binding.get("type_overrides", {}),
                        transaction_guard=self.guard)
                hour = self.request["interval"]["partition_key"]
                revision = self.request["inputs"]["marker"]["revision"]
                settings = {"source_epoch": binding["source_epoch"], "source_binlog_prefix": binding["binlog_prefix"],
                            "expected_source_name": source["instance"], "expected_database": source["schema"],
                            "expected_table": source["table"], "homogeneous_event_schema_confirmed": True,
                            "column_expressions": binding.get("column_expressions", {})}
                selects = []
                for item in self.request["inputs"]["files"]:
                    self.frozen_bytes(item)
                    shape = self.spark.read.parquet(item["uri"]).schema.jsonValue()
                    selects.append(parquet_select(item["uri"], shape, verified, hour, revision, settings))
                query = "\nUNION ALL\n".join(selects) if selects else empty_select(verified)
                for sql in event_validation_queries(query, snapshot.source["primary_keys"]):
                    self.assert_no_rows(sql)
                self.verify_schema_hour(config)
                version = self.commit(fqn, query, "__landing_hour=" + literal(hour))
                target.verify(fqn, columns, SYSTEM_COLUMNS, snapshot.source["table_comment"])
                count = self.spark.sql(f"SELECT * FROM {table(fqn)} VERSION AS OF {version} WHERE __landing_hour={literal(hour)}").count()
                with connection.cursor() as cur:
                    cur.execute("SELECT version,evolved_version FROM cdc_schema_latest WHERE " + KEY_WHERE, key)
                    latest = cur.fetchone()
                if not latest or latest["version"] != snapshot.version or latest["evolved_version"] != snapshot.version:
                    raise RuntimeFailure("schema changed during binlog publication")
        return {"committed": True, "commit_id": str(version), "kind": "delta", "schema_version": snapshot.version}, {"schema_verified": True, "checks_passed": True, "row_count": count}

    def source_history(self, source_fqn, binding, hour):
        saved_key = "runs/" + self.request["base"] + "/source-snapshot.json"
        saved, _ = self.storage.get(saved_key)
        if saved:
            return saved["version"], saved["proofs_sha256"]
        start = datetime.strptime(binding["baseline_hour"], "%Y%m%d%H")
        end = datetime.strptime(hour, "%Y%m%d%H")
        if start > end or (end - start).total_seconds() > 366 * 86400:
            raise RuntimeFailure("source history responsibility exceeds bound")
        proofs, versions = [], []
        while start <= end:
            part = start.strftime("%Y%m%d%H")
            receipt = source_hour_receipt(self.storage, self.kms, self.spec, source_fqn, part)
            versions.append(int(receipt["publication"]["commit_id"]))
            proofs.append(digest(receipt))
            start += timedelta(hours=1)
        history = self.spark.sql("DESCRIBE HISTORY " + table(source_fqn)).first()
        version = int(history["version"])
        latest, _ = self.storage.get("publications/" + digest(source_fqn) + "/latest.json")
        if not latest or latest.get("target") != source_fqn:
            raise RuntimeFailure("source latest publication proof missing")
        envelope, _ = self.storage.get(latest["receipt_key"])
        receipt = envelope["receipt"]
        checked = self.kms.verify(KeyId=self.spec["receipt_key_arn"], Message=hashlib.sha256(canonical(receipt)).digest(),
                                  MessageType="DIGEST", SigningAlgorithm="RSASSA_PSS_SHA_256",
                                  Signature=base64.b64decode(envelope["signature"], validate=True))
        if (checked.get("SignatureValid") is not True or digest(receipt) != latest["receipt_sha256"] or
                receipt.get("target") != source_fqn or receipt.get("publication", {}).get("committed") is not True or
                receipt.get("quality", {}).get("checks_passed") is not True or
                version != int(receipt["publication"]["commit_id"]) or version < max(versions)):
            raise RuntimeFailure("source Delta contains unverified commits")
        self.storage.immutable(saved_key, {"version": version, "proofs_sha256": digest(proofs)})
        return version, digest(proofs)

    def cdc_ods(self, config):
        source, fqn = config["source"], self.request["target"]
        source_fqn = ".".join((self.spec["catalog"], self.spec["schema"], source["binlog_ods_table"]))
        require_daily_binlog(self.storage, self.kms, self.spec, config, self.request["interval"])
        with self.metadata(source["instance"]) as (connection, binding):
            key = (source["instance"], source["schema"], source["table"])
            with source_lock(connection, key, "target"):
                snapshot = capture(connection, key)
                columns = desired_columns(snapshot, binding.get("type_overrides", {}))
                hour = self.request["interval"].get("source_end_hour", self.request["interval"]["partition_key"])
                version, proof_digest = self.source_history(source_fqn, binding, hour)
                verified_source = DeltaTarget(SparkCursor(self.spark, self.guard)).verify(
                    source_fqn, columns, SYSTEM_COLUMNS, snapshot.source["table_comment"])
                if snapshot.source["evolved_version"] != snapshot.version or snapshot.history:
                    raise RuntimeFailure("binlog schema has not converged")
                keys = config["target"].get("pk_columns") or snapshot.source["primary_keys"]
                if keys != snapshot.source["primary_keys"]:
                    raise RuntimeFailure("warehouse primary key differs from verified CDC key")
                mode = config["target"]["warehouse_mode"]
                query, predicate, extras = warehouse_query(source_fqn, verified_source, keys, mode=mode,
                    baseline=binding["baseline_hour"], hour=hour, timezone=config["schedule"]["timezone"],
                    track_columns=config["target"].get("track_columns"))
                # Pin every source read, including changed-key membership, to the captured Delta snapshot.
                query = query.replace(table(source_fqn), table(source_fqn) + f" VERSION AS OF {version}")
                fixed_history = f"SELECT * FROM {table(source_fqn)} VERSION AS OF {version} WHERE __landing_hour>={literal(binding['baseline_hour'])} AND __landing_hour<={literal(hour)}"
                for sql in (*event_validation_queries(fixed_history, keys), warehouse_lifecycle_query(fixed_history, keys)):
                    self.assert_no_rows(sql)
                target = DeltaTarget(SparkCursor(self.spark, self.guard))
                # Reuse the strict physical verifier with explicit, type-checked warehouse extensions.
                target = WarehouseTarget(SparkCursor(self.spark, self.guard), extras)
                target.reconcile(fqn, columns, DWD_SYSTEM_COLUMNS, snapshot.source["table_comment"],
                                  before_ddl=lambda *args: self.guard())
                for name, typ in extras:
                    if name not in self.spark.table(fqn).columns:
                        self.guard(); self.spark.sql(f"ALTER TABLE {table(fqn)} ADD COLUMNS ({ident(name)} {typ})")
                target.verify(fqn, columns, DWD_SYSTEM_COLUMNS, snapshot.source["table_comment"])
                commit_version = self.commit(fqn, query, predicate)
                count = self.spark.sql(f"SELECT * FROM {table(fqn)} VERSION AS OF {commit_version} WHERE {predicate}").count()
                self.guard()
                if int(self.spark.sql("DESCRIBE HISTORY " + table(source_fqn)).first()["version"]) != version:
                    raise RuntimeFailure("source snapshot changed during warehouse publication")
        return {"committed": True, "commit_id": str(commit_version), "kind": "delta", "source_version": version,
                "source_proofs_sha256": proof_digest}, {"schema_verified": True, "checks_passed": True, "row_count": count}

    def materialized_extract(self, config):
        path = f"s3://{self.storage.bucket}/{self.storage.root}runs/{self.request['base']}/jdbc-snapshot"
        marker, _ = self.storage.get("runs/" + self.request["base"] + "/jdbc-snapshot.json")
        if marker:
            return self.spark.read.format("delta").option("versionAsOf", marker["version"]).load(path)
        binding = self.spec["jdbc_sources"][config["source"]["source_ref"]]
        query = jdbc_query(config, self.request["interval"], binding)
        offset = datetime.fromisoformat(self.request["interval"]["start"]).astimezone(ZoneInfo(binding["timezone"])).strftime("%z")
        session_init = "SET time_zone = " + literal(offset[:3] + ":" + offset[3:])
        jdbc = (self.spark.read.format("jdbc").option("url", binding["url"])
                .option("driver", binding.get("driver", "com.mysql.cj.jdbc.Driver"))
                .option("user", self.secret(binding["user_secret"]))
                .option("password", self.secret(binding["password_secret"]))
                .option("sessionInitStatement", session_init)
                .option("dbtable", "(" + query + ") AS starhub_extract").load())
        self.guard()
        (jdbc.write.format("delta").mode("overwrite").option("txnAppId", self.request["base"] + ":extract")
         .option("txnVersion", "1").save(path))
        self.storage.immutable("runs/" + self.request["base"] + "/jdbc-snapshot.json", {"version": 0, "query_sha256": hashlib.sha256(query.encode()).hexdigest()})
        return self.spark.read.format("delta").option("versionAsOf", 0).load(path)

    def _stage_jdbc(self, config):
        stage = f"runs/{self.request['base']}/jdbc-stage.json"
        saved, _ = self.storage.get(stage)
        if saved is not None:
            return saved["files"]
        frame = self.materialized_extract(config)
        files = []
        if not frame.isEmpty():
            root = self.storage.root + f"runs/{self.request['base']}/parquet/{uuid.uuid4().hex}/"
            self.guard()
            frame.write.mode("errorifexists").parquet(f"s3://{self.storage.bucket}/{root}")
            params = {}
            while True:
                page = self.storage.call("list_objects_v2", Bucket=self.storage.bucket, Prefix=root, **params)
                for obj in page.get("Contents", []):
                    if not obj["Key"].endswith(".parquet"):
                        continue
                    if not 0 < obj["Size"] <= MAX_OBJECT or len(files) >= 1000:
                        raise RuntimeFailure("JDBC stage exceeds Landing limits")
                    files.append({"key": obj["Key"], "etag": obj["ETag"]})
                if not page.get("IsTruncated"):
                    break
                token = page.get("NextContinuationToken")
                if not token or token == params.get("ContinuationToken"):
                    raise RuntimeFailure("invalid JDBC stage pagination")
                params["ContinuationToken"] = token
            if not files:
                raise RuntimeFailure("nonempty JDBC extract has no staged files")
        self.storage.immutable(stage, {"files": files})
        return files

    def jdbc_landing(self, config):
        interval, base = self.request["interval"], self.request["base"]
        landing = self.spec["landings"][config["extras"]["s3_source"]]
        bucket = landing["bucket"]
        producer = "starhub-jdbc"
        if producer not in landing["producers"]:
            raise RuntimeFailure("starhub-jdbc must be an approved Landing producer")
        directory = config["source"]["landing_path"].rstrip("/") + "/" + interval["partition_key"] + "/"
        marker_key = directory + "done.json"
        self.guard()
        try:
            raw, _ = self.storage.read(bucket, marker_key)
        except Exception as exc:
            if error_code(exc) not in {"NoSuchKey", "404", "NotFound"}:
                raise
            # Bind partial uploads to one execution, including empty partitions.
            self.storage.immutable("jdbc-owners/" + digest([bucket, directory]) + ".json", {"base": base})
            files = self._stage_jdbc(config)
            expected = []
            for i, item in enumerate(files):
                body, _ = self.storage.read(self.storage.bucket, item["key"], etag=item["etag"], limit=MAX_OBJECT)
                key = directory + f"part-{base}-{i:05}.parquet"
                self.guard()
                try:
                    etag = self.storage.call("put_object", Bucket=bucket, Key=key, Body=body, IfNoneMatch="*")["ETag"]
                except Exception as error:
                    if error_code(error) not in {"PreconditionFailed", "412"}:
                        raise
                    prior, response = self.storage.read(bucket, key, limit=MAX_OBJECT)
                    if prior != body:
                        raise RuntimeFailure("JDBC partial object conflict")
                    etag = response["ETag"]
                expected.append([key[len(directory):], len(body), etag])
            page = self.storage.call("list_objects_v2", Bucket=bucket, Prefix=directory)
            actual = sorted([o["Key"][len(directory):], o["Size"], o["ETag"]] for o in page.get("Contents", []))
            if page.get("IsTruncated") or actual != expected:
                raise RuntimeFailure("JDBC Landing inventory conflict")
            marker = dict(partition_key=interval["partition_key"], timezone=interval["timezone"],
                          producer=producer, revision=1, execution=base, file_count=len(expected),
                          total_bytes=sum(item[1] for item in expected), completed_at=datetime.now(timezone.utc).isoformat(),
                          inventory_sha256=hashlib.sha256(json.dumps(expected, separators=(",", ":")).encode()).hexdigest())
            self.guard()
            self.storage.call("put_object", Bucket=bucket, Key=marker_key, Body=canonical(marker),
                              ContentType="application/json", IfNoneMatch="*")
        else:
            marker = json.loads(raw)
        if marker.get("execution") != base or marker.get("producer") != producer:
            raise RuntimeFailure("JDBC partition belongs to another execution")
        frozen = freeze_inputs(config, interval, self.spec, self.storage, base, jdbc_ready=True)
        if frozen["marker"] != marker:
            raise RuntimeFailure("JDBC marker changed during freeze")
        return frozen

    def collect_or_jdbc(self, config):
        from pyspark.sql import functions as F, types as T
        columns = registered_columns(config)
        fields = [T.StructField(c["column_name"], T._parse_datatype_string(c["target_type"]), c["nullable"]) for c in columns]
        inputs = self.jdbc_landing(config) if config["ingest_type"] == "jdbc" else self.request["inputs"]
        frames = [self.spark.read.parquet(item["uri"]) for item in inputs["files"] if self.frozen_bytes(item)]
        frame = self.spark.createDataFrame([], T.StructType(fields))
        for data in frames:
            if set(data.columns) != {c["column_name"] for c in columns}:
                raise RuntimeFailure("input schema does not match registered schema")
            for c in columns:
                physical = data.schema[c["column_name"]].dataType
                wanted = T._parse_datatype_string(c["target_type"])
                widening = isinstance(physical, (T.ByteType, T.ShortType, T.IntegerType)) and isinstance(wanted, T.LongType)
                widening = widening or (isinstance(physical, T.DecimalType) and isinstance(wanted, T.DecimalType) and
                                         wanted.scale == physical.scale and wanted.precision >= physical.precision)
                if physical != wanted and not widening:
                    raise RuntimeFailure("unreviewed physical type conversion")
                if not c["nullable"] and data.filter(F.col(c["column_name"]).isNull()).limit(1).count():
                    raise RuntimeFailure("required registered column contains NULL")
            frame = frame.unionByName(data.select(*[F.col(c["column_name"]).cast(c["target_type"]).alias(c["column_name"]) for c in columns]))
        frame = frame.withColumn("__partition_key", F.lit(self.request["interval"]["partition_key"]))
        keys = config["target"].get("pk_columns", [])
        if isinstance(keys, str):
            keys = [name.strip() for name in keys.split(",") if name.strip()]
        if not isinstance(keys, list) or not set(keys) <= {c["column_name"] for c in columns}:
            raise RuntimeFailure("target primary key differs from registered schema")
        if keys and (frame.filter(" OR ".join(ident(k) + " IS NULL" for k in keys)).limit(1).count() or
                     frame.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count()):
            raise RuntimeFailure("registered primary key is NULL or duplicated")
        fqn = self.request["target"]
        if not self.spark.catalog.tableExists(fqn):
            self.guard()
            definitions = [ident(c["column_name"]) + " " + c["target_type"] for c in columns] + ["__partition_key STRING"]
            self.spark.sql(f"CREATE TABLE {table(fqn)} ({','.join(definitions)}) USING DELTA PARTITIONED BY (__partition_key)")
        details = self.spark.sql("DESCRIBE DETAIL " + table(fqn)).first().asDict()
        extended = self.spark.sql("DESCRIBE TABLE EXTENDED " + table(fqn)).collect()
        if details.get("format") != "delta" or not any(r["col_name"].strip() == "Type" and r["data_type"].strip() == "MANAGED" for r in extended):
            raise RuntimeFailure("target is not a Delta managed table")
        physical = self.spark.table(fqn).schema
        if physical.names != frame.schema.names or [f.dataType for f in physical.fields] != [f.dataType for f in frame.schema.fields]:
            raise RuntimeFailure("physical target schema mismatch")
        frame.createOrReplaceTempView("starhub_fixed_projection")
        predicate = "__partition_key=" + literal(self.request["interval"]["partition_key"])
        commit_version = self.commit(fqn, "SELECT * FROM starhub_fixed_projection", predicate)
        count = self.spark.sql(f"SELECT * FROM {table(fqn)} VERSION AS OF {commit_version} WHERE {predicate}").count()
        if count != frame.count():
            raise RuntimeFailure("published row count differs from frozen input")
        return {"committed": True, "commit_id": str(commit_version), "kind": "delta", "inputs_sha256": digest(inputs)}, {"schema_verified": True, "checks_passed": True, "row_count": count}

    def run(self, request, *, run_id, task_run_id, job_id):
        config = request["config"]
        validate_runtime_config(config, self.spec)
        if (not config["enabled"] or request["deployment_sha256"] != digest(self.spec) or
                request["job"] != self.spec["jobs"][config["template_name"]] or request["job"]["job_id"] != job_id or
                request["execution_bucket"] != self.storage.bucket or request["execution_prefix"] != self.storage.root):
            raise RuntimeFailure("remote request differs from trusted deployment")
        expected_target = ("schema:" + config["source"]["instance"] if config["run_kind"] == "schema_load" else
                           ".".join((self.spec["catalog"], self.spec["schema"], config["target"]["ods_table"])))
        if request["target"] != expected_target or request["base"] != digest({"config": config, "interval": request["interval"], "deployment": self.spec}):
            raise RuntimeFailure("remote binding/target mismatch")
        self.request = request
        self.guard()
        metastore = self.spark.sql("SELECT current_metastore()").first()[0]
        if str(metastore).rsplit(":", 1)[-1] != self.spec["metastore_id"]:
            raise RuntimeFailure("remote Unity Catalog metastore drift")
        inputs, _ = self.storage.get("runs/" + request["base"] + "/inputs.json")
        if inputs != request["inputs"]:
            raise RuntimeFailure("request differs from durable frozen inputs")
        verify_job(self.jobs, request["job"])
        run = self.jobs.call("GET", "runs/get", run_id=run_id)
        if run.get("job_id") != job_id or not any(t.get("task_key") == request["job"]["task_key"] and t.get("run_id") == task_run_id for t in run.get("tasks", [])):
            raise RuntimeFailure("actual remote run/task mismatch")
        if run.get("git_source", {}).get("git_snapshot", {}).get("used_commit") != request["job"]["git_commit"]:
            raise RuntimeFailure("actual remote Git commit mismatch")
        receipt_key = "runs/" + request["base"] + "/receipts/" + str(task_run_id) + ".json"
        prior, _ = self.storage.get(receipt_key)
        if prior:
            if prior["receipt"].get("binding_sha256") != digest(request):
                raise RuntimeFailure("durable receipt binding mismatch")
            return prior
        handler = {"cdc_schema_load": self.schema_load, "cdc_binlog_load": self.cdc_binlog,
                   "cdc_ods_load": self.cdc_ods, "jdbc_ods_load": self.collect_or_jdbc,
                   "collect_ods_load": self.collect_or_jdbc}[config["template_name"]]
        self.spark.conf.set("spark.sql.session.timeZone", request["interval"]["timezone"])
        publication, quality = handler(config)
        self.guard()
        if (publication.get("committed") is not True or not publication.get("commit_id") or
                quality.get("schema_verified") is not True or quality.get("checks_passed") is not True or
                type(quality.get("row_count")) is not int or quality["row_count"] < 0):
            raise RuntimeFailure("remote business publication/quality evidence incomplete")
        artifact = {"binding_sha256": digest(request), "publication": publication, "quality": quality}
        artifact_key = "runs/" + request["base"] + "/publication.json"
        self.storage.immutable(artifact_key, artifact)
        receipt = {"binding_sha256": digest(request), "config_sha256": digest(config), "run_id": run_id,
                   "task_run_id": task_run_id, "task_key": request["job"]["task_key"],
                   "git_commit": request["job"]["git_commit"], "interval": request["interval"],
                   "target": request["target"], "publication": publication, "quality": quality,
                   "artifacts": [{"uri": f"s3://{self.storage.bucket}/{self.storage.root}{artifact_key}",
                                  "sha256": hashlib.sha256(canonical(artifact)).hexdigest()}]}
        signed = self.kms.sign(KeyId=self.spec["receipt_key_arn"], Message=hashlib.sha256(canonical(receipt)).digest(),
                               MessageType="DIGEST", SigningAlgorithm="RSASSA_PSS_SHA_256")
        envelope = {"receipt": receipt, "signature": base64.b64encode(signed["Signature"]).decode("ascii")}
        self.storage.immutable(receipt_key, envelope)
        return envelope
