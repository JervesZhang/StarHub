"""Airflow-only JDBC extraction. The loader consumes an immutable Landing partition."""
import hashlib
import io
import json
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

from .contracts import RuntimeFailure, canonical, digest, interval_for, prefix, validate_runtime_config
from .sql import jdbc_query, registered_columns


def publication_id(config, interval, spec):
    source = config["source"]
    binding = spec["jdbc_sources"][source["source_ref"]]
    return digest({"source": source["source_ref"], "url": binding["url"], "timezone": binding["timezone"],
                   "database": binding["database"], "extract": source["extract"], "columns": registered_columns(config),
                   "window": interval, "path": prefix(source["landing_path"]),
                   "bucket": spec["landings"][config["extras"]["s3_source"]]["bucket"]})


def arrow_type(pa, name):
    name = name.upper().replace(" ", "")
    if name.startswith("DECIMAL(") and name.endswith(")"):
        return pa.decimal128(*map(int, name[8:-1].split(",")))
    if name.startswith("VARCHAR("):
        return pa.string()
    types = {"BOOLEAN": pa.bool_(), "INT": pa.int32(), "INTEGER": pa.int32(), "BIGINT": pa.int64(),
             "TINYINT": pa.int8(), "SMALLINT": pa.int16(), "FLOAT": pa.float32(), "DOUBLE": pa.float64(),
             "STRING": pa.string(), "TEXT": pa.string(), "VARCHAR": pa.string(), "DATE": pa.date32(),
             "DATETIME": pa.timestamp("us"), "TIMESTAMP": pa.timestamp("us"), "BINARY": pa.binary(), "TIMESTAMP_NTZ": pa.timestamp("us")}
    if name not in types:
        raise ValueError(f"unsupported Parquet type: {name}")
    return types[name]


def value_at(result, i, typ):
    if typ == "BINARY":
        data = result.getBytes(i)
        return None if data is None else bytes(data)
    raw = result.getString(i)
    if raw is None:
        return None
    text = str(raw)
    if typ == "STRING":
        return text
    if typ.startswith("DECIMAL"):
        return Decimal(text)
    if typ == "BOOLEAN":
        if text.lower() not in {"0", "1", "true", "false"}:
            raise ValueError("invalid boolean")
        return text.lower() in {"1", "true"}
    if typ == "DATE":
        return date.fromisoformat(text)
    if typ.startswith("TIMESTAMP"):
        return datetime.fromisoformat(text)
    return float(text) if typ in {"FLOAT", "DOUBLE"} else int(text)


def parquet_batches(config, interval, binding):
    from airflow.sdk import BaseHook
    import jpype
    import pyarrow as pa
    import pyarrow.parquet as pq

    columns = registered_columns(config)
    schema = pa.schema([pa.field(c["column_name"], arrow_type(pa, c["target_type"]), nullable=c["nullable"])
                        for c in columns])
    connection = BaseHook.get_connection(binding["connection_id"])
    if not connection.login or not connection.password:
        raise RuntimeFailure("missing JDBC connection credentials")
    if not jpype.isJVMStarted():
        jpype.startJVM()
    props = jpype.JClass("java.util.Properties")()
    props.setProperty("sslMode", "VERIFY_IDENTITY")
    props.setProperty("user", connection.login)
    props.setProperty("password", connection.password)
    props.setProperty("useCursorFetch", "true")
    props.setProperty("useServerPrepStmts", "true")
    conn = jpype.JClass("com.mysql.cj.jdbc.Driver")().connect(binding["url"], props)
    try:
        conn.setReadOnly(True)
        statement = conn.createStatement()
        offset = datetime.fromisoformat(interval["start"]).astimezone(ZoneInfo(binding["timezone"])).strftime("%z")
        statement.execute("SET time_zone = '" + offset[:3] + ":" + offset[3:] + "'")
        statement.setFetchSize(2000)
        result = statement.executeQuery(jdbc_query(config, interval, binding))
        meta = result.getMetaData()
        if [str(meta.getColumnLabel(i+1)) for i in range(meta.getColumnCount())] != schema.names:
            raise RuntimeFailure("JDBC columns differ from registered schema")
        while True:
            rows = []
            while len(rows) < 20000 and result.next():
                row = {}
                for i, col in enumerate(columns, 1):
                    value = value_at(result, i, col["target_type"])
                    if value is None and not col["nullable"]:
                        raise RuntimeFailure("required JDBC column contains NULL")
                    row[col["column_name"]] = value
                rows.append(row)
            if not rows:
                break
            buf = io.BytesIO()
            pq.write_table(pa.Table.from_pylist(rows, schema=schema), buf)
            yield buf.getvalue()
            if len(rows) < 20000:
                break
    finally:
        conn.close()


def publish(config, interval, spec, storage, batches=parquet_batches):
    from .execution import MAX_OBJECT, error_code

    landing = spec["landings"][config["extras"]["s3_source"]]
    bucket = landing["bucket"]
    directory = prefix(config["source"]["landing_path"]) + interval["partition_key"] + "/"
    key = directory + "done.json"
    identity = publication_id(config, interval, spec)
    common = dict(partition_key=interval["partition_key"], timezone=interval["timezone"],
                  producer="starhub-jdbc", revision=1, publication_id=identity)

    def current_inventory():
        page = storage.call("list_objects_v2", Bucket=bucket, Prefix=directory, MaxKeys=1000)
        items = list(page.get("Contents", []))
        if page.get("IsTruncated"):
            page = storage.call("list_objects_v2", Bucket=bucket, Prefix=directory,
                                ContinuationToken=page["NextContinuationToken"], MaxKeys=1)
            items.extend(page.get("Contents", []))
            if page.get("IsTruncated"):
                raise RuntimeFailure("too many JDBC Landing files")
        files = sorted([o["Key"][len(directory):], o["Size"], o["ETag"]] for o in items if o["Key"] != key)
        if len(files) > 1000 or any("/" in n or not n.endswith(".parquet") or not 0 < size <= MAX_OBJECT
                                    for n, size, _ in files):
            raise RuntimeFailure("invalid JDBC Landing object")
        return files

    def statistics(files):
        return dict(file_count=len(files), total_bytes=sum(item[1] for item in files),
                    inventory_sha256=hashlib.sha256(json.dumps(files, separators=(",", ":")).encode()).hexdigest())

    try:
        raw, _ = storage.read(bucket, key)
    except Exception as exc:
        if error_code(exc) not in {"NoSuchKey", "404", "NotFound"}:
            raise
    else:
        marker = json.loads(raw)
        expected = {**common, **statistics(current_inventory())}
        if any(marker.get(k) != v for k, v in expected.items()):
            raise RuntimeFailure("incompatible or changed closed JDBC partition")
        return identity

    storage.immutable("jdbc-owners/" + digest([bucket, directory]) + ".json", {"publication_id": identity})
    stage = "jdbc-stage/" + identity + "/"
    manifest, _ = storage.get(stage + "files.json")
    if manifest is None:
        if current_inventory():
            raise RuntimeFailure("unowned partial JDBC partition")
        files = []
        attempt = uuid.uuid4().hex
        binding = spec["jdbc_sources"][config["source"]["source_ref"]]
        for i, body in enumerate(batches(config, interval, binding)):
            if not 0 < len(body) <= MAX_OBJECT or i >= 1000:
                raise RuntimeFailure("JDBC stage exceeds Landing limits")
            obj = storage.root + stage + attempt + "/" + str(i) + ".parquet"
            result = storage.call("put_object", Bucket=storage.bucket, Key=obj, Body=body, IfNoneMatch="*")
            files.append([obj, result["ETag"]])
        manifest = {"files": files}
        storage.immutable(stage + "files.json", manifest)
    expected = []
    for i, (obj, etag) in enumerate(manifest["files"]):
        body, _ = storage.read(storage.bucket, obj, etag=etag, limit=MAX_OBJECT)
        name = f"part-{identity}-{i:05}.parquet"
        try:
            response = storage.call("put_object", Bucket=bucket, Key=directory + name, Body=body, IfNoneMatch="*")
        except Exception as error:
            if error_code(error) not in {"PreconditionFailed", "412"}:
                raise
            prior, response = storage.read(bucket, directory + name, limit=MAX_OBJECT)
            if prior != body:
                raise RuntimeFailure("JDBC partial object conflict")
        expected.append([name, len(body), response["ETag"]])
    if current_inventory() != expected:
        raise RuntimeFailure("JDBC Landing inventory conflict")
    marker = dict(**common, **statistics(expected), completed_at=datetime.now(timezone.utc).isoformat())
    storage.call("put_object", Bucket=bucket, Key=key, Body=canonical(marker),
                 ContentType="application/json", IfNoneMatch="*")
    return identity


def extract(config, context, spec):
    from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
    from .execution import Storage
    validate_runtime_config(config, spec)
    if config["ingest_type"] != "jdbc" or not config["enabled"]:
        raise RuntimeFailure("disabled or invalid JDBC extraction")
    s3 = AwsBaseHook(aws_conn_id=spec["aws_connection_id"], client_type="s3", region_name=spec["aws_region"]).get_conn()
    return publish(config, interval_for(config, context), spec,
                   Storage(s3, spec["execution_bucket"], spec["execution_prefix"]))
