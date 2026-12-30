"""Deployment and execution contracts. Importing this module performs no I/O."""
from __future__ import annotations

import hashlib
import importlib
import json
import re
from urllib.parse import urlsplit
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo


class RuntimeFailure(RuntimeError):
    pass


class InputPending(RuntimeFailure):
    pass


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode("utf-8")


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def config_contract(config):
    parent = __package__.rsplit(".", 1)[0] if "." in __package__ else ""
    module = importlib.import_module(f"{parent}.starhub_factory.contract" if parent else "starhub_factory.contract")
    return module.validate_config(config)


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", value):
        raise ValueError("invalid physical identifier")
    return value


def prefix(value):
    if (not isinstance(value, str) or not value or value.startswith("/") or
            any(p in ("", ".", "..") for p in value.rstrip("/").split("/")) or
            any(c in value for c in "\\*?[]{}\n\r")):
        raise ValueError("literal relative S3 prefix required")
    return value.rstrip("/") + "/"


def workspace_host(value):
    if not isinstance(value, str):
        raise ValueError("fixed HTTPS Databricks workspace host required")
    parsed = urlsplit(value)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or
            parsed.port not in (None, 443) or parsed.path not in ("", "/") or parsed.query or parsed.fragment):
        raise ValueError("fixed HTTPS Databricks workspace host required")
    return "https://" + parsed.hostname.lower()


def validate_deployment(value):
    if not isinstance(value, dict) or value.get("version") != 1:
        raise ValueError("unsupported deployment contract")
    for key in ("environment", "datacenter", "aws_region", "execution_bucket", "aws_connection_id",
                "databricks_connection_id"):
        if not isinstance(value.get(key), str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", value[key]):
            raise ValueError(f"invalid deployment {key}")
    prefix(value.get("execution_prefix"))
    workspace_host(value.get("databricks_host"))
    if not re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", value.get("metastore_id", "")):
        raise ValueError("fixed Unity Catalog metastore UUID required")
    if value["execution_prefix"].startswith("starhub/dags/"):
        raise ValueError("execution storage must be separate from DAG code/configs")
    if not re.fullmatch(r"arn:aws:kms:[a-z0-9-]+:[0-9]{12}:key/[a-zA-Z0-9-]+", value.get("receipt_key_arn", "")):
        raise ValueError("fixed asymmetric KMS receipt key ARN required")
    if value["receipt_key_arn"].split(":")[3] != value["aws_region"]:
        raise ValueError("receipt key region mismatch")
    for key in ("catalog", "schema"):
        identifier(value.get(key))
    if type(value.get("timeout_seconds", 21600)) is not int or not 1 <= value.get("timeout_seconds", 21600) <= 86400:
        raise ValueError("bounded remote timeout required")
    jobs = value.get("jobs")
    names = {"cdc_schema_load", "cdc_binlog_load", "cdc_ods_load", "jdbc_ods_load", "collect_ods_load"}
    if not isinstance(jobs, dict) or set(jobs) != names:
        raise ValueError("all five fixed Job bindings are required")
    for binding in jobs.values():
        if type(binding.get("job_id")) is not int or binding["job_id"] < 1:
            raise ValueError("positive fixed Databricks Job ID required")
        identifier(binding.get("task_key"))
        if not re.fullmatch(r"[a-f0-9]{40}", binding.get("git_commit", "")):
            raise ValueError("exact Git commit required")
        if not re.fullmatch(r"[a-f0-9]{64}", binding.get("settings_sha256", "")):
            raise ValueError("fixed Job settings digest required")
    landings = value.get("landings")
    if not isinstance(landings, dict) or not landings:
        raise ValueError("trusted landing source allowlist required")
    for name, landing in landings.items():
        if not name or not isinstance(landing.get("bucket"), str) or not landing["bucket"]:
            raise ValueError("invalid landing binding")
        prefix(landing.get("prefix"))
        if not isinstance(landing.get("producers"), list) or not landing["producers"] or any(not isinstance(p, str) or not p for p in landing["producers"]):
            raise ValueError("trusted done producer identities required")
        if landing.get("table_directory", "table") not in {"table", "topic"} or landing.get("partition_prefix", "") not in {"", "hr="}:
            raise ValueError("unsupported reviewed CDC directory layout")
    jdbc_sources, cdc_sources = value.get("jdbc_sources"), value.get("cdc_sources")
    if not isinstance(jdbc_sources, dict) or not jdbc_sources or not isinstance(cdc_sources, dict) or not cdc_sources:
        raise ValueError("fixed JDBC and CDC source bindings required")
    def secret_reference(reference):
        if not isinstance(reference, dict) or set(reference) != {"scope", "key"} or any(not isinstance(v, str) or not v for v in reference.values()):
            raise ValueError("Databricks scope/key secret reference required")
    for binding in jdbc_sources.values():
        identifier(binding.get("database"))
        url = binding.get("url", "")
        if not isinstance(url, str) or not url.startswith("jdbc:mysql://") or re.search(r"(?:password|user|token)=|://[^/]+@", url, re.I):
            raise ValueError("fixed credential-free JDBC URL required")
        if binding.get("timezone") not in {"UTC", "Asia/Shanghai", "Asia/Singapore", "Asia/Tokyo"}:
            raise ValueError("fixed non-DST JDBC session timezone required")
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", binding.get("connection_id", "")):
            raise ValueError("fixed Airflow JDBC connection required")
        if re.search(r"(?i)[?&](sslMode=(?!VERIFY_IDENTITY(?:&|$))|useSSL=false|verifyServerCertificate=false)", url):
            raise ValueError("JDBC TLS verification required")
        if "user_secret" in binding or "password_secret" in binding:
            raise ValueError("JDBC credentials belong in the Airflow connection")
    for instance, binding in cdc_sources.items():
        identifier(instance)
        if not isinstance(binding.get("databases"), list) or not binding["databases"]:
            raise ValueError("fixed CDC database allowlist required")
        for database in binding["databases"]:
            identifier(database)
        if type(binding.get("source_epoch")) is not int or binding["source_epoch"] < 1:
            raise ValueError("positive fixed CDC source epoch required")
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", binding.get("binlog_prefix", "")):
            raise ValueError("fixed CDC binlog lineage required")
        if not re.fullmatch(r"[0-9]{10}", binding.get("baseline_hour", "")):
            raise ValueError("fixed CDC complete-history baseline required")
        datetime.strptime(binding["baseline_hour"], "%Y%m%d%H")
        metadata = binding.get("metadata", {})
        if not metadata.get("host") or not metadata.get("ssl_ca"):
            raise ValueError("fixed metadata host and TLS CA required")
        identifier(metadata.get("database"))
        secret_reference(metadata.get("user_secret")); secret_reference(metadata.get("password_secret"))
    # Connections and Databricks secret references carry identity, never secret values.
    config_contract_module = importlib.import_module(
        (__package__.rsplit(".", 1)[0] + "." if "." in __package__ else "") + "starhub_factory.contract")
    config_contract_module._no_secrets(value)
    return value


def validate_runtime_config(config, deployment):
    config_contract(config)
    validate_deployment(deployment)
    extras = config.get("extras", {})
    if extras.get("environment") != deployment["environment"] or extras.get("datacenter") != deployment["datacenter"]:
        raise ValueError("configuration environment/datacenter differs from deployment")
    for key in ("catalog", "schema"):
        if config["target"].get(key) != deployment[key]:
            raise ValueError("physical target namespace differs from deployment")
    if config["run_kind"] != "schema_load":
        identifier(config["target"]["ods_table"])
    source = config["source"]
    if config["schedule"]["timezone"] not in {"UTC", "Asia/Shanghai", "Asia/Singapore", "Asia/Tokyo"}:
        raise ValueError("runtime requires the supported non-DST producer timezones")
    if config["ingest_type"] == "cdc":
        identifier(source.get("instance"))
        binding = deployment["cdc_sources"].get(source["instance"])
        if not binding:
            raise ValueError("CDC instance has no fixed metadata/source binding")
        if config["run_kind"] != "schema_load":
            identifier(source.get("schema")); identifier(source.get("table"))
            if source["schema"] not in binding["databases"]:
                raise ValueError("CDC database is outside the deployment allowlist")
        if config["run_kind"] == "ods_load":
            identifier(source.get("binlog_ods_table"))
            if config["target"].get("warehouse_mode") not in {"cur", "chain", "hi", "di", "hf", "df"}:
                raise ValueError("unsupported CDC warehouse mode")
        expected_frequency = "daily" if config["run_kind"] == "ods_load" and config["target"].get("warehouse_mode") in {"di", "df"} else "hourly"
        if config["schedule"].get("frequency") != expected_frequency:
            raise ValueError(f"CDC responsibility requires {expected_frequency} scheduling")
    elif config["ingest_type"] == "jdbc":
        if source["source_ref"] not in deployment.get("jdbc_sources", {}):
            raise ValueError("JDBC source has no trusted remote secret binding")
    if config["run_kind"] != "ods_load" or config["ingest_type"] != "cdc":
        landing = deployment["landings"].get(extras.get("s3_source"))
        if not landing:
            raise ValueError("landing source not allowlisted")
        if config["ingest_type"] == "jdbc" and "starhub-jdbc" not in landing["producers"]:
            raise ValueError("JDBC producer not allowlisted")
        path = prefix(source.get("landing_path"))
        if not path.startswith(prefix(landing["prefix"])):
            raise ValueError("landing path escapes source prefix")
        configured_bucket = source.get("landing", {}).get("bucket")
        if configured_bucket and configured_bucket != landing["bucket"]:
            raise ValueError("landing bucket differs from deployment")
    if config["ingest_type"] in {"jdbc", "api"}:
        columns = source.get("registered_schema")
        if not isinstance(columns, list) or not columns:
            raise ValueError("registered source schema required")
        names = [identifier(c.get("name")) for c in columns]
        if len({n.lower() for n in names}) != len(names):
            raise ValueError("duplicate registered column names")
    return config


def interval_for(config, context):
    start, end = context.get("data_interval_start"), context.get("data_interval_end")
    if not isinstance(start, datetime) or not isinstance(end, datetime) or start.tzinfo is None or end.tzinfo is None or end <= start:
        raise ValueError("explicit positive aware data interval required")
    local = start.astimezone(ZoneInfo(config["schedule"]["timezone"]))
    frequency = config["schedule"].get("frequency")
    fmt = {"hourly": "%Y%m%d%H", "daily": "%Y%m%d", "weekly": "%Y%m%d", "monthly": "%Y%m"}.get(frequency)
    if not fmt:
        raise ValueError("unsupported partition frequency")
    daily_cdc = (config["ingest_type"] == "cdc" and config["run_kind"] == "ods_load"
                 and config["target"].get("warehouse_mode") in {"di", "df"})
    if config["ingest_type"] == "cdc" and frequency != ("daily" if daily_cdc else "hourly"):
        raise ValueError("CDC di/df responsibility requires daily intervals; other CDC jobs require hourly intervals")
    incremental_jdbc = (config["ingest_type"] == "jdbc"
                        and config["source"].get("extract", {}).get("load_mode") == "incr")
    # Cron's minute/hour is a trigger delay, not an incremental data boundary.
    if config["ingest_type"] == "cdc" or incremental_jdbc:
        local = local.replace(minute=0, second=0, microsecond=0)
        if frequency != "hourly":
            local = local.replace(hour=0)
        if frequency == "weekly":
            local -= timedelta(days=local.weekday())
        elif frequency == "monthly":
            local = local.replace(day=1)
        start = local
        if frequency == "monthly":
            end = local.replace(year=local.year + (local.month == 12), month=local.month % 12 + 1)
        else:
            end = local + timedelta(hours=1 if frequency == "hourly" else (168 if frequency == "weekly" else 24))
    elif frequency == "weekly":
        local -= timedelta(days=local.weekday())
    result = {"start": start.astimezone(timezone.utc).isoformat(), "end": end.astimezone(timezone.utc).isoformat(),
              "partition_key": local.strftime(fmt), "timezone": config["schedule"]["timezone"]}
    if daily_cdc:
        result.update(source_start_hour=local.strftime("%Y%m%d00"),
                      source_end_hour=(local + timedelta(hours=23)).strftime("%Y%m%d%H"))
    return result
