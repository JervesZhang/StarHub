"""ODS 表名与 Airflow DAG id 生成。"""

from __future__ import annotations

import re

_ILLEGAL = re.compile(r"[^a-zA-Z0-9_]")

# incr: hi/di/wi/mi；full: hf/df/wf/mf
_MOD = {
    ("incr", "hourly"): "hi",
    ("incr", "daily"): "di",
    ("incr", "weekly"): "wi",
    ("incr", "monthly"): "mi",
    ("full", "hourly"): "hf",
    ("full", "daily"): "df",
    ("full", "weekly"): "wf",
    ("full", "monthly"): "mf",
}


def sanitize_ident(value: str) -> str:
    """名称中的非法字符替换为下划线。"""
    text = _ILLEGAL.sub("_", (value or "").strip())
    return text.strip("_") or "x"


def load_mod(load_mode: str, frequency: str) -> str:
    mode = (load_mode or "").strip().lower()
    if mode == "inc":
        mode = "incr"
    freq = (frequency or "").strip().lower()
    key = (mode, freq)
    if key not in _MOD:
        raise ValueError(f"unsupported load_mode/frequency: {load_mode}/{frequency}")
    return _MOD[key]


def cdc_binlog_ods(schema: str, table: str, instance: str) -> str:
    return (
        f"ods_{sanitize_ident(schema)}__{sanitize_ident(table)}_"
        f"{sanitize_ident(instance)}_hi"
    )


def cdc_warehouse_ods(schema: str, table: str, instance: str, mode: str) -> str:
    return (
        f"ods_cdc_{sanitize_ident(schema)}__{sanitize_ident(table)}_"
        f"{sanitize_ident(instance)}_{sanitize_ident(mode)}"
    )


def jdbc_ods(src_schema: str, src_table: str, src_region: str, load_mode: str, frequency: str) -> str:
    mod = load_mod(load_mode, frequency)
    return (
        f"ods_jdbc_{sanitize_ident(src_schema)}__{sanitize_ident(src_table)}_"
        f"{sanitize_ident(src_region)}_{mod}"
    )


def api_ods(source_type: str, source_name: str, table: str, module: str, load_mode: str, frequency: str) -> str:
    kind = (source_type or "api").strip().lower()
    if kind not in ("api", "crawler"):
        raise ValueError(f"unsupported source_type: {source_type}")
    mod = load_mod(load_mode, frequency)
    prefix = "ods_api" if kind == "api" else "ods_crawler"
    return (
        f"{prefix}_{sanitize_ident(source_name)}__{sanitize_ident(table)}_"
        f"{sanitize_ident(module)}_{mod}"
    )


def cdc_job_id(instance: str, schema: str) -> str:
    return f"{instance}.{schema}"


def job_run_kinds(ingest_type: str) -> tuple[str, ...]:
    """按接入类型返回该任务的 run_kind。全部入湖，不登记 done_ready。"""
    if ingest_type == "cdc":
        return ("schema_load", "binlog_load", "ods_load")
    return ("ods_load",)


def jdbc_dag_id(ods_table: str) -> str:
    """湖仓同步 DAG id 等于数仓表名。"""
    return ods_table


def cdc_dags(
    instance: str,
    schema: str,
    tables: list[str],
    dwd_modes: list[tuple[str, str]],
) -> list[dict[str, str]]:
    """CDC DAG：{instance}.schema → binlog 表名 → 数仓表名。"""
    rows: list[dict[str, str]] = [
        {
            "dag_id": f"{instance}.schema",
            "run_kind": "schema_load",
            "ods_table": "",
            "subtitle": instance,
        }
    ]
    for table in tables:
        binlog = cdc_binlog_ods(schema, table, instance)
        rows.append(
            {
                "dag_id": binlog,
                "run_kind": "binlog_load",
                "ods_table": binlog,
                "subtitle": binlog,
            }
        )
    for table, mode in dwd_modes:
        if not mode or mode == "none":
            continue
        ods = cdc_warehouse_ods(schema, table, instance, mode)
        rows.append(
            {
                "dag_id": ods,
                "run_kind": "ods_load",
                "ods_table": ods,
                "subtitle": ods,
            }
        )
    return rows


def lake_dags(ods_table: str) -> list[dict[str, str]]:
    """湖仓同步 / 二三方采集只登记一条数仓表名 DAG。"""
    return [
        {
            "dag_id": ods_table,
            "run_kind": "ods_load",
            "ods_table": ods_table,
            "subtitle": ods_table,
        }
    ]


def jdbc_dags(ods_table: str) -> list[dict[str, str]]:
    return lake_dags(ods_table)


def api_dags(ods_table: str) -> list[dict[str, str]]:
    return lake_dags(ods_table)
