"""Deterministic read/projection SQL; no credentials or service calls."""
import re
from datetime import datetime
from zoneinfo import ZoneInfo

from .contracts import identifier
from .cdc_core.contracts import dtype, ident, literal, table
from .cdc_core.loading_sql import dwd_current_select


def window_sql(text, interval, timezone=None):
    for key in ("start", "end"):
        moment = datetime.fromisoformat(interval[key])
        if timezone:
            moment = moment.astimezone(ZoneInfo(timezone))
        stamp = moment.strftime("%Y-%m-%d %H:%M:%S")
        text = text.replace("{{ window_" + key + " }}", stamp).replace("{{window_" + key + "}}", stamp)
    if "{{" in text or "}}" in text:
        raise ValueError("unresolved extraction window macro")
    if any(x in text for x in (";", "--", "/*", "*/")) or re.search(
            r"\b(insert|update|delete|drop|alter|truncate|create|grant|revoke|replace|into|outfile)\b", text, re.I):
        raise ValueError("read-only extraction expression required")
    return text


def jdbc_query(config, interval, binding):
    extract = config["source"]["extract"]
    database = identifier(binding["database"])
    if extract.get("schema", database) != database:
        raise ValueError("JDBC database escapes fixed connection binding")
    if extract.get("mode") == "sql":
        sql = extract.get("sql", "")
        if extract.get("load_mode") == "incr" and not all(re.search(r"\{\{\s*window_" + k + r"\s*\}\}", sql) for k in ("start", "end")):
            raise ValueError("incremental SQL requires both explicit window macros")
        query = window_sql(sql, interval, binding["timezone"])
        if not re.match(r"\s*select\b", query, re.I):
            raise ValueError("JDBC query must start with SELECT")
        for match in re.finditer(r"\b(?:from|join)\s+`?(\w+)`?\s*\.\s*`?(\w+)`?", query, re.I):
            if match[1] != database:
                raise ValueError("JDBC query crosses fixed database")
        return query
    source_table = identifier(extract.get("source_table") or extract.get("table"))
    projections = []
    for item in extract.get("columns", []):
        if item.get("selected") is False:
            continue
        name = identifier(item.get("out_name") or item.get("name"))
        source_name = item.get("src_name") or item.get("name")
        expression = (source_name if item.get("expr") is True else
                      item.get("expression") or (item.get("expr") if isinstance(item.get("expr"), str) else None) or
                      ident(identifier(source_name)))
        if not isinstance(expression, str) or re.search(r"\b(select|from|join)\b", expression, re.I):
            raise ValueError("table projection must be a scalar read expression")
        projections.append(window_sql(expression, interval, binding["timezone"]) + " AS " + ident(name))
    where = window_sql(extract.get("where", ""), interval, binding["timezone"])
    if re.search(r"\b(select|from|join)\b", where, re.I):
        raise ValueError("table filter must not introduce another relation")
    if extract.get("load_mode") == "incr":
        column = ident(identifier(extract.get("incremental_column")))
        stamps = {k: literal(datetime.fromisoformat(interval[k]).astimezone(ZoneInfo(binding["timezone"])).strftime("%Y-%m-%d %H:%M:%S")) for k in ("start", "end")}
        bound = f"{column}>={stamps['start']} AND {column}<{stamps['end']}"
        where = f"({where}) AND ({bound})" if where else bound
    return f"SELECT {','.join(projections) or '*'} FROM {ident(database)}.{ident(source_table)}" + (" WHERE " + where if where else "")


def registered_columns(config):
    aliases = {"VARCHAR": "STRING", "TEXT": "STRING", "DATETIME": "TIMESTAMP", "LONG": "BIGINT",
               "INTEGER": "INT", "SHORT": "SMALLINT", "BYTE": "TINYINT"}
    columns = []
    for item in config["source"]["registered_schema"]:
        name = identifier(item["name"])
        if name.startswith("__"):
            raise ValueError("registered business column uses reserved namespace")
        typ = re.sub(r"\s+", "", item["type"].upper())
        if re.fullmatch(r"VARCHAR\([0-9]+\)", typ):
            typ = "STRING"
        typ = dtype(aliases.get(typ, typ))
        columns.append({"column_name": name, "target_type": typ,
                        "column_comment": item.get("comment", ""), "nullable": item.get("nullable", True)})
    return columns


def warehouse_query(source_fqn, columns, keys, *, mode, baseline, hour, timezone, track_columns=None):
    if not re.fullmatch(r"[0-9]{10}", baseline) or not re.fullmatch(r"[0-9]{10}", hour) or baseline > hour:
        raise ValueError("explicit complete-history baseline required")
    history = f"SELECT * FROM {table(source_fqn)} WHERE __landing_hour>={literal(baseline)} AND __landing_hour<={literal(hour)}"
    query = dwd_current_select(source_fqn, columns, keys)
    query = query.replace("FROM " + table(source_fqn) + "),", "FROM (" + history + ") AS fixed_history),", 1)
    if "AS fixed_history)," not in query:
        raise ValueError("shared replay generator changed")
    if mode == "cur":
        return query, "true", []
    names = [c["column_name"] for c in columns]
    if mode == "chain":
        pk = ",".join(ident(k) for k in keys)
        order = "__source_epoch,__source_file_number,__source_pos,__source_row"
        # Reuse the exact generation/carry logic of cur, retaining each event state.
        query = query.rsplit("WHERE __latest=1", 1)[0]
        cte, final = query.rsplit("\nSELECT ", 1)
        track = track_columns or [c for c in names if c not in keys]
        if not isinstance(track, list) or not set(track) <= set(names) or len(track) != len(set(track)):
            raise ValueError("chain track columns must be distinct verified business columns")
        pairs = [literal(n) + "," + ident(n) for n in track] + ["'__deleted',__is_deleted", "'__epoch',__source_epoch"]
        row_hash = "sha2(to_json(named_struct(" + ",".join(pairs) + "),map('ignoreNullFields','false')),256)"
        full = cte + f",\nhashed AS (SELECT *,{row_hash} AS __row_hash FROM carried),\n" + (
            f"changed AS (SELECT *,lag(__row_hash) OVER (PARTITION BY {pk} ORDER BY {order}) AS __previous_hash FROM hashed),\n"
            "versions AS (SELECT * FROM changed WHERE __previous_hash IS NULL OR __previous_hash<>__row_hash)\n")
        # Coordinates, rather than wall clock, provide deterministic tie-breaking for same-timestamp changes.
        selection = final.replace("FROM carried ", "FROM versions ")
        selection = selection.replace(" FROM versions ", f",__row_hash,concat_ws(':',cast(__source_epoch AS STRING),cast(__source_file_number AS STRING),cast(__source_pos AS STRING),cast(__source_row AS STRING)) AS __valid_from," +
            f"lead(concat_ws(':',cast(__source_epoch AS STRING),cast(__source_file_number AS STRING),cast(__source_pos AS STRING),cast(__source_row AS STRING))) OVER (PARTITION BY {pk} ORDER BY {order}) AS __valid_to FROM versions ")
        return full + "SELECT " + selection, "true", [("__row_hash", "STRING"), ("__valid_from", "STRING"), ("__valid_to", "STRING")]
    if mode not in {"hi", "di", "hf", "df"}:
        raise ValueError("unsupported warehouse mode")
    if mode in {"di", "df"} and hour[-2:] != "23":
        raise ValueError("daily warehouse mode requires the complete day-end hour")
    partition, value = ("__partition_key", hour[:8] if mode in {"di", "df"} else hour)
    select = f"SELECT state.*,{literal(value)} AS {ident(partition)} FROM ({query}) AS state"
    if mode in {"hi", "di"}:
        start = max(baseline, hour[:8] + "00") if mode == "di" else hour
        equality = " AND ".join(f"changed.{ident(k)}=state.{ident(k)}" for k in keys)
        select += f" WHERE EXISTS (SELECT 1 FROM {table(source_fqn)} AS changed WHERE changed.__landing_hour>={literal(start)} AND changed.__landing_hour<={literal(hour)} AND {equality})"
    return select, f"{ident(partition)}={literal(value)}", [(partition, "STRING")]
