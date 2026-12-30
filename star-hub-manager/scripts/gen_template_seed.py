"""Generate SQL seed for cdc_connector_template from templates/kafka-connector.

Refresh only the embedded seed block in sql/mysql_schema.sql.
"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TPL_DIR = ROOT.parent / "templates" / "kafka-connector"
SCHEMA = ROOT / "sql" / "mysql_schema.sql"

BEGIN = "-- BEGIN cdc_connector_template seed"
END = "-- END cdc_connector_template seed"

ROLES = {
    "source": "cdc2kafka-${instance_name}-${schema}.json",
    "source_instance": "cdc2kafka-${instance_name}.json",
    "source_init": "cdc2kafka-init-${instance_name}-${schema}.json",
    "sink": "kafka2s3-${instance_name}-${schema}.json",
    "schema_sink": "kafka2s3-schema_changes.json",
}


def mysql_escape(s: str) -> str:
    # JSON 反斜杠再经 SQL 字符串解析一层，须写成 \\\\ 才能落到合法 \\.
    return s.replace("\\", "\\\\").replace("'", "''")


def insert_stmts() -> list[str]:
    out: list[str] = []
    for role, filename in ROLES.items():
        doc = json.loads((TPL_DIR / filename).read_text(encoding="utf-8"))
        cfg = json.dumps(doc["config"], ensure_ascii=False, separators=(",", ":"))
        name_pattern = str(doc.get("name") or "")
        remark = f"seeded from {filename}"
        out.append(
            "INSERT INTO cdc_connector_template "
            "(name, role, name_pattern, config_json, remark, created_by, updated_by) "
            f"VALUES ('{role}', '{role}', '{mysql_escape(name_pattern)}', "
            f"CAST('{mysql_escape(cfg)}' AS JSON), '{mysql_escape(remark)}', "
            "'system', 'system') "
            "ON DUPLICATE KEY UPDATE name = name;"
        )
    return out


def seed_block() -> str:
    lines = [
        BEGIN,
        "-- 与 templates/kafka-connector 对齐；ON DUPLICATE KEY 不覆盖已有 config",
        "-- CAST AS JSON 前 SQL 会再解析一层反斜杠，regex 须四反斜杠",
        *insert_stmts(),
        END,
    ]
    return "\n".join(lines) + "\n"


def main() -> None:
    text = SCHEMA.read_text(encoding="utf-8")
    if text.count(BEGIN) != 1 or text.count(END) != 1 or text.index(BEGIN) > text.index(END):
        raise ValueError("expected one ordered connector seed block in mysql_schema.sql")
    start = text.index(BEGIN)
    end = text.index(END) + len(END)
    updated = text[:start] + seed_block().rstrip() + text[end:]
    if updated != text:
        SCHEMA.write_text(updated, encoding="utf-8", newline="\n")
    print(f"refreshed seed block in {SCHEMA.name}")


if __name__ == "__main__":
    main()
