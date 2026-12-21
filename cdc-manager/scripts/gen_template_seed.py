"""Generate SQL seed for cdc_connector_template from templates/kafka-connector.

Writes sql/mysql_seed_templates.sql and refreshes INSERT blocks in
mysql_schema.sql / mysql_alter_crypto.sql between markers.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TPL_DIR = ROOT.parent / "templates" / "kafka-connector"
SEED = ROOT / "sql" / "mysql_seed_templates.sql"
SCHEMA = ROOT / "sql" / "mysql_schema.sql"
ALTER = ROOT / "sql" / "mysql_alter_crypto.sql"

BEGIN = "-- BEGIN cdc_connector_template seed"
END = "-- END cdc_connector_template seed"

ROLES = {
    "source": "cdc2kafka-${instance_name}-${schema}.json",
    "source_instance": "cdc2kafka-${instance_name}.json",
    "source_init": "cdc2kafka-init-${instance_name}-${schema}.json",
    "sink": "kafka2oss-${instance_name}-${schema}.json",
    "schema_sink": "kafka2oss-schema_changes.json",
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


def replace_or_append(path: Path, block: str) -> None:
    text = path.read_text(encoding="utf-8")
    pat = re.compile(
        re.escape(BEGIN) + r".*?" + re.escape(END) + r"\n?",
        re.DOTALL,
    )
    if pat.search(text):
        # re.sub 会解析替换串中的反斜杠，必须用函数返回原文
        path.write_text(pat.sub(lambda _: block, text), encoding="utf-8")
        return
    # append before first CREATE TABLE after cdc_connector_template, or at EOF
    marker = "CREATE TABLE IF NOT EXISTS cdc_user"
    if marker in text:
        path.write_text(text.replace(marker, block + "\n" + marker, 1), encoding="utf-8")
    else:
        path.write_text(text.rstrip() + "\n\n" + block, encoding="utf-8")


def main() -> None:
    block = seed_block()
    SEED.write_text(
        "-- 系统 Connector 模板种子：与 templates/kafka-connector/*.json 对齐。\n"
        "-- 新环境：mysql_schema.sql 已内嵌；已有库可单独执行本文件。\n"
        "-- CAST AS JSON 前 SQL 会再解析一层反斜杠，regex 须四反斜杠。\n"
        "USE lute_cdc_metadata;\n\n"
        + "\n".join(insert_stmts())
        + "\n",
        encoding="utf-8",
    )
    replace_or_append(SCHEMA, block)
    replace_or_append(ALTER, block)
    print(f"wrote {SEED}")
    print(f"refreshed seed block in {SCHEMA.name}, {ALTER.name}")


if __name__ == "__main__":
    main()
