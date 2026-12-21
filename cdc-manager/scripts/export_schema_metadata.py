"""Export legacy StarRocks schema metadata to reviewed import JSON."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.services.schema_metadata_export import (
    DEFAULT_EXPORT_BATCH_SIZE,
    export_legacy_starrocks_metadata_to_path,
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "output",
        type=Path,
        help="UTF-8 JSON path for reviewed import (history/latest; registry always [])",
    )
    parser.add_argument(
        "--meta-db",
        default=None,
        help="StarRocks metadata database (default: STARROCKS_DB / ingestion_cdc)",
    )
    parser.add_argument("--instance", dest="instance_name", default=None)
    parser.add_argument("--database", "--schema", dest="database_name", default=None)
    parser.add_argument("--table", dest="table_name", default=None)
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_EXPORT_BATCH_SIZE,
        help=f"StarRocks page size (default: {DEFAULT_EXPORT_BATCH_SIZE})",
    )
    args = parser.parse_args()

    report = export_legacy_starrocks_metadata_to_path(
        args.output,
        meta_db=args.meta_db,
        instance_name=args.instance_name,
        database_name=args.database_name,
        table_name=args.table_name,
        batch_size=args.batch_size,
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 2 if report["latest_warnings"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
