"""Import a reviewed JSON export. Dry-run rolls back; --apply commits MySQL in batches."""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.db import session_factory
from app.services.schema_metadata_import import (
    DEFAULT_IMPORT_COMMIT_EVERY,
    DEFAULT_IMPORT_PROGRESS_EVERY,
    import_export,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export", type=Path)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument(
        "--commit-every",
        type=int,
        default=DEFAULT_IMPORT_COMMIT_EVERY,
        help=f"rows per MySQL commit when --apply (default: {DEFAULT_IMPORT_COMMIT_EVERY})",
    )
    parser.add_argument(
        "--progress-every",
        type=int,
        default=DEFAULT_IMPORT_PROGRESS_EVERY,
        help=f"print progress every N history/latest rows (default: {DEFAULT_IMPORT_PROGRESS_EVERY})",
    )
    args = parser.parse_args()
    if not args.export.is_file():
        raise FileNotFoundError(args.export)
    if args.apply and (type(args.commit_every) is not int or args.commit_every < 1):
        raise ValueError("--commit-every must be a positive int")
    if type(args.progress_every) is not int or args.progress_every < 1:
        raise ValueError("--progress-every must be a positive int")

    def on_progress(processed: int) -> None:
        print(f"已处理 {processed} 记录。", flush=True)

    factory = session_factory()
    with factory() as db:
        if args.apply:
            report = import_export(
                db,
                args.export,
                commit_every=args.commit_every,
                progress_every=args.progress_every,
                on_progress=on_progress,
            )
        else:
            try:
                report = import_export(
                    db,
                    args.export,
                    commit_every=None,
                    progress_every=args.progress_every,
                    on_progress=on_progress,
                )
            finally:
                db.rollback()
    print(json.dumps(dict(report, committed=args.apply), ensure_ascii=False, indent=2))
    return 2 if report["latest_skipped"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
