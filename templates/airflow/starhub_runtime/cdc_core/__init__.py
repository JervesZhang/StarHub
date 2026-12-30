"""Shared, unchanged CDC validation/evolution code; packaged from its canonical source."""
from pathlib import Path

if not (Path(__file__).parent / "schema_ingestion.py").is_file():
    # Source checkout only. The release builder copies the explicit dependency allowlist here.
    __path__ = [str(Path(__file__).parents[3] / "databricks" / "overseas_cdc")]
