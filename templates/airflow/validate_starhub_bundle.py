"""Validate the local deploy bundle without contacting any environment."""
import argparse
import compileall
from pathlib import Path

from starhub_factory import load_configs

parser = argparse.ArgumentParser()
parser.add_argument("--config-dir", type=Path)
args = parser.parse_args()
root = Path(__file__).parent
entrypoint = root / "starhub_dags.py"
content = entrypoint.read_bytes().lower()
if b"airflow" not in content or b"dag" not in content:
    raise SystemExit("entrypoint is not discoverable by Airflow's default safe mode")
if not compileall.compile_file(entrypoint, quiet=1):
    raise SystemExit("entrypoint compilation failed")
if not compileall.compile_dir(root / "starhub_factory", quiet=1):
    raise SystemExit("bundle compilation failed")
if not compileall.compile_dir(root / "starhub_runtime", quiet=1):
    raise SystemExit("runtime compilation failed")
for path in (root / "code_bootstrap.py", root / "release_code.py", root / "recover_starhub_execution.py",
             root / "starhub_monthly_timetable.py",
             root / "validate_starhub_airflow.py", root / "validate_starhub_spark.py",
             root.parent / "databricks/starhub_job.py"):
    if not compileall.compile_file(path, quiet=1):
        raise SystemExit(f"tool/notebook compilation failed: {path.name}")
source = root.parent.parent / "star-hub-manager" / "app" / "dag_config_contract.py"
if source.is_file() and source.read_bytes() != (root / "starhub_factory" / "contract.py").read_bytes():
    raise SystemExit("Manager and Factory config contracts differ")
if args.config_dir:
    configs = load_configs(args.config_dir)
    print(f"Validated {len(configs)} local configs")
else:
    print("Bundle syntax/discovery/contract parity OK; runtime/vendor acceptance NOT performed")
