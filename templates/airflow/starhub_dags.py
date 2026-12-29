"""Airflow DAG entrypoint, deployed through approved CI/CD.

Keep the Airflow/DAG discovery markers here for default safe-mode scanning.
Config reads are local; no S3/API at parse.
"""
import importlib
import os
from pathlib import Path

if __package__:
    from .starhub_factory import build_dags, load_configs
else:
    from starhub_factory import build_dags, load_configs

# The module is part of the reviewed code deployment, not supplied by a job's JSON.
# No adapter means no DAG registration, rather than a false-success placeholder.
_runtime_module = os.environ.get("STARHUB_FACTORY_RUNTIME_MODULE",
                                 f"{__package__}.starhub_runtime" if __package__ else "starhub_runtime")
if _runtime_module:
    _runtime = importlib.import_module(_runtime_module)
    _env = os.environ["STARHUB_ENV"]
    if not _env or any(ch not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for ch in _env):
        raise ValueError("invalid STARHUB_ENV")
    _root = Path(__file__).parents[2] if __package__ else Path(__file__).parent
    _directory = _root / "configs" / _env / "current"
    globals().update(build_dags(load_configs(_directory), _runtime.ADAPTERS, runtime_module=_runtime_module))
