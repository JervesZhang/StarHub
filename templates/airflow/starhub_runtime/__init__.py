"""Built-in Databricks Job adapters. All network and credentials are task-runtime only."""
from pathlib import Path
import json

from .contracts import validate_deployment, validate_runtime_config


def deployment():
    return validate_deployment(json.loads((Path(__file__).parent / "deployment.json").read_text(encoding="utf-8")))


class JobAdapter:
    accepted = True  # Implemented adapter; this is not an environment acceptance certificate.

    def __init__(self, name):
        self.name = name

    def validate_config(self, config):
        if config["template_name"] != self.name:
            raise ValueError("adapter/template mismatch")
        return validate_runtime_config(config, deployment())

    def execute(self, *, config, context):
        from .execution import execute_and_report, services
        spec = deployment()
        validate_runtime_config(config, spec)
        with services(spec) as clients:
            return execute_and_report(config, context, spec, **clients)


ADAPTERS = {name: JobAdapter(name) for name in (
    "cdc_schema_load", "cdc_binlog_load", "cdc_ods_load", "jdbc_ods_load", "collect_ods_load")}
