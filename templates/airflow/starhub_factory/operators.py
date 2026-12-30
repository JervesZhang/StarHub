"""Importable operator class for Airflow DAG serialization and worker execution."""
import importlib

from airflow.sdk import BaseOperator

from .contract import validate_config


class StarHubRuntimeOperator(BaseOperator):
    template_fields = ("config", "runtime_module")
    template_fields_renderers = {"config": "json"}

    def render_template_fields(self, context, jinja_env=None):
        # The published payload is immutable. JDBC window macros are resolved by
        # the Airflow extraction task, not arbitrary Jinja on credentials/SQL/config.
        return None

    def __init__(self, *, config, runtime_module, **kwargs):
        super().__init__(**kwargs)
        self.config = config
        self.runtime_module = runtime_module

    def execute(self, context):
        config = validate_config(self.config)
        if not config["enabled"]:
            raise RuntimeError("disabled config cannot execute")
        # runtime_module comes ONLY from the reviewed Python deployment entrypoint.
        runtime = importlib.import_module(self.runtime_module)
        if self.task_id == "jdbc_extract":
            jdbc = importlib.import_module(self.runtime_module + ".jdbc")
            return jdbc.extract(config, context, runtime.deployment())
        adapter = runtime.ADAPTERS[config["template_name"]]
        if getattr(adapter, "accepted", False) is not True:
            raise RuntimeError("runtime adapter is UNWIRED/NOT_ACCEPTED")
        return adapter.execute(config=config, context=context)
