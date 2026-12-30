"""Importable operator class for Airflow DAG serialization and worker execution."""
import importlib

from airflow.sdk import BaseOperator, BaseSensorOperator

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


def schema_failed(context):
    task = context["task"]
    runtime = importlib.import_module(task.runtime_module)
    execution = importlib.import_module(task.runtime_module + ".execution")
    spec = runtime.deployment()
    storage, _ = execution.evidence_clients(spec)
    interval = execution.interval_for(task.config, context)
    storage.immutable(execution.schema_failure_key(spec, task.config, interval), {"failed": True})


class SchemaReadySensor(BaseSensorOperator):
    template_fields = ("config", "runtime_module")

    def __init__(self, *, config, runtime_module, **kwargs):
        super().__init__(**kwargs)
        self.config = config
        self.runtime_module = runtime_module

    def render_template_fields(self, context, jinja_env=None):
        return None

    def poke(self, context):
        runtime = importlib.import_module(self.runtime_module)
        execution = importlib.import_module(self.runtime_module + ".execution")
        spec = runtime.deployment()
        storage, kms = execution.evidence_clients(spec)
        config = validate_config(self.config)
        return execution.schema_ready(storage, kms, spec, config, execution.interval_for(config, context))

    def execute(self, context):
        from airflow.sdk.exceptions import AirflowRescheduleException
        try:
            return super().execute(context)
        except AirflowRescheduleException:
            raise
        except Exception:
            self.log.exception("Schema dependency failed for %s", self.config["dag_id"])
            from airflow.sdk import Variable
            from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
            spec = importlib.import_module(self.runtime_module).deployment()
            try:
                topic = Variable.get("starhub_schema_alert_topic_arn")
                sns = AwsBaseHook(aws_conn_id=spec["aws_connection_id"], client_type="sns",
                                  region_name=spec["aws_region"]).get_conn()
                sns.publish(TopicArn=topic, Subject="StarHub Schema dependency failed",
                            Message=f"{self.config['dag_id']} {context['run_id']} {context['data_interval_start']}")
            except Exception:
                self.log.exception("Schema alert delivery failed")
            raise
