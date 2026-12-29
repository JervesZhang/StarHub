from functools import lru_cache
import re

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    mysql_dsn: str = "mysql+pymysql://starhub:password@127.0.0.1:3306/starhub_metadata"
    # 单进程最大连接数为 pool_size + max_overflow；多 worker 部署需再乘 worker 数。
    mysql_pool_size: int = Field(default=10, ge=1)
    mysql_max_overflow: int = Field(default=20, ge=0)
    mysql_pool_timeout_sec: float = Field(default=10.0, gt=0)
    mysql_pool_recycle_sec: int = Field(default=3600, ge=1)
    kafka_connect_url: str = "http://127.0.0.1:8083"
    kafka_bootstrap: str = ""
    # Topic 预建默认副本数；单 broker 环境设为 1。请求体 topic_replication 可覆盖。
    topic_replication_factor: int = Field(default=3, ge=1, le=16)
    # Connect 内部 offset topic（与 Worker offset.storage.topic 一致）。REST /offsets 不可用时回退扫描。
    connect_offsets_topic: str = "connect-offsets"
    connect_offsets_timeout_sec: int = 20
    schema_registry_url: str = ""
    connect_timeout_sec: int = 30
    # PUT /connectors/{name}/stop 同步等待 task 退出，单独放宽。
    connect_stop_timeout_sec: int = 120

    # 海外 Landing：workspace 与默认区域。Bucket / 认证来自已登记 S3 源。
    workspace_name: str = "starhub"
    aws_region: str = "ap-southeast-1"
    starhub_region: str = "singapore"
    starhub_env: str = "dev"

    # Databricks Unity Catalog。仓内结构查询依赖 warehouse HTTP path 或 SQL Engine。
    databricks_host: str = ""
    databricks_token: str = ""
    databricks_http_path: str = ""
    databricks_catalog: str = "starhub"
    databricks_ods_schema: str = "ods"
    databricks_binlog_schema: str = "ods"
    warehouse_schemas: str = "ods"

    # Airflow 3 Public API。MWAA 用部署环境默认 AWS 凭证调用 IAM create_web_login_token；自建环境用 /auth/token。
    # airflow_auth 为空时：配置了 airflow_mwaa_env_name 走 MWAA，否则走用户名密码。
    # 未配置时登记 DAG 仍写入控制面，查询运行返回 503。
    airflow_base_url: str = ""
    airflow_auth: str = ""
    airflow_mwaa_env_name: str = ""
    airflow_username: str = ""
    airflow_password: str = ""
    airflow_timeout_sec: float = 30.0
    # 独立 MWAA 部署桶，不复用业务 Landing 的 S3 源或凭证。
    airflow_dag_bucket: str = ""
    airflow_dag_prefix: str = "dags"
    airflow_dag_bucket_owner: str = ""
    airflow_dag_sync_interval_sec: int = Field(default=30, ge=5)
    airflow_dag_sync_batch_size: int = Field(default=50, ge=1, le=500)
    airflow_dag_parse_timeout_sec: int = Field(default=600, ge=60)
    release_worker_enabled: bool = True
    release_worker_interval_sec: int = Field(default=5, ge=1)
    release_worker_batch_size: int = Field(default=20, ge=1, le=500)
    release_worker_lease_sec: int = Field(default=120, ge=30)
    release_worker_max_attempts: int = Field(default=10, ge=1, le=100)
    dag_status_sync_enabled: bool = True
    audit_enabled: bool = True
    audit_request_body_limit: int = Field(default=4096, ge=0, le=65536)

    # done 等待超时（秒）。waiting 未超时；missing 超时缺失。
    done_wait_timeout_sec: int = Field(default=1800, ge=60)
    done_alert_grace_minutes: int = Field(default=30, ge=0)

    status_interval_sec: int = 30
    offset_interval_sec: int = 300
    # Kafka 位点时序表与 binlog 历史表保留天数（cdc_consumer_offset / cdc_binlog_offset_history）。
    offset_history_retention_days: int = 30
    quiet_window_sec: int = 300
    # 就绪评估与位点采集同节拍：每轮采集 commit 后立即评估，保证判定读到本轮最新样本。
    # 起评闸：分区时区墙钟分钟 >= readiness_eval_start_minute 才评上一小时；取值 0<=start<60，
    # 建议 >= QUIET_WINDOW_SEC/60，否则静默窗未过会写入 quiet_window_passed=0 的中间态行。
    readiness_eval_start_minute: int = 5
    # 评估节流（分钟）：0=每个采集节拍都评（就绪时延最小，写入量 = OFFSET_INTERVAL_SEC 的倒数）。
    readiness_eval_interval_min: int = 0
    # ts_sec 为 binlog 事件时间：落后不超过该秒视为已追上，不必查源库位点。
    snapshot_source_catchup_sec: int = 300
    # 跨文件时 file/pos 缺口不超过该字节才算追上。同文件且缺口小于同文件容差已视为追上
    #（心跳推进 file/pos 但不刷新 ts_sec）。
    snapshot_source_catchup_bytes: int = 4194304
    # 接入队列（新建库虚拟任务 / 加表 / 全量初始化）轮询间隔。
    onboard_task_interval_sec: int = 15
    # running 任务在 init connector 启动前不可被 recover 判失败的宽限（覆盖预建 Topic / PUT）。
    onboard_task_stale_sec: int = 180
    # 初始化 connector 运行状态监测间隔：本轮清空 offsets 后新写入的位点无 snapshot=true 即 stop。
    init_monitor_interval_sec: int = 60
    # 轮次启动后的最小观察期（秒）：期内不判定完成，避免刚启动的快照被误判 stop。
    init_monitor_min_age_sec: int = 120

    # ── 源连接器 binlog 停滞自愈 ──────────────────────────────────────────────
    source_stall_minutes: int = 10
    source_stall_interval_sec: int = 60
    source_stall_restart_max: int = 1
    source_stall_restart_grace_sec: int = 600
    source_stall_purge_guard: bool = True
    source_stall_reset_after_sec: int = 900

    # 告警先持久化 MySQL，再推送飞书自定义机器人；URL 为空时仅持久化并写日志。
    alert_enabled: bool = True
    feishu_webhook_url: str = ""
    feishu_webhook_secret: str = ""
    feishu_webhook_timeout_sec: float = 5.0
    alert_webhook_url: str = ""
    alert_webhook_timeout_sec: float = 5.0
    # IANA：海外默认 Asia/Singapore。须与 Sink timezone、S3 hr= 一致。
    partition_timezone: str = "Asia/Singapore"
    catalog_cache_ttl_sec: int = 30
    status_cache_ttl_sec: int = 35
    status_stale_sec: int = 180
    connect_status_concurrency: int = 8

    auth_enabled: bool = True
    auth_secret: str = "change-me-in-prod"
    credential_secret: str = ""
    auth_token_ttl_sec: int = 604800
    approval_execution_timeout_sec: int = 900
    auth_bootstrap_user: str = "admin"
    auth_bootstrap_password: str = "admin"
    auth_bootstrap_display_name: str = "管理员"

    erp_api_base_url: str = ""
    erp_query_current_user_info_path: str = "/api/luteos/member/queryCurrentUserInfo"
    erp_timeout_seconds: float = 10.0
    erp_ignore_ssl: bool = False
    erp_token_header_name: str = "Authorization"
    erp_token_scheme: str = "Bearer"
    erp_auto_provision: bool = True
    erp_session_revalidate_sec: float = 300.0
    erp_login_rate_limit: int = 30
    erp_login_rate_window_sec: float = 60.0

    @property
    def oss_workspace_name(self) -> str:
        return self.workspace_name

    @property
    def oss_bucket(self) -> str:
        return ""

    @property
    def oss_endpoint(self) -> str:
        return ""

    @property
    def oss_region(self) -> str:
        return self.aws_region

    @property
    def starrocks_host(self) -> str:
        return ""

    @property
    def starrocks_port(self) -> int:
        return 9030

    @property
    def starrocks_user(self) -> str:
        return ""

    @property
    def starrocks_password(self) -> str:
        return ""

    @property
    def starrocks_db(self) -> str:
        return self.databricks_ods_schema

    @property
    def dwd_business_dbs(self) -> str:
        return self.warehouse_schemas

    @property
    def starrocks_sync_readiness(self) -> bool:
        return False

    @property
    def dataphin_enabled(self) -> bool:
        return False

    @property
    def dataphin_task_interval_sec(self) -> int:
        return 30

    @model_validator(mode="after")
    def validate_starhub_defaults(self) -> "Settings":
        if not (self.partition_timezone or "").strip():
            raise ValueError("PARTITION_TIMEZONE is empty")
        if self.airflow_dag_bucket:
            if not re.fullmatch(r"[A-Za-z0-9_-]+", self.starhub_env):
                raise ValueError("STARHUB_ENV must be a safe config directory name")
            if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", self.airflow_dag_bucket):
                raise ValueError("AIRFLOW_DAG_BUCKET must be an S3 bucket name")
            if not re.fullmatch(r"[\w-]+(?:/[\w-]+)*/?", self.airflow_dag_prefix):
                raise ValueError("AIRFLOW_DAG_PREFIX must be a relative DAG folder")
            if self.airflow_dag_bucket_owner and not re.fullmatch(r"[0-9]{12}", self.airflow_dag_bucket_owner):
                raise ValueError("AIRFLOW_DAG_BUCKET_OWNER must be an AWS account ID")
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()

