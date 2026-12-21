from functools import lru_cache

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    mysql_dsn: str = "mysql+pymysql://cdc:password@127.0.0.1:3306/lute_cdc_metadata"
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

    oss_endpoint: str = ""
    oss_bucket: str = ""
    oss_region: str = "cn-hangzhou"
    oss_workspace_name: str = ""

    starrocks_host: str = ""
    starrocks_port: int = 9030
    starrocks_user: str = "root"
    starrocks_password: str = ""
    starrocks_db: str = "ingestion_cdc"
    # DWD 目标库（business_db）可选库列表，逗号分隔，顺序即下拉顺序（第一项为默认）；空则回退 STARROCKS_DB。
    dwd_business_dbs: str = ""
    # 把就绪行同步到 StarRocks ods_cdc_partition_readiness。默认关；Schema 查询只依赖 STARROCKS_HOST。
    starrocks_sync_readiness: bool = False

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
    # 判据：最近 source_stall_minutes 分钟窗口内 binlog file/pos 未推进。
    # 前提：源端须配 heartbeat.interval.ms（空闲库靠心跳推进 pos），否则空闲库会误判；
    # 建议 >= 2×OFFSET_INTERVAL_SEC，且远大于心跳间隔。启动时校验并告警。
    source_stall_minutes: int = 10
    # 停滞监测间隔（秒）。
    source_stall_interval_sec: int = 60
    # 同一停滞周期内最大自动重启次数。默认 1：重启一次仍不恢复，多次重启基本无效，直接告警；
    # 置 0 则只告警不重启。
    source_stall_restart_max: int = 1
    # 重启后观察窗（秒）：给重启后的连接器重新拉流的时间，窗内不重复动作、不告警。
    source_stall_restart_grace_sec: int = 600
    # 重启前校验位点是否已滑出源库 binlog 保留窗口（SHOW BINARY LOGS 首行）。
    # 已滑出时按该位点重启必触发 Error 1236 并全量重做，故拒绝重启只告警。
    source_stall_purge_guard: bool = True
    # 位点恢复推进并持续该秒数后复位重启计数（防抖，避免反复停滞绕过上限）。
    source_stall_reset_after_sec: int = 900

    # 告警先持久化 MySQL，再推送飞书自定义机器人；URL 为空时仅持久化并写日志。
    alert_enabled: bool = True
    feishu_webhook_url: str = ""
    feishu_webhook_secret: str = ""
    feishu_webhook_timeout_sec: float = 5.0
    # 兼容旧部署的环境变量；新部署请使用 FEISHU_WEBHOOK_*。
    alert_webhook_url: str = ""
    alert_webhook_timeout_sec: float = 5.0
    # 小时结束后的落地宽限（秒）。不再 List OSS；now >= hour_end + quiet_window_sec 即 quiet_window_passed。
    # Signal① 3.1 对照该时刻源库 master file/pos。
    # IANA：国内 Dataphin 常用 Asia/Shanghai，美东 America/New_York。须与 Sink timezone、OSS hr=、调度 bizdate/bizhour 一致。
    partition_timezone: str = "Asia/Shanghai"
    catalog_cache_ttl_sec: int = 30
    status_cache_ttl_sec: int = 35
    status_stale_sec: int = 180
    connect_status_concurrency: int = 8

    # Dataphin OpenAPI（创建/提交/发布、查询已有节点、下线）。未配置 AK/租户/项目时不入队。
    dataphin_enabled: bool = False
    dataphin_endpoint: str = "dataphin-public.cn-hangzhou.aliyuncs.com"
    # 私有化 OpenAPI 自签证书时跳过 TLS 校验。仅内网可信环境。
    dataphin_ignore_ssl: bool = False
    dataphin_access_key_id: str = ""
    dataphin_access_key_secret: str = ""
    dataphin_tenant_id: int = 0
    dataphin_project_id: int = 0
    # 控制台域名（周期任务节点深链）。空则列表 ops_url 为 null。不要填 OpenAPI Endpoint。
    dataphin_console_base: str = ""
    dataphin_console_env: str = "PROD"
    # 计算任务目录根（菜单树 codeManage）。库级任务在 {ingestion_dir}/cdc-{instance}/{schema}，
    # 实例级 schema ingestion 在 {ingestion_dir}/cdc-{instance}，DWD 就绪检测在 {readiness_dir}/cdc-{instance}/{schema}。
    dataphin_ingestion_dir: str = "/ingestion"
    dataphin_readiness_dir: str = "/readiness"
    # Python 任务执行引擎与任务队列轮询间隔。
    dataphin_python_engine: str = "PYTHON3_11"
    dataphin_task_interval_sec: int = 30
    # Dataphin 执行失败重试（不是本地任务队列重试）。每组必须同时配置；
    # 都不配置则不传 ExecuteRerunConfig，保留任务当前策略。间隔按 OpenAPI 原值传递。
    dataphin_ingestion_retry_interval: int | None = Field(default=None, gt=0)
    dataphin_ingestion_retry_times: int | None = Field(default=None, ge=0)
    dataphin_readiness_retry_interval: int | None = Field(default=None, gt=0)
    dataphin_readiness_retry_times: int | None = Field(default=None, ge=0)
    # 计算模板节点 Id（控制台 /dev/batchTemplate/{id}）。创建/提交绑 OfflineCodeTemplateId，必填。
    dataphin_tpl_schema_ingestion_id: str = ""
    dataphin_tpl_schema_evolve_id: str = ""
    dataphin_tpl_ods_load_id: str = ""
    dataphin_tpl_dwd_load_id: str = ""
    dataphin_tpl_dwd_readiness_id: str = ""
    # 仅存量 stg_load 行重试用；新 DAG 不再创建 stg 任务。
    dataphin_tpl_stg_load_id: str = ""
    # 小时配置支持 0 M * * * ? 或起点写法 0 M 0 * * ?（M=0..59）。
    # 提交起点 cron + 外层 HOURLY；CustomScheduleConfig.SchedulePeriod=DAY（每天重复时间段）。
    # 完整时间段 00:M~23:M，Interval=60、IntervalUnit=MINUTE。
    # 小时 cron 不支持其他复杂规则；OpenAPI 不引用调度模板。
    dataphin_hourly_cron: str = "0 10 * * * ?"
    # Mysql-CDC-DWD 就绪检测调度（cur/chain/hi/hf）
    dataphin_dwd_readiness_cron: str = "0 15 * * * ?"
    # Mysql-CDC-DWD 就绪检测调度(天)（di/df）
    dataphin_dwd_readiness_day_cron: str = "0 15 0 * * ?"
    # 租户虚拟根节点输出名（virtual_root_node_<DagId数字>）。空则从 TaskInfo.DagId 推导。
    dataphin_root_node_output: str = ""

    auth_enabled: bool = True
    auth_secret: str = "change-me-in-prod"
    # 源仓密码 / connector secret 落库密钥。空则回退 AUTH_SECRET。轮转后旧密文无法解密。
    credential_secret: str = ""
    auth_token_ttl_sec: int = 604800
    # 审批执行心跳超时；进程中断且心跳停止后将 executing 恢复为 failed。
    approval_execution_timeout_sec: int = 900
    auth_bootstrap_user: str = "admin"
    auth_bootstrap_password: str = "admin"
    auth_bootstrap_display_name: str = "管理员"

    # SSO：前端 iframe 扫码后携带 ERP JWT；后端向 ERP 二次验证，不另签平台 token。
    erp_api_base_url: str = ""
    erp_query_current_user_info_path: str = "/api/luteos/member/queryCurrentUserInfo"
    erp_timeout_seconds: float = 10.0
    erp_ignore_ssl: bool = False
    erp_token_header_name: str = "Authorization"
    erp_token_scheme: str = "Bearer"
    # 本地无对应用户时，按 ERP 邮箱自动开通 CDC 账号（仅 INSERT，不接管已有 username）。
    erp_auto_provision: bool = True
    # 会话缓存命中后仍定期回源 ERP，缩短 token 吊销窗口。
    erp_session_revalidate_sec: float = 300.0
    erp_login_rate_limit: int = 30
    erp_login_rate_window_sec: float = 60.0

    @model_validator(mode="after")
    def validate_dataphin_retry_config(self) -> "Settings":
        for task_group in ("ingestion", "readiness"):
            prefix = f"dataphin_{task_group}_retry"
            interval = getattr(self, f"{prefix}_interval")
            times = getattr(self, f"{prefix}_times")
            if (interval is None) != (times is None):
                raise ValueError(
                    f"{prefix.upper()}_INTERVAL and {prefix.upper()}_TIMES "
                    "must be configured together"
                )
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()
