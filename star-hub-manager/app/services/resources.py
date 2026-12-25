from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import CdcRole, CdcRolePermission


_NON_DELEGABLE_RESOURCE_KEYS = {
    "menu.role_access",
    "tab.role_access.roles",
    "tab.role_access.users",
    "tab.role_access.permissions",
    "action.approval.approve",
    "action.approval.reject",
    "action.user.query",
    "action.user.role_update",
    "action.permission.query",
    "action.permission.reset",
    "action.permission.update",
    "action.role.query",
    "action.role.create",
    "action.role.update",
    "action.role.delete",
}


@dataclass(frozen=True)
class ResourceDefinition:
    key: str
    name: str
    resource_type: str
    parent_key: str | None = None
    sort_order: int = 0
    description: str = ""
    default_visible: bool = True
    default_requires_approval: bool = False
    http_method: str | None = None
    path_pattern: str | None = None
    group_key: str | None = None
    action_key: str | None = None
    inherit_parent_visibility: bool = True

    @property
    def approval_configurable(self) -> bool:
        return (
            self.resource_type == "action"
            and self.default_requires_approval
            and bool(self.http_method)
            and bool(self.path_pattern)
        )

    @property
    def visibility_configurable(self) -> bool:
        return (
            self.key not in _NON_DELEGABLE_RESOURCE_KEYS
            and (self.action_key is None or self.action_key not in _NON_DELEGABLE_RESOURCE_KEYS)
        )


R = ResourceDefinition


def A(
    key: str,
    name: str,
    group_key: str,
    sort_order: int = 0,
    description: str = "",
    default_visible: bool = True,
    default_requires_approval: bool = False,
    http_method: str | None = None,
    path_pattern: str | None = None,
) -> ResourceDefinition:
    """Define a business capability independent from any UI hierarchy."""
    return R(
        key=key,
        name=name,
        resource_type="action",
        sort_order=sort_order,
        description=description,
        default_visible=default_visible,
        default_requires_approval=default_requires_approval,
        http_method=http_method,
        path_pattern=path_pattern,
        group_key=group_key,
        inherit_parent_visibility=False,
    )

# Stable resource keys are part of the authorization contract. Do not derive them from labels.
_UI_RESOURCE_CATALOG: tuple[ResourceDefinition, ...] = (
    R("module.ingest", "接入", "module", sort_order=100),
    R("menu.console", "控制台", "menu", "module.ingest", 110),
    R("menu.sources", "数据源", "menu", "module.ingest", 120),
    R("menu.jobs", "接入任务", "menu", "module.ingest", 130),
    R("menu.job.detail", "接入详情", "menu", "menu.jobs", 131),
    R("menu.instances", "实例", "menu", "module.ingest", 121, default_visible=False),
    R("menu.tasks", "接入任务", "menu", "module.ingest", 132, default_visible=False),
    R("menu.task.detail", "接入任务详情", "menu", "menu.tasks", 133, default_visible=False),

    R("module.runtime", "运行", "module", sort_order=200),
    R("menu.connectors", "CDC Connector", "menu", "module.runtime", 210),
    R("menu.connector.detail", "CDC Connector 详情", "menu", "menu.connectors", 211),
    R("menu.readiness", "落地就绪", "menu", "module.runtime", 220),
    R("menu.offsets", "CDC 消费延迟", "menu", "module.runtime", 230),
    R("menu.runs", "调度运行", "menu", "module.runtime", 240),
    R("menu.run.detail", "运行详情", "menu", "menu.runs", 241),
    R("menu.alerts", "告警通知", "menu", "module.runtime", 250),

    R("module.schema", "Schema", "module", sort_order=300),
    R("menu.schema.mysql", "CDC 源表结构", "menu", "module.schema", 310),
    R("menu.schema.warehouse", "仓内结构", "menu", "module.schema", 320),
    R("menu.schema.history", "CDC 变更历史", "menu", "module.schema", 340),

    R("module.govern", "治理", "module", sort_order=350),
    R("menu.classify", "分级分类标注", "menu", "module.govern", 351),
    R("menu.classify.detail", "标注详情", "menu", "menu.classify", 352),

    R("module.system", "系统", "module", sort_order=400),
    R("menu.approvals", "操作审批", "menu", "module.system", 410),
    R("menu.role_access", "角色与权限", "menu", "module.system", 420, default_visible=False),
    R("tab.role_access.roles", "角色与权限 / 角色管理", "tab", "menu.role_access", 421, default_visible=False),
    R("tab.role_access.users", "角色与权限 / 用户角色", "tab", "menu.role_access", 422, default_visible=False),
    R("tab.role_access.permissions", "角色与权限 / 角色权限", "tab", "menu.role_access", 423, default_visible=False),
    R("menu.sql_engine", "湖仓引擎", "menu", "module.system", 430),
    R("menu.templates", "CDC Connector 模板", "menu", "module.system", 440),
    R("menu.template.detail", "模板详情", "menu", "menu.templates", 441),
    R("menu.audit", "审计日志", "menu", "module.system", 450),
    R("menu.health", "服务健康", "menu", "module.system", 460),

    R("tab.task.overview", "接入详情 / 概览", "tab", "menu.job.detail", 132),
    R("tab.task.connector", "接入详情 / Connector", "tab", "menu.job.detail", 133),
    R("tab.task.tables", "接入详情 / 表", "tab", "menu.job.detail", 135),
    R("tab.task.queue", "接入详情 / 接入队列", "tab", "menu.job.detail", 136),
    R("tab.task.readiness", "接入详情 / 落地", "tab", "menu.job.detail", 137),
    R("tab.task.dwd", "接入详情 / ODS（数仓）", "tab", "menu.job.detail", 138),
    R("tab.task.schema", "接入详情 / Schema", "tab", "menu.job.detail", 139),
    R("tab.task.schedule", "接入详情 / 调度", "tab", "menu.job.detail", 141),
    R("tab.task.classify", "接入详情 / 分级分类", "tab", "menu.job.detail", 142),
    R("tab.task.log", "接入详情 / 日志", "tab", "menu.job.detail", 140),
    R("tab.connectors.all", "Connector / 全部", "tab", "menu.connectors", 212),
    R("tab.connectors.source", "Connector / Source", "tab", "menu.connectors", 213),
    R("tab.connectors.sink", "Connector / Sink", "tab", "menu.connectors", 214),
    R("tab.connectors.schema_sink", "Connector / Schema Sink", "tab", "menu.connectors", 215),
    R("tab.readiness.table", "落地就绪 / CDC 表就绪", "tab", "menu.readiness", 221),
    R("tab.readiness.schema", "落地就绪 / CDC Schema 就绪", "tab", "menu.readiness", 222),
    R("tab.readiness.data", "落地就绪 / 其它就绪", "tab", "menu.readiness", 223),
    R("tab.sources.mysql", "MySQL 实例", "tab", "menu.sources", 122),
    R("tab.sources.jdbc", "JDBC 源", "tab", "menu.sources", 123),
    R("tab.sources.jdbc.instance", "JDBC 实例", "tab", "menu.sources", 124),
    R("tab.sources.jdbc.source", "JDBC 数据源", "tab", "menu.sources", 125),
    R("tab.sources.s3", "S3 源", "tab", "menu.sources", 126),
    R("tab.offsets.kafka", "消费延迟 / Kafka Offset", "tab", "menu.offsets", 231),
    R("tab.offsets.binlog", "消费延迟 / Binlog 消费", "tab", "menu.offsets", 232),
    R("tab.offsets.schema", "消费延迟 / Schema Topic", "tab", "menu.offsets", 233),
    R("tab.schema.warehouse.ods", "仓内结构 / CDC（Binlog）", "tab", "menu.schema.warehouse", 321),
    R("tab.schema.warehouse.dwd", "仓内结构 / CDC（ODS）", "tab", "menu.schema.warehouse", 322),
    R("tab.schema.warehouse.other", "仓内结构 / 其它（ODS）", "tab", "menu.schema.warehouse", 323),
    R("tab.schema.history.source", "变更历史 / 源变更", "tab", "menu.schema.history", 341),
    R("tab.schema.history.warehouse", "变更历史 / 仓内演进", "tab", "menu.schema.history", 342),

)


_ACTION_CATALOG: tuple[ResourceDefinition, ...] = (
    # Mutating API actions. Ordinary users default to visible + approval required.
    A("action.connector.create", "新建 Connector", "menu.connectors", 1001, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/connectors$"),
    A("action.connector.update", "修改 Connector 配置", "menu.connector.detail", 1002, default_requires_approval=True, http_method="PUT", path_pattern=r"^/api/v1/connectors/[^/]+/config$"),
    A("action.connector.delete", "删除 Connector", "menu.connectors", 1003, default_requires_approval=True, http_method="DELETE", path_pattern=r"^/api/v1/connectors/[^/]+$"),
    A("action.connector.pause", "暂停 Connector", "menu.connectors", 1004, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/connectors/[^/]+/pause$"),
    A("action.connector.resume", "恢复 Connector", "menu.connectors", 1005, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/connectors/[^/]+/resume$"),
    A("action.connector.stop", "停止 Connector", "menu.connectors", 1006, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/connectors/[^/]+/stop$"),
    A("action.connector.restart", "重启 Connector", "menu.connectors", 1007, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/connectors/[^/]+/restart$"),

    A("action.instance.create", "新建实例", "menu.sources", 1201, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/instances$"),
    A("action.instance.update", "修改实例", "menu.sources", 1202, default_requires_approval=True, http_method="PUT", path_pattern=r"^/api/v1/instances/[^/]+$"),
    A("action.instance.delete", "删除实例", "menu.sources", 1203, default_requires_approval=True, http_method="DELETE", path_pattern=r"^/api/v1/instances/[^/]+$"),
    A("action.onboard.create", "新建接入", "menu.jobs", 1210, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/instances/[^/]+/schemas$"),
    A("action.onboard.disable", "停用 Schema 接入", "menu.job.detail", 1211, default_requires_approval=True, http_method="DELETE", path_pattern=r"^/api/v1/instances/[^/]+/schemas/[^/]+$"),
    A("action.onboard.enable", "启用 Schema 接入", "menu.job.detail", 1212, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/instances/[^/]+/schemas/[^/]+/enable$"),
    A("action.onboard.tables", "管理表接入", "tab.task.tables", 1213, default_requires_approval=True, http_method="PATCH", path_pattern=r"^/api/v1/instances/[^/]+/schemas/[^/]+/tables$"),
    A("action.onboard.cancel", "取消接入任务", "tab.task.queue", 1214, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/instances/[^/]+/schemas/[^/]+/onboard-tasks/[^/]+/cancel$"),
    A("action.onboard.snapshot", "触发快照", "menu.job.detail", 1215, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/instances/[^/]+/schemas/[^/]+/snapshot$"),
    A("action.dwd.create", "新建 ODS（数仓）", "menu.jobs", 1220, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/instances/[^/]+/schemas/[^/]+/dwd-tables(?:/batch)?$"),
    A("action.dwd.update", "修改 ODS（数仓）", "menu.jobs", 1221, default_requires_approval=True, http_method="PUT", path_pattern=r"^/api/v1/instances/[^/]+/schemas/[^/]+/dwd-tables/[^/]+/[^/]+$"),
    A("action.dwd.delete", "删除 ODS（数仓）", "menu.jobs", 1222, default_requires_approval=True, http_method="DELETE", path_pattern=r"^/api/v1/instances/[^/]+/schemas/[^/]+/dwd-tables/[^/]+/[^/]+$"),
    A("action.job.create", "新建接入", "menu.jobs", 1230, default_requires_approval=False, http_method="POST", path_pattern=r"^/api/v1/jobs$"),
    A("action.job.update", "编辑接入", "menu.job.detail", 1231, default_requires_approval=True, http_method="PUT", path_pattern=r"^/api/v1/jobs/[^/]+$"),
    A("action.job.disable", "停用接入", "menu.job.detail", 1232, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/jobs/[^/]+/disable$"),
    A("action.job.enable", "启用接入", "menu.job.detail", 1233, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/jobs/[^/]+/enable$"),
    A("action.job.publish", "接入发布", "menu.approvals", 1234, default_requires_approval=False, http_method="POST", path_pattern=r"^/api/v1/jobs/[^/]+/publish$"),
    A("action.job.tables", "CDC 管理表", "menu.job.detail", 1235, default_requires_approval=True, http_method="PATCH", path_pattern=r"^/api/v1/jobs/[^/]+/tables$"),
    A("action.job.snapshot", "CDC 初始化", "menu.job.detail", 1236, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/jobs/[^/]+/snapshot$"),
    A("action.job.extract", "JDBC 立即抽取", "menu.job.detail", 1237, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/jobs/[^/]+/extract$"),
    A("action.job.schedule", "更新调度", "menu.job.detail", 1238, default_requires_approval=True, http_method="PUT", path_pattern=r"^/api/v1/jobs/[^/]+/schedule$"),
    A("action.s3_source.create", "新建 S3 源", "menu.sources", 1240, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/s3-sources$"),
    A("action.s3_source.update", "修改 S3 源", "menu.sources", 1241, default_requires_approval=True, http_method="PUT", path_pattern=r"^/api/v1/s3-sources/[^/]+$"),
    A("action.s3_source.delete", "删除 S3 源", "menu.sources", 1242, default_requires_approval=True, http_method="DELETE", path_pattern=r"^/api/v1/s3-sources/[^/]+$"),
    A("action.s3_source.probe", "探测 S3 源", "menu.sources", 1243, default_requires_approval=False, http_method="POST", path_pattern=r"^/api/v1/s3-sources/[^/]+/probe$"),
    A("action.jdbc_instance.create", "新建 JDBC 实例", "menu.sources", 1250, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/jdbc-instances$"),
    A("action.jdbc_instance.update", "修改 JDBC 实例", "menu.sources", 1251, default_requires_approval=True, http_method="PUT", path_pattern=r"^/api/v1/jdbc-instances/[^/]+$"),
    A("action.jdbc_instance.delete", "删除 JDBC 实例", "menu.sources", 1252, default_requires_approval=True, http_method="DELETE", path_pattern=r"^/api/v1/jdbc-instances/[^/]+$"),
    A("action.jdbc_source.create", "新建 JDBC 源", "menu.sources", 1260, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/jdbc-sources$"),
    A("action.jdbc_source.update", "修改 JDBC 源", "menu.sources", 1261, default_requires_approval=True, http_method="PUT", path_pattern=r"^/api/v1/jdbc-sources/[^/]+$"),
    A("action.jdbc_source.delete", "删除 JDBC 源", "menu.sources", 1262, default_requires_approval=True, http_method="DELETE", path_pattern=r"^/api/v1/jdbc-sources/[^/]+$"),
    A("action.jdbc_source.probe", "探测 JDBC 源", "menu.sources", 1263, default_requires_approval=False, http_method="POST", path_pattern=r"^/api/v1/jdbc-sources/[^/]+/probe$"),
    A("action.classify.submit", "提交分级分类标注", "menu.classify", 1270, default_visible=True, default_requires_approval=False, http_method="POST", path_pattern=r"^/api/v1/classify/tasks/[^/]+/submit$"),
    A("action.classify.auto", "自动标注", "menu.classify", 1271, default_visible=False),
    A("action.sql_engine.update", "保存湖仓引擎", "menu.sql_engine", 1280, default_requires_approval=True, http_method="PUT", path_pattern=r"^/api/v1/sql-engine$"),
    A("action.done.refresh", "刷新观测", "menu.readiness", 1290, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/status/done/refresh$"),
    A("action.s3_source.parse", "解析 S3 路径", "menu.sources", 1244, http_method="POST", path_pattern=r"^/api/v1/s3-sources/[^/]+/parse-path$"),
    A("action.s3_source.parquet_schema", "解析 Parquet Schema", "menu.sources", 1245, http_method="POST", path_pattern=r"^/api/v1/s3-sources/[^/]+/parquet-schema$"),
    A("action.jdbc_source.validate", "JDBC 语法校验", "menu.sources", 1264, http_method="POST", path_pattern=r"^/api/v1/jdbc-sources/[^/]+/validate$"),
    A("action.jdbc_source.describe", "JDBC 解析 Schema", "menu.sources", 1265, http_method="POST", path_pattern=r"^/api/v1/jdbc-sources/[^/]+/describe$"),
    A("action.classify.save", "保存标注草稿", "menu.classify.detail", 1272, default_visible=True, http_method="PUT", path_pattern=r"^/api/v1/classify/tasks/[^/]+$"),
    A("action.classify.auto_post", "自动标注请求", "menu.classify", 1273, default_visible=False, http_method="POST", path_pattern=r"^/api/v1/classify/tasks/[^/]+/auto$"),
    A("action.sql_engine.probe", "探测湖仓引擎", "menu.sql_engine", 1281, http_method="POST", path_pattern=r"^/api/v1/sql-engine/probe$"),
    A("action.job.ods_target", "更新湖仓表", "menu.job.detail", 1239, default_requires_approval=True, http_method="PUT", path_pattern=r"^/api/v1/jobs/[^/]+/ods-target$"),
    A("action.job.onboard_cancel", "取消接入队列", "menu.job.detail", 1246, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/jobs/[^/]+/onboard-tasks/[^/]+/cancel$"),

    A("action.status.connectors_refresh", "刷新 Connector 状态", "menu.connectors", 1301, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/status/connectors/refresh$"),
    A("action.status.readiness_evaluate", "重新计算就绪状态", "menu.readiness", 1302, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/status/(?:readiness|schema-readiness)/evaluate$"),
    A("action.status.readiness_finalize", "确认 ODS 就绪状态", "menu.readiness", 1303, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/status/readiness/[^/]+/[^/]+/[^/]+/[^/]+/finalize$"),
    A("action.status.binlog_collect", "采集 Binlog 位点", "tab.offsets.binlog", 1304, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/status/binlog-offsets/collect$"),
    A("action.status.load_delete", "删除加载记录", "menu.readiness", 1305, default_requires_approval=True, http_method="DELETE", path_pattern=r"^/api/v1/status/load-records/[^/]+/[^/]+/[^/]+/[^/]+/[^/]+$"),
    A("action.status.offset_collect", "采集 Connector Offset", "tab.offsets.kafka", 1306, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/status/offsets/collect$"),

    A("action.template.create", "新建模板", "menu.templates", 1401, default_requires_approval=True, http_method="POST", path_pattern=r"^/api/v1/templates$"),
    A("action.template.update", "修改模板", "menu.templates", 1402, default_requires_approval=True, http_method="PUT", path_pattern=r"^/api/v1/templates/[^/]+$"),
    A("action.template.delete", "删除模板", "menu.templates", 1403, default_requires_approval=True, http_method="DELETE", path_pattern=r"^/api/v1/templates/[^/]+$"),

    # Read/navigation/local UI operations. They are visibility resources only and never require approval.
    A("action.console.refresh", "刷新控制台", "menu.console", 2001),
    A("action.console.connector_detail", "控制台查看 Connector 详情", "menu.console", 2002),
    A("action.console.task_detail", "控制台查看接入详情", "menu.console", 2003),
    A("action.instance.query", "查询实例", "menu.sources", 2010),
    A("action.instance.onboard", "从实例发起接入", "menu.sources", 2011),
    A("action.task.query", "查询接入任务", "menu.jobs", 2020),
    A("action.task.detail", "查看接入任务详情", "menu.jobs", 2021),
    A("action.connector.query", "查询 Connector", "menu.connectors", 2030),
    A("action.connector.detail", "查看 Connector 详情", "menu.connectors", 2031),
    A("action.connector.error_copy", "复制 Connector 错误", "menu.connector.detail", 2032),
    A("action.connector.task_detail", "从 Connector 查看接入详情", "menu.connector.detail", 2033),
    A("action.readiness.query", "查询落地就绪", "menu.readiness", 2040),
    A("action.readiness.detail", "查看落地就绪详情", "menu.readiness", 2041),
    A("action.readiness.offsets", "查看同表消费延迟", "menu.readiness", 2042),
    A("action.offset.query", "查询消费延迟", "menu.offsets", 2050),
    A("action.load.query", "查询加载记录", "menu.readiness", 2060),
    A("action.alert.query", "查询告警", "menu.alerts", 2070),
    A("action.alert.detail", "查看告警详情", "menu.alerts", 2071),
    A("action.alert.copy", "复制告警内容", "menu.alerts", 2072),
    A("action.dwd.query", "查询 ODS（数仓）", "menu.jobs", 2090),
    A("action.schema.mysql.query", "查询源表结构", "menu.schema.mysql", 2100),
    A("action.schema.mysql.detail", "查看源表列详情", "menu.schema.mysql", 2101),
    A("action.schema.mysql.history", "查看源表变更历史", "menu.schema.mysql", 2103),
    A("action.schema.warehouse.query", "查询仓内结构", "menu.schema.warehouse", 2110),
    A("action.schema.warehouse.detail", "查看仓内列详情", "menu.schema.warehouse", 2111),
    A("action.schema.warehouse.diff", "仓内表对照源表", "menu.schema.warehouse", 2112),
    A("action.schema.warehouse.history", "查看仓内演进历史", "menu.schema.warehouse", 2113),
    A("action.schema.warehouse.open_dwd", "打开 ODS（数仓）配置", "menu.schema.warehouse", 2114),
    A("action.schema.history.query", "查询变更历史", "menu.schema.history", 2130),
    A("action.template.query", "查询 Connector 模板", "menu.templates", 2140),
    A("action.template.detail", "查看 Connector 模板详情", "menu.templates", 2141),
    A("action.approval.query", "查询审批", "menu.approvals", 2150),
    A("action.approval.detail", "查看审批详情", "menu.approvals", 2151),
    A("action.approval.approve", "通过审批", "menu.approvals", 2152, default_visible=False, http_method="POST", path_pattern=r"^/api/v1/approvals/[^/]+/approve$"),
    A("action.approval.reject", "拒绝审批", "menu.approvals", 2153, default_visible=False, http_method="POST", path_pattern=r"^/api/v1/approvals/[^/]+/reject$"),
    A("action.user.query", "查询用户", "tab.role_access.users", 2160, default_visible=False, http_method="GET", path_pattern=r"^/api/v1/users$"),
    A("action.user.role_update", "修改用户角色", "tab.role_access.users", 2161, default_visible=False, http_method="PATCH", path_pattern=r"^/api/v1/users/[^/]+/role$"),
    A("action.role.query", "查询角色", "tab.role_access.roles", 2162, default_visible=False, http_method="GET", path_pattern=r"^/api/v1/roles$"),
    A("action.role.create", "新建角色", "tab.role_access.roles", 2163, default_visible=False, http_method="POST", path_pattern=r"^/api/v1/roles$"),
    A("action.role.update", "修改角色", "tab.role_access.roles", 2164, default_visible=False, http_method="PUT", path_pattern=r"^/api/v1/roles/[^/]+$"),
    A("action.role.delete", "删除角色", "tab.role_access.roles", 2165, default_visible=False, http_method="DELETE", path_pattern=r"^/api/v1/roles/[^/]+$"),
    A("action.permission.query", "查询角色权限", "tab.role_access.permissions", 2169, default_visible=False, http_method="GET", path_pattern=r"^/api/v1/permissions/resources$"),
    A("action.permission.reset", "恢复默认权限", "tab.role_access.permissions", 2170, default_visible=False),
    A("action.permission.update", "保存角色权限", "tab.role_access.permissions", 2171, default_visible=False, http_method="PUT", path_pattern=r"^/api/v1/permissions/roles/[^/]+$"),
    A("action.audit.query", "查询审计日志", "menu.audit", 2180),
    A("action.health.refresh", "刷新服务健康", "menu.health", 2190),
)


def _button_from_action(action: ResourceDefinition) -> ResourceDefinition:
    return R(
        key=action.key.replace("action.", "button.", 1),
        name=action.name,
        resource_type="button",
        parent_key=action.group_key,
        sort_order=action.sort_order,
        description=f"前端操作入口，绑定 {action.key}",
        default_visible=action.default_visible,
        action_key=action.key,
    )


def _placed_button(
    action_key: str, key: str, name: str, parent_key: str, sort_order: int
) -> ResourceDefinition:
    action = next(item for item in _ACTION_CATALOG if item.key == action_key)
    return R(
        key,
        name,
        "button",
        parent_key,
        sort_order,
        description=f"页面专属操作入口，绑定 {action_key}",
        default_visible=action.default_visible,
        action_key=action_key,
    )


_BUTTON_CATALOG: tuple[ResourceDefinition, ...] = (
    tuple(_button_from_action(action) for action in _ACTION_CATALOG)
    + (
        R(
            "button.task.tables.analysis",
            "接入详情 / 表 / 去分析",
            "button",
            "tab.task.tables",
            1225,
        ),
        R(
            "button.task.dwd.analysis",
            "接入详情 / ODS（数仓）/ 去分析",
            "button",
            "tab.task.dwd",
            1226,
        ),
    )
)


RESOURCE_CATALOG: tuple[ResourceDefinition, ...] = (
    _UI_RESOURCE_CATALOG + _BUTTON_CATALOG + _ACTION_CATALOG
)

RESOURCE_BY_KEY = {item.key: item for item in RESOURCE_CATALOG}
_ACTION_MATCHERS = tuple(
    (item.http_method, re.compile(item.path_pattern), item)
    for item in RESOURCE_CATALOG
    if item.resource_type == "action" and item.http_method and item.path_pattern
)

# Read APIs can be shared by multiple pages. Access is allowed when at least one
# associated action is visible for the current role. This keeps UI visibility and
# direct API access aligned without breaking shared dashboard/detail queries.
_READ_ACCESS_MATCHERS = tuple(
    (method, re.compile(pattern), resource_keys)
    for method, pattern, resource_keys in (
        ("GET", r"^/api/v1/instances(?:/[^/]+)?$", ("action.instance.query",)),
        ("GET", r"^/api/v1/instances/[^/]+/schemas$", ("action.instance.query",)),
        ("GET", r"^/api/v1/instances/[^/]+/schemas/[^/]+/onboard-tasks$", ("action.task.query", "action.task.detail")),
        ("GET", r"^/api/v1/instances/[^/]+/schemas/[^/]+/dwd-tables$", ("action.dwd.query",)),
        ("GET", r"^/api/v1/connectors$", ("action.connector.query", "action.console.refresh")),
        ("GET", r"^/api/v1/connectors/[^/]+$", ("action.connector.detail", "action.console.connector_detail")),
        ("GET", r"^/api/v1/status/connectors$", ("action.connector.query", "action.console.refresh")),
        ("GET", r"^/api/v1/status/inventory$", ("action.console.refresh", "action.task.query", "action.task.detail")),
        ("GET", r"^/api/v1/status/readiness$", ("action.readiness.query", "action.readiness.detail")),
        ("GET", r"^/api/v1/status/schema-readiness$", ("action.readiness.query", "action.readiness.detail")),
        ("GET", r"^/api/v1/status/offsets$", ("action.offset.query", "action.readiness.offsets")),
        ("GET", r"^/api/v1/status/binlog-offsets$", ("action.offset.query",)),
        ("GET", r"^/api/v1/status/load-records$", ("action.load.query", "action.readiness.query")),
        ("GET", r"^/api/v1/status/(?:ingest-volume|load-summary|dwd-stats)$", ("action.console.refresh", "action.load.query", "action.dwd.query")),
        ("GET", r"^/api/v1/schema/mysql/databases$", ("action.schema.mysql.query", "action.schema.mysql.detail")),
        ("GET", r"^/api/v1/schema/mysql/latest$", ("action.schema.mysql.query", "action.schema.mysql.detail", "action.schema.warehouse.diff")),
        ("GET", r"^/api/v1/schema/mysql/history$", ("action.schema.mysql.history", "action.schema.history.query")),
        ("GET", r"^/api/v1/schema/warehouse/(?:databases|schemas|tables)$", ("action.schema.warehouse.query", "action.schema.warehouse.detail")),
        ("GET", r"^/api/v1/schema/warehouse/[^/]+/latest$", ("action.schema.warehouse.query", "action.schema.warehouse.detail", "action.schema.warehouse.diff")),
        ("GET", r"^/api/v1/schema/warehouse/[^/]+/history$", ("action.schema.warehouse.history", "action.schema.history.query")),
        ("GET", r"^/api/v1/templates$", ("action.template.query",)),
        ("GET", r"^/api/v1/templates/[^/]+$", ("action.template.detail",)),
        ("GET", r"^/api/v1/alerts$", ("action.alert.query",)),
        ("GET", r"^/api/v1/alerts/[^/]+$", ("action.alert.detail",)),
        ("GET", r"^/api/v1/approvals$", ("action.approval.query",)),
        ("GET", r"^/api/v1/approvals/[^/]+$", ("action.approval.detail",)),
        ("GET", r"^/api/v1/audit$", ("action.audit.query",)),
        ("GET", r"^/api/v1/jobs(?:/[^/]+)?$", ("action.task.query", "action.task.detail")),
        ("GET", r"^/api/v1/jobs/[^/]+/onboard-tasks$", ("action.task.query", "action.task.detail")),
        ("GET", r"^/api/v1/jobs/[^/]+/schema(?:/history)?$", ("action.task.detail", "action.schema.warehouse.query")),
        ("GET", r"^/api/v1/s3-sources(?:/[^/]+)?$", ("action.instance.query",)),
        ("GET", r"^/api/v1/jdbc-instances(?:/[^/]+)?$", ("action.instance.query",)),
        ("GET", r"^/api/v1/jdbc-sources(?:/[^/]+)?$", ("action.instance.query",)),
        ("GET", r"^/api/v1/jdbc-sources/[^/]+/tables$", ("action.instance.query",)),
        ("GET", r"^/api/v1/classify/tasks(?:/[^/]+)?$", ("action.task.query", "action.classify.submit")),
        ("GET", r"^/api/v1/dags$", ("action.task.query", "action.task.detail")),
        ("GET", r"^/api/v1/runs(?:/.*)?$", ("action.task.query",)),
        ("GET", r"^/api/v1/status/done$", ("action.readiness.query",)),
        ("GET", r"^/api/v1/status/console-summary$", ("action.console.refresh",)),
        ("GET", r"^/api/v1/schema/warehouse/(?:catalog|schemas|jobs)$", ("action.schema.warehouse.query",)),
        ("GET", r"^/api/v1/schema/warehouse/ods/(?:latest|history)$", ("action.schema.warehouse.query", "action.schema.warehouse.detail")),
        ("GET", r"^/api/v1/sql-engine$", ("action.health.refresh",)),
    )
)


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def match_action(method: str, path: str) -> ResourceDefinition | None:
    upper = method.upper()
    for expected, pattern, item in _ACTION_MATCHERS:
        if upper == expected and pattern.match(path):
            return item
    return None


def match_read_access(method: str, path: str) -> tuple[str, ...]:
    upper = method.upper()
    for expected, pattern, resource_keys in _READ_ACCESS_MATCHERS:
        if upper == expected and pattern.match(path):
            return resource_keys
    return ()


def _overrides(db: Session, role: str) -> dict[str, CdcRolePermission]:
    return {
        row.resource_key: row
        for row in db.scalars(
            select(CdcRolePermission).where(CdcRolePermission.role == role)
        ).all()
    }


def effective_permissions(db: Session, role: str) -> dict[str, dict[str, bool]]:
    if role == "admin":
        return {
            item.key: {"visible": True, "requires_approval": False}
            for item in RESOURCE_CATALOG
        }
    if db.scalar(
        select(CdcRole.id).where(CdcRole.role_key == role)
    ) is None:
        # A dangling/unknown role must not inherit the ordinary user's defaults.
        return {
            item.key: {"visible": False, "requires_approval": False}
            for item in RESOURCE_CATALOG
        }
    overrides = _overrides(db, role)
    result: dict[str, dict[str, bool]] = {}
    for item in RESOURCE_CATALOG:
        row = overrides.get(item.key)
        visible = (
            bool(row.visible) if row is not None and item.visibility_configurable else item.default_visible
        )
        if (
            item.inherit_parent_visibility
            and item.parent_key
            and not result.get(item.parent_key, {"visible": True})["visible"]
        ):
            visible = False
        result[item.key] = {
            "visible": visible,
            "requires_approval": (
                bool(row.requires_approval)
                if row is not None and item.approval_configurable
                else item.default_requires_approval
            ),
        }
    return result


def resource_payloads(db: Session, role: str) -> list[dict[str, Any]]:
    effective = effective_permissions(db, role)
    overrides = _overrides(db, role)
    rows: list[dict[str, Any]] = []
    for item in RESOURCE_CATALOG:
        override = overrides.get(item.key)
        rows.append({
            "resource_key": item.key,
            "name": item.name,
            "resource_type": item.resource_type,
            "parent_key": item.parent_key,
            "group_key": item.group_key,
            "action_key": item.action_key,
            "inherit_parent_visibility": item.inherit_parent_visibility,
            "sort_order": item.sort_order,
            "description": item.description,
            "http_method": item.http_method,
            "path_pattern": item.path_pattern,
            "default_visible": item.default_visible,
            "default_requires_approval": item.default_requires_approval,
            "approval_configurable": item.approval_configurable,
            "visibility_configurable": item.visibility_configurable,
            "visible": effective[item.key]["visible"],
            "requires_approval": effective[item.key]["requires_approval"],
            "configured_visible": bool(override.visible) if override is not None else None,
            "configured_requires_approval": bool(override.requires_approval) if override is not None else None,
        })
    return rows


def replace_role_permissions(
    db: Session, role: str, permissions: list[dict[str, Any]], operator: str
) -> None:
    if role == "admin":
        raise ValueError("the admin role is not configurable")
    now = utcnow()
    existing = _overrides(db, role)
    submitted = {str(item["resource_key"]): item for item in permissions}
    unknown = sorted(set(submitted) - set(RESOURCE_BY_KEY))
    if unknown:
        raise ValueError(f"unknown resource keys: {', '.join(unknown)}")
    for key, values in submitted.items():
        definition = RESOURCE_BY_KEY[key]
        row = existing.get(key)
        if row is None:
            row = CdcRolePermission(
                role=role,
                resource_key=key,
                visible=1,
                requires_approval=0,
                updated_by=operator,
                created_at=now,
                updated_at=now,
            )
            db.add(row)
        row.visible = (
            1 if definition.visibility_configurable and bool(values.get("visible")) else 0
        )
        row.requires_approval = (
            1 if definition.approval_configurable and bool(values.get("requires_approval")) else 0
        )
        row.updated_by = operator
        row.updated_at = now
    db.flush()
