"""Dataphin OpenAPI 封装：目录创建、计算模板任务创建-提交-发布、已有节点反查、下线。

依赖 alibabacloud-dataphin-public20230630>=2.12.0（延迟导入，未安装时仅在真正调用时报错）。
CreateCommand 只传 Directory/Name/ProjectId/Description/ScheduleType/TaskType。
SubmitCommand：Code + CodeTemplateVersion + OfflineCodeTemplateId + OfflineCodeTemplateParams；
UseTemplate 不是 SDK 支持的字段，不能依赖它触发模板引用。
上游 PHYSICAL：ingestion 等为 NEAR_LAST（控制台「最近一次」），根节点 LAST。
SubmitBatchTask 走 SDK 生成的请求模型，确保模板字段按 SDK 接口序列化；过滤 SDK 自动补出的空 ParamList。
执行失败重试直接通过 SubmitCommand.ExecuteRerunConfig 设置，按就绪/接入模板区分配置；
补回旧 SDK 丢弃的重试字段，不追加 UpdateBatchTask 调用；未配置则保留任务当前重试策略。
小时调度传 SchedulePeriod + 起点 CronExpression + 完整 CustomScheduleConfig；不传 ParamList。
空 NodeOutputNameList 会 400 NodeWithoutDownstream，默认用任务名作输出。
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass, field
from typing import Any

from app.config import get_settings
from app.exceptions import DataphinError

LOG = logging.getLogger("cdc-manager.dataphin")

# Dataphin 常量：周期任务 / Python 任务 / 代码任务菜单树类目
SCHEDULE_TYPE_PERIODIC = 1
TASK_TYPE_PYTHON = 21
DIRECTORY_CATEGORY_CODE = "codeManage"

# 离线计算模板名（与 Dataphin 控制台模板节点名一致，非配置项）
TPL_SCHEMA_INGESTION = "cdc_schema_ingestion_template"
TPL_SCHEMA_EVOLVE = "cdc_schema_evolve_template"
TPL_STG_LOAD = "cdc_stg_load_template"
TPL_ODS_LOAD = "cdc_ods_load_template"
TPL_DWD_LOAD = "cdc_dwd_load_template"
TPL_DWD_READINESS = "cdc_dwd_readiness_template"

_lock = threading.Lock()
_client_cache: Any = None
_template_cache: dict[str, tuple[str, int, str]] = {}
_dir_children_cache: dict[str, dict[str, int]] = {}
_dir_id_cache: dict[str, int | None] = {}
_dir_file_cache: dict[str, int | None] = {}
_virtual_root_cache: dict[str, Any] | None = None
_VIRTUAL_ROOT_PREFIX = "virtual_root_node_"
_UPSTREAM_STRATEGY_NEAR = "NEAR_LAST"
_UPSTREAM_STRATEGY_LAST = "LAST"
_DEPEND_CURRENT_PERIOD = {"PeriodType": "CURRENT_PERIOD"}
_EDGE_ALL_SUCCESS = "ALL_SUCCESS"


@dataclass
class DataphinTaskSpec:
    """一次模板任务创建所需全部信息。"""

    name: str
    directory: str
    template_name: str
    schedule_period: str
    cron_expression: str
    params: list[dict[str, str]] = field(default_factory=list)
    upstreams: list[str] = field(default_factory=list)
    python_modules: list[str] = field(default_factory=list)
    description: str = ""


@dataclass
class DataphinTaskResult:
    file_id: int
    node_id: str | None
    submit_id: int | None
    published: bool


def dataphin_ready() -> bool:
    s = get_settings()
    return bool(
        s.dataphin_enabled
        and s.dataphin_access_key_id
        and s.dataphin_access_key_secret
        and s.dataphin_tenant_id
        and s.dataphin_project_id
    )


def missing_template_ids() -> list[str]:
    """未配置的 DATAPHIN_TPL_*_ID 环境变量名，供入队/前端提示。

    仅包含现行 DAG 会创建的模板；存量 evolve/stg_load 不再创建，也不作为入队前置条件。
    """
    s = get_settings()
    mapping = (
        ("DATAPHIN_TPL_SCHEMA_INGESTION_ID", s.dataphin_tpl_schema_ingestion_id),
        ("DATAPHIN_TPL_ODS_LOAD_ID", s.dataphin_tpl_ods_load_id),
        ("DATAPHIN_TPL_DWD_LOAD_ID", s.dataphin_tpl_dwd_load_id),
        ("DATAPHIN_TPL_DWD_READINESS_ID", s.dataphin_tpl_dwd_readiness_id),
    )
    return [name for name, value in mapping if not str(value or "").strip()]


def dataphin_create_ready() -> bool:
    """AK/租户/项目齐全且计算模板 Id 已配，才允许入队创建。"""
    return dataphin_ready() and not missing_template_ids()


def require_create_ready() -> None:
    if dataphin_create_ready():
        return
    if not dataphin_ready():
        raise DataphinError("dataphin not configured: DATAPHIN_* required")
    missing = ", ".join(missing_template_ids())
    raise DataphinError(f"dataphin template id not configured: {missing}")


def reset_caches() -> None:
    """配置变更 / 测试用。重启进程效果相同：目录缓存与虚拟根节点缓存清空。"""
    global _client_cache, _virtual_root_cache
    with _lock:
        _client_cache = None
        _virtual_root_cache = None
        _template_cache.clear()
        _dir_children_cache.clear()
        _dir_id_cache.clear()
        _dir_file_cache.clear()


def _client() -> Any:
    global _client_cache
    if _client_cache is not None:
        return _client_cache
    with _lock:
        if _client_cache is not None:
            return _client_cache
        if not dataphin_ready():
            raise DataphinError("dataphin not configured: DATAPHIN_* required")
        try:
            from alibabacloud_dataphin_public20230630.client import Client
            try:
                from alibabacloud_tea_openapi.utils_models import Config
            except ImportError:
                from alibabacloud_tea_openapi.models import Config
        except ImportError as exc:
            raise DataphinError(
                "alibabacloud-dataphin-public20230630 not installed"
            ) from exc
        s = get_settings()
        cfg = Config(
            access_key_id=s.dataphin_access_key_id,
            access_key_secret=s.dataphin_access_key_secret,
            endpoint=s.dataphin_endpoint,
        )
        if hasattr(cfg, "ignore_ssl"):
            cfg.ignore_ssl = bool(getattr(s, "dataphin_ignore_ssl", False))
        _client_cache = Client(cfg)
        return _client_cache


def _runtime() -> Any:
    """请求级 RuntimeOptions；私有化自签证书时 ignore_ssl。"""
    from alibabacloud_tea_util.models import RuntimeOptions

    return RuntimeOptions(ignore_ssl=bool(getattr(get_settings(), "dataphin_ignore_ssl", False)))


def _models() -> Any:
    from alibabacloud_dataphin_public20230630 import models

    return models


def _body_map(resp: Any) -> dict[str, Any]:
    body = getattr(resp, "body", None)
    return body.to_map() if body is not None else {}


def _is_auth_error_text(text: str) -> bool:
    value = (text or "").lower()
    return any(
        token in value
        for token in (
            "permission",
            "denied",
            "unauthorized",
            "forbidden",
            "无权限",
            "拒绝访问",
            "not configured",
            "invalid access",
        )
    )


def _require_success(action: str, data: dict[str, Any]) -> dict[str, Any]:
    if not data.get("Success"):
        raise DataphinError(_dataphin_fail_text(action, data))
    return data


def _dataphin_fail_text(action: str, data: dict[str, Any]) -> str:
    bits = [f"code={data.get('Code')}", f"message={data.get('Message')}"]
    skip = {"success", "code", "message", "requestid"}
    extra = dict(data)
    nested = extra.get("Data")
    if isinstance(nested, dict):
        extra.update(nested)
    for key, val in extra.items():
        if key.lower() in skip or val in (None, "", [], {}, False, True):
            continue
        text = val if isinstance(val, str) else str(val)
        if len(text) > 500:
            text = text[:500] + "..."
        bits.append(f"{key}={text}")
    return f"dataphin {action} failed: " + " ".join(bits)


_COMMAND_ATTRS = (
    ("PublishCommand", "publish_command"),
    ("CreateCommand", "create_command"),
    ("SubmitCommand", "submit_command"),
    ("UpdateCommand", "update_command"),
    ("DeleteCommand", "delete_command"),
)


def _raw_command(data: dict[str, Any]) -> Any:
    """PublishCommand 等会 shrink 成 JSON；必须是 DaraModel 且 to_map 带上 SDK 没有的字段。"""
    from darabonba.model import DaraModel

    class RawCommand(DaraModel):
        def __init__(self, payload: dict[str, Any]) -> None:
            self._raw = {k: v for k, v in payload.items() if v is not None}

        def validate(self) -> None:
            return

        def to_map(self) -> dict[str, Any]:
            return dict(self._raw)

    return RawCommand(data)


def _bind_raw_commands(request: Any, payload: dict[str, Any]) -> None:
    for key, attr in _COMMAND_ATTRS:
        raw = payload.get(key)
        if isinstance(raw, dict) and hasattr(request, attr):
            setattr(request, attr, _raw_command(raw))


def _prepare_sdk_submit_command(request: Any, payload: dict[str, Any]) -> None:
    """保留 SDK 模型序列化，仅补回新增重试字段并过滤自动补出的空 ParamList。"""
    command = getattr(request, "submit_command", None)
    if command is None:
        return
    original_to_map = command.to_map
    raw = payload.get("SubmitCommand") or {}
    rerun_config = raw.get("ExecuteRerunConfig")

    def to_map_with_retry_config() -> dict[str, Any]:
        mapped = original_to_map()
        mapped.pop("ParamList", None)
        # 旧 SDK from_map 会丢弃新增字段；不替换整份 SubmitCommand，保留模板和调度模型。
        if isinstance(rerun_config, dict):
            mapped["ExecuteRerunConfig"] = dict(rerun_config)
        return mapped

    command.to_map = to_map_with_retry_config


def _rpc_action(action: str) -> str:
    return "".join(part[:1].upper() + part[1:] for part in action.split("_") if part)


def _openapi_rpc(action: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Create/Submit 等 *Command 用 call_api 原样 JSON，与 OpenAPI 调试台一致。"""
    import json

    from alibabacloud_tea_openapi import models as open_api_models
    from alibabacloud_tea_openapi.utils import Utils

    query: dict[str, Any] = {}
    body: dict[str, Any] = {}
    for key, val in payload.items():
        if val is None:
            continue
        if str(key).endswith("Command") and isinstance(val, dict):
            body[key] = json.dumps(val, ensure_ascii=False, separators=(",", ":"))
        else:
            query[key] = val
    req = open_api_models.OpenApiRequest(
        query=Utils.query({k: v for k, v in query.items() if v is not None}),
        body=Utils.parse_to_map(body) if body else None,
    )
    params = open_api_models.Params(
        action=_rpc_action(action),
        version="2023-06-30",
        protocol="HTTPS",
        pathname="/",
        method="POST",
        auth_type="AK",
        style="RPC",
        req_body_type="formData",
        body_type="json",
    )
    try:
        raw = _client().call_api(params, req, _runtime())
    except DataphinError:
        raise
    except Exception as exc:
        raise DataphinError(f"dataphin {action} error: {exc}") from exc
    body_map = raw.get("body") if isinstance(raw, dict) else None
    return body_map if isinstance(body_map, dict) else {}


def _invoke(action: str, request_cls_name: str, payload: dict[str, Any]) -> dict[str, Any]:
    """调用 SDK，返回 body dict，不校验 Success；SubmitBatchTask 使用 SDK 嵌套请求模型。"""
    if action != "submit_batch_task" and any(
        str(k).endswith("Command") and isinstance(payload.get(k), dict) for k in payload
    ):
        return _openapi_rpc(action, payload)
    models = _models()
    client = _client()
    request = getattr(models, request_cls_name)().from_map(payload)
    if action == "submit_batch_task":
        _prepare_sdk_submit_command(request, payload)
    else:
        _bind_raw_commands(request, payload)
    with_options = getattr(client, f"{action}_with_options", None)
    try:
        if with_options is not None:
            resp = with_options(request, _runtime())
        else:
            resp = getattr(client, action)(request)
    except DataphinError:
        raise
    except Exception as exc:
        raise DataphinError(f"dataphin {action} error: {exc}") from exc
    return _body_map(resp)


def _call(action: str, request_cls_name: str, payload: dict[str, Any]) -> dict[str, Any]:
    """按 from_map 构造请求并调用同名 SDK 方法。"""
    return _require_success(action, _invoke(action, request_cls_name, payload))


def _is_already_offline_error(exc: DataphinError) -> bool:
    value = str(exc).lower()
    return any(
        token in value
        for token in (
            "already offline",
            "已下线",
            "not published",
            "unpublished",
            "未发布",
            "无需下线",
        )
    )


def _is_not_found_error(exc: DataphinError) -> bool:
    text = str(exc).lower()
    return (
        "not found" in text
        or "not exist" in text
        or "does not exist" in text
        or "不存在" in text
        or "未找到" in text
        or "no such" in text
    )


def _console_env() -> str:
    """OpenAPI Env：基础模式只有 PROD。URL 里 /dev/ 是数据开发模块，不是 DEV 环境。"""
    return (get_settings().dataphin_console_env or "PROD").strip() or "PROD"


def _normalize_dir(directory: str) -> str:
    path = "/" + (directory or "").strip().strip("/")
    return "/" if path == "/" else path


def _menu_dir(directory: str) -> str:
    """CreateBatchTask.Directory 必须带尾斜杠，否则 FileId 无法挂到菜单树（幽灵节点）。"""
    path = _normalize_dir(directory)
    return "/" if path == "/" else path + "/"


def _file_type_of(item: dict[str, Any]) -> str:
    return str(item.get("FileType") or item.get("Type") or "").lower()


def _is_dir_type(file_type: str) -> bool:
    return file_type in ("directory", "dir", "folder")


def _parse_file_list(data: dict[str, Any]) -> dict[str, int]:
    out: dict[str, int] = {}
    for item in data.get("FileList") or []:
        name = item.get("Name")
        file_id = item.get("Id")
        if not name or not file_id:
            continue
        if _is_dir_type(_file_type_of(item)):
            continue
        out[str(name)] = int(file_id)
    return out


def _parse_dir_list(data: dict[str, Any]) -> dict[str, int]:
    out: dict[str, int] = {}
    for item in data.get("FileList") or []:
        name = item.get("Name")
        file_id = item.get("Id")
        if not name or not file_id:
            continue
        if not _is_dir_type(_file_type_of(item)):
            continue
        out[str(name)] = int(file_id)
    return out


def _list_files_body(directory: str, *, recursive: bool = False) -> dict[str, Any]:
    path = _normalize_dir(directory)
    query_dir = "/" if path == "/" else path + "/"
    s = get_settings()
    return _call(
        "list_files",
        "ListFilesRequest",
        {
            "OpTenantId": s.dataphin_tenant_id,
            "ListQuery": {
                "ProjectId": s.dataphin_project_id,
                "Category": DIRECTORY_CATEGORY_CODE,
                "Directory": query_dir,
                "Recursive": bool(recursive),
                "Env": _console_env(),
            },
        },
    )


def _directory_reachable(directory: str) -> bool:
    """ListFiles 该路径成功则目录存在（改名后父级列表可能暂未带上子目录 FileId）。"""
    try:
        _list_files_body(directory)
        return True
    except DataphinError as exc:
        if _is_not_found_error(exc):
            return False
        raise


def list_directory_files(directory: str) -> dict[str, int]:
    """列出菜单树目录下文件名 -> FileId。目录不存在时返回空。"""
    try:
        data = _list_files_body(directory)
    except DataphinError as exc:
        if _is_not_found_error(exc):
            return {}
        raise
    return _parse_file_list(data)


def list_directory_dirs(directory: str) -> dict[str, int]:
    """列出菜单树目录下子目录名 -> FileId。目录不存在时返回空。"""
    path = _normalize_dir(directory)
    cached = _dir_children_cache.get(path)
    if cached is not None:
        return cached
    try:
        data = _list_files_body(path)
        mapping = _parse_dir_list(data)
    except DataphinError as exc:
        if not _is_not_found_error(exc):
            raise
        mapping = {}
    with _lock:
        _dir_children_cache[path] = mapping
    return mapping


def _exact_dir_file_id(directory: str) -> int | None:
    path = _normalize_dir(directory)
    if path == "/":
        return None
    if path in _dir_id_cache:
        return _dir_id_cache[path]
    parent, _, name = path.rpartition("/")
    parent = parent or "/"
    fid = list_directory_dirs(parent).get(name)
    with _lock:
        _dir_id_cache[path] = fid
    return fid


def get_directory_file_id(directory: str) -> int | None:
    """精确目录 FileId。不存在返回 None。根目录无 FileId。"""
    return _exact_dir_file_id(directory)


def _remember_dir(parent: str, name: str, file_id: int) -> str:
    parent = _normalize_dir(parent)
    path = parent.rstrip("/") + "/" + name if parent != "/" else "/" + name
    with _lock:
        children = dict(_dir_children_cache.get(parent) or {})
        children[name] = file_id
        _dir_children_cache[parent] = children
        _dir_id_cache[path] = file_id
    return path


def _drop_dir_lookup(parent: str, path: str) -> None:
    with _lock:
        _dir_children_cache.pop(_normalize_dir(parent), None)
        _dir_id_cache.pop(_normalize_dir(path), None)


def _is_already_exists_dir_error(exc: DataphinError) -> bool:
    text = str(exc).lower()
    return any(
        token in text
        for token in (
            "already exist",
            "already exists",
            "duplicate",
            "existed",
            "已存在",
        )
    )


def create_directory(parent: str, name: str) -> int:
    """在 parent 下创建子目录，返回 FileId。"""
    parent = _normalize_dir(parent)
    folder = (name or "").strip()
    if not folder or "/" in folder:
        raise DataphinError(f"dataphin create_directory: illegal name={name!r}")
    s = get_settings()
    data = _call(
        "create_directory",
        "CreateDirectoryRequest",
        {
            "OpTenantId": s.dataphin_tenant_id,
            "CreateCommand": {
                "ProjectId": s.dataphin_project_id,
                "Category": DIRECTORY_CATEGORY_CODE,
                "Directory": parent,
                "Name": folder,
            },
        },
    )
    file_id = data.get("FileId")
    if not file_id:
        raise DataphinError(
            f"dataphin create_directory missing FileId parent={parent} name={folder}"
        )
    fid = int(file_id)
    path = _remember_dir(parent, folder, fid)
    LOG.info("dataphin directory created path=%s file_id=%s", path, fid)
    return fid


def first_file_in_directory(directory: str) -> int | None:
    """目录下任意一个代码文件 FileId（进程内缓存）。codeManage 只能打开文件。"""
    path = _normalize_dir(directory)
    if path in _dir_file_cache:
        return _dir_file_cache[path]
    files = list_directory_files(path)
    fid = next(iter(files.values())) if files else None
    with _lock:
        _dir_file_cache[path] = fid
    return fid


def ensure_directory(directory: str) -> int | None:
    """确保精确目录存在：缓存命中不打 ListFiles；未命中才查，没有则 CreateDirectory。"""
    path = _normalize_dir(directory)
    if path == "/":
        return None
    parts = [p for p in path.split("/") if p]
    parent = "/"
    fid: int | None = None
    for i, name in enumerate(parts):
        cur = "/" + "/".join(parts[: i + 1])
        fid = _exact_dir_file_id(cur)
        if fid is not None:
            parent = cur
            continue
        try:
            fid = create_directory(parent, name)
        except DataphinError as exc:
            if not _is_already_exists_dir_error(exc):
                raise
            _drop_dir_lookup(parent, cur)
            fid = _exact_dir_file_id(cur)
            if fid is None and not _directory_reachable(cur):
                raise DataphinError(
                    f"dataphin create_directory exists but not found: {cur}"
                ) from exc
            if fid is None:
                LOG.info("dataphin directory exists without FileId path=%s", cur)
        parent = cur
    return fid


def node_from_lookup(data: dict[str, Any]) -> dict[str, str] | None:
    """解析 GetPhysicalNodeByOutputName body：有 Id 即命中；无节点视为未找到；鉴权失败抛错。"""
    info = data.get("NodeInfo") or {}
    node_id = info.get("Id")
    if node_id:
        return {
            "node_id": str(node_id),
            "name": str(info.get("Name") or ""),
            "status": str(info.get("Status") or ""),
        }
    text = f"{data.get('Code') or ''} {data.get('Message') or ''}"
    if _is_auth_error_text(text):
        raise DataphinError(
            f"dataphin get_physical_node_by_output_name failed: code={data.get('Code')} message={data.get('Message')}"
        )
    return None


def get_node_by_output_name(output_name: str) -> dict[str, str] | None:
    """按节点输出名查生产物理节点；不存在返回 None。不提交、不发布。"""
    name = (output_name or "").strip()
    if not name:
        return None
    s = get_settings()
    try:
        data = _invoke(
            "get_physical_node_by_output_name",
            "GetPhysicalNodeByOutputNameRequest",
            {
                "OpTenantId": s.dataphin_tenant_id,
                "OutputName": name,
                "Env": _console_env(),
            },
        )
    except DataphinError as exc:
        if _is_not_found_error(exc):
            return None
        raise
    parsed = node_from_lookup(data)
    if parsed and not parsed.get("name"):
        parsed["name"] = name
    return parsed


def get_batch_task_info(file_id: int) -> dict[str, Any] | None:
    """按目录树 FileId 取任务详情（含生产 NodeId / 是否已发布）。下线后仍可能返回 TaskInfo。"""
    s = get_settings()
    try:
        data = _invoke(
            "get_batch_task_info",
            "GetBatchTaskInfoRequest",
            {
                "OpTenantId": s.dataphin_tenant_id,
                "ProjectId": s.dataphin_project_id,
                "FileId": int(file_id),
                "Env": _console_env().lower(),
            },
        )
    except DataphinError as exc:
        if _is_not_found_error(exc):
            return None
        raise
    info = data.get("TaskInfo") or {}
    if not info:
        text = f"{data.get('Code') or ''} {data.get('Message') or ''}"
        if _is_auth_error_text(text):
            raise DataphinError(
                f"dataphin get_batch_task_info failed: code={data.get('Code')} message={data.get('Message')}"
            )
        return None
    node_id = info.get("NodeId")
    return {
        "node_id": str(node_id) if node_id else None,
        "name": str(info.get("NodeName") or info.get("Name") or ""),
        "code": str(info.get("Code") or ""),
        "param_list": info.get("ParamList") or [],
        "published": info.get("Published"),
        "paused": info.get("Paused"),
        "node_status": info.get("NodeStatus"),
        "outputs": [str(x) for x in (info.get("NodeOutputNameList") or []) if x],
        # 项目级 DagId（如 d_123）；create 后即可读，用于推导 virtual_root_node
        "dag_id": str(info.get("DagId") or "").strip() or None,
    }


def lookup_ops_node(task_name: str, file_id: int | None = None) -> dict[str, Any] | None:
    """按任务名取运维节点（含是否暂停）。

    ListNodes.Name 与任务名全等。输出名「项目名.任务名」走 GetPhysicalNodeByOutputName，不在这里拆。
    ListNodes 未命中返回 None，不代表已下线。
    有 file_id 且 GetBatchTaskInfo.Published=false 时返回 unpublished=True。
    鉴权等非 not-found 错误向上抛。
    """
    name = (task_name or "").strip()
    if not name:
        return None
    s = get_settings()
    try:
        data = _call(
            "list_nodes",
            "ListNodesRequest",
            {
                "OpTenantId": s.dataphin_tenant_id,
                "Env": _console_env(),
                "ListQuery": {
                    "ProjectId": s.dataphin_project_id,
                    "NodeBizType": "SCRIPT",
                    "NodeSubBizTypeList": ["PYTHON"],
                    "ScheduleType": "NORMAL",
                    "SearchText": name,
                    "Page": 1,
                    "PageSize": 50,
                },
            },
        )
    except DataphinError as exc:
        if _is_not_found_error(exc):
            return _unpublished_from_file(file_id)
        raise
    for item in ((data.get("PageResult") or {}).get("NodeList") or []):
        if str(item.get("Name") or "") != name:
            continue
        node_id = item.get("Id")
        if not node_id:
            continue
        return {
            "node_id": str(node_id),
            "schedule_paused": bool(item.get("SchedulePaused")),
            "has_prod": item.get("HasProd"),
        }
    return _unpublished_from_file(file_id)


def _unpublished_from_file(file_id: int | None) -> dict[str, Any] | None:
    """仅 Published=false 视为明确未发布；文件不存在或字段缺失不当 miss。"""
    if not file_id:
        return None
    info = get_batch_task_info(int(file_id))
    if info is not None and info.get("published") is False:
        return {"unpublished": True}
    return None


def lookup_ops_nodes(
    names: list[str],
    file_ids: dict[str, int | None] | None = None,
) -> dict[str, dict[str, Any]]:
    """只查给定任务名。未出现在结果里的名称视为未查到，不得写成 unpublished。"""
    ids = file_ids or {}
    out: dict[str, dict[str, Any]] = {}
    seen: set[str] = set()
    for raw in names:
        name = (raw or "").strip()
        if not name or name in seen:
            continue
        seen.add(name)
        hit = lookup_ops_node(name, file_id=ids.get(name))
        if hit:
            out[name] = hit
    return out


def _list_node_by_name(task_name: str) -> dict[str, str] | None:
    """运维节点列表按 Name 与任务名全等匹配。"""
    hit = lookup_ops_node(task_name)
    if not hit or hit.get("unpublished") or not hit.get("node_id"):
        return None
    return {"node_id": str(hit["node_id"]), "name": task_name, "status": ""}


def lookup_published_node(task_name: str, file_id: int | None = None) -> dict[str, str] | None:
    """同步反查生产节点。GetBatchTaskInfo.Published=false 视为未发布，不再用运维列表回填。"""
    name = (task_name or "").strip()
    if file_id:
        info = get_batch_task_info(file_id)
        if info is not None:
            if info.get("published") is False:
                return None
            if info.get("node_id"):
                return {"node_id": str(info["node_id"]), "name": info.get("name") or name}
            for output in info.get("outputs") or []:
                hit = get_node_by_output_name(output)
                if hit:
                    return hit
    hit = get_node_by_output_name(name)
    if hit:
        return hit
    return _list_node_by_name(name)


NODE_STATUS_PAUSED = 2


def ops_status_from_live(
    node: dict[str, Any] | None,
    *,
    file_known: bool,
) -> str | None:
    """运维侧状态：published / paused / unpublished。未反查到且无 FileId 时为空。"""
    if node:
        if node.get("schedule_paused"):
            return "paused"
        return "published"
    if file_known:
        return "unpublished"
    return None


def ops_status_from_batch_info(info: dict[str, Any] | None) -> str | None:
    """GetBatchTaskInfo 映射运维状态。"""
    if not info:
        return "unpublished"
    paused = bool(info.get("paused")) or info.get("node_status") == NODE_STATUS_PAUSED
    if info.get("published") is False:
        return "unpublished"
    if paused:
        return "paused"
    if info.get("published") or info.get("node_id"):
        return "published"
    return "unpublished"


def offline_batch_task(file_id: int, *, comment: str = "cdc-manager offline") -> None:
    """下线生产调度（保留代码节点，不是删除）。已下线视为成功。"""
    s = get_settings()
    try:
        _call(
            "offline_batch_task",
            "OfflineBatchTaskRequest",
            {
                "OpTenantId": s.dataphin_tenant_id,
                "ProjectId": s.dataphin_project_id,
                "FileId": int(file_id),
                "Comment": comment or "cdc-manager offline",
            },
        )
    except DataphinError as exc:
        if _is_not_found_error(exc) or _is_already_offline_error(exc):
            LOG.info("dataphin offline skip file_id=%s err=%s", file_id, exc)
            return
        raise
    LOG.info("dataphin task offlined file_id=%s", file_id)


def delete_batch_task(file_id: int, *, comment: str = "cdc-manager delete") -> None:
    """删除开发节点。已发布的须先 offline。"""
    s = get_settings()
    _call(
        "delete_batch_task",
        "DeleteBatchTaskRequest",
        {
            "OpTenantId": s.dataphin_tenant_id,
            "DeleteCommand": {
                "ProjectId": s.dataphin_project_id,
                "FileId": int(file_id),
                "Comment": comment or "cdc-manager delete",
            },
        },
    )
    with _lock:
        _dir_file_cache.clear()
    LOG.info("dataphin task deleted file_id=%s", file_id)


def configured_template_id(template_name: str) -> str:
    """按计算模板名取 .env 中配置的模板节点 Id。未配返回空串。"""
    s = get_settings()
    mapping = {
        TPL_SCHEMA_INGESTION: s.dataphin_tpl_schema_ingestion_id,
        TPL_SCHEMA_EVOLVE: s.dataphin_tpl_schema_evolve_id,
        TPL_STG_LOAD: s.dataphin_tpl_stg_load_id,
        TPL_ODS_LOAD: s.dataphin_tpl_ods_load_id,
        TPL_DWD_LOAD: s.dataphin_tpl_dwd_load_id,
        TPL_DWD_READINESS: s.dataphin_tpl_dwd_readiness_id,
    }
    return str(mapping.get(template_name) or "").strip()


def require_template_id(template_name: str) -> str:
    """创建/提交任务必须配置 DATAPHIN_TPL_*_ID。"""
    tpl_id = configured_template_id(template_name)
    if not tpl_id:
        raise DataphinError(
            f"dataphin template id not configured: set DATAPHIN_TPL_*_ID for {template_name}"
        )
    return tpl_id


def resolve_template(template_name: str) -> tuple[str, int, str]:
    """解析模板真实 ID、当前版本和内容，供 SubmitBatchTask 使用。"""
    cached = _template_cache.get(template_name)
    if cached is not None:
        return cached
    s = get_settings()
    configured_id = require_template_id(template_name)
    data = _call(
        "list_batch_templates",
        "ListBatchTemplatesRequest",
        {
            "Env": _console_env(),
            "OpTenantId": s.dataphin_tenant_id,
            "ProjectId": s.dataphin_project_id,
            "ListQuery": {"Keyword": template_name, "PageNum": 1, "PageSize": 50},
        },
    )
    items = ((data.get("PageResult") or {}).get("TemplateList")) or []
    matched = next(
        (
            item
            for item in items
            if str(item.get("Id") or "").strip() == configured_id
            and (not item.get("Name") or item.get("Name") == template_name)
        ),
        None,
    )
    if matched is None:
        raise DataphinError(
            f"dataphin batch template not found or id mismatch: "
            f"name={template_name} id={configured_id}"
        )
    version = int(matched.get("CurrentVersion") or 0)
    content = str(matched.get("Content") or "")
    if not version or not content:
        try:
            template_id = int(configured_id)
        except (TypeError, ValueError) as exc:
            raise DataphinError(
                f"dataphin template id must be numeric: name={template_name} id={configured_id}"
            ) from exc
        versions_data = _call(
            "get_batch_template_versions",
            "GetBatchTemplateVersionsRequest",
            {
                "Env": _console_env(),
                "OpTenantId": s.dataphin_tenant_id,
                "ProjectId": s.dataphin_project_id,
                "TemplateId": template_id,
            },
        )
        versions = ((versions_data.get("Data") or {}).get("TemplateVersionList")) or []
        if versions:
            selected = next(
                (item for item in versions if int(item.get("Version") or 0) == version),
                None,
            )
            if selected is None:
                selected = max(versions, key=lambda item: int(item.get("Version") or 0))
            version = int(selected.get("Version") or version or 0)
            content = str(selected.get("Content") or content)
    if not version or not content:
        raise DataphinError(
            f"dataphin template has no usable version/content: "
            f"name={template_name} id={configured_id}"
        )
    resolved = (configured_id, version, content)
    _template_cache[template_name] = resolved
    return resolved


def _template_id_value(template_name: str) -> str:
    """生产调试 Submit 的 OfflineCodeTemplateId 是字符串。"""
    return require_template_id(template_name)


def _is_exists_error(exc: DataphinError) -> bool:
    if _is_not_found_error(exc):
        return False
    return _is_already_exists_dir_error(exc)


def _create_command(spec: DataphinTaskSpec) -> dict[str, Any]:
    """对齐生产 CreateCommand：仅 Directory/Name/ProjectId/Description/ScheduleType/TaskType。

    Directory 必须尾斜杠，否则私有化会返回幽灵 FileId。
    """
    description = (spec.description or spec.name or "").strip() or spec.name
    return {
        "Directory": _menu_dir(spec.directory),
        "Name": spec.name,
        "ProjectId": get_settings().dataphin_project_id,
        "Description": description,
        "ScheduleType": SCHEDULE_TYPE_PERIODIC,
        "TaskType": TASK_TYPE_PYTHON,
    }


def _file_id_from_create(data: dict[str, Any]) -> int:
    """CreateResult.FileId；部分环境回 NodeId。"""
    result = data.get("CreateResult") if isinstance(data.get("CreateResult"), dict) else {}
    raw = result.get("FileId") or result.get("NodeId") or data.get("FileId") or data.get("NodeId")
    try:
        return int(raw or 0)
    except (TypeError, ValueError):
        return 0


def _probe_task_file(
    spec: DataphinTaskSpec, recorded_file_id: int | None = None
) -> int | None:
    """探查任务节点是否已存在：精确目录 → 父目录 → 队列已记录 FileId。命中即复用。

    已记录 FileId 只在 GetBatchTaskInfo 仍可读且名字一致（或环境不回名字）时复用，
    避免目录改名 / 手工移动后创建重复节点。
    """
    found = _find_file_id_named(spec.name, spec)
    if found:
        return int(found)
    if not recorded_file_id:
        return None
    info = get_batch_task_info(int(recorded_file_id))
    if not info:
        return None
    name = str(info.get("name") or "")
    if name and name != spec.name:
        LOG.warning(
            "dataphin recorded file_id name mismatch file_id=%s expect=%s actual=%s",
            recorded_file_id,
            spec.name,
            name,
        )
        return None
    return int(recorded_file_id)


def ensure_task_file(spec: DataphinTaskSpec, recorded_file_id: int | None = None) -> int:
    """确保任务节点存在：先探查复用，未命中才建目录 + CreateBatchTask。

    recorded_file_id 为队列已记录的 FileId，供探查确认复用；任务已存在时不重复创建。
    """
    s = get_settings()
    ensure_directory(spec.directory)
    existing = _probe_task_file(spec, recorded_file_id)
    if existing:
        LOG.info("dataphin task reuse existing file name=%s file_id=%s", spec.name, existing)
        return int(existing)
    try:
        data = _call(
            "create_batch_task",
            "CreateBatchTaskRequest",
            {
                "OpTenantId": s.dataphin_tenant_id,
                "CreateCommand": _create_command(spec),
            },
        )
    except DataphinError as exc:
        if not _is_exists_error(exc):
            raise
        found = _probe_task_file(spec, recorded_file_id)
        if not found:
            raise DataphinError(
                f"dataphin task exists but file id not found: {spec.directory}/{spec.name}"
            ) from exc
        LOG.info("dataphin task reuse existing file name=%s file_id=%s", spec.name, found)
        return int(found)
    created_id = _file_id_from_create(data)
    if not created_id:
        raise DataphinError(f"dataphin create_batch_task no FileId: {spec.name}")
    listed = list_directory_files(spec.directory).get(spec.name)
    if int(listed or 0) != int(created_id):
        raise DataphinError(
            f"dataphin create_batch_task FileId={created_id} not listed under {spec.directory}/{spec.name}"
        )
    LOG.info(
        "dataphin task created name=%s file_id=%s template=%s",
        spec.name,
        created_id,
        spec.template_name,
    )
    return created_id


def _template_params(params: list[dict[str, str]] | None) -> list[dict[str, str]]:
    """OfflineCodeTemplateParams：Key / Description / Value。"""
    out: list[dict[str, str]] = []
    for item in params or []:
        key = str(item.get("Key") or "").strip()
        if not key:
            continue
        row: dict[str, str] = {"Key": key, "Value": str(item.get("Value") or "")}
        desc = str(item.get("Description") or "").strip()
        if desc:
            row = {"Key": key, "Description": desc, "Value": str(item.get("Value") or "")}
        out.append(row)
    return out


def _physical_upstream(
    output_name: str,
    node_id: str | None = None,
    *,
    strategy: str | None = None,
) -> dict[str, Any]:
    """PHYSICAL 上游。默认 NEAR_LAST（控制台「最近一次」）；根节点传 LAST。"""
    item: dict[str, Any] = {
        "NodeType": "PHYSICAL",
        "SourceNodeOutputName": output_name,
        "PeriodDiff": 0,
        "DependPeriod": dict(_DEPEND_CURRENT_PERIOD),
        "DependStrategy": strategy or _UPSTREAM_STRATEGY_NEAR,
        "SourceNodeEnabled": True,
    }
    resolved = (node_id or "").strip()
    if resolved:
        item["SourceNodeId"] = resolved
    return item


def _submit_schedule(period: str, cron: str) -> dict[str, Any]:
    """小时调度的 cron 仅表示起点；每日重复由自定义时间段和间隔定义。"""
    if period != "HOURLY":
        return {"SchedulePeriod": period, "CronExpression": cron}

    # 兼容每小时写法 0 M * * * ? 和控制台起点写法 0 M 0 * * ?。
    # 不把复杂 cron 默默降级成全天每小时，否则会丢失用户的时间限制。
    parts = (cron or "").split()
    if (
        len(parts) != 6
        or parts[0] != "0"
        or not parts[1].isascii()
        or not parts[1].isdigit()
        or not 0 <= int(parts[1]) <= 59
        or parts[2] not in ("*", "0")
        or parts[3:] != ["*", "*", "?"]
    ):
        raise DataphinError(
            f"dataphin unsupported hourly cron: {cron!r}; "
            "expected 0 M * * * ? or 0 M 0 * * ? (M=0..59)"
        )
    minute = int(parts[1])
    return {
        "SchedulePeriod": "HOURLY",
        "CronExpression": f"0 {minute} 0 * * ?",
        "CustomScheduleConfig": {
            # 私有化接口映射到 CustomIntervalPeriodEnum，而非外层的调度周期枚举。
            # 对齐控制台 customIntervalConfigs[].customIntervalPeriod=DAY：每天重复此时间段。
            "SchedulePeriod": "DAY",
            "Interval": 60,
            "IntervalUnit": "MINUTE",
            "StartTime": f"00:{minute:02d}",
            "EndTime": f"23:{minute:02d}",
        },
    }


def _execute_rerun_config(spec: DataphinTaskSpec) -> dict[str, Any] | None:
    """按任务模板生成 SubmitCommand 的执行失败重试配置。"""
    s = get_settings()
    task_group = "readiness" if spec.template_name == TPL_DWD_READINESS else "ingestion"
    prefix = f"dataphin_{task_group}_retry"
    interval = getattr(s, f"{prefix}_interval", None)
    times = getattr(s, f"{prefix}_times", None)
    if interval is None and times is None:
        return None
    if interval is None or times is None:
        raise DataphinError(
            f"{prefix.upper()}_INTERVAL and {prefix.upper()}_TIMES "
            "must be configured together"
        )
    # ExecuteRerunConfig 为整体替换对象，必须一次传齐；接口要求两个自定义值为 string。
    return {
        "FollowSystem": False,
        "CustomRerunInterval": str(interval),
        "CustomRerunTimes": str(times),
    }


def _submit_command(spec: DataphinTaskSpec, file_id: int) -> dict[str, Any]:
    """对齐生产 SubmitCommand。上游输出名由 prepare_submit_command 解析。"""
    s = get_settings()
    cmd: dict[str, Any] = {
        "ProjectId": s.dataphin_project_id,
        "FileId": int(file_id),
        "Comment": "cdc-manager auto onboard",
        "Name": spec.name,
        **_submit_schedule(spec.schedule_period, spec.cron_expression),
        "UpStreamList": [_physical_upstream(upstream) for upstream in spec.upstreams],
        "OfflineCodeTemplateId": _template_id_value(spec.template_name),
        "OfflineCodeTemplateParams": _template_params(spec.params),
        "Code": "",
    }
    rerun_config = _execute_rerun_config(spec)
    if rerun_config is not None:
        cmd["ExecuteRerunConfig"] = rerun_config
    engine = (s.dataphin_python_engine or "").strip()
    if engine:
        cmd["Engine"] = engine
    cmd["NodeOutputNameList"] = [spec.name]
    return cmd


def _find_file_id_named(name: str, spec: DataphinTaskSpec) -> int | None:
    path = _normalize_dir(spec.directory)
    dirs = [path]
    if path != "/":
        dirs.append(path.rsplit("/", 1)[0] or "/")
    seen: set[str] = set()
    for directory in dirs:
        if directory in seen:
            continue
        seen.add(directory)
        found = list_directory_files(directory).get(name)
        if found:
            return int(found)
    return None


def _dev_object_deps(file_id: int) -> list[dict[str, Any]]:
    """开发对象上游依赖（含 virtual_root_node）。"""
    s = get_settings()
    data = _invoke(
        "get_dev_object_dependency",
        "GetDevObjectDependencyRequest",
        {
            "OpTenantId": s.dataphin_tenant_id,
            "ProjectId": s.dataphin_project_id,
            "ObjectFrom": "DATA_PROCESS",
            "ObjectType": "FILE_ID",
            "ObjectId": str(int(file_id)),
        },
    )
    deps = data.get("DevObjectDependencyList")
    return deps if isinstance(deps, list) else []


def _root_output_from_dag_id(dag_id: str) -> str | None:
    """TaskInfo.DagId（d_123）→ virtual_root_node_123；与 project/tenant id 无关。"""
    raw = str(dag_id or "").strip()
    if not raw:
        return None
    num = raw[2:] if raw.lower().startswith("d_") else raw
    if not num.isdigit():
        return None
    return f"{_VIRTUAL_ROOT_PREFIX}{num}"


def _root_upstream_item(output_name: str, node_id: str | None = None) -> dict[str, Any]:
    resolved_id = (node_id or "").strip()
    if not resolved_id:
        hit = get_node_by_output_name(output_name)
        resolved_id = str(hit["node_id"]) if hit and hit.get("node_id") else ""
    # 虚拟根无物理 n_xxx；OpenAPI 要求 SourceNodeId 用 Name 形式
    if not resolved_id:
        resolved_id = output_name
    item = _physical_upstream(
        output_name, resolved_id, strategy=_UPSTREAM_STRATEGY_LAST
    )
    item["EdgeDependencyStrategy"] = _EDGE_ALL_SUCCESS
    return item


def _root_from_dep_item(dep: dict[str, Any]) -> dict[str, Any] | None:
    output = str(dep.get("NodeOutputName") or dep.get("NodeName") or "").strip()
    sub = str(dep.get("SubBizType") or "").upper()
    if sub != "VIRTUAL" and not output.startswith(_VIRTUAL_ROOT_PREFIX):
        return None
    if not output:
        return None
    node_id = str(dep.get("NodeId") or "").strip() or None
    return _root_upstream_item(output, node_id)


def _iter_root_candidate_file_ids(spec: DataphinTaskSpec, file_id: int) -> list[int]:
    ids: list[int] = []
    seen: set[int] = set()

    def _add(raw: int | None) -> None:
        value = int(raw or 0)
        if value <= 0 or value in seen:
            return
        seen.add(value)
        ids.append(value)

    _add(file_id)
    for upstream in spec.upstreams:
        _add(_find_file_id_named(upstream, spec))
    try:
        for fid in list_directory_files(spec.directory).values():
            _add(int(fid))
            if len(ids) >= 30:
                return ids
    except DataphinError:
        pass
    s = get_settings()
    for root in ((s.dataphin_ingestion_dir or "").strip(), (s.dataphin_readiness_dir or "").strip()):
        if not root:
            continue
        try:
            data = _list_files_body(root, recursive=True)
        except DataphinError:
            continue
        for item in data.get("FileList") or []:
            if _is_dir_type(_file_type_of(item)):
                continue
            try:
                _add(int(item.get("Id") or 0))
            except (TypeError, ValueError):
                continue
            if len(ids) >= 40:
                return ids
    return ids


def _virtual_root_upstream(spec: DataphinTaskSpec, file_id: int = 0) -> dict[str, Any]:
    """控制台调度模板会自动加根节点；自定义依赖必须显式追加 virtual_root_node。

    优先 DATAPHIN_ROOT_NODE_OUTPUT；否则用任一 FileId 的 TaskInfo.DagId 推导
    （create 后即可读，无需已有控制台调度任务）；再回退扫描开发对象依赖。
    """
    global _virtual_root_cache
    if _virtual_root_cache:
        return dict(_virtual_root_cache)
    configured = str(get_settings().dataphin_root_node_output or "").strip()
    if configured:
        item = _root_upstream_item(configured)
        _virtual_root_cache = item
        return dict(item)
    for candidate in _iter_root_candidate_file_ids(spec, file_id):
        try:
            info = get_batch_task_info(candidate)
        except DataphinError:
            info = None
        output = _root_output_from_dag_id(str((info or {}).get("dag_id") or ""))
        if output:
            # SourceNodeId / SourceNodeOutputName 均填 Name 形式
            item = _root_upstream_item(output, output)
            _virtual_root_cache = item
            return dict(item)
        try:
            deps = _dev_object_deps(candidate)
        except DataphinError:
            continue
        for dep in deps:
            found = _root_from_dep_item(dep)
            if found:
                _virtual_root_cache = found
                return dict(found)
    raise DataphinError(
        "dataphin virtual root node not found: set DATAPHIN_ROOT_NODE_OUTPUT "
        "or ensure GetBatchTaskInfo returns TaskInfo.DagId"
    )


def _resolved_upstreams(spec: DataphinTaskSpec, file_id: int = 0) -> list[dict[str, Any]]:
    """Submit 的 SourceNodeOutputName 必须是上游节点真实输出名（常为 hash），并追加根节点。"""
    rows: list[dict[str, Any]] = []
    for upstream in spec.upstreams:
        hit = get_node_by_output_name(upstream)
        output = upstream
        node_id = str(hit["node_id"]) if hit and hit.get("node_id") else None
        if hit is None:
            upstream_file_id = _find_file_id_named(upstream, spec)
            if not upstream_file_id:
                raise DataphinError(f"dataphin upstream not found: {upstream}")
            info = get_batch_task_info(upstream_file_id)
            outputs = (info or {}).get("outputs") or []
            if not outputs:
                raise DataphinError(
                    f"dataphin upstream has no output name, submit it first: {upstream}"
                )
            output = str(outputs[0])
            node_id = str((info or {}).get("node_id") or "") or None
        rows.append(_physical_upstream(output, node_id))
    root = _virtual_root_upstream(spec, file_id)
    outputs = {str(row.get("SourceNodeOutputName") or "") for row in rows}
    if str(root.get("SourceNodeOutputName") or "") not in outputs:
        rows.append(root)
    return rows


def prepare_submit_command(spec: DataphinTaskSpec, file_id: int) -> dict[str, Any]:
    """补全模板、真实上游（含根节点）与输出名。"""
    template_id = require_template_id(spec.template_name)
    command = _submit_command(spec, file_id)
    command["OfflineCodeTemplateId"] = template_id
    command["CodeTemplateVersion"] = -1
    command["Code"] = ""
    info = get_batch_task_info(file_id)
    outputs = [str(x) for x in (info or {}).get("outputs") or [] if x]
    if outputs:
        command["NodeOutputNameList"] = outputs
    command["UpStreamList"] = _resolved_upstreams(spec, file_id)
    return command


def submit_and_publish(spec: DataphinTaskSpec, file_id: int) -> DataphinTaskResult:
    """BASIC 首次发布与重新发布复用同一提交路径，提交成功即生效。"""
    command = prepare_submit_command(spec, file_id)
    data = _call(
        "submit_batch_task",
        "SubmitBatchTaskRequest",
        {
            "OpTenantId": get_settings().dataphin_tenant_id,
            "SubmitCommand": command,
        },
    )
    # 仅使用本次成功响应，不以旧生产状态或旧提交记录兜底。
    result = data.get("SubmitResult") if isinstance(data.get("SubmitResult"), dict) else {}
    node_id = result.get("NodeId") or data.get("NodeId")
    if not node_id:
        raise DataphinError(f"dataphin submit returned no NodeId: {spec.name}; file_id={file_id}")
    LOG.info(
        "dataphin task ready name=%s file_id=%s node_id=%s published=True",
        spec.name,
        file_id,
        node_id,
    )
    return DataphinTaskResult(
        file_id=int(file_id),
        node_id=str(node_id),
        submit_id=None,
        published=True,
    )
