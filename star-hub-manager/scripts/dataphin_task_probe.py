"""本地联调 Dataphin 计算任务：查询已有任务（ListFiles / GetBatchTaskInfo），按约定创建-提交-发布。

在 cdc-manager 目录执行（读 .env 里 DATAPHIN_*）：

  py -3 scripts/dataphin_task_probe.py list --dir /ingestion/cdc-i012
  py -3 scripts/dataphin_task_probe.py get --dir /ingestion/cdc-i012 --name cdc_schema_ingestion_i012
  py -3 scripts/dataphin_task_probe.py get --file-id 7313392279730240
  py -3 scripts/dataphin_task_probe.py scan
  py -3 scripts/dataphin_task_probe.py create --instance i012 --schema lute_finance --kind schema_evolve

CreateBatchTask 建节点；SubmitBatchTask 绑 OfflineCodeTemplateId + 参数 + cron。GetBatchTaskInfo 走 call_api 原始 body，避免 SDK TaskInfo.from_map 丢掉私有化字段。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import warnings
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_settings
from app.services import dataphin as dp

# SDK GetBatchTaskInfo.TaskInfo 已声明字段（PascalCase）。打印时标出此外的键。
_SDK_TASKINFO_KEYS = {
    "Code",
    "CronExpression",
    "CustomScheduleConfig",
    "DagId",
    "DataSourceCatalog",
    "DataSourceId",
    "DataSourceSchema",
    "DevelopOwnerId",
    "DevelopOwnerIdList",
    "DevelopOwnerName",
    "DevelopOwnerNameList",
    "FileId",
    "HasDevNode",
    "Name",
    "NeedPublish",
    "NodeDescription",
    "NodeFrom",
    "NodeId",
    "NodeName",
    "NodeOutputNameList",
    "NodeStatus",
    "OperatorUserId",
    "OpsOwnerId",
    "OpsOwnerIdList",
    "OpsOwnerName",
    "OpsOwnerNameList",
    "OwnerName",
    "OwnerUserId",
    "ParamList",
    "Paused",
    "Priority",
    "ProjectId",
    "Published",
    "Remark",
    "Rerunable",
    "SchedulePeriod",
    "ScheduleType",
    "SparkClientInfo",
    "Status",
    "TaskType",
    "UpStreamList",
}

_LONG_KEYS = {"Code", "Content", "Sql"}
_MAX_STR = 400


def _dump(obj: Any) -> None:
    print(json.dumps(_trim(obj), ensure_ascii=False, indent=2, default=str))


def _trim(obj: Any) -> Any:
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if k in _LONG_KEYS and isinstance(v, str) and len(v) > _MAX_STR:
                out[k] = v[:_MAX_STR] + f"... <truncated len={len(v)}>"
            else:
                out[k] = _trim(v)
        return out
    if isinstance(obj, list):
        return [_trim(x) for x in obj]
    return obj


def _rpc(*, action: str, query: dict[str, Any] | None = None, body: dict[str, Any] | None = None) -> dict[str, Any]:
    """绕过 Response.from_map，拿 OpenAPI 原始 map（含 SDK 模型没有的字段）。"""
    from alibabacloud_tea_openapi import models as open_api_models
    from alibabacloud_tea_openapi.utils import Utils

    client = dp._client()
    req = open_api_models.OpenApiRequest(
        query=Utils.query({k: v for k, v in (query or {}).items() if v is not None}),
        body=Utils.parse_to_map(body) if body else None,
    )
    params = open_api_models.Params(
        action=action,
        version="2023-06-30",
        protocol="HTTPS",
        pathname="/",
        method="POST",
        auth_type="AK",
        style="RPC",
        req_body_type="formData",
        body_type="json",
    )
    return client.call_api(params, req, dp._runtime())


def _rpc_body(raw: dict[str, Any]) -> dict[str, Any]:
    body = raw.get("body") if isinstance(raw.get("body"), dict) else raw
    return body if isinstance(body, dict) else {}


def _settings_banner() -> None:
    s = get_settings()
    print("=== settings ===")
    print(
        json.dumps(
            {
                "endpoint": s.dataphin_endpoint,
                "ignore_ssl": s.dataphin_ignore_ssl,
                "tenant_id": s.dataphin_tenant_id,
                "project_id": s.dataphin_project_id,
                "console_env": s.dataphin_console_env,
            },
            ensure_ascii=False,
            indent=2,
        )
    )


def cmd_list(directory: str, *, recursive: bool, env: str, category: str) -> None:
    s = get_settings()
    path = "/" if directory.strip() in ("", "/") else "/" + directory.strip("/")
    list_query = {
        "ProjectId": s.dataphin_project_id,
        "Category": category,
        "Directory": path,
        "Recursive": recursive,
        "Env": env,
    }
    print("=== ListFiles ListQuery ===")
    _dump(list_query)
    data = dp._invoke(
        "list_files",
        "ListFilesRequest",
        {"OpTenantId": s.dataphin_tenant_id, "ListQuery": list_query},
    )
    files = data.get("FileList") or []
    print(f"=== ListFiles result count={len(files)} Success={data.get('Success')} ===")
    _dump(data)
    if not files:
        print(
            "FileList 为空：该 Env/Category/路径下没有一级节点。"
            "不要重复这条查询，改跑: py -3 scripts/dataphin_task_probe.py scan"
        )


def _list_once(*, directory: str, env: str, recursive: bool, category: str) -> list[dict[str, Any]]:
    s = get_settings()
    path = "/" if directory.strip() in ("", "/") else "/" + directory.strip("/")
    data = dp._invoke(
        "list_files",
        "ListFilesRequest",
        {
            "OpTenantId": s.dataphin_tenant_id,
            "ListQuery": {
                "ProjectId": s.dataphin_project_id,
                "Category": category,
                "Directory": path,
                "Recursive": recursive,
                "Env": env,
            },
        },
    )
    return list(data.get("FileList") or [])


def cmd_scan(*, category: str) -> None:
    """根目录 + ingestion/readiness，PROD/DEV 各打一遍，找出控制台对应的 OpenAPI 路径。"""
    dirs = ["/", "/ingestion", "/readiness"]
    envs = ["PROD", "DEV"]
    print("=== scan (non-recursive) ===")
    hits = 0
    for env in envs:
        for directory in dirs:
            files = _list_once(directory=directory, env=env, recursive=False, category=category)
            names = []
            for item in files:
                kind = item.get("FileType") or item.get("Type") or ""
                names.append(f"{item.get('Name')}({kind}:{item.get('Id')})")
            mark = "HIT" if files else "empty"
            if files:
                hits += 1
            print(f"{mark:5} env={env:4} dir={directory:12} count={len(files)} {names[:15]}")
    if hits == 0:
        print("全部为空。再试递归根目录：")
        for env in envs:
            files = _list_once(directory="/", env=env, recursive=True, category=category)
            names = [str(item.get("Name")) for item in files[:30]]
            print(f"recursive env={env} count={len(files)} {names}")
            if files:
                hits += 1
    if hits == 0:
        print("ListFiles 在当前租户/项目下扫不到 codeManage 节点，get 请改用控制台 URL 里的任务 FileId。")


def _try_rpc(*, action: str, query: dict[str, Any]) -> dict[str, Any]:
    try:
        return _rpc_body(_rpc(action=action, query=query))
    except Exception as exc:
        return {"_error": f"{type(exc).__name__}: {exc}"}


def _get_task_raw(file_id: int, *, env: str | None = None) -> dict[str, Any]:
    s = get_settings()
    raw = _rpc(
        action="GetBatchTaskInfo",
        query={
            "OpTenantId": s.dataphin_tenant_id,
            "ProjectId": s.dataphin_project_id,
            "FileId": int(file_id),
            "Env": (env or dp._console_env()).lower(),
            "IncludeAllUpStreams": False,
        },
    )
    return _rpc_body(raw)


def _item_id(item: dict[str, Any]) -> int:
    try:
        return int(item.get("Id") or item.get("FileId") or 0)
    except (TypeError, ValueError):
        return 0


def _find_file_row(file_id: int, name: str | None) -> dict[str, Any] | None:
    """GetBatchTaskInfo 没有 Directory；ListFiles 条目才有。"""
    fid = int(file_id)
    searches = (
        ("PROD", "/ingestion", True),
        ("PROD", "/", True),
        ("DEV", "/ingestion", True),
        ("DEV", "/", True),
    )
    for env, directory, recursive in searches:
        try:
            files = _list_once(
                directory=directory, env=env, recursive=recursive, category="codeManage"
            )
        except Exception as exc:
            print(f"ListFiles skip env={env} dir={directory} err={exc}")
            continue
        print(f"ListFiles search env={env} dir={directory} recursive={recursive} count={len(files)}")
        for item in files:
            if _item_id(item) == fid:
                return {"_searched_env": env, "_searched_dir": directory, **item}
        if name:
            for item in files:
                kind = str(item.get("FileType") or "").lower()
                if str(item.get("Name") or "") == name and kind not in ("directory", "dir", "folder"):
                    return {
                        "_searched_env": env,
                        "_searched_dir": directory,
                        "_matched_by": "name",
                        **item,
                    }
    return None


def _taskinfo_index(info: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, val in sorted(info.items()):
        if isinstance(val, str):
            out[key] = f"str len={len(val)}"
        elif isinstance(val, list):
            out[key] = f"list len={len(val)}"
        else:
            out[key] = val
    return out


def _code_head(code: str, *, lines: int = 8) -> str:
    return "\n".join((code or "").splitlines()[:lines])


def _version_id(item: dict[str, Any]) -> Any:
    return item.get("VersionId") or item.get("Version") or item.get("version")


def _resolve_file_id(*, file_id: int | None, directory: str | None, name: str | None) -> int:
    if file_id:
        return int(file_id)
    if not directory or not name:
        raise SystemExit("get 需要 --file-id，或 --dir + --name")
    found = dp.list_directory_files(directory).get(name)
    if not found:
        raise SystemExit(
            f"ListFiles 找不到 {directory}/{name}。"
            "这个路径对 OpenAPI 是空的，不要再用 --dir/--name。"
            "改用控制台任务 URL 里的 FileId：get --file-id <id>"
        )
    print(f"resolved FileId={found} from {directory}/{name}")
    return int(found)


def cmd_get(
    *,
    file_id: int | None,
    directory: str | None,
    name: str | None,
    full_code: bool,
) -> None:
    s = get_settings()
    fid = _resolve_file_id(file_id=file_id, directory=directory, name=name)
    print(f"=== GetBatchTaskInfo file_id={fid} env={dp._console_env().lower()} (raw) ===")
    body = _get_task_raw(fid)
    if full_code:
        print(json.dumps(body, ensure_ascii=False, indent=2, default=str))
    else:
        _dump(body)
    info = body.get("TaskInfo") or {}
    print("=== TaskInfo field index (Code 只报长度) ===")
    _dump(_taskinfo_index(info))
    extra = sorted(k for k in info.keys() if k not in _SDK_TASKINFO_KEYS)
    print("=== TaskInfo keys not in public SDK model ===")
    print(json.dumps(extra, ensure_ascii=False, indent=2))
    if extra:
        print("=== extra field values ===")
        _dump({k: info.get(k) for k in extra})
    code = str(info.get("Code") or info.get("Content") or "")
    print("=== Code summary ===")
    _dump({"len": len(code), "head": _code_head(code)})

    alt_env = "dev" if dp._console_env().lower() == "prod" else "prod"
    print(f"=== GetBatchTaskInfo env={alt_env} (keys only) ===")
    alt = _try_rpc(
        action="GetBatchTaskInfo",
        query={
            "OpTenantId": s.dataphin_tenant_id,
            "ProjectId": s.dataphin_project_id,
            "FileId": int(fid),
            "Env": alt_env,
            "IncludeAllUpStreams": False,
        },
    )
    alt_info = alt.get("TaskInfo") if isinstance(alt.get("TaskInfo"), dict) else {}
    if alt.get("_error"):
        _dump({"_error": alt["_error"]})
    else:
        _dump(
            {
                "Success": alt.get("Success"),
                "keys": sorted(alt_info.keys()) if alt_info else [],
                "extra_vs_prod": sorted(set(alt_info.keys()) - set(info.keys())),
            }
        )

    print("=== GetBatchTaskVersions ===")
    versions_body = _try_rpc(
        action="GetBatchTaskVersions",
        query={
            "OpTenantId": s.dataphin_tenant_id,
            "ProjectId": s.dataphin_project_id,
            "FileId": int(fid),
        },
    )
    _dump(versions_body)
    version_list = ((versions_body.get("Data") or {}).get("BatchTaskVersionList")) or []

    def _ver_num(item: dict[str, Any]) -> int:
        try:
            return int(_version_id(item) or 0)
        except (TypeError, ValueError):
            return 0

    published = [x for x in version_list if x.get("Published")]
    latest = max(published or version_list, key=_ver_num, default=None)
    vid = _version_id(latest) if isinstance(latest, dict) else None
    if vid is not None:
        print(f"=== GetBatchTaskInfoByVersion version={vid} ===")
        by_ver = _try_rpc(
            action="GetBatchTaskInfoByVersion",
            query={
                "OpTenantId": s.dataphin_tenant_id,
                "ProjectId": s.dataphin_project_id,
                "FileId": int(fid),
                "VersionId": vid,
            },
        )
        ver_info = by_ver.get("TaskInfo") if isinstance(by_ver.get("TaskInfo"), dict) else {}
        _dump(
            {
                "Success": by_ver.get("Success"),
                "_error": by_ver.get("_error"),
                "keys": _taskinfo_index(ver_info) if ver_info else {},
                "extra_vs_GetBatchTaskInfo": sorted(set(ver_info.keys()) - set(info.keys())) if ver_info else [],
            }
        )

    print("=== ListFiles row (Directory / FileType) ===")
    list_row = _find_file_row(fid, str(info.get("Name") or name or "") or None)
    if list_row:
        _dump(list_row)
    else:
        print("未在 /ingestion 或 / 下找到该 FileId。Directory 只能手填。")


def _expected_task(
    *,
    instance: str,
    schema: str | None,
    kind: str,
    table: str | None,
    mode: str | None,
):
    from app.services import dataphin_tasks as dt

    if kind == dt.KIND_SCHEMA_INGESTION:
        return dt.expected_ingestion(instance)
    if kind == dt.KIND_DWD_READINESS:
        if not schema or not table or not mode:
            raise SystemExit("dwd_readiness 需要 --schema --table --mode")
        return dt.expected_dwd_readiness(instance, schema, table, mode)
    if not schema:
        raise SystemExit(f"{kind} 需要 --schema")
    for item in dt.expected_schema_chain(instance, schema):
        if item.task_kind == kind:
            return item
    raise SystemExit(f"未知 --kind={kind}，可选: {', '.join(sorted(dt.KNOWN_TASK_KINDS))}")


def _spec_from_expected(exp) -> dp.DataphinTaskSpec:
    from app.services import dataphin_tasks as dt

    s = get_settings()
    if exp.schedule_template == dt.SCHEDULE_TEMPLATE_DWD_READINESS_DAY:
        period, cron = "DAILY", s.dataphin_dwd_readiness_day_cron
    elif exp.schedule_template == dt.SCHEDULE_TEMPLATE_DWD_READINESS:
        period, cron = "HOURLY", s.dataphin_dwd_readiness_cron
    else:
        period, cron = "HOURLY", s.dataphin_hourly_cron
    modules = {
        dt.KIND_SCHEMA_INGESTION: ["pymysql", "oss2"],
        dt.KIND_STG_LOAD: ["pymysql", "oss2"],
    }.get(exp.task_kind, ["pymysql"])
    target = f"{exp.instance}" + (f".{exp.schema}" if exp.schema else "")
    return dp.DataphinTaskSpec(
        name=exp.task_name,
        directory=exp.directory,
        template_name=exp.template_name,
        schedule_period=period,
        cron_expression=cron,
        params=list(exp.params),
        upstreams=list(exp.upstreams),
        python_modules=modules,
        description=f"cdc-manager probe: {exp.task_kind} {target}",
    )


def cmd_create(
    *,
    instance: str,
    schema: str | None,
    kind: str,
    table: str | None,
    mode: str | None,
    dry_run: bool,
    create_only: bool,
    file_id: int | None = None,
) -> None:
    dp.require_create_ready()
    spec = _spec_from_expected(
        _expected_task(instance=instance, schema=schema, kind=kind, table=table, mode=mode)
    )
    print("=== CreateCommand ===")
    _dump(dp._create_command(spec))
    print("=== SubmitCommand (FileId placeholder) ===")
    _dump(dp._submit_command(spec, 0))
    if dry_run:
        print("dry-run: 未调用 Create/Submit")
        return
    resolved_id = dp.ensure_task_file(spec, file_id)
    print(
        f"=== created/reused FileId={resolved_id} name={spec.name} dir={spec.directory} ==="
    )
    if create_only:
        print("create-only: 未 Submit/Publish")
        return
    resolved = dp.prepare_submit_command(spec, resolved_id)
    printable = dict(resolved)
    if "Code" in printable:
        printable["Code"] = f"<len={len(str(resolved.get('Code') or ''))}>"
    print("=== SubmitCommand (resolved) ===")
    _dump(printable)
    result = dp.submit_and_publish(spec, resolved_id)
    print("=== Submit/Publish result ===")
    _dump(
        {
            "file_id": result.file_id,
            "node_id": result.node_id,
            "submit_id": result.submit_id,
            "published": result.published,
        }
    )


def main() -> None:
    p = argparse.ArgumentParser(description="Dataphin 任务查询/创建本地探针")
    sub = p.add_subparsers(dest="cmd", required=True)

    p_list = sub.add_parser("list", help="列出目录下文件")
    p_list.add_argument("--dir", required=True)
    p_list.add_argument("--recursive", action="store_true", help="递归列出子目录")
    p_list.add_argument("--env", default="", help="ListFiles Env，默认 DATAPHIN_CONSOLE_ENV")
    p_list.add_argument("--category", default="codeManage", help="菜单树类目，默认 codeManage")
    p_scan = sub.add_parser("scan", help="扫描 /、/ingestion、PROD/DEV，定位真实目录")
    p_scan.add_argument("--category", default="codeManage")

    p_get = sub.add_parser("get", help="查已有任务原始 TaskInfo")
    p_get.add_argument("--file-id", type=int, default=None)
    p_get.add_argument("--dir", default=None)
    p_get.add_argument("--name", default=None)
    p_get.add_argument("--full-code", action="store_true", help="打印完整 Code，默认只打长度和开头")

    p_create = sub.add_parser("create", help="按约定 CreateBatchTask + SubmitBatchTask + Publish")
    p_create.add_argument("--instance", required=True)
    p_create.add_argument("--schema", default=None)
    p_create.add_argument("--kind", required=True, help="schema_evolve / schema_ingestion / stg_load / ods_load / dwd_load / dwd_readiness")
    p_create.add_argument("--table", default=None, help="dwd_readiness 必填")
    p_create.add_argument("--mode", default=None, help="dwd_readiness 必填")
    p_create.add_argument("--dry-run", action="store_true", help="只打印 Create/Submit 命令，不调 OpenAPI")
    p_create.add_argument("--create-only", action="store_true", help="只 Create，不 Submit/Publish")
    p_create.add_argument("--file-id", type=int, default=None, help="队列已记录 FileId，命中即复用")

    args = p.parse_args()
    warnings.filterwarnings("ignore", message="Unverified HTTPS request")
    s = get_settings()
    if not (s.dataphin_access_key_id and s.dataphin_tenant_id and s.dataphin_project_id):
        raise SystemExit("缺少 DATAPHIN_ACCESS_KEY_ID / DATAPHIN_TENANT_ID / DATAPHIN_PROJECT_ID")
    _settings_banner()
    if args.cmd == "list":
        cmd_list(
            args.dir,
            recursive=args.recursive,
            env=(args.env or dp._console_env()).strip(),
            category=args.category,
        )
    elif args.cmd == "scan":
        cmd_scan(category=args.category)
    elif args.cmd == "get":
        cmd_get(
            file_id=args.file_id,
            directory=args.dir,
            name=args.name,
            full_code=args.full_code,
        )
    elif args.cmd == "create":
        cmd_create(
            instance=args.instance,
            schema=args.schema,
            kind=args.kind,
            table=args.table,
            mode=args.mode,
            dry_run=args.dry_run,
            create_only=args.create_only,
            file_id=args.file_id,
        )


if __name__ == "__main__":
    main()
