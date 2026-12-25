#!/usr/bin/env python3
"""只读检测 Dataphin hi/hf 线上小时调度周期及 cron 起点格式，不比较分钟值或自定义时间段，不提交、不发布、不改数据库。

在 cdc-manager 目录执行，读取该目录 .env 的 DATAPHIN_* 配置：
  py -3 scripts/check_dataphin_readiness_schedule.py --output readiness-schedule.json
  py -3 scripts/check_dataphin_readiness_schedule.py --file-id 7313392279730240
  py -3 scripts/check_dataphin_readiness_schedule.py --dir /readiness --all

退出码：0=全部正常；1=存在调度异常；2=查询失败、字段不足或未找到目标任务。
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import warnings
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
# 当前物理表名和历史模板说明里的任务名；仅限 hi/hf，不把 di/df 判为异常。
TASK_NAME = re.compile(r"^(?:ods_cdc_.+__.+|cdc_dwd_readiness_.+)_(hi|hf)$")
# 当前 manager _submit_schedule 的提交格式；M 为任意合法分钟，不绑定本地配置。
HOURLY_CRON_PATTERN = "0 M 0 * * ?"


@contextmanager
def dataphin_tls_warnings(settings: Any) -> Iterator[None]:
    """显式忽略 SSL 时，仅隐藏本次巡检目标主机的重复告警；不改变 TLS 配置。"""
    with warnings.catch_warnings():
        if getattr(settings, "dataphin_ignore_ssl", False):
            endpoint = str(getattr(settings, "dataphin_endpoint", "") or "").strip()
            host = urlsplit(endpoint if "://" in endpoint else "//" + endpoint).hostname
            print("警告：DATAPHIN_IGNORE_SSL=true，未校验 Dataphin HTTPS 证书；"
                  "仅限可信内网使用，建议配置信任的证书并设为 false。", file=sys.stderr)
            if host:
                from urllib3.exceptions import InsecureRequestWarning

                warnings.filterwarnings(
                    "ignore", category=InsecureRequestWarning,
                    message=r"Unverified HTTPS request is being made to host '" + re.escape(host) + r"'\.",
                    module=r"urllib3\.connectionpool$",
                )
        yield


def normalize_dir(directory: str) -> str:
    return "/" + directory.strip().strip("/")


def task_name(item: dict[str, Any]) -> str:
    return str(item.get("NodeName") or item.get("Name") or "")


def file_id(item: dict[str, Any]) -> int:
    try:
        value = int(item.get("Id") or item.get("FileId") or 0)
    except (ValueError, TypeError):
        return 0
    return max(value, 0)


def normalized_schedule(info: dict[str, Any], *, physical: bool = False) -> dict[str, Any]:
    """读取已知的 OpenAPI / 控制台字段形态，不从 cron 推导或补齐线上配置。"""
    normalized: dict[str, Any] = {}

    def pick(source: dict[str, Any], *keys: str) -> Any:
        for key in keys:
            value = source.get(key)
            if value is not None and value != "":
                return value
        return None

    normalized["SchedulePeriod"] = pick(
        info, "SchedulePeriod", "schedulePeriod", "ScheduleIntervalType", "scheduleIntervalType")
    # GetPhysicalNode.ScheduleType 是周期枚举；GetBatchTaskInfo.ScheduleType 是任务类型。
    # 不把 NORMAL/1 等任务类型混作周期，也不覆盖已有 SchedulePeriod。
    if normalized["SchedulePeriod"] is None and physical:
        cycle = pick(info, "ScheduleType", "scheduleType")
        if str(cycle).strip().upper() in {"MINUTELY", "HOURLY", "DAILY", "DAY", "WEEKLY", "MONTHLY", "QUARTERLY", "YEARLY"}:
            normalized["SchedulePeriod"] = cycle
    normalized["CronExpression"] = pick(info, "CronExpression", "cronExpression")
    custom = pick(info, "CustomScheduleConfig", "customScheduleConfig", "CustomIntervalConfigs", "customIntervalConfigs")
    if isinstance(custom, str):
        try:
            custom = json.loads(custom)
        except ValueError:
            # 不完整 / 不可解析的响应不能作为确定的修复依据。
            custom = None
    if isinstance(custom, list):
        if len(custom) == 1:
            custom = custom[0]
        elif len(custom) > 1:
            normalized["custom_window_count"] = len(custom)
            custom = None
        else:
            custom = None
    if isinstance(custom, dict) and custom:
        aliases = {
            "SchedulePeriod": ("SchedulePeriod", "schedulePeriod", "CustomIntervalPeriod", "customIntervalPeriod"),
            "Interval": ("Interval", "interval", "CustomInterval", "customInterval"),
            "IntervalUnit": ("IntervalUnit", "intervalUnit", "CustomIntervalUnit", "customIntervalUnit"),
            "StartTime": ("StartTime", "startTime"),
            "EndTime": ("EndTime", "endTime"),
        }
        normalized["CustomScheduleConfig"] = {key: pick(custom, *keys) for key, keys in aliases.items()}
    else:
        normalized["CustomScheduleConfig"] = None
    return normalized


def is_hourly_start_cron(cron: Any) -> bool:
    """只校验当前 manager 的起点格式，不比较 15/30 等具体分钟值。"""
    if not isinstance(cron, str):
        return False
    parts = cron.split()
    return (
        len(parts) == 6
        and parts[0] == "0"
        and parts[1].isascii()
        and parts[1].isdigit()
        and 0 <= int(parts[1]) <= 59
        and parts[2:] == ["0", "*", "*", "?"]
    )


def check_schedule(info: dict[str, Any], expected: dict[str, Any], *, physical: bool = False) -> dict[str, Any]:
    """判定外层小时周期和起点 cron 结构；不比较分钟值或自定义时间段。"""
    actual = normalized_schedule(info, physical=physical)
    period = actual.get("SchedulePeriod")
    missing = ["SchedulePeriod"] if period is None or not str(period).strip() else []
    mismatches = []
    if not missing and str(period).strip().upper() != expected["SchedulePeriod"]:
        mismatches.append({"field": "SchedulePeriod", "actual": period, "expected": expected["SchedulePeriod"]})
    if not missing and not mismatches:
        cron = actual.get("CronExpression")
        if cron is None or (isinstance(cron, str) and not cron.strip()):
            missing.append("CronExpression")
        elif not is_hourly_start_cron(cron):
            mismatches.append({"field": "CronExpression", "actual": cron,
                               "expected": HOURLY_CRON_PATTERN,
                               "reason": "必须符合当前 manager 的起点格式（秒=0、小时=0，分钟 M=0..59，不比较分钟值）"})
    return {
        "status": "UNKNOWN" if missing else ("MISMATCH" if mismatches else "OK"),
        "actual": actual,
        "mismatches": mismatches,
        "missing_fields": missing,
    }


def find_online_node(dp: Any, settings: Any, name: str, env: str) -> dict[str, Any] | None:
    """按当前项目/环境精确匹配周期任务；NORMAL 不区分天/小时周期。"""
    page = 1
    seen: set[str] = set()
    matches: dict[str, dict[str, Any]] = {}
    while True:
        data = dp._invoke("list_nodes", "ListNodesRequest", {
            "OpTenantId": settings.dataphin_tenant_id,
            "Env": env,
            "ListQuery": {
                "ProjectId": settings.dataphin_project_id,
                "NodeBizType": "SCRIPT",
                "NodeSubBizTypeList": ["PYTHON"],
                # 对齐 manager：NORMAL=周期任务，并不是 HOURLY 周期过滤。
                "ScheduleType": "NORMAL",
                "SearchText": name,
                "Page": page,
                "PageSize": 50,
            },
        })
        dp._require_success("list_nodes", data)
        result = data.get("PageResult")
        if not isinstance(result, dict) or not isinstance(result.get("NodeList"), list):
            raise ValueError("ListNodes 未返回 PageResult.NodeList，无法确认线上节点")
        nodes = result["NodeList"]
        ids = {str(node.get("Id")) for node in nodes if isinstance(node, dict) and node.get("Id")}
        for node in nodes:
            if isinstance(node, dict) and task_name(node) == name and node.get("Id"):
                project = node.get("ProjectInfo")
                if isinstance(project, dict) and project.get("Id") is not None:
                    if str(project["Id"]) != str(settings.dataphin_project_id):
                        continue
                matches[str(node["Id"])] = node
        if len(nodes) < 50:
            break
        if not ids or ids.issubset(seen):
            raise ValueError("ListNodes 分页重复，无法确认精确匹配节点的唯一性")
        seen.update(ids)
        page += 1
    if len(matches) > 1:
        raise ValueError(f"同项目同环境存在多个同名运维节点: {name} {sorted(matches)}")
    return next(iter(matches.values()), None)


def read_api(dp: Any, action: str, payload: dict[str, Any]) -> dict[str, Any]:
    # GetBatchTaskInfo SDK from_map 可能丢失私有化字段，必须读取原始 body。
    # ListQuery 是 SDK 的 JSON body，不是普通 RPC query；复用 SDK 正确序列化。
    data = (dp._invoke(action, "ListFilesRequest", payload) if action == "list_files"
            else dp._openapi_rpc(action, payload))
    dp._require_success(action, data)
    return data


def discover(dp: Any, settings: Any, directory: str, env: str) -> list[dict[str, Any]]:
    path = normalize_dir(directory)
    data = read_api(dp, "list_files", {
        "OpTenantId": settings.dataphin_tenant_id,
        "ListQuery": {
            "ProjectId": settings.dataphin_project_id,
            "Category": dp.DIRECTORY_CATEGORY_CODE,
            "Directory": path if path == "/" else path + "/",
            "Recursive": True,
            "Env": env,
        },
    })
    files = data.get("FileList")
    if not isinstance(files, list):
        raise ValueError("ListFiles 未返回 FileList 数组，无法确认扫描完整性")
    targets: dict[int, dict[str, Any]] = {}
    for item in files:
        if not isinstance(item, dict) or dp._is_dir_type(dp._file_type_of(item)):
            continue
        if not TASK_NAME.fullmatch(task_name(item)):
            continue
        fid = file_id(item)
        if not fid:
            raise ValueError(f"目标任务没有有效 FileId: {task_name(item)}")
        targets[fid] = item
    return sorted(targets.values(), key=lambda row: (task_name(row), file_id(row)))


def resolve_online_node(dp: Any, settings: Any, info: dict[str, Any], name: str,
                        env: str, row: dict[str, Any]) -> dict[str, Any] | None:
    """NodeId 仅作为定位线索；最终仍用物理节点响应验证身份和线上配置。"""
    node_id = info.get("NodeId")
    if isinstance(node_id, (str, int)) and not isinstance(node_id, bool) and str(node_id).strip() not in ("", "0"):
        row["node_lookup_source"] = "GetBatchTaskInfo.NodeId"
        return {"Id": str(node_id).strip(), "Name": name}
    row["node_lookup_source"] = "ListNodes"
    try:
        return find_online_node(dp, settings, name, env)
    except Exception as exc:
        # 多节点、分页/响应不完整等校验失败不能通过降级掩盖。
        if isinstance(exc, ValueError):
            raise
        row.setdefault("lookup_errors", []).append({"action": "ListNodes", "error": f"{type(exc).__name__}: {exc}"})
        list_error = exc

    # 某些部署的 ListNodes 返回 InternalError；沿用 manager 的输出名反查方式。
    # 只使用接口返回的输出名和 manager 使用的任务名，不猜测项目名前缀。
    outputs = info.get("NodeOutputNameList")
    candidates = ([value.strip() for value in outputs if isinstance(value, str) and value.strip()]
                  if isinstance(outputs, list) else [])
    candidates = list(dict.fromkeys([*candidates, name]))
    for output in candidates:
        try:
            data = read_api(dp, "get_physical_node_by_output_name", {
                "OpTenantId": settings.dataphin_tenant_id,
                "OutputName": output,
                "Env": env,
            })
            online = data.get("NodeInfo")
            if not isinstance(online, dict) or not online.get("Id"):
                raise ValueError("GetPhysicalNodeByOutputName 未返回带 Id 的 NodeInfo")
            # 输出名不是项目内搜索；名称与项目必须校验，不能选中同名其它项目任务。
            if task_name(online) != name:
                raise ValueError(f"输出名对应节点名称不一致: {task_name(online)!r} != {name!r}")
            project = online.get("ProjectInfo")
            if isinstance(project, dict) and project.get("Id") is not None:
                if str(project["Id"]) != str(settings.dataphin_project_id):
                    raise ValueError("输出名对应节点所属项目与配置项目不一致")
        except Exception as exc:
            row["lookup_errors"].append({"action": "GetPhysicalNodeByOutputName", "output_name": output,
                                         "error": f"{type(exc).__name__}: {exc}"})
            continue
        row.update(node_lookup_source="GetPhysicalNodeByOutputName", lookup_output_name=output,
                   require_online_project=True)
        return {"Id": str(online["Id"]), "Name": name}
    raise RuntimeError(f"ListNodes 查询失败且所有输出名反查均失败: {list_error}") from list_error


def inspect_task(dp: Any, settings: Any, item: dict[str, Any], env: str,
                 expected: dict[str, Any]) -> dict[str, Any]:
    fid = file_id(item)
    row: dict[str, Any] = {
        "file_id": fid,
        "name": task_name(item),
        "directory": item.get("Directory"),
        "env": env,
        "source": "GetPhysicalNode.NodeInfo",
    }
    try:
        data = read_api(dp, "get_batch_task_info", {
            "OpTenantId": settings.dataphin_tenant_id,
            "ProjectId": settings.dataphin_project_id,
            "FileId": fid,
            "Env": env.lower(),
            "IncludeAllUpStreams": False,
        })
        info = data.get("TaskInfo")
        if not isinstance(info, dict) or not info:
            raise ValueError("GetBatchTaskInfo 未返回非空 TaskInfo")
        name = task_name(info) or row["name"]
        if not TASK_NAME.fullmatch(name):
            raise ValueError(f"FileId 对应任务不是 hi/hf 就绪任务: {name!r}")
        if row["name"] and name != row["name"]:
            raise ValueError(f"ListFiles 与 TaskInfo 名称不一致: {row['name']!r} != {name!r}")
        row.update({
            "name": name,
            "batch_node_id": info.get("NodeId"),
            "batch_published": info.get("Published"),
            "batch_paused": info.get("Paused"),
            "need_publish": info.get("NeedPublish"),
            "batch_check": check_schedule(info, expected),
        })
        node = resolve_online_node(dp, settings, info, name, env, row)
        if node is None:
            row.update(status="UNKNOWN", online_found=False, actual={},
                       missing_fields=["online_node"], mismatches=[],
                       reason="ListNodes 未找到精确匹配的运维节点，不能用代码任务配置代替线上配置")
            return row
        row.update(node_id=str(node["Id"]),
                   paused=node.get("SchedulePaused"), has_prod=node.get("HasProd"))
        online_data = read_api(dp, "get_physical_node", {
            "OpTenantId": settings.dataphin_tenant_id,
            "NodeId": row["node_id"],
            "Env": env,
        })
        online = online_data.get("NodeInfo")
        if not isinstance(online, dict) or not online:
            raise ValueError("GetPhysicalNode 未返回非空 NodeInfo")
        if task_name(online) != name or str(online.get("Id") or "") != row["node_id"]:
            raise ValueError("GetPhysicalNode 返回的名称/NodeId 与精确匹配运维节点不一致")
        project = online.get("ProjectInfo")
        if isinstance(project, dict) and project.get("Id") is not None:
            if str(project["Id"]) != str(settings.dataphin_project_id):
                raise ValueError("GetPhysicalNode 返回节点所属项目与配置项目不一致")
        row["online_found"] = True
        row.update(check_schedule(online, expected, physical=True))
        if row.get("require_online_project") and (not isinstance(project, dict) or project.get("Id") is None):
            row["missing_fields"].append("online_project")
            row["status"] = "UNKNOWN"
            row["reason"] = "输出名反查后的物理节点未返回项目 Id，无法确认属于当前项目；调度差异仅供参考"
        if env == "PROD" and node.get("HasProd") is False:
            # 找到运维对象不代表它有生产版本，不能据此判生产配置已正确。
            row["missing_fields"].append("production_version")
            row["status"] = "UNKNOWN"
            row["reason"] = "ListNodes.HasProd=false，无法确认存在生产版本；调度差异仅供参考"
        row["online_schedule_fields"] = {
            key: value for key, value in online.items()
            if any(word in key.lower() for word in ("schedule", "cron", "interval"))
        }
        if row["missing_fields"] and not row.get("reason"):
            row["reason"] = "线上接口未返回必要的调度周期或 cron，无法完成小时调度检查；不从 batch 或自定义时间段猜测"
    except Exception as exc:
        row.update(status="ERROR", error=f"{type(exc).__name__}: {exc}")
    return row


def print_row(row: dict[str, Any]) -> None:
    actual = row.get("actual", {})
    print(f"[{row['status']}] FileId={row['file_id']} NodeId={row.get('node_id', '<unknown>')} "
          f"{row['name']} online_period={actual.get('SchedulePeriod') or '<unknown>'} "
          f"online_cron={actual.get('CronExpression') or '<unknown>'}")
    print(f"  source={row.get('source')} online_found={row.get('online_found')} "
          f"paused={row.get('paused')} has_prod={row.get('has_prod')} "
          f"custom={json.dumps(actual.get('CustomScheduleConfig'), ensure_ascii=False)}")
    print(f"  batch_node_id={row.get('batch_node_id')} batch_published={row.get('batch_published')} "
          f"need_publish={row.get('need_publish')} node_lookup_source={row.get('node_lookup_source')} "
          "batch_schedule=" + json.dumps(row.get("batch_check", {}).get("actual"), ensure_ascii=False))
    for issue in row.get("lookup_errors", []):
        print(f"  定位查询告警 {issue['action']}: {issue['error']}")
    for diff in row.get("mismatches", []):
        print(f"  {diff['field']}: {diff['actual']!r} -> {diff['expected']!r}")
        if diff.get("reason"):
            print("    " + diff["reason"])
    if row.get("missing_fields"):
        print("  无法确认字段: " + ", ".join(row["missing_fields"]))
    if row.get("reason"):
        print("  " + row["reason"])
    if row.get("error"):
        print("  " + row["error"])


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dir", help="递归扫描目录，默认 DATAPHIN_READINESS_DIR；兼容新旧目录")
    parser.add_argument("--env", choices=("PROD", "DEV"), help="默认 DATAPHIN_CONSOLE_ENV")
    parser.add_argument("--file-id", type=int, action="append", help="只检查指定 FileId，可重复传入")
    parser.add_argument("--cron", help="已弃用，仅兼容旧命令；忽略此值；只检查 cron 起点格式，不比较分钟值")
    parser.add_argument("--output", type=Path, help="保存全部检测结果为 JSON（相对路径基于 cdc-manager）")
    parser.add_argument("--all", action="store_true", help="打印正常任务；默认只打印异常和字段不足的任务")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.file_id and any(fid <= 0 for fid in args.file_id):
        parser.error("--file-id 必须为正整数")
    # 只在实际执行时切目录/加载配置，导入纯检测函数不会读取 .env 或创建客户端。
    os.chdir(ROOT)
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from app.config import get_settings
    from app.services import dataphin as dp

    settings = get_settings()
    with dataphin_tls_warnings(settings):
        return run_scan(args, settings, dp)


def run_scan(args: argparse.Namespace, settings: Any, dp: Any) -> int:
    rows: list[dict[str, Any]] = []
    scan_error: str | None = None
    directory = normalize_dir(args.dir if args.dir is not None else settings.dataphin_readiness_dir)
    env = (args.env or dp._console_env()).upper()
    expected: dict[str, Any] = {"SchedulePeriod": "HOURLY", "CronExpression": HOURLY_CRON_PATTERN}
    try:
        if env not in ("PROD", "DEV"):
            raise ValueError(f"不支持环境 {env!r}，请指定 --env PROD 或 DEV")
        if not dp.dataphin_ready():
            raise ValueError("请配置 DATAPHIN_ENABLED、AK、租户和项目；检测不要求计算模板 ID 或数据库连接")
        if args.cron is not None:
            print("提示：--cron 已弃用并忽略；本脚本检查 HOURLY 及起点 cron 格式，不比较分钟值。", file=sys.stderr)
        print(f"只读检测 env={env} tenant={settings.dataphin_tenant_id} "
              f"project={settings.dataphin_project_id} directory={directory}")
        print("检测规则：线上周期必须为 HOURLY，cron 必须为 0 M 0 * * ?；不比较 15/30 等分钟值或自定义时间段。")
        items = ([{"FileId": fid} for fid in dict.fromkeys(args.file_id)] if args.file_id
                 else discover(dp, settings, directory, env))
        if not items:
            raise ValueError("未找到 hi/hf 就绪任务；请核对目录、租户、项目、环境，或使用 --file-id")
        for item in items:
            row = inspect_task(dp, settings, item, env, expected)
            rows.append(row)
            if args.all or row["status"] != "OK":
                print_row(row)
    except Exception as exc:
        scan_error = f"{type(exc).__name__}: {exc}"
        print("检测失败: " + scan_error, file=sys.stderr)
    counts = Counter(row["status"] for row in rows)
    print(f"汇总: total={len(rows)} OK={counts['OK']} MISMATCH={counts['MISMATCH']} "
          f"UNKNOWN={counts['UNKNOWN']} ERROR={counts['ERROR']}")
    if counts["UNKNOWN"]:
        print("UNKNOWN 不是修复清单：必须确认线上调度周期及节点身份后再判定，不能按 UNKNOWN 批量重发。")
    if args.output:
        report = {
            "checked_at": datetime.now(timezone.utc).isoformat(),
            "read_only": True,
            "tenant_id": settings.dataphin_tenant_id,
            "project_id": settings.dataphin_project_id,
            "env": env,
            "directory": directory,
            "expected_source": "current_manager_hourly_shape",
            "checked_fields": ["SchedulePeriod", "CronExpression"],
            "ignored_fields": ["CronExpression.minute", "CustomScheduleConfig"],
            "comparison_source": "GetPhysicalNode.NodeInfo",
            "expected": expected,
            "summary": dict(counts),
            "scan_error": scan_error,
            "tasks": rows,
        }
        try:
            args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            print(f"报告: {args.output.resolve()}")
        except OSError as exc:
            print(f"报告写入失败: {exc}", file=sys.stderr)
            return 2
    if scan_error or counts["UNKNOWN"] or counts["ERROR"]:
        return 2
    return 1 if counts["MISMATCH"] else 0


if __name__ == "__main__":
    if os.name == "nt":
        # Windows 重定向输出默认可能用本地代码页，统一 UTF-8 方便保存巡检日志。
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    raise SystemExit(main())
