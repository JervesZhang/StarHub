#!/usr/bin/env python3
"""按当前配置批量重新发布已启用的就绪任务；默认只预览，--apply 才入队。

在 cdc-manager 目录、使用服务相同的环境执行：
  python scripts/republish_dataphin_readiness.py
  python scripts/republish_dataphin_readiness.py --instance i030 --schema bigdata
  python scripts/republish_dataphin_readiness.py --apply

仅操作本地队列，复用 BASIC 首次发布路径，不直接调用 Dataphin。
退出码：0=预览/入队成功（非发布完成），2=配置/执行错误（整批回滚）。
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.auth import set_operator
from app.db import session_factory
from app.exceptions import DataphinError
from app.models import CdcDataphinTask, CdcDwdTable, CdcSchema, CdcTable
from app.queries import get_by_business_key
from app.services import dataphin as dp, dataphin_tasks as dt
from app.services.dwd_tables import DWD_MODES
from app.soft_delete import is_alive
from app.validate import require_ident


def target_config() -> dict:
    """与首次发布共用调度/重试序列化；缺少重试配置时拒绝整批执行。"""
    settings = dp.get_settings()
    spec = dp.DataphinTaskSpec(
        name="readiness", directory="/readiness", template_name=dp.TPL_DWD_READINESS,
        schedule_period="HOURLY", cron_expression=settings.dataphin_dwd_readiness_cron,
    )
    retry = dp._execute_rerun_config(spec)
    if retry is None:
        raise DataphinError(
            "请同时配置 DATAPHIN_READINESS_RETRY_INTERVAL 和 "
            "DATAPHIN_READINESS_RETRY_TIMES；未配置不会覆盖远端重试策略"
        )
    return {
        "hourly": dp._submit_schedule("HOURLY", settings.dataphin_dwd_readiness_cron),
        "daily": dp._submit_schedule("DAILY", settings.dataphin_dwd_readiness_day_cron),
        "ExecuteRerunConfig": retry,
    }


def skip_reason(db: Session, row: CdcDataphinTask, *, apply: bool) -> str | None:
    """包括缺失/软删除来源和手工暂停/下线；执行时锁住来源防止停用竞态。"""
    if not row.src_schema or not row.src_table or row.table_mode not in DWD_MODES:
        return "invalid_source_or_mode"
    schema = get_by_business_key(
        db, CdcSchema, (row.src_instance, row.src_schema), with_for_update=apply,
    )
    if not is_alive(schema) or not schema.enabled:
        return "schema_disabled_or_missing"
    source = get_by_business_key(
        db, CdcTable, (row.src_instance, row.src_schema, row.src_table),
        with_for_update=apply,
    )
    if not is_alive(source) or not source.enabled:
        return "source_table_disabled_or_missing"
    dwd = get_by_business_key(
        db, CdcDwdTable,
        (row.src_instance, row.src_schema, row.src_table, row.table_mode),
        with_for_update=apply,
    )
    if not is_alive(dwd) or not dwd.enabled:
        return "dwd_table_disabled_or_missing"
    if row.status in dt.ACTIVE_STATUSES:
        return "already_queued"
    if row.status not in (dt.STATUS_SUCCEEDED, dt.STATUS_FAILED):
        return "cancelled_or_unknown_status"
    if row.ops_status in (dt.OPS_PAUSED, dt.OPS_UNPUBLISHED):
        return "paused_or_unpublished"
    if row.ops_status != dt.OPS_PUBLISHED:
        return "unknown_ops_status"
    if not row.node_id:
        return "no_published_node"
    return None


def republish_readiness_tasks(
    db: Session, *, apply: bool = False,
    instance: str | None = None, schema: str | None = None,
) -> dict:
    """不提交事务；调用方必须提交或回滚整批，不排水无关 pending 任务。"""
    if schema and not instance:
        raise ValueError("--schema 必须同时指定 --instance")
    if instance:
        instance = require_ident(instance, "instance")
    if schema:
        schema = require_ident(schema, "schema")
    config = target_config()
    if apply:
        dt.require_create_ready()
    statement = select(CdcDataphinTask).where(
        CdcDataphinTask.task_kind == dt.KIND_DWD_READINESS,
    ).order_by(CdcDataphinTask.id)
    if instance:
        statement = statement.where(CdcDataphinTask.src_instance == instance)
    if schema:
        statement = statement.where(CdcDataphinTask.src_schema == schema)
    if apply:
        statement = statement.with_for_update()
    rows = db.scalars(statement).all()
    report = {
        "mode": "apply" if apply else "dry-run",
        "target_config": config,
        "scanned": len(rows), "eligible": 0, "queued": 0, "skipped": 0,
        "tasks": [],
    }
    for row in rows:
        reason = skip_reason(db, row, apply=apply)
        item = {
            "id": row.id, "name": row.task_name,
            "status_before": row.status, "ops_status_before": row.ops_status,
            "file_id": row.file_id, "node_id": row.node_id,
        }
        if reason:
            item.update(action="skip", reason=reason)
            report["skipped"] += 1
        else:
            is_day = row.table_mode in dt.DWD_DAY_MODES
            item["schedule"] = config["daily" if is_day else "hourly"]
            report["eligible"] += 1
            if apply:
                queued = dt.publish_task(db, row.id)
                # publish_task 锁定并刷新行后再按形态选模板；其余参数保留。
                queued.template_name = dp.TPL_DWD_READINESS
                queued.schedule_template = (
                    dt.SCHEDULE_TEMPLATE_DWD_READINESS_DAY if is_day
                    else dt.SCHEDULE_TEMPLATE_DWD_READINESS
                )
                db.flush()
                report["queued"] += 1
            item["action"] = "queued" if apply else "would_queue"
        report["tasks"].append(item)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="显式执行：整批入队，后台发布")
    parser.add_argument("--instance", help="只处理指定实例")
    parser.add_argument("--schema", help="只处理指定库，须同时指定 --instance")
    parser.add_argument("--operator", default="readiness-republish", help="队列审计操作者")
    args = parser.parse_args(argv)
    if args.schema and not args.instance:
        parser.error("--schema 必须同时指定 --instance")
    if not args.operator.strip() or len(args.operator) > 64:
        parser.error("--operator 须为 1~64 个字符")
    # Settings 的 env_file 是相对路径；使用服务目录，不取调用者目录的 .env。
    os.chdir(ROOT)
    set_operator(args.operator)
    try:
        with session_factory()() as db:
            try:
                report = republish_readiness_tasks(
                    db, apply=args.apply, instance=args.instance, schema=args.schema,
                )
                if args.apply:
                    db.commit()
                else:
                    db.rollback()
            except Exception:
                db.rollback()
                raise
    except Exception as exc:
        # 不输出异常正文或 traceback，避免 DSN/配置校验错误泄漏凭据。
        print(f"执行失败（{type(exc).__name__}），已尝试回滚本批事务。"
              "请检查队列状态、数据库连接、Dataphin 模板及调度/重试配置。", file=sys.stderr)
        return 2
    print(json.dumps(report, ensure_ascii=False, indent=2))
    if args.apply:
        print("仅完成入队，不代表发布完成。请确认后台已重启加载相同配置，"
              "并检查以上任务最终为 succeeded/published。", file=sys.stderr)
    else:
        print("只读预览，未写数据库、未调用 Dataphin；确认后添加 --apply。", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
