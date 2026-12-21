from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fastapi import Depends, FastAPI, HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.requests import Request

from app.queries import get_by_business_key
from app.auth import CurrentUser, create_token, require_user
from app.db import get_db
from app.models import CdcApprovalRequest, CdcAuditLog, CdcRole, CdcRolePermission, CdcUser
from app.routers import approvals as approvals_module
from app.routers.approvals import router as approvals_router
from app.routers.permissions import permission_resources, router as permissions_router
from app.routers.roles import (
    RoleCreate,
    RoleUpdate as RoleDefinitionUpdate,
    create_role,
    delete_role,
    list_roles,
    update_role,
)
from app.routers.users import RoleUpdate, update_user_role
from app.schemas import ErpCurrentUserResponse
from app.services.approvals import (
    approval_payload,
    operation_label,
    recover_stale_approval_executions,
    refresh_approval_execution_lease,
    submit_if_required,
    utcnow,
)
from app.services.resources import (
    RESOURCE_CATALOG,
    effective_permissions,
    match_action,
    match_read_access,
    replace_role_permissions,
    resource_payloads,
)
from app.services.sso import SsoLoginService


def make_request(method: str, path: str, body: bytes = b"") -> Request:
    sent = False

    async def receive():
        nonlocal sent
        if sent:
            return {"type": "http.request", "body": b"", "more_body": False}
        sent = True
        return {"type": "http.request", "body": body, "more_body": False}

    return Request(
        {
            "type": "http",
            "http_version": "1.1",
            "method": method,
            "scheme": "http",
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "headers": [(b"content-type", b"application/json")],
            "client": ("test", 1),
            "server": ("test", 80),
        },
        receive,
    )


class ApprovalServiceTest(unittest.TestCase):
    def setUp(self):
        self.notify_patcher = patch("app.services.approvals.notify", return_value=True)
        self.notify = self.notify_patcher.start()
        self.addCleanup(self.notify_patcher.stop)
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        CdcApprovalRequest.__table__.create(self.engine)
        CdcRole.__table__.create(self.engine)
        CdcRolePermission.__table__.create(self.engine)
        self.sessions = lambda: Session(self.engine)
        with self.sessions() as db:
            db.add(CdcRole(
                role_key="user", name="普通用户", builtin=1,
                created_at=utcnow(), updated_at=utcnow(),
            ))
            db.commit()

    def test_normal_user_change_creates_pending_request_and_redacts_preview(self):
        with self.sessions() as db:
            request = make_request(
                "POST",
                "/api/v1/instances",
                b'{"name":"demo","db_password":"top-secret"}',
            )
            user = SimpleNamespace(
                username="alice", display_name="Alice", is_admin=False
            )
            with self.assertRaises(HTTPException) as caught:
                asyncio.run(submit_if_required(request, db, user))
            self.assertEqual(202, caught.exception.status_code)
            row = db.scalar(select(CdcApprovalRequest))
            self.assertIsNotNone(row)
            assert row is not None
            self.assertEqual("pending", row.status)
            self.assertEqual("新建实例", row.operation)
            self.assertEqual("***", approval_payload(row)["request_body"]["db_password"])
            self.notify.assert_called_once()
            args, kwargs = self.notify.call_args
            self.assertEqual("新的操作审批申请", args[0])
            self.assertIn(f"审批单：#{row.id}", args[1])
            self.assertIn("申请人：Alice（alice）", args[1])
            self.assertIn("操作：新建实例", args[1])
            self.assertEqual(row.id, kwargs["extra"]["approval_id"])
            self.assertNotIn("top-secret", str(self.notify.call_args))

    def test_notification_failure_does_not_block_approval_creation(self):
        self.notify.side_effect = RuntimeError("feishu unavailable")
        with self.sessions() as db:
            request = make_request("POST", "/api/v1/status/offsets/collect")
            user = SimpleNamespace(
                username="alice", display_name="Alice", is_admin=False
            )
            with self.assertRaises(HTTPException) as caught:
                asyncio.run(submit_if_required(request, db, user))

            self.assertEqual(202, caught.exception.status_code)
            row = db.scalar(select(CdcApprovalRequest))
            self.assertIsNotNone(row)
            self.assertEqual("pending", row.status)

    def test_duplicate_pending_request_is_reused(self):
        with self.sessions() as db:
            user = SimpleNamespace(username="alice", display_name="Alice", is_admin=False)
            ids = []
            for _ in range(2):
                request = make_request("POST", "/api/v1/status/offsets/collect")
                with self.assertRaises(HTTPException) as caught:
                    asyncio.run(submit_if_required(request, db, user))
                ids.append(caught.exception.detail["approval_id"])
            self.assertEqual(ids[0], ids[1])
            self.assertEqual(1, len(db.scalars(select(CdcApprovalRequest)).all()))
            self.notify.assert_called_once()

    def test_duplicate_executing_request_is_reused(self):
        with self.sessions() as db:
            user = SimpleNamespace(username="alice", display_name="Alice", is_admin=False)
            request = make_request("POST", "/api/v1/status/offsets/collect")
            with self.assertRaises(HTTPException) as first:
                asyncio.run(submit_if_required(request, db, user))
            approval_id = first.exception.detail["approval_id"]
            row = db.get(CdcApprovalRequest, approval_id)
            assert row is not None
            row.status = "executing"
            db.commit()

            with self.assertRaises(HTTPException) as duplicate:
                asyncio.run(
                    submit_if_required(
                        make_request("POST", "/api/v1/status/offsets/collect"), db, user
                    )
                )
            self.assertEqual(202, duplicate.exception.status_code)
            self.assertEqual(approval_id, duplicate.exception.detail["approval_id"])
            self.assertTrue(duplicate.exception.detail["duplicated"])
            self.assertEqual(1, len(db.scalars(select(CdcApprovalRequest)).all()))

    def test_admin_change_bypasses_approval(self):
        with self.sessions() as db:
            request = make_request("DELETE", "/api/v1/connectors/demo")
            user = SimpleNamespace(username="admin", display_name="Admin", is_admin=True)
            asyncio.run(submit_if_required(request, db, user))
            self.assertEqual([], db.scalars(select(CdcApprovalRequest)).all())

    def test_all_protected_operations_have_specific_labels(self):
        cases = [
            ("POST", "/api/v1/connectors", "新建 Connector"),
            ("PUT", "/api/v1/connectors/demo/config", "修改 Connector 配置"),
            ("DELETE", "/api/v1/connectors/demo", "删除 Connector"),
            ("POST", "/api/v1/connectors/demo/pause", "暂停 Connector"),
            ("POST", "/api/v1/connectors/demo/resume", "恢复 Connector"),
            ("POST", "/api/v1/connectors/demo/stop", "停止 Connector"),
            ("POST", "/api/v1/connectors/demo/restart", "重启 Connector"),
            ("POST", "/api/v1/dataphin/tasks/sync", "同步 Dataphin 任务"),
            ("POST", "/api/v1/dataphin/tasks/sync-ops", "同步 Dataphin Pipeline 运维状态"),
            ("POST", "/api/v1/dataphin/tasks/123/sync-ops", "同步单个 Dataphin 任务运维状态"),
            ("POST", "/api/v1/dataphin/tasks/123/publish", "发布 Dataphin 任务"),
            ("POST", "/api/v1/dataphin/tasks/123/retry", "重试 Dataphin 任务"),
            ("POST", "/api/v1/dataphin/tasks/123/offline", "下线 Dataphin 任务"),
            ("POST", "/api/v1/dataphin/readiness/create", "创建 Dataphin 就绪检查任务"),
            ("POST", "/api/v1/dataphin/readiness/offline", "下线 Dataphin 就绪检查任务"),
            ("POST", "/api/v1/dataphin/readiness/publish", "发布 Dataphin 就绪检查任务"),
            ("POST", "/api/v1/dataphin/readiness/sync-ops", "同步 Dataphin 就绪检查运维状态"),
            ("POST", "/api/v1/instances", "新建实例"),
            ("PUT", "/api/v1/instances/mysql_a", "修改实例"),
            ("DELETE", "/api/v1/instances/mysql_a", "删除实例"),
            ("POST", "/api/v1/instances/mysql_a/schemas", "新建接入"),
            ("DELETE", "/api/v1/instances/mysql_a/schemas/orders", "停用 Schema 接入"),
            ("POST", "/api/v1/instances/mysql_a/schemas/orders/enable", "启用 Schema 接入"),
            ("PATCH", "/api/v1/instances/mysql_a/schemas/orders/tables", "管理表接入"),
            ("POST", "/api/v1/instances/mysql_a/schemas/orders/onboard-tasks/42/cancel", "取消接入任务"),
            ("POST", "/api/v1/instances/mysql_a/schemas/orders/snapshot", "触发快照"),
            ("POST", "/api/v1/instances/mysql_a/schemas/orders/dwd-tables", "新建 ODS（数仓）"),
            ("PUT", "/api/v1/instances/mysql_a/schemas/orders/dwd-tables/order_item/hi", "修改 ODS（数仓）"),
            ("DELETE", "/api/v1/instances/mysql_a/schemas/orders/dwd-tables/order_item/hi", "删除 ODS（数仓）"),
            ("POST", "/api/v1/status/connectors/refresh", "刷新 Connector 状态"),
            ("POST", "/api/v1/status/readiness/evaluate", "重新计算就绪状态"),
            ("POST", "/api/v1/status/readiness/mysql_a/orders/order_item/2026091816/finalize", "确认 ODS 就绪状态"),
            ("POST", "/api/v1/status/binlog-offsets/collect", "采集 Binlog 位点"),
            ("DELETE", "/api/v1/status/load-records/mysql_a/orders/order_item/ods/2026091816", "删除加载记录"),
            ("POST", "/api/v1/status/offsets/collect", "采集 Connector Offset"),
            ("POST", "/api/v1/templates", "新建模板"),
            ("PUT", "/api/v1/templates/source", "修改模板"),
            ("DELETE", "/api/v1/templates/source", "删除模板"),
        ]
        self.assertEqual(38, len(cases))
        for method, path, expected in cases:
            with self.subTest(method=method, path=path):
                self.assertEqual(expected, operation_label(method, path))
                self.assertNotEqual(f"{method} 变更操作", operation_label(method, path))


class ResourcePermissionTest(unittest.TestCase):
    def setUp(self):
        notify_patcher = patch("app.services.approvals.notify", return_value=True)
        notify_patcher.start()
        self.addCleanup(notify_patcher.stop)
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        CdcApprovalRequest.__table__.create(self.engine)
        CdcRole.__table__.create(self.engine)
        CdcRolePermission.__table__.create(self.engine)
        self.sessions = lambda: Session(self.engine)
        now = datetime(2026, 9, 18)
        with self.sessions() as db:
            db.add(CdcRole(role_key="user", name="普通用户", description="", builtin=1, created_by="system", updated_by="system", created_at=now, updated_at=now))
            db.commit()
        self.user = SimpleNamespace(
            username="alice", display_name="Alice", role="user", is_admin=False
        )

    def test_unknown_role_fails_closed_when_role_catalog_exists(self):
        with self.sessions() as db:
            permissions = effective_permissions(db, "missing-role")
            self.assertTrue(permissions)
            self.assertFalse(any(item["visible"] for item in permissions.values()))
            unknown_user = SimpleNamespace(
                username="orphan",
                display_name="Orphan",
                role="missing-role",
                is_admin=False,
            )
            with self.assertRaises(HTTPException) as caught:
                asyncio.run(
                    submit_if_required(
                        make_request("POST", "/api/v1/instances"), db, unknown_user
                    )
                )
            self.assertEqual(403, caught.exception.status_code)

    def test_default_mutating_action_requires_approval(self):
        with self.sessions() as db:
            with self.assertRaises(HTTPException) as caught:
                asyncio.run(
                    submit_if_required(
                        make_request("POST", "/api/v1/instances"), db, self.user
                    )
                )
            self.assertEqual(202, caught.exception.status_code)
            row = db.scalar(select(CdcApprovalRequest))
            self.assertEqual("action.instance.create", row.resource_key)

    def test_action_can_be_configured_to_execute_directly(self):
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [
                    {
                        "resource_key": "action.instance.create",
                        "visible": True,
                        "requires_approval": False,
                    }
                ],
                "admin",
            )
            asyncio.run(
                submit_if_required(
                    make_request("POST", "/api/v1/instances"), db, self.user
                )
            )
            self.assertEqual([], db.scalars(select(CdcApprovalRequest)).all())

    def test_hidden_action_is_forbidden(self):
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [
                    {
                        "resource_key": "action.instance.create",
                        "visible": False,
                        "requires_approval": True,
                    }
                ],
                "admin",
            )
            with self.assertRaises(HTTPException) as caught:
                asyncio.run(
                    submit_if_required(
                        make_request("POST", "/api/v1/instances"), db, self.user
                    )
                )
            self.assertEqual(403, caught.exception.status_code)

    def test_hidden_read_action_is_forbidden_for_direct_api_access(self):
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [
                    {
                        "resource_key": "action.alert.query",
                        "visible": False,
                        "requires_approval": False,
                    }
                ],
                "admin",
            )
            with self.assertRaises(HTTPException) as caught:
                asyncio.run(
                    submit_if_required(
                        make_request("GET", "/api/v1/alerts"), db, self.user
                    )
                )
            self.assertEqual(403, caught.exception.status_code)

    def test_shared_read_api_allows_any_visible_associated_action(self):
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [
                    {
                        "resource_key": "action.task.query",
                        "visible": False,
                        "requires_approval": False,
                    }
                ],
                "admin",
            )
            asyncio.run(
                submit_if_required(
                    make_request("GET", "/api/v1/status/inventory"), db, self.user
                )
            )

    def test_shared_read_api_is_forbidden_when_all_associated_actions_are_hidden(self):
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [
                    {
                        "resource_key": key,
                        "visible": False,
                        "requires_approval": False,
                    }
                    for key in (
                        "action.console.refresh",
                        "action.task.query",
                        "action.task.detail",
                    )
                ],
                "admin",
            )
            with self.assertRaises(HTTPException) as caught:
                asyncio.run(
                    submit_if_required(
                        make_request("GET", "/api/v1/status/inventory"), db, self.user
                    )
                )
            self.assertEqual(403, caught.exception.status_code)

    def test_hidden_navigation_parent_hides_button_but_not_bound_action(self):
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [
                    {
                        "resource_key": "menu.instances",
                        "visible": False,
                        "requires_approval": False,
                    },
                    {
                        "resource_key": "button.instance.create",
                        "visible": True,
                        "requires_approval": False,
                    },
                    {
                        "resource_key": "action.instance.create",
                        "visible": True,
                        "requires_approval": False,
                    },
                ],
                "admin",
            )
            permissions = effective_permissions(db, "user")
            self.assertFalse(permissions["button.instance.create"]["visible"])
            self.assertTrue(permissions["action.instance.create"]["visible"])
            asyncio.run(
                submit_if_required(
                    make_request("POST", "/api/v1/instances"), db, self.user
                )
            )
            self.assertEqual([], db.scalars(select(CdcApprovalRequest)).all())

    def test_hidden_dataphin_tab_does_not_break_shared_dwd_action(self):
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [
                    {
                        "resource_key": "tab.task.dataphin",
                        "visible": False,
                        "requires_approval": False,
                    },
                    {
                        "resource_key": "action.dataphin.readiness_sync_ops",
                        "visible": True,
                        "requires_approval": False,
                    },
                ],
                "admin",
            )
            permissions = effective_permissions(db, "user")
            self.assertFalse(permissions["tab.task.dataphin"]["visible"])
            self.assertFalse(
                permissions["button.dataphin.readiness_sync_ops"]["visible"]
            )
            self.assertTrue(
                permissions["button.dwd.dataphin_readiness_sync_ops"]["visible"]
            )
            self.assertTrue(
                permissions["button.dwd.dataphin.sync_ops"]["visible"]
            )
            self.assertTrue(
                permissions["button.task.dwd.dataphin.sync_ops"]["visible"]
            )
            self.assertTrue(
                permissions["button.task.dwd.dataphin_readiness_sync_ops"]["visible"]
            )
            self.assertTrue(
                permissions["action.dataphin.readiness_sync_ops"]["visible"]
            )
            asyncio.run(
                submit_if_required(
                    make_request("POST", "/api/v1/dataphin/readiness/sync-ops"),
                    db,
                    self.user,
                )
            )

    def test_composite_onboarding_creates_one_complete_approval(self):
        body = b'{"add":["orders"],"remove":[],"ods_tables":[{"src_table":"orders","table_mode":"di","business_db":"ods","pk_columns":["id"],"track_columns":[],"enabled":true}]}'
        with self.sessions() as db:
            with self.assertRaises(HTTPException) as caught:
                asyncio.run(
                    submit_if_required(
                        make_request(
                            "PATCH",
                            "/api/v1/instances/mysql_a/schemas/orders/tables",
                            body,
                        ),
                        db,
                        self.user,
                    )
                )
            self.assertEqual(202, caught.exception.status_code)
            rows = list(db.scalars(select(CdcApprovalRequest)).all())
            self.assertEqual(1, len(rows))
            self.assertEqual("action.onboard.tables", rows[0].resource_key)
            self.assertIn("+", rows[0].operation)
            preview = approval_payload(rows[0])["request_body"]
            self.assertEqual(["orders"], preview["add"])
            self.assertEqual("orders", preview["ods_tables"][0]["src_table"])

    def test_composite_onboarding_requires_approval_when_only_ods_action_requires_it(self):
        body = b'{"add":["orders"],"remove":[],"ods_tables":[{"src_table":"orders","table_mode":"di","business_db":"ods","pk_columns":["id"]}]}'
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [
                    {"resource_key": "action.onboard.tables", "visible": True, "requires_approval": False},
                    {"resource_key": "action.dwd.create", "visible": True, "requires_approval": True},
                ],
                "admin",
            )
            with self.assertRaises(HTTPException) as caught:
                asyncio.run(
                    submit_if_required(
                        make_request("PATCH", "/api/v1/instances/mysql_a/schemas/orders/tables", body),
                        db,
                        self.user,
                    )
                )
            self.assertEqual(202, caught.exception.status_code)

    def test_composite_onboarding_is_forbidden_when_ods_action_is_hidden(self):
        body = b'{"add":["orders"],"remove":[],"ods_tables":[{"src_table":"orders","table_mode":"di","business_db":"ods","pk_columns":["id"]}]}'
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [
                    {"resource_key": "action.onboard.tables", "visible": True, "requires_approval": True},
                    {"resource_key": "action.dwd.create", "visible": False, "requires_approval": True},
                ],
                "admin",
            )
            with self.assertRaises(HTTPException) as caught:
                asyncio.run(
                    submit_if_required(
                        make_request("PATCH", "/api/v1/instances/mysql_a/schemas/orders/tables", body),
                        db,
                        self.user,
                    )
                )
            self.assertEqual(403, caught.exception.status_code)
            self.assertEqual([], list(db.scalars(select(CdcApprovalRequest)).all()))

    def test_unregistered_mutation_is_rejected(self):
        with self.sessions() as db:
            with self.assertRaises(HTTPException) as caught:
                asyncio.run(
                    submit_if_required(
                        make_request("POST", "/api/v1/unregistered-maintenance"),
                        db,
                        self.user,
                    )
                )
            self.assertEqual(403, caught.exception.status_code)
            self.assertEqual(
                "operation is not registered as an approval resource",
                caught.exception.detail,
            )
            self.assertEqual([], db.scalars(select(CdcApprovalRequest)).all())

    def test_readonly_action_cannot_be_marked_for_approval(self):
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [
                    {
                        "resource_key": "action.instance.query",
                        "visible": True,
                        "requires_approval": True,
                    }
                ],
                "admin",
            )
            row = db.scalar(
                select(CdcRolePermission).where(
                    CdcRolePermission.resource_key == "action.instance.query"
                )
            )
            self.assertEqual(0, row.requires_approval)
            self.assertFalse(
                effective_permissions(db, "user")["action.instance.query"][
                    "requires_approval"
                ]
            )

    def test_admin_only_resources_cannot_be_delegated_to_user(self):
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [
                    {
                        "resource_key": "menu.role_access",
                        "visible": True,
                        "requires_approval": False,
                    },
                    {
                        "resource_key": "action.permission.update",
                        "visible": True,
                        "requires_approval": False,
                    },
                ],
                "admin",
            )
            permissions = effective_permissions(db, "user")
            self.assertFalse(permissions["menu.role_access"]["visible"])
            self.assertFalse(permissions["action.permission.update"]["visible"])

    def test_all_application_operations_are_registered_resources(self):
        from app.main import app as main_app

        def included_routes(router):
            for route in router.routes:
                nested = getattr(route, "original_router", None)
                if nested is not None:
                    yield from included_routes(nested)
                else:
                    yield route

        exempt_paths = {"/api/v1/permissions/me"}
        unregistered: list[tuple[str, str]] = []
        for route in included_routes(main_app):
            path = getattr(route, "path", "")
            if (
                not path.startswith("/api/v1/")
                or path.startswith("/api/v1/auth/")
                or path in exempt_paths
            ):
                continue
            sample_path = "/".join(
                "sample" if segment.startswith("{") else segment
                for segment in path.split("/")
            )
            for method in (getattr(route, "methods", set()) or set()) - {"HEAD", "OPTIONS"}:
                if match_action(method, sample_path) is None and not match_read_access(
                    method, sample_path
                ):
                    unregistered.append((method, path))
        self.assertEqual([], unregistered)

    def test_permission_catalog_and_admin_effective_permissions(self):
        with self.sessions() as db:
            payloads = resource_payloads(db, "user")
            self.assertEqual(len(RESOURCE_CATALOG), len(payloads))
            self.assertTrue(all("approval_configurable" in row for row in payloads))
            self.assertTrue(all("visibility_configurable" in row for row in payloads))
            self.assertTrue(all("action_key" in row for row in payloads))
            self.assertTrue(all("group_key" in row for row in payloads))
            self.assertTrue(all("inherit_parent_visibility" in row for row in payloads))
            self.assertEqual(38, sum(1 for row in payloads if row["approval_configurable"]))
            by_key = {row["resource_key"]: row for row in payloads}
            self.assertEqual(
                "action.dataphin.readiness_sync_ops",
                by_key["button.dwd.dataphin_readiness_sync_ops"]["action_key"],
            )
            analysis_buttons = {
                "button.task.tables.analysis": "tab.task.tables",
                "button.task.dwd.analysis": "tab.task.dwd",
                "button.dwd.analysis": "menu.dwd",
            }
            for key, parent_key in analysis_buttons.items():
                self.assertEqual("button", by_key[key]["resource_type"])
                self.assertEqual(parent_key, by_key[key]["parent_key"])
                self.assertIsNone(by_key[key]["action_key"])
                self.assertTrue(by_key[key]["inherit_parent_visibility"])
                self.assertFalse(by_key[key]["approval_configurable"])
            self.assertFalse(
                by_key["action.dataphin.readiness_sync_ops"][
                    "inherit_parent_visibility"
                ]
            )
            # Dataphin 独立任务模块已下线，禁止重新作为菜单资源开放。
            self.assertNotIn("menu.dataphin", by_key)
            # 源/仓对照只保留为仓内结构的操作，不再拥有独立菜单或旧入口资源。
            self.assertTrue(
                {
                    "menu.schema.diff",
                    "tab.schema.warehouse.stg",
                    "action.schema.mysql.diff",
                    "action.schema.diff.history",
                }.isdisjoint(by_key)
            )
            self.assertIn("action.schema.warehouse.diff", by_key)
            self.assertFalse(by_key["action.approval.approve"]["visibility_configurable"])
            self.assertFalse(by_key["action.approval.reject"]["visibility_configurable"])
            admin_permissions = effective_permissions(db, "admin")
            self.assertTrue(all(row["visible"] for row in admin_permissions.values()))
            self.assertFalse(
                any(row["requires_approval"] for row in admin_permissions.values())
            )

    def test_schema_diff_read_access_is_limited_to_latest_endpoints(self):
        self.assertIn(
            "action.schema.warehouse.diff",
            match_read_access("GET", "/api/v1/schema/mysql/latest"),
        )
        self.assertIn(
            "action.schema.warehouse.diff",
            match_read_access("GET", "/api/v1/schema/warehouse/ods/latest"),
        )
        self.assertNotIn(
            "action.schema.warehouse.diff",
            match_read_access("GET", "/api/v1/schema/mysql/databases"),
        )
        self.assertNotIn(
            "action.schema.warehouse.diff",
            match_read_access("GET", "/api/v1/schema/warehouse/databases"),
        )

    def test_admin_resource_api_returns_complete_catalog(self):
        with self.sessions() as db:
            result = permission_resources(
                role="user", db=db, _admin=SimpleNamespace(username="admin")
            )
            self.assertEqual("user", result["role"])
            self.assertEqual(len(RESOURCE_CATALOG), len(result["resources"]))



class ApprovalExecutionIntegrationTest(unittest.TestCase):
    def setUp(self):
        notify_patcher = patch("app.services.approvals.notify", return_value=True)
        notify_patcher.start()
        self.addCleanup(notify_patcher.stop)
        self.engine = create_engine(
            "sqlite+pysqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        CdcRole.__table__.create(self.engine)
        CdcUser.__table__.create(self.engine)
        CdcApprovalRequest.__table__.create(self.engine)
        CdcRolePermission.__table__.create(self.engine)
        CdcAuditLog.__table__.create(self.engine)
        self.sessions = sessionmaker(bind=self.engine, autoflush=False, autocommit=False)
        now = datetime(2026, 9, 18)
        with self.sessions() as db:
            db.add_all(
                [
                    CdcRole(role_key="admin", name="系统管理员", description="", builtin=1, created_by="system", updated_by="system", created_at=now, updated_at=now),
                    CdcRole(role_key="user", name="普通用户", description="", builtin=1, created_by="system", updated_by="system", created_at=now, updated_at=now),
                    CdcUser(username="admin", password_hash="x", display_name="Admin", role="admin", enabled=1, created_at=now, updated_at=now),
                    CdcUser(username="alice", password_hash="x", display_name="Alice", role="user", enabled=1, created_at=now, updated_at=now),
                ]
            )
            db.commit()

        self.executed: list[dict] = []
        app = FastAPI()

        def override_db():
            db = self.sessions()
            try:
                yield db
                db.commit()
            except Exception:
                db.rollback()
                raise
            finally:
                db.close()

        app.dependency_overrides[get_db] = override_db
        app.include_router(approvals_router)
        app.include_router(permissions_router)

        @app.post("/api/v1/templates")
        def mutate(body: dict, user: CurrentUser = Depends(require_user)):
            self.executed.append({"body": body, "operator": user.username})
            return {"ok": True}

        @app.post("/api/v1/instances/{name}/schemas")
        def create_schema_mutate(
            name: str,
            body: dict,
            user: CurrentUser = Depends(require_user),
        ):
            self.executed.append(
                {"kind": "create", "name": name, "body": body, "operator": user.username}
            )
            return {"ok": True, "ods_created": len(body.get("ods_tables") or [])}

        @app.post("/api/v1/instances/{name}/schemas/{schema}/enable")
        def enable_schema_mutate(
            name: str,
            schema: str,
            body: dict,
            user: CurrentUser = Depends(require_user),
        ):
            self.executed.append(
                {
                    "kind": "enable",
                    "name": name,
                    "schema": schema,
                    "body": body,
                    "operator": user.username,
                }
            )
            return {"ok": True, "ods_created": len(body.get("ods_tables") or [])}

        @app.patch("/api/v1/instances/{name}/schemas/{schema}/tables")
        def composite_mutate(
            name: str,
            schema: str,
            body: dict,
            user: CurrentUser = Depends(require_user),
        ):
            self.executed.append(
                {"name": name, "schema": schema, "body": body, "operator": user.username}
            )
            return {"ok": True, "ods_created": len(body.get("ods_tables") or [])}

        @app.post("/api/v1/instances/{name}/schemas/{schema}/dwd-tables/batch")
        def batch_dwd_mutate(
            name: str,
            schema: str,
            body: dict,
            user: CurrentUser = Depends(require_user),
        ):
            self.executed.append(
                {"name": name, "schema": schema, "body": body, "operator": user.username}
            )
            return {"created": len(body.get("tables") or []), "items": []}

        self.client = TestClient(app)

    def test_create_and_enable_schema_replay_complete_ods_plan_once(self):
        ods_tables = [
            {
                "src_table": "orders",
                "table_mode": "di",
                "business_db": "ods",
                "pk_columns": ["id"],
            }
        ]
        cases = [
            (
                "create",
                "/api/v1/instances/mysql_a/schemas",
                {"schema_name": "sales", "tables": ["orders"], "ods_tables": ods_tables},
            ),
            (
                "enable",
                "/api/v1/instances/mysql_a/schemas/sales/enable",
                {"tables": ["orders"], "ods_tables": ods_tables},
            ),
        ]
        for kind, path, body in cases:
            with self.subTest(kind=kind):
                submitted = self.client.post(
                    path,
                    json=body,
                    headers={"Authorization": f"Bearer {create_token('alice')}"},
                )
                self.assertEqual(202, submitted.status_code, submitted.text)
                approval_id = submitted.json()["detail"]["approval_id"]
                with self.sessions() as db:
                    approval = db.get(CdcApprovalRequest, approval_id)
                    self.assertIsNotNone(approval)
                    self.assertIn("+", approval.operation)
                    self.assertEqual(body, approval_payload(approval)["request_body"])

                before = len(self.executed)
                approved = self.client.post(
                    f"/api/v1/approvals/{approval_id}/approve",
                    json={"comment": "ok"},
                    headers={"Authorization": f"Bearer {create_token('admin')}"},
                )
                self.assertEqual(200, approved.status_code, approved.text)
                self.assertEqual("approved", approved.json()["status"])
                self.assertEqual(before + 1, len(self.executed))
                self.assertEqual(kind, self.executed[-1]["kind"])
                self.assertEqual(body, self.executed[-1]["body"])
                self.assertEqual("alice", self.executed[-1]["operator"])

    def test_claim_releases_transaction_before_downstream_replay(self):
        submitted = self.client.post(
            "/api/v1/templates",
            json={"value": 21},
            headers={"Authorization": f"Bearer {create_token('alice')}"},
        )
        self.assertEqual(202, submitted.status_code, submitted.text)
        approval_id = submitted.json()["detail"]["approval_id"]

        with self.sessions() as db:
            replay = approvals_module._claim_approval_execution(
                db,
                approval_id,
                "ok",
                "admin",
                "test-execution-token",
                900,
            )
            self.assertIsInstance(replay, approvals_module._ApprovalReplay)
            self.assertFalse(db.in_transaction())

        with self.sessions() as db:
            row = db.get(CdcApprovalRequest, approval_id)
            self.assertEqual("executing", row.status)
            self.assertEqual("test-execution-token", row.execution_token)

    def test_batch_dwd_create_uses_one_complete_approval_and_replays_once(self):
        body = {
            "tables": [
                {
                    "src_table": "orders",
                    "table_mode": "di",
                    "business_db": "ods",
                    "pk_columns": ["id"],
                },
                {
                    "src_table": "customers",
                    "table_mode": "cur",
                    "business_db": "ods",
                    "pk_columns": ["id"],
                },
            ]
        }
        submitted = self.client.post(
            "/api/v1/instances/mysql_a/schemas/sales/dwd-tables/batch",
            json=body,
            headers={"Authorization": f"Bearer {create_token('alice')}"},
        )
        self.assertEqual(202, submitted.status_code, submitted.text)
        approval_id = submitted.json()["detail"]["approval_id"]
        self.assertEqual([], self.executed)
        with self.sessions() as db:
            approval = db.get(CdcApprovalRequest, approval_id)
            self.assertEqual("action.dwd.create", approval.resource_key)
            self.assertEqual(body, approval_payload(approval)["request_body"])

        approved = self.client.post(
            f"/api/v1/approvals/{approval_id}/approve",
            json={"comment": "ok"},
            headers={"Authorization": f"Bearer {create_token('admin')}"},
        )
        self.assertEqual(200, approved.status_code, approved.text)
        self.assertEqual("approved", approved.json()["status"])
        self.assertEqual(1, len(self.executed))
        self.assertEqual(body, self.executed[0]["body"])
        self.assertEqual("alice", self.executed[0]["operator"])

    def test_composite_approval_replays_complete_body_once_and_reaches_approved(self):
        body = {
            "add": ["orders"],
            "remove": [],
            "ods_tables": [
                {
                    "src_table": "orders",
                    "table_mode": "di",
                    "business_db": "ods",
                    "pk_columns": ["id"],
                }
            ],
        }
        submitted = self.client.patch(
            "/api/v1/instances/mysql_a/schemas/sales/tables",
            json=body,
            headers={"Authorization": f"Bearer {create_token('alice')}"},
        )
        self.assertEqual(202, submitted.status_code, submitted.text)
        approval_id = submitted.json()["detail"]["approval_id"]
        self.assertEqual([], self.executed)
        with self.sessions() as db:
            approval = db.get(CdcApprovalRequest, approval_id)
            self.assertIsNotNone(approval)
            self.assertIn("+", approval.operation)
            self.assertEqual(body, approval_payload(approval)["request_body"])

        approved = self.client.post(
            f"/api/v1/approvals/{approval_id}/approve",
            json={"comment": "ok"},
            headers={"Authorization": f"Bearer {create_token('admin')}"},
        )
        self.assertEqual(200, approved.status_code, approved.text)
        self.assertEqual("approved", approved.json()["status"])
        self.assertIsNotNone(approved.json()["executed_at"])
        self.assertEqual(1, len(self.executed))
        self.assertEqual(body, self.executed[0]["body"])
        self.assertEqual("alice", self.executed[0]["operator"])

    def test_composite_approval_rechecks_all_action_permissions_before_replay(self):
        body = {
            "add": ["orders"],
            "remove": [],
            "ods_tables": [
                {
                    "src_table": "orders",
                    "table_mode": "di",
                    "business_db": "ods",
                    "pk_columns": ["id"],
                }
            ],
        }
        submitted = self.client.patch(
            "/api/v1/instances/mysql_a/schemas/sales/tables",
            json=body,
            headers={"Authorization": f"Bearer {create_token('alice')}"},
        )
        approval_id = submitted.json()["detail"]["approval_id"]
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [{"resource_key": "action.dwd.create", "visible": False, "requires_approval": True}],
                "admin",
            )
            db.commit()

        approved = self.client.post(
            f"/api/v1/approvals/{approval_id}/approve",
            json={"comment": "ok"},
            headers={"Authorization": f"Bearer {create_token('admin')}"},
        )
        self.assertEqual(409, approved.status_code, approved.text)
        self.assertEqual("approval_requester_permission_revoked", approved.json()["detail"]["code"])
        self.assertEqual(["action.dwd.create"], approved.json()["detail"]["resource_keys"])
        self.assertEqual([], self.executed)

    def test_admin_approval_executes_original_request(self):
        submitted = self.client.post(
            "/api/v1/templates",
            json={"value": 7},
            headers={"Authorization": f"Bearer {create_token('alice')}"},
        )
        self.assertEqual(202, submitted.status_code)
        approval_id = submitted.json()["detail"]["approval_id"]
        self.assertEqual([], self.executed)

        approved = self.client.post(
            f"/api/v1/approvals/{approval_id}/approve",
            json={"comment": "ok"},
            headers={"Authorization": f"Bearer {create_token('admin')}"},
        )
        self.assertEqual(200, approved.status_code, approved.text)
        self.assertEqual("approved", approved.json()["status"])
        self.assertEqual("admin", approved.json()["reviewer"])
        self.assertEqual("Admin", approved.json()["reviewer_display_name"])
        self.assertEqual([{"body": {"value": 7}, "operator": "alice"}], self.executed)
        with self.sessions() as db:
            audit = db.scalar(
                select(CdcAuditLog).where(CdcAuditLog.action == "approve_operation")
            )
            self.assertIsNotNone(audit)
            self.assertEqual("admin", audit.operator)


    def test_audit_failure_does_not_rollback_successful_execution(self):
        submitted = self.client.post(
            "/api/v1/templates",
            json={"value": 10},
            headers={"Authorization": f"Bearer {create_token('alice')}"},
        )
        approval_id = submitted.json()["detail"]["approval_id"]

        with patch("app.routers.approvals.catalog.audit", side_effect=RuntimeError("audit down")):
            approved = self.client.post(
                f"/api/v1/approvals/{approval_id}/approve",
                json={"comment": "ok"},
                headers={"Authorization": f"Bearer {create_token('admin')}"},
            )
        self.assertEqual(200, approved.status_code, approved.text)
        self.assertEqual("approved", approved.json()["status"] )
        self.assertEqual([{"body": {"value": 10}, "operator": "alice"}], self.executed)
        with self.sessions() as db:
            row = db.get(CdcApprovalRequest, approval_id)
            assert row is not None
            self.assertEqual("approved", row.status)
            self.assertIsNone(row.pending_key)

    def test_failed_request_cannot_retry_while_equivalent_request_is_active(self):
        headers = {"Authorization": f"Bearer {create_token('alice')}"}
        first = self.client.post("/api/v1/templates", json={"value": 9}, headers=headers)
        self.assertEqual(202, first.status_code)
        failed_id = first.json()["detail"]["approval_id"]
        with self.sessions() as db:
            failed = db.get(CdcApprovalRequest, failed_id)
            assert failed is not None
            failed.status = "failed"
            failed.pending_key = None
            db.commit()

        second = self.client.post("/api/v1/templates", json={"value": 9}, headers=headers)
        self.assertEqual(202, second.status_code)
        active_id = second.json()["detail"]["approval_id"]
        self.assertNotEqual(failed_id, active_id)

        retried = self.client.post(
            f"/api/v1/approvals/{failed_id}/approve",
            json={"comment": "retry"},
            headers={"Authorization": f"Bearer {create_token('admin')}"},
        )
        self.assertEqual(409, retried.status_code, retried.text)
        self.assertEqual("equivalent_approval_active", retried.json()["detail"]["code"] )
        self.assertEqual(active_id, retried.json()["detail"]["approval_id"] )
        self.assertEqual([], self.executed)

    def test_disabled_requester_cannot_have_pending_request_executed(self):
        submitted = self.client.post(
            "/api/v1/templates",
            json={"value": 8},
            headers={"Authorization": f"Bearer {create_token('alice')}"},
        )
        self.assertEqual(202, submitted.status_code)
        approval_id = submitted.json()["detail"]["approval_id"]
        with self.sessions() as db:
            requester = get_by_business_key(db, CdcUser, "alice")
            requester.enabled = 0
            db.commit()

        approved = self.client.post(
            f"/api/v1/approvals/{approval_id}/approve",
            json={"comment": "ok"},
            headers={"Authorization": f"Bearer {create_token('admin')}"},
        )
        self.assertEqual(409, approved.status_code, approved.text)
        self.assertEqual(
            "approval requester is missing or disabled",
            approved.json()["detail"],
        )
        self.assertEqual([], self.executed)

    def test_revoked_requester_permission_blocks_pending_execution(self):
        submitted = self.client.post(
            "/api/v1/templates",
            json={"value": 8},
            headers={"Authorization": f"Bearer {create_token('alice')}"},
        )
        self.assertEqual(202, submitted.status_code)
        approval_id = submitted.json()["detail"]["approval_id"]
        with self.sessions() as db:
            replace_role_permissions(
                db,
                "user",
                [
                    {
                        "resource_key": "action.template.create",
                        "visible": False,
                        "requires_approval": True,
                    }
                ],
                "admin",
            )
            db.commit()

        approved = self.client.post(
            f"/api/v1/approvals/{approval_id}/approve",
            json={"comment": "ok"},
            headers={"Authorization": f"Bearer {create_token('admin')}"},
        )
        self.assertEqual(409, approved.status_code, approved.text)
        self.assertEqual(
            "approval requester no longer has access to this operation",
            approved.json()["detail"],
        )
        self.assertEqual([], self.executed)

    def test_duplicate_approve_reports_active_execution_state(self):
        submitted = self.client.post(
            "/api/v1/templates",
            json={"value": 11},
            headers={"Authorization": f"Bearer {create_token('alice')}"},
        )
        approval_id = submitted.json()["detail"]["approval_id"]
        with self.sessions() as db:
            row = db.get(CdcApprovalRequest, approval_id)
            assert row is not None
            row.status = "executing"
            row.reviewer = "admin"
            row.reviewed_at = utcnow()
            db.commit()

        response = self.client.post(
            f"/api/v1/approvals/{approval_id}/approve",
            json={"comment": "duplicate"},
            headers={"Authorization": f"Bearer {create_token('admin')}"},
        )

        self.assertEqual(409, response.status_code, response.text)
        self.assertEqual("approval_already_executing", response.json()["detail"]["code"])
        self.assertEqual("executing", response.json()["detail"]["status"])
        self.assertEqual([], self.executed)

    def test_listing_recovers_expired_execution_lease(self):
        submitted = self.client.post(
            "/api/v1/templates",
            json={"value": 12},
            headers={"Authorization": f"Bearer {create_token('alice')}"},
        )
        approval_id = submitted.json()["detail"]["approval_id"]
        with self.sessions() as db:
            row = db.get(CdcApprovalRequest, approval_id)
            assert row is not None
            row.status = "executing"
            row.reviewer = "admin"
            row.reviewed_at = utcnow() - timedelta(minutes=20)
            db.commit()

        with patch(
            "app.routers.approvals.get_settings",
            return_value=SimpleNamespace(approval_execution_timeout_sec=900),
        ):
            response = self.client.get(
                "/api/v1/approvals",
                headers={"Authorization": f"Bearer {create_token('admin')}"},
            )

        self.assertEqual(200, response.status_code, response.text)
        item = next(item for item in response.json()["items"] if item["id"] == approval_id)
        self.assertEqual("failed", item["status"])
        self.assertIn("lease expired", item["error_message"])
        self.assertIsNotNone(item["executed_at"])

    def test_reject_pending_request_is_atomic_and_cannot_be_repeated(self):
        submitted = self.client.post(
            "/api/v1/templates",
            json={"value": 9},
            headers={"Authorization": f"Bearer {create_token('alice')}"},
        )
        self.assertEqual(202, submitted.status_code)
        approval_id = submitted.json()["detail"]["approval_id"]

        rejected = self.client.post(
            f"/api/v1/approvals/{approval_id}/reject",
            json={"comment": "not allowed"},
            headers={"Authorization": f"Bearer {create_token('admin')}"},
        )
        self.assertEqual(200, rejected.status_code, rejected.text)
        self.assertEqual("rejected", rejected.json()["status"])
        self.assertEqual("admin", rejected.json()["reviewer"])
        self.assertEqual("Admin", rejected.json()["reviewer_display_name"])
        self.assertEqual("not allowed", rejected.json()["review_comment"])
        self.assertEqual([], self.executed)

        repeated = self.client.post(
            f"/api/v1/approvals/{approval_id}/reject",
            json={"comment": "again"},
            headers={"Authorization": f"Bearer {create_token('admin')}"},
        )
        self.assertEqual(409, repeated.status_code, repeated.text)
        self.assertEqual("rejected", repeated.json()["detail"].split()[-1])

    def test_normal_user_cannot_access_permission_configuration(self):
        response = self.client.get(
            "/api/v1/permissions/resources",
            headers={"Authorization": f"Bearer {create_token('alice')}"},
        )
        self.assertEqual(403, response.status_code)




class SsoRolePayloadTest(unittest.TestCase):
    def test_payload_includes_persisted_role(self):
        row = CdcUser(
            username="admin",
            password_hash="x",
            display_name="Admin",
            role="admin",
            enabled=1,
            created_at=datetime(2026, 9, 18),
            updated_at=datetime(2026, 9, 18),
        )
        self.assertEqual("admin", SsoLoginService._to_payload(row)["role"])

    def test_current_user_response_accepts_custom_role(self):
        result = ErpCurrentUserResponse.model_validate(
            {
                "username": "alice",
                "display_name": "Alice",
                "role": "operator",
            }
        )
        self.assertEqual("operator", result.role)


class UserRoleRouterTest(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        CdcRole.__table__.create(self.engine)
        CdcUser.__table__.create(self.engine)
        CdcAuditLog.__table__.create(self.engine)
        now = datetime(2026, 9, 18)
        with Session(self.engine) as db:
            db.add_all(
                [
                    CdcRole(role_key="admin", name="系统管理员", description="", builtin=1, created_by="system", updated_by="system", created_at=now, updated_at=now),
                    CdcRole(role_key="user", name="普通用户", description="", builtin=1, created_by="system", updated_by="system", created_at=now, updated_at=now),
                    CdcRole(role_key="operator", name="运维人员", description="", builtin=0, created_by="admin", updated_by="admin", created_at=now, updated_at=now),
                    CdcUser(username="admin", password_hash="x", display_name="Admin", role="admin", enabled=1, created_at=now, updated_at=now),
                    CdcUser(username="alice", password_hash="x", display_name="Alice", role="user", enabled=1, created_at=now, updated_at=now),
                ]
            )
            db.commit()

    def test_promote_user(self):
        with Session(self.engine) as db:
            result = update_user_role(
                "alice",
                RoleUpdate(role="admin"),
                db,
                SimpleNamespace(username="admin"),
            )
            self.assertEqual("admin", result["role"])

    def test_cannot_demote_last_admin(self):
        with Session(self.engine) as db, self.assertRaises(HTTPException) as caught:
            update_user_role(
                "admin",
                RoleUpdate(role="user"),
                db,
                SimpleNamespace(username="admin"),
            )
        self.assertEqual(409, caught.exception.status_code)

    def test_disabled_admin_can_be_demoted_when_enabled_admin_remains(self):
        now = datetime(2026, 9, 18)
        with Session(self.engine) as db:
            db.add(
                CdcUser(
                    username="disabled-admin",
                    password_hash="x",
                    display_name="Disabled Admin",
                    role="admin",
                    enabled=0,
                    created_at=now,
                    updated_at=now,
                )
            )
            db.commit()
            result = update_user_role(
                "disabled-admin",
                RoleUpdate(role="user"),
                db,
                SimpleNamespace(username="admin"),
            )
            self.assertEqual("user", result["role"])
            enabled_admins = db.scalars(
                select(CdcUser.username).where(
                    CdcUser.enabled == 1, CdcUser.role == "admin"
                )
            ).all()
            self.assertEqual(["admin"], enabled_admins)

    def test_assign_custom_role(self):
        with Session(self.engine) as db:
            result = update_user_role(
                "alice",
                RoleUpdate(role="operator"),
                db,
                SimpleNamespace(username="admin"),
            )
            self.assertEqual("operator", result["role"])

    def test_unknown_role_is_rejected(self):
        with Session(self.engine) as db, self.assertRaises(HTTPException) as caught:
            update_user_role(
                "alice",
                RoleUpdate(role="missing"),
                db,
                SimpleNamespace(username="admin"),
            )
        self.assertEqual(404, caught.exception.status_code)


class RoleMaintenanceTest(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        CdcRole.__table__.create(self.engine)
        CdcUser.__table__.create(self.engine)
        CdcRolePermission.__table__.create(self.engine)
        CdcAuditLog.__table__.create(self.engine)
        now = datetime(2026, 9, 18)
        with Session(self.engine) as db:
            db.add_all([
                CdcRole(role_key="admin", name="系统管理员", description="", builtin=1, created_by="system", updated_by="system", created_at=now, updated_at=now),
                CdcRole(role_key="user", name="普通用户", description="", builtin=1, created_by="system", updated_by="system", created_at=now, updated_at=now),
            ])
            db.commit()
        self.admin = SimpleNamespace(username="admin")

    def test_role_table_uses_auto_increment_id_primary_key(self):
        self.assertEqual(
            ["id"], [column.name for column in CdcRole.__table__.primary_key.columns]
        )
        self.assertTrue(CdcRole.__table__.c.id.autoincrement)
        self.assertFalse(CdcRole.__table__.c.role_key.primary_key)
        role_key_unique = next(
            constraint
            for constraint in CdcRole.__table__.constraints
            if constraint.name == "uk_cdc_role_role_key"
        )
        self.assertEqual(
            ["role_key"], [column.name for column in role_key_unique.columns]
        )

    def test_create_update_and_delete_custom_role(self):
        with Session(self.engine) as db:
            created = create_role(
                RoleCreate(role_key="operator", name="运维人员", description="负责运维"),
                db,
                self.admin,
            )
            self.assertEqual("operator", created["role_key"])
            self.assertIsInstance(created["id"], int)
            self.assertGreater(created["id"], 0)
            persisted = db.scalar(select(CdcRole).where(CdcRole.role_key == "operator"))
            self.assertEqual(created["id"], persisted.id)
            updated = update_role(
                "operator",
                RoleDefinitionUpdate(name="高级运维", description="负责变更"),
                db,
                self.admin,
            )
            self.assertEqual("高级运维", updated["name"])
            replace_role_permissions(
                db,
                "operator",
                [{"resource_key": "action.instance.create", "visible": True, "requires_approval": False}],
                "admin",
            )
            deleted = delete_role("operator", db, self.admin)
            self.assertTrue(deleted["ok"])
            self.assertIsNone(
                db.scalar(select(CdcRole).where(CdcRole.role_key == "operator"))
            )
            self.assertEqual([], db.scalars(select(CdcRolePermission).where(CdcRolePermission.role == "operator")).all())

    def test_duplicate_and_builtin_delete_are_rejected(self):
        with Session(self.engine) as db, self.assertRaises(HTTPException) as duplicate:
            create_role(RoleCreate(role_key="user", name="重复", description=""), db, self.admin)
        self.assertEqual(409, duplicate.exception.status_code)
        with Session(self.engine) as db, self.assertRaises(HTTPException) as builtin:
            delete_role("user", db, self.admin)
        self.assertEqual(409, builtin.exception.status_code)

    def test_assigned_role_cannot_be_deleted(self):
        now = datetime(2026, 9, 18)
        with Session(self.engine) as db:
            create_role(RoleCreate(role_key="viewer", name="只读", description=""), db, self.admin)
            db.add(CdcUser(username="bob", password_hash="x", display_name="Bob", role="viewer", enabled=1, created_at=now, updated_at=now))
            db.commit()
            with self.assertRaises(HTTPException) as caught:
                delete_role("viewer", db, self.admin)
        self.assertEqual(409, caught.exception.status_code)

    def test_role_list_returns_user_counts(self):
        now = datetime(2026, 9, 18)
        with Session(self.engine) as db:
            db.add(CdcUser(username="alice", password_hash="x", display_name="Alice", role="user", enabled=1, created_at=now, updated_at=now))
            db.commit()
            rows = list_roles(db, self.admin)
            user = next(row for row in rows if row["role_key"] == "user")
            self.assertEqual(1, user["user_count"])


class ApprovalRecoveryTest(unittest.TestCase):
    def test_stale_executions_are_failed_without_touching_active_leases(self):
        engine = create_engine("sqlite+pysqlite:///:memory:")
        CdcApprovalRequest.__table__.create(engine)
        now = utcnow()
        with Session(engine) as db:
            db.add_all(
                [
                    CdcApprovalRequest(
                        status="executing",
                        operation="old",
                        target="target",
                        requester="alice",
                        requester_display="Alice",
                        reviewer="admin",
                        request_method="POST",
                        request_path="/api/v1/instances",
                        query_string="",
                        fingerprint="old-fingerprint",
                        pending_key=None,
                        requested_at=now - timedelta(hours=1),
                        reviewed_at=now - timedelta(minutes=20),
                        execution_token="old-token",
                    ),
                    CdcApprovalRequest(
                        status="executing",
                        operation="active",
                        target="target",
                        requester="bob",
                        requester_display="Bob",
                        reviewer="admin",
                        request_method="POST",
                        request_path="/api/v1/connectors",
                        query_string="",
                        fingerprint="active-fingerprint",
                        pending_key=None,
                        requested_at=now,
                        reviewed_at=now,
                        execution_token="active-token",
                    ),
                ]
            )
            db.commit()
            self.assertEqual(1, recover_stale_approval_executions(db, 900))
            rows = {row.operation: row for row in db.scalars(select(CdcApprovalRequest)).all()}
            self.assertEqual("failed", rows["old"].status)
            self.assertIn("lease expired", rows["old"].error_message)
            self.assertIsNone(rows["old"].execution_token)
            self.assertEqual("executing", rows["active"].status)
            self.assertEqual("active-token", rows["active"].execution_token)

    def test_recent_execution_heartbeat_prevents_stale_recovery(self):
        engine = create_engine("sqlite+pysqlite:///:memory:")
        CdcApprovalRequest.__table__.create(engine)
        now = utcnow()
        reviewed_at = now - timedelta(minutes=20)
        execution_token = "current-execution-token"
        with Session(engine) as db:
            row = CdcApprovalRequest(
                status="executing",
                operation="long-running",
                target="target",
                requester="alice",
                requester_display="Alice",
                reviewer="admin",
                request_method="PATCH",
                request_path="/api/v1/instances/mysql_a/schemas/sales/tables",
                query_string="",
                fingerprint="long-running-fingerprint",
                pending_key="long-running-fingerprint",
                requested_at=reviewed_at,
                reviewed_at=reviewed_at,
                execution_token=execution_token,
            )
            db.add(row)
            db.commit()
            approval_id = row.id

            # The database may normalize DATETIME precision. Lease ownership is
            # fenced by a dedicated token and must not depend on reviewed_at.
            row.reviewed_at = reviewed_at.replace(microsecond=0)
            db.commit()
            self.assertTrue(
                refresh_approval_execution_lease(db, approval_id, execution_token)
            )
            self.assertEqual(0, recover_stale_approval_executions(db, 900))
            refreshed = db.get(CdcApprovalRequest, approval_id)
            self.assertEqual("executing", refreshed.status)
            self.assertIsNotNone(refreshed.execution_heartbeat_at)

    def test_stale_execution_token_cannot_refresh_new_execution_lease(self):
        engine = create_engine("sqlite+pysqlite:///:memory:")
        CdcApprovalRequest.__table__.create(engine)
        now = utcnow()
        with Session(engine) as db:
            row = CdcApprovalRequest(
                status="executing",
                operation="retry",
                target="target",
                requester="alice",
                requester_display="Alice",
                reviewer="admin",
                request_method="POST",
                request_path="/api/v1/instances",
                query_string="",
                fingerprint="retry-fingerprint",
                pending_key="retry-fingerprint",
                requested_at=now,
                reviewed_at=now,
                execution_token="new-token",
                execution_heartbeat_at=now,
            )
            db.add(row)
            db.commit()

            self.assertFalse(
                refresh_approval_execution_lease(db, row.id, "old-token")
            )
            current = db.get(CdcApprovalRequest, row.id)
            self.assertEqual("new-token", current.execution_token)
            self.assertEqual(now, current.execution_heartbeat_at)




if __name__ == "__main__":
    unittest.main()
