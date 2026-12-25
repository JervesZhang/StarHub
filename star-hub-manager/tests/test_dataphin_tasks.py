"""Dataphin 任务队列测试：命名、模板参数、调度映射与依赖（无外部 DB / SDK 调用）。"""

from __future__ import annotations

import unittest
from types import SimpleNamespace

from app.services import dataphin_tasks as dt


class TestNaming(unittest.TestCase):
    def test_ingestion_task_name(self):
        self.assertEqual(dt.ingestion_task_name("i012"), "cdc_schema_ingestion_i012")

    def test_schema_task_name(self):
        self.assertEqual(
            dt.schema_task_name("cdc_dwd_load", "i012", "lute_os"),
            "cdc_dwd_load_i012_lute_os",
        )

    def test_dwd_readiness_task_name_is_dwd_table_name(self):
        self.assertEqual(
            dt.dwd_readiness_task_name("i012", "bigdata", "orders", "di"),
            "ods_cdc_bigdata__orders_i012_di",
        )


class TestParams(unittest.TestCase):
    def test_biz_params_fixed(self):
        params = {p["Key"]: p["Value"] for p in dt._biz_params()}
        self.assertEqual(params["bizdate"], "$[yyyyMMdd-1/24]")
        self.assertEqual(params["bizhour"], "$[HH-1/24]")

    def test_schema_params_with_workers(self):
        params = {p["Key"]: p["Value"] for p in dt._schema_params("i012", "bigdata", max_workers=8)}
        self.assertEqual(params["src_instance"], "i012")
        self.assertEqual(params["src_schema"], "bigdata")
        self.assertEqual(params["max_workers"], "8")
        self.assertIn("bizdate", params)
        self.assertIn("bizhour", params)

    def test_schema_params_without_workers(self):
        params = {p["Key"] for p in dt._schema_params("i012", "bigdata")}
        self.assertNotIn("max_workers", params)


class TestOpsUrl(unittest.TestCase):
    def test_build_ops_url(self):
        url = dt.build_ops_url(
            "n_8302657354999136256",
            console_base="https://dataphin.luteos.com/",
            project_id=7309169030441984,
            tenant_id=300002101,
            env="PROD",
        )
        self.assertTrue(
            url.startswith("https://dataphin.luteos.com/ops/taskOps/cycleNode?")
        )
        self.assertIn("env=PROD", url)
        self.assertIn("nodeId=n_8302657354999136256", url)
        self.assertIn("pageFrom=monitor", url)
        self.assertIn("searchText=n_8302657354999136256", url)
        self.assertIn("tab=script", url)
        self.assertIn("projectId=7309169030441984", url)
        self.assertIn("tenantId=300002101", url)

    def test_build_ops_url_requires_base_and_node(self):
        self.assertIsNone(dt.build_ops_url("n_1", console_base=""))
        self.assertIsNone(
            dt.build_ops_url(None, console_base="https://dataphin.luteos.com")
        )

    def test_build_ops_url_quotes_node_id(self):
        url = dt.build_ops_url(
            "n_1/x?y",
            console_base="https://dataphin.luteos.com",
        )
        self.assertIsNotNone(url)
        self.assertIn("nodeId=n_1%2Fx%3Fy", url)
        self.assertNotIn("nodeId=n_1/x?y", url)

    def test_build_instance_url(self):
        url = dt.build_instance_url(
            "n_8314664228132814848",
            console_base="https://dataphin.luteos.com",
            project_id=7309169030441984,
            tenant_id=300002101,
            env="PROD",
        )
        self.assertTrue(
            url.startswith("https://dataphin.luteos.com/ops/instanceOps/cycleInstance?")
        )
        self.assertIn("nodeId=n_8314664228132814848", url)
        self.assertIn("nodeType=DATA_PROCESS", url)
        self.assertIn("isFolded=true", url)

    def test_build_create_url(self):
        url = dt.build_create_url(
            console_base="https://dataphin.luteos.com/",
            project_id=7309169030441984,
            tenant_id=300002101,
            env="PROD",
            file_id=7318380881504064,
        )
        self.assertEqual(
            url,
            "https://dataphin.luteos.com/dev/codeManage/7318380881504064"
            "?env=PROD&projectId=7309169030441984&tenantId=300002101",
        )

    def test_build_create_url_requires_base_and_file(self):
        self.assertIsNone(
            dt.build_create_url(
                console_base="",
                file_id=7318380881504064,
            )
        )
        url = dt.build_create_url(
            console_base="https://dataphin.luteos.com",
            project_id=7309169030441984,
            tenant_id=300002101,
            env="PROD",
            file_id=None,
        )
        self.assertEqual(
            url,
            "https://dataphin.luteos.com/dev"
            "?env=PROD&projectId=7309169030441984&tenantId=300002101",
        )

    def test_resolve_create_url_opens_file_in_directory(self):
        from unittest.mock import patch

        with (
            patch.object(dt, "dataphin_ready", return_value=True),
            patch.object(dt.dataphin, "ensure_directory", return_value=88),
            patch.object(
                dt.dataphin,
                "first_file_in_directory",
                return_value=99,
            ),
            patch.object(
                dt,
                "_console_ctx",
                return_value={
                    "console_base": "https://dataphin.luteos.com",
                    "project_id": 7309169030441984,
                    "tenant_id": 300002101,
                    "env": "PROD",
                },
            ),
        ):
            out = dt.resolve_create_url("/readiness/bigdata")
        self.assertEqual(out["directory"], "/readiness/bigdata")
        self.assertEqual(out["directory_file_id"], "88")
        self.assertEqual(
            out["create_url"],
            "https://dataphin.luteos.com/dev/codeManage/99"
            "?env=PROD&projectId=7309169030441984&tenantId=300002101",
        )

    def test_resolve_create_url_uses_synced_task_file(self):
        from unittest.mock import patch

        with (
            patch.object(dt, "dataphin_ready", return_value=True),
            patch.object(dt, "_landing_file_id_from_tasks", return_value=99),
            patch.object(dt.dataphin, "ensure_directory") as ensure,
            patch.object(dt.dataphin, "first_file_in_directory") as first_file,
            patch.object(
                dt,
                "_console_ctx",
                return_value={
                    "console_base": "https://dataphin.luteos.com",
                    "project_id": 7309169030441984,
                    "tenant_id": 300002101,
                    "env": "PROD",
                },
            ),
        ):
            out = dt.resolve_create_url("/readiness/bigdata", db=object())
        ensure.assert_not_called()
        first_file.assert_not_called()
        self.assertIsNone(out["directory_file_id"])
        self.assertIn("/dev/codeManage/99?", out["create_url"])

    def test_resolve_create_url_empty_dir_uses_dev(self):
        from unittest.mock import patch

        with (
            patch.object(dt, "dataphin_ready", return_value=True),
            patch.object(dt.dataphin, "ensure_directory", return_value=88),
            patch.object(dt.dataphin, "first_file_in_directory", return_value=None),
            patch.object(
                dt,
                "_console_ctx",
                return_value={
                    "console_base": "https://dataphin.luteos.com",
                    "project_id": 7309169030441984,
                    "tenant_id": 300002101,
                    "env": "PROD",
                },
            ),
        ):
            out = dt.resolve_create_url("/readiness/bigdata")
        self.assertEqual(out["directory_file_id"], "88")
        self.assertEqual(
            out["create_url"],
            "https://dataphin.luteos.com/dev"
            "?env=PROD&projectId=7309169030441984&tenantId=300002101",
        )

    def test_resolve_create_url_ok_without_dir_id(self):
        from unittest.mock import patch

        with (
            patch.object(dt, "dataphin_ready", return_value=True),
            patch.object(dt.dataphin, "ensure_directory", return_value=None),
            patch.object(dt.dataphin, "first_file_in_directory", return_value=99),
            patch.object(
                dt,
                "_console_ctx",
                return_value={
                    "console_base": "https://dataphin.luteos.com",
                    "project_id": 7309169030441984,
                    "tenant_id": 300002101,
                    "env": "PROD",
                },
            ),
        ):
            out = dt.resolve_create_url("/readiness/bigdata")
        self.assertIsNone(out["directory_file_id"])
        self.assertIn("/dev/codeManage/99?", out["create_url"])

    def test_resolve_create_url_falls_back_to_dev(self):
        from unittest.mock import patch

        with (
            patch.object(dt, "dataphin_ready", return_value=False),
            patch.object(
                dt,
                "_console_ctx",
                return_value={
                    "console_base": "https://dataphin.luteos.com",
                    "project_id": 1,
                    "tenant_id": 2,
                    "env": "PROD",
                },
            ),
        ):
            out = dt.resolve_create_url("readiness/bigdata")
        self.assertEqual(out["directory"], "/readiness/bigdata")
        self.assertIsNone(out["directory_file_id"])
        self.assertTrue(out["create_url"].endswith("/dev?env=PROD&projectId=1&tenantId=2"))

    def test_resolve_create_url_ensure_raises(self):
        from unittest.mock import patch

        from app.exceptions import DataphinError

        with (
            patch.object(dt, "dataphin_ready", return_value=True),
            patch.object(
                dt.dataphin,
                "ensure_directory",
                side_effect=DataphinError("create failed"),
            ),
            patch.object(
                dt,
                "_console_ctx",
                return_value={
                    "console_base": "https://dataphin.luteos.com",
                    "project_id": 1,
                    "tenant_id": 2,
                    "env": "PROD",
                },
            ),
        ):
            with self.assertRaises(DataphinError):
                dt.resolve_create_url("/readiness/bigdata")


class TestListFilters(unittest.TestCase):
    def test_require_kind_ok(self):
        self.assertEqual(dt._require_kind("stg_load"), "stg_load")
        self.assertIsNone(dt._require_kind(""))
        self.assertIsNone(dt._require_kind(None))

    def test_require_kind_illegal(self):
        with self.assertRaises(ValueError):
            dt._require_kind("not_a_kind")


class TestExpected(unittest.TestCase):
    def test_ingestion(self):
        spec = dt.expected_ingestion("i012")
        self.assertEqual(spec.task_name, "cdc_schema_ingestion_i012")
        self.assertEqual(spec.task_kind, dt.KIND_SCHEMA_INGESTION)
        self.assertIsNone(spec.schema)
        self.assertEqual(spec.upstreams, ())
        self.assertTrue(spec.directory.endswith("/cdc-i012"))

    def test_schema_chain_upstreams(self):
        chain = dt.expected_schema_chain("i012", "bigdata", max_workers=8)
        names = [s.task_name for s in chain]
        self.assertEqual(
            names,
            [
                "cdc_ods_load_i012_bigdata",
                "cdc_dwd_load_i012_bigdata",
            ],
        )
        self.assertEqual(chain[0].upstreams, ("cdc_schema_ingestion_i012",))
        self.assertEqual(chain[1].upstreams, ("cdc_schema_ingestion_i012",))
        self.assertNotIn(chain[0].task_name, chain[1].upstreams)
        dwd_params = {p["Key"]: p["Value"] for p in chain[1].params}
        self.assertEqual(dwd_params["max_workers"], "8")
        params = {p["Key"]: p["Value"] for p in chain[0].params}
        self.assertEqual(params["max_workers"], "8")

    def test_dwd_readiness_day(self):
        spec = dt.expected_dwd_readiness("i012", "bigdata", "orders", "di")
        self.assertEqual(spec.task_name, "ods_cdc_bigdata__orders_i012_di")
        self.assertEqual(spec.upstreams, ())
        self.assertEqual(spec.schedule_template, dt.SCHEDULE_TEMPLATE_DWD_READINESS_DAY)

    def test_list_expected_requires_instance_with_schema(self):
        with self.assertRaises(ValueError):
            dt.list_expected_tasks(SimpleNamespace(), schema="bigdata")


class TestNotFoundError(unittest.TestCase):
    def test_not_exist_is_not_found(self):
        from app.exceptions import DataphinError
        from app.services.dataphin import _is_not_found_error

        missing = DataphinError("node does not exist")
        self.assertTrue(_is_not_found_error(missing))
        self.assertFalse(_is_not_found_error(DataphinError("permission denied")))


class TestRawCommand(unittest.TestCase):
    def test_raw_command_keeps_extra_fields(self):
        from app.services.dataphin import _bind_raw_commands, _raw_command

        raw = _raw_command(
            {
                "Name": "t",
                "Engine": "PYTHON3_11",
                "UseTemplate": True,
                "OfflineCodeTemplateId": 7310584951797568,
            }
        )
        out = raw.to_map()
        self.assertTrue(out["UseTemplate"])
        self.assertEqual(out["OfflineCodeTemplateId"], 7310584951797568)
        req = SimpleNamespace(publish_command=None, update_command=None, submit_command=None)
        _bind_raw_commands(
            req,
            {"PublishCommand": {"SubmitIdList": [1], "Comment": "cdc-manager publish"}},
        )
        self.assertEqual(req.publish_command.to_map()["SubmitIdList"], [1])
        _bind_raw_commands(
            req,
            {
                "SubmitCommand": {
                    "UseTemplate": True,
                    "OfflineCodeTemplateId": 7310584951797568,
                    "Code": "",
                }
            },
        )
        self.assertTrue(req.submit_command.to_map()["UseTemplate"])
        self.assertEqual(req.submit_command.to_map()["Code"], "")

    def test_fail_text_includes_extra_fields(self):
        from app.services.dataphin import _dataphin_fail_text

        text = _dataphin_fail_text(
            "offline_batch_task",
            {
                "Success": False,
                "Code": "DPN.DataProcess.TaskSubmitError",
                "Message": "代码任务提交失败:",
                "HttpStatusCode": 200,
                "Data": {"Reason": "code is required"},
            },
        )
        self.assertIn("TaskSubmitError", text)
        self.assertIn("code is required", text)

        nested = _dataphin_fail_text(
            "submit_batch_task",
            {
                "Success": False,
                "Code": "DPN.DataProcess.TaskSubmitError",
                "Message": "代码任务提交失败:",
                "Data": {"Reason": "code is required"},
            },
        )
        self.assertIn("code is required", nested)

    def test_rpc_action_pascal(self):
        from app.services.dataphin import _rpc_action

        self.assertEqual(_rpc_action("submit_batch_task"), "SubmitBatchTask")
        self.assertEqual(_rpc_action("create_batch_task"), "CreateBatchTask")
        self.assertEqual(_rpc_action("submit_batch_task"), "SubmitBatchTask")


class TestNodeLookup(unittest.TestCase):
    def test_hit_with_id_even_if_success_false(self):
        from app.services.dataphin import node_from_lookup

        hit = node_from_lookup(
            {"Success": False, "NodeInfo": {"Id": "n_1", "Name": "cdc_stg_load_i012_bigdata"}}
        )
        self.assertEqual(hit["node_id"], "n_1")

    def test_miss_without_abort(self):
        from app.services.dataphin import node_from_lookup

        self.assertIsNone(node_from_lookup({"Success": False, "Code": "101", "Message": "query failed"}))
        self.assertIsNone(node_from_lookup({"Success": True, "NodeInfo": {}}))

    def test_auth_still_raises(self):
        from app.exceptions import DataphinError
        from app.services.dataphin import node_from_lookup

        with self.assertRaises(DataphinError):
            node_from_lookup({"Success": False, "Code": "403", "Message": "permission denied"})


class TestLookupPublished(unittest.TestCase):
    def test_parse_file_list_skips_dirs(self):
        from app.services.dataphin import _parse_file_list

        out = _parse_file_list(
            {
                "FileList": [
                    {"Name": "bigdata", "Id": 1, "FileType": "DIRECTORY"},
                    {"Name": "cdc_stg_load_i012_bigdata", "Id": 731, "FileType": "python"},
                ]
            }
        )
        self.assertEqual(out, {"cdc_stg_load_i012_bigdata": 731})

    def test_parse_dir_list(self):
        from app.services.dataphin import _parse_dir_list

        out = _parse_dir_list(
            {
                "FileList": [
                    {"Name": "bigdata", "Id": 1, "FileType": "DIRECTORY"},
                    {"Name": "cdc_stg_load_i012_bigdata", "Id": 731, "FileType": "python"},
                ]
            }
        )
        self.assertEqual(out, {"bigdata": 1})

    def test_get_directory_file_id_exact_only(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        dp.reset_caches()

        def fake_dirs(directory: str) -> dict[str, int]:
            path = dp._normalize_dir(directory)
            if path == "/readiness":
                return {"bigdata": 88}
            if path == "/":
                return {"readiness": 77, "ingestion": 66}
            return {}

        with patch.object(dp, "list_directory_dirs", side_effect=fake_dirs):
            self.assertEqual(dp.get_directory_file_id("/readiness/bigdata"), 88)
            self.assertIsNone(dp.get_directory_file_id("/readiness/missing"))
            self.assertEqual(dp.get_directory_file_id("/ingestion"), 66)
        dp.reset_caches()

    def test_ensure_directory_creates_missing(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        dp.reset_caches()
        created: list[tuple[str, str]] = []

        def fake_dirs(directory: str) -> dict[str, int]:
            path = dp._normalize_dir(directory)
            if path == "/":
                return {"readiness": 77}
            return {}

        def fake_create(parent: str, name: str) -> int:
            created.append((parent, name))
            return 88

        with (
            patch.object(dp, "list_directory_dirs", side_effect=fake_dirs),
            patch.object(dp, "create_directory", side_effect=fake_create),
        ):
            self.assertEqual(dp.ensure_directory("/readiness/bigdata"), 88)
        self.assertEqual(created, [("/readiness", "bigdata")])
        dp.reset_caches()

    def test_ensure_directory_creates_chain(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        dp.reset_caches()
        created: list[tuple[str, str]] = []
        ids = {("/", "readiness"): 77, ("/readiness", "bigdata"): 88}

        def fake_create(parent: str, name: str) -> int:
            created.append((parent, name))
            return ids[(parent, name)]

        with (
            patch.object(dp, "list_directory_dirs", return_value={}),
            patch.object(dp, "create_directory", side_effect=fake_create),
        ):
            self.assertEqual(dp.ensure_directory("/readiness/bigdata"), 88)
        self.assertEqual(created, [("/", "readiness"), ("/readiness", "bigdata")])
        dp.reset_caches()

    def test_ensure_directory_treats_exists_as_hit(self):
        from unittest.mock import patch

        from app.exceptions import DataphinError
        from app.services import dataphin as dp

        dp.reset_caches()
        listed = {"/": {"readiness": 77}}

        def fake_dirs(directory: str) -> dict[str, int]:
            return dict(listed.get(dp._normalize_dir(directory)) or {})

        def fake_create(parent: str, name: str) -> int:
            listed[parent] = {**(listed.get(parent) or {}), name: 88}
            raise DataphinError("already exists")

        with (
            patch.object(dp, "list_directory_dirs", side_effect=fake_dirs),
            patch.object(dp, "create_directory", side_effect=fake_create),
        ):
            self.assertEqual(dp.ensure_directory("/readiness/bigdata"), 88)
        dp.reset_caches()

    def test_ensure_directory_exists_without_child_id(self):
        from unittest.mock import patch

        from app.exceptions import DataphinError
        from app.services import dataphin as dp

        dp.reset_caches()

        def fake_dirs(directory: str) -> dict[str, int]:
            if dp._normalize_dir(directory) == "/":
                return {"readiness": 77}
            return {}

        with (
            patch.object(dp, "list_directory_dirs", side_effect=fake_dirs),
            patch.object(
                dp,
                "create_directory",
                side_effect=DataphinError("already exists"),
            ),
            patch.object(dp, "_directory_reachable", return_value=True),
        ):
            self.assertIsNone(dp.ensure_directory("/readiness/bigdata"))
        dp.reset_caches()

    def test_lookup_uses_batch_task_node_id(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        with patch.object(
            dp,
            "get_batch_task_info",
            return_value={
                "node_id": "n_prod",
                "name": "cdc_schema_ingestion_i012",
                "published": True,
                "outputs": ["proj.cdc_schema_ingestion_i012"],
            },
        ):
            hit = dp.lookup_published_node("cdc_schema_ingestion_i012", file_id=731)
        self.assertEqual(hit["node_id"], "n_prod")

    def test_lookup_skips_unpublished_without_node_id(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        with patch.object(
            dp,
            "get_batch_task_info",
            return_value={
                "node_id": None,
                "name": "ods_cdc_bigdata__orders_i012_di",
                "published": False,
                "outputs": [],
            },
        ), patch.object(dp, "get_node_by_output_name") as by_out, patch.object(
            dp, "_list_node_by_name"
        ) as by_name:
            hit = dp.lookup_published_node("ods_cdc_bigdata__orders_i012_di", file_id=731)
        self.assertIsNone(hit)
        by_out.assert_not_called()
        by_name.assert_not_called()

    def test_lookup_stops_when_batch_unpublished_even_with_old_node(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        with patch.object(
            dp,
            "get_batch_task_info",
            return_value={
                "node_id": "n_old",
                "name": "cdc_stg_load_i012_bigdata",
                "published": False,
                "outputs": ["proj.cdc_stg_load_i012_bigdata"],
            },
        ), patch.object(dp, "get_node_by_output_name") as by_out, patch.object(
            dp, "_list_node_by_name"
        ) as by_name:
            hit = dp.lookup_published_node("cdc_stg_load_i012_bigdata", file_id=731)
        self.assertIsNone(hit)
        by_out.assert_not_called()
        by_name.assert_not_called()


class TestOpsStatus(unittest.TestCase):
    def test_from_live_published_paused_unpublished(self):
        from app.services.dataphin import ops_status_from_live

        self.assertEqual(
            ops_status_from_live({"node_id": "n1", "schedule_paused": False}, file_known=True),
            "published",
        )
        self.assertEqual(
            ops_status_from_live({"node_id": "n1", "schedule_paused": True}, file_known=True),
            "paused",
        )
        self.assertEqual(ops_status_from_live(None, file_known=True), "unpublished")
        self.assertIsNone(ops_status_from_live(None, file_known=False))

    def test_from_batch_info(self):
        from app.services.dataphin import ops_status_from_batch_info

        self.assertEqual(
            ops_status_from_batch_info({"published": True, "paused": False, "node_id": "n1"}),
            "published",
        )
        self.assertEqual(
            ops_status_from_batch_info({"published": True, "paused": True, "node_id": "n1"}),
            "paused",
        )
        self.assertEqual(
            ops_status_from_batch_info({"published": False, "node_id": None}),
            "unpublished",
        )
        self.assertEqual(ops_status_from_batch_info(None), "unpublished")


class TestSyncSkip(unittest.TestCase):
    def test_skip_only_published_or_paused_with_node(self):
        published = SimpleNamespace(ops_status=dt.OPS_PUBLISHED, node_id="n1")
        paused = SimpleNamespace(ops_status=dt.OPS_PAUSED, node_id="n1")
        unpublished = SimpleNamespace(ops_status=dt.OPS_UNPUBLISHED, node_id="n1")
        unpublished_clear = SimpleNamespace(ops_status=dt.OPS_UNPUBLISHED, node_id=None)
        unknown = SimpleNamespace(ops_status=None, node_id="n1")
        self.assertTrue(dt._sync_skip_existing(published))
        self.assertTrue(dt._sync_skip_existing(paused))
        self.assertFalse(dt._sync_skip_existing(unpublished))
        self.assertFalse(dt._sync_skip_existing(unpublished_clear))
        self.assertFalse(dt._sync_skip_existing(unknown))
        self.assertFalse(dt._sync_skip_existing(None))

    def test_stamp_imported_clears_node_when_unpublished(self):
        from unittest.mock import patch

        spec = dt.ExpectedTask(
            task_name="cdc_stg_load_i012_bigdata",
            task_kind=dt.KIND_STG_LOAD,
            instance="i012",
            schema="bigdata",
            directory="/ingestion/cdc-i012/bigdata",
            template_name="cdc_stg_load_template",
            schedule_template=dt.SCHEDULE_TEMPLATE_HOURLY,
            params=(),
            upstreams=(),
        )
        row = SimpleNamespace(
            task_kind="",
            src_instance="",
            src_schema=None,
            src_table=None,
            table_mode=None,
            directory="",
            template_name="",
            schedule_template="",
            params_json=None,
            upstream_json=None,
            file_id=731,
            node_id="n_old",
            submit_id=88,
            status="succeeded",
            error_message=None,
            operator="",
            updated_at=None,
            finished_at=None,
            ops_status=dt.OPS_PUBLISHED,
            ops_synced_at=None,
        )
        with patch.object(dt, "current_operator", return_value="u"):
            dt._stamp_imported(row, spec, file_id=731, node_id=None)
        self.assertIsNone(row.node_id)
        self.assertIsNone(row.submit_id)
        self.assertEqual(row.ops_status, dt.OPS_UNPUBLISHED)


class TestCreateSubmitCommand(unittest.TestCase):
    def test_menu_dir_trailing_slash(self):
        from app.services import dataphin as dp

        self.assertEqual(
            dp._menu_dir("/ingestion/cdc-i012/lute_finance"),
            "/ingestion/cdc-i012/lute_finance/",
        )
        self.assertEqual(dp._menu_dir("/"), "/")

    def test_create_command_matches_openapi(self):
        from unittest.mock import patch

        from app.services import dataphin as dp
        from app.services.dataphin import DataphinTaskSpec

        spec = DataphinTaskSpec(
            name="cdc_schema_ingestion_i012",
            directory="/ingestion/cdc-i012",
            template_name=dp.TPL_SCHEMA_INGESTION,
            schedule_period="HOURLY",
            cron_expression="0 10 * * * ?",
            python_modules=["pymysql", "oss2", ""],
        )
        with patch.object(
            dp,
            "get_settings",
            return_value=SimpleNamespace(
                dataphin_project_id=1,
                dataphin_python_engine="PYTHON3_11",
            ),
        ):
            cmd = dp._create_command(spec)
        self.assertEqual(
            set(cmd),
            {
                "Directory",
                "Name",
                "ProjectId",
                "Description",
                "ScheduleType",
                "TaskType",
            },
        )
        self.assertEqual(cmd["Name"], "cdc_schema_ingestion_i012")
        self.assertEqual(cmd["ProjectId"], 1)
        self.assertEqual(cmd["Description"], "cdc_schema_ingestion_i012")
        self.assertEqual(cmd["ScheduleType"], 1)
        self.assertEqual(cmd["TaskType"], 21)
        self.assertEqual(cmd["Directory"], "/ingestion/cdc-i012/")
        self.assertNotIn("Engine", cmd)
        self.assertNotIn("PythonModuleList", cmd)

    def test_file_id_from_create_accepts_node_id(self):
        from app.services import dataphin as dp

        self.assertEqual(dp._file_id_from_create({"CreateResult": {"FileId": 11}}), 11)
        self.assertEqual(dp._file_id_from_create({"CreateResult": {"NodeId": 22}}), 22)
        self.assertEqual(dp._file_id_from_create({"FileId": 33}), 33)

    def test_submit_command_contains_template_id_without_sdk_only_fields(self):
        from unittest.mock import patch

        from app.services import dataphin as dp
        from app.services.dataphin import DataphinTaskSpec

        spec = DataphinTaskSpec(
            name="cdc_stg_load_i012_bigdata",
            directory="/ingestion/cdc-i012/bigdata",
            template_name=dp.TPL_STG_LOAD,
            schedule_period="HOURLY",
            cron_expression="0 10 * * * ?",
            params=[
                {
                    "Key": "src_instance",
                    "Value": "i012",
                    "Description": "Mysql数据库实例名",
                }
            ],
            upstreams=["cdc_schema_evolve_i012_bigdata"],
            python_modules=["pymysql", "oss2"],
        )
        with (
            patch.object(dp, "require_template_id", return_value="7311306163193920"),
            patch.object(
                dp,
                "get_settings",
                return_value=SimpleNamespace(
                    dataphin_project_id=2,
                    dataphin_python_engine="PYTHON3_11",
                ),
            ),
        ):
            cmd = dp._submit_command(spec, 99)
        self.assertEqual(
            set(cmd),
            {
                "ProjectId",
                "FileId",
                "Comment",
                "Name",
                "Engine",
                "SchedulePeriod",
                "CronExpression",
                "CustomScheduleConfig",
                "UpStreamList",
                "OfflineCodeTemplateId",
                "OfflineCodeTemplateParams",
                "Code",
                "NodeOutputNameList",
            },
        )
        self.assertEqual(cmd["OfflineCodeTemplateId"], "7311306163193920")
        self.assertEqual(cmd["Code"], "")
        self.assertNotIn("UseTemplate", cmd)
        self.assertNotIn("ParamList", cmd)
        self.assertEqual(cmd["SchedulePeriod"], spec.schedule_period)
        self.assertEqual(cmd["NodeOutputNameList"], [spec.name])
        self.assertEqual(cmd["FileId"], 99)
        self.assertEqual(cmd["OfflineCodeTemplateParams"], spec.params)
        self.assertEqual(cmd["CronExpression"], "0 10 0 * * ?")
        self.assertEqual(
            cmd["CustomScheduleConfig"],
            {
                "SchedulePeriod": "DAY",
                "Interval": 60,
                "IntervalUnit": "MINUTE",
                "StartTime": "00:10",
                "EndTime": "23:10",
            },
        )
        self.assertEqual(
            cmd["UpStreamList"][0],
            {
                "NodeType": "PHYSICAL",
                "SourceNodeOutputName": "cdc_schema_evolve_i012_bigdata",
                "PeriodDiff": 0,
                "DependPeriod": {"PeriodType": "CURRENT_PERIOD"},
                "DependStrategy": "NEAR_LAST",
                "SourceNodeEnabled": True,
            },
        )

    def test_daily_submit_keeps_cron_without_custom_window(self):
        from unittest.mock import patch

        from app.services import dataphin as dp
        from app.services.dataphin import DataphinTaskSpec

        spec = DataphinTaskSpec(
            name="ods_cdc_bigdata__orders_i012_di",
            directory="/readiness/bigdata",
            template_name=dp.TPL_DWD_READINESS,
            schedule_period="DAILY",
            cron_expression="0 15 0 * * ?",
        )
        with (
            patch.object(dp, "require_template_id", return_value="1"),
            patch.object(
                dp,
                "get_settings",
                return_value=SimpleNamespace(
                    dataphin_project_id=2,
                    dataphin_python_engine="PYTHON3_11",
                ),
            ),
        ):
            cmd = dp._submit_command(spec, 8)
        self.assertNotIn("UseTemplate", cmd)
        self.assertEqual(cmd["Code"], "")
        self.assertEqual(cmd["CronExpression"], "0 15 0 * * ?")
        self.assertNotIn("CustomScheduleConfig", cmd)
        self.assertEqual(cmd["SchedulePeriod"], spec.schedule_period)

    def test_prepare_submit_command_binds_template_version_and_content(self):
        from unittest.mock import patch

        from app.services import dataphin as dp
        from app.services.dataphin import DataphinTaskSpec

        spec = DataphinTaskSpec(
            name="cdc_ods_load_i012_bigdata",
            directory="/ods/i012/bigdata",
            template_name=dp.TPL_ODS_LOAD,
            schedule_period="HOURLY",
            cron_expression="0 10 * * * ?",
        )
        with (
            patch.object(dp, "require_template_id", return_value=731),
            patch.object(dp, "require_template_id", return_value="731"),
            patch.object(dp, "get_batch_task_info", return_value={"outputs": ["out_1"]}),
            patch.object(dp, "_resolved_upstreams", return_value=[]),
            patch.object(
                dp,
                "get_settings",
                return_value=SimpleNamespace(
                    dataphin_project_id=2,
                    dataphin_python_engine="PYTHON3_11",
                ),
            ),
        ):
            command = dp.prepare_submit_command(spec, 99)
        self.assertEqual(command["OfflineCodeTemplateId"], "731")
        self.assertEqual(command["CodeTemplateVersion"], -1)
        self.assertEqual(command["Code"], "")
        self.assertEqual(command["NodeOutputNameList"], ["out_1"])
        self.assertEqual(command["SchedulePeriod"], "HOURLY")
        self.assertEqual(command["CronExpression"], "0 10 0 * * ?")
        self.assertEqual(command["CustomScheduleConfig"]["StartTime"], "00:10")
        self.assertEqual(command["CustomScheduleConfig"]["EndTime"], "23:10")
        self.assertNotIn("UseTemplate", command)
        self.assertNotIn("ParamList", command)

    def test_submit_request_uses_sdk_fields_without_empty_param_list(self):
        from unittest.mock import patch

        from alibabacloud_dataphin_public20230630 import models
        from app.services import dataphin as dp

        class FakeClient:
            def __init__(self):
                self.request = None

            def submit_batch_task_with_options(self, request, runtime):
                self.request = request
                return SimpleNamespace(
                    body=SimpleNamespace(to_map=lambda: {"Success": True})
                )

        client = FakeClient()
        payload = {
            "OpTenantId": 300002101,
            "SubmitCommand": {
                "ProjectId": 2,
                "FileId": 99,
                "Code": "print('template')",
                "CodeTemplateVersion": 4,
                "OfflineCodeTemplateId": "731",
                "OfflineCodeTemplateParams": [
                    {"Key": "src_instance", "Description": "instance", "Value": "i012"}
                ],
            },
        }
        with (
            patch.object(dp, "_models", return_value=models),
            patch.object(dp, "_client", return_value=client),
            patch.object(dp, "_runtime", return_value=SimpleNamespace()),
        ):
            data = dp._invoke("submit_batch_task", "SubmitBatchTaskRequest", payload)
        command = client.request.to_map()["SubmitCommand"]
        self.assertTrue(data["Success"])
        self.assertEqual(command["Code"], "print('template')")
        self.assertEqual(command["CodeTemplateVersion"], 4)
        self.assertEqual(command["OfflineCodeTemplateId"], "731")
        self.assertEqual(command["OfflineCodeTemplateParams"][0]["Key"], "src_instance")
        self.assertNotIn("ParamList", command)
        self.assertNotIn("UseTemplate", command)

    def test_configured_schedule_survives_sdk_serialization_for_all_task_kinds(self):
        from unittest.mock import patch

        from alibabacloud_dataphin_public20230630 import models
        from app.services import dataphin as dp

        class FakeClient:
            def submit_batch_task_with_options(self, request, runtime):
                request.validate()
                self.command = request.to_map()["SubmitCommand"]
                return SimpleNamespace(
                    body=SimpleNamespace(to_map=lambda: {"Success": True})
                )

        settings = SimpleNamespace(
            dataphin_project_id=2,
            dataphin_python_engine="PYTHON3_11",
            dataphin_hourly_cron="0 15 * * * ?",
            dataphin_dwd_readiness_cron="0 30 * * * ?",
            dataphin_dwd_readiness_day_cron="0 30 0 * * ?",
        )
        cases = [
            (dt.KIND_SCHEMA_INGESTION, dp.TPL_SCHEMA_INGESTION),
            (dt.KIND_SCHEMA_EVOLVE, dp.TPL_SCHEMA_EVOLVE),
            (dt.KIND_ODS_LOAD, dp.TPL_ODS_LOAD),
            (dt.KIND_DWD_LOAD, dp.TPL_DWD_LOAD),
        ]
        schedules = [
            (kind, template, dt.SCHEDULE_TEMPLATE_HOURLY, "HOURLY", "0 15 * * * ?")
            for kind, template in cases
        ]
        schedules.extend(
            [
                (
                    dt.KIND_DWD_READINESS,
                    dp.TPL_DWD_READINESS,
                    dt.SCHEDULE_TEMPLATE_DWD_READINESS,
                    "HOURLY",
                    "0 30 * * * ?",
                ),
                (
                    dt.KIND_DWD_READINESS,
                    dp.TPL_DWD_READINESS,
                    dt.SCHEDULE_TEMPLATE_DWD_READINESS_DAY,
                    "DAILY",
                    "0 30 0 * * ?",
                ),
            ]
        )
        client = FakeClient()
        with (
            patch.object(dt, "get_settings", return_value=settings),
            patch.object(dp, "get_settings", return_value=settings),
            patch.object(dp, "require_template_id", return_value="731"),
            patch.object(dp, "_models", return_value=models),
            patch.object(dp, "_client", return_value=client),
            patch.object(dp, "_runtime", return_value=SimpleNamespace()),
        ):
            for kind, template, schedule, period, cron in schedules:
                with self.subTest(kind=kind, schedule=schedule):
                    row = SimpleNamespace(
                        task_kind=kind,
                        template_name=template,
                        schedule_template=schedule,
                        task_name=f"{kind}_i001_lute_app",
                        directory="/ingestion/cdc-i001/lute_app",
                        src_instance="i001",
                        src_schema="lute_app",
                        params_json=[],
                        upstream_json=[],
                    )
                    spec = dt._spec_from_row(row)
                    command = dp._submit_command(spec, 99)
                    dp._invoke(
                        "submit_batch_task",
                        "SubmitBatchTaskRequest",
                        {"OpTenantId": 300002101, "SubmitCommand": command},
                    )
                    self.assertEqual(client.command["SchedulePeriod"], period)
                    if period == "HOURLY":
                        minute = int(cron.split()[1])
                        self.assertEqual(
                            client.command["CronExpression"], f"0 {minute} 0 * * ?"
                        )
                        self.assertEqual(
                            client.command["CustomScheduleConfig"],
                            {
                                "SchedulePeriod": "DAY",
                                "Interval": 60,
                                "IntervalUnit": "MINUTE",
                                "StartTime": f"00:{minute:02d}",
                                "EndTime": f"23:{minute:02d}",
                            },
                        )
                    else:
                        self.assertEqual(client.command["CronExpression"], cron)
                        self.assertNotIn("CustomScheduleConfig", client.command)
                    self.assertNotIn("ParamList", client.command)

    def test_resolve_template_uses_sdk_request_parameter_shapes(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        settings = SimpleNamespace(
            dataphin_tenant_id=300002101,
            dataphin_project_id=2,
            dataphin_console_env="PROD",
        )
        dp._template_cache.clear()
        with (
            patch.object(dp, "get_settings", return_value=settings),
            patch.object(dp, "require_template_id", return_value="731"),
            patch.object(
                dp,
                "_call",
                return_value={
                    "PageResult": {
                        "TemplateList": [
                            {
                                "Id": 731,
                                "Name": dp.TPL_ODS_LOAD,
                                "CurrentVersion": 4,
                                "Content": "print('template')",
                            }
                        ]
                    }
                },
            ) as call,
        ):
            resolved = dp.resolve_template(dp.TPL_ODS_LOAD)
        self.assertEqual(resolved, ("731", 4, "print('template')"))
        call.assert_called_once_with(
            "list_batch_templates",
            "ListBatchTemplatesRequest",
            {
                "Env": "PROD",
                "OpTenantId": 300002101,
                "ProjectId": 2,
                "ListQuery": {
                    "Keyword": dp.TPL_ODS_LOAD,
                    "PageNum": 1,
                    "PageSize": 50,
                },
            },
        )

    def test_resolve_template_falls_back_to_versions(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        settings = SimpleNamespace(
            dataphin_tenant_id=300002101,
            dataphin_project_id=2,
            dataphin_console_env="PROD",
        )
        responses = [
            {
                "PageResult": {
                    "TemplateList": [
                        {"Id": 731, "Name": dp.TPL_ODS_LOAD, "CurrentVersion": 0}
                    ]
                }
            },
            {
                "Data": {
                    "TemplateVersionList": [
                        {"Version": 4, "Content": "print('version')"}
                    ]
                }
            },
        ]
        dp._template_cache.clear()
        with (
            patch.object(dp, "get_settings", return_value=settings),
            patch.object(dp, "require_template_id", return_value="731"),
            patch.object(dp, "_call", side_effect=responses) as call,
        ):
            resolved = dp.resolve_template(dp.TPL_ODS_LOAD)
        self.assertEqual(resolved, ("731", 4, "print('version')"))
        self.assertEqual(
            call.call_args_list[1].args[:2],
            ("get_batch_template_versions", "GetBatchTemplateVersionsRequest"),
        )
        self.assertEqual(
            call.call_args_list[1].args[2],
            {
                "Env": "PROD",
                "OpTenantId": 300002101,
                "ProjectId": 2,
                "TemplateId": 731,
            },
        )

    def test_resolved_upstreams_appends_virtual_root(self):
        from unittest.mock import patch

        from app.services import dataphin as dp
        from app.services.dataphin import DataphinTaskSpec

        spec = DataphinTaskSpec(
            name="cdc_schema_evolve_i012_lute_finance",
            directory="/ingestion/cdc-i012/lute_finance",
            template_name=dp.TPL_SCHEMA_EVOLVE,
            schedule_period="HOURLY",
            cron_expression="0 10 * * * ?",
            upstreams=["cdc_schema_ingestion_i012"],
        )
        root = {
            "NodeType": "PHYSICAL",
            "SourceNodeOutputName": "virtual_root_node_1",
            "SourceNodeId": "n_root",
            "PeriodDiff": 0,
            "DependPeriod": {"PeriodType": "CURRENT_PERIOD"},
            "DependStrategy": "LAST",
        }
        with (
            patch.object(
                dp,
                "get_node_by_output_name",
                return_value={"node_id": "n_up", "name": "cdc_schema_ingestion_i012"},
            ),
            patch.object(dp, "_virtual_root_upstream", return_value=root),
        ):
            rows = dp._resolved_upstreams(spec, 99)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["SourceNodeOutputName"], "cdc_schema_ingestion_i012")
        self.assertEqual(rows[0]["DependStrategy"], "NEAR_LAST")
        self.assertEqual(rows[0]["DependPeriod"], {"PeriodType": "CURRENT_PERIOD"})
        self.assertEqual(rows[1]["SourceNodeOutputName"], "virtual_root_node_1")
        self.assertEqual(rows[1]["DependStrategy"], "LAST")
        self.assertEqual(rows[1]["DependPeriod"], {"PeriodType": "CURRENT_PERIOD"})

    def test_root_output_from_dag_id(self):
        from app.services import dataphin as dp

        self.assertEqual(dp._root_output_from_dag_id("d_123456"), "virtual_root_node_123456")
        self.assertEqual(dp._root_output_from_dag_id("D_99"), "virtual_root_node_99")
        self.assertEqual(dp._root_output_from_dag_id("42"), "virtual_root_node_42")
        self.assertIsNone(dp._root_output_from_dag_id(""))
        self.assertIsNone(dp._root_output_from_dag_id("d_abc"))

    def test_virtual_root_upstream_from_dag_id(self):
        """首次创建：无 DATAPHIN_ROOT_NODE_OUTPUT、无已有依赖时，从 DagId 推导。"""
        from unittest.mock import patch

        from app.services import dataphin as dp
        from app.services.dataphin import DataphinTaskSpec

        dp.reset_caches()
        spec = DataphinTaskSpec(
            name="cdc_schema_ingestion_i012",
            directory="/ingestion/cdc-i012",
            template_name=dp.TPL_SCHEMA_INGESTION,
            schedule_period="HOURLY",
            cron_expression="0 10 * * * ?",
        )
        settings = SimpleNamespace(dataphin_root_node_output="")
        with (
            patch.object(dp, "get_settings", return_value=settings),
            patch.object(
                dp,
                "get_batch_task_info",
                return_value={"dag_id": "d_300002101"},
            ),
            patch.object(
                dp, "_iter_root_candidate_file_ids", return_value=[101]
            ),
        ):
            root = dp._virtual_root_upstream(spec, 101)
        self.assertEqual(root["SourceNodeOutputName"], "virtual_root_node_300002101")
        self.assertEqual(root["SourceNodeId"], "virtual_root_node_300002101")
        self.assertEqual(root["DependStrategy"], "LAST")
        dp.reset_caches()

    def test_hourly_dwd_readiness_submits_configured_cron(self):
        from unittest.mock import patch

        from app.services import dataphin as dp
        from app.services.dataphin import DataphinTaskSpec

        spec = DataphinTaskSpec(
            name="ods_cdc_bigdata__orders_i012_hi",
            directory="/readiness/bigdata",
            template_name=dp.TPL_DWD_READINESS,
            schedule_period="HOURLY",
            cron_expression="0 30 * * * ?",
        )
        with (
            patch.object(dp, "require_template_id", return_value="1"),
            patch.object(
                dp,
                "get_settings",
                return_value=SimpleNamespace(
                    dataphin_project_id=2,
                    dataphin_python_engine="PYTHON3_11",
                ),
            ),
        ):
            cmd = dp._submit_command(spec, 8)
        self.assertEqual(cmd["CronExpression"], "0 30 0 * * ?")
        self.assertEqual(
            cmd["CustomScheduleConfig"],
            {
                "SchedulePeriod": "DAY",
                "Interval": 60,
                "IntervalUnit": "MINUTE",
                "StartTime": "00:30",
                "EndTime": "23:30",
            },
        )
        self.assertEqual(cmd["SchedulePeriod"], spec.schedule_period)


class TestSubmitSchedule(unittest.TestCase):
    def test_private_custom_period_matches_console_response(self):
        from alibabacloud_dataphin_public20230630 import models
        from app.services import dataphin as dp

        # 用户控制台的正确任务响应；内部接口字段名不直接作为 OpenAPI 参数。
        console_config = {
            "scheduleIntervalType": "HOURLY",
            "cronExpression": "0 15 0 * * ?",
            "customIntervalConfigs": [
                {
                    "customIntervalPeriod": "DAY",
                    "customInterval": 60,
                    "customIntervalUnit": "MINUTE",
                    "startTime": "00:15",
                    "endTime": "23:15",
                }
            ],
        }
        command = dp._submit_schedule("HOURLY", "0 15 * * * ?")
        # 真实 SDK 必须保留 DAY；SDK validate() 本身不会校验服务端枚举。
        serialized = models.SubmitBatchTaskRequestSubmitCommand().from_map(command).to_map()
        interval = console_config["customIntervalConfigs"][0]
        self.assertEqual(serialized["SchedulePeriod"], console_config["scheduleIntervalType"])
        self.assertEqual(serialized["CronExpression"], console_config["cronExpression"])
        self.assertEqual(
            serialized["CustomScheduleConfig"],
            {
                "SchedulePeriod": interval["customIntervalPeriod"],
                "Interval": interval["customInterval"],
                "IntervalUnit": interval["customIntervalUnit"],
                "StartTime": interval["startTime"],
                "EndTime": interval["endTime"],
            },
        )
        self.assertNotEqual(
            serialized["SchedulePeriod"], serialized["CustomScheduleConfig"]["SchedulePeriod"]
        )

    def test_hourly_window_matches_dataphin_console(self):
        from app.services import dataphin as dp

        for cron, minute in [
            ("0 0 * * * ?", 0),
            ("0 15 * * * ?", 15),
            ("0 30 * * * ?", 30),
            ("0 59 * * * ?", 59),
            ("0 15 0 * * ?", 15),
            (" 0  15  * * * ? ", 15),
        ]:
            with self.subTest(cron=cron):
                schedule = dp._submit_schedule("HOURLY", cron)
                self.assertEqual(
                    schedule,
                    {
                        "SchedulePeriod": "HOURLY",
                        "CronExpression": f"0 {minute} 0 * * ?",
                        "CustomScheduleConfig": {
                            "SchedulePeriod": "DAY",
                            "Interval": 60,
                            "IntervalUnit": "MINUTE",
                            "StartTime": f"00:{minute:02d}",
                            "EndTime": f"23:{minute:02d}",
                        },
                    },
                )

    def test_unsupported_hourly_cron_is_not_silently_changed(self):
        from app.exceptions import DataphinError
        from app.services import dataphin as dp

        for cron in [
            "",
            "15 * * * *",
            "0 60 * * * ?",
            "0 -1 * * * ?",
            "0 */15 * * * ?",
            "0 15 8-20 * * ?",
            "0 15 8 * * ?",
            "30 15 * * * ?",
            "0 15 * * * ? 2026",
            "0 15 * * * MON-FRI",
        ]:
            with self.subTest(cron=cron):
                with self.assertRaisesRegex(DataphinError, "hourly cron"):
                    dp._submit_schedule("HOURLY", cron)

    def test_daily_cron_is_preserved_without_hourly_window(self):
        from app.services import dataphin as dp

        self.assertEqual(
            dp._submit_schedule("DAILY", "0 30 0 * * ?"),
            {"SchedulePeriod": "DAILY", "CronExpression": "0 30 0 * * ?"},
        )


class TestSubmitOutcome(unittest.TestCase):
    def test_first_publication_without_submit_id(self):
        from unittest.mock import patch

        from app.services import dataphin as dp
        from app.services.dataphin import DataphinTaskResult, DataphinTaskSpec

        spec = DataphinTaskSpec(
            name="cdc_schema_evolve_i012_lute_finance",
            directory="/ingestion/cdc-i012/lute_finance",
            template_name=dp.TPL_SCHEMA_EVOLVE,
            schedule_period="HOURLY",
            cron_expression="0 10 * * * ?",
        )
        with (
            patch.object(dp, "_submit_command", return_value={"FileId": 1}),
            patch.object(dp, "require_template_id", return_value=731),
            patch.object(dp, "_resolved_upstreams", return_value=[]),
            patch.object(dp, "_call", return_value={
                "Success": True, "Code": "OK", "SubmitResult": {"NodeId": "n_1", "SubmitId": None},
            }) as call,
            patch.object(dp, "get_batch_task_info", return_value={
                "node_id": None, "published": False,
            }) as info,
        ):
            out = dp.submit_and_publish(spec, 1)
        call.assert_called_once()
        self.assertEqual(call.call_args.args[0], "submit_batch_task")
        info.assert_called_once_with(1)
        self.assertIsInstance(out, DataphinTaskResult)
        self.assertEqual(out.node_id, "n_1")
        self.assertIsNone(out.submit_id)
        self.assertTrue(out.published)


class TestSpecFromRow(unittest.TestCase):
    def test_hourly_and_day(self):
        from unittest.mock import patch

        hourly = SimpleNamespace(
            schedule_template=dt.SCHEDULE_TEMPLATE_HOURLY,
            task_kind=dt.KIND_STG_LOAD,
            task_name="cdc_stg_load_i012_bigdata",
            directory="/ingestion/cdc-i012/bigdata",
            template_name="cdc_stg_load_template",
            params_json=[{"Key": "src_instance", "Value": "i012"}],
            upstream_json=["cdc_schema_evolve_i012_bigdata"],
            src_instance="i012",
            src_schema="bigdata",
        )
        hi = SimpleNamespace(
            schedule_template=dt.SCHEDULE_TEMPLATE_DWD_READINESS,
            task_kind=dt.KIND_DWD_READINESS,
            task_name="ods_cdc_bigdata__orders_i012_hi",
            directory="/readiness/bigdata",
            template_name="cdc_dwd_readiness_template",
            params_json=[],
            upstream_json=[],
            src_instance="i012",
            src_schema="bigdata",
        )
        day = SimpleNamespace(
            schedule_template=dt.SCHEDULE_TEMPLATE_DWD_READINESS_DAY,
            task_kind=dt.KIND_DWD_READINESS,
            task_name="ods_cdc_bigdata__orders_i012_di",
            directory="/readiness/bigdata",
            template_name="cdc_dwd_readiness_template",
            params_json=[],
            upstream_json=[],
            src_instance="i012",
            src_schema="bigdata",
        )
        with patch.object(
            dt,
            "get_settings",
            return_value=SimpleNamespace(
                dataphin_hourly_cron="0 10 * * * ?",
                dataphin_dwd_readiness_cron="0 30 * * * ?",
                dataphin_dwd_readiness_day_cron="0 15 0 * * ?",
            ),
        ):
            h = dt._spec_from_row(hourly)
            hi_spec = dt._spec_from_row(hi)
            d = dt._spec_from_row(day)
        self.assertEqual(h.schedule_period, "HOURLY")
        self.assertEqual(h.cron_expression, "0 10 * * * ?")
        self.assertEqual(h.python_modules, ["pymysql", "oss2"])
        self.assertEqual(hi_spec.schedule_period, "HOURLY")
        self.assertEqual(hi_spec.cron_expression, "0 30 * * * ?")
        self.assertEqual(d.schedule_period, "DAILY")
        self.assertEqual(d.cron_expression, "0 15 0 * * ?")
        self.assertEqual(d.python_modules, ["pymysql"])


class TestApplyOpsNodes(unittest.TestCase):
    def test_miss_keeps_node_id_and_ops_status(self):
        row = SimpleNamespace(
            task_name="cdc_stg_load_i012_bigdata",
            ops_status=dt.OPS_PUBLISHED,
            node_id="n_keep",
            ops_synced_at=None,
        )
        counts = dt._apply_ops_nodes([row], {})
        self.assertEqual(row.ops_status, dt.OPS_PUBLISHED)
        self.assertEqual(row.node_id, "n_keep")
        self.assertIsNone(row.ops_synced_at)
        self.assertEqual(counts["published"], 1)
        self.assertEqual(counts["unpublished"], 0)

    def test_hit_updates_paused_and_node_id(self):
        row = SimpleNamespace(
            task_name="cdc_stg_load_i012_bigdata",
            ops_status=dt.OPS_PUBLISHED,
            node_id="n_old",
            ops_synced_at=None,
        )
        counts = dt._apply_ops_nodes(
            [row],
            {
                "cdc_stg_load_i012_bigdata": {
                    "node_id": "n_new",
                    "schedule_paused": True,
                }
            },
        )
        self.assertEqual(row.ops_status, dt.OPS_PAUSED)
        self.assertEqual(row.node_id, "n_new")
        self.assertIsNotNone(row.ops_synced_at)
        self.assertEqual(counts["paused"], 1)

    def test_readiness_subset_names_only(self):
        want = dt.dwd_readiness_task_name("i012", "bigdata", "orders", "di")
        other = dt.dwd_readiness_task_name("i012", "bigdata", "users", "di")
        self.assertEqual(want, "ods_cdc_bigdata__orders_i012_di")
        keep = SimpleNamespace(
            task_name=other,
            ops_status=dt.OPS_PUBLISHED,
            node_id="n_other",
            ops_synced_at=None,
        )
        target = SimpleNamespace(
            task_name=want,
            ops_status=dt.OPS_PUBLISHED,
            node_id="n_old",
            ops_synced_at=None,
        )
        rows = [row for row in [keep, target] if row.task_name == want]
        dt._apply_ops_nodes(rows, {})
        self.assertEqual(keep.node_id, "n_other")
        self.assertEqual(keep.ops_status, dt.OPS_PUBLISHED)
        self.assertEqual(target.node_id, "n_old")
        self.assertEqual(target.ops_status, dt.OPS_PUBLISHED)

    def test_unpublished_signal_clears_node_id(self):
        row = SimpleNamespace(
            task_name="cdc_stg_load_i012_bigdata",
            ops_status=dt.OPS_PUBLISHED,
            node_id="n_old",
            submit_id=99,
            ops_synced_at=None,
        )
        counts = dt._apply_ops_nodes(
            [row],
            {"cdc_stg_load_i012_bigdata": {"unpublished": True}},
        )
        self.assertEqual(row.ops_status, dt.OPS_UNPUBLISHED)
        self.assertIsNone(row.node_id)
        self.assertIsNone(row.submit_id)
        self.assertIsNotNone(row.ops_synced_at)
        self.assertEqual(counts["unpublished"], 1)
        self.assertEqual(counts["published"], 0)


class TestLookupOpsNode(unittest.TestCase):
    def test_exact_name_skips_prefix_hits(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        data = {
            "PageResult": {
                "NodeList": [
                    {"Name": "cdc_stg_load_i012_bigdata_extra", "Id": "n_wrong"},
                    {"Name": "cdc_stg_load_i012_bigdata", "Id": "n_ok", "SchedulePaused": False},
                ]
            }
        }
        with (
            patch.object(dp, "get_settings") as gs,
            patch.object(dp, "_console_env", return_value="PROD"),
            patch.object(dp, "_call", return_value=data),
        ):
            gs.return_value = SimpleNamespace(dataphin_tenant_id=1, dataphin_project_id=2)
            hit = dp.lookup_ops_node("cdc_stg_load_i012_bigdata")
        self.assertEqual(hit["node_id"], "n_ok")
        self.assertFalse(hit["schedule_paused"])

    def test_project_prefixed_list_name_is_not_a_hit(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        data = {
            "PageResult": {
                "NodeList": [
                    {"Name": "luteos.cdc_stg_load_i012_bigdata", "Id": "n_pref"},
                ]
            }
        }
        with (
            patch.object(dp, "get_settings") as gs,
            patch.object(dp, "_console_env", return_value="PROD"),
            patch.object(dp, "_call", return_value=data),
        ):
            gs.return_value = SimpleNamespace(dataphin_tenant_id=1, dataphin_project_id=2)
            self.assertIsNone(dp.lookup_ops_node("cdc_stg_load_i012_bigdata"))

    def test_auth_error_raises(self):
        from unittest.mock import patch

        from app.exceptions import DataphinError
        from app.services import dataphin as dp

        with (
            patch.object(dp, "get_settings") as gs,
            patch.object(dp, "_console_env", return_value="PROD"),
            patch.object(dp, "_call", side_effect=DataphinError("permission denied")),
        ):
            gs.return_value = SimpleNamespace(dataphin_tenant_id=1, dataphin_project_id=2)
            with self.assertRaises(DataphinError):
                dp.lookup_ops_node("cdc_stg_load_i012_bigdata")

    def test_published_false_is_unpublished_signal(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        with (
            patch.object(dp, "get_settings") as gs,
            patch.object(dp, "_console_env", return_value="PROD"),
            patch.object(dp, "_call", return_value={"PageResult": {"NodeList": []}}),
            patch.object(
                dp,
                "get_batch_task_info",
                return_value={"published": False, "node_id": None},
            ) as batch,
        ):
            gs.return_value = SimpleNamespace(dataphin_tenant_id=1, dataphin_project_id=2)
            hit = dp.lookup_ops_node("cdc_stg_load_i012_bigdata", file_id=731)
        self.assertEqual(hit, {"unpublished": True})
        batch.assert_called_once_with(731)

    def test_miss_without_published_false_stays_none(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        with (
            patch.object(dp, "get_settings") as gs,
            patch.object(dp, "_console_env", return_value="PROD"),
            patch.object(dp, "_call", return_value={"PageResult": {"NodeList": []}}),
            patch.object(
                dp,
                "get_batch_task_info",
                return_value={"published": True, "node_id": "n1"},
            ),
        ):
            gs.return_value = SimpleNamespace(dataphin_tenant_id=1, dataphin_project_id=2)
            self.assertIsNone(dp.lookup_ops_node("cdc_stg_load_i012_bigdata", file_id=731))
            self.assertIsNone(dp.lookup_ops_node("cdc_stg_load_i012_bigdata"))

    def test_lookup_ops_nodes_omits_miss(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        with patch.object(
            dp,
            "lookup_ops_node",
            side_effect=lambda name, file_id=None: {"node_id": "n1", "schedule_paused": False}
            if name == "cdc_stg_load_i012_bigdata"
            else None,
        ):
            out = dp.lookup_ops_nodes(
                ["cdc_stg_load_i012_bigdata", "cdc_ods_load_i012_bigdata"],
                file_ids={"cdc_stg_load_i012_bigdata": 1},
            )
        self.assertEqual(list(out), ["cdc_stg_load_i012_bigdata"])
        self.assertNotIn("cdc_ods_load_i012_bigdata", out)


class TestSyncReadinessOps(unittest.TestCase):
    def test_tables_dedupes_expected_specs(self):
        specs = dt._readiness_expected_specs(
            SimpleNamespace(),
            "i012",
            "lute_os",
            [("t_price", "hf"), ("t_price", "hf"), ("t_item", "hf")],
        )
        self.assertEqual(
            [s.task_name for s in specs],
            [
                "ods_cdc_lute_os__t_price_i012_hf",
                "ods_cdc_lute_os__t_item_i012_hf",
            ],
        )
        self.assertTrue(all(s.task_kind == dt.KIND_DWD_READINESS for s in specs))

    def test_empty_tables_does_not_hit_dataphin(self):
        from unittest.mock import MagicMock, patch

        db = MagicMock()
        with (
            patch.object(dt, "dataphin_ready", return_value=True),
            patch.object(dt, "_import_expected_tasks") as imp,
        ):
            out = dt.sync_readiness_ops(db, instance="i012", schema="lute_os", tables=[])
        imp.assert_not_called()
        db.scalars.assert_not_called()
        self.assertEqual(out["count"], 0)
        self.assertEqual(out["imported"], 0)
        self.assertEqual(out["missing"], 0)

    def test_imports_manual_tasks_then_refreshes_ops(self):
        from unittest.mock import MagicMock, patch

        db = MagicMock()
        name = dt.dwd_readiness_task_name("i012", "lute_os", "t_price", "hf")
        row = SimpleNamespace(
            task_name=name,
            ops_status=dt.OPS_UNPUBLISHED,
            node_id=None,
            ops_synced_at=None,
        )
        db.scalars.return_value.all.return_value = [row]
        with (
            patch.object(dt, "dataphin_ready", return_value=True),
            patch.object(
                dt,
                "_import_expected_tasks",
                return_value={
                    "imported": 1,
                    "updated": 0,
                    "skipped": 0,
                    "missing": 1,
                    "expected": 2,
                    "items": [],
                },
            ) as imp,
            patch.object(
                dt,
                "_lookup_row_ops",
                return_value={name: {"node_id": "n1", "schedule_paused": False}},
            ),
        ):
            out = dt.sync_readiness_ops(
                db,
                instance="i012",
                schema="lute_os",
                tables=[("t_price", "hf"), ("t_item", "hf")],
            )
        specs = imp.call_args[0][1]
        self.assertEqual(
            [s.task_name for s in specs],
            [
                "ods_cdc_lute_os__t_price_i012_hf",
                "ods_cdc_lute_os__t_item_i012_hf",
            ],
        )
        self.assertEqual(out["imported"], 1)
        self.assertEqual(out["missing"], 1)
        self.assertEqual(out["published"], 1)
        self.assertEqual(out["count"], 1)

    def test_import_only_missing_returns_counts_without_ops_lookup(self):
        from unittest.mock import MagicMock, patch

        db = MagicMock()
        db.scalars.return_value.all.return_value = []
        with (
            patch.object(dt, "dataphin_ready", return_value=True),
            patch.object(
                dt,
                "_import_expected_tasks",
                return_value={
                    "imported": 0,
                    "updated": 0,
                    "skipped": 0,
                    "missing": 2,
                    "expected": 2,
                    "items": [],
                },
            ),
            patch.object(dt, "_lookup_row_ops") as lookup,
        ):
            out = dt.sync_readiness_ops(
                db,
                instance="i012",
                schema="lute_os",
                tables=[("t_price", "hf"), ("t_item", "hf")],
            )
        lookup.assert_not_called()
        self.assertEqual(out["count"], 0)
        self.assertEqual(out["imported"], 0)
        self.assertEqual(out["missing"], 2)

    def test_import_dry_run_reports_file_hit(self):
        from unittest.mock import MagicMock, patch

        spec = dt.expected_dwd_readiness("i012", "lute_os", "t_price", "hf")
        db = MagicMock()
        db.scalars.return_value.all.return_value = []
        with (
            patch.object(dt.dataphin, "list_directory_files", return_value={spec.task_name: 101}),
            patch.object(dt.dataphin, "lookup_published_node", return_value={"node_id": "n1"}),
        ):
            out = dt._import_expected_tasks(db, [spec], dry_run=True)
        self.assertEqual(out["imported"], 1)
        self.assertEqual(out["missing"], 0)
        db.add.assert_not_called()

    def test_sync_catalog_tasks_delegates_import(self):
        from unittest.mock import MagicMock, patch

        db = MagicMock()
        spec = dt.expected_ingestion("i012")
        with (
            patch.object(dt, "dataphin_ready", return_value=True),
            patch.object(dt, "list_expected_tasks", return_value=[spec]) as listed,
            patch.object(
                dt, "_import_expected_tasks", return_value={"imported": 0}
            ) as imp,
        ):
            dt.sync_catalog_tasks(db, instance="i012", schema="lute_os", include_readiness=False)
        listed.assert_called_once()
        self.assertFalse(listed.call_args.kwargs["include_readiness"])
        imp.assert_called_once_with(db, [spec], dry_run=False, enqueue_missing=False)

    def test_sync_catalog_enqueue_missing_requires_templates(self):
        from unittest.mock import MagicMock, patch

        from app.exceptions import DataphinError

        db = MagicMock()
        with (
            patch.object(dt, "dataphin_ready", return_value=True),
            patch.object(dt, "list_expected_tasks", return_value=[]),
            patch.object(
                dt, "require_create_ready", side_effect=DataphinError("no template")
            ) as ready,
        ):
            with self.assertRaises(DataphinError):
                dt.sync_catalog_tasks(db, enqueue_missing=True)
        ready.assert_called_once()


class TestDrain(unittest.TestCase):
    def test_upstream_blocked_skips_until_published(self):
        from unittest.mock import MagicMock, patch

        row = SimpleNamespace(
            id=1,
            task_kind=dt.KIND_ODS_LOAD,
            src_instance="i012",
            src_schema="bigdata",
            src_table=None,
            table_mode=None,
            status=dt.STATUS_PENDING,
            upstream_json=["cdc_schema_evolve_i012_bigdata"],
            updated_at=None,
            file_id=None,
        )
        db = MagicMock()
        db.scalars.return_value.all.return_value = [row]
        with (
            patch.object(dt, "dataphin_create_ready", return_value=True),
            patch.object(dt, "_recover_stale_running", return_value=0),
            patch.object(dt, "_source_disabled_reason", return_value=None),
            patch.object(dt, "_upstream_blocked", return_value=True),
            patch.object(dt.dataphin, "submit_and_publish") as publish,
        ):
            dt.drain_dataphin_tasks(db)
        publish.assert_not_called()


class TestCreateReady(unittest.TestCase):
    def test_missing_and_ready(self):
        from unittest.mock import patch

        from app.services import dataphin as dp

        empty = SimpleNamespace(
            dataphin_enabled=True,
            dataphin_access_key_id="ak",
            dataphin_access_key_secret="sk",
            dataphin_tenant_id=1,
            dataphin_project_id=2,
            dataphin_tpl_schema_ingestion_id="",
            dataphin_tpl_schema_evolve_id="1",
            dataphin_tpl_stg_load_id="1",
            dataphin_tpl_ods_load_id="1",
            dataphin_tpl_dwd_load_id="1",
            dataphin_tpl_dwd_readiness_id="1",
        )
        with patch.object(dp, "get_settings", return_value=empty):
            self.assertTrue(dp.dataphin_ready())
            self.assertEqual(
                dp.missing_template_ids(), ["DATAPHIN_TPL_SCHEMA_INGESTION_ID"]
            )
            self.assertFalse(dp.dataphin_create_ready())
        full = SimpleNamespace(
            **{
                **empty.__dict__,
                "dataphin_tpl_schema_ingestion_id": "9",
            }
        )
        with patch.object(dp, "get_settings", return_value=full):
            self.assertTrue(dp.dataphin_create_ready())
            self.assertEqual(dp.missing_template_ids(), [])


class TestSourceDisabled(unittest.TestCase):
    def test_pipeline_schema_disabled(self):
        from unittest.mock import MagicMock

        row = SimpleNamespace(
            task_kind=dt.KIND_STG_LOAD,
            src_instance="i012",
            src_schema="bigdata",
            src_table=None,
            table_mode=None,
        )
        db = MagicMock()
        db.scalar.return_value = SimpleNamespace(enabled=0, deleted_at=None)
        self.assertEqual(dt._source_disabled_reason(db, row), "schema_disabled")

    def test_pipeline_schema_enabled(self):
        from unittest.mock import MagicMock

        row = SimpleNamespace(
            task_kind=dt.KIND_STG_LOAD,
            src_instance="i012",
            src_schema="bigdata",
            src_table=None,
            table_mode=None,
        )
        db = MagicMock()
        db.scalar.return_value = SimpleNamespace(enabled=1, deleted_at=None)
        self.assertIsNone(dt._source_disabled_reason(db, row))

    def test_dwd_disabled(self):
        from unittest.mock import MagicMock

        row = SimpleNamespace(
            task_kind=dt.KIND_DWD_READINESS,
            src_instance="i012",
            src_schema="bigdata",
            src_table="orders",
            table_mode="di",
        )
        db = MagicMock()
        db.scalar.return_value = SimpleNamespace(enabled=0, deleted_at=None)
        self.assertEqual(dt._source_disabled_reason(db, row), "dwd_table_disabled")

    def test_ingestion_needs_enabled_schema(self):
        from unittest.mock import MagicMock

        row = SimpleNamespace(
            task_kind=dt.KIND_SCHEMA_INGESTION,
            src_instance="i012",
            src_schema=None,
        )
        db = MagicMock()
        db.scalars.return_value.first.return_value = None
        self.assertEqual(dt._source_disabled_reason(db, row), "schema_disabled")
        db.scalars.return_value.first.return_value = object()
        self.assertIsNone(dt._source_disabled_reason(db, row))

    def test_retry_disabled_conflict(self):
        from unittest.mock import MagicMock, patch

        row = SimpleNamespace(
            id=1,
            status=dt.STATUS_FAILED,
            task_name="cdc_stg_load_i012_bigdata",
        )
        db = MagicMock()
        with (
            patch.object(dt, "_task_row", return_value=row),
            patch.object(dt, "_source_disabled_reason", return_value="schema_disabled"),
        ):
            with self.assertRaises(dt.ConflictError):
                dt.retry_task(db, 1)


class TestUpstreamBlocked(unittest.TestCase):
    def test_cancelled_blocks(self):
        from unittest.mock import MagicMock

        row = SimpleNamespace(upstream_json=["cdc_schema_evolve_i012_bigdata"])
        db = MagicMock()
        db.scalars.return_value.first.return_value = object()
        self.assertTrue(dt._upstream_blocked(db, row))
        empty = SimpleNamespace(upstream_json=[])
        self.assertFalse(dt._upstream_blocked(db, empty))

    def test_load_queue_requires_ingestion_and_dwd_does_not_require_ods(self):
        from sqlalchemy import create_engine
        from sqlalchemy.orm import Session

        engine = create_engine("sqlite:///:memory:")
        dt.CdcDataphinTask.__table__.create(engine)
        try:
            with Session(engine) as db:
                ingest = dt.expected_ingestion("i012")
                rows = [dt.CdcDataphinTask(
                    task_name=ingest.task_name,
                    task_kind=ingest.task_kind,
                    src_instance=ingest.instance,
                    src_schema=ingest.schema,
                    directory=ingest.directory,
                    template_name=ingest.template_name,
                    schedule_template=ingest.schedule_template,
                    upstream_json=list(ingest.upstreams),
                    status=dt.STATUS_SUCCEEDED,
                    created_at=dt.now_utc_naive(),
                    updated_at=dt.now_utc_naive(),
                )]
                for spec in dt.expected_schema_chain("i012", "bigdata"):
                    rows.append(dt.CdcDataphinTask(
                        task_name=spec.task_name,
                        task_kind=spec.task_kind,
                        src_instance=spec.instance,
                        src_schema=spec.schema,
                        directory=spec.directory,
                        template_name=spec.template_name,
                        schedule_template=spec.schedule_template,
                        upstream_json=list(spec.upstreams),
                        status=dt.STATUS_SUCCEEDED,
                        created_at=dt.now_utc_naive(),
                        updated_at=dt.now_utc_naive(),
                    ))
                db.add_all(rows)
                db.flush()
                ingest_row, ods, dwd_row = rows
                for ods_status in (
                    dt.STATUS_PENDING, dt.STATUS_RUNNING, dt.STATUS_FAILED, dt.STATUS_CANCELLED,
                ):
                    with self.subTest(ods_status=ods_status):
                        ods.status = ods_status
                        ingest_row.status = dt.STATUS_SUCCEEDED
                        dwd_row.status = dt.STATUS_PENDING
                        self.assertFalse(dt._upstream_blocked(db, dwd_row))
                        self.assertFalse(dt._upstream_blocked(db, ods))
                        for ingest_status in (
                            dt.STATUS_PENDING, dt.STATUS_RUNNING, dt.STATUS_FAILED,
                            dt.STATUS_CANCELLED,
                        ):
                            with self.subTest(ingest_status=ingest_status):
                                ingest_row.status = ingest_status
                                self.assertTrue(dt._upstream_blocked(db, ods))
                                self.assertTrue(dt._upstream_blocked(db, dwd_row))
                db.commit()
                db.expire(dwd_row)
                self.assertEqual(dwd_row.upstream_json, ["cdc_schema_ingestion_i012"])
        finally:
            engine.dispose()


class TestEnsureTaskFileReuse(unittest.TestCase):
    """创建任务前先探查：命中即复用 FileId，不重复 CreateBatchTask。"""

    def setUp(self):
        from app.services import dataphin as dp

        self.dp = dp
        self.spec = dp.DataphinTaskSpec(
            name="cdc_ods_load_i012_bigdata",
            directory="/ingestion/cdc-i012/bigdata",
            template_name=dp.TPL_ODS_LOAD,
            schedule_period="HOURLY",
            cron_expression="0 10 * * * ?",
        )

    def test_reuse_file_in_directory_skips_create(self):
        from unittest.mock import patch

        dp = self.dp
        with (
            patch.object(dp, "ensure_directory") as ensure_dir,
            patch.object(
                dp, "list_directory_files", return_value={self.spec.name: 77}
            ) as listed,
            patch.object(dp, "_call") as call,
        ):
            self.assertEqual(dp.ensure_task_file(self.spec), 77)
        ensure_dir.assert_called_once_with(self.spec.directory)
        listed.assert_called_once_with(self.spec.directory)
        call.assert_not_called()

    def test_reuse_file_in_parent_directory_skips_create(self):
        from unittest.mock import patch

        dp = self.dp
        with (
            patch.object(dp, "ensure_directory"),
            patch.object(
                dp,
                "list_directory_files",
                side_effect=[{}, {self.spec.name: 91}],
            ),
            patch.object(dp, "_call") as call,
        ):
            self.assertEqual(dp.ensure_task_file(self.spec), 91)
        call.assert_not_called()

    def test_reuse_recorded_file_id_when_not_listed(self):
        from unittest.mock import patch

        dp = self.dp
        with (
            patch.object(dp, "ensure_directory"),
            patch.object(dp, "list_directory_files", return_value={}),
            patch.object(
                dp, "get_batch_task_info", return_value={"name": self.spec.name}
            ) as info,
            patch.object(dp, "_call") as call,
        ):
            self.assertEqual(dp.ensure_task_file(self.spec, 731), 731)
        info.assert_called_once_with(731)
        call.assert_not_called()

    def test_recorded_file_id_name_mismatch_creates_new(self):
        from unittest.mock import patch

        dp = self.dp
        with (
            patch.object(dp, "ensure_directory"),
            patch.object(
                dp, "list_directory_files", return_value={self.spec.name: 55}
            ),
            patch.object(
                dp, "get_batch_task_info", return_value={"name": "other_task"}
            ),
            patch.object(dp, "_call") as call,
        ):
            self.assertEqual(dp.ensure_task_file(self.spec, 731), 55)
        call.assert_not_called()

    def test_create_when_probe_misses(self):
        from unittest.mock import patch

        dp = self.dp
        with (
            patch.object(dp, "ensure_directory"),
            patch.object(
                dp,
                "list_directory_files",
                side_effect=[{}, {}, {self.spec.name: 404}],
            ),
            patch.object(
                dp, "_call", return_value={"CreateResult": {"FileId": 404}}
            ) as call,
        ):
            self.assertEqual(dp.ensure_task_file(self.spec), 404)
        self.assertEqual(call.call_args[0][0], "create_batch_task")

    def test_exists_error_falls_back_to_probe(self):
        from unittest.mock import patch

        from app.exceptions import DataphinError

        dp = self.dp
        planned = [{}, {}, {self.spec.name: 606}]
        with (
            patch.object(dp, "ensure_directory"),
            patch.object(dp, "list_directory_files", side_effect=planned),
            patch.object(
                dp, "_call", side_effect=DataphinError("task already exists")
            ),
        ):
            self.assertEqual(dp.ensure_task_file(self.spec), 606)

    def test_create_result_not_listed_raises(self):
        from unittest.mock import patch

        from app.exceptions import DataphinError

        dp = self.dp
        with (
            patch.object(dp, "ensure_directory"),
            patch.object(dp, "list_directory_files", return_value={}),
            patch.object(dp, "_call", return_value={"CreateResult": {"FileId": 404}}),
        ):
            with self.assertRaises(DataphinError):
                dp.ensure_task_file(self.spec)


class TestExpectedFilters(unittest.TestCase):
    def test_only_enabled_schema_and_dwd_expected(self):
        from unittest.mock import MagicMock

        db = MagicMock()
        db.scalars.return_value.all.return_value = []
        dt.list_expected_tasks(db)
        stmts = [str(call.args[0]) for call in db.scalars.call_args_list]
        self.assertEqual(len(stmts), 2)
        for stmt in stmts:
            self.assertIn("enabled", stmt)


class TestImportReuse(unittest.TestCase):
    """同步导入复用：Dataphin 已有同名文件时写回 FileId，不重新创建。"""

    def _db(self, rows):
        from unittest.mock import MagicMock

        db = MagicMock()
        db.scalars.return_value.all.return_value = rows
        db.scalars.return_value.first.return_value = rows[0] if rows else None
        return db

    def _row(self, spec, status, **kw):
        values = {
            "id": 1,
            "task_name": spec.task_name,
            "task_kind": spec.task_kind,
            "src_instance": spec.instance,
            "src_schema": spec.schema,
            "src_table": spec.table,
            "table_mode": spec.mode,
            "directory": spec.directory,
            "template_name": spec.template_name,
            "schedule_template": spec.schedule_template,
            "params_json": None,
            "upstream_json": None,
            "file_id": None,
            "node_id": None,
            "submit_id": None,
            "ops_status": None,
            "ops_synced_at": None,
            "error_message": None,
            "operator": "",
            "created_at": None,
            "updated_at": None,
            "finished_at": None,
            "status": status,
        }
        values.update(kw)
        return SimpleNamespace(**values)

    def test_pending_row_with_existing_file_stays_queued(self):
        """队列仍 pending：本队列拥有创建流程，同步不覆盖状态，也不写回 file_id。"""
        from unittest.mock import patch

        spec = dt.expected_ingestion("i012")
        row = self._row(spec, dt.STATUS_PENDING)
        db = self._db([row])
        with (
            patch.object(dt.dataphin, "list_directory_files") as listed,
            patch.object(dt.dataphin, "lookup_published_node") as lookup,
            patch.object(dt, "current_operator", return_value="tester"),
        ):
            out = dt._import_expected_tasks(db, [spec])
        self.assertEqual(out["already_queued"], 1)
        self.assertEqual(out["imported"], 0)
        self.assertEqual(out["updated"], 0)
        self.assertEqual(out["enqueued"], 0)
        self.assertEqual(row.status, dt.STATUS_PENDING)
        self.assertIsNone(row.file_id)
        listed.assert_not_called()
        lookup.assert_not_called()

    def test_pending_row_with_node_id_keeps_status(self):
        """pending 行上轮遗留 NodeId（复位时保留）不得被同步覆盖成 succeeded。"""
        from unittest.mock import patch

        spec = dt.expected_ingestion("i012")
        row = self._row(spec, dt.STATUS_PENDING, file_id=731, node_id="n_old")
        db = self._db([row])
        with (
            patch.object(dt.dataphin, "list_directory_files") as listed,
            patch.object(dt.dataphin, "lookup_published_node") as lookup,
            patch.object(dt, "current_operator", return_value="tester"),
        ):
            out = dt._import_expected_tasks(db, [spec])
        self.assertEqual(out["already_queued"], 1)
        self.assertEqual(out["imported"], 0)
        self.assertEqual(out["updated"], 0)
        self.assertEqual(row.status, dt.STATUS_PENDING)
        self.assertEqual(row.node_id, "n_old")
        listed.assert_not_called()
        lookup.assert_not_called()

    def test_pending_row_reenqueued_when_enqueue_missing(self):
        """enqueue_missing 不打扰 pending 行：仍由 drain 创建，不重复入队。"""
        from unittest.mock import MagicMock, patch

        spec = dt.expected_ingestion("i012")
        row = self._row(spec, dt.STATUS_PENDING)
        db = MagicMock()
        db.scalars.return_value.all.return_value = [row]
        db.scalars.return_value.first.return_value = row
        with (
            patch.object(dt.dataphin, "list_directory_files") as listed,
            patch.object(dt.dataphin, "lookup_published_node") as lookup,
            patch.object(dt, "_enqueue") as enqueue,
            patch.object(dt, "current_operator", return_value="tester"),
        ):
            out = dt._import_expected_tasks(db, [spec], enqueue_missing=True)
        self.assertEqual(out["already_queued"], 1)
        self.assertEqual(out["enqueued"], 0)
        enqueue.assert_not_called()
        listed.assert_not_called()
        lookup.assert_not_called()

    def test_failed_row_with_existing_file_is_imported(self):
        from unittest.mock import patch

        spec = dt.expected_ingestion("i012")
        row = self._row(spec, dt.STATUS_FAILED)
        db = self._db([row])
        with (
            patch.object(
                dt.dataphin, "list_directory_files", return_value={spec.task_name: 55}
            ),
            patch.object(dt.dataphin, "lookup_published_node", return_value=None),
            patch.object(dt, "current_operator", return_value="tester"),
        ):
            out = dt._import_expected_tasks(db, [spec])
        self.assertEqual(out["updated"], 1)
        self.assertEqual(out["already_queued"], 0)
        self.assertEqual(row.status, dt.STATUS_SUCCEEDED)
        self.assertEqual(row.file_id, 55)

    def test_cancelled_row_reenqueued_when_enqueue_missing(self):
        from unittest.mock import patch

        spec = dt.expected_ingestion("i012")
        row = self._row(spec, dt.STATUS_CANCELLED)
        db = self._db([row])
        with (
            patch.object(dt.dataphin, "list_directory_files", return_value={}),
            patch.object(dt.dataphin, "lookup_published_node", return_value=None),
            patch.object(dt, "current_operator", return_value="tester"),
        ):
            out = dt._import_expected_tasks(db, [spec], enqueue_missing=True)
        self.assertEqual(out["enqueued"], 1)
        self.assertEqual(out["skipped_cancelled"], 0)
        self.assertEqual(row.status, dt.STATUS_PENDING)

    def test_succeeded_but_unpublished_row_is_reenqueued(self):
        from unittest.mock import MagicMock, patch

        spec = dt.expected_ingestion("i012")
        row = self._row(spec, dt.STATUS_SUCCEEDED, ops_status=dt.OPS_UNPUBLISHED)
        db = MagicMock()
        with (
            patch.object(dt, "_get_by_name", return_value=row),
            patch.object(dt, "current_operator", return_value="tester"),
        ):
            out = dt._enqueue(
                db,
                task_name=spec.task_name,
                task_kind=spec.task_kind,
                instance=spec.instance,
                schema=spec.schema,
                directory=spec.directory,
                template_name=spec.template_name,
                schedule_template=spec.schedule_template,
                params=list(spec.params),
                upstreams=list(spec.upstreams),
            )
        self.assertIs(out, row)
        self.assertEqual(row.status, dt.STATUS_PENDING)

    def test_succeeded_published_row_is_not_reenqueued(self):
        from unittest.mock import MagicMock, patch

        spec = dt.expected_ingestion("i012")
        row = self._row(
            spec,
            dt.STATUS_SUCCEEDED,
            ops_status=dt.OPS_PUBLISHED,
            node_id="n_1",
        )
        db = MagicMock()
        with (
            patch.object(dt, "_get_by_name", return_value=row),
            patch.object(dt, "current_operator", return_value="tester"),
        ):
            out = dt._enqueue(
                db,
                task_name=spec.task_name,
                task_kind=spec.task_kind,
                instance=spec.instance,
                schema=spec.schema,
                directory=spec.directory,
                template_name=spec.template_name,
                schedule_template=spec.schedule_template,
                params=list(spec.params),
                upstreams=list(spec.upstreams),
            )
        self.assertIsNone(out)
        self.assertEqual(row.status, dt.STATUS_SUCCEEDED)


class TestRecreateReset(unittest.TestCase):
    """复位为待创建时清掉上次生产的待发布/运维态，保留 FileId 与 NodeId。"""

    def _row(self, **kw):
        values = {
            "id": 7,
            "task_name": "cdc_ods_load_i012_bigdata",
            "task_kind": dt.KIND_ODS_LOAD,
            "src_instance": "i012",
            "src_schema": "bigdata",
            "src_table": None,
            "table_mode": None,
            "directory": "/ingestion/cdc-i012/bigdata",
            "template_name": dt.TPL_ODS_LOAD,
            "schedule_template": "Mysql-CDC-小时调度",
            "params_json": None,
            "upstream_json": None,
            "file_id": 731,
            "node_id": "n_old",
            "submit_id": 88,
            "ops_status": dt.OPS_PUBLISHED,
            "ops_synced_at": None,
            "error_message": "boom",
            "operator": "",
            "created_at": None,
            "updated_at": None,
            "finished_at": None,
            "status": dt.STATUS_FAILED,
        }
        values.update(kw)
        return SimpleNamespace(**values)

    def _enqueue(self, row, **kw):
        from unittest.mock import MagicMock, patch

        db = MagicMock()
        with (
            patch.object(dt, "_get_by_name", return_value=row),
            patch.object(dt, "current_operator", return_value="tester"),
        ):
            out = dt._enqueue(
                db,
                task_name=row.task_name,
                task_kind=row.task_kind,
                instance=row.src_instance,
                schema=row.src_schema,
                directory=row.directory,
                template_name=row.template_name,
                schedule_template=row.schedule_template,
                params=[],
                upstreams=[],
                table=row.src_table,
                mode=row.table_mode,
                **kw,
            )
        return out

    def test_reenqueue_clears_publish_and_ops_state(self):
        row = self._row()
        self.assertIs(self._enqueue(row), row)
        self.assertEqual(row.status, dt.STATUS_PENDING)
        self.assertIsNone(row.submit_id)
        self.assertIsNone(row.ops_status)
        self.assertIsNone(row.ops_synced_at)
        self.assertIsNone(row.error_message)
        self.assertIsNone(row.finished_at)
        self.assertEqual(row.operator, "tester")
        self.assertEqual(row.file_id, 731)
        self.assertEqual(row.node_id, "n_old")
        self.assertTrue(dt._published_in_prod(row))
        self.assertTrue(dt._should_offline(row))

    def test_retry_clears_publish_and_ops_state(self):
        from unittest.mock import MagicMock, patch

        row = self._row()
        db = MagicMock()
        with (
            patch.object(dt, "_task_row", return_value=row),
            patch.object(dt, "_source_disabled_reason", return_value=None),
            patch.object(dt, "require_create_ready"),
            patch.object(dt, "current_operator", return_value="tester"),
        ):
            self.assertIs(dt.retry_task(db, 1), row)
        self.assertEqual(row.status, dt.STATUS_PENDING)
        self.assertIsNone(row.submit_id)
        self.assertIsNone(row.ops_status)
        self.assertIsNone(row.error_message)
        self.assertEqual(row.node_id, "n_old")
        self.assertEqual(row.file_id, 731)


class TestDrainReuse(unittest.TestCase):
    def test_drain_passes_recorded_file_id_to_probe(self):
        from unittest.mock import MagicMock, patch

        row = SimpleNamespace(
            id=1,
            task_name="cdc_ods_load_i012_bigdata",
            task_kind=dt.KIND_ODS_LOAD,
            src_instance="i012",
            src_schema="bigdata",
            src_table=None,
            table_mode=None,
            directory="/ingestion/cdc-i012/bigdata",
            template_name=dt.TPL_ODS_LOAD,
            schedule_template="Mysql-CDC-小时调度",
            params_json=None,
            upstream_json=None,
            status=dt.STATUS_PENDING,
            file_id=731,
            node_id=None,
            submit_id=None,
            ops_status=None,
            ops_synced_at=None,
            error_message=None,
            operator="",
            created_at=None,
            updated_at=None,
            finished_at=None,
        )
        db = MagicMock()
        db.scalars.return_value.all.return_value = [row]
        with (
            patch.object(dt, "dataphin_create_ready", return_value=True),
            patch.object(dt, "_recover_stale_running", return_value=0),
            patch.object(dt, "_source_disabled_reason", return_value=None),
            patch.object(dt, "_upstream_blocked", return_value=False),
            patch.object(dt.dataphin, "ensure_task_file", return_value=731) as ensure,
            patch.object(
                dt.dataphin,
                "submit_and_publish",
                return_value=SimpleNamespace(
                    file_id=731, node_id="n_1", submit_id=9, published=True
                ),
            ) as publish,
        ):
            self.assertEqual(dt.drain_dataphin_tasks(db), 1)
        ensure.assert_called_once()
        self.assertEqual(ensure.call_args[0][1], 731)
        publish.assert_called_once()

    def test_stale_recovery_not_counted_as_published(self):
        """残留 running 恢复为 failed 只记日志，不计入返回值。"""
        from unittest.mock import MagicMock, patch

        db = MagicMock()
        db.scalars.return_value.all.return_value = []
        with (
            patch.object(dt, "dataphin_create_ready", return_value=True),
            patch.object(dt, "_recover_stale_running", return_value=3),
        ):
            self.assertEqual(dt.drain_dataphin_tasks(db), 0)


if __name__ == "__main__":
    unittest.main()


def test_chain_preserves_ingestion_to_loads_dag_without_authority_switch():
    chain = dt.expected_schema_chain("i1", "db")
    assert [row.upstreams for row in chain] == [
        ("cdc_schema_ingestion_i1",),
        ("cdc_schema_ingestion_i1",),
    ]
    assert [row.task_kind for row in chain] == [dt.KIND_ODS_LOAD, dt.KIND_DWD_LOAD]
    for row in [dt.expected_ingestion("i1"), *chain]:
        assert "schema_metadata_store" not in {p["Key"] for p in row.params}
    assert "schema_metadata_store" not in type(dt.get_settings()).model_fields
