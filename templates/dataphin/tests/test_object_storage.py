"""Standalone template storage tests; SDK tests use Stubber, never live AWS."""

import importlib.util
import io
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

try:
    from botocore.exceptions import ClientError
    from botocore.response import StreamingBody
    from botocore.stub import Stubber
except ImportError:
    Stubber = None


def _load(name):
    path = Path(__file__).resolve().parents[1] / name / f"{name}_template.py"
    spec = importlib.util.spec_from_file_location(f"storage_test_{name}", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


ingestion = _load("cdc_schema_ingestion")
ods = _load("cdc_ods_load")
ENDPOINT = "https://s3.us-east-2.amazonaws.com"
BUCKET = "cdc-test-bucket"


def _config(module, endpoint=ENDPOINT):
    values = dict(
        instance_name="i012", bizdate="20261112", bizhour="09",
        sr_host="starrocks.example", oss_bucket=BUCKET,
        oss_ak="test-key", oss_sk="test-secret",
    )
    if module is ingestion:
        values.pop("sr_host")
        values.update(
            oss_endpoint=endpoint,
            schema_topic="cdc.i012",
            mysql_host="mysql.example",
            mysql_user="test",
        )
    else:
        values.update(
            src_schema="lute_os", src_tables=["t1"],
            oss_s3_endpoint=endpoint, topic_prefix="cdc.i012.lute_os",
            mysql_host="mysql.example",
        )
    return module.EnvConfig(**values)


class StorageSettingsTest(unittest.TestCase):
    def test_endpoint_auto_detection_and_region(self):
        cases = [
            ("oss-cn-hangzhou-internal.aliyuncs.com", "oss", ""),
            ("s3.amazonaws.com", "s3", "us-east-1"),
            (ENDPOINT, "s3", "us-east-2"),
            ("https://s3-us-west-2.amazonaws.com/", "s3", "us-west-2"),
            ("s3.dualstack.eu-west-1.amazonaws.com", "s3", "eu-west-1"),
            ("s3.cn-north-1.amazonaws.com.cn", "s3", "cn-north-1"),
            ("http://localhost:9000", "oss", ""),
        ]
        for module in (ingestion, ods):
            for endpoint, backend, region in cases:
                with self.subTest(module=module.__name__, endpoint=endpoint):
                    self.assertEqual(module._storage_settings("auto", endpoint, ""), (backend, region))

    def test_custom_s3_requires_explicit_region(self):
        for module in (ingestion, ods):
            with self.assertRaisesRegex(ValueError, "s3_region required"):
                module._storage_settings("s3", "http://localhost:9000", "")
            self.assertEqual(
                module._storage_settings("S3", "http://localhost:9000", "us-east-1"),
                ("s3", "us-east-1"),
            )

    def test_invalid_config_fails_early(self):
        for module in (ingestion, ods):
            for backend, endpoint, region in [
                ("invalid", ENDPOINT, ""),
                ("s3", "ftp://host", "us-east-1"),
                ("s3", "https://host/bucket", "us-east-1"),
                ("s3", "https://user:secret@host", "us-east-1"),
                ("s3", ENDPOINT, 'us-east-1"'),
            ]:
                with self.subTest(module=module.__name__, endpoint=endpoint):
                    with self.assertRaises(ValueError):
                        module._storage_settings(backend, endpoint, region)

    def test_from_env_resolves_new_parameters_and_legacy_credentials(self):
        env = dict(
            SRC_INSTANCE="i012", SRC_SCHEMA="lute_os", BIZDATE="20261112", BIZHOUR="09",
            SR_HOST="sr.example", SR_USER="test", SR_DB="ingestion_cdc",
            MYSQL_HOST="mysql.example", MYSQL_USER="test",
            OSS_BUCKET=BUCKET, OSS_ENDPOINT="http://localhost:9000",
            OSS_S3_ENDPOINT="http://localhost:9000", OSS_AK="test-key", OSS_SK="test-secret",
            STORAGE_TYPE="s3", S3_REGION="us-east-1",
        )
        for module in (ingestion, ods):
            with patch.dict(module.os.environ, env, clear=True), \
                    patch.object(ods, "load_enabled_src_tables", return_value=[]):
                cfg = module.EnvConfig.from_env()
            self.assertEqual((cfg.storage_backend, cfg.s3_region), ("s3", "us-east-1"))
            self.assertEqual(cfg.oss_ak, "test-key")
            del env["S3_REGION"]
            env["AWS_DEFAULT_REGION"] = "us-west-2"
            with patch.dict(module.os.environ, env, clear=True), \
                    patch.object(ods, "load_enabled_src_tables", return_value=[]):
                self.assertEqual(module.EnvConfig.from_env().s3_region, "us-west-2")
            env["S3_REGION"] = "us-east-1"

    def test_missing_boto3_is_actionable(self):
        for module in (ingestion, ods):
            with patch.dict(sys.modules, {"boto3": None}):
                with self.assertRaisesRegex(RuntimeError, "pip install boto3"):
                    module._make_s3_client(ENDPOINT, "us-east-2", "key", "secret")

    def test_oss_json_reader_retains_oss_sdk(self):
        cfg = _config(ingestion, "https://oss-cn-hangzhou.aliyuncs.com")
        sdk = MagicMock()
        sdk.ObjectIterator.return_value = [
            SimpleNamespace(key="a.json"), SimpleNamespace(key="a.json"),
            SimpleNamespace(key="b.txt"),
        ]
        sdk.Bucket.return_value.get_object.return_value.read.return_value = b'{"ddl": "test"}'
        with patch.object(ingestion, "oss2", sdk), \
                patch.object(ingestion, "_make_s3_client") as s3:
            reader = ingestion.SchemaChangeOssReader(cfg)
            self.assertEqual(reader.list_json_keys([cfg.biz_hour_key]), ["a.json"])
            self.assertEqual(reader.read_json("a.json"), {"ddl": "test"})
            reader.close()
        s3.assert_not_called()
        sdk.Auth.assert_called_once_with("test-key", "test-secret")

    def test_oss_listing_retains_sdk_but_files_paths_use_s3(self):
        cfg = _config(ods, "https://oss-cn-hangzhou.aliyuncs.com")
        cfg.s3_region = "cn-hangzhou"
        prefix = cfg.parquet_prefix("t1")
        sdk = MagicMock()
        sdk.ObjectIterator.return_value = [
            SimpleNamespace(key=prefix + "a.parquet", size=42),
            SimpleNamespace(key=prefix + "nested/b.parquet", size=20),
        ]
        with patch.object(ods, "_oss_bucket", return_value=(sdk, MagicMock())), \
                patch.object(ods, "_make_s3_client") as s3:
            objects = ods.list_hour_parquet_objects(cfg, "t1")
        s3.assert_not_called()
        self.assertEqual(objects[0].uri, f"s3://{BUCKET}/{prefix}a.parquet")
        self.assertEqual(len(objects), 1)
        self.assertTrue(cfg.parquet_path("t1").startswith("s3://"))
        props = ods._files_cred_props(cfg)
        self.assertIn('"aws.s3.endpoint" = "oss-cn-hangzhou.aliyuncs.com"', props)
        self.assertIn('"aws.s3.region" = "cn-hangzhou"', props)

    def test_oss_files_use_verified_guangzhou_properties(self):
        cfg = _config(ods, "https://oss-cn-guangzhou.aliyuncs.com/")
        cfg.s3_region = "cn-guangzhou"
        cfg.oss_bucket = "lute-bigdata-test"
        sql = ods._files_table_sql(cfg, cfg.parquet_path("t1"))
        for fragment in [
            '"path" = "s3://lute-bigdata-test/',
            '"format" = "parquet"',
            '"aws.s3.endpoint" = "oss-cn-guangzhou.aliyuncs.com"',
            '"aws.s3.region" = "cn-guangzhou"',
            '"aws.s3.enable_path_style_access" = "false"',
            '"aws.s3.enable_ssl" = "true"',
            '"aws.s3.use_aws_sdk_default_behavior" = "false"',
            '"aws.s3.use_instance_profile" = "false"',
            '"aws.s3.access_key" = "test-key"',
            '"aws.s3.secret_key" = "test-secret"',
        ]:
            self.assertIn(fragment, sql)
        self.assertNotIn("oss://", sql)
        self.assertEqual(sql.count("FILES("), 1)
        logged = ods._sql_for_log(sql)
        self.assertNotIn("test-key", logged)
        self.assertNotIn("test-secret", logged)

    def test_oss_files_region_uses_configuration_without_endpoint_inference(self):
        for endpoint, region, ssl in [
            ("oss-cn-guangzhou.aliyuncs.com", "cn-guangzhou", "true"),
            ("https://oss-cn-guangzhou-internal.aliyuncs.com", "cn-guangzhou", "true"),
            ("http://oss-cn-shenzhen-internal.aliyuncs.com/", "cn-shenzhen", "false"),
            ("oss-ap-southeast-1.aliyuncs.com", "ap-southeast-1", "true"),
        ]:
            with self.subTest(endpoint=endpoint):
                cfg = _config(ods, endpoint)
                cfg.s3_region = region
                props = ods._files_cred_props(cfg)
                self.assertIn(f'"aws.s3.region" = "{region}"', props)
                self.assertIn(f'"aws.s3.enable_ssl" = "{ssl}"', props)
                self.assertIn('"aws.s3.enable_path_style_access" = "false"', props)

    def test_oss_files_endpoint_does_not_override_configured_region(self):
        cfg = _config(ods, "oss-cn-guangzhou.aliyuncs.com")
        cfg.s3_region = "cn-shenzhen"
        props = ods._files_cred_props(cfg)
        self.assertIn('"aws.s3.region" = "cn-shenzhen"', props)
        self.assertNotIn('"aws.s3.region" = "cn-guangzhou"', props)

    def test_all_oss_files_endpoints_require_configured_region(self):
        for endpoint in [
            "oss-cn-guangzhou.aliyuncs.com",
            "https://oss-cn-guangzhou-internal.aliyuncs.com",
            "https://oss.example",
        ]:
            with self.subTest(endpoint=endpoint):
                cfg = _config(ods, endpoint)
                with self.assertRaisesRegex(ValueError, "s3_region required.*OSS"):
                    ods._files_cred_props(cfg)
                cfg.s3_region = "cn-guangzhou"
                self.assertIn('"aws.s3.region" = "cn-guangzhou"', ods._files_cred_props(cfg))
                cfg.s3_region = 'cn-guangzhou"'
                with self.assertRaisesRegex(ValueError, "illegal s3_region"):
                    ods._files_cred_props(cfg)

    def test_oss_region_from_env_keeps_existing_configuration_fallbacks(self):
        env = dict(
            SRC_INSTANCE="i012", SRC_SCHEMA="lute_os", BIZDATE="20261112", BIZHOUR="09",
            SR_HOST="sr.example", SR_USER="test", SR_DB="ingestion_cdc",
            MYSQL_HOST="mysql.example", MYSQL_USER="test",
            OSS_BUCKET=BUCKET, OSS_S3_ENDPOINT="oss-cn-guangzhou.aliyuncs.com",
            OSS_AK="test-key", OSS_SK="test-secret", STORAGE_TYPE="oss",
        )
        for overrides, expected in [
            ({"S3_REGION": "cn-guangzhou", "AWS_REGION": "us-east-1"}, "cn-guangzhou"),
            ({"AWS_REGION": "cn-shenzhen"}, "cn-shenzhen"),
            ({"AWS_DEFAULT_REGION": "cn-hangzhou"}, "cn-hangzhou"),
        ]:
            with self.subTest(overrides=overrides), \
                    patch.dict(ods.os.environ, {**env, **overrides}, clear=True), \
                    patch.object(ods, "load_enabled_src_tables", return_value=[]):
                cfg = ods.EnvConfig.from_env()
                self.assertEqual(cfg.s3_region, expected)
                self.assertIn(f'"aws.s3.region" = "{expected}"', ods._files_cred_props(cfg))

    def test_files_normalizes_legacy_oss_glob_single_and_batch_paths(self):
        cfg = _config(ods, "oss-cn-guangzhou.aliyuncs.com")
        cfg.s3_region = "cn-guangzhou"
        for suffix in ["*.parquet", "a.parquet", f"a.parquet,oss://{BUCKET}/b.parquet"]:
            path = f"oss://{BUCKET}/{suffix}"
            with self.subTest(path=path):
                sql = ods._files_table_sql(cfg, path)
                self.assertIn(f'"path" = "{path.replace("oss://", "s3://")}"', sql)
                self.assertNotIn("oss://", sql)
                self.assertEqual(sql.count("FILES("), 1)

    def test_oss_insert_glob_and_batches_use_same_s3_properties(self):
        cfg = _config(ods, "oss-cn-guangzhou.aliyuncs.com")
        cfg.s3_region = "cn-guangzhou"
        prefix = cfg.parquet_prefix("t1")
        objects = [
            ods.ParquetObject(
                uri=f"s3://{BUCKET}/{prefix}{name}.parquet",
                size=10, key=f"{prefix}{name}.parquet",
            )
            for name in ("a", "b")
        ]
        for path in [None, ods._batch_files_path(objects)]:
            with self.subTest(path=path):
                sql = ods.build_insert_files_sql(cfg, "t1", ["id"], path=path)
                self.assertTrue(sql.startswith("INSERT INTO"))
                expected_path = path or cfg.parquet_path("t1")
                self.assertIn(f'"path" = "{expected_path}"', sql)
                self.assertIn('"aws.s3.region" = "cn-guangzhou"', sql)
                self.assertIn('"aws.s3.enable_path_style_access" = "false"', sql)
                self.assertNotIn("oss://", sql)
                self.assertEqual(sql.count("FILES("), 1)

    def test_oss_desc_files_uses_s3_properties_for_legacy_uri(self):
        cfg = _config(ods, "oss-cn-guangzhou.aliyuncs.com")
        cfg.s3_region = "cn-guangzhou"
        sr = MagicMock()
        sr.fetchall.return_value = [
            {"Field": "before", "Type": "STRUCT<id: BIGINT>"},
            {"Field": "after", "Type": "STRUCT<id: BIGINT>"},
        ]
        fields = ods.desc_files_struct_fields(sr, cfg, "t1", path=f"oss://{BUCKET}/a.parquet")
        self.assertEqual(set(fields), {"before", "after"})
        sql = sr.fetchall.call_args.args[0]
        self.assertTrue(sql.startswith("DESC FILES("))
        self.assertIn(f'"path" = "s3://{BUCKET}/a.parquet"', sql)
        self.assertIn('"aws.s3.region" = "cn-guangzhou"', sql)
        self.assertIn('"aws.s3.enable_path_style_access" = "false"', sql)
        self.assertNotIn("oss://", sql)

    def test_empty_s3_schema_skips_without_sdk_or_starrocks(self):
        cfg = _config(ods)
        cfg.src_tables = []
        cfg.oss_ak = cfg.oss_sk = ""
        with patch.object(ods, "_make_s3_client") as s3, \
                patch.object(ods, "StarRocksClient") as sr:
            self.assertEqual(ods.summarize(ods.run(cfg)), 0)
        s3.assert_not_called()
        sr.assert_not_called()

    def test_s3_files_use_matching_scheme_region_and_credentials(self):
        cfg = _config(ods)
        self.assertTrue(cfg.parquet_path("t1").startswith(f"s3://{BUCKET}/"))
        sql = ods._files_table_sql(cfg, cfg.parquet_path("t1"))
        for fragment in [
            '"aws.s3.endpoint" = "https://s3.us-east-2.amazonaws.com"',
            '"aws.s3.region" = "us-east-2"',
            '"aws.s3.access_key" = "test-key"',
            '"aws.s3.secret_key" = "test-secret"',
            '"aws.s3.enable_path_style_access" = "true"',
            '"aws.s3.use_instance_profile" = "false"',
        ]:
            self.assertIn(fragment, sql)
        logged = ods._sql_for_log(sql)
        self.assertNotIn("test-key", logged)
        self.assertNotIn("test-secret", logged)
        cfg.oss_s3_endpoint = "http://localhost:9000"
        cfg.storage_type, cfg.s3_region = "s3", "us-east-1"
        self.assertIn('"aws.s3.enable_ssl" = "false"', ods._files_cred_props(cfg))


@unittest.skipUnless(Stubber is not None, "S3 SDK tests require boto3")
class S3SdkTest(unittest.TestCase):
    def setUp(self):
        self.reader = ingestion.SchemaChangeOssReader(_config(ingestion))
        self.addCleanup(self.reader.close)
        self.client = self.reader.s3
        self.stub = Stubber(self.client)
        self.stub.activate()
        self.addCleanup(self.stub.deactivate)

    def test_sdk_is_configured_for_sigv4_and_correct_region(self):
        for module in (ingestion, ods):
            client = module._make_s3_client("s3.us-east-2.amazonaws.com", "us-east-2", "key", "secret")
            self.addCleanup(client.close)
            self.assertEqual(client.meta.config.signature_version, "s3v4")
            self.assertEqual(client.meta.config.region_name, "us-east-2")
            self.assertEqual(client.meta.config.s3["addressing_style"], "path")
            self.assertEqual(client.meta.endpoint_url, ENDPOINT)

    def test_schema_lists_all_pages_and_next_hour_and_deduplicates(self):
        cfg = self.reader.cfg
        prefix = f"schema_changes/cdc.i012/hr={cfg.biz_hour_key}/"
        self.stub.add_response("list_objects_v2", {
            "IsTruncated": True, "NextContinuationToken": "next",
            "Contents": [{"Key": prefix + "a.json"}, {"Key": prefix + "ignore.txt"}],
        }, {"Bucket": BUCKET, "Prefix": prefix})
        self.stub.add_response("list_objects_v2", {
            "IsTruncated": False,
            "Contents": [{"Key": prefix + "a.json"}, {"Key": prefix + "b.JSON"}],
        }, {"Bucket": BUCKET, "Prefix": prefix, "ContinuationToken": "next"})
        next_prefix = f"schema_changes/cdc.i012/hr={cfg.next_hour_key()}/"
        self.stub.add_response("list_objects_v2", {}, {"Bucket": BUCKET, "Prefix": next_prefix})
        self.assertEqual(
            self.reader.list_json_keys([cfg.biz_hour_key, cfg.next_hour_key()]),
            [prefix + "a.json", prefix + "b.JSON"],
        )
        self.stub.assert_no_pending_responses()

    def test_schema_get_decodes_utf8_and_closes_stream_even_for_invalid_json(self):
        for payload in [{"ddl": "建表"}, [], "not-json"]:
            raw = payload.encode() if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False).encode()
            stream = io.BytesIO(raw)
            self.stub.add_response("get_object", {"Body": StreamingBody(stream, len(raw))}, {"Bucket": BUCKET, "Key": "a.json"})
            if isinstance(payload, dict):
                self.assertEqual(self.reader.read_json("a.json"), payload)
            else:
                with self.assertRaises(ValueError):
                    self.reader.read_json("a.json")
            self.assertTrue(stream.closed)
        self.stub.assert_no_pending_responses()

    def test_schema_s3_access_denied_still_fails_main_and_closes_clients(self):
        self.stub.add_client_error("list_objects_v2", "AccessDenied", "denied", 403)
        with patch.object(ingestion.EnvConfig, "from_env", return_value=self.reader.cfg), \
                patch.object(ingestion, "wait_schema_ready"), \
                patch.object(ingestion, "StarRocksClient") as sr, \
                patch.object(ingestion, "_make_s3_client", return_value=self.client), \
                patch.object(self.client, "close") as close:
            with self.assertLogs(ingestion.LOG, level="ERROR"):
                self.assertEqual(ingestion.main(), 1)
            close.assert_called_once_with()
            sr.return_value.close.assert_called_once_with()
        self.stub.assert_no_pending_responses()

    def test_s3_parquet_pagination_filtering_sizes_and_uri(self):
        cfg = _config(ods)
        prefix = cfg.parquet_prefix("t1")
        self.stub.add_response("list_objects_v2", {
            "IsTruncated": True, "NextContinuationToken": "next",
            "Contents": [
                {"Key": prefix + "b.parquet", "Size": 20},
                {"Key": prefix + "nested/c.parquet", "Size": 50},
                {"Key": prefix + "ignore.json", "Size": 1},
            ],
        }, {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000})
        self.stub.add_response("list_objects_v2", {
            "IsTruncated": False,
            "Contents": [{"Key": prefix + "a.parquet", "Size": 10}, {"Key": prefix + "b.parquet", "Size": 20}],
        }, {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000, "ContinuationToken": "next"})
        with patch.object(ods, "_make_s3_client", return_value=self.client), \
                patch.object(ods, "_oss_bucket") as oss, \
                patch.object(self.client, "close") as close:
            objects = ods.list_hour_parquet_objects(cfg, "t1")
            close.assert_called_once_with()
            oss.assert_not_called()
        self.assertEqual([obj.key for obj in objects], [prefix + "a.parquet", prefix + "b.parquet"])
        self.assertEqual([obj.size for obj in objects], [10, 20])
        self.assertTrue(all(obj.uri.startswith(f"s3://{BUCKET}/") for obj in objects))
        self.stub.assert_no_pending_responses()

    def test_empty_s3_parquet_prefix_and_failed_listing_are_distinct(self):
        cfg = _config(ods)
        self.stub.add_response("list_objects_v2", {}, {"Bucket": BUCKET, "Prefix": cfg.parquet_prefix("t1"), "MaxKeys": 1000})
        self.stub.add_client_error("list_objects_v2", "AccessDenied", "denied", 403)
        with patch.object(ods, "_make_s3_client", return_value=self.client), \
                patch.object(self.client, "close") as close:
            self.assertEqual(ods.list_hour_parquet_objects(cfg, "t1"), [])
            with self.assertRaises(ClientError):
                ods.list_hour_parquet_objects(cfg, "t1")
            self.assertEqual(close.call_count, 2)
        self.stub.assert_no_pending_responses()


if __name__ == "__main__":
    unittest.main()
