"""Topic 预建副本数：请求体 / 环境默认 / 模板硬编码覆盖。"""

from __future__ import annotations

import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from app.schemas import SchemaCreate, SchemaEnable
from app.services import kafka_topics as kt
from app.templating import ROLE_PLACEHOLDERS


class TopicReplicationSchemaTest(unittest.TestCase):
    def test_create_body_defaults_none(self):
        body = SchemaCreate(schema_name="sales", tables=["orders"])
        self.assertIsNone(body.topic_replication)

    def test_enable_body_accepts_replication(self):
        body = SchemaEnable(tables=["orders"], topic_replication=1)
        self.assertEqual(1, body.topic_replication)

    def test_rejects_zero(self):
        with self.assertRaises(Exception):
            SchemaCreate(schema_name="sales", tables=["orders"], topic_replication=0)


class ApplyTopicReplicationTest(unittest.TestCase):
    def test_overrides_default_and_schema_group(self):
        cfg = {
            "topic.creation.default.replication.factor": "3",
            "topic.creation.schema-group.replication.factor": "3",
            "topic.creation.groups": "schema-group",
        }
        out = kt.apply_topic_replication(cfg, 1)
        self.assertIs(out, cfg)
        self.assertEqual("1", cfg["topic.creation.default.replication.factor"])
        self.assertEqual("1", cfg["topic.creation.schema-group.replication.factor"])

    def test_creates_default_key_when_missing(self):
        cfg = {"topic.creation.groups": "schema-group"}
        kt.apply_topic_replication(cfg, 2)
        self.assertEqual("2", cfg["topic.creation.default.replication.factor"])

    def test_settings_fallback_when_config_missing_rf(self):
        with mock.patch.object(
            kt, "get_settings", return_value=SimpleNamespace(topic_replication_factor=1)
        ):
            parts, rf = kt.topic_settings_from_config({})
        self.assertEqual(kt.DEFAULT_TOPIC_PARTITIONS, parts)
        self.assertEqual(1, rf)


class SchemaTopicsReplicationTest(unittest.TestCase):
    def test_schema_topics_use_applied_rf(self):
        cfg = {
            "schema.history.internal.kafka.topic": "schema-changes.i030.bigdata",
            "schema.history.internal.kafka.bootstrap.servers": "kafka:9092",
            "topic.prefix": "cdc.i030",
            "include.schema.changes": "true",
            "topic.creation.default.replication.factor": "3",
            "topic.creation.groups": "schema-group",
            "topic.creation.schema-group.include": r"^cdc\.i030$",
            "topic.creation.schema-group.replication.factor": "3",
        }
        kt.apply_topic_replication(cfg, 1)
        with mock.patch.object(
            kt,
            "get_settings",
            return_value=SimpleNamespace(kafka_bootstrap="kafka:9092", topic_replication_factor=3),
        ):
            specs = kt._schema_topics_from_config(cfg)
        by_name = {name: rf for _, name, _, rf, _ in specs}
        self.assertEqual(1, by_name["schema-changes.i030.bigdata"])
        self.assertEqual(1, by_name["cdc.i030"])

    def test_ensure_business_topics_aligns_schema_rf_to_param(self):
        """即便 source_config 仍写 3，预建也按 replication_factor 参数对齐。"""
        cfg = {
            "schema.history.internal.kafka.topic": "schema-changes.i030.bigdata",
            "schema.history.internal.kafka.bootstrap.servers": "kafka:9092",
            "topic.prefix": "cdc.i030",
            "include.schema.changes": "true",
            "topic.creation.default.replication.factor": "3",
            "topic.creation.groups": "schema-group",
            "topic.creation.schema-group.include": r"^cdc\.i030$",
            "topic.creation.schema-group.replication.factor": "3",
        }
        captured: list[tuple] = []

        def fake_create(result, topics):
            captured.extend(topics)
            for _, name, _, _, _ in topics:
                result["created"].append(name)

        settings = SimpleNamespace(kafka_bootstrap="kafka:9092", topic_replication_factor=3)
        with mock.patch.object(kt, "get_settings", return_value=settings), mock.patch.object(
            kt, "_create_topic_specs", side_effect=fake_create
        ):
            out = kt.ensure_business_topics(
                "i030",
                "bigdata",
                ["ads_mkt_kol_tag_df"],
                partitions=1,
                replication_factor=1,
                source_config=cfg,
            )
        self.assertFalse(out["errors"])
        by_name = {name: rf for _, name, _, rf, _ in captured}
        self.assertEqual(1, by_name["cdc.i030.bigdata.ads_mkt_kol_tag_df"])
        self.assertEqual(1, by_name["schema-changes.i030.bigdata"])
        self.assertEqual(1, by_name["cdc.i030"])
        # 入参 source_config 不被就地修改
        self.assertEqual("3", cfg["topic.creation.default.replication.factor"])


class TemplatePlaceholderTest(unittest.TestCase):
    def test_role_placeholders_include_replication(self):
        for role in ("source", "source_instance", "source_init"):
            self.assertIn("topic_replication_factor", ROLE_PLACEHOLDERS[role])

    def test_json_templates_use_placeholder(self):
        template_dir = Path(__file__).parents[2] / "templates" / "kafka-connector"
        for filename in (
            "cdc2kafka-${instance_name}-${schema}.json",
            "cdc2kafka-${instance_name}.json",
            "cdc2kafka-init-${instance_name}-${schema}.json",
        ):
            with self.subTest(filename=filename):
                raw = (template_dir / filename).read_text(encoding="utf-8")
                self.assertIn(
                    '"topic.creation.default.replication.factor": "${topic_replication_factor}"',
                    raw,
                )
                self.assertIn(
                    '"topic.creation.schema-group.replication.factor": "${topic_replication_factor}"',
                    raw,
                )
                self.assertNotIn(
                    '"topic.creation.default.replication.factor": "3"',
                    raw,
                )


if __name__ == "__main__":
    unittest.main()
