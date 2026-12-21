"""Connect offsets topic：解析 Debezium snapshot 标志与追平判定。"""

from __future__ import annotations

import importlib
import json
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest import mock

from app.connect_client import ConnectError
from app.services.connect_offsets import (
    _ASSUMED_BINLOG_FILE_BYTES,
    _SAME_FILE_CATCHUP_BYTES,
    ConnectOffsetError,
    binlog_bytes_behind,
    binlog_file_purged,
    binlog_offset_reached,
    connector_name_from_key,
    decode_offset_value,
    effective_binlog_file_bytes,
    snapshot_in_progress,
    source_streaming_caught_up,
    ts_sec_caught_up,
)


class DecodeKeyTest(unittest.TestCase):
    def test_plain_array(self):
        key = json.dumps(["cdc2kafka-i012-bigdata", {"server": "cdc.i012"}]).encode()
        self.assertEqual(connector_name_from_key(key), "cdc2kafka-i012-bigdata")

    def test_schema_envelope(self):
        key = json.dumps(
            {
                "schema": {"type": "array"},
                "payload": ["cdc2kafka-a-db", {"server": "cdc.a"}],
            }
        ).encode()
        self.assertEqual(connector_name_from_key(key), "cdc2kafka-a-db")

    def test_bad(self):
        self.assertIsNone(connector_name_from_key(b"not-json"))
        self.assertIsNone(connector_name_from_key(None))


class DecodeValueTest(unittest.TestCase):
    def test_plain(self):
        raw = json.dumps({"file": "bin.0001", "pos": 4, "snapshot": True}).encode()
        self.assertEqual(decode_offset_value(raw)["pos"], 4)

    def test_envelope(self):
        raw = json.dumps(
            {"schema": {}, "payload": {"file": "bin.0001", "pos": 9}}
        ).encode()
        self.assertEqual(decode_offset_value(raw)["file"], "bin.0001")

    def test_connect_rest_payload(self):
        from app.services.connect_offsets import extract_debezium_offset, snapshot_in_progress

        body = {
            "offsets": [
                {
                    "partition": {"server": "cdc.i012"},
                    "offset": {
                        "transaction_id": None,
                        "ts_sec": 1788788743,
                        "file": "mysql-bin.192493",
                        "pos": 205250455,
                        "gtids": "627af18c-8c23-11ef-bf34-00163e0a4c7d:1-2949574049",
                        "row": 1,
                        "server_id": 51521462,
                        "event": 2,
                    },
                }
            ]
        }
        off = extract_debezium_offset(body)
        self.assertIsNotNone(off)
        self.assertEqual(off["file"], "mysql-bin.192493")
        self.assertEqual(off["pos"], 205250455)
        self.assertFalse(snapshot_in_progress(off))


class SnapshotFlagTest(unittest.TestCase):
    def test_true(self):
        self.assertTrue(snapshot_in_progress({"snapshot": True}))
        self.assertTrue(snapshot_in_progress({"snapshot": "true"}))
        self.assertTrue(snapshot_in_progress({"snapshot": "last"}))
        self.assertTrue(snapshot_in_progress({"snapshot": "incremental"}))

    def test_incremental_collections(self):
        self.assertTrue(
            snapshot_in_progress({"incremental_snapshot_collections": "db.t1"})
        )

    def test_streaming(self):
        self.assertFalse(snapshot_in_progress({"file": "bin.0001", "pos": 10}))
        self.assertFalse(snapshot_in_progress({"snapshot": False}))
        self.assertFalse(snapshot_in_progress(None))


class SourceCatchupTest(unittest.TestCase):
    def test_ts_recent_skips_master_even_if_binlog_behind(self):
        now = 1_000_000.0
        ok, behind = source_streaming_caught_up(
            {"file": "bin.0001", "pos": 10, "ts_sec": int(now) - 30},
            master={"file": "bin.0003", "pos": 99},
            now_ts=now,
            max_behind_sec=120,
            max_behind_bytes=4096,
        )
        self.assertTrue(ok)
        self.assertGreater(behind or 0, 4096)

    def test_ts_ahead_of_now_caught_up_without_master(self):
        now = 1_000_000.0
        self.assertTrue(
            ts_sec_caught_up(
                {"ts_sec": int(now) + 5},
                now_ts=now,
                max_behind_sec=120,
            )
        )
        ok, _ = source_streaming_caught_up(
            {"file": "bin.0001", "pos": 10, "ts_sec": int(now) + 5},
            master=None,
            now_ts=now,
            max_behind_sec=120,
            max_behind_bytes=4096,
        )
        self.assertTrue(ok)

    def test_stale_ts_no_master_not_caught_up(self):
        now = 1_000_000.0
        ok, behind = source_streaming_caught_up(
            {"file": "bin.0001", "pos": 10, "ts_sec": int(now) - 7200},
            master=None,
            now_ts=now,
            max_behind_sec=120,
            max_behind_bytes=4096,
        )
        self.assertFalse(ok)
        self.assertIsNone(behind)

    def test_stale_ts_far_binlog_not_caught_up(self):
        now = 1_000_000.0
        ok, behind = source_streaming_caught_up(
            {"file": "mysql-bin.000010", "pos": 100, "ts_sec": int(now) - 7200},
            master={"file": "mysql-bin.000012", "pos": 500},
            now_ts=now,
            max_behind_sec=120,
            max_behind_bytes=4_194_304,
        )
        self.assertFalse(ok)
        self.assertGreater(behind or 0, 4_194_304)

    def test_idle_db_small_gap_caught_up(self):
        now = 1_000_000.0
        ok, behind = source_streaming_caught_up(
            {"file": "mysql-bin.000012", "pos": 8000, "ts_sec": int(now) - 7200},
            master={"file": "mysql-bin.000012", "pos": 8100},
            now_ts=now,
            max_behind_sec=120,
            max_behind_bytes=4_194_304,
        )
        self.assertTrue(ok)
        self.assertEqual(behind, 100)

    def test_heartbeat_no_ts_same_file_caught_up(self):
        """无 ts_sec：同文件且缺口小于同文件容差视为追上。"""
        now = 1_000_000.0
        ok, behind = source_streaming_caught_up(
            {
                "transaction_id": None,
                "file": "mysql-bin.193008",
                "pos": 498_991_035,
                "gtids": "a:1-2",
                "server_id": 51521462,
            },
            master={"file": "mysql-bin.193008", "pos": 522_728_782},
            now_ts=now,
            max_behind_sec=300,
            max_behind_bytes=4_194_304,
        )
        self.assertTrue(ok)
        self.assertEqual(behind, 23_737_747)
        self.assertGreater(behind or 0, 4_194_304)

    def test_heartbeat_no_ts_cross_file_not_caught_up(self):
        now = 1_000_000.0
        ok, behind = source_streaming_caught_up(
            {"file": "mysql-bin.193007", "pos": 100},
            master={"file": "mysql-bin.193008", "pos": 500},
            now_ts=now,
            max_behind_sec=300,
            max_behind_bytes=4_194_304,
        )
        self.assertFalse(ok)
        self.assertGreater(behind or 0, 4_194_304)

    def test_heartbeat_no_ts_same_file_full_binlog_not_caught_up(self):
        now = 1_000_000.0
        ok, behind = source_streaming_caught_up(
            {"file": "mysql-bin.0001", "pos": 10},
            master={"file": "mysql-bin.0001", "pos": 10 + _SAME_FILE_CATCHUP_BYTES},
            now_ts=now,
            max_behind_sec=300,
            max_behind_bytes=4_194_304,
        )
        self.assertFalse(ok)
        self.assertEqual(behind, _SAME_FILE_CATCHUP_BYTES)

    def test_heartbeat_no_ts_no_master_not_caught_up(self):
        now = 1_000_000.0
        ok, behind = source_streaming_caught_up(
            {"file": "mysql-bin.193008", "pos": 100},
            master=None,
            now_ts=now,
            max_behind_sec=300,
            max_behind_bytes=4_194_304,
        )
        self.assertFalse(ok)
        self.assertIsNone(behind)

    def test_stale_ts_same_file_mid_gap_caught_up(self):
        """心跳不刷新 ts_sec：过期 ts_sec 仍走同文件容差规则。"""
        now = 1_000_000.0
        ok, behind = source_streaming_caught_up(
            {"file": "mysql-bin.193008", "pos": 498_991_035, "ts_sec": int(now) - 7200},
            master={"file": "mysql-bin.193008", "pos": 522_728_782},
            now_ts=now,
            max_behind_sec=300,
            max_behind_bytes=4_194_304,
        )
        self.assertTrue(ok)
        self.assertEqual(behind, 23_737_747)

    def test_stale_ts_same_file_full_binlog_not_caught_up(self):
        now = 1_000_000.0
        ok, behind = source_streaming_caught_up(
            {
                "file": "mysql-bin.0001",
                "pos": 10,
                "ts_sec": int(now) - 7200,
            },
            master={"file": "mysql-bin.0001", "pos": 10 + _SAME_FILE_CATCHUP_BYTES},
            now_ts=now,
            max_behind_sec=300,
            max_behind_bytes=4_194_304,
        )
        self.assertFalse(ok)
        self.assertEqual(behind, _SAME_FILE_CATCHUP_BYTES)

    def test_same_file_large_gap(self):
        self.assertGreater(
            binlog_bytes_behind("bin.0001", 10, "bin.0001", 9_000_000) or 0,
            4_194_304,
        )

    def test_same_file_subtracts_pos(self):
        self.assertEqual(
            binlog_bytes_behind(
                "mysql-bin.285839", 484928726, "mysql-bin.285839", 502415513
            ),
            17486787,
        )

    def test_cross_file_not_concat_index_and_pos(self):
        """跨文件不能写成 delta*1e9+master_pos（会拼成 669210920340 这种数）。"""
        behind = binlog_bytes_behind(
            "mysql-bin.192294",
            369809875,
            "mysql-bin.192963",
            210920340,
        )
        self.assertIsNotNone(behind)
        self.assertNotEqual(behind, 669210920340)
        self.assertEqual(
            behind, 669 * _ASSUMED_BINLOG_FILE_BYTES + 210920340 - 369809875
        )

    def test_offset_ahead_of_master_is_zero(self):
        self.assertEqual(
            binlog_bytes_behind("bin.0003", 10, "bin.0001", 99),
            0,
        )

    def test_assumed_file_bytes_default_and_override(self):
        """跨文件估算默认按内置兜底值 500MiB（源库 max_binlog_size 缺失时），并可按源库值覆盖。"""
        self.assertEqual(_ASSUMED_BINLOG_FILE_BYTES, 524_288_000)
        self.assertEqual(
            binlog_bytes_behind("mysql-bin.1", 100, "mysql-bin.2", 500),
            400 + _ASSUMED_BINLOG_FILE_BYTES,
        )
        self.assertEqual(
            binlog_bytes_behind(
                "mysql-bin.1", 100, "mysql-bin.3", 100, assumed_file_bytes=1_000
            ),
            2_000,
        )

    def test_same_file_catchup_tolerance_has_headroom(self):
        """同文件容差须大于估算文件体积，容忍 max_binlog_size 为软上限时的溢出。"""
        self.assertGreater(_SAME_FILE_CATCHUP_BYTES, _ASSUMED_BINLOG_FILE_BYTES)


class EffectiveBinlogFileBytesTest(unittest.TestCase):
    """跨文件估算用的单文件体积：源库 max_binlog_size 优先，缺失回退默认值。"""

    def test_source_value_wins(self):
        self.assertEqual(
            effective_binlog_file_bytes({"max_binlog_size": 1_073_741_824}),
            1_073_741_824,
        )

    def test_missing_or_invalid_falls_back(self):
        for master in (None, {}, {"max_binlog_size": None}, {"max_binlog_size": ""},
                       {"max_binlog_size": "abc"}, {"max_binlog_size": 0},
                       {"max_binlog_size": -1}):
            with self.subTest(master=master):
                self.assertEqual(
                    effective_binlog_file_bytes(master), _ASSUMED_BINLOG_FILE_BYTES
                )

    def test_numeric_string_accepted(self):
        """SHOW VARIABLES 回传的是字符串。"""
        self.assertEqual(
            effective_binlog_file_bytes({"max_binlog_size": "536870912"}),
            536_870_912,
        )

    def test_guards_non_positive_default(self):
        self.assertEqual(effective_binlog_file_bytes({}, 0), 1)


class BinlogFilePurgedTest(unittest.TestCase):
    """位点是否已滑出源库保留窗口：用于自动重启前的 PURGE 保护。"""

    def test_offset_before_earliest_is_purged(self):
        self.assertTrue(
            binlog_file_purged("mysql-bin.290505", "mysql-bin.290520")
        )
        self.assertTrue(
            binlog_file_purged("mysql-bin.290519", "mysql-bin.290520")
        )

    def test_offset_at_or_after_earliest_is_not_purged(self):
        self.assertFalse(
            binlog_file_purged("mysql-bin.290520", "mysql-bin.290520")
        )
        self.assertFalse(
            binlog_file_purged("mysql-bin.290521", "mysql-bin.290520")
        )

    def test_unparsable_or_foreign_names_not_purged(self):
        """文件名缺失或前缀不同时不能判定已 PURGE，避免误拒重启。"""
        self.assertFalse(binlog_file_purged(None, "mysql-bin.290520"))
        self.assertFalse(binlog_file_purged("mysql-bin.290505", None))
        self.assertFalse(binlog_file_purged("mysql-bin.290505", "other-bin.290520"))


class BinlogOffsetReachedTest(unittest.TestCase):
    def test_same_file_pos_ge(self):
        self.assertTrue(
            binlog_offset_reached("mysql-bin.193034", 298_519_918, "mysql-bin.193034", 280_000_000)
        )
        self.assertTrue(
            binlog_offset_reached("mysql-bin.193034", 280_000_000, "mysql-bin.193034", 280_000_000)
        )
        self.assertFalse(
            binlog_offset_reached("mysql-bin.193034", 270_000_000, "mysql-bin.193034", 280_000_000)
        )

    def test_consumed_next_file_passed(self):
        """高吞吐：消费已滚到下一文件，即使 pos 小于 :05 快照 pos。"""
        self.assertTrue(
            binlog_offset_reached("mysql-bin.193035", 100, "mysql-bin.193034", 900_000_000)
        )

    def test_consumed_prev_file_not_passed(self):
        self.assertFalse(
            binlog_offset_reached("mysql-bin.193033", 900_000_000, "mysql-bin.193034", 100)
        )


class HourSourceProgressTest(unittest.TestCase):
    at = datetime(2026, 9, 8, 13, 5)
    hour_end = datetime(2026, 9, 8, 13, 0)

    def _eval(self, latest, *, wm_file="mysql-bin.193034", wm_pos=300_000_000, samples=None):
        from app.services.binlog_progress import eval_hour_source_progress

        return eval_hour_source_progress(
            watermark_at=self.at,
            hour_end=self.hour_end,
            wm_file=wm_file,
            wm_pos=wm_pos,
            latest=latest,
            samples=list(samples) if samples is not None else [latest],
        )

    def _row(self, **kwargs):
        row = {
            "binlog_file": "mysql-bin.193034",
            "binlog_pos": 50,
            "master_file": None,
            "master_pos": None,
            "ts_sec": None,
            "snapshot_in_progress": 0,
            "collect_ts": datetime(2026, 9, 8, 13, 33),
        }
        row.update(kwargs)
        return SimpleNamespace(**row)

    def test_cross_file_past_hour_watermark(self):
        latest = self._row(binlog_file="mysql-bin.193035", binlog_pos=50)
        ok, since = self._eval(latest)
        self.assertTrue(ok)
        self.assertEqual(since, latest.collect_ts)

    def test_behind_hour_watermark(self):
        latest = self._row(binlog_file="mysql-bin.193033", binlog_pos=900_000_000)
        ok, _ = self._eval(latest, wm_file="mysql-bin.193034", wm_pos=100)
        self.assertFalse(ok)

    def test_stale_ts_idle_schema_same_file(self):
        latest = self._row(binlog_file="mysql-bin.193034", binlog_pos=298_519_918)
        ok, since = self._eval(latest, wm_file="mysql-bin.193034", wm_pos=280_000_000)
        self.assertTrue(ok)
        self.assertEqual(since, latest.collect_ts)

    def test_ts_sec_past_hour_even_if_behind_watermark(self):
        epoch = int(self.hour_end.replace(tzinfo=timezone.utc).timestamp())
        latest = self._row(
            binlog_file="mysql-bin.286067",
            binlog_pos=1_372_442_604,
            master_file="mysql-bin.286067",
            master_pos=2_163_762_919,
            ts_sec=epoch + 272,
            collect_ts=self.at,
        )
        ok, since = self._eval(
            latest,
            wm_file="mysql-bin.286067",
            wm_pos=2_163_762_919,
        )
        self.assertTrue(ok)
        self.assertEqual(since, self.at)

    def test_same_file_behind_under_1gib_without_ts(self):
        latest = self._row(
            binlog_file="mysql-bin.286067",
            binlog_pos=1_372_442_604,
            master_file="mysql-bin.286067",
            master_pos=2_163_762_919,
            collect_ts=self.at,
        )
        ok, since = self._eval(
            latest,
            wm_file="mysql-bin.286067",
            wm_pos=2_163_762_919,
        )
        self.assertTrue(ok)
        self.assertEqual(since, self.at)
        behind = 2_163_762_919 - 1_372_442_604
        self.assertLess(behind, _SAME_FILE_CATCHUP_BYTES)

    def test_same_file_behind_1gib_needs_ts_or_reached(self):
        latest = self._row(
            binlog_file="mysql-bin.193034",
            binlog_pos=10,
            master_file="mysql-bin.193034",
            master_pos=10 + _SAME_FILE_CATCHUP_BYTES,
        )
        ok, _ = self._eval(
            latest,
            wm_file="mysql-bin.193034",
            wm_pos=10 + _SAME_FILE_CATCHUP_BYTES,
        )
        self.assertFalse(ok)

    def test_ts_sec_before_hour_not_enough(self):
        epoch = int(self.hour_end.replace(tzinfo=timezone.utc).timestamp())
        latest = self._row(
            binlog_file="mysql-bin.193033",
            binlog_pos=900_000_000,
            ts_sec=epoch - 30,
        )
        ok, _ = self._eval(latest, wm_file="mysql-bin.193034", wm_pos=100)
        self.assertFalse(ok)

    def test_no_05_watermark_ts_sec_still_ok(self):
        epoch = int(self.hour_end.replace(tzinfo=timezone.utc).timestamp())
        latest = self._row(ts_sec=epoch + 60, collect_ts=self.at)
        ok, since = self._eval(latest, wm_file=None, wm_pos=None)
        self.assertTrue(ok)
        self.assertEqual(since, self.at)


class ConnectOffsetCacheTest(unittest.TestCase):
    """位点缓存不得把上一轮位点当现役位点返回。

    初始化轮次收尾判据是「位点存在且无 snapshot=true」，delete offsets 后新一轮快照
    尚未落盘时若缓存回填旧值，会被误判完成并 stop 掉刚启动的快照。
    """

    NAME = "cdc2kafka-init-a-db"
    OLD = {"file": "mysql-bin.000010", "pos": 4}

    def setUp(self):
        from app.services import connect_offsets as mod

        self.mod = mod
        mod._cache = None
        self.addCleanup(setattr, mod, "_cache", None)

    def _rest(self, found, missing=(), ok=True):
        return mock.patch.object(
            self.mod, "_fetch_via_rest", return_value=(found, frozenset(missing), ok)
        )

    def test_missing_offset_not_filled_from_cache(self):
        with self._rest({self.NAME: self.OLD}):
            self.assertEqual(
                self.mod.fetch_connector_offsets({self.NAME}, force=True)[self.NAME],
                self.OLD,
            )
        with self._rest({}, {self.NAME}):
            self.assertEqual(
                self.mod.fetch_connector_offsets({self.NAME}, force=True), {}
            )
        # 旧值已剔除：TTL 内的非 force 读取同样不得返回它。
        with self._rest({}, {self.NAME}):
            self.assertEqual(self.mod.fetch_connector_offsets({self.NAME}), {})

    def test_topic_tombstone_not_filled_from_cache(self):
        with self._rest({self.NAME: self.OLD}):
            self.mod.fetch_connector_offsets({self.NAME}, force=True)
        with mock.patch.object(
            self.mod, "_fetch_via_rest", return_value=({}, frozenset(), False)
        ), mock.patch.object(
            self.mod,
            "_scan_connect_offsets_topic",
            return_value=({}, frozenset({self.NAME}), True),
        ):
            self.assertEqual(
                self.mod.fetch_connector_offsets({self.NAME}, force=True), {}
            )

    def test_partial_topic_scan_keeps_cached_value(self):
        """未读完的 topic 扫描不能把「未出现」当「已删除」。"""
        with self._rest({self.NAME: self.OLD}):
            self.mod.fetch_connector_offsets({self.NAME}, force=True)
        with mock.patch.object(
            self.mod, "_fetch_via_rest", return_value=({}, frozenset(), False)
        ), mock.patch.object(
            self.mod,
            "_scan_connect_offsets_topic",
            return_value=({}, frozenset(), False),
        ):
            self.assertEqual(
                self.mod.fetch_connector_offsets({self.NAME}, force=True)[self.NAME],
                self.OLD,
            )


class ReadOffsetsExactTest(unittest.TestCase):
    """判定路径读现役位点：不得把缓存里的上一轮位点当本轮产物。

    缓存为连续采样（binlog 进度）保留上次已知值是有意为之，所以收尾判定 / 位点存在性
    校验必须走 read_offsets_exact：REST 瞬时失败时它返回「不可判定」，而不是旧值。
    """

    NAME = "cdc2kafka-init-a-db"
    PAYLOAD = {"file": "mysql-bin.000010", "pos": 4}

    def setUp(self):
        from app.services import connect_offsets as mod

        self.mod = mod

    def _rest(self, *, body=None, exc=None):
        client = mock.MagicMock()
        if exc is not None:
            client.get_offsets.side_effect = exc
        else:
            client.get_offsets.return_value = body
        return mock.patch("app.connect_client.get_offsets", client.get_offsets)

    def test_rest_payload(self):
        with self._rest(body=self.PAYLOAD):
            self.assertEqual(
                self.mod.read_offsets_exact(self.NAME), (True, self.PAYLOAD)
            )

    def test_rest_without_offsets(self):
        """REST 成功但无位点（delete offsets 后 / 快照未落盘）：确定「无位点」。"""
        with self._rest(body={"offsets": []}):
            self.assertEqual(self.mod.read_offsets_exact(self.NAME), (True, None))

    def test_rest_error_is_undetermined(self):
        """500 / 超时：不可判定。既不能据此判完成，也不能据此判失败。"""
        with self._rest(exc=ConnectError("boom", status_code=500)):
            self.assertEqual(self.mod.read_offsets_exact(self.NAME), (False, None))

    def test_404_complete_scan_absent(self):
        """旧版 Connect 无 offsets API：退化为 topic 扫描，读完整即确定「无位点」。"""
        with self._rest(exc=ConnectError("not found", status_code=404)), mock.patch.object(
            self.mod,
            "_scan_connect_offsets_topic",
            return_value=({}, frozenset(), True),
        ):
            self.assertEqual(self.mod.read_offsets_exact(self.NAME), (True, None))

    def test_404_tombstone_absent(self):
        with self._rest(exc=ConnectError("not found", status_code=404)), mock.patch.object(
            self.mod,
            "_scan_connect_offsets_topic",
            return_value=({}, frozenset({self.NAME}), False),
        ):
            self.assertEqual(self.mod.read_offsets_exact(self.NAME), (True, None))

    def test_404_partial_scan_is_undetermined(self):
        """未读完且无 tombstone：不能把「未出现」当「无位点」。"""
        with self._rest(exc=ConnectError("not found", status_code=404)), mock.patch.object(
            self.mod,
            "_scan_connect_offsets_topic",
            return_value=({}, frozenset(), False),
        ):
            self.assertEqual(self.mod.read_offsets_exact(self.NAME), (False, None))

    def test_404_scan_payload(self):
        with self._rest(exc=ConnectError("not found", status_code=404)), mock.patch.object(
            self.mod,
            "_scan_connect_offsets_topic",
            return_value=({self.NAME: self.PAYLOAD}, frozenset(), True),
        ):
            self.assertEqual(
                self.mod.read_offsets_exact(self.NAME), (True, self.PAYLOAD)
            )


class PurgeOffsetsTombstonesTest(unittest.TestCase):
    """connector 已不存在时，官方 DELETE offsets 只会 404，只能按原始 key 字节重放 tombstone。"""

    NAME = "cdc2kafka-init-i-db"
    KEY = json.dumps([NAME, {"server": "cdc.i"}]).encode()
    TOPIC = "connect-offsets"
    PAYLOAD = {"file": "mysql-bin.000010", "pos": 4}

    def _settings(self, **overrides):
        base = {
            "kafka_bootstrap": "kafka:9092",
            "connect_offsets_topic": self.TOPIC,
            "connect_offsets_timeout_sec": 20,
        }
        base.update(overrides)
        return SimpleNamespace(**base)

    def _run(self, *, raw_keys, flushed=0, settings=None, produce_error=None):
        producer = mock.MagicMock()
        producer.flush.return_value = flushed

        def produce(topic, key=None, value=None, partition=None, on_delivery=None):
            if produce_error is not None and on_delivery is not None:
                on_delivery(produce_error, mock.MagicMock())

        producer.produce.side_effect = produce

        def fake_scan(raw_keys_out=None):
            if raw_keys_out is not None:
                raw_keys_out.update(raw_keys)
            return {}, frozenset(), True

        mod = importlib.import_module("app.services.connect_offsets")
        with mock.patch.object(
            mod, "get_settings", return_value=settings or self._settings()
        ), mock.patch.object(
            mod, "_scan_connect_offsets_topic", side_effect=fake_scan
        ), mock.patch(
            "confluent_kafka.Producer", return_value=producer
        ) as producer_cls:
            result = mod.purge_offsets_topic_tombstones(self.NAME)
        return result, producer, producer_cls

    def test_writes_tombstone_with_same_key_bytes_and_partition(self):
        """必须复用扫描读到的字节与分区：字节或分区不一致的 tombstone 会静默失效。"""
        result, producer, _ = self._run(raw_keys={self.NAME: {(self.KEY, 3)}})
        self.assertEqual(result, 1)
        producer.produce.assert_called_once_with(
            self.TOPIC,
            key=self.KEY,
            value=None,
            partition=3,
            on_delivery=mock.ANY,
        )
        producer.flush.assert_called_once()

    def test_multiple_keys_for_same_connector_all_tombstoned(self):
        raw = {self.NAME: {(self.KEY, 3), (b'["other-key"]', 7)}}
        result, producer, _ = self._run(raw_keys=raw)
        self.assertEqual(result, 2)
        self.assertEqual(producer.produce.call_count, 2)

    def test_no_records_creates_no_producer(self):
        result, producer, producer_cls = self._run(
            raw_keys={self.NAME: set(), "other": {(b"k", 1)}}
        )
        self.assertEqual(result, 0)
        producer_cls.assert_not_called()

    def test_delivery_error_raises(self):
        with self.assertRaises(ConnectOffsetError) as ctx:
            self._run(raw_keys={self.NAME: {(self.KEY, 3)}}, produce_error="boom")
        self.assertIn("delivery failed", str(ctx.exception))

    def test_undelivered_raises(self):
        with self.assertRaises(ConnectOffsetError) as ctx:
            self._run(raw_keys={self.NAME: {(self.KEY, 3)}}, flushed=1)
        self.assertIn("not delivered", str(ctx.exception))

    def test_missing_topic_config_raises(self):
        settings = self._settings(connect_offsets_topic=" ")
        with self.assertRaises(ConnectOffsetError):
            self._run(raw_keys={self.NAME: {(self.KEY, 3)}}, settings=settings)


class RecordOffsetMessageRawKeysTest(unittest.TestCase):
    """扫描时顺带收集现役记录的原始 key 字节与分区（供 tombstone 按字节重放）。"""

    NAME = "cdc2kafka-init-i-db"
    KEY = json.dumps([NAME, {"server": "cdc.i"}]).encode()

    def _msg(self, key, value, partition):
        return SimpleNamespace(key=lambda: key, value=lambda: value, partition=lambda: partition)

    def test_collects_key_bytes_and_partition(self):
        mod = importlib.import_module("app.services.connect_offsets")
        raw: dict[str, set[tuple[bytes, int]]] = {}
        mod._record_offset_message(
            self._msg(self.KEY, json.dumps({"file": "f", "pos": 1}).encode(), 5),
            {},
            set(),
            raw,
        )
        self.assertEqual(raw, {self.NAME: {(self.KEY, 5)}})

    def test_tombstone_drops_previously_collected_key(self):
        mod = importlib.import_module("app.services.connect_offsets")
        raw: dict[str, set[tuple[bytes, int]]] = {}
        out: dict[str, dict] = {}
        deleted: set[str] = set()
        mod._record_offset_message(
            self._msg(self.KEY, json.dumps({"file": "f", "pos": 1}).encode(), 5),
            out,
            deleted,
            raw,
        )
        mod._record_offset_message(self._msg(self.KEY, None, 5), out, deleted, raw)
        self.assertEqual(raw, {self.NAME: set()})
        self.assertEqual(out, {})
        self.assertIn(self.NAME, deleted)


if __name__ == "__main__":
    unittest.main()
