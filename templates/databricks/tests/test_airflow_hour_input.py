"""Actual template call paths with synthetic Airflow modules, NOT Cloud evidence."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import sys
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import test_cloud_schedule as cloud_fixture
import test_overseas_cdc as local_fixture
from overseas_cdc.contracts import ContractError


class Interval:
    """Aware datetime arithmetic, without depending on a Cloud Pendulum install."""
    def __init__(self, value):
        self.value = value
    def in_timezone(self, zone):
        if zone != 'UTC':
            raise AssertionError('test fixture only covers UTC')
        return self
    def strftime(self, fmt):
        return self.value.strftime(fmt)
    def __sub__(self, other):
        return self.value - other.value
    def __getattr__(self, name):
        return getattr(self.value, name)


class AirflowHourInputTest(unittest.TestCase):
    def setUp(self):
        self.cloud, _, _ = cloud_fixture.airflow_module()
        local = local_fixture.AirflowTemplateTest()
        self.local, _, _ = local.template()
        self.config = local.config()

    def context(self, conf=None, *, start=None, duration=3600):
        start = start or datetime(2026, 12, 13, 9, tzinfo=timezone.utc)
        return dict(dag_run=SimpleNamespace(conf=conf, dag_id='cdc', run_id='manual/run-1'),
                    data_interval_start=Interval(start),
                    data_interval_end=Interval(start + timedelta(seconds=duration)))

    def resolve(self, name, context):
        if name == 'cloud':
            return self.cloud.request_for(context, deployment_digest='a' * 64, timezone='UTC')
        return self.local.resolve_hour_and_config(self.config, **context)

    def hours(self, name, result):
        return (result.hour, result.schema_hour) if name == 'cloud' else (result['hour'], result['schema_hour'])

    def test_falsey_non_mapping_conf_is_rejected_not_defaulted(self):
        for name in ('cloud', 'local'):
            for conf in (False, 0, 0.0, '', [], ()):
                with self.subTest(template=name, conf=repr(conf)), self.assertRaises(RuntimeError):
                    self.resolve(name, self.context(conf))

    def test_truthy_non_mapping_conf_is_explicit_airflow_failure(self):
        for name in ('cloud', 'local'):
            for conf in (True, 1, 'hour', ['hour']):
                with self.subTest(template=name, conf=repr(conf)), self.assertRaises(RuntimeError):
                    self.resolve(name, self.context(conf))

    def test_unknown_conf_keys_are_rejected_before_interval_resolution(self):
        for name in ('cloud', 'local'):
            for conf in ({'binding': 'caller'}, {'hour': '2026121309', 'schema_hour': '2026121309', 'approved': True}, {1: 'x'}):
                context = self.context(conf)
                context['data_interval_start'] = None
                with self.subTest(template=name, conf=repr(conf)), self.assertRaises(RuntimeError):
                    self.resolve(name, context)

    def test_explicit_null_hour_is_not_implicit_scheduler_hour(self):
        for name in ('cloud', 'local'):
            with self.subTest(template=name), self.assertRaises(ContractError):
                self.resolve(name, self.context({'hour': None}))

    def test_explicit_null_schema_hour_is_not_defaulted(self):
        for name in ('cloud', 'local'):
            with self.subTest(template=name), self.assertRaises(ContractError):
                self.resolve(name, self.context({'schema_hour': None}))

    def test_explicit_invalid_hours_never_coerce_or_fallback(self):
        for name in ('cloud', 'local'):
            for key in ('hour', 'schema_hour'):
                for value in (False, 2026121309, '', '2026023009', '2026121324', '2026121309 '):
                    with self.subTest(template=name, key=key, value=repr(value)), self.assertRaises((ValueError, TypeError)):
                        self.resolve(name, self.context({key: value}))

    def test_missing_conf_and_empty_object_use_exact_data_interval(self):
        for name in ('cloud', 'local'):
            for conf in (None, {}):
                result = self.resolve(name, self.context(conf))
                self.assertEqual(self.hours(name, result), ('2026121309', '2026121309'))

    def test_implicit_hour_rejects_nonhour_and_subsecond_start(self):
        for name in ('cloud', 'local'):
            for start, duration in ((datetime(2026, 12, 13, 9, 0, 0, 1, tzinfo=timezone.utc), 3600),
                                    (datetime(2026, 12, 13, 9, 1, tzinfo=timezone.utc), 3600),
                                    (datetime(2026, 12, 13, 9, 0, 1, tzinfo=timezone.utc), 3600),
                                    (datetime(2026, 12, 13, 9, tzinfo=timezone.utc), 0),
                                    (datetime(2026, 12, 13, 9, tzinfo=timezone.utc), 3599),
                                    (datetime(2026, 12, 13, 9, tzinfo=timezone.utc), 3601)):
                with self.subTest(template=name, start=start, duration=duration), self.assertRaises(RuntimeError):
                    self.resolve(name, self.context({}, start=start, duration=duration))

    def test_schema_only_override_does_not_bypass_interval_validation(self):
        for name in ('cloud', 'local'):
            with self.subTest(template=name), self.assertRaises(RuntimeError):
                self.resolve(name, self.context({'schema_hour': '2026121208'}, duration=0))

    def test_explicit_manual_backfill_hours_allow_nonhour_interval(self):
        for name in ('cloud', 'local'):
            for conf, expected in (({'hour': '2026121208'}, ('2026121208', '2026121208')),
                                   ({'schema_hour': '2026121207'}, ('2026121309', '2026121207')),
                                   ({'hour': '2026121208', 'schema_hour': '2026121207'}, ('2026121208', '2026121207'))):
                duration = 3600 if 'hour' not in conf else 0
                result = self.resolve(name, self.context(conf, duration=duration))
                self.assertEqual(self.hours(name, result), expected)

    def test_sensor_and_publish_reject_bad_conf_before_runtime_services(self):
        sensor = self.cloud.OverseasCloudRemoteSensor(task_id='x', stage='prepare', deployment_digest='a' * 64, timezone='UTC')
        publish = self.cloud.OverseasCloudPublishGate(task_id='p', deployment_digest='a' * 64, timezone='UTC')
        with patch('overseas_cdc.cloud_runtime.services') as services:
            for method in (sensor.poke, publish.execute):
                with self.subTest(method=method.__name__), self.assertRaises(RuntimeError):
                    method(self.context([]))
            services.assert_not_called()

    def test_validated_explicit_request_reaches_runtime_without_xcom_override(self):
        captured = []
        @contextmanager
        def services(digest):
            class Controller:
                def prepare(self, request):
                    captured.append(request)
                    return SimpleNamespace(binding=SimpleNamespace(digest='b' * 64))
            yield Controller()
        sensor = self.cloud.OverseasCloudRemoteSensor(task_id='x', stage='prepare', deployment_digest='a' * 64, timezone='UTC')
        context = self.context({'hour': '2026121208', 'schema_hour': '2026121207'}, duration=0)
        context['ti'] = SimpleNamespace(xcom_pull=lambda **kwargs: (_ for _ in ()).throw(AssertionError('no XCom authority')))
        with patch('overseas_cdc.cloud_runtime.services', services):
            result = sensor.poke(context)
        self.assertTrue(result.is_done)
        self.assertEqual((captured[0].hour, captured[0].schema_hour), ('2026121208', '2026121207'))
        self.assertEqual(result.xcom_value['scope'], 'FIXED_INPUT_CANDIDATE_NOT_PUBLISHED')

    def test_local_config_is_copied_and_retry_uses_same_logical_interval(self):
        context = self.context({'hour': '2026121208', 'schema_hour': '2026121207'}, duration=0)
        original = dict(context['dag_run'].conf)
        first = self.resolve('local', context)
        self.assertEqual(context['dag_run'].conf, original)
        self.assertNotIn('schema_hour', self.config)
        first['config']['tables'][0]['source_table'] = 'changed'
        again = self.resolve('local', context)
        self.assertEqual(again['config']['tables'][0]['source_table'], 'orders')
        self.assertEqual(self.hours('local', again), ('2026121208', '2026121207'))


if __name__ == '__main__':
    unittest.main()
