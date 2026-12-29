"""Pre-publication validation, month-end settings and stable observation."""
from unittest.mock import Mock

import pytest

from app.dag_config_contract import validate_config
from app.services import dag_publish_s3, dag_release, dag_release_tasks as queue, dag_status_sync, jobs
from app.services.dag_config_renderer import render_dag_config, schedule_to_cron
from tests.test_dag_release import factory, seed, mock_airflow


@pytest.mark.parametrize("mode,day,cron", [("day", 1, "0 1 1 * *"), ("day", 27, "0 1 27 * *"),
                                         ("from_end", 1, "0 1 L * *"), ("from_end", 2, "0 1 L-1 * *"),
                                         ("from_end", 27, "0 1 L-26 * *")])
def test_monthly_settings_persist_and_render(factory, mode, day, cron):
    schedule = jobs._schedule({"schedule": {"frequency": "monthly", "run_at": f"{day} 01:00", "month_day_mode": mode}}, ingest_type="jdbc")
    assert schedule["month_day_mode"] == mode and schedule_to_cron(schedule) == cron
    with factory() as db:
        job, dag = seed(db)
        job.schedule_json = dag.desired_schedule_json = schedule
        config = render_dag_config(job, dag, publish_version=1, enabled=True)
        assert config["schedule"]["month_day_mode"] == mode and config["schedule"]["cron"] == cron
        assert validate_config(config) is config


@pytest.mark.parametrize("mode", ["day", "from_end"])
@pytest.mark.parametrize("day", [0, 28, 29, 30, 31])
def test_monthly_invalid_dates_are_rejected_before_create(mode, day):
    with pytest.raises(ValueError, match="1..27"):
        jobs._schedule({"schedule": {"frequency": "monthly", "run_at": f"{day} 01:00", "month_day_mode": mode}}, ingest_type="jdbc")


def test_update_switches_to_from_end_without_losing_settings(factory):
    with factory() as db:
        job, dag = seed(db)
        job.schedule_json = dag.desired_schedule_json = {"frequency": "monthly", "run_at": "1 01:00"}
        db.commit()
        result = jobs.update_schedule(db, job.job_id, {"month_day_mode": "from_end", "run_at": "2 02:30"})
        assert result["release_task_id"]
        assert job.schedule_json["month_day_mode"] == "from_end"
        assert schedule_to_cron(dag.desired_schedule_json) == "30 2 L-1 * *"


def test_running_wrong_cron_is_paused_before_any_config_write(factory, monkeypatch):
    with factory() as db:
        job, dag = seed(db, version=1)
        writes, pauses = mock_airflow(monkeypatch, db)
        monkeypatch.setattr(dag_release.airflow_client, "get_dag", lambda *args, **kwargs:
                            {"is_active": True, "is_paused": False, "timetable_summary": "55 * * * *",
                             "tags": ["starhub_publish_version:1"]})
        task, _ = queue.enqueue_task(db, task_type="update_schedule", job_id=job.job_id)
        with pytest.raises(dag_release.DagScheduleMismatch, match="pre-publication.*publication blocked"):
            dag_release.process_task(db, task.id)
        assert not writes and dag.config_version == 1
        assert pauses == [(dag.dag_id, True)] and job.actual_enabled == 0
        assert dag.desired_paused == 0 and job.enabled == 1


def test_invalid_requested_cron_fails_before_airflow_or_s3(factory, monkeypatch):
    with factory() as db:
        job, dag = seed(db)
        writes, _ = mock_airflow(monkeypatch, db)
        original = dag_release._render
        def bad(*args, **kwargs):
            config = original(*args, **kwargs)
            config["schedule"]["cron"] = "55 * * * *"
            return config
        monkeypatch.setattr(dag_release, "_render", bad)
        query = Mock(side_effect=AssertionError("must not query Airflow before local validation"))
        monkeypatch.setattr(dag_release.airflow_client, "get_dag", query)
        task, _ = queue.enqueue_task(db, task_type="publish_job", job_id=job.job_id)
        with pytest.raises(ValueError, match="cron disagrees"):
            dag_release.process_task(db, task.id)
        assert not writes and not query.called and dag.config_version == 0


def test_valid_schedule_change_checks_old_config_then_holds_and_resumes(factory, monkeypatch):
    with factory() as db:
        job, dag = seed(db, version=1)
        previous = render_dag_config(job, dag, publish_version=1, enabled=True)
        dag.config_current_key = "current/dag1.json"
        job.schedule_json = dag.desired_schedule_json = {"frequency": "daily", "run_at": "01:00"}
        writes, pauses = mock_airflow(monkeypatch, db)
        monkeypatch.setattr(dag_release, "retained_config", lambda _: previous)
        monkeypatch.setattr(dag_release.airflow_client, "get_dag", lambda *args, **kwargs:
                            {"is_active": True, "is_paused": bool(writes),
                             "timetable_summary": "0 1 * * *" if writes else "5 * * * *",
                             "tags": [f"starhub_publish_version:{dag.config_version}"]})
        task, _ = queue.enqueue_task(db, task_type="update_schedule", job_id=job.job_id)
        assert dag_release.process_task(db, task.id)["status"] == "succeeded"
        assert writes[0]["schedule"]["cron"] == "0 1 * * *"
        assert pauses == [(dag.dag_id, True), (dag.dag_id, False)] and job.actual_enabled == 1


def test_publish_then_sync_accepts_identical_cron_whitespace(factory, monkeypatch):
    with factory() as db:
        job, dag = seed(db)
        mock_airflow(monkeypatch, db)
        monkeypatch.setattr(dag_release.airflow_client, "get_dag", lambda *args, **kwargs:
                            {"is_active": True, "is_paused": False, "timetable_summary": "5  * * * *",
                             "tags": [f"starhub_publish_version:{dag.config_version}"]})
        task, _ = queue.enqueue_task(db, task_type="publish_job", job_id=job.job_id)
        assert dag_release.process_task(db, task.id)["status"] == "succeeded"
        dag_status_sync.sync_job(db, job)
        assert job.release_status == "active" and not dag.last_error_code


@pytest.mark.parametrize("legacy_day", [28, 29, 30, 31])
def test_legacy_monthly_config_can_be_read_to_publish_corrected_schedule(factory, monkeypatch, legacy_day):
    with factory() as db:
        job, dag = seed(db, version=1)
        previous = render_dag_config(job, dag, publish_version=1, enabled=True)
        previous["schedule"].update(frequency="monthly", run_at=f"{legacy_day} 01:00",
                                    month_day_mode="day", cron=f"0 1 {legacy_day} * *")
        with pytest.raises(ValueError, match="1..27"):
            validate_config(previous)
        dag.config_current_key = "current/dag1.json"
        job.schedule_json = dag.desired_schedule_json = {"frequency": "monthly", "run_at": "27 01:00"}
        writes, pauses = mock_airflow(monkeypatch, db)
        monkeypatch.setattr(dag_publish_s3, "_source_row", lambda: object())
        monkeypatch.setattr(dag_publish_s3.s3_client, "get_json", lambda *args: (previous, "etag"))
        assert dag_publish_s3.retained_config(dag) == previous
        monkeypatch.setattr(dag_release.airflow_client, "get_dag", lambda *args, **kwargs:
                            {"is_active": True, "is_paused": bool(writes),
                             "timetable_summary": "0 1 27 * *" if writes else f"0 1 {legacy_day} * *",
                             "tags": [f"starhub_publish_version:{dag.config_version}"]})
        task, _ = queue.enqueue_task(db, task_type="update_schedule", job_id=job.job_id)
        assert dag_release.process_task(db, task.id)["status"] == "succeeded"
        assert writes[0]["schedule"]["cron"] == "0 1 27 * *"
        assert validate_config(writes[0]) is writes[0]
        assert pauses == [(dag.dag_id, True), (dag.dag_id, False)]
