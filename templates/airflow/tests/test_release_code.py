from copy import deepcopy
import json

import pytest

from fixtures import deployment
from fakes import MemoryS3, StorageError
from release_code import PREFIX, artifact_files, build, publish


def test_review_plan_never_touches_manager_configs_or_deletes(tmp_path):
    manifest = build(deployment(), tmp_path, "a" * 40)
    plan = publish(tmp_path, "airflow-test-bucket", "-")
    assert plan["new_namespace"] == manifest["namespace"]
    assert plan["delete_keys"] == []
    assert all(k.startswith(PREFIX) and "/configs/" not in k for k in plan["put_keys"])
    _, files, _ = artifact_files(tmp_path)
    assert any("cdc_core/schema_evolve.py" in key for key in files)
    assert not any("cloud_runtime.py" in key for key in files)


def test_publish_and_rollback_change_only_verified_code_pointer(tmp_path):
    s3 = MemoryS3()
    bucket = "airflow-test-bucket"
    config_key = PREFIX + "configs/dev/current/orders.json"
    s3.objects[bucket, config_key] = b"manager-owned"
    first = build(deployment(), tmp_path / "first", "a" * 40)
    second = build(deployment(), tmp_path / "second", "b" * 40)
    publish(tmp_path / "first", bucket, "-", s3)
    publish(tmp_path / "second", bucket, first["namespace"], s3)
    publish(tmp_path / "first", bucket, second["namespace"], s3)
    pointer = json.loads(s3.objects[bucket, PREFIX + "code-current.json"])
    assert pointer["namespace"] == first["namespace"]
    assert s3.objects[bucket, config_key] == b"manager-owned"
    assert all(body.closed for body in s3.bodies)


def test_interrupted_upload_keeps_prior_pointer_and_retry_can_finish(tmp_path):
    s3 = MemoryS3()
    bucket = "airflow-test-bucket"
    build(deployment(), tmp_path, "a" * 40)
    s3.fail_put = lambda k: k.endswith("operators.py")
    with pytest.raises(StorageError):
        publish(tmp_path, bucket, "-", s3)
    assert (bucket, PREFIX + "code-current.json") not in s3.objects
    s3.fail_put = None
    publish(tmp_path, bucket, "-", s3)
    assert (bucket, PREFIX + "code-current.json") in s3.objects


def test_changed_pointer_and_modified_artifacts_are_rejected_before_writing(tmp_path):
    s3 = MemoryS3()
    build(deployment(), tmp_path, "a" * 40)
    publish(tmp_path, "airflow-test-bucket", "-", s3)
    count = len([c for c in s3.calls if c[0] == "put"])
    with pytest.raises(ValueError, match="pointer changed"):
        publish(tmp_path, "airflow-test-bucket", "-", s3)
    assert len([c for c in s3.calls if c[0] == "put"]) == count
    manifest = json.loads((tmp_path / "release.json").read_bytes())
    item = manifest["files"][0]
    (tmp_path / "_code" / item["path"]).write_bytes(b"tampered")
    with pytest.raises(ValueError, match="hash"):
        artifact_files(tmp_path)


@pytest.mark.parametrize("path", ["../../configs/prod/current/orders.json", "/configs/orders.json", "starhub_r_" + "a" * 24 + "/configs/orders.json"])
def test_configs_and_path_traversal_are_outside_artifact_allowlist(tmp_path, path):
    build(deployment(), tmp_path, "a" * 40)
    manifest = json.loads((tmp_path / "release.json").read_bytes())
    manifest["files"][0]["path"] = path
    (tmp_path / "release.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="allowlist"):
        artifact_files(tmp_path)
