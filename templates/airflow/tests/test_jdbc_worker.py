"""Exercise actual Arrow encoding and separate Airflow tasks without a live driver."""
import io
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pyarrow.parquet as pq
import pytest

from fixtures import configs, deployment
from fakes import MemoryS3
from test_runtime import context
from starhub_runtime.contracts import interval_for
from starhub_runtime.execution import Storage, freeze_inputs
from starhub_runtime.jdbc import publish


def test_worker_streams_registered_parquet_and_resumes_partial_upload(monkeypatch):
    conn = MagicMock()
    result = conn.createStatement.return_value.executeQuery.return_value
    result.next.side_effect = [True, True, False]
    result.getMetaData.return_value.getColumnCount.return_value = 1
    result.getMetaData.return_value.getColumnLabel.return_value = "id"
    result.getString.side_effect = ["1", "2"]
    driver = MagicMock()
    driver.connect.return_value = conn
    jpype = SimpleNamespace(isJVMStarted=lambda: True, JClass=lambda name: lambda: driver)
    hook = SimpleNamespace(get_connection=lambda name: SimpleNamespace(login="reader", password="test"))
    monkeypatch.setitem(sys.modules, "jpype", jpype)
    monkeypatch.setitem(sys.modules, "airflow.sdk", SimpleNamespace(BaseHook=hook))
    c, spec = configs()[3], deployment()
    storage = Storage(MemoryS3(), spec["execution_bucket"], spec["execution_prefix"])
    interval = interval_for(c, context())
    storage.client.fail_put = lambda key: key.endswith("/done.json")
    from fakes import StorageError
    with pytest.raises(StorageError):
        publish(c, interval, spec, storage)
    storage.client.fail_put = None
    publish(c, interval, spec, storage)
    assert driver.connect.call_count == 1
    conn.close.assert_called_once()
    inputs = freeze_inputs(c, interval, spec, storage, "load")
    assert inputs["marker"]["file_count"] == 1
    raw = storage.client.objects["landing-test", inputs["files"][0]["source_key"]]
    assert pq.read_table(io.BytesIO(raw)).to_pylist() == [{"id": 1}, {"id": 2}]
