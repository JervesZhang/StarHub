import base64
import hashlib
import hmac
import io
import json

from starhub_runtime.contracts import canonical, digest
from fixtures import settings


class StorageError(RuntimeError):
    def __init__(self, code):
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


class MemoryS3:
    def __init__(self):
        self.objects, self.calls, self.bodies = {}, [], []
        self.fail_put = None

    def get_object(self, Bucket, Key, **kwargs):
        self.calls.append(("get", Bucket, Key, kwargs))
        if (Bucket, Key) not in self.objects:
            raise StorageError("NoSuchKey")
        raw = self.objects[Bucket, Key]
        etag = '"' + hashlib.md5(raw).hexdigest() + '"'
        if kwargs.get("IfMatch") and kwargs["IfMatch"] != etag:
            raise StorageError("PreconditionFailed")
        body = io.BytesIO(raw)
        self.bodies.append(body)
        return {"Body": body, "ETag": etag, "ResponseMetadata": {"RequestId": "test-request", "RetryAttempts": 1}}

    def put_object(self, Bucket, Key, Body, **kwargs):
        self.calls.append(("put", Bucket, Key, kwargs))
        if self.fail_put and self.fail_put(Key):
            raise StorageError("ServiceUnavailable")
        prior = self.objects.get((Bucket, Key))
        if kwargs.get("IfNoneMatch") and prior is not None:
            raise StorageError("PreconditionFailed")
        if kwargs.get("IfMatch") and (prior is None or kwargs["IfMatch"] != '"' + hashlib.md5(prior).hexdigest() + '"'):
            raise StorageError("PreconditionFailed")
        self.objects[Bucket, Key] = bytes(Body)
        return {"ETag": '"' + hashlib.md5(bytes(Body)).hexdigest() + '"'}

    def list_objects_v2(self, Bucket, Prefix, **kwargs):
        return {"Contents": [{"Key": key, "Size": len(raw), "ETag": '"' + hashlib.md5(raw).hexdigest() + '"'}
                             for (bucket, key), raw in self.objects.items() if bucket == Bucket and key.startswith(Prefix)], "IsTruncated": False}


class FakeKMS:
    def sign(self, **kwargs):
        return {"Signature": hmac.digest(b"test-only", kwargs["Message"], "sha256")}

    def verify(self, **kwargs):
        return {"SignatureValid": hmac.compare_digest(self.sign(**kwargs)["Signature"], kwargs["Signature"])}


class FakeJobs:
    def __init__(self, storage, spec):
        self.storage, self.spec, self.calls, self.tokens = storage, spec, [], {}
        self.ambiguous = False
        self.failure = None
        self.mutate_receipt = lambda r: None
        self.mutate_run = lambda r: None
        self.mutate_output = lambda o: None
        self.drift = False
        self.parameters_by_run = {}
        self.commit_id_for_run = lambda run_id: "42"

    def call(self, method, path, **kwargs):
        self.calls.append((method, path, kwargs))
        if path == "get":
            binding = next(b for b in self.spec["jobs"].values() if b["job_id"] == kwargs["job_id"])
            value = settings(binding["task_key"])
            if self.drift:
                value["git_source"]["git_commit"] = "b" * 40
            return {"job_id": kwargs["job_id"], "settings": value}
        if path == "run-now":
            self.tokens.setdefault(kwargs["idempotency_token"], len(self.tokens) + 100)
            self.parameters = kwargs
            self.parameters_by_run[self.tokens[kwargs["idempotency_token"]]] = kwargs
            if self.ambiguous:
                self.ambiguous = False
                raise TimeoutError("synthetic ambiguous submission")
            return {"run_id": self.tokens[kwargs["idempotency_token"]]}
        if path == "runs/get":
            self.parameters = self.parameters_by_run[kwargs["run_id"]]
            job_id = self.parameters["job_id"]
            binding = next(b for b in self.spec["jobs"].values() if b["job_id"] == job_id)
            result = {"run_id": kwargs["run_id"], "job_id": job_id,
                      "state": {"life_cycle_state": "TERMINATED", "result_state": self.failure or "SUCCESS"},
                      "git_source": {"git_snapshot": {"used_commit": binding["git_commit"]}},
                      "tasks": [{"task_key": binding["task_key"], "run_id": kwargs["run_id"] + 100}]}
            self.mutate_run(result)
            return result
        if path == "runs/get-output":
            self.parameters = self.parameters_by_run[kwargs["run_id"] - 100]
            uri = self.parameters["job_parameters"]["starhub_request_uri"]
            key = uri.split(self.storage.bucket + "/", 1)[1]
            request = json.loads(self.storage.client.objects[self.storage.bucket, key])
            publication = {"committed": True, "commit_id": self.commit_id_for_run(kwargs["run_id"] - 100), "kind": "delta"}
            if request["config"]["ingest_type"] == "jdbc":
                publication["inputs_sha256"] = digest(request["inputs"])
            if request["config"]["run_kind"] == "schema_load":
                publication["kind"] = "mysql_schema_history"
            quality = {"schema_verified": True, "checks_passed": True, "row_count": 0}
            artifact = {"binding_sha256": digest(request), "publication": publication, "quality": quality}
            artifact_key = "runs/" + request["base"] + "/publication.json"
            self.storage.immutable(artifact_key, artifact)
            receipt = {"binding_sha256": digest(request), "config_sha256": digest(request["config"]),
                       "run_id": self.tokens[digest(request)], "task_run_id": kwargs["run_id"], "task_key": request["job"]["task_key"],
                       "git_commit": request["job"]["git_commit"], "target": request["target"], "interval": request["interval"],
                       "publication": publication, "quality": quality,
                       "artifacts": [{"uri": f"s3://{self.storage.bucket}/{self.storage.root}{artifact_key}",
                                      "sha256": hashlib.sha256(canonical(artifact)).hexdigest()}]}
            self.mutate_receipt(receipt)
            signature = FakeKMS().sign(Message=hashlib.sha256(canonical(receipt)).digest())["Signature"]
            output = {"notebook_output": {"result": json.dumps({"receipt": receipt, "signature": base64.b64encode(signature).decode()})}}
            self.mutate_output(output)
            return output
        raise AssertionError(path)
