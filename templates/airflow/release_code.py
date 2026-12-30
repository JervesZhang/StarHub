"""Review, package, publish or roll back an explicit immutable StarHub code release.

No operation deletes S3 objects. Configuration keys are outside the write allowlist.
Publish defaults to a local review plan; --execute is required for AWS calls.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import io
import zipfile

from starhub_runtime.contracts import canonical, digest, validate_deployment

ROOT = Path(__file__).resolve().parents[2]
PREFIX = "starhub/dags/"
CORE = ("contracts.py", "schema_ingestion.py", "schema_evolve.py", "loading_sql.py")
FACTORY = ("__init__.py", "contract.py", "operators.py")
RUNTIME = ("__init__.py", "contracts.py", "execution.py", "remote.py", "jdbc.py", "sql.py", "recovery.py", "cdc_core/__init__.py")


def build(spec, output, revision):
    validate_deployment(spec)
    if not re.fullmatch(r"[a-f0-9]{40}", revision):
        raise ValueError("exact source revision required")
    airflow = ROOT / "templates/airflow"
    files = {"__init__.py": b"", "starhub_entry.py": (airflow / "starhub_dags.py").read_bytes(),
             "starhub_monthly_timetable.py": (airflow / "starhub_monthly_timetable.py").read_bytes(),
             "starhub_runtime/deployment.json": canonical(spec)}
    files.update({"starhub_factory/" + name: (airflow / "starhub_factory" / name).read_bytes() for name in FACTORY})
    files.update({"starhub_runtime/" + name: (airflow / "starhub_runtime" / name).read_bytes() for name in RUNTIME})
    files.update({"starhub_runtime/cdc_core/" + name: (ROOT / "templates/databricks/overseas_cdc" / name).read_bytes() for name in CORE})
    source_contract = ROOT / "star-hub-manager/app/dag_config_contract.py"
    if source_contract.read_bytes() != files["starhub_factory/contract.py"]:
        raise ValueError("Manager/Factory contract parity failed")
    fingerprints = {name: hashlib.sha256(raw).hexdigest() for name, raw in files.items()}
    release_id = digest({"revision": revision, "files": fingerprints})[:24]
    namespace = "starhub_r_" + release_id
    manifest = {"format": 1, "namespace": namespace, "source_revision": revision,
                "environment": spec["environment"], "datacenter": spec["datacenter"],
                "files": [{"path": namespace + "/" + name, "sha256": fingerprints[name], "size": len(raw)}
                          for name, raw in sorted(files.items())]}
    directory = Path(output)
    directory.mkdir(parents=True, exist_ok=True)
    for name, raw in files.items():
        path = directory / "_code" / namespace / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists() and path.read_bytes() != raw:
            raise ValueError("local immutable artifact collision")
        path.write_bytes(raw)
    raw_manifest = canonical(manifest)
    (directory / "_code" / namespace / "release.json").write_bytes(raw_manifest)
    (directory / "release.json").write_bytes(raw_manifest)
    (directory / "starhub_dags.py").write_bytes((airflow / "code_bootstrap.py").read_bytes())
    (directory / ".airflowignore").write_bytes(b"_code\nconfigs\n")
    plugin = io.BytesIO()
    with zipfile.ZipFile(plugin, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        info = zipfile.ZipInfo("starhub_monthly_timetable.py", date_time=(1980, 1, 1, 0, 0, 0))
        info.compress_type = zipfile.ZIP_DEFLATED
        archive.writestr(info, files["starhub_monthly_timetable.py"])
    (directory / "plugins.zip").write_bytes(plugin.getvalue())
    return manifest


def artifact_files(directory):
    directory = Path(directory)
    raw = (directory / "release.json").read_bytes()
    manifest = json.loads(raw)
    namespace = manifest.get("namespace", "")
    if manifest.get("format") != 1 or not re.fullmatch(r"starhub_r_[a-f0-9]{24}", namespace):
        raise ValueError("invalid release manifest")
    if not re.fullmatch(r"[a-f0-9]{40}", manifest.get("source_revision", "")):
        raise ValueError("invalid source revision")
    allowed = {"__init__.py", "starhub_entry.py", "starhub_runtime/deployment.json"}
    has_plugin = any(item.get("path") == namespace + "/starhub_monthly_timetable.py" for item in manifest["files"])
    if has_plugin:
        allowed.add("starhub_monthly_timetable.py")
    allowed |= {"starhub_factory/" + n for n in FACTORY} | {"starhub_runtime/" + n for n in RUNTIME}
    allowed |= {"starhub_runtime/cdc_core/" + n for n in CORE}
    files, seen = {}, set()
    for item in manifest["files"]:
        path = PurePosixPath(item["path"])
        name = "/".join(path.parts[1:])
        if path.is_absolute() or ".." in path.parts or not path.parts or path.parts[0] != namespace or name not in allowed or name in seen:
            raise ValueError("artifact path outside code allowlist")
        seen.add(name)
        local = directory / "_code" / str(path)
        if local.is_symlink():
            raise ValueError("artifact symlinks forbidden")
        payload = local.read_bytes()
        if hashlib.sha256(payload).hexdigest() != item["sha256"] or len(payload) != item["size"]:
            raise ValueError("artifact hash/size mismatch")
        files[PREFIX + "_code/" + str(path)] = payload
    if seen != allowed:
        raise ValueError("release artifact is incomplete")
    if has_plugin:
        plugin = (directory / "plugins.zip").read_bytes()
        with zipfile.ZipFile(io.BytesIO(plugin)) as archive:
            if archive.namelist() != ["starhub_monthly_timetable.py"] or archive.read("starhub_monthly_timetable.py") != files[PREFIX + "_code/" + namespace + "/starhub_monthly_timetable.py"]:
                raise ValueError("monthly timetable plugin artifact mismatch")
        files[PREFIX + "_code/" + namespace + "/plugins.zip"] = plugin
    files[PREFIX + "_code/" + namespace + "/release.json"] = raw
    for name in ("starhub_dags.py", ".airflowignore"):
        files[PREFIX + name] = (directory / name).read_bytes()
    if files[PREFIX + "starhub_dags.py"] != (Path(__file__).parent / "code_bootstrap.py").read_bytes() or files[PREFIX + ".airflowignore"] != b"_code\nconfigs\n":
        raise ValueError("artifact bootstrap/ignore policy differs from the reviewed v1 deployment tool")
    current = {"format": 1, "namespace": namespace, "manifest_sha256": hashlib.sha256(raw).hexdigest()}
    return manifest, files, current


def read_s3(client, bucket, key):
    try:
        response = client.get_object(Bucket=bucket, Key=key)
    except Exception as error:
        code = str(getattr(error, "response", {}).get("Error", {}).get("Code", ""))
        if code in {"NoSuchKey", "404", "NotFound"}:
            return None, None
        raise
    stream = response["Body"]
    try:
        return stream.read(8 * 1024 * 1024), response["ETag"]
    finally:
        stream.close()


def publish(directory, bucket, expected_namespace, client=None):
    manifest, files, pointer = artifact_files(directory)
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError("invalid deployment bucket")
    if expected_namespace != "-" and not re.fullmatch(r"starhub_r_[a-f0-9]{24}", expected_namespace):
        raise ValueError("explicit expected current code namespace required")
    plan = {"bucket": bucket, "expected_namespace": expected_namespace, "new_namespace": manifest["namespace"],
            "put_keys": sorted(files) + [PREFIX + "code-current.json"], "delete_keys": []}
    if client is None:
        return plan
    prior_raw, etag = read_s3(client, bucket, PREFIX + "code-current.json")
    actual = json.loads(prior_raw)["namespace"] if prior_raw else "-"
    if actual != expected_namespace:
        raise ValueError("code pointer changed; review the new current release")
    for key, raw in sorted(files.items()):
        try:
            client.put_object(Bucket=bucket, Key=key, Body=raw, IfNoneMatch="*")
        except Exception as error:
            code = str(getattr(error, "response", {}).get("Error", {}).get("Code", ""))
            if code not in {"PreconditionFailed", "412"}:
                raise
            stored, _ = read_s3(client, bucket, key)
            if stored != raw:
                raise ValueError("immutable code/bootstrap collision") from None
    client.put_object(Bucket=bucket, Key=PREFIX + "code-current.json", Body=canonical(pointer),
                      ContentType="application/json", **({"IfMatch": etag} if etag else {"IfNoneMatch": "*"}))
    return plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    pack = sub.add_parser("build")
    pack.add_argument("--deployment", type=Path, required=True)
    pack.add_argument("--output", type=Path, required=True)
    pack.add_argument("--revision", required=True)
    for name in ("publish", "rollback"):
        operation = sub.add_parser(name)
        operation.add_argument("--artifact", type=Path, required=True)
        operation.add_argument("--bucket", required=True)
        operation.add_argument("--expected-namespace", required=True)
        operation.add_argument("--execute", action="store_true")
        operation.add_argument("--aws-region")
    args = parser.parse_args()
    if args.command == "build":
        result = build(json.loads(args.deployment.read_text(encoding="utf-8")), args.output, args.revision)
    else:
        client = None
        if args.execute:
            import boto3
            from databricks.sdk import WorkspaceClient
            from starhub_runtime.execution import verify_job
            _, _, pointer = artifact_files(args.artifact)
            spec = json.loads((args.artifact / "_code" / pointer["namespace"] / "starhub_runtime/deployment.json").read_bytes())
            validate_deployment(spec)
            workspace = WorkspaceClient()
            from starhub_runtime.contracts import workspace_host
            if workspace_host(workspace.config.host) != workspace_host(spec["databricks_host"]):
                raise ValueError("release workspace host differs from reviewed deployment")
            if workspace.metastores.current().metastore_id != spec["metastore_id"]:
                raise ValueError("release metastore differs from reviewed deployment")
            class RemoteJobs:
                def call(self, method, path, **kwargs):
                    return workspace.api_client.do(method, "/api/2.1/jobs/" + path, query=kwargs)
            for binding in spec["jobs"].values():
                verify_job(RemoteJobs(), binding)
            client = boto3.client("s3", region_name=args.aws_region)
        result = publish(args.artifact, args.bucket, args.expected_namespace, client)
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
