"""Airflow DAG discovery entrypoint for the atomically selected StarHub code release."""
import hashlib
import importlib
import json
from pathlib import Path
import re
import sys


def load_release(root):
    pointer = root / "code-current.json"
    if not pointer.is_file():
        return {}
    current = json.loads(pointer.read_text(encoding="utf-8"))
    namespace = current.get("namespace", "")
    if current.get("format") != 1 or not re.fullmatch(r"starhub_r_[a-f0-9]{24}", namespace):
        raise ValueError("invalid StarHub code pointer")
    directory = root / "_code" / namespace
    raw = (directory / "release.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != current.get("manifest_sha256"):
        raise ValueError("StarHub release manifest hash mismatch")
    manifest = json.loads(raw)
    if manifest["namespace"] != namespace:
        raise ValueError("StarHub release namespace mismatch")
    for item in manifest["files"]:
        path = Path(item["path"])
        if path.is_absolute() or ".." in path.parts or not path.parts or path.parts[0] != namespace:
            raise ValueError("StarHub code path escapes release")
        target = root / "_code" / path
        if target.is_symlink() or hashlib.sha256(target.read_bytes()).hexdigest() != item["sha256"]:
            raise ValueError("StarHub code file hash mismatch")
    sys.path.insert(0, str(root / "_code"))
    module = importlib.import_module(namespace + ".starhub_entry")
    from airflow.sdk import DAG
    return {key: value for key, value in vars(module).items() if isinstance(value, DAG)}


globals().update(load_release(Path(__file__).parent))
