import re
from typing import Any, Callable

# 归一化后匹配：点号视作下划线，兼容 aws.access.key.id / aws.secret.access.key 等键
SECRET_KEY_FRAGMENTS = (
    "password",
    "secret",
    "access_key",
    "sasl_jaas",
    "private_key",
    "api_key",
    "authorization",
)

TRACE_SUMMARY = "Task failed; see Kafka Connect worker logs"


def safe_tasks(tasks: Any) -> list | None:
    if not isinstance(tasks, list):
        return None
    result = []
    for task in tasks:
        if not isinstance(task, dict):
            result.append({})
            continue
        item = {k: task[k] for k in ("id", "state", "worker_id") if k in task}
        if task.get("trace"):
            item["trace"] = TRACE_SUMMARY
        result.append(item)
    return result


def safe_status_error(error: str | None) -> str | None:
    if not error:
        return None
    if re.fullmatch(r"no tasks|connector\.state=[A-Za-z_]+|task \d+=[A-Za-z_]+(?:; task \d+=[A-Za-z_]+)*|Connect HTTP \d{3}", error):
        return error
    return "Connect status unavailable"


DB_PASSWORD_REF = "${db_password}"
REDACTED_PLACEHOLDER = "***"


def is_secret_key(key: str) -> bool:
    k = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", key).lower().replace(".", "_").replace("-", "_")
    return k.endswith("token") or any(frag in k for frag in SECRET_KEY_FRAGMENTS)


def map_secrets(node: Any, transform: Callable[[str, Any], Any]) -> Any:
    """对敏感字段整体处理，其他字段递归遍历，保持原始配置不变。"""
    if isinstance(node, dict):
        return {
            k: transform(str(k), v) if is_secret_key(str(k)) else map_secrets(v, transform)
            for k, v in node.items()
        }
    if isinstance(node, list):
        return [map_secrets(v, transform) for v in node]
    return node


def _is_placeholder(value: object) -> bool:
    return isinstance(value, str) and bool(re.fullmatch(r"\$\{[A-Za-z0-9_]+\}", value))


def redact_config(config: dict | None) -> dict:
    return map_secrets(config or {}, lambda _, v: v if _is_placeholder(v) else REDACTED_PLACEHOLDER)


def require_placeholder_secrets(config: dict) -> None:
    def validate(key: str, value: Any) -> None:
        if value is not None and str(value).strip() and not _is_placeholder(value):
            raise ValueError(f"template {key} must be a variable reference")

    map_secrets(config, validate)


def merge_connector_config(existing: dict, incoming: dict) -> dict:
    """PUT 合并：省略/空 secret 沿用已存值；非 secret 的 null 删除该键；禁止把脱敏 *** 写回 Connect。"""
    def reject_mask(key: str, value: Any) -> None:
        if str(value).strip() == REDACTED_PLACEHOLDER:
            raise ValueError(
                "refusing to PUT redacted secret ***; omit secret keys or leave them empty"
            )
    map_secrets(incoming, reject_mask)
    merged = dict(existing)
    for key, value in incoming.items():
        if is_secret_key(str(key)) and (value is None or str(value).strip() == ""):
            continue
        if value is None:
            merged.pop(key, None)
            continue
        merged[key] = value
    return merged
