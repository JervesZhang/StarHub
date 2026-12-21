# 归一化后匹配：点号视作下划线，兼容 aws.access.key.id / aws.secret.access.key 等键
SECRET_KEY_FRAGMENTS = (
    "password",
    "secret",
    "access_key",
    "sasl_jaas",
)

REDACTED_PLACEHOLDER = "***"


def is_secret_key(key: str) -> bool:
    k = key.lower().replace(".", "_").replace("-", "_")
    return any(frag in k for frag in SECRET_KEY_FRAGMENTS)


def redact_config(config: dict | None) -> dict:
    if not config:
        return {}
    out = {}
    for key, value in config.items():
        if is_secret_key(str(key)) and not _is_placeholder(value):
            out[key] = REDACTED_PLACEHOLDER
        else:
            out[key] = value
    return out


def _is_placeholder(value: object) -> bool:
    if not isinstance(value, str):
        return False
    s = value.strip()
    return s.startswith("${") and s.endswith("}") and len(s) > 3


def require_placeholder_secrets(config: dict) -> None:
    """模板里的 secret 键只能是 ${placeholder}，禁止写死明文。"""
    for key, value in config.items():
        if not is_secret_key(str(key)):
            continue
        if value is None or str(value).strip() == "":
            continue
        if not _is_placeholder(value):
            raise ValueError(
                f"template {key} must be a ${{placeholder}}; secrets come from instance/env"
            )


def merge_connector_config(existing: dict, incoming: dict) -> dict:
    """PUT 合并：省略/空 secret 沿用已存值；非 secret 的 null 删除该键；禁止把脱敏 *** 写回 Connect。"""
    for key, value in incoming.items():
        if not is_secret_key(str(key)) or value is None:
            continue
        if str(value).strip() == REDACTED_PLACEHOLDER:
            raise ValueError(
                "refusing to PUT redacted secret ***; omit secret keys or leave them empty"
            )
    merged = dict(existing)
    for key, value in incoming.items():
        if is_secret_key(str(key)) and (value is None or str(value).strip() == ""):
            continue
        if value is None:
            merged.pop(key, None)
            continue
        merged[key] = value
    return merged
