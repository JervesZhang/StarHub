"""源仓密码 / Connector secret 落库加密（Fernet）。

密文前缀 enc:v1:，写入时加密，读取时解密。
密钥 CREDENTIAL_SECRET，未配则回退 AUTH_SECRET。
"""

from __future__ import annotations

import base64
import hashlib
import json
from functools import lru_cache
from typing import Any

from cryptography.fernet import Fernet, InvalidToken
from sqlalchemy import String, TypeDecorator
from sqlalchemy.dialects.mysql import JSON as MySQLJSON

from app.config import get_settings
from app.redact import DB_PASSWORD_REF, REDACTED_PLACEHOLDER, map_secrets

ENC_PREFIX = "enc:v1:"
_PASSWORD_COL_LEN = 1024


class CredentialDecryptError(ValueError):
    """密文无法解密，通常是 CREDENTIAL_SECRET / AUTH_SECRET 与写入时不一致。"""


@lru_cache
def _fernet() -> Fernet:
    raw = (get_settings().credential_secret or get_settings().auth_secret or "").encode(
        "utf-8"
    )
    digest = hashlib.sha256(raw).digest()
    return Fernet(base64.urlsafe_b64encode(digest))


def is_encrypted(value: str | None) -> bool:
    return bool(value) and str(value).startswith(ENC_PREFIX)


def encrypt_secret(plain: str | None) -> str | None:
    if plain is None:
        return None
    if not str(plain) or is_encrypted(plain) or str(plain) == REDACTED_PLACEHOLDER:
        return plain
    token = _fernet().encrypt(str(plain).encode("utf-8")).decode("ascii")
    return f"{ENC_PREFIX}{token}"


def decrypt_secret(stored: str | None) -> str | None:
    if stored is None or not is_encrypted(stored):
        return stored
    token = stored[len(ENC_PREFIX) :]
    try:
        return _fernet().decrypt(token.encode("ascii")).decode("utf-8")
    except (InvalidToken, UnicodeEncodeError, ValueError) as exc:
        raise CredentialDecryptError(
            "credential decrypt failed; check CREDENTIAL_SECRET"
        ) from exc


# 非字符串敏感值整体加密，保留 JSON 类型。
_JSON_PREFIX = "json:enc:v1:"


def _encrypt_field(key: str, value: Any) -> Any:
    if key == "database.password" and value == DB_PASSWORD_REF:
        return value
    if value is None or isinstance(value, str):
        return encrypt_secret(value)
    encoded = json.dumps(value, ensure_ascii=False)
    return f"json:{encrypt_secret(encoded)}"


def _decrypt_field(key: str, value: Any) -> Any:
    if not isinstance(value, str):
        return value
    if value.startswith(_JSON_PREFIX):
        return json.loads(decrypt_secret(value[5:]))
    return decrypt_secret(value)


def encrypt_config(cfg: dict[str, Any] | None) -> dict[str, Any]:
    return map_secrets(cfg or {}, _encrypt_field)


def decrypt_config(cfg: dict[str, Any] | None) -> dict[str, Any]:
    return map_secrets(cfg or {}, _decrypt_field)


class EncryptedString(TypeDecorator):
    """VARCHAR 列：写入加密，读取解密。"""

    impl = String
    cache_ok = True

    def __init__(self, length: int = _PASSWORD_COL_LEN):
        super().__init__()
        self.length = length

    def load_dialect_impl(self, dialect):
        return dialect.type_descriptor(String(self.length))

    def process_bind_param(self, value, dialect):
        return encrypt_secret(value)

    def process_result_value(self, value, dialect):
        return decrypt_secret(value)


class EncryptedConfigJSON(TypeDecorator):
    """JSON 配置：secret 键写入加密，读取解密。"""

    impl = MySQLJSON
    cache_ok = True

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        return encrypt_config(dict(value))

    def process_result_value(self, value, dialect):
        if value is None:
            return None
        if isinstance(value, str):
            value = json.loads(value)
        if not isinstance(value, dict):
            return value
        return decrypt_config(value)
