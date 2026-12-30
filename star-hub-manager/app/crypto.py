"""源仓密码 / Connector secret 落库加密（Fernet）。

密文前缀 enc:v1:，无前缀视为历史明文（读时透传，写时加密）。
密钥 CREDENTIAL_SECRET，未配则回退 AUTH_SECRET。
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
from functools import lru_cache
from typing import Any

from cryptography.fernet import Fernet, InvalidToken
from sqlalchemy import String, TypeDecorator, text
from sqlalchemy.dialects.mysql import JSON as MySQLJSON
from sqlalchemy.orm import Session

from app.config import get_settings
from app.redact import REDACTED_PLACEHOLDER, is_secret_key

LOG = logging.getLogger("star-hub-manager.crypto")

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


def encrypt_config(cfg: dict[str, Any] | None) -> dict[str, Any]:
    if not cfg:
        return {}
    out: dict[str, Any] = {}
    for key, value in cfg.items():
        if isinstance(value, str) and is_secret_key(str(key)):
            out[key] = encrypt_secret(value)
        else:
            out[key] = value
    return out


def decrypt_config(cfg: dict[str, Any] | None) -> dict[str, Any]:
    if not cfg:
        return {}
    out: dict[str, Any] = {}
    for key, value in cfg.items():
        if isinstance(value, str) and is_secret_key(str(key)):
            out[key] = decrypt_secret(value)
        else:
            out[key] = value
    return out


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


def migrate_plaintext_secrets(db: Session) -> int:
    """把历史明文源仓密码 / connector secret 写成 enc:v1:。走 raw SQL，避开 TypeDecorator。

    仅在加密结果与存量不同才 UPDATE，空串 / *** / 已加密值天然幂等。
    """
    n = 0
    inst_rows = db.execute(text("SELECT name, db_password FROM cdc_instance")).all()
    for name, pw in inst_rows:
        enc = encrypt_secret(pw)
        if enc == pw:
            continue
        db.execute(
            text("UPDATE cdc_instance SET db_password = :p WHERE name = :n"),
            {"p": enc, "n": name},
        )
        n += 1
    conn_rows = db.execute(text("SELECT name, config_json FROM cdc_connector")).all()
    for name, raw in conn_rows:
        cfg = raw
        if isinstance(cfg, str):
            cfg = json.loads(cfg)
        if not isinstance(cfg, dict):
            continue
        enc_cfg = encrypt_config(cfg)
        if enc_cfg == cfg:
            continue
        db.execute(
            text("UPDATE cdc_connector SET config_json = CAST(:c AS JSON) WHERE name = :n"),
            {"c": json.dumps(enc_cfg, ensure_ascii=False), "n": name},
        )
        n += 1
    if n:
        LOG.info("migrated plaintext secrets rows=%s", n)
    return n
