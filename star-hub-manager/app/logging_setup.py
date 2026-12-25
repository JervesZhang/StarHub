"""star-hub-manager 日志：写入 logs/star-hub-manager.log，按天轮转。"""

from __future__ import annotations

import logging
import sys
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path

APP_ROOT = Path(__file__).resolve().parent.parent
LOG_DIR = APP_ROOT / "logs"
LOG_FILE = LOG_DIR / "star-hub-manager.log"
LOG_BACKUP_COUNT = 30
LOG_FORMAT = "%(asctime)s %(levelname)s [%(name)s] %(message)s"
_UVICORN_LOGGERS = ("uvicorn", "uvicorn.error", "uvicorn.access")


def ensure_log_dir() -> Path:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    return LOG_DIR


def _rotating_file_handler() -> TimedRotatingFileHandler:
    handler = TimedRotatingFileHandler(
        filename=str(LOG_FILE),
        when="midnight",
        interval=1,
        backupCount=LOG_BACKUP_COUNT,
        encoding="utf-8",
    )
    handler.suffix = "%Y-%m-%d"
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    handler.setLevel(logging.INFO)
    return handler


def _has_our_file_handler(logger: logging.Logger) -> bool:
    target = LOG_FILE.resolve()
    for handler in logger.handlers:
        base = getattr(handler, "baseFilename", None)
        if base and Path(base).resolve() == target:
            return True
    return False


def build_log_config() -> dict:
    """uvicorn.run(log_config=...) 用，多 logger 共用同一文件 handler。"""
    ensure_log_dir()
    filename = str(LOG_FILE)
    return {
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {
            "default": {
                "format": LOG_FORMAT,
            },
        },
        "handlers": {
            "console": {
                "class": "logging.StreamHandler",
                "formatter": "default",
                "stream": "ext://sys.stdout",
            },
            "file": {
                "class": "logging.handlers.TimedRotatingFileHandler",
                "formatter": "default",
                "filename": filename,
                "when": "midnight",
                "interval": 1,
                "backupCount": LOG_BACKUP_COUNT,
                "encoding": "utf-8",
            },
        },
        "loggers": {
            "uvicorn": {
                "handlers": ["console", "file"],
                "level": "INFO",
                "propagate": False,
            },
            "uvicorn.error": {
                "handlers": ["console", "file"],
                "level": "INFO",
                "propagate": False,
            },
            "uvicorn.access": {
                "handlers": ["console", "file"],
                "level": "INFO",
                "propagate": False,
            },
            "cdc-manager": {
                "handlers": ["console", "file"],
                "level": "INFO",
                "propagate": False,
            },
            "star-hub-manager": {
                "handlers": ["console", "file"],
                "level": "INFO",
                "propagate": False,
            },
            "httpx": {
                "handlers": ["console", "file"],
                "level": "WARNING",
                "propagate": False,
            },
        },
        "root": {
            "handlers": ["console", "file"],
            "level": "INFO",
        },
    }


def setup_logging() -> None:
    """直接 uvicorn 启动时的兜底：补按天轮转文件 handler，避免重复挂载。"""
    ensure_log_dir()
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if _has_our_file_handler(root):
        return

    file_handler = _rotating_file_handler()
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(logging.Formatter(LOG_FORMAT))
    console.setLevel(logging.INFO)

    has_console = any(
        isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler)
        for h in root.handlers
    )
    if not has_console:
        root.addHandler(console)
    root.addHandler(file_handler)

    for name in _UVICORN_LOGGERS:
        logger = logging.getLogger(name)
        logger.setLevel(logging.INFO)
        if not _has_our_file_handler(logger):
            logger.addHandler(file_handler)
    logging.getLogger("httpx").setLevel(logging.WARNING)
