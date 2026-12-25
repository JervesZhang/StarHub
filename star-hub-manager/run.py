"""star-hub-manager 启动入口：日志写入 logs/ 并按天轮转。"""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
os.chdir(ROOT)

import uvicorn

from app.logging_setup import build_log_config


def main() -> None:
    host = os.environ.get("STARHUB_MANAGER_HOST") or os.environ.get("CDC_MANAGER_HOST", "0.0.0.0")
    raw_port = os.environ.get("STARHUB_MANAGER_PORT") or os.environ.get("CDC_MANAGER_PORT", "8080")
    try:
        port = int(raw_port)
    except ValueError:
        print(f"STARHUB_MANAGER_PORT is not an integer: {raw_port}", file=sys.stderr)
        raise SystemExit(2) from None
    if not (1 <= port <= 65535):
        print(f"STARHUB_MANAGER_PORT out of range: {port}", file=sys.stderr)
        raise SystemExit(2)
    uvicorn.run(
        "app.main:app",
        host=host,
        port=port,
        log_config=build_log_config(),
    )


if __name__ == "__main__":
    main()
