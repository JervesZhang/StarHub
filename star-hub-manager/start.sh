#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"
mkdir -p "$ROOT/logs"
PID_FILE="$ROOT/logs/star-hub-manager.pid"
STARTUP_LOG="$ROOT/logs/startup.log"

if [[ -x "$ROOT/.venv/bin/python" ]]; then
  PYTHON="$ROOT/.venv/bin/python"
elif command -v python3 >/dev/null 2>&1; then
  PYTHON="python3"
else
  PYTHON="python"
fi

if [[ -f "$PID_FILE" ]]; then
  old_pid="$(cat "$PID_FILE" || true)"
  if [[ -n "${old_pid}" ]] && kill -0 "$old_pid" 2>/dev/null; then
    echo "star-hub-manager already running pid=$old_pid"
    exit 1
  fi
  rm -f "$PID_FILE"
fi

if [[ "${1:-}" == "-f" || "${1:-}" == "--fg" || "${1:-}" == "--foreground" ]]; then
  exec "$PYTHON" "$ROOT/run.py"
fi

nohup "$PYTHON" "$ROOT/run.py" >>"$STARTUP_LOG" 2>&1 &
pid=$!
echo "$pid" >"$PID_FILE"
sleep 0.4
if ! kill -0 "$pid" 2>/dev/null; then
  echo "start failed, see $STARTUP_LOG and $ROOT/logs/star-hub-manager.log" >&2
  rm -f "$PID_FILE"
  exit 1
fi
echo "star-hub-manager started pid=$pid log=$ROOT/logs/star-hub-manager.log"
