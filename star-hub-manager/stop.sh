#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
PID_FILE="$ROOT/logs/star-hub-manager.pid"

if [[ ! -f "$PID_FILE" ]]; then
  echo "star-hub-manager not running (no pid file)"
  exit 1
fi

pid="$(cat "$PID_FILE")"
if [[ -z "$pid" ]]; then
  rm -f "$PID_FILE"
  echo "star-hub-manager not running (empty pid file)"
  exit 1
fi

if ! kill -0 "$pid" 2>/dev/null; then
  rm -f "$PID_FILE"
  echo "star-hub-manager not running (stale pid=$pid)"
  exit 1
fi

kill "$pid" 2>/dev/null || true
for _ in $(seq 1 20); do
  kill -0 "$pid" 2>/dev/null || break
  sleep 0.25
done
if kill -0 "$pid" 2>/dev/null; then
  kill -9 "$pid" 2>/dev/null || true
fi
rm -f "$PID_FILE"
echo "star-hub-manager stopped pid=$pid"
