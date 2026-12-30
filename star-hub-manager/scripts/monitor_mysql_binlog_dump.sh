#!/usr/bin/env bash
# Periodically observe the Binlog Dump session owned by the configured MySQL
# account. This script is read-only and does not start another replication
# stream.
#===============================================
# mysql_config_editor set \
#   --login-path=cdcdiag \
#   --host='<RDS公网域名>' \
#   --port=3306 \
#   --user='luteos_etl' \
#   --password
#===============================================
# chmod +x monitor_mysql_binlog_dump.sh
# nohup env \
#   MYSQL_LOGIN_PATH=cdcdiag \
#   INTERVAL_SEC=5 \
#   QUERY_TIMEOUT_SEC=5 \
#   LOG_DIR=/opt/star-hub-manager/logs \
#   ./monitor_mysql_binlog_dump.sh \
#   >/opt/star-hub-manager/logs/binlog-dump-monitor.out 2>&1 &
# echo $! > /opt/star-hub-manager/logs/binlog-dump-monitor.pid
#===============================================
# kill "$(cat /opt/star-hub-manager/logs//mysql-binlog-dump-monitor.pid)"
# rm -f /opt/star-hub-manager/logs//mysql-binlog-dump-monitor.pid
#===============================================

set -u
set -o pipefail

MYSQL_LOGIN_PATH="${MYSQL_LOGIN_PATH:-cdcdiag}"
INTERVAL_SEC="${INTERVAL_SEC:-5}"
QUERY_TIMEOUT_SEC="${QUERY_TIMEOUT_SEC:-5}"
LOG_DIR="${LOG_DIR:-./mysql-binlog-dump-monitor}"

if ! command -v mysql >/dev/null 2>&1; then
  echo "ERROR: mysql client was not found in PATH" >&2
  exit 1
fi

if command -v timeout >/dev/null 2>&1; then
  MYSQL_COMMAND=(timeout "${QUERY_TIMEOUT_SEC}s" mysql)
else
  MYSQL_COMMAND=(mysql)
  echo "WARN: timeout command not found; QUERY_TIMEOUT_SEC will not take effect" >&2
fi

mkdir -p "$LOG_DIR"

SQL=$(cat <<'SQL'
SELECT
    NOW(6) AS sample_time,
    ID,
    USER,
    HOST,
    DB,
    COMMAND,
    TIME,
    STATE,
    LEFT(INFO, 200) AS info
FROM information_schema.PROCESSLIST
WHERE COMMAND LIKE 'Binlog Dump%'
  AND USER = SUBSTRING_INDEX(CURRENT_USER(), '@', 1)
ORDER BY ID;
SQL
)

printf 'Monitoring MySQL Binlog Dump session: login-path=%s interval=%ss log-dir=%s\n' \
  "$MYSQL_LOGIN_PATH" "$INTERVAL_SEC" "$LOG_DIR"
printf 'Stop with Ctrl+C.\n'

previous_ids="__INITIAL__"
previous_query_ok=1

write_event() {
  local level="$1"
  local event="$2"
  local detail="$3"
  local event_file="$LOG_DIR/binlog-dump-events.log"

  printf '%s\t%s\t%s\t%s\n' "$(date '+%Y-%m-%dT%H:%M:%S%z')" "$level" "$event" "$detail" \
    | tee -a "$event_file"
}

trap 'write_event INFO MONITOR_STOPPED "signal received"; exit 0' INT TERM
write_event INFO MONITOR_STARTED \
  "login_path=$MYSQL_LOGIN_PATH interval_sec=$INTERVAL_SEC query_timeout_sec=$QUERY_TIMEOUT_SEC"

while true; do
  client_time="$(date '+%Y-%m-%dT%H:%M:%S%z')"
  daily_file="$LOG_DIR/binlog-dump-$(date +%F).tsv"

  if [[ ! -f "$daily_file" ]]; then
    printf 'client_time\tquery_status\tsample_time\tid\tuser\thost\tdb\tcommand\ttime_sec\tstate\tinfo\n' \
      >> "$daily_file"
  fi

  output="$("${MYSQL_COMMAND[@]}" \
    --login-path="$MYSQL_LOGIN_PATH" \
    --batch \
    --raw \
    --skip-column-names \
    --connect-timeout="$QUERY_TIMEOUT_SEC" \
    --execute="$SQL" 2>&1)"
  rc=$?

  if [[ $rc -ne 0 ]]; then
    error_one_line="$(printf '%s' "$output" | tr '\t\r\n' '   ')"
    printf '%s\tQUERY_FAILED\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\t%s\n' \
      "$client_time" "$error_one_line" >> "$daily_file"

    if [[ $previous_query_ok -eq 1 ]]; then
      write_event ERROR QUERY_FAILED "rc=$rc error=$error_one_line"
    fi
    previous_query_ok=0
  else
    if [[ $previous_query_ok -eq 0 ]]; then
      write_event INFO QUERY_RECOVERED "MySQL diagnostic query succeeded again"
    fi
    previous_query_ok=1

    if [[ -z "$output" ]]; then
      printf '%s\tNO_BINLOG_DUMP\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\n' \
        "$client_time" >> "$daily_file"

      if [[ "$previous_ids" != "" ]]; then
        write_event WARN BINLOG_DUMP_DISAPPEARED "previous_ids=$previous_ids"
      fi
      previous_ids=""
    else
      while IFS= read -r row; do
        printf '%s\tOK\t%s\n' "$client_time" "$row" >> "$daily_file"
      done <<< "$output"

      current_ids="$(printf '%s\n' "$output" | awk -F '\t' '{print $2}' | sort -n | paste -sd, -)"
      if [[ "$previous_ids" == "" ]]; then
        write_event INFO BINLOG_DUMP_REAPPEARED "current_ids=$current_ids"
      elif [[ "$previous_ids" != "__INITIAL__" && "$current_ids" != "$previous_ids" ]]; then
        write_event WARN BINLOG_DUMP_IDS_CHANGED \
          "previous_ids=$previous_ids current_ids=$current_ids"
      elif [[ "$previous_ids" == "__INITIAL__" ]]; then
        write_event INFO BINLOG_DUMP_FOUND "current_ids=$current_ids"
      fi
      previous_ids="$current_ids"
    fi
  fi

  sleep "$INTERVAL_SEC"
done
