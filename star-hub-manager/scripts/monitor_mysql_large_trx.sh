#!/usr/bin/env bash
#===============================================
# mysql_config_editor set \
#   --login-path=cdcdiag \
#   --host='<RDS公网域名>' \
#   --port=3306 \
#   --user='luteos_etl' \
#   --password
#===============================================
# chmod +x monitor_mysql_large_trx.sh
# nohup env \
#   MYSQL_LOGIN_PATH=cdcdiag \
#   INTERVAL_SEC=5 \
#   QUERY_TIMEOUT_SEC=5 \
#   LOG_DIR=/opt/star-hub-manager/logs \
#   ./monitor_mysql_large_trx.sh \
#   >/opt/star-hub-manager/logs/large-trx-monitor.out 2>&1 &
# echo $! > /opt/star-hub-manager/logs/large-trx-monitor.pid
#===============================================
# kill "$(cat /opt/star-hub-manager/logs/mysql-large-trx-monitor.pid)"
# rm -f /opt/star-hub-manager/logs/mysql-large-trx-monitor.pid
#===============================================

set -u
set -o pipefail

MYSQL_LOGIN_PATH="${MYSQL_LOGIN_PATH:-cdcdiag}"
INTERVAL_SEC="${INTERVAL_SEC:-5}"
QUERY_TIMEOUT_SEC="${QUERY_TIMEOUT_SEC:-5}"
LOG_DIR="${LOG_DIR:-./logs}"

mkdir -p "$LOG_DIR"

SQL=$(cat <<'SQL'
SELECT
    NOW(6) AS sample_time,
    t.trx_id,
    t.trx_state,
    t.trx_started,
    TIMESTAMPDIFF(SECOND, t.trx_started, NOW()) AS trx_age_sec,
    t.trx_weight,
    t.trx_rows_locked,
    t.trx_rows_modified,
    t.trx_tables_in_use,
    t.trx_tables_locked,
    t.trx_mysql_thread_id,
    COALESCE(p.USER, 'NULL') AS process_user,
    COALESCE(p.HOST, 'NULL') AS process_host,
    COALESCE(p.DB, 'NULL') AS process_db,
    COALESCE(p.COMMAND, 'NULL') AS process_command,
    COALESCE(p.TIME, 0) AS process_time_sec,
    COALESCE(p.STATE, 'NULL') AS process_state,
    REPLACE(
        REPLACE(
            LEFT(COALESCE(t.trx_query, p.INFO, ''), 500),
            '\t',
            ' '
        ),
        '\n',
        ' '
    ) AS current_sql
FROM information_schema.innodb_trx t
LEFT JOIN information_schema.PROCESSLIST p
       ON p.ID = t.trx_mysql_thread_id
ORDER BY
    t.trx_rows_modified DESC,
    trx_age_sec DESC;
SQL
)

echo "Monitoring MySQL active transactions..."
echo "login-path=$MYSQL_LOGIN_PATH interval=${INTERVAL_SEC}s log-dir=$LOG_DIR"

while true; do
    client_time="$(date '+%Y-%m-%dT%H:%M:%S%z')"
    daily_file="$LOG_DIR/large-trx-$(date +%F).tsv"
    event_file="$LOG_DIR/large-trx-events.log"

    if [[ ! -f "$daily_file" ]]; then
        printf '%s\n' \
          $'client_time\tquery_status\tsample_time\ttrx_id\ttrx_state\ttrx_started\ttrx_age_sec\ttrx_weight\ttrx_rows_locked\ttrx_rows_modified\ttrx_tables_in_use\ttrx_tables_locked\tthread_id\tuser\thost\tdb\tcommand\tprocess_time_sec\tstate\tcurrent_sql' \
          >> "$daily_file"
    fi

    output="$(
        timeout "${QUERY_TIMEOUT_SEC}s" \
        mysql \
          --login-path="$MYSQL_LOGIN_PATH" \
          --batch \
          --raw \
          --skip-column-names \
          --connect-timeout="$QUERY_TIMEOUT_SEC" \
          --execute="$SQL" 2>&1
    )"
    rc=$?

    if [[ $rc -ne 0 ]]; then
        error="$(printf '%s' "$output" | tr '\t\r\n' '   ')"

        printf '%s\tQUERY_FAILED\t%s\n' \
          "$client_time" "$error" >> "$daily_file"

        printf '%s\tERROR\tQUERY_FAILED\trc=%s error=%s\n' \
          "$client_time" "$rc" "$error" >> "$event_file"

    elif [[ -z "$output" ]]; then
        # 当前没有活动中的 InnoDB 事务
        printf '%s\tNO_ACTIVE_TRX\n' \
          "$client_time" >> "$daily_file"

    else
        while IFS= read -r row; do
            printf '%s\tOK\t%s\n' \
              "$client_time" "$row" >> "$daily_file"

            age_sec="$(printf '%s' "$row" | awk -F '\t' '{print $5}')"
            rows_modified="$(printf '%s' "$row" | awk -F '\t' '{print $8}')"
            trx_id="$(printf '%s' "$row" | awk -F '\t' '{print $2}')"
            thread_id="$(printf '%s' "$row" | awk -F '\t' '{print $10}')"

            age_sec="${age_sec:-0}"
            rows_modified="${rows_modified:-0}"

            # 大事务：修改超过 10 万行
            if [[ "$rows_modified" =~ ^[0-9]+$ ]] &&
               (( rows_modified >= 100000 )); then
                printf '%s\tWARN\tLARGE_TRANSACTION\ttrx_id=%s thread_id=%s age_sec=%s rows_modified=%s\n' \
                  "$client_time" \
                  "$trx_id" \
                  "$thread_id" \
                  "$age_sec" \
                  "$rows_modified" >> "$event_file"
            fi

            # 长事务：持续超过 5 分钟
            if [[ "$age_sec" =~ ^[0-9]+$ ]] &&
               (( age_sec >= 300 )); then
                printf '%s\tWARN\tLONG_TRANSACTION\ttrx_id=%s thread_id=%s age_sec=%s rows_modified=%s\n' \
                  "$client_time" \
                  "$trx_id" \
                  "$thread_id" \
                  "$age_sec" \
                  "$rows_modified" >> "$event_file"
            fi
        done <<< "$output"
    fi

    sleep "$INTERVAL_SEC"
done