#!/bin/bash
set -euo pipefail
out=${1:-results/clickhouse}
mkdir -p "$out"
admin() {
    docker compose exec -T clickhouse clickhouse-client --user default --password hw3-admin-local "$@"
}
reader() {
    docker compose exec -T clickhouse clickhouse-client --user analyst_ro --password hw3-reader-local "$@"
}
check_row() {
    local file=$1 expected=$2 actual
    actual=$(tail -n +2 "$file")
    if [[ $actual != "$expected" ]]; then
        printf 'Unexpected settings in %s\nExpected: %s\nActual:   %s\n' "$file" "$expected" "$actual" >&2
        return 1
    fi
}
reader --query "SELECT currentUser(), getSetting('readonly'), getSetting('max_memory_usage'),
   getSetting('max_execution_time')" --format TSVWithNames > "$out/profile.tsv"
check_row "$out/profile.tsv" $'analyst_ro\t1\t2000000000\t30'
admin --query 'SHOW CREATE QUOTA analyst_hourly' > "$out/quota.txt"
reader --query "SELECT quota_name, quota_key, duration, max_queries
   FROM system.quota_usage WHERE duration = 3600" --format TSVWithNames > "$out/quota-usage.tsv"
check_row "$out/quota-usage.tsv" $'analyst_hourly\tanalyst_ro\t3600\t100'

source clickhouse/init/lib/insert.sh
fixture="SELECT toDateTime('2026-01-01', 'UTC') AS event_time, 'purchase' AS kind,
                1 AS user_id, 'RU' AS country, toUInt32(115) AS cents"
admin --multiquery --format TSVWithNames --query "
    CREATE TEMPORARY TABLE events_seed AS default.events ENGINE = Memory;
    $(insert_events_sql "$fixture");
    SELECT version() AS version, 115 AS cents, amount FROM events_seed" > "$out/cents.tsv"
if ! awk -F '\t' 'NR == 2 { ok = $2 == 115 && $3 == "1.15" } END { exit !(NR == 2 && ok) }' "$out/cents.tsv"; then
    echo "Expected 115 cents to be stored as 1.15, got:" >&2
    cat "$out/cents.tsv" >&2
    exit 1
fi
for q in hourly top quantiles; do
    reader --format TSVWithNames < "clickhouse/queries/$q.sql" > "$out/$q.tsv"
    if [[ $(wc -l < "$out/$q.tsv") -lt 2 ]]; then
        echo "Query $q returned no data rows (see $out/$q.tsv)" >&2
        exit 1
    fi
done
reader --query "EXPLAIN indexes=1 $(cat clickhouse/queries/top.sql)" > "$out/purchase-plan.txt"
admin --query 'SHOW CREATE USER analyst_ro' > "$out/user.txt"
admin --query 'SHOW GRANTS FOR analyst_ro' > "$out/grants.txt"
admin --query "SELECT event_type, count() AS events, min(amount), max(amount),
   countIf(event_type IN ('view', 'click') AND amount != 0) AS invalid_amounts
   FROM events GROUP BY event_type ORDER BY event_type" --format TSVWithNames > "$out/types.tsv"
admin --query "SELECT toYYYYMM(event_time) AS month, count() AS events,
   min(event_time), max(event_time), min(user_id), max(user_id), uniqExact(user_id),
   sum(cityHash64(event_time, event_type, user_id, country, amount)) AS fingerprint
   FROM events GROUP BY month ORDER BY month" --format TSVWithNames > "$out/dataset.tsv"
admin --query "SELECT partition, sum(rows) AS rows, sum(bytes_on_disk) AS bytes_on_disk
   FROM system.parts WHERE active AND database='default' AND table='events'
   GROUP BY partition ORDER BY partition" --format TSVWithNames > "$out/storage.tsv"
admin --query 'SHOW CREATE TABLE events' > "$out/events-ddl.txt"
if docker compose exec -T clickhouse env -u CLICKHOUSE_PASSWORD clickhouse-client --user default \
    --query 'SELECT 1' > "$out/default-password-check.txt" 2>&1; then
    echo "Unexpected access with an empty default password" >&2
    exit 1
fi
grep -q AUTHENTICATION_FAILED "$out/default-password-check.txt"
if reader --query "INSERT INTO events SELECT * FROM events LIMIT 0" > "$out/write-probe.txt" 2>&1; then
    echo "Unexpected write permission" >&2
    exit 1
fi
grep -Eq 'READONLY|ACCESS_DENIED' "$out/write-probe.txt"
cat "$out/dataset.tsv" "$out/profile.tsv"
