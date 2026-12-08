#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/lib/insert.sh"
query() { clickhouse-client --password "$CLICKHOUSE_PASSWORD" --query "$1"; }
rows=$(query 'SELECT count() FROM events')
if [[ $rows == 10000000 ]]; then
    echo "Seed already present: $rows rows"
    exit 0
fi
if [[ $rows != 0 ]]; then
    echo "Unexpected events row count: $rows" >&2
    exit 1
fi
# Publish only after a complete insert. An interrupted staging load can be retried.
query 'CREATE TABLE IF NOT EXISTS events_seed AS events'
query 'TRUNCATE TABLE events_seed'
source_rows="
    WITH rand(1) % 100 AS bucket,
         multiIf(bucket < 52, 'view', bucket < 80, 'click',
                 bucket < 92, 'add_to_cart', bucket < 99, 'purchase', 'refund') AS kind,
         if(kind IN ('view','click'), 0, toUInt32(1 + floor(99999 * pow(rand(5) / 4294967296., 3)))) AS cents
    SELECT toDateTime('2026-01-01', 'UTC') + toIntervalSecond(rand(2) % (90 * 86400)) AS event_time,
           kind, 1 + rand(3) % 100000 AS user_id,
           ['DE','FR','IN','JP','RU','US'][1 + rand(4) % 6] AS country, cents
    FROM numbers(10000000)"
query "$(insert_events_sql "$source_rows")"
[[ $(query 'SELECT count() FROM events_seed') == 10000000 ]]
query 'EXCHANGE TABLES events AND events_seed'
query 'DROP TABLE events_seed'
