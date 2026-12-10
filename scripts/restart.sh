#!/bin/bash
set -euo pipefail
out=${1:-results/restart}
mkdir -p "$out"
run() { docker compose exec -T runner "$@"; }
rcli() { docker compose exec -T redis redis-cli --raw "$@"; }
ch() { docker compose exec -T clickhouse clickhouse-client --host clickhouse --password hw3-admin-local --query "$1"; }
probe="hw3:restart:$(date +%s):$$"
snapshot() {
    ch "SELECT toYYYYMM(event_time), count(), sum(cityHash64(event_time, event_type, user_id, country, amount))
        FROM events GROUP BY 1 ORDER BY 1" > "$out/$1-clickhouse.tsv"
    run hdfs dfs -stat '%b %Y %o %r' /shop/input/events.csv > "$out/$1-hdfs-stat.txt"
    run bash -o pipefail -c 'hdfs dfs -cat /shop/input/events.csv | sha256sum' > "$out/$1-hdfs.sha256"
    run hdfs fsck /shop/input/events.csv -files -blocks -locations > "$out/$1-fsck.txt"
    rcli GET "$probe" > "$out/$1-redis.txt"
}
rcli SET "$probe" persisted EX 900 | grep -qx OK
snapshot before
docker compose stop
docker compose up -d
docker compose wait hdfs-init
for ((i=0; i<90; i++)); do
    if [[ $(ch 'SELECT count() FROM events' 2>/dev/null) == 10000000 ]]; then break; fi
    sleep 2
done
snapshot after
for part in clickhouse.tsv hdfs-stat.txt hdfs.sha256 redis.txt; do
    diff -u "$out/before-$part" "$out/after-$part"
done
grep -qx persisted "$out/after-redis.txt"
grep -Eq 'Under-replicated blocks:[[:space:]]+0 ' "$out/after-fsck.txt"
grep -qx 'Status: HEALTHY' "$out/after-fsck.txt"
awk '{ rows += $2 } END { exit !(NR == 3 && rows == 10000000) }' "$out/after-clickhouse.tsv"
container=$(docker compose ps -q clickhouse)
started=$(docker inspect -f '{{.State.StartedAt}}' "$container")
docker logs --since "$started" --timestamps "$container" 2>&1 |
    grep -E '^[^ ]+ Seed already present: 10000000 rows$' > "$out/seed.txt"
printf 'StartedAt %s\n' "$started" >> "$out/seed.txt"
cat "$out/seed.txt"
echo 'Verified HDFS size, mtime, block size, replication, SHA-256; monthly row counts and fingerprints; Redis probe.'
