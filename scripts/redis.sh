#!/bin/bash
set -euo pipefail
out=${1:-results/redis}
mkdir -p "$out"
docker compose exec -T redis redis-cli --raw CONFIG GET appendonly maxmemory maxmemory-policy > "$out/config.txt"
if ! diff -u <(printf '%s\n' 'appendonly yes' 'maxmemory 67108864' 'maxmemory-policy noeviction') \
             <(paste -d ' ' - - < "$out/config.txt" | LC_ALL=C sort) >&2; then
    echo "Redis configuration differs from the expected settings (see $out/config.txt)" >&2
    exit 1
fi
docker compose build limiter
docker compose run --rm -T limiter load | tee "$out/load.txt"
docker compose run --rm -T limiter windows | tee "$out/windows.txt"
