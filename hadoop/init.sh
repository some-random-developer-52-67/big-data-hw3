#!/bin/bash
set -euo pipefail
cd /dataset
# Generate uses a fixed seed and stops at the last complete row below 256 MiB.
bytes=268435421
digest=12f965f9f363d986cdb34c5ce458bb1ee5de2a0bf59780240547a7dd24668106
manifest=565f744d46000307189e14d7ae18df9df9b7010907d5c32a4b96460e394520cd
valid_dataset() {
    [[ -f $1 && $(stat -c %s "$1") == "$bytes" ]] &&
        printf '%s  %s\n' "$digest" "$1" "$manifest" "$2" | sha256sum --status -c
}
if ! valid_dataset events.csv manifest.tsv; then
    java -Xmx192m -cp /job/events.jar itmo.highload.Generate events.csv.tmp > manifest.tmp
    valid_dataset events.csv.tmp manifest.tmp
    mv events.csv.tmp events.csv
    mv manifest.tmp manifest.tsv
fi
cat manifest.tsv
echo "$digest  events.csv"
target=/shop/input/events.csv
hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /shop/input
if hdfs dfs -test -d "$target"; then
    echo "Expected a CSV file at $target, found an HDFS directory" >&2
    exit 1
fi
if ! hdfs dfs -test -e "$target" ||
   [[ $(hdfs dfs -stat '%b' "$target") != "$bytes" ]] ||
   [[ $(hdfs dfs -cat "$target" | sha256sum) != "$digest  -" ]]; then
    hdfs dfs -put -f events.csv "$target"
fi
hdfs dfs -setrep -w 3 "$target"
