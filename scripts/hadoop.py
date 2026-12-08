"""Run from the checkout root. The optional argument selects the parent directory for new runs."""
import re
import signal
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

run_id = uuid4().hex
OUT = Path(sys.argv[1] if len(sys.argv) > 1 else "results/hadoop") / run_id
OUT.mkdir(parents=True)
print(f"Run directory: {OUT}", flush=True)
INPUT = "/shop/input/events.csv"
RUN = "/shop/runs/" + run_id
COMPOSE = ["docker", "compose"]


termination_requested = False


def remember_termination(signum, frame):
    global termination_requested
    termination_requested = True


def check_termination():
    if termination_requested:
        raise SystemExit(128 + signal.SIGTERM)


def runner(*args):
    return subprocess.check_output(COMPOSE + ["exec", "-T", "runner", *args], text=True)


def save(name, value):
    (OUT / name).write_text(value)
    return value


def fsck(stage):
    report = save(stage + "-fsck.txt", runner("hdfs", "fsck", INPUT, "-files", "-blocks", "-locations"))
    if "Status: HEALTHY" not in report:
        raise RuntimeError(f"Unhealthy input: see {stage}-fsck.txt")
    return report


def block_replicas(report):
    return {block: int(count) for block, count in
            re.findall(r'(blk_-?\d+_\d+) len=\d+ Live_repl=(\d+)', report)}


def fsck_count(report, field):
    match = re.search(rf"^\s*{re.escape(field)}:\s*(\d+)", report, re.MULTILINE)
    if not match:
        raise ValueError(f"Missing fsck field: {field}")
    return int(match.group(1))


def wait_replicas(stage, expected):
    deadline = time.monotonic() + 180
    while True:
        report = fsck(stage)
        if block_replicas(report) == expected:
            return report
        if time.monotonic() > deadline:
            raise RuntimeError(f"Timed out waiting for expected block replicas: see {stage}-fsck.txt")
        time.sleep(2)


def wait_nodes(count, stage):
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        report = runner("hdfs", "dfsadmin", "-report")
        if f"Live datanodes ({count}):" in report:
            save(stage + "-nodes.txt", report)
            return
        time.sleep(2)
    raise RuntimeError(f"Timed out waiting for {count} live DataNodes")


def job(label, mode):
    print(f"Running MapReduce: {label}", flush=True)
    output = f"{RUN}/{label}"
    command = ["hadoop", "jar", "/job/events.jar", "itmo.highload.EventJob", INPUT, output, mode]
    with (OUT / (label + ".log")).open("w") as log:
        proc = subprocess.run(COMPOSE + ["exec", "-T", "runner", *command],
                              stdout=subprocess.PIPE, stderr=log, text=True, check=True)
    counters = dict(line.split("\t") for line in proc.stdout.splitlines()
                    if line.startswith(("MAP_OUTPUT_RECORDS\t", "REDUCE_INPUT_RECORDS\t", "BAD_ROWS\t")))
    rows = save(label + "-aggregates.tsv", runner("hdfs", "dfs", "-cat", output + "/part-r-00000"))
    save(label + "-counters.tsv", "".join(f"{key}\t{value}\n" for key, value in counters.items()))
    if sorted(rows.splitlines()) != expected_rows or int(counters["BAD_ROWS"]) != expected_bad:
        raise RuntimeError(f"{label} differs from generator manifest")
    return counters


manifest = save("manifest.tsv", runner("cat", "/dataset/manifest.tsv")).splitlines()
expected_rows = sorted(manifest[2:])
expected_bad = int(manifest[1].split()[1])
source = save("source.sha256", runner("sha256sum", "/dataset/events.csv")).split()[0]
wait_nodes(3, "before")
before = fsck("before")
initial_replicas = block_replicas(before)
if len(initial_replicas) < 2 or set(initial_replicas.values()) != {3}:
    raise RuntimeError("Expected multiple blocks with three live replicas each: see before-fsck.txt")
outage_replicas = dict.fromkeys(initial_replicas, 2)
expected_map = sum(int(row.split()[1]) for row in expected_rows)
plain = job("plain", "plain")
combined = job("combiner", "combiner")

previous_handler = signal.signal(signal.SIGTERM, remember_termination)
try:
    start = time.monotonic()
    previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})
    try:
        subprocess.run(COMPOSE + ["stop", "dn3"], check=True)
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
    check_termination()
    wait_nodes(2, "outage")
    detected = time.monotonic() - start
    outage = fsck("outage")
    check_termination()
    settled = wait_replicas("outage-settled", outage_replicas)
    check_termination()
    digest = save("outage.sha256", runner("bash", "-o", "pipefail", "-c",
                                         f"hdfs dfs -cat {INPUT} | sha256sum")).split()[0]
    if digest != source:
        raise RuntimeError("SHA-256 differs after reading the entire HDFS input")
    check_termination()
    degraded = job("outage", "combiner")
    for label, counters in (("plain", plain), ("combiner", combined), ("outage", degraded)):
        if int(counters["MAP_OUTPUT_RECORDS"]) != expected_map:
            raise RuntimeError(f"{label}: map output differs from manifest")
    plain_reduce = int(plain["REDUCE_INPUT_RECORDS"])
    if plain_reduce != expected_map or any(
        not 0 < int(counters["REDUCE_INPUT_RECORDS"]) < plain_reduce for counters in (combined, degraded)
    ):
        raise RuntimeError("Combiner did not reduce reducer input on this dataset")
    end_outage = fsck("outage-end")
    if (fsck_count(end_outage, "Number of data-nodes") != 2
            or block_replicas(end_outage) != outage_replicas
            or fsck_count(end_outage, "Under-replicated blocks") != len(outage_replicas)
            or fsck_count(end_outage, "Missing blocks") != 0):
        raise RuntimeError("Expected two live DataNodes and two replicas of every input block "
                           "at the end of MapReduce: see outage-end-fsck.txt")
finally:
    subprocess.run(COMPOSE + ["start", "dn3"], check=True)
    wait_nodes(3, "recovered")
    recovered = wait_replicas("recovered", initial_replicas)

signal.signal(signal.SIGTERM, previous_handler)
check_termination()
reports = (("before", before), ("outage", outage), ("outage-settled", settled),
           ("outage-end", end_outage), ("recovered", recovered))
states = ["stage\tlive_nodes\tblocks\tmin_live_replicas\tunder_replicated\tmissing_blocks"]
for name, report in reports:
    copies = block_replicas(report).values()
    states.append("\t".join(map(str, (name, fsck_count(report, "Number of data-nodes"), len(copies),
                                     min(copies), fsck_count(report, "Under-replicated blocks"),
                                     fsck_count(report, "Missing blocks")))))
print(save("states.tsv", "\n".join(states) + "\n"))
print(save("comparison.tsv", "counter\tplain\tcombiner\toutage\n" + "".join(
    f"{key}\t{plain[key]}\t{combined[key]}\t{degraded[key]}\n" for key in plain)))
print(save("verification.txt", f"NameNode reports 2 live nodes after {detected:.1f} s (includes stop and polling).\n"
           f"Full HDFS read during outage: SHA-256 {digest}\n"
           "All three jobs match generator totals and malformed row count.\n"))
