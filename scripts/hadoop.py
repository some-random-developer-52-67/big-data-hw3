"""Run from the checkout root. The optional argument selects the evidence directory."""
import re
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

OUT = Path(sys.argv[1] if len(sys.argv) > 1 else "results/hadoop")
OUT.mkdir(parents=True, exist_ok=True)
INPUT = "/shop/input/events.csv"
RUN = "/shop/runs/" + uuid4().hex[:12]
COMPOSE = ["docker", "compose"]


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


def replicas(report):
    return [int(n) for n in re.findall(r'Live_repl=(\d+)', report)]


def wait_replicas(stage, count, blocks):
    deadline = time.monotonic() + 180
    while True:
        report = fsck(stage)
        if replicas(report) == [count] * blocks:
            return report
        if time.monotonic() > deadline:
            raise RuntimeError(f"Timed out waiting for {count} live replicas per block")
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
blocks = len(replicas(before))
assert blocks > 1 and replicas(before) == [3] * blocks
plain = job("plain", "plain")
combined = job("combiner", "combiner")

try:
    start = time.monotonic()
    subprocess.run(COMPOSE + ["stop", "dn3"], check=True)
    wait_nodes(2, "outage")
    detected = time.monotonic() - start
    outage = fsck("outage")
    settled = wait_replicas("outage-settled", 2, blocks)
    digest = save("outage.sha256", runner("bash", "-o", "pipefail", "-c",
                                         f"hdfs dfs -cat {INPUT} | sha256sum")).split()[0]
    if digest != source:
        raise RuntimeError("SHA-256 differs after reading the entire HDFS input")
    degraded = job("outage", "combiner")
    end_outage = fsck("outage-end")
finally:
    subprocess.run(COMPOSE + ["start", "dn3"], check=True)
    wait_nodes(3, "recovered")
    recovered = wait_replicas("recovered", 3, blocks)

reports = (("before", before), ("outage", outage), ("outage-settled", settled),
           ("outage-end", end_outage), ("recovered", recovered))
states = ["stage\tlive_nodes\tblocks\tmin_live_replicas\tunder_replicated\tmissing_blocks"]
for name, report in reports:
    def field(key):
        return re.search(key + r":\s*(\d+)", report).group(1)
    states.append("\t".join((name, field("Number of data-nodes"), str(len(replicas(report))),
                             str(min(replicas(report))), field("Under-replicated blocks"), field("Missing blocks"))))
print(save("states.tsv", "\n".join(states) + "\n"))
print(save("comparison.tsv", "counter\tplain\tcombiner\toutage\n" + "".join(
    f"{key}\t{plain[key]}\t{combined[key]}\t{degraded[key]}\n" for key in plain)))
print(save("verification.txt", f"NameNode reports 2 live nodes after {detected:.1f} s (includes stop and polling).\n"
           f"Full HDFS read during outage: SHA-256 {digest}\n"
           "All three jobs match generator totals and malformed row count.\n"))
