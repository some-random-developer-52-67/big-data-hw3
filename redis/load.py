import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import perf_counter, sleep
from uuid import uuid4

import redis


WINDOW_SECONDS = 5
WINDOW_MS = 1000 * WINDOW_SECONDS


class Window:
    def __init__(self):
        self.earliest_expiry = None
        self.latest_expiry = None

    def matches(self, count, ttl, sent, received):
        if count == 1:
            previous_expired = self.earliest_expiry is None or received >= self.earliest_expiry
            self.earliest_expiry = sent + WINDOW_SECONDS
            self.latest_expiry = received + WINDOW_SECONDS
            return previous_expired and abs(ttl - WINDOW_MS) <= 100

        if self.latest_expiry is None or sent > self.latest_expiry:
            return False
        # Redis reads PTTL between send and receive, against the original expiry.
        minimum = (self.earliest_expiry - received) * 1000
        maximum = (self.latest_expiry - sent) * 1000
        return 0 <= ttl <= WINDOW_MS and minimum - 100 <= ttl <= maximum + 100


def main():
    parser = argparse.ArgumentParser(description="Exercise the per-client Redis rate limit")
    parser.add_argument("scenario", choices=["load", "windows"])
    args = parser.parse_args()
    client = redis.Redis(host="redis", socket_timeout=3, socket_connect_timeout=3)
    limiter = client.register_script(Path(__file__).with_name("limit.lua").read_text())
    prefix = f"rate:{uuid4().hex}:"

    def request(name, window):
        sent = perf_counter()
        admitted, count, ttl = limiter(keys=[prefix + str(name)], args=[10, WINDOW_SECONDS])
        return admitted, count, ttl, window.matches(count, ttl, sent, perf_counter())

    if args.scenario == "load":
        clients, per_client = 40, 200
        operations = clients * per_client

        def run_client(name):
            allowed = denied = errors = windows = previous = 0
            valid = True
            window = Window()
            for _ in range(per_client):
                try:
                    admitted, count, _, valid_ttl = request(name, window)
                except redis.RedisError:
                    errors += 1
                    continue
                valid &= valid_ttl
                if count == 1:
                    windows += 1
                    previous = 0
                valid &= count == previous + 1 and admitted == int(count <= 10)
                previous = count
                allowed += admitted
                denied += 1 - admitted
            return allowed, denied, errors, windows, valid

        print(f"clients={clients}  requests/client={per_client}  operations={operations}", flush=True)
        print(f"limit=10  window={WINDOW_SECONDS}s  workers=40  one key per client", flush=True)
        start = perf_counter()
        with ThreadPoolExecutor(max_workers=clients) as workers:
            results = list(workers.map(run_client, range(clients)))
        elapsed = perf_counter() - start
        print("client  allowed  denied  errors  windows  check")
        passed = True
        for name, (allowed, denied, errors, windows, valid) in enumerate(results):
            valid &= errors == 0 and windows > 0 and allowed > 0 and allowed + denied == per_client
            if elapsed < WINDOW_SECONDS:
                valid &= (allowed, denied, windows) == (10, 190, 1)
            passed &= valid
            print(f"{name:6}  {allowed:7}  {denied:6}  {errors:6}  {windows:7}  {'ok' if valid else 'FAIL'}")
        allowed, denied, errors = (sum(row[i] for row in results) for i in range(3))
        print(f"allowed={allowed}  denied={denied}  redis_errors={errors}")
        print(f"elapsed={elapsed:.4f}s  operations/s={operations / elapsed:.1f}")
        if not passed:
            raise SystemExit(1)
        return

    def checked_request(name, window, display=True):
        admitted, count, ttl, valid_ttl = request(name, window)
        if display:
            verdict = "ALLOW" if admitted else "DENY"
            print(f"{name:6}  {count:5}  {verdict:6}  {ttl:6} ms")
        if not valid_ttl:
            raise SystemExit(f"{name} request {count}: PTTL {ttl} ms is inconsistent with the {WINDOW_SECONDS} s window")
        return admitted, count, ttl

    print("client  count  result    PTTL")
    alice = Window()
    first = checked_request("alice", alice)
    assert first[:2] == (1, 1)
    deadline = alice.latest_expiry + 0.1
    sleep(0.35)
    for _ in range(8):
        result = checked_request("alice", alice, display=False)
        assert result[0] == 1
    tenth = checked_request("alice", alice)
    assert tenth[:2] == (1, 10)
    denied = checked_request("alice", alice)
    other = checked_request("bob", Window())
    assert denied[:2] == (0, 11) and 0 < denied[2] < first[2]
    assert other[:2] == (1, 1)
    print(f"Checking expiry after the expected {WINDOW_SECONDS} s window ...", flush=True)
    sleep(max(0, deadline - perf_counter()))
    ttl = client.pttl(prefix + "alice")
    print(f"alice  PTTL before next request: {ttl} ms")
    assert ttl == -2
    reset = checked_request("alice", alice)
    assert reset[:2] == (1, 1)


if __name__ == "__main__":
    main()
