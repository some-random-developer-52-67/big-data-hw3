import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import perf_counter, sleep
from uuid import uuid4

import redis


def main():
    parser = argparse.ArgumentParser(description="Exercise the per-client Redis rate limit")
    parser.add_argument("scenario", choices=["load", "windows"])
    args = parser.parse_args()
    client = redis.Redis(host="redis", socket_timeout=3, socket_connect_timeout=3)
    limiter = client.register_script(Path(__file__).with_name("limit.lua").read_text())
    prefix = f"rate:{uuid4().hex}:"

    def request(name):
        return limiter(keys=[prefix + str(name)], args=[10, 5])

    if args.scenario == "load":
        operations = 8000
        clients = 40

        def run_client(name):
            allowed = denied = errors = 0
            for _ in range(operations // clients):
                try:
                    admitted, _, _ = request(name)
                except redis.RedisError:
                    errors += 1
                    continue
                if admitted:
                    allowed += 1
                else:
                    denied += 1
            return allowed, denied, errors

        start = perf_counter()
        with ThreadPoolExecutor(max_workers=clients) as workers:
            allowed, denied, errors = map(sum, zip(*workers.map(run_client, range(clients))))
        elapsed = perf_counter() - start
        print(f"clients={clients}  operations={operations}  limit=10  window=5s")
        print(f"allowed={allowed}  denied={denied}  redis_errors={errors}")
        print(f"elapsed={elapsed:.4f}s  operations/s={operations / elapsed:.1f}")
        if errors or not denied or allowed + denied != operations:
            raise SystemExit(1)
        return

    def show(name):
        admitted, count, ttl = request(name)
        verdict = "ALLOW" if admitted else "DENY"
        print(f"{name:6}  {count:5}  {verdict:6}  {ttl:6} ms")
        return admitted, count, ttl

    print("client  count  result    PTTL")
    first = show("alice")
    sleep(0.35)
    for _ in range(8):
        result = request("alice")
        assert result[0] == 1
    tenth = show("alice")
    assert tenth[:2] == (1, 10)
    denied = show("alice")
    other = show("bob")
    assert first[:2] == (1, 1)
    assert denied[:2] == (0, 11) and 0 < denied[2] < first[2]
    assert other[:2] == (1, 1)
    print(f"Waiting for alice's remaining {denied[2]} ms ...", flush=True)
    sleep(denied[2] / 1000 + 0.1)
    ttl = client.pttl(prefix + "alice")
    print(f"alice  PTTL before next request: {ttl} ms")
    assert ttl == -2
    reset = show("alice")
    assert reset[:2] == (1, 1)


if __name__ == "__main__":
    main()
