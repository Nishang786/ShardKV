#!/usr/bin/env python3
"""Measure end-to-end JSON/HTTP operations against an existing local cluster."""
import argparse
import concurrent.futures
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import platform
import random
import time
import urllib.error
import urllib.request


def call(endpoint, path, body=None):
    request = urllib.request.Request(
        f"http://{endpoint}{path}",
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=4) as response:
        return json.load(response)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nodes", default="127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103")
    parser.add_argument("--requests", type=int, default=500)
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--keys", type=int, default=100)
    parser.add_argument("--value-bytes", type=int, default=128)
    parser.add_argument("--read-percent", type=int, default=50)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if min(args.requests, args.clients, args.keys) < 1 or not 0 <= args.read_percent <= 100 or not 0 <= args.value_bytes <= 65536:
        parser.error("Positive requests/clients/keys, read percent 0..100, value bytes 0..65536 required")
    statuses = []
    leader = None
    for endpoint in args.nodes.split(","):
        try:
            status = call(endpoint, "/status")
            statuses.append(status)
            if status["role"] == "leader":
                leader = endpoint
        except OSError:
            pass
    if leader is None:
        raise SystemExit("No leader found. Start python3 scripts/cluster.py first.")
    value = "x" * args.value_bytes
    for key in range(args.keys):
        call(leader, "/kv", {"op": "put", "key": f"bench/{key:08}", "value": value})

    def operation(index):
        rng = random.Random(args.seed + index)
        op = "get" if rng.randrange(100) < args.read_percent else "put"
        body = {"op": op, "key": f"bench/{rng.randrange(args.keys):08}"}
        if op == "put":
            body["value"] = value
        begin = time.perf_counter()
        try:
            result = call(leader, "/kv", body)
            if not result.get("ok") or (op == "get" and not result.get("found")):
                raise ValueError(f"Unexpected response: {result}")
            return (time.perf_counter() - begin) * 1000, op, None
        except (OSError, ValueError) as error:
            return (time.perf_counter() - begin) * 1000, op, str(error)

    begin = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.clients) as pool:
        samples = list(pool.map(operation, range(args.requests)))
    duration = time.perf_counter() - begin
    good = sorted(ms for ms, _, error in samples if error is None)

    def percentile(p):
        return round(good[max(0, math.ceil(len(good) * p) - 1)], 3) if good else None

    result = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "system": {"os": platform.platform(), "machine": platform.machine(), "logical_cpus": os.cpu_count(), "python": platform.python_version()},
        "workload": {key: value for key, value in vars(args).items() if key != "output"},
        "method": "closed-loop Python threads; new TCP connection per operation; preload excluded; successful latency only; no retries",
        "durability": "RocksDB WAL sync=true on every hard-state/log/apply/snapshot batch",
        "read_consistency": "current-term committed Raft barrier for every read",
        "leader": leader,
        "nodes_before_run": statuses,
        "attempted": len(samples), "succeeded": len(good), "failed": len(samples) - len(good),
        "reads": sum(op == "get" for _, op, _ in samples),
        "elapsed_seconds": round(duration, 3),
        "successful_ops_per_second": round(len(good) / duration, 2),
        "latency_ms": {"p50": percentile(0.5), "p95": percentile(0.95), "p99": percentile(0.99)},
        "errors": [error for _, _, error in samples if error][:5],
    }
    text = json.dumps(result, indent=2)
    print(text)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text + "\n")
    return 0 if len(good) == len(samples) else 1


if __name__ == "__main__":
    raise SystemExit(main())
