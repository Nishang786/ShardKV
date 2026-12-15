# Local benchmark

Measured on 2026-12-15 using the RelWithDebInfo build, Apple Clang 21,
RocksDB 11.13.2, and nlohmann/json 3.12.0. All three nodes and the Python client
ran on the same macOS 26.6 ARM64 machine (10 logical CPUs).

```bash
python3 scripts/cluster.py

# In a second terminal:
python3 scripts/benchmark.py \
  --requests 500 --clients 4 --keys 100 --value-bytes 128 \
  --read-percent 50 --seed 42 --output benchmarks/local.json
```

| Measurement | Result |
|---|---:|
| Successful requests | 500 / 500 |
| Actual reads / writes | 264 / 236 |
| Elapsed measured time | 6.020 s |
| Successful operations / second | 83.05 |
| p50 latency | 48.490 ms |
| p95 latency | 54.004 ms |
| p99 latency | 61.656 ms |

Raw output: [benchmark-local.json](benchmark-local.json).

This is one initial localhost measurement, including Python, new TCP connections,
HTTP/JSON, Raft replication, and synchronous RocksDB writes. Each read also
commits a log barrier. The default snapshot threshold was 256 entries. Preload
time is excluded; snapshot work occurring during the measured workload is
included. Other activity on the machine was not controlled.

The result provides a reproducible baseline, not a production throughput claim.
It suggests useful follow-up experiments: profile synchronization and transport
costs, compare client counts and value sizes, batch log appends/applies, then
evaluate a tested ReadIndex implementation against logged read barriers.
