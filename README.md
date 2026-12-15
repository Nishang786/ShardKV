# ShardKV

A small C++20 database: one key-value shard, replicated across a fixed Raft group,
with RocksDB persistence, ordered range scans, automatic leader election, and
snapshot recovery. Built as a database-internals portfolio project.

Every acknowledged write has been durably replicated to a majority and applied
locally. Every successful read passes a committed current-term Raft barrier.

```mermaid
flowchart LR
    C[CLI / JSON HTTP client] --> L[Leader: Raft actor]
    L <-->|AppendEntries / snapshots| F1[Follower: Raft actor]
    L <-->|AppendEntries / snapshots| F2[Follower: Raft actor]
    L --> D0[(RocksDB: log + metadata + data)]
    F1 --> D1[(RocksDB)]
    F2 --> D2[(RocksDB)]
```

## Quick start

Requirements: a C++20 compiler, CMake 3.20+, Ninja, RocksDB, nlohmann/json 3.10+,
and Python 3.9+. Supports macOS and Linux IPv4 sockets.

```bash
# macOS
brew install cmake ninja rocksdb nlohmann-json

# Ubuntu / Debian (instead of the command above)
sudo apt-get install cmake ninja-build g++ librocksdb-dev nlohmann-json3-dev python3

# Configure, compile, and run both test suites
bash scripts/build.sh

# Start three nodes; keep this terminal open
python3 scripts/cluster.py
```

In another terminal, from this directory:

```bash
build/shardkv-cli put hello world
build/shardkv-cli get hello
build/shardkv-cli put user:001 '{"name":"Ada","city":"Dublin"}'
build/shardkv-cli scan 'user:' 'user;' 100
build/shardkv-cli delete hello
build/shardkv-cli status
```

`scan START END [LIMIT]` returns keys in bytewise order in **[START, END)**.
Use `''` for either unbounded endpoint. JSON documents are opaque strings;
there is no document query language.

The launcher uses `127.0.0.1:7101..7103`, retains data/logs under `.shardkv/`,
and stops its children on Ctrl-C. Relaunching reopens the existing databases.
Use `--data-dir /path/to/another-directory --base-port 7201` for another cluster;
pass matching addresses with `shardkv-cli --nodes ...`.

## One-command failure demo

```bash
python3 scripts/demo.py
```

Creates a separate temporary cluster on available ports, then:

1. Exercises CRUD, scans, Unicode values, input validation, and concurrent writes.
2. Kills the leader with SIGKILL and verifies failover and acknowledged data.
3. Isolates the current leader and verifies that its writes and reads time out
   while the other two nodes can elect a leader and commit writes.
4. Heals the partition and repairs the uncommitted conflicting log suffix.
5. Keeps a follower offline while the leader compacts, then transfers a snapshot.
6. Kills and restarts every process and verifies previously acknowledged writes.

The demo prints its observations and removes its temporary data on exit.
It does not touch the launcher’s cluster.

## HTTP API

```bash
curl -s http://127.0.0.1:7101/status

# Send /kv requests to the leader reported by /status:
curl -s http://127.0.0.1:7101/kv \
  -H 'Content-Type: application/json' \
  -d '{"op":"put","key":"hello","value":"world"}'

curl -s http://127.0.0.1:7101/kv \
  -H 'Content-Type: application/json' \
  -d '{"op":"get","key":"hello"}'
```

| Route | Behavior |
|---|---|
| `POST /kv` | `put`, `get`, `delete`, or `scan`; leader only |
| `GET /status` | Role, term, leader, commit/applied/log/snapshot indices, peer progress |
| `GET /metrics` | Same JSON status plus client-request and RPC-failure counters |
| `GET /health` | Process responsiveness; does not assert quorum availability |
| `POST /raft` | Internal Raft message transport |
| `POST /admin/partition` | Test-only peer blocking; requires `--enable-faults` |

For `scan`, supply `key` (inclusive start), `end` (exclusive end), and `limit`
(default 100, maximum 10,000). `get` of a missing key returns HTTP 200 with
`"found": false`. A follower returns HTTP 409 with a leader hint. Quorum timeout
returns HTTP 503; an uncommitted-request limit returns HTTP 429.

**A timeout or disconnected client means the write outcome is unknown.** It may
commit later. The CLI discovers the leader using read-only requests, skips dead
seeds, and does not silently retry an ambiguous operation. There is no request
deduplication or exactly-once API.

## Benchmark

With `scripts/cluster.py` running:

```bash
python3 scripts/benchmark.py \
  --requests 500 --clients 4 --keys 100 --value-bytes 128 \
  --read-percent 50 --seed 42 --output benchmarks/local.json
```

Reports successful operations/second, p50/p95/p99 latency, failures, workload,
OS/architecture, and node status. Preloading is excluded. This is a closed-loop,
end-to-end benchmark using Python threads and a new TCP connection for every
request. HTTP/JSON, the client, scheduling, and disk synchronization are included;
it is not a storage-engine-only benchmark. Reads append a barrier and therefore
also perform disk writes. WAL synchronization is always enabled.

An initial measured run and its full output are recorded in
[docs/benchmark.md](docs/benchmark.md).

## Tests and sanitizers

```bash
ctest --test-dir build --output-on-failure
BUILD_DIR=build-asan bash scripts/build.sh -DSHARDKV_SANITIZE=ON

# Optional separate ThreadSanitizer build; requires a supported toolchain/runtime
BUILD_DIR=build-tsan bash scripts/build.sh -DSHARDKV_TSAN=ON
```

The C++ suite drives logical time and shuffles/drops messages without sockets,
while using real temporary RocksDB databases. It checks election safety, durable
votes, conflicting logs, read barriers, snapshots, restart recovery, single-node
operation, identity validation, and a regression in which an empty heartbeat
must not commit an unverified suffix. The Python suite checks actual processes,
sockets, concurrency, SIGKILL, and network partitions. Sanitizers instrument
ShardKV; the installed RocksDB library is not rebuilt with instrumentation.

GitHub Actions is configured for Linux, Linux ASan/UBSan, and macOS. Local checks
do not establish that the remote CI jobs have run.

## Layout

| File | Responsibility |
|---|---|
| `src/raft.cpp` | Raft state machine, elections, replication, commit, snapshots |
| `src/storage.cpp` | Synchronous atomic RocksDB batches and ordered storage |
| `src/server.cpp` | Serialized actor, client barriers, timers, transport dispatch |
| `src/http.cpp` | Bounded worker pools, socket deadlines, HTTP framing |
| `src/client.cpp` | C++ CLI and read-only leader discovery |
| `tests/raft_test.cpp` | Deterministic message-driven failure tests |
| `tests/integration.py` | Real-process failures and recovery |
| `docs/design.md` | Invariants, persistence, consistency, and tradeoffs |

## Scope and limitations

This is an educational implementation, not a production database. Membership and
node addresses are fixed; the storage identity prevents accidentally reopening a
directory with a different configuration. The default demo has three replicas
of **one** shard. There is no shard routing, membership change, transaction layer,
SQL, vector index, or multi-region topology management.

The log and full snapshots are held in memory. Snapshot generation and installation
run on the serialized actor; large datasets can delay heartbeats. Snapshots are
sent in one JSON message, with a **32 MiB HTTP body ceiling**, so keep the entire
dataset comfortably below that for the demo. There is no snapshot chunking.
Keys and values use JSON strings (UTF-8; escaped NUL is supported), with 4 KiB
keys and 64 KiB values. A scan response must also fit the HTTP ceiling; use small
limits for large values.

There is no pre-vote or check-quorum optimization. An isolated leader may keep
its role label, but cannot successfully serve new reads/writes; an isolated
follower can increase terms and trigger an election after reconnection.

The transport assumes trusted, non-Byzantine peers. It has no authentication or
TLS and defaults to loopback. Keep the demo local. SIGKILL tests cover process
crashes; they do not simulate power loss, faulty disks, or all possible schedules.

Useful next projects: chunked snapshot transfer, batched writes, ReadIndex,
client request deduplication, and a deterministic scheduler with crash-point
injection and operation-history linearizability checking.

References: [Raft paper](https://raft.github.io/raft.pdf),
[RocksDB basic operations](https://github.com/facebook/rocksdb/wiki/Basic-Operations).
