# ShardKV design

## Data path

One node owns one Raft actor and one RocksDB instance. A mutex serializes all
actor and storage access. Client HTTP workers release that mutex while waiting
on a condition variable for their log index to apply. A driver advances logical
time every 20 ms. Separate bounded pools handle client work, consensus requests,
ingress framing, and outbound delivery, so clients waiting for a quorum do not
occupy all consensus workers.

The core has no sockets, sleeps, wall-clock calls, or background threads.
`tick(now)` and `receive(message, now)` mutate state and emit messages into an
outbox. The server drains it into the transport. Tests use the same actor with
synthetic time, seeded message shuffling, message loss, and blocked nodes.
Persistence is synchronous; storage is a concrete adapter tested against
temporary RocksDB directories.

## Elections and replication

Each follower chooses an election timeout in 650–1100 ms; leaders send heartbeats
every 100 ms. A candidate increments its term, durably votes for itself, and
requests votes containing its last log term and index. Voters compare
`(last_term, last_index)` lexicographically and persist their choice before
replying. Votes are counted by peer ID, so duplicates cannot create a majority.

A leader appends a current-term no-op on election. Per-follower `nextIndex` and
`matchIndex` track replication progress. At most one AppendEntries or snapshot
request is in flight for a follower. Sequence numbers reject delayed responses;
an unanswered request is retried after 350 ms. AppendEntries batches contain at
most 64 entries. A successful response proves only the prefix through that
request's last entry, not every entry stored on the follower.

Followers verify the previous index/term, persist a conflicting replacement
suffix atomically, and then acknowledge. They never truncate or overwrite a
committed entry. On failure, the leader backs up using the reported conflict
boundary, without moving below a confirmed match index.

The leader advances its commit index to a majority-replicated index **only if
that entry belongs to its current term**. This can commit older entries in the
same prefix. Followers apply no further than the prefix established by the
current AppendEntries, even if a heartbeat advertises a larger leader commit
index. This guards against committing a stale, unverified local suffix.

There is no pre-vote, membership change, leader lease, or check-quorum mechanism.
Liveness assumes that a majority can eventually communicate with sufficiently
bounded delay relative to election timeouts. Durability assumes RocksDB and
the underlying filesystem honor successful synchronous writes.

## Persistent representation

One RocksDB database contains disjoint key prefixes:

| Prefix | Contents |
|---|---|
| `d/` | Application key-value state |
| `l/` | Log entries, keyed by zero-padded 16-digit hex index |
| `m/term`, `m/vote` | Raft hard state |
| `m/applied` | Durable applied index; also a known committed prefix |
| `m/snapshot` | Last included index/term and complete snapshot rows |
| `m/identity` | Node ID and complete fixed address/membership configuration |

All mutating batches use `WriteOptions.sync = true`, with WAL enabled:

1. Term and vote persist together before an election or vote reply.
2. Log suffix deletion/replacement is one batch before replication acknowledgement.
3. Applying committed entries changes application data and `m/applied` in one
   batch. A crash cannot persist new data without its applied index, or vice versa.
4. Compaction saves the snapshot and deletes its covered log prefix in one batch.
5. Installing a snapshot replaces state, updates applied/snapshot metadata, and
   discards the obsolete log in one batch. A matching suffix is retained only
   when its boundary index/term matches the snapshot.

An actor/storage failure terminates the process rather than allowing service
to continue with uncertain persistent state. Transport failures are retried by
Raft. Malformed HTTP/JSON requests return an error before actor mutation.
Peers are trusted; schema checks do not constitute Byzantine fault tolerance.

## Restart and snapshots

Restart loads term, vote, the applied index, snapshot metadata, and the remaining
log. The commit index starts at the durable applied index. Entries beyond it
remain uncommitted until the new leader establishes commitment. State is already
in RocksDB and is not replayed a second time on open.

Every 256 applied entries by default, a node serializes the whole application
state, including the last applied index and its term. Covered log entries can
then be deleted. If a follower needs an index at or before the leader's snapshot
boundary, it receives the snapshot before resuming log replication. Installation
acknowledges only after the snapshot's batch is durable. A stale snapshot never
rolls the application backward.

This implementation intentionally keeps snapshots simple: full JSON images,
single-message transfer, and actor-blocking construction/installation. Its
32 MiB wire limit and memory usage bound the practical dataset size. Background
snapshot construction would need a consistent RocksDB snapshot and careful
coordination with log retention. Chunked transfer would need staged data and an
atomic activation step.

## Client consistency

For a write, the server records the current term, appends the operation, and
waits for its index to be committed and applied. It returns success only while
still leader in that same term. Losing leadership can yield an error even if
the operation committed; this is an allowed ambiguous result.

For a read or scan, it appends a no-op barrier in its current term, waits for
the barrier to apply, then reads local state while holding the actor mutex.
This gives a successful read a linearization point after its invocation and
before its response. A former leader disconnected from a majority cannot commit
the barrier. A request waiting behind concurrent writes can observe those writes,
which is consistent with linearizability.

This is more expensive than ReadIndex: every read writes and replicates a log
entry. It avoids introducing leases or a separate quorum-read protocol before
their safety has been tested. There are no follower reads.

The API waits up to two seconds and bounds outstanding uncommitted client
entries to 256. HTTP workers and queues are also bounded. A timeout does not
cancel the log entry. The CLI does read-only discovery first, can try another
candidate after an explicit `not_leader` response, and stops on transport or
quorum errors. Exactly-once request handling would require replicated client
IDs, sequence numbers, results, and snapshot integration.

## Validation and practical limits

The deterministic suite checks election uniqueness per term, persistent votes,
prefix repair, minority read/write barriers, snapshot catch-up, full restart,
message reordering/loss, and a heartbeat commit-boundary regression. It is not a
formal proof or an exhaustive state-space exploration.

The real-process suite checks sockets, concurrent clients, leader SIGKILL,
minority rejection, snapshot transfer, and whole-cluster SIGKILL/restart. Fault
injection blocks both outbound and inbound messages at the selected node;
it does not alter application/client connectivity. The test endpoint is absent
unless explicitly enabled.

Benchmarks include the client, JSON serialization, TCP connection setup, Raft,
and synchronous storage. Compare runs with the same build type, machine,
value/key distribution, client count, data volume, snapshot threshold, and
durability settings. Do not interpret a single localhost run as distributed
production throughput.
