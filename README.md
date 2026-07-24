# Raft KV Store

A replicated key-value store built on Raft from scratch — leader election, log
replication, persistence, and snapshotting. Kill the leader and it fails over in
about a second with no acknowledged write lost.

**76,000+ operations checked for linearizability across 77 injected partitions
and crashes — zero violations, zero lost writes.**

No dependency on an existing consensus library. The protocol, the storage
format, and the linearizability checker that verifies it are all in this repo.

---

## Watch it fail over

```bash
make cluster                      # 3 nodes on localhost
open http://127.0.0.1:8001        # live dashboard
./scripts/cluster.sh kill-leader  # watch a new one take over
```

The dashboard polls every node twice a second and shows roles, terms, commit
indexes, and who is behind:

```
  Leader   Term   Committed   Nodes up   Keys
  n2       4      12          2 / 3      8

  NODE   ROLE        TERM   COMMIT   APPLIED   LOG END   SNAPSHOT   KEYS
  n1     ● down      —
  n2     ● leader    4      12       12        12        —          8
  n3     ● follower  4      12       12        12        —          8
```

Kill the leader and the term goes up by exactly one, a new leader takes over,
and every key is still there. Restart the dead node and it catches up on its
own — from the log if it is close, from a snapshot if it has fallen too far
behind.

---

## Architecture

```
        clients (HTTP)                        the hard part
             │                          ┌───────────────────────┐
             ▼                          │                       │
   ┌───────────────────┐                │  election safety      │
   │   HTTP API        │  a follower    │  log matching         │
   │  /kv  /status     │  redirects to  │  commit rules (§5.4.2) │
   │  /cluster         │  the leader    │  term handling        │
   └─────────┬─────────┘                │  pre-vote (§9.6)      │
             │ Propose()                │                       │
             ▼                          └───────────────────────┘
   ┌───────────────────┐
   │   Raft node       │◀────── gRPC ──────▶  peer nodes
   │                   │   RequestVote
   │  log · terms      │   AppendEntries
   │  commit · apply   │   InstallSnapshot
   └────┬─────────┬────┘
        │         │
        ▼         ▼
  ┌──────────┐  ┌──────────────┐
  │ KV store │  │ Disk storage │
  │  (state  │  │  log.bin     │  CRC-framed, append-only
  │  machine)│  │  state.json  │  term + vote, written atomically
  └──────────┘  │  snapshot.json│
                └──────────────┘
```

A write travels: client → leader → appended to the log → replicated to a
majority → committed → applied to the KV store → answered. A response means a
majority durably has it, so it survives any single node dying.

---

## The hard part

### The consensus protocol

The safety rules are the whole point, and the easy ones to get wrong are:

- **Election safety.** A node votes at most once per term, and only for a
  candidate whose log is at least as up to date as its own. Together these mean
  a winner already holds every previously committed entry
  ([election.go](internal/raft/election.go)).
- **Log matching.** `AppendEntries` names the entry it believes comes before the
  ones it carries. A follower that lacks that exact entry rejects, and reports
  the term it disagrees on so the leader backs up a whole term per round trip
  instead of one index ([replication.go](internal/raft/replication.go)).
- **The commit rule.** A majority holding an entry is *not* enough to commit it.
  An entry from an earlier term can sit on most nodes and still be overwritten
  later — Figure 8 of the paper. A leader may only commit entries from its own
  term, which is why it appends a no-op the moment it is elected.
- **Pre-vote.** A node returning with a stale log used to bump its term, depose a
  perfectly healthy leader, and cost the cluster several elections. It now runs a
  straw poll first — nobody records a vote or moves their term to answer it, and
  anyone hearing from a live leader says no. Measured over a restart:
  **term 1 → 6 without pre-vote, term 1 → 1 with it**
  ([prevote_test.go](internal/raft/prevote_test.go)).

### Failure handling

- **Re-election** on leader loss, with randomized timeouts so nodes rarely split
  the vote.
- **Log reconciliation** when a partition heals: uncommitted entries an isolated
  leader accepted are rolled back, and every node converges on the majority's
  history ([TestMinorityWritesAreRolledBack](internal/raft/replication_cluster_test.go)).
- **Snapshot install** for a follower that has fallen off the back of the log.
  Once the leader has compacted past what the follower needs, there is nothing
  left to send — so it ships the snapshot instead
  ([snapshot.go](internal/raft/snapshot.go)).
- **Crash recovery** from a CRC-framed append-only log. A record half-written
  when the machine died fails its checksum, and recovery truncates to the last
  intact one ([filestorage.go](internal/raft/filestorage.go)).

### Verification

Surviving every crash you throw at it proves nothing on its own — a cluster can
stay up and still be **wrong**. So the chaos suite records what every client
actually observed and checks it against the strongest guarantee the store
claims: linearizability.

The checker ([internal/linz](internal/linz)) is a Wing & Gong style search with
memoization. It looks for *some* ordering of the recorded operations that both
respects real time — anything that returned before another was sent must come
first — and forms a legal sequential execution.

Two things make it usable on histories of tens of thousands of operations:

- **Per-key decomposition.** Each key is an independent register, so one enormous
  search becomes many small ones.
- **Windowing.** The history is cut at moments when nothing is in flight, and
  each window is searched separately. Operations whose outcome the client never
  learned — a timeout, a leader lost mid-write — cannot be pinned to a window at
  all, since they may still take effect at any later point. They are carried
  forward and stay available to be placed until the history ends.

That last case is the subtle one, and the checker gets it right in both
directions: a timed-out write is allowed to have landed, to have never landed,
or to land later in between two reads.

The checker is itself tested against histories that **must** be rejected — stale
reads, lost writes, impossible compare-and-swaps. A checker that always answers
"linearizable" would be worthless
([check_test.go](internal/linz/check_test.go)).

---

## Results

Every run below drives real clients against a real cluster while a nemesis
isolates leaders, splits the cluster, and kills nodes. All histories checked,
all clean.

| Run | Operations | Failures injected | Terms | Result |
|---|---:|---:|---:|---|
| No failures (control) | 6,688 | 0 | 1 | linearizable |
| Chaos, 5 nodes | 19,789 | 19 | 10 | linearizable |
| Chaos, seed 2 | 8,723 | 11 | 5 | linearizable |
| Chaos, seed 3 | 9,748 | 14 | 11 | linearizable |
| Chaos, seed 4 | 11,827 | 12 | 10 | linearizable |
| Chaos, 3 nodes | 5,760 | 12 | 4 | linearizable |
| Chaos, frequent snapshots | 13,062 | 9 | 8 | linearizable |

Also measured, on a real 3-node cluster over gRPC:

- **Failover: ~1.3 s**, killing the leader three times in a row (default 1 s
  election timeout, randomized to 2 s; tune with `-election`).
- **0 of 15 acknowledged writes lost** across those three failovers.

Every surviving node converged on identical applied state after each run.

Two bugs worth naming, both found by the harness rather than by reading the
code: a checker that threaded a single state between windows and so rejected
valid concurrent histories, and a race in the node between `Stop` and in-flight
RPCs — stopping a node while requests are outstanding is completely ordinary,
and it was a real defect.

---

## Running it

Needs Go 1.21+. No other dependencies to run the cluster or the tests.

```bash
make build     # build ./bin/raftnode
make test      # unit, cluster, and chaos tests
make race      # the same under the race detector
make cluster   # 3 nodes on localhost with a dashboard
```

### Using the store

Writes and reads both go through consensus, so a follower redirects you to the
leader — `curl -L` just works:

```bash
curl -sL -X PUT -d '{"value":"hello"}' 127.0.0.1:8001/kv/greeting
curl -sL 127.0.0.1:8001/kv/greeting
```

Compare-and-swap, for atomic read-modify-write. An empty `expect` means "the key
must not exist yet":

```bash
curl -sL -X PUT -d '{"value":"new","expect":"hello"}' 127.0.0.1:8001/kv/greeting
```

Reads are linearizable by default — they go through the log like any write, so
the value comes from a point in time a majority agreed on. `?stale=1` reads the
local copy instead: cheaper, works on any node, and may be behind:

```bash
curl -s '127.0.0.1:8003/kv/greeting?stale=1'
```

| Endpoint | Purpose |
|---|---|
| `GET /kv/{key}` | linearizable read; `?stale=1` for a local one |
| `PUT /kv/{key}` | `{"value":"..."}`, or add `"expect"` for compare-and-swap |
| `DELETE /kv/{key}` | remove a key |
| `GET /status` | this node's role, term, and indexes |
| `GET /cluster` | every node's status, for the dashboard |
| `GET /` | the dashboard |

### Running a node by hand

```bash
./bin/raftnode -id n1 \
  -peers n1=localhost:9001,n2=localhost:9002,n3=localhost:9003 \
  -http :8001 -data ./data/n1
```

Leaving `-data` off keeps everything in memory, which is fine for a demo and
means a restart forgets everything.

---

## Layout

| Package | What lives there |
|---|---|
| [`internal/raft`](internal/raft) | the protocol: elections, replication, snapshots, storage |
| [`internal/kv`](internal/kv) | the replicated map — the state machine |
| [`internal/linz`](internal/linz) | the linearizability checker |
| [`internal/chaos`](internal/chaos) | cluster under failure, recording histories |
| [`internal/transport`](internal/transport) | gRPC between nodes |
| [`internal/api`](internal/api) | client HTTP API and dashboard |
| [`cmd/raftnode`](cmd/raftnode) | the node binary |

65 tests over ~4,400 lines of Go, with 82–96% coverage of the packages that
matter. The consensus core has no dependency on gRPC at all: it talks to a
`Transport` interface, which is what lets the chaos tests run a whole cluster in
one process and cut it in half without needing root
([memnet.go](internal/raft/memnet.go)).

---

## What is deliberately not here

Being clear about the edges, since the point of the project is correctness:

- **Cluster membership changes.** Nodes are fixed at startup. Joint consensus is
  the natural next step and is genuinely tricky.
- **Leader leases for reads.** Linearizable reads go through the log, which is
  correct but costs a round trip. A ReadIndex or lease scheme would make them
  cheaper.
- **Batching and pipelining.** Each proposal is replicated on its own. Fine for a
  demo, and the first thing to change for throughput.
- **Authentication and TLS** between nodes.

---

## References

- Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014)
- Ongaro, *Consensus: Bridging Theory and Practice* (2014) — §9.6 for pre-vote
- Wing & Gong, *Testing and Verifying Concurrent Objects* (1993) — the checker
