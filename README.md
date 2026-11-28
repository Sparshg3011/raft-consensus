<div align="center">

# raft-consensus

**A replicated key-value store on Raft, written from scratch — and proved linearizable under 77 injected partitions and crashes.**

[![Go](https://img.shields.io/badge/Go-1.21+-00ADD8?style=for-the-badge&logo=go&logoColor=white)](https://go.dev/)
[![gRPC](https://img.shields.io/badge/gRPC-244c5a?style=for-the-badge&logo=google&logoColor=white)](https://grpc.io/)
[![Protobuf](https://img.shields.io/badge/Protobuf-EA4335?style=for-the-badge&logo=protobuf&logoColor=white)](https://protobuf.dev/)
[![Linearizable](https://img.shields.io/badge/linearizable-76k_ops_·_0_violations-1d9e75?style=for-the-badge)](#results)
[![Tests](https://img.shields.io/badge/tests-65_passing-0A9EDC?style=for-the-badge&logo=go&logoColor=white)](#quick-start)
[![License](https://img.shields.io/badge/License-MIT-green?style=for-the-badge)](LICENSE)

[Features](#features) · [Architecture](#architecture) · [Results](#results) · [Quick Start](#quick-start) · [How It Works](#how-it-works) · [API Reference](#api-reference)

<br>

<img src="docs/demo.gif" alt="Killing the leader of a live 3-node cluster under write traffic: a new leader takes over in about a second and no acknowledged write is lost" width="860">

<sub>Live recording of <code>make cluster</code> and the built-in dashboard, with a client writing keys the whole time.</sub>

</div>

---

## About

`raft-consensus` implements the **Raft consensus protocol** — leader election, log replication, persistence, and snapshotting — from the ground up in Go. No consensus library does the consensus: the election rules, the log-matching check, the commit restriction, the on-disk format, and the linearizability checker that verifies the whole thing are all in this repo, in readable code.

The deliverable is not "a cluster that stays up". A cluster can survive every crash you throw at it and still be **wrong** — quietly losing an acknowledged write, or showing one client a value another client already overwrote. So the chaos harness records what every client actually observed and checks that history against the strongest guarantee the store claims. Kill the leader and it fails over in about a second with nothing lost, and there is a [checker](#verification) that says so rather than a demo that looks fine.

> **Headline:** 76,000+ operations checked for linearizability across 77 injected partitions and crashes — zero violations, zero lost writes, ~1.3 s failover.

---

## Features

| Feature | Description |
|:--------|:------------|
| **Raft from scratch** | Leader election with randomized timeouts, `AppendEntries` replication, commit/apply, term handling. No `hashicorp/raft`, no `etcd/raft` — the protocol is the project. |
| **The commit restriction** | A majority holding an entry is *not* enough to commit it (Figure 8 of the paper). A leader may only commit entries from its own term, so it appends a no-op the moment it is elected. |
| **Fast conflict backoff** | A rejecting follower reports the term it disagrees on, so the leader backs up a whole term per round trip instead of one index at a time. |
| **Pre-vote** | A returning node runs a straw poll before campaigning, so it cannot depose a healthy leader with a stale log. Measured: **term 1 → 6 without it, 1 → 1 with it.** |
| **Crash-safe storage** | Append-only log of CRC-framed records; term and vote written atomically. A record half-written when the machine died fails its checksum and recovery truncates to the last intact one. |
| **Snapshots + log compaction** | The state machine serializes itself, the log behind it is discarded, and a follower that has fallen off the back of the log is caught up by `InstallSnapshot`. |
| **Linearizability checker** | A Wing & Gong search with memoization, per-key decomposition and windowing — and it correctly handles operations whose outcome the client never learned. |
| **Chaos harness (Jepsen-lite)** | Isolates leaders, splits the cluster, kills nodes; seeded, so a failing run replays exactly. |
| **Live cluster dashboard** | Roles, terms, commit indexes and who is lagging, polled twice a second. Zero build step. |
| **65 tests, clean under `-race`** | Unit, whole-cluster, crash-recovery and chaos tests — the cluster tests run a real 5-node cluster in one process. |

---

## Architecture

```mermaid
graph TB
    subgraph Client ["Clients · HTTP"]
        UI[dashboard<br/>roles · terms · log]
        CU[curl / any client<br/>followers redirect to leader]
    end
    subgraph Api ["api · net/http"]
        EP[kv · status · cluster]
    end
    subgraph Core ["raft · the protocol"]
        EL[election<br/>votes · pre-vote]
        RP[replication<br/>append · commit]
        SN[snapshot<br/>compact · install]
        LG[log<br/>terms · indexes]
    end
    subgraph Store ["Durability"]
        FS[(log.bin · CRC framed<br/>state.json · snapshot.json)]
        KV[kv store<br/>state machine]
    end
    subgraph Verify ["Verification"]
        CH[chaos<br/>partitions · kills]
        LZ[linz<br/>linearizability]
    end
    UI --> EP
    CU --> EP
    EP -->|Propose| RP
    EL --> LG
    RP --> LG
    SN --> LG
    RP -->|gRPC| Peers[peer nodes]
    EL -->|gRPC| Peers
    SN -->|gRPC| Peers
    LG --> FS
    RP -->|apply| KV
    SN --> KV
    CH --> Core
    CH -->|history| LZ
    style Client fill:#0a0a0a,stroke:#009688,stroke-width:2px,color:#fff
    style Api fill:#0a0a0a,stroke:#1d9e75,stroke-width:2px,color:#fff
    style Core fill:#0a0a0a,stroke:#534ab7,stroke-width:2px,color:#fff
    style Store fill:#0a0a0a,stroke:#4169E1,stroke-width:2px,color:#fff
    style Verify fill:#0a0a0a,stroke:#d97730,stroke-width:2px,color:#fff
```

### Write flow

```
   client write
        │
        ▼
 ┌────────────┐   appended to    ┌────────────┐   replicated to   ┌────────────┐
 │   leader   │ ───────────────▶ │    log     │ ────────────────▶ │  majority  │
 │  (only it  │  index + term    │  on disk   │  AppendEntries    │  of nodes  │
 │   accepts) │                  │  fsynced   │                   └─────┬──────┘
 └────────────┘                  └────────────┘                         │ committed
        ▲                                                               ▼
        │  answer returned only now ◀───── applied to the KV state machine
```

A response means a majority durably has the entry — so it survives any single node dying.

---

## Results

Every run drives real clients against a real cluster while a nemesis isolates leaders, splits the cluster, and kills nodes. Each history is then checked for linearizability. Reproduce with `go test ./internal/chaos/ -v`.

### Chaos suite

| Run | Operations | Failures injected | Terms | Verdict |
|:----|-----------:|------------------:|------:|:--------|
| No failures (control) | 6,688 | 0 | 1 | linearizable |
| Chaos, 5 nodes | 19,789 | 19 | 10 | linearizable |
| Chaos, seed 2 | 8,723 | 11 | 5 | linearizable |
| Chaos, seed 3 | 9,748 | 14 | 11 | linearizable |
| Chaos, seed 4 | 11,827 | 12 | 10 | linearizable |
| Chaos, 3 nodes | 5,760 | 12 | 4 | linearizable |
| Chaos, frequent snapshots | 13,062 | 9 | 8 | linearizable |
| **Total** | **75,597** | **77** | — | **0 violations** |

Every surviving node converged on identical applied state after each run.

### Failover, on a real 3-node cluster over gRPC

| Trial | Leader killed | Took over | Time to new leader |
|:------|:--------------|:----------|-------------------:|
| 1 | n1 | n2 | 1,236 ms |
| 2 | n2 | n1 | 1,495 ms |
| 3 | n1 | n2 | 1,387 ms |

**0 of 15 acknowledged writes lost** across those three failovers. Default election timeout is 1 s, randomized to 2 s — tune with `-election`.

### Reading these honestly

The chaos runs are **in-process**, over `raft.MemoryNetwork`. That is a deliberate trade: a true network partition needs firewall rules and root, so running in one process is what makes partition testing reproducible and runnable on every commit. The protocol, the storage, and the failures are real; only the wire is simulated. The failover numbers above are from the real gRPC cluster, and the ~1.3 s includes ~50 ms of polling granularity in the measurement loop.

Two bugs worth naming, both found by the harness rather than by reading the code:

- **The checker itself was unsound** — it threaded a single state between windows, so it rejected valid concurrent histories. Caught by a test written expecting a pass.
- **A race between `Stop` and in-flight RPCs** — `wg.Add` from a live request racing `wg.Wait`. Stopping a node while requests are outstanding is completely ordinary, so this was a real defect.

---

## Quick Start

### Prerequisites

- **Go** 1.21+ — nothing else to run the cluster or the tests

### 1. Clone and build

```bash
git clone https://github.com/Sparshg3011/raft-consensus.git
cd raft-consensus
make build
```

### 2. Run the tests

```bash
make test          # 65 tests: unit, cluster, crash recovery, chaos
make race          # the same under the race detector
```

### 3. Start a cluster and watch it fail over

```bash
make cluster                      # 3 nodes on localhost
open http://127.0.0.1:8001        # live dashboard
./scripts/cluster.sh kill-leader  # a new leader takes over in ~1s
```

```
  Leader   Term   Committed   Nodes up   Keys
  n2       4      12          2 / 3      8

  NODE   ROLE        TERM   COMMIT   APPLIED   LOG END   SNAPSHOT   KEYS
  n1     ● down      —
  n2     ● leader    4      12       12        12        —          8
  n3     ● follower  4      12       12        12        —          8
```

### 4. Use the store

Writes and reads both go through consensus, so a follower redirects you to the leader — `curl -L` just works:

```bash
curl -sL -X PUT -d '{"value":"hello"}' 127.0.0.1:8001/kv/greeting
curl -sL 127.0.0.1:8001/kv/greeting
```

Compare-and-swap, for atomic read-modify-write (an empty `expect` means "must not exist yet"):

```bash
curl -sL -X PUT -d '{"value":"new","expect":"hello"}' 127.0.0.1:8001/kv/greeting
```

### 5. Run a node by hand

```bash
./bin/raftnode -id n1 \
  -peers n1=localhost:9001,n2=localhost:9002,n3=localhost:9003 \
  -http :8001 -data ./data/n1
```

Leaving `-data` off keeps everything in memory — fine for a demo, and a restart forgets everything.

---

## How It Works

Raft keeps replicas identical by agreeing on **one ordered log** and applying it in the same order everywhere. One node leads at a time; everything else follows from a handful of rules that are easy to state and easy to get subtly wrong.

1. **Election** — a follower that hears nothing runs a straw poll, then campaigns for the next term. It wins on a majority. Two rules make that safe: a node votes at most once per term, and only for a candidate whose log is at least as up to date as its own. Together they guarantee a winner already holds every previously committed entry.

2. **Replication** — the leader appends the client's command and ships it out. Each `AppendEntries` names the entry it believes comes *before* the ones it carries; a follower lacking that exact entry rejects and reports where it diverges. That single check is what makes the Log Matching Property hold — if two logs agree on an entry, they agree on everything before it.

3. **Commit** — once a majority has stored an entry, it is committed and applied, and only then does the client hear back. The catch is that a majority is not sufficient on its own: an entry from an *earlier* term can sit on most nodes and still be overwritten by a future leader. So a leader only commits entries from its own term, and appends a no-op on election to get one there immediately.

4. **Recovery** — a node that restarts replays its log from disk. One that has been away long enough for the entries it needs to be compacted away cannot be caught up from the log at all, so it receives a snapshot instead.

### Verification

Linearizability means each operation appears to take effect at one instant between the client sending it and getting a reply, and that the resulting order is a legal sequential execution. The checker searches for **some** ordering of the recorded history that satisfies both.

Two things make that usable on tens of thousands of operations:

- **Per-key decomposition** — each key is an independent register, so one enormous search becomes many small ones.
- **Windowing** — the history is cut at moments when nothing is in flight, and each window is searched separately.

The subtle case is an operation whose outcome the client never learned — a timeout, a leader lost mid-write. It may have taken effect at any later point, or never, so it cannot be pinned to a window at all; it is carried forward and stays available to be placed until the history ends. The checker gets this right in both directions: a timed-out write may have landed, may have never landed, or may land later in between two reads.

The checker is itself tested against histories that **must be rejected** — stale reads, lost writes, impossible compare-and-swaps. One that always answers "linearizable" would be worthless.

---

## Project Structure

```
raft-consensus/
├── internal/raft/             # the protocol — no gRPC dependency at all
│   ├── election.go            #   votes, pre-vote, campaigning
│   ├── replication.go         #   AppendEntries, commit rule, conflict backoff
│   ├── snapshot.go            #   compaction, InstallSnapshot
│   ├── log.go                 #   the log, with a snapshot-aware index base
│   ├── filestorage.go         #   CRC-framed append-only log + atomic state
│   ├── propose.go             #   client writes, and what happens when they fail
│   └── memnet.go              #   in-process network with partitions (test seam)
│
├── internal/kv/               # the replicated map — the state machine
├── internal/linz/             # linearizability checker
├── internal/chaos/            # cluster under failure, recording histories
├── internal/transport/        # gRPC client + server
├── internal/api/              # client HTTP API and dashboard
├── cmd/raftnode/              # the node binary
├── proto/raft.proto           # RequestVote · AppendEntries · InstallSnapshot
└── scripts/cluster.sh         # start · stop · status · kill-leader
```

The consensus core talks to a `Transport` interface and knows nothing about gRPC. That is exactly what lets the chaos tests run a whole cluster in one process and cut it in half without needing root.

---

## API Reference

### Client HTTP API

| Method | Endpoint | Description |
|:-------|:---------|:------------|
| `GET` | `/kv/{key}` | Linearizable read — goes through the log. `?stale=1` reads the local copy instead |
| `PUT` | `/kv/{key}` | `{"value":"..."}`; add `"expect"` to make it a compare-and-swap |
| `DELETE` | `/kv/{key}` | Remove a key |
| `GET` | `/status` | This node's role, term, commit/applied indexes, key count |
| `GET` | `/cluster` | Every node's status, aggregated server-side |
| `GET` | `/` | The dashboard |

A write to a follower returns `307` with the leader's address, so any client that follows redirects just works.

### Node flags

| Flag | Default | Description |
|:-----|:--------|:------------|
| `-id` | — | This node's ID, matching one of the peers |
| `-peers` | — | `id=host:port` list, comma separated, including this node |
| `-http` | `:8001` | Address for the client HTTP API |
| `-data` | *(memory)* | Directory for the log and snapshots |
| `-heartbeat` | `150ms` | How often the leader pings followers |
| `-election` | `1s` | Base election timeout, randomized up to 2× |
| `-snapshot-every` | `1000` | Entries between snapshots; `0` disables compaction |

### Raft RPCs

| RPC | Purpose |
|:----|:--------|
| `RequestVote` | Ask for a vote — or, with `pre_vote`, ask whether one *would* be given |
| `AppendEntries` | Carry log entries from the leader; with none, it is the heartbeat |
| `InstallSnapshot` | Replace a follower's state when the entries it needs are gone |

---

## Tech Stack

| Layer | Technology |
|:------|:-----------|
| Core protocol | Go 1.21+ · standard library only |
| Node transport | gRPC · Protocol Buffers |
| Persistence | Append-only log (CRC32 framed) · atomic JSON state |
| Client API | `net/http` |
| Dashboard | Vanilla JS, single embedded file (no build step) |
| Verification | Custom linearizability checker · in-process chaos harness |
| Tests | `go test` · race detector |

---

## Design Notes

Deliberately out of scope, since the point of the project is correctness rather than coverage:

- **Cluster membership changes.** Nodes are fixed at startup. Joint consensus is the natural next step and is genuinely tricky.
- **Leader leases for reads.** Linearizable reads go through the log — correct, but it costs a round trip. A ReadIndex or lease scheme would make them cheaper.
- **Batching and pipelining.** Each proposal is replicated on its own. Fine here, and the first thing to change for throughput.
- **Authentication and TLS** between nodes.

### References

- Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014)
- Ongaro, *Consensus: Bridging Theory and Practice* (2014) — §9.6 for pre-vote
- Wing & Gong, *Testing and Verifying Concurrent Objects* (1993) — the checker

---

## Contributing

1. Fork the repository
2. Create your feature branch → `git checkout -b feat/amazing-feature`
3. Commit your changes → `git commit -m "feat: add amazing feature"`
4. Push to the branch → `git push origin feat/amazing-feature`
5. Open a Pull Request

---

## License

Released under the MIT License — see [LICENSE](LICENSE) for details.

---

<div align="center">

**[↑ Back to Top](#raft-consensus)**

</div>
