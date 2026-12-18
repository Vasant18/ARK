# VaultMesh

Distributed, immutable backup storage, in Go with the standard library only.

A file is cut into content-defined chunks. Each chunk is stored on several
nodes, named by its SHA-256, so every copy can be checked against its name.
When a node dies or a disk rots, the cluster copies what was lost from the
copies that remain. A backup is locked until its retention ends, and no call
deletes it before then, whoever makes it. See [DESIGN.md](DESIGN.md) for the
architecture, the threat model and the plan.

## Status

| | | |
|---|---|---|
| M0 | Chunker, manifests, one storage node over HTTP, scrubber, `vm put/get` | done |
| M1 | Placement and replication across a static cluster | done |
| M2 | Raft, with a simulation tester | done |
| M3 | Metadata on Raft; failure detection | |
| M4 | Repair, rebalance, chaos test | |
| M5 | Locks, retention, GC | |
| M6 | Hardening and numbers | |
| M7 | Ops assistant; a Rewind backend | |

## Try it

See [RUNNING.md](RUNNING.md) for the tests, the scripts and the ports they
use. By hand, with three nodes:

```
go build ./cmd/vm ./cmd/vmnode
export VAULTMESH_TOKEN=$(openssl rand -hex 16)
for i in 1 2 3; do ./vmnode -dir /tmp/vm-$i -listen 127.0.0.1:760$i & done
export VAULTMESH_NODES=a=http://127.0.0.1:7601,b=http://127.0.0.1:7602,c=http://127.0.0.1:7603
./vm put ~/src/project      # prints the backup's id
./vm ls ID
./vm get ID /tmp/restored
./vm status
```

## A cluster

- **Placement is rendezvous hashing.** Every node gets a score for each
  chunk, hash(chunk, node id), and the R highest hold it (3 by default).
  Every client works out the same nodes from the member list alone. Tests
  pin the properties that matter:
  - each node holds within 5% of its share;
  - a node leaving moves only the chunks it held, each keeping its other
    two holders;
  - a node joining takes about its share, and only chunks it now ranks
    for.
- **A write goes to the chunk's R nodes at once and needs W** (2 by
  default). If fewer than W take it, the write goes on down the ranking,
  one node at a time, until W have it. With three of five nodes down, a
  backup still lands two copies of everything.
- **A read takes the first copy, in ranking order, that checks.** A node
  that is down, missing the chunk or holding a damaged copy costs one
  retry. The damaged copy goes into quarantine on its node. Copies written
  further down the ranking are found the same way.
- **Every call to a node has its own deadline,** 30 s by default. A node
  that accepts connections and never answers costs a timeout per call, not
  a stalled backup.
- **Dedup counts copies.** A chunk is skipped only if W of its R nodes hold
  it. With fewer, it is sent again, which puts the missing copies back;
  storing a chunk a node has costs nothing. Repairing copies without a
  backup running comes in M4.

## Raft (`raft/`)

The metadata in M3 rests on Raft, implemented here and not yet wired into
the nodes.

- **A deterministic core.** No goroutines, clock or network: the caller
  drives a node with `Tick` and `Step`, and carries out what `Ready` asks.
  It persists and syncs first, then sends, then applies, so a node never
  promises what a crash could make it forget. The core covers election,
  replication, a no-op from each new leader, and snapshots, which are sent
  to followers too far behind.
- **Pre-vote, check-quorum and read-index.** With PreVote, a node whose
  election timer runs out first asks whether it could win, so one rejoining
  from a partition does not raise the term and depose a leader the rest
  still follow. With CheckQuorum, a leader that hears from no quorum within
  an election timeout steps down, and a follower that has heard its leader
  lately ignores vote requests. `ReadIndex` answers a read consistently:
  the leader notes its commit index, then confirms with a quorum, through a
  sequence number on its appends, that it still leads. It refuses until an
  entry of its own term has committed.
- **A write-ahead log** keeps each `Ready` as one record, checksummed
  (CRC-32C) and synced. A crash leaves a `Ready` wholly on disk or not at
  all. That matters: a follower installing a snapshot also cuts its log,
  and a crash between the two would graft stale entries onto the new
  snapshot. A record cut short at the end is dropped; damage before the
  end is an error, since no crash makes it. A snapshot rewrites the file
  as one record, so the log does not grow without end.
- **A simulator** runs a cluster of 3 or 5 from a seed:
  - messages delayed, reordered, dropped and duplicated;
  - nodes crashed, losing all but their disk, and restarted, some within
    the same tick;
  - the network split and healed;
  - entries proposed and logs compacted.

  After every step it checks:
  - election safety: one leader a term;
  - leader completeness: a leader holds every entry committed before its
    term;
  - state machine safety: a hash chain over every entry applied, so two
    nodes that agree on an index agree on all before it;
  - log matching;
  - linearizable reads: a confirmed read covers every entry applied
    anywhere before it was asked.

  Each seed runs one of the four combinations of PreVote and CheckQuorum.
  At the end it heals everything and requires a new entry to reach every
  node. Over 300 seeds the run has 5,299 crashes, 3,568 partitions, 3,652
  leaders, 14,829 snapshots sent and 224,763 entries committed. 3,000 seeds
  pass. A failing seed prints its last events and replays exactly with
  `VAULTMESH_SEED=N`.
- **Checked against bugs planted on purpose.** Each of these, put into the
  core, fails the tests:

  | Planted | Caught by |
  |---|---|
  | Vote for a log less up to date than one's own | the simulator: 297 of 300 seeds |
  | Vote twice in a term | the simulator, 241 of 300; a scripted scenario |
  | Forget the vote across a crash | a scripted reboot within the term; the simulator, rarely |
  | Commit an earlier term's entry by counting copies (Figure 8 of the Raft paper) | the paper's scenario, scripted step by step |
  | Cut the log for a stale append | a scripted test; the simulator, 22 of 300 |
  | Commit past the last entry a message matched | a scripted test |
  | Take messages from an old term | the simulator, 68 of 300 |
  | No no-op from a new leader | three scripted tests |
  | Confirm a read without a quorum | the simulator: stale reads, 33 of 300 |
  | Confirm a read with acknowledgements from before it | a scripted test |
  | Read before the leader's term has committed | a scripted test; the simulator, 85 of 300 |
  | Grant a pre-vote while still hearing the leader | a scripted one-way partition |
  | A leader cut off keeps leading | a scripted test |
  | A pre-vote raises the voter's term | the simulator, 150 of 300 |

  Random faults rarely line up a narrow sequence such as Figure 8's, which
  is why those scenarios are scripted message by message.
- **Fuzzed:** the log's record decoder, which found one bug (entries
  numbered from 0) now fixed and kept as a regression case.

## What one node does

- **Chunks** are 256 KiB to 4 MiB, 1 MiB on average, cut where the content
  says (FastCDC). An insert at the start of a 16 MiB file resends one chunk;
  backing up an unchanged tree again sends none. The boundaries are pinned
  by a test, since every stored chunk depends on them.
- **A manifest** lists a backup's files and their chunks, and is stored as a
  chunk itself. A backup's id is its manifest's hash, so the same tree always
  has the same id.
- **Write once.** A chunk is hashed as it arrives and refused if it does not
  match its name. It is synced, linked into place (a link never replaces a
  file), made read-only, and its directory synced. The API has no delete.
- **Checked on every read.** A copy that does not hash to its name is never
  served. It goes to quarantine and the read gets a 404, so a client takes
  another copy. A good copy sent again replaces it.
- **The client trusts no node.** Every chunk it reads is checked against the
  name it asked for.
- **A scrubber** rehashes every chunk in the background, at a set rate.
- **A restore** goes only into a new directory, through `os.Root`. The
  manifest is checked before anything is written: absolute paths, `..`, a
  file inside a file, modes beyond permission bits and unknown fields are
  all refused. Links, sockets and devices are skipped on backup and listed.
- **Every call needs the cluster token**, compared in constant time. The
  token comes from the environment, so it stays out of the process list.

## Numbers

One node over loopback, on an Apple M-series laptop (APFS), under other
load:

| | |
|---|---|
| Back up 1 GiB of random data | 9.3 s (about 115 MB/s), 911 chunks |
| Back it up again | 4.2 s, nothing sent |
| Restore it | 12.9 s; chunks are fetched one at a time for now |
| Back up WAYNE's source tree (422 files, 18 MB) | 434 chunks; `diff -r` on the restore finds nothing |

## Tests

```
go test ./...
scripts/e2e.sh DIR       # one node: back up DIR, restore, compare, damage a chunk
scripts/cluster.sh DIR   # five nodes, killed with kill -9 two at a time
```

Offline, no network.
