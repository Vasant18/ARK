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
| M2 | Raft, with a simulation tester | |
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
