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
| M1 | Placement and replication across a static cluster | |
| M2 | Raft, with a simulation tester | |
| M3 | Metadata on Raft; failure detection | |
| M4 | Repair, rebalance, chaos test | |
| M5 | Locks, retention, GC | |
| M6 | Hardening and numbers | |
| M7 | Ops assistant; a Rewind backend | |

## Try it

```
go build ./cmd/vm ./cmd/vmnode
export VAULTMESH_TOKEN=$(openssl rand -hex 16) VAULTMESH_NODE=http://127.0.0.1:7600
./vmnode -dir /tmp/vm-node &
./vm put ~/src/project      # prints the backup's id
./vm ls ID
./vm get ID /tmp/restored
./vm status
```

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
scripts/e2e.sh DIR   # the real binaries: back up DIR, restore, compare, damage a chunk
```

Offline, no network.
