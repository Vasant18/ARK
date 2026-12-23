# ARK

**Autonomous Resilient Keep**: backup storage that keeps your data when disks,
nodes and even the admin's credentials fail. Go, standard library only.

## What it guarantees

| | Shown by |
|---|---|
| **A backup outlives lost nodes.** Every chunk is on three nodes and acknowledged by two; a node's loss is repaired from the copies left. | `scripts/cluster.sh`, `scripts/chaos.sh`: nodes killed with `kill -9` mid-upload, every backup restores |
| **No copy is trusted unchecked.** A chunk is named by its SHA-256 and checked on every read and by a scrubber; a damaged copy is quarantined and replaced. | `scripts/e2e.sh` damages a chunk and restores anyway |
| **A locked backup cannot be deleted early, by anyone.** Locks only grow; retention, collection and a stolen admin token are all refused. | `scripts/gc.sh`, `TestALockedBackupOutlivesEveryCall` in `meta/` |
| **The catalog survives its leader.** Members, backups and locks live on three or five Raft replicas that sign their traffic, so the cluster token cannot speak for them. | `scripts/meta.sh`: a node and the leader killed; Raft's simulation tester over thousands of seeds |
| **An agent can look but not touch.** `ark mcp` gives a model the cluster's health and nothing that writes. | `scripts/ops.sh` |

![ARK's architecture](docs/diagrams/ark-architecture.svg)

Clients work out where a chunk lives from the member list alone (rendezvous
hashing), write it to its three nodes at once, and commit the backup in the
catalog. The metadata leader plans repair, applies retention and collects what no
backup uses, handing tasks to nodes in the answers to their heartbeats.

## Three nodes on one machine

```sh
go build ./cmd/ark ./cmd/arknode
export ARK_TOKEN=$(openssl rand -hex 16)
for i in 1 2 3; do ./arknode -dir /tmp/ark-$i -listen 127.0.0.1:760$i & done
export ARK_NODES=a=http://127.0.0.1:7601,b=http://127.0.0.1:7602,c=http://127.0.0.1:7603
./ark put ~/src/project      # prints the backup's id
./ark get ID /tmp/restored
./ark status
```

With metadata replicas, locks and retention: [docs/how-it-works.md](docs/how-it-works.md).
Every test and script, and the ports they use: [RUNNING.md](RUNNING.md).

## Numbers

Five nodes and three metadata replicas on one Apple M2, every chunk on three
nodes, 256 MB of random files (`ARK_NUMBERS=1 go test ./chaos -run TestNumbers -v`):

- back up 59 MB/s first time (three fsynced copies); again, unchanged: 0.47 s, nothing sent
- restore 320 MB/s
- a node holding 260 MB dies: every chunk back on three nodes 4.7 s after it is declared dead
- commit a backup in the catalog: p50 26 ms; sixteen clients at once, 409 a second

## Not covered

- Root on a majority of the Raft replicas can rewrite the metadata.
- A stolen token can lock everything for a century: locks protect data, not space.

## Used by

[Haven](https://github.com/Vasant18/Haven) keeps its snapshots and signed ledger
in ARK; [Rewind](https://github.com/Vasant18/Rewind) can keep its timeline here.

[DESIGN.md](DESIGN.md) · [How it works](docs/how-it-works.md) · [Diagrams](docs/diagrams) · MIT
