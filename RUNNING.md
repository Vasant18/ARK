# Running ARK's tests and scripts

Everything runs offline, on one machine, with Go 1.27. Nothing needs a
network beyond loopback.

## Ports

| What | Ports | Lives |
|---|---|---|
| `go test ./...` | random free loopback ports (Go's `httptest`) | inside the test process, for each test only |
| `scripts/e2e.sh` | `127.0.0.1:17600`, one node | until the script ends |
| `scripts/cluster.sh` | `127.0.0.1:17611` to `17615`, five nodes | until the script ends |
| `scripts/meta.sh` | `127.0.0.1:17621` to `17625`, five nodes, three of them metadata replicas | until the script ends |
| `scripts/chaos.sh` | `127.0.0.1:17631` to `17635`, five nodes, three of them metadata replicas | until the script ends |
| `scripts/gc.sh` | `127.0.0.1:17641` to `17643`, three nodes, each a metadata replica | until the script ends |
| `scripts/ops.sh` | `127.0.0.1:17651` to `17655`, five nodes, three of them metadata replicas | until the script ends |
| `docker compose up` (the demo) | `127.0.0.1:18001` to `18003`, one port per node; clients run inside the Compose network | until `docker compose down` |
| `arknode` by hand | `127.0.0.1:7600` unless `-listen` says otherwise; the README's three-node example uses `7601` to `7603` | until stopped |

Before a script, check its ports are free:

```
lsof -nP -iTCP:17600 -sTCP:LISTEN
for p in 18001 18002 18003 17651 17652 17653 17654 17655 17611 17612 17613 17614 17615 17621 17622 17623 17624 17625 17631 17632 17633 17634 17635 17641 17642 17643; do lsof -nP -iTCP:$p -sTCP:LISTEN; done
```

Every script kills its nodes and deletes its temporary directory when it
ends, pass or fail. If a script is itself killed, stop what it left with
`pkill -f 'arknode -dir .*/tmp\.[A-Za-z0-9]*/node'`, which matches only the
scripts' nodes, under `mktemp`'s directories, and never one started by
hand.

## The Docker demo

```
make docker          # builds the image
docker compose up -d --build
docker compose --progress quiet run --rm --no-deps -T ark members
docker compose --profile tools down -v      # removes the containers and volumes
```

Check `lsof -nP -iTCP:18001-18003 -sTCP:LISTEN` is empty before and after.

Keys in the demo: a one-shot `init` service makes each node's two private keys (`raft.key`
and `node.key`) in that node's own volume (`node1-keys`, `node2-keys`, `node3-keys`),
mounted read-only into that node only. The public keys every node and the `join` step
need are in a separate `pub` volume. Inside a node, `find / -name '*.key'` finds exactly
its own two files. The three
nodes are reached by name inside the Compose network, so the `ark` command on the host
cannot use the published ports; run it through `docker compose run`, as above.
`examples/check.sh` is the health check used in monitoring; run it the same way.

## Unit and integration tests

```
go test ./...          # about a minute
go test -race ./...    # slower; use before committing
```

The client tests run real storage nodes in the test process, five at a
time for the cluster tests, and take them down, hang them and damage their
chunks.

## Raft's simulator

In memory, no ports. 300 seeds by default, a few seconds each, spread over
the cores:

```
go test ./raft -run TestSimulation                       # 300 seeds
ARK_SEEDS=3000 go test ./raft -run TestSimulation  # more; minutes
ARK_SEED=1234 go test ./raft -run TestSimulation -v # replay one
go test ./raft -run '^$' -fuzz FuzzWALRecord -fuzztime 60s
```

A failing seed prints its settings, what broke and its last 60 events.

## Repair: the planner and the chaos test

The planner runs over random clusters, in memory, 500 seeds by default:

```
go test ./repair -run Converge
ARK_SEEDS=5000 go test ./repair -run Converge
ARK_SEED=17 go test ./repair -run Converge -v       # replay one
```

`chaos/` runs whole clusters in the test process: three metadata replicas
and up to five storage nodes, each on a random loopback port, each with
its heartbeats, repair worker and scrubber. The chaos test kills and
restarts nodes and rots copies while backups upload, from a seed; two
seeds by default, about 7 s each:

```
go test ./chaos                                  # about 30 s
ARK_CHAOS_SEEDS=20 go test ./chaos -run Chaos -timeout 20m
ARK_SEED=7 go test ./chaos -run Chaos -v   # replay one
```

A seed fixes what the chaos does, not the timing of the cluster under it,
so a failing seed may not fail twice.

## Collection: the simulation

The collection protocol against deduplicating uploads, in memory, 300
seeds by default, about a second; then with its rules taken away, which
must lose chunks:

```
go test ./meta -run 'Collection|EachRule'
ARK_SEEDS=5000 go test ./meta -run Collection
ARK_SEED=13 go test ./meta -run Collection -v       # replay one
```

A seed replays exactly. A failing one prints its last 40 steps.

## Locks and collection with real processes

```
scripts/gc.sh DIR
```

Three nodes, each a metadata replica, collecting every second with a
grace of two. Locks a backup for 60 s and checks that forgetting it, and
shortening the set's lock, are refused. Backs up two copies of `DIR` with
a different file each, forgets the older, and waits for its own chunks
to go from every disk. The locked backup and the newer one must restore
and match with `diff -r`. About a minute.

## One node, the real binaries

```
scripts/e2e.sh DIR
```

Backs up `DIR`, restores it and compares with `diff -r`, backs it up again
and expects nothing sent, then damages a chunk on disk and expects the
restore to refuse it by name and the node to quarantine it. `DIR` is only
read. Any source tree works; a few tens of MB is plenty.

## Five nodes, killed with `kill -9`

```
scripts/cluster.sh DIR
```

Backs up `DIR` with three copies of each chunk, and checks there are
exactly three. Kills nodes 2 and 4 and restores; brings them back, kills 1
and 5, restores again. Writes a new backup with three nodes down, then
restores it once they are back. Finally, with one node left, a backup must
be refused.

## Five nodes with metadata, killed with `kill -9`

```
scripts/meta.sh DIR
```

Five nodes; nodes 1 to 3 also run the metadata replicas, each with its own
key. The script adds the nodes through the metadata, waits for all to be
alive by their heartbeats, and backs up `DIR` into the catalog. It kills
node 5 and waits for it to turn suspect (2 s of silence), then dead (5 s),
and backs up something else without it. It kills whichever replica leads,
checks another leads with the catalog whole, and restores both backups
with two nodes down. It starts both again and waits for them to be alive.
About 30 s.

## Five nodes repairing themselves

```
scripts/chaos.sh DIR
```

Five nodes, three of them metadata replicas, scrubbing every 2 s. Backs
up `DIR`; then, while a second backup uploads, kills nodes 4 and 5 with
`kill -9` and damages 20 chunks on node 1's disk. Starts both again and
waits for `ark repair` to say healthy, then counts the chunk files on
every disk: exactly three for each chunk. Both backups must restore and
match with `diff -r`. About a minute.

## Trying it by hand

```
go build ./cmd/ark ./cmd/arknode
export ARK_TOKEN=$(openssl rand -hex 16)
./arknode -dir /tmp/ark-a -listen 127.0.0.1:7600 &
export ARK_NODES=a=http://127.0.0.1:7600
./ark put DIR             # prints the backup's id
./ark get ID /tmp/restored
./ark status
kill %1                  # stop the node
```

The node's chunks stay in `/tmp/ark-a` until you delete it. Several nodes
need a `-dir` and a `-listen` each, and all of them in `ARK_NODES`.
