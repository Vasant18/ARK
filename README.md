# ARK

**Autonomous Resilient Keep.** A backup store that cannot be wiped: ransomware, a
rogue admin or a stolen password can add backups, but they cannot delete the locked
ones, and the cluster repairs itself when a disk or a node is lost.

ARK is for the person who has to answer "if we were hit tonight, would we have
backups they could not touch?" for a small or mid-size company. You run it on three
or more machines you control (a server room box, a second building, an off-site VM),
point your backup jobs at it with one command, and set how long each backup is
locked. It is a single Go program with no dependencies, written to be read, with a
Docker image for trying it in a minute.

> **Early release (v0.1).** Built and tested hard, not yet audited. It speaks plain
> HTTP, so run it on a private network or in a VPN ([Security model](#security-model)).

![Where ARK sits: your systems write to a three-site cluster; people and tools watch it](docs/diagrams/ark-overview.png)

## What you get

- **Backups that outlive lost nodes.** Every chunk is stored on three nodes and a
  write succeeds when two have it. A lost node or disk is repaired from the copies
  left, without anyone running a command.
- **Locks nobody can shorten.** A set of backups can be locked for, say, 30 days.
  Until then no call deletes them: not a forgotten-backup request, not a lowered
  policy, not a stolen cluster token. Locks only grow, as in S3 Object Lock's
  compliance mode.
- **Nothing is trusted unchecked.** A chunk is named by its SHA-256 and checked on
  every read and by a background scrubber; a damaged copy is set aside and replaced.
- **A catalog that survives its leader.** Members, backups and locks live on three
  or five Raft replicas that sign their traffic.
- **A restore that needs almost nothing.** With the node addresses and a backup's id,
  you can restore without the catalog at all.
- **An assistant can look but not touch.** `ark mcp` gives an AI assistant the
  cluster's health and nothing that writes.

## How you would use it

**Day 1: stand up a cluster and back up a share.** Three nodes, add them, set a
policy, run the first backup, and restore it before you trust it. Here on the demo
cluster with its sample directory; on your hosts, give `put` your share instead:

```sh
ark policy docs -lock 30d -keep-last 7
ark put -set docs /source
```
```
set docs: each backup locked for 720h0m0s; keep last 7, daily 0, weekly 0, monthly 0
3 files, 187 bytes in 3 chunks (3 distinct); sent 3 chunks, 187 bytes, each to 3 nodes (2 needed)
recorded in set docs
21c3c4f4aa6c0094a732b715e7531bfafe6427678f86fb9d980ea8268dcbf0dc
```

Run the same `put` nightly from cron: it sends only what changed. The full setup on three real
hosts, with systemd units and keys, is in [docs/deploy.md](docs/deploy.md).

**Day 30: a node dies and nothing needs doing.** Stop one node while a backup runs.
The cluster marks it suspect, then dead, and the backup lands on the two that are
left:

```
n3   suspect   since 2026-12-25 05:50:29   silent 9.4s
n3   dead      since 2026-12-25 05:50:36   silent 18.17s
```
```
1 files, 23 bytes in 1 chunks (1 distinct); sent 1 chunks, 23 bytes, each to 2 nodes (2 needed)
```

Start the node again and `ark repair` shows the copies going back, then settling:

```
repairing: 8 chunks, 3 copies each; 2 under, 0 misplaced, 0 with surplus; 2 copies and 0 drops planned
healthy: 8 chunks, 3 copies each; 0 under, 0 misplaced, 0 with surplus; 0 copies and 0 drops planned
```

Replace a node's data disk with an empty one and the same happens: four chunks refilled,
healthy nine seconds after the restart. A monthly restore drill and a monitoring
check ([examples/check.sh](examples/check.sh)) are all the routine there is
([docs/operate.md](docs/operate.md)).

**The bad day: someone with the cluster token tries to delete your backups.**

```
$ ark forget docs 21c3c4f4aa6c0094a732b715e7531bfafe6427678f86fb9d980ea8268dcbf0dc
ark: refused by the cluster: refused: locked: refused: locked until 2027-01-24T05:52:26Z

$ ark policy docs -lock 1d
ark: refused by the cluster: refused: set "docs" locks its backups for 720h0m0s; a policy may lengthen that, never shorten it
```

Straight at the API, the catalog answers `409 {"error":"refused: locked until
2027-01-24T05:52:26Z","code":"locked"}`, and a node has no delete route at all (`405`).
Asking to shorten a lock leaves the longer one in place. Then:

```sh
ark get 21c3c4f4aa6c0094a732b715e7531bfafe6427678f86fb9d980ea8268dcbf0dc /restored/after-attack
diff -r /source /restored/after-attack && echo identical      # identical
```

## Quick start: try it in a minute

This runs three nodes in Docker on one machine, joined into a cluster, with a small
sample directory to back up. It is for trying ARK, **not for protecting data**:
three containers on one disk share a failure.

```sh
git clone https://github.com/Vasant18/ARK && cd ARK
docker compose up -d --build        # about 20 seconds the first time
alias ark='docker compose --progress quiet run --rm --no-deps -T ark'
ark members
```
```
n1   alive   since 2026-12-25 05:44:55   silent 518ms   http://node1:7600   0 chunks, 0 bytes, 0 quarantined
n2   alive   since 2026-12-25 05:44:55   silent 500ms   http://node2:7600   0 chunks, 0 bytes, 0 quarantined
n3   alive   since 2026-12-25 05:44:55   silent 420ms   http://node3:7600   0 chunks, 0 bytes, 0 quarantined
```

Back up the sample, list it and restore it:

```sh
ark put -set docs /source           # /source is examples/sample, mounted read-only
ark backups docs
ark ls ID                           # ID is the last line `put` printed
ark get ID /restored/first
docker compose run --rm --no-deps -T --entrypoint sh ark -c 'diff -r /source /restored/first && echo identical'
```

Then try the failures (the demo shortens failure detection to 3 s and 10 s so you can
watch it; the defaults are 5 s and 30 s): `docker compose stop node3`, run `ark members` after ten seconds,
back something up, `docker compose start node3`, and watch `ark repair`. Tear everything
down with `docker compose --profile tools down -v`. The demo token is public; set
`ARK_TOKEN` before using anything real.

Each node holds only its own two private keys, one for Raft and one for its heartbeats.
Another node's keys are not mounted in it, so a compromised node cannot sign as a neighbour.
Check from inside a node:

```sh
docker compose exec node1 sh -c "find / -name '*.key' -not -path '/proc/*' 2>/dev/null | sort"
```
```
/keys/node.key
/keys/raft.key
```

The same command on `node2` and `node3` prints their own two files, and the step that adds
the nodes (`join`) mounts only the public keys.

## How it works

![A backup, a lost node and a restore](docs/diagrams/ark-flows.png)

**A backup.** `ark put` cuts files into chunks where the content says (FastCDC,
256 KiB to 4 MiB), so an edit near the start of a big file resends one chunk, and an
unchanged tree sends nothing. Each chunk is named by its SHA-256. Clients work out
which three nodes hold a chunk from the member list alone (rendezvous hashing: every
node scores each chunk and the top three win), write it to all three at once, and
call it done when two have it. A manifest listing the files and their chunks is stored
as one more chunk, and its hash is the backup's id; the catalog entry is committed
through Raft.

**A lost node.** Every node sends the metadata leader a signed heartbeat each second.
After 5 s of silence a node is suspect: clients still read from it but stop writing
to it. After 30 s it is dead, and the leader plans repair: it finds chunks with fewer
than three copies and tells a node to pull each from a live holder, checking the hash
before keeping it. Copies are made before anything is dropped, and a drop needs three
checked copies to exist. With a spare node the lost copies go there; with exactly
three nodes the cluster waits for the node to return.

**A restore.** The client reads the manifest and takes each chunk from the first holder
in ranking order whose copy checks. A node that is down, missing the chunk or holding a
damaged copy costs one retry. Files are written only into a new directory, through a
confined root, after the manifest's paths have been checked.

### Locks, retention and collection

![The life of a backup: locked, forgotten, collected](docs/diagrams/ark-lifecycle.png)

A set's policy locks every backup from its commit. A lock can be lengthened and never
shortened, and a policy's lock can only grow. Retention (`-keep-daily 7 -keep-weekly 4`
and so on) forgets backups no rule keeps once their lock has ended. Chunks no backup
uses are then collected in rounds ordered by Raft: condemned, held for a grace period
(24 h), swept only if still unused as of the catalog just read, and deleted by each
node when its heartbeat answer says so. An upload in progress can never lose a chunk to
a sweep: a commit that overlapped one is refused and the client sends again.

## Running it for real

![Three sites: a node and two disks each, linked by a private network](docs/diagrams/ark-deployment.png)

- **Three failure domains.** Three machines, three VMs on different hosts, or three
  NAS boxes, ideally one off site. Each runs `arknode` as both a storage node and a
  metadata replica. With five nodes, put replicas on three.
- **A private network.** ARK speaks plain HTTP with a bearer token. Put the nodes on a
  private LAN, a VPN, or behind a TLS-terminating proxy.
- **Install** from a release tarball (Linux or macOS, amd64 or arm64), `make build`, or
  the Docker image. No Go needed on the nodes.
- **Size.** Raw disk is unique data times three. Today a node lists at most about a
  million chunks for repair, which is roughly **1 TB of unique data per three nodes**;
  five nodes hold about 1.7 TB. The limit is on the [roadmap](docs/roadmap.md).
- **Keep two things safe:** the keys (`raft.key`, `node.key`) and the token, and the
  replicas' Raft logs on a reliable disk, separate from the chunk disks you expect to
  replace.

Step by step, with the systemd unit and sizing for a 50-person company:
[docs/deploy.md](docs/deploy.md). Health, routine tasks and what to do when a node,
a disk or a token is lost: [docs/operate.md](docs/operate.md).

## Configuration

A few settings matter. All of them are in [docs/configure.md](docs/configure.md).

| Setting | Default | What it does |
|---|---|---|
| `ARK_TOKEN` | required | The cluster token, at least 16 characters. Treat it like a root password. |
| `ARK_META` | none | The metadata replicas a client asks, `URL,URL,URL`. |
| `arknode -dir` | required | Where a node keeps its chunks. Give it its own disk. |
| `arknode -listen` | `127.0.0.1:7600` | Use the host's private address. |
| `-replicas` / `-writes` | `3` / `2` | Copies of each chunk, and how many a write needs. |
| `-dead-after` | `30s` | How long a node may be silent before repair starts. |
| `-gc-grace` | `24h` | How long an unused chunk waits before it is swept. |
| `ark policy SET -lock 30d` | none | How long each backup in a set is locked. May only grow. |

## What is in it

| Capability | Status |
|---|---|
| Write-once, content-addressed chunk storage with a scrubber | ready |
| Three copies, two to acknowledge; automatic repair and rebalance | ready |
| Metadata on Raft (three or five replicas), signed traffic | ready |
| Signed per-node heartbeats | ready |
| Compliance locks, retention rules and safe collection | ready |
| Restore by id without the catalog | ready |
| Read-only MCP server for an assistant (`ark mcp`) | ready |
| Docker image and a three-node Compose demo | ready |
| Haven and Rewind use it as their store | ready |
| Transport encryption (TLS) | planned |
| Replacing a metadata replica; removing a node | planned |
| A metrics endpoint | planned |
| More than about a million chunks per node | planned |

## Security model

| Threat | What ARK does |
|---|---|
| A dead disk, a dead node, or two | Three copies; repair re-replicates from the rest |
| Bit rot or a torn write | Hash checked on every read and by the scrubber; the copy is quarantined and replaced |
| A stolen token tries to delete or shorten backups | Locked backups cannot be forgotten, nor their locks or the set's lock shortened, by any call |
| A stolen cluster token tries to speak Raft | Raft traffic is signed by each replica's own key; the token is not enough |
| A stolen token pretends to be a node | With a node key, a heartbeat must be signed by the node, fresh and not replayed |
| Root on one storage node | Altered copies fail their hash; repair restores from the others |
| A network partition | Only the side with a Raft majority commits |

Tested with a Raft simulator over thousands of seeds, a chaos test that kills nodes and
damages chunks during uploads, a collection simulation that loses chunks when its rules
are removed, fuzzed parsers, and scripts that run real processes and kill them.

**Not covered:** traffic is not encrypted; root on a majority of the Raft replicas can
rewrite the catalog; a stolen token can lock storage for up to 100 years (locks protect
data, not space); a lock's end is judged on the leader's clock. See [SECURITY.md](SECURITY.md)
and [DESIGN.md](DESIGN.md#threat-model).

## Measured results

Five nodes and three metadata replicas on one Apple-silicon laptop, every chunk on
three nodes, 256 MB of random files (`ARK_NUMBERS=1 go test ./chaos -run TestNumbers -v`):

| | |
|---|---|
| First backup (three fsynced copies) | 59 MB/s |
| The same tree again, unchanged | 0.47 s, nothing sent |
| Restore | 320 MB/s |
| A node holding 260 MB dies | every chunk back on three nodes 4.7 s after it is declared dead |
| Commit a backup in the catalog | p50 26 ms; sixteen clients at once, 409 a second |

## Works with

- **[Haven](https://github.com/Vasant18/Haven)** keeps its snapshots and its signed
  ledger in ARK, with put-only tokens for its agents.
- **[Rewind](https://github.com/Vasant18/Rewind)**, the undo for AI agents, can keep
  its timeline here (`rewind -ark URL,... -ark-name NAME -ark-lock 30d`).
- **An AI assistant** can explain cluster health from `ark mcp` (a WAYNE or any MCP
  client; a config and a prompt are in [`ops/`](ops)).

## Status and support

Version 0.1.0, an early release: the tests are thorough, but there has been no
independent audit and no long production run. Report problems as GitHub issues, and
vulnerabilities privately as described in [SECURITY.md](SECURITY.md). Go 1.27, standard
library only, MIT licence.

[Deploy](docs/deploy.md) · [Configure](docs/configure.md) · [Operate](docs/operate.md) ·
[How it works](docs/how-it-works.md) · [Design](DESIGN.md) · [Roadmap](docs/roadmap.md) ·
[Tests and ports](RUNNING.md) · [Changelog](CHANGELOG.md)
