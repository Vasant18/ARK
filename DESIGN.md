# VaultMesh: distributed, immutable backup storage

A backup on one disk dies with that disk, and a backup an attacker can delete
is no backup. VaultMesh keeps backups on several machines and refuses to lose
them:

- a file is cut into chunks, and each chunk is stored on several nodes,
  named by its SHA-256, so any copy can be checked against its name;
- a node that dies, or a disk that rots, costs nothing: the cluster notices,
  and copies what was lost from the copies that remain;
- a backup is locked until its retention ends. No call can delete it before
  then, whoever makes it.

The pitch is one test: upload a gigabyte, kill two of five nodes and corrupt
chunks on a third, and every byte still comes back, checked by hash, while
the cluster repairs itself to full strength.

## The one idea it rests on

Chunks are named by their content, so they never change. Two copies of a
chunk cannot disagree: a copy either hashes to its name or is damaged.
Storing chunks therefore needs no consensus at all. Any node can take any
chunk, a write can go to whichever nodes are up, and a read can take the
first copy that checks out.

What does change is small: which nodes are in the cluster, which backups
exist, how long each is locked, and which chunks are being collected. That
metadata lives in a Raft group of three or five nodes, so it survives the
loss of a minority and every node sees it in the same order.

```
                   vm (client): chunk, hash, upload, commit
                     |                       |
          chunks: to the R nodes      commits: to the Raft leader
          rendezvous hashing picks           |
                     |                 ┌─────┴──────────── metadata (Raft) ───┐
     ┌────────┬──────┴─┬────────┐     │ members and their state             │
   node 1   node 2   node 3   node 4  │ backups: manifest, time, lock-until │
   chunks   chunks   chunks   chunks  │ retention policies                  │
   scrub    scrub    scrub    scrub   │ chunks condemned by GC              │
     └──── heartbeats, inventories ──▶│ leader: failure detection, repair   │
                                      └─────────────────────────────────────┘
```

## Pieces

### Chunks and manifests (`chunk/`, `manifest/`)

- **Content-defined chunking** (FastCDC with a gear hash): 256 KiB minimum,
  1 MiB average, 4 MiB maximum. An insert near the start of a file changes
  one chunk, not every chunk after it, so the next backup of an edited file
  uploads almost nothing.
- **A manifest** lists a backup's files: path, mode, size, and the chunks in
  order. It is stored as a chunk itself, so it is replicated, deduplicated
  and checked the same way. A backup is its manifest's hash.

### Storage nodes (`node/`, `vmnode`)

- **Write-once, read-only files.** A chunk is written to a temporary file,
  synced, renamed into place under its hash, made read-only, and its
  directory synced. Writing a chunk that exists is a no-op.
- **Checked on every read.** A copy that does not hash to its name is never
  served. It is moved aside into quarantine and reported, and the client
  reads another copy.
- **Scrubbing.** Each node rehashes its chunks in the background, at a rate
  that leaves room for real work, so rot is found before anyone needs the
  chunk.
- **HTTP**, streaming: `PUT`, `GET`, `HEAD` on `/v1/chunks/{hash}`, a paged
  inventory, and node status. A `PUT` is hashed as it arrives and refused if
  it does not match its name. Every call needs the cluster token.

### Placement and replication (`place/`, `client/`)

- **Rendezvous hashing.** For each chunk, every live node gets a score,
  hash(chunk, node), and the R highest hold it (R = 3 by default). Every
  client computes the same answer from the membership alone, with no
  lookup. When a node leaves, only its chunks move; when one joins, it takes
  about 1/N of them.
- **Writes** go to the R chosen nodes and succeed once W have the chunk
  (W = 2). A node that is down is skipped; repair adds the missing copy
  later.
- **Reads** try the chosen nodes in order and take the first copy that
  checks. A missing or damaged copy costs a retry, not an error.
- **Deduplication.** The client asks whether a chunk exists before sending
  it. A second backup of the same data sends only what changed.

### Metadata (`raft/`, `meta/`)

- **Raft, implemented here:** leader election, log replication, a write-ahead
  log synced before every reply, snapshots to keep the log short, and
  requests sent on to the leader. Membership of the Raft group itself is
  fixed at start; membership of the storage cluster is data in it.
- **Built as a deterministic core** (M2): `Tick`, `Step` and `Ready`, as
  etcd's raft is, so the simulator drives the same code the nodes run. M3
  adds PreVote and CheckQuorum, so a partition costs no needless elections,
  and ReadIndex, so a read from the leader is linearizable.
- **The state machine** holds the members, the backups, retention policies
  and GC state. Every change is a log entry, so all replicas apply the same
  changes in the same order.
- **Tested by simulation.** A deterministic in-memory network drops, delays,
  duplicates and reorders messages, partitions nodes and crashes them, from a
  seed. Raft's safety properties are checked after every step: at most one
  leader per term, logs that match up to any common entry, and no committed
  entry ever lost or changed. A failing seed replays exactly.

### Failure detection and repair (`repair/`)

- **Heartbeats** (M3). Nodes report to the leader every second. A node
  silent for 5 s is suspect (still placed, not written to); after 30 s it
  is dead and leaves placement. When each node was last heard is the
  leader's alone, never logged; only changes of health are. A new leader
  starts every node's window afresh.
- **Inventories are pulled, not pushed** (M4). A heartbeat carries only
  the store's gen, which changes with every chunk that arrives, is
  quarantined or is dropped, and whose epoch changes when the store
  opens. When the gen moves, the leader lists the node's chunks, at most
  once every 5 s. A listing is exact if the gen was the same before its
  first page and after its last; it is fresh while the node's heartbeats
  still report that gen. Listings run on their own, a few at a time, so a
  slow node holds up only its own.
- **Repair is anti-entropy.** Every 2 s the leader compares where each
  chunk should be (rendezvous hashing over the nodes not dead) with the
  listings, and plans tasks for each node. The answer to a heartbeat
  carries up to 32; a task handed out is not handed out again for 30 s.
  - *Copy:* the placed node that lacks a chunk fetches it from up to
    three holders, alive ones first, and checks it on arrival. Fewest
    copies first. Suspect and unlisted nodes get no copies. The leader
    moves no data, so repair bandwidth spreads over the nodes.
  - *Drop:* a copy outside the chunk's R nodes is surplus.
- **Make before break.** A surplus copy is dropped only when all R placed
  nodes are alive, listed afresh and hold the chunk; and the dropping node
  first reads the chunk from each of them and checks every copy, so a copy
  only claimed does not count. A drop names at least two holders at
  distinct addresses, never the node itself, and each holder's copy must
  come in an answer carrying the id it is named by, so an alias of an
  address, or a name resolving anew, never counts one disk twice; the
  leader takes listing pages only on the same check. The
  node's HTTP API has no
  delete: a drop reaches a node only in the answer to its own heartbeat,
  from the metadata it was configured with.
- **Rot is repaired the same way.** A quarantined copy is a missing copy.
- **Why the plan is not in Raft:** it is derived from what the nodes hold,
  which changes far faster than anything worth logging, and every input
  can be had again from the nodes. A new leader rebuilds it in a few
  seconds; until a node is listed it gets no tasks and no drop counts on
  it.
- **Known gaps:** heartbeats prove only the cluster token, so a token
  holder can beat for a node and take its tasks, delaying repairs but
  dropping nothing (signed heartbeats would close it); a node lying about
  what it holds hides its losses (its chunks have R−1 real copies); root on the metadata leader can direct
  drops by naming holders it controls (out of scope, like a Raft
  majority); full listings cap at a million chunks a node and are redone
  in full when a node changes (incremental listings are M6).

### Immutability, retention and GC (`meta/`)

- **Locks.** A backup has a lock-until time. Until then nothing deletes it:
  no API takes a delete for it, and a retention policy can extend a lock
  but never shorten it. A stolen admin token cannot destroy locked backups.
- **Retention policies** per backup set, such as "keep 7 daily and 4
  weekly", decide when locks end.
- **GC without losing a backup being written.** A chunk no live backup uses
  is collected in two steps, both Raft entries:
  1. *condemn*: chunks unreferenced at that point are marked;
  2. *delete*, after a grace period: those still condemned are removed.

  A backup committed in between names its chunks, so committing it spares
  them. One committed after the delete names a chunk that is gone, and is
  refused, so the client uploads it again. Raft orders the three, so no
  interleaving loses a chunk a committed backup needs.

## Threat model

| Attacker | What they can do | What VaultMesh does |
|---|---|---|
| A dead disk, a dead node, or two | Lose chunks | R copies; repair re-replicates from the rest |
| Bit rot, a torn write | Damage a copy silently | Hash checked on every read and by the scrubber; damaged copies quarantined and repaired |
| A stolen admin or client token | Delete or shorten backups | Locked backups cannot be deleted or shortened by any call |
| Root on one storage node | Destroy or alter its copies | Altered copies fail their hash; repair restores from the others |
| A network partition | Split the cluster | Only the side with a Raft majority commits; the other side can still serve reads of chunks it holds |
| A stolen cluster token | Speak Raft: forge votes, entries, a snapshot | Raft traffic is signed by each replica's own key; the token is not enough |
| A stolen cluster token | Add a member at another spelling of a node's address, so repair counts one disk twice and drops the rest | One address under two ids is refused; the leader and every dropping node check the id each address answers with |
| A stolen cluster token | Beat for a node: keep it alive, take its tasks | Not closed: repairs wait for tasks to be handed out again; drops still need real, checked copies. Signed heartbeats would close it |
| Root on one Raft node | Speak as the other replicas | It signs only as itself; a forged batch does not verify |
| Root on a majority of the Raft nodes | Rewrite the metadata | Out of scope, stated plainly |

## Milestones

| # | Milestone | Done when |
|---|---|---|
| M0 | Chunker, manifests, one storage node over HTTP, scrubber, `vm put/get` against it | Round trips are exact; damaged copies are refused and quarantined; dedup measured |
| M1 | Placement and replication across a static cluster; reads with fallback | A file survives R−1 nodes down, in a multi-process test |
| M2 | Raft, with the simulation tester | Thousands of seeds with drops, partitions and crashes keep every safety property |
| M3 | Metadata on Raft: members, backups; failure detection by heartbeats | Membership and backups survive a leader crash; a silent node turns suspect, then dead |
| M4 | Repair and rebalance; chaos test | Kill nodes and corrupt chunks during an upload: every backup restores, and the cluster returns to R copies |
| M5 | Locks, retention, GC | Attacks with an admin token fail on locked backups; GC races with uploads lose nothing |
| M6 | Hardening and numbers | Fuzzed parsers; kill tests; throughput, latency and repair-time benchmarks |
| M7 | An ops assistant and a Rewind backend | A WAYNE agent explains cluster health from read-only tools; Rewind can keep its store on VaultMesh |

## Stack

Go 1.27, the standard library only. HTTP for chunks and for Raft, JSON for
control messages. Tests run offline. Nothing in the storage path depends on a
model: the assistant in M7 only reads.
