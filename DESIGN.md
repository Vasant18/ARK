# ARK: distributed, immutable backup storage

A backup on one disk dies with that disk, and a backup an attacker can delete
is no backup. ARK keeps backups on several machines and refuses to lose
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
                   ark (client): chunk, hash, upload, commit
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

### Storage nodes (`node/`, `arknode`)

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
- **Built as a deterministic core:** `Tick`, `Step` and `Ready`, as
  etcd's raft is, so the simulator drives the same code the nodes run. It
  has PreVote and CheckQuorum, so a partition costs no needless elections,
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

- **Heartbeats.** Nodes report to the leader every second. A node
  silent for 5 s is suspect (still placed, not written to); after 30 s it
  is dead and leaves placement. When each node was last heard is the
  leader's alone, never logged; only changes of health are. A new leader
  starts every node's window afresh.
- **Inventories are pulled, not pushed.** A heartbeat carries only
  the store's gen, which changes with every chunk that arrives, is
  quarantined or is dropped, and whose epoch changes when the store
  opens. When the gen moves, the leader lists the node's chunks, at most
  once every 5 s. A listing is exact if the gen was the same before its
  first page and after its last; it is fresh while the node's heartbeats
  still report that gen. Listings run on their own, a few at a time, so a
  slow node holds up only its own.
  - *What changed, not everything.* The node keeps a journal of its last 65 536
    changes, each numbered by the gen it brought the store to, and answers
    `GET /v1/changes?epoch=E&since=N` with what happened after that gen. The
    leader, holding a listing at gen N, asks for the changes since and applies
    them to it in place, so a node with a million chunks that stored two is
    followed in two entries. The node says it cannot tell (`full`) when the
    epoch is another (it was reopened), the gen is too old for the journal, or
    more than 20 000 things happened; the leader then lists it in full. It also
    lists every node in full every 10 minutes whatever the journal says, since
    the journal is what the node counted and the listing is what is on its
    disk: a copy removed behind its back is found that way and put back.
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
- **Signed heartbeats.** A node added with a public key
  (`ark member add ID URL KEY`) is believed only when its heartbeat is
  signed with the matching private key (`arknode -node-key`): the signature
  covers the node's id, the time and the body's hash, the time must be near
  the leader's and later than the last accepted from that node, so a
  captured heartbeat cannot be moved to another node or played again, and a
  leader takes none signed before its own term began (so one captured under
  the last leader is not played to the next). A key is given when the member
  is added and never after: the token could otherwise set one on a node that
  has none, take over its identity and shut it out. A member without a key
  still beats on the token alone, and `ark members` says so; the nodes'
  clocks must agree with the leader's to within a few seconds.
- **Known gaps:** a member without a key can be beaten for by a token holder,
  who then keeps a dead node alive or takes its tasks, dropping nothing
  (give every node a key); the answer to a heartbeat is not signed, so
  someone who can alter traffic between a node and the leader can alter its
  tasks (a drop still reads and checks real copies first); a node lying about
  what it holds hides its losses (its chunks have R−1 real copies); root on the metadata leader can direct
  drops by naming holders it controls (out of scope, like a Raft
  majority); a listing is capped at a million chunks a node, and read in full
  every ten minutes.

### Immutability, retention and GC (`meta/`)

- **Locks.** A backup has a lock-until time, set at commit from its set's
  policy. Until then nothing forgets it: the state machine refuses the
  forget, whoever proposes it, retention included. A lock can be extended,
  never shortened, and a policy's lock can only grow (compliance mode). A
  stolen admin token cannot destroy locked backups. Committing the same
  backup again locks it afresh.
- **Retention policies** per set (keep the last N; the newest of each of
  the last N days, weeks, months) choose which backups the leader forgets
  once their locks have ended.
- **The race GC must win.** A chunk is referenced by a backup only once
  the backup commits, but an upload counts on chunks long before: it skips
  any chunk already stored. A collector that deletes a chunk no committed
  backup uses can delete one an upload is about to commit.
- **Sessions.** An upload begins a session, a Raft entry, before its first
  chunk, and commits in it. The state counts every command applied
  (`Seq`), so sessions, sweeps and commits are ordered.
- **Rounds**, each step a Raft entry:
  1. *condemn:* the chunks the nodes list that no backup uses;
  2. *sweep*, after a grace: those still unused, as of the command count
     the leader read the catalog at. The state refuses the sweep if a
     backup was committed after that count;
  3. *swept:* the leader records the sweep finished once every live node
     was listed since without a doomed chunk, and no delete for it was
     handed out for TaskTimeout.
- **The rules that make it safe:**
  - no session begins while a sweep is pending;
  - a commit is refused if any sweep was pending when its session began,
    or has finished since (its `Done` count is past the session's
    `Began`): the upload may have counted on a chunk the sweep took. The
    client uploads again, in a new session;
  - a node drops a delete once 20 s, and two thirds of TaskTimeout as
    the task says, have passed since it sent the heartbeat the delete
    came in the answer to: that is before the leader gave it, so no
    delete lands after the leader's TaskTimeout wait, whatever the answer
    took. Monotonic and wall time are both checked;
  - a delete takes a copy only if it was put before the delete came, by
    the node's own clock: a put links or renews the copy's time, under a
    per-chunk lock it shares with deletes, so a chunk put again for a new
    upload stays even if a delete is late;
  - a used session stays until it expires, so a commit resent late cannot
    bring back a backup forgotten, and swept, since.
- **Tested by simulation** with the real state machine: uploads that
  deduplicate, collection, forgets, deletes in flight, nodes down and up,
  one step at a time from a seed, checking after every step that every
  committed backup's chunks are on some node. Take the expiry away and
  seeds lose chunks; take the receipt rule too and many more do.
- **Known gaps:** locks run on the leader's clock; no upload begins while
  a sweep is pending; storage locked by a token holder is never freed.

## Threat model

| Attacker | What they can do | What ARK does |
|---|---|---|
| A dead disk, a dead node, or two | Lose chunks | R copies; repair re-replicates from the rest |
| Bit rot, a torn write | Damage a copy silently | Hash checked on every read and by the scrubber; damaged copies quarantined and repaired |
| A stolen admin or client token | Delete or shorten backups | Locked backups cannot be forgotten, nor their locks or their set's lock shortened, by any call; collection takes only what no backup uses, and never what an upload in progress counts on |
| A stolen admin or client token | Lock everything for a century | Not closed: locks protect data, not space |
| Root on one storage node | Destroy or alter its copies | Altered copies fail their hash; repair restores from the others |
| A network partition | Split the cluster | Only the side with a Raft majority commits; the other side can still serve reads of chunks it holds |
| A stolen cluster token | Speak Raft: forge votes, entries, a snapshot | Raft traffic is signed by each replica's own key; the token is not enough |
| A stolen cluster token | Add a member at another spelling of a node's address, so repair counts one disk twice and drops the rest | One address under two ids is refused; the leader and every dropping node check the id each address answers with |
| A stolen cluster token | Beat for a node: keep it alive, take its tasks | Closed for members added with a key: a heartbeat must be signed by the node, fresh and not replayed. Not closed for members without one: repairs wait for tasks to be handed out again, and drops still need real, checked copies |
| Root on one Raft node | Speak as the other replicas | It signs only as itself; a forged batch does not verify |
| Root on a majority of the Raft nodes | Rewrite the metadata | Out of scope, stated plainly |

## What is built, and when each part is done

| Part | Done when |
|---|---|
| Chunker, manifests, one storage node over HTTP, scrubber, `ark put/get` against it | Round trips are exact; damaged copies are refused and quarantined; dedup measured |
| Placement and replication across a static cluster; reads with fallback | A file survives R−1 nodes down, in a multi-process test |
| Raft, with the simulation tester | Thousands of seeds with drops, partitions and crashes keep every safety property |
| Metadata on Raft: members, backups; failure detection by heartbeats | Membership and backups survive a leader crash; a silent node turns suspect, then dead |
| Repair and rebalance; chaos test | Kill nodes and corrupt chunks during an upload: every backup restores, and the cluster returns to R copies |
| Locks, retention, GC | Attacks with an admin token fail on locked backups; GC races with uploads lose nothing |
| Hardening and numbers | Fuzzed parsers and state machine; kill tests; signed heartbeats; listings that follow changes; throughput, latency and repair-time measured (README, Numbers) |
| An ops assistant | An MCP server of read-only tools (`ark mcp`) that a WAYNE agent explains cluster health from; it changes nothing |
| A Rewind backend | Rewind keeps its store on ARK: objects as chunks, the timeline as locked backups (`arkstore` in Rewind) |

## Stack

Go 1.27, the standard library only. HTTP for chunks and for Raft, JSON for
control messages. Tests run offline. Nothing in the storage path depends on a
model: the planned ops assistant only reads.
