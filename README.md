# ARK

**Autonomous Resilient Keep.** Distributed, immutable backup storage, in Go
with the standard library only: it preserves data when nodes, disks and
even admin credentials fail.

A file is cut into content-defined chunks. Each chunk is stored on several
nodes, named by its SHA-256, so every copy can be checked against its name.
When a node dies or a disk rots, the cluster copies what was lost from the
copies that remain. A backup is locked until its retention ends, and no call
deletes it before then, whoever makes it. See [DESIGN.md](DESIGN.md) for the
architecture, the threat model and the plan.

## Architecture

![ARK's architecture](docs/diagrams/ark-architecture.svg)

- **Storage nodes** keep chunks, each named by its SHA-256 and checked on every
  read. Which three nodes keep a chunk is worked out by every client alike, from
  the member list alone.
- **Metadata replicas** (three or five of the nodes, on Raft) keep the members and
  their health, the catalog of backups, each set's policy and the locks, and the
  sessions uploads run in. Their leader plans repair, applies retention and runs
  collection, and tells the nodes what to do in the answers to their heartbeats.
- **What stores in ARK**: the `ark` command, [Haven](https://github.com/Vasant18/Haven)
  and [Rewind](https://github.com/Vasant18/Rewind). `ark mcp` lets an agent read
  how the cluster is, and change nothing.

| | |
|---|---|
| [The packages, and what uses what](docs/diagrams/components.svg) | ![](docs/diagrams/components.svg) |
| [A backup: uploaded in a session, committed in the catalog](docs/diagrams/backup-flow.svg) | ![](docs/diagrams/backup-flow.svg) |
| [A backup under locks and retention, and an unused chunk under collection](docs/diagrams/lifecycle.svg) | ![](docs/diagrams/lifecycle.svg) |

The PlantUML sources and the Excalidraw file are beside the renders in
[docs/diagrams](docs/diagrams).

## Status

| Part | Status |
|---|---|
| Chunker, manifests, one storage node over HTTP, scrubber, `ark put/get` | done |
| Placement and replication across a static cluster | done |
| Raft, with a simulation tester | done |
| Metadata on Raft; failure detection | done |
| Repair, rebalance, chaos test | done |
| Locks, retention, GC | done |
| Hardening and numbers | done |
| Ops assistant | done |
| A Rewind backend | done |

## Try it

See [RUNNING.md](RUNNING.md) for the tests, the scripts and the ports they
use. By hand, with three nodes:

```
go build ./cmd/ark ./cmd/arknode
export ARK_TOKEN=$(openssl rand -hex 16)
for i in 1 2 3; do ./arknode -dir /tmp/ark-$i -listen 127.0.0.1:760$i & done
export ARK_NODES=a=http://127.0.0.1:7601,b=http://127.0.0.1:7602,c=http://127.0.0.1:7603
./ark put ~/src/project      # prints the backup's id
./ark ls ID
./ark get ID /tmp/restored
./ark status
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
  storing a chunk a node has costs nothing. Repair, below, puts them back
  with no backup running.

## Metadata (`meta/`)

Which nodes there are and how they are, and which backups exist, are kept
by three or five of the nodes, replicated by Raft.

```
arknode -gen-raft-key raft.key              # each replica's key; prints the public half
arknode -dir D -listen ADDR -id n1 -meta URL1,URL2,URL3 \
  -raft-id 1 -raft-key raft.key -raft-dir D/raft -raft-peers 1=URL1,2=URL2,3=URL3 -raft-keys 1=HEX1,2=HEX2,3=HEX3
export ARK_META=URL1,URL2,URL3
NODEPUB=$(arknode -gen-raft-key node1.key)  # the node's own key, for signed heartbeats
#   (and add -node-key node1.key to the arknode line above)
ark member add n1 URL1 $NODEPUB             # a node joins only when added
ark put -set laptop ~/src                   # stored, and recorded in the catalog
ark backups laptop
ark members                                 # health, silence, what each last reported
```

- **One loop owns each replica's Raft node.** It ticks, steps, saves to the
  WAL, sends, applies, then answers the writes and reads waiting on what
  was applied. A write is answered once applied in the term it was
  proposed in, a read once ReadIndex confirms it. Every command is
  idempotent and stamped with the proposer's time, so a client that cannot
  tell whether a write took effect sends it again, and every replica
  computes the same state.
- **A replica that does not lead answers 421 with the leader's address.**
  The client follows it, but only to a replica it was given, so the token
  goes nowhere an answer names.
- **Replicas sign what they send each other.** The cluster token, which
  every client and node holds, cannot speak Raft. Each replica has an
  Ed25519 key and signs each batch over its sender, receiver, time and
  body. A replica takes a batch only if it verifies against the sender's
  public key, within a minute, and keeps only the messages that sender
  sent, so a replica broken into speaks only as itself. The signature is
  in the header, over the sender, receiver, time and the body's length and
  SHA-256, so it is checked before a byte of the body is read; the body
  must then match. A claim nobody signed never holds anything. Each peer
  has two slots for bodies being read, so a replayed header can occupy
  only its own peer's, and a body has 5 s to arrive. Raft traffic needs the
  cluster token as well. A restored snapshot is held to what `Apply` lets
  in.
- **Sizes fit.** A sender splits its batches to fit the 16 MiB a peer
  takes. The state keeps a budget of the bytes its snapshot takes,
  counting JSON's escapes and base64's growth, and refuses what would
  pass it, besides caps of 1,000 members and 30,000 backups and member
  URLs of 512 bytes. Room is set aside for collection, so a full catalog
  can still be collected. A full state built of the worst names allowed,
  with every policy, session, sweep and condemned chunk it may hold, fits
  in one message. Retention keeps the catalog under its caps.
- **Failure detection.** Every node sends the leader a heartbeat each
  second. When each was last heard stays in the leader's memory; only a
  change of health goes through Raft. A node turns suspect after 5 s of
  silence and dead after 30 s, and alive when heard again. A new leader
  gives every node a full window before judging it, so a failover kills no
  live node. Heartbeats count only from nodes an operator added.
- **Clients follow health.** With `ARK_META`, `ark` takes the nodes
  from the metadata: dead ones are left out of placement, and suspect ones
  are read from but not written to, so placement does not move for a blip.
- **Tested:**
  - three replicas over HTTP with their logs on disk: a leader crash, a
    replica catching up from a snapshot, reads after writes, refused
    commands, forged, unsigned and replayed Raft traffic;
  - a node going silent: suspect, then dead, then alive again; a failover
    that kills no live node;
  - `scripts/meta.sh`: five real processes, killed with `kill -9`.

## Locks, retention and collection (`meta/`)

A backup is locked until its retention ends, and no call deletes it before
then, whoever makes it. What no backup uses is collected, without ever
taking a chunk a backup still needs, even one an upload in progress is
counting on.

```
ark policy laptop -lock 30d -keep-daily 7 -keep-weekly 4   # the lock may only grow
ark put -set laptop ~/src       # locked for 30 days from now
ark backups laptop              # each with the time it is locked until
ark lock laptop ID 365d         # lock one longer; never shorter
ark forget laptop ID            # refused until its lock ends
ark gc                          # how far collection has got
```

- **Locks.** A set's policy locks every backup committed to it, from the
  commit. A lock can be lengthened, never shortened, and a policy's lock
  can only grow, as S3 Object Lock's compliance mode works. A backup can
  be forgotten only once its lock has ended: by `ark forget`, or by
  retention. Committing the same tree again, which is the same backup,
  locks it afresh, so a set backed up daily without changes stays locked.
- **Retention** keeps, per set, the newest N backups and the newest of
  each of the last N days, ISO weeks and months (UTC), any rule keeping a
  backup keeping it. The leader forgets what no rule keeps, once its lock
  has ended, and nothing if no rule is set.
- **Collection** runs on the leader, every hour by default, in rounds
  ordered by Raft:
  1. *Condemn:* the chunks the nodes list that no backup's manifest uses.
  2. *Sweep*, after a grace (24 h by default): those still unused, as of
     the catalog the leader read them from. A backup committed since
     makes the state refuse the sweep; the next round works it out again.
  3. *Delete:* while the sweep is pending, each node listing a doomed
     chunk is told, in its heartbeat's answer, to delete it. The sweep is
     finished once every live node has been listed since it began without
     one, and no delete has been handed out for 30 s.

  A manifest that cannot be read stops the round: what it uses is
  unknown. Repair leaves doomed chunks alone.
- **Uploads and collection do not race.** The danger is an upload that
  finds a chunk stored, sends nothing, and commits after that chunk was
  deleted. So every upload runs in a session, begun in the metadata
  before the first chunk:
  - a session cannot begin while a sweep is pending, and a commit is
    refused, as swept, if a sweep was pending when its session began or
    finished since. The client uploads again in a new session, sending
    only what the sweep took. `ark put` does this by itself, and waits
    while a sweep is pending;
  - a node's deletes expire 20 s after the heartbeat whose answer
    carried them was sent, which is before the leader gave them, so
    however long the answer took none lands after the leader's 30 s wait,
    when it finishes the sweep. The expiry is checked by the monotonic
    clock and the wall clock both, for a machine that slept;
  - a delete takes only a copy put before the delete came: a put that
    links a copy, or finds one, counts as writing it then, and a put and
    a delete of one chunk never interleave. A chunk put again since, by an
    upload that needs it, stays;
  - a used session is kept until it expires, so a commit sent again late
    cannot bring back a backup forgotten, and swept, since.
- **Tested:**
  - the state machine: every call a stolen token can make against a
    locked backup (forget it, a second before its lock ends too, shorten
    its lock, weaken the policy, lock it past 100 years, set rules that
    keep nothing) is refused or changes nothing; sessions; rounds; a
    commit across a sweep in each of the ways it can overlap; a full state
    of every member, backup, policy, session, sweep and condemned chunk
    the budget lets in still fits in one Raft message;
  - **the protocol, simulated:** uploads that deduplicate, against
    collection, one step at a time from a seed, with the real state
    machine and the nodes, leader and network modelled: deletes in flight
    for up to 8 steps, nodes going down and coming back, backups forgotten
    at random. After every step, every chunk of every backup in the
    catalog is on some node. 300 seeds: 1,762 backups committed, 2,089
    commits refused as swept and sent again, 2,262 copies collected, no
    chunk lost. Take the expiry away and 4 of the 300 seeds lose a chunk;
    take the receipt rule away too and 98 do;
  - the worker: a delete takes a copy written before it came, not one
    written since, and nothing once it has waited past its expiry;
  - whole clusters: a forgotten backup's own chunks go from every disk
    and the ones it shared stay; three backups locked for 15 s survive
    every call above and ten rounds of collection and retention, then
    retention keeps the newest and the rest is collected; three uploaders
    back up overlapping trees for 6 s while collection runs every 200 ms
    and backups are forgotten as they go: every backup in the catalog
    restores, and the disks end holding only what those use;
  - `scripts/gc.sh`: three real processes collecting every second. A
    locked backup cannot be forgotten nor its lock shortened; a forgotten
    one's own chunks go from every disk; both others restore.
- **Checked against bugs planted on purpose.** Each of these fails a test:

  | Planted | Caught by |
  |---|---|
  | Commit whatever sweeps ran | the simulation |
  | Commit a session begun before a sweep that has finished since | the simulation; state tests |
  | Sweep with a backup committed after the references were read | the simulation; state tests |
  | Sweep a chunk its round never condemned | state tests |
  | Sweep before the grace | state tests |
  | Forget a locked backup | state tests |
  | Let a policy's lock shrink | state tests |
  | Let a lock shorten | state tests |
  | Commit twice in one session | state tests |
  | Commit the same backup again without locking it afresh | state tests |
  | Let retention forget a locked backup | state tests |
  | Retention keeping no newest backups | retention tests |
  | Delete a copy written after the delete came | worker tests |
  | Never let a delete expire | worker tests |
  | Time a delete from when it was queued, not from its heartbeat | worker tests |
  | Ignore the leader's limit on a delete | worker tests |
  | Leave a copy put again with its old time | store tests |
  | Leave a backup's manifest out of what it uses | the cluster tests |
  | Hand out no deletes | the cluster tests |
  | Plan repairs for chunks being swept | planner tests |

  Leaving the leader's doomed chunks out of the plan is not caught by the
  cluster tests, and is not a safety rule: a copy repair writes during a
  sweep is newer than the delete, so it stays, and a later delete takes
  it. The sweep only takes longer.
- **Known limits:**
  - a token holder can open the most sessions the state holds, a
    thousand, each lasting a day, and no other upload can begin until
    they expire; like filling the catalog, it is a denial of service a
    token allows;
  - a set with no policy locks nothing: its backups can be forgotten by
    anyone with the token;
  - locks run on the leader's clock: a leader whose clock is far ahead
    ends locks early. Run NTP. A clock that cannot be trusted is root on
    the leader, out of scope;
  - while a sweep is pending, about the 30 s wait after its last delete,
    no upload can begin. One round runs an hour, so uploads wait now and
    then;
  - a token holder can lock backups for up to 100 years, or commit them
    again, so storage is never freed: locks protect data, not space;
  - a round condemns at most 20,000 chunks.

## Repair (`repair/`)

The metadata leader keeps every chunk on its R nodes: after a node dies,
after rot, and after a node joins.

```
ark repair     # healthy, or what is under-replicated, misplaced or surplus
```

- **The leader plans; the nodes act.** A heartbeat carries the store's
  gen, which changes whenever a chunk arrives, is quarantined or is
  dropped. When it changes, the leader lists that node's chunks, at most
  once every 5 s, and a listing is exact only if the gen was the same
  before the first page and after the last. Every 2 s it plans from the
  listings; the answer to each heartbeat carries up to 32 of that node's
  tasks. None of it goes through Raft: it is rebuilt from the nodes, and
  a new leader starts afresh.
- **A missing copy is fetched by the node that should have it,** from up
  to three holders, alive ones first, and checked against its name on
  arrival. The leader moves no data. Chunks with the fewest copies go
  first. A node that is suspect or not listed yet gets no copies.
- **Make before break.** A copy outside a chunk's R nodes is surplus: a
  write that fell through, or a node that took a dead one's share and
  then saw it come back. It is dropped only when all R nodes are alive,
  listed afresh, and hold the chunk; and the node dropping it first reads
  the chunk from every one of the R and checks each copy. A copy they
  only claim to hold does not count.
- **An address is not a node.** Each node puts its id on every answer,
  in an `Ark-Node` header, and the id is checked on the answer that
  carries the data, so a name that resolves anew between two requests
  gains nothing. The leader takes a listing page only from the member's
  own id, and a dropping node takes a holder's copy only from the
  holder's, which is never its own. A member added, with the
  cluster token, under another spelling of a node's address (`localhost`
  for `127.0.0.1`, a second DNS name) therefore never counts that disk
  twice; the metadata also refuses one address under two ids outright,
  up to case, default ports and a trailing slash.
- **No API deletes a chunk.** A drop is a task in a heartbeat's answer,
  from the metadata the node was configured with; the node's HTTP API
  still has no delete. A drop must name at least two holders at distinct
  addresses, none of them the node itself.
- **Rot is a missing copy.** The scrubber, or any read, quarantines a bad
  copy; the gen changes, and repair fetches a good one.
- **Healthy** means every node in placement is listed afresh and every
  chunk is on exactly its R nodes.
- **Tested:**
  - the planner over random clusters (copies missing, surplus, nodes
    suspect, listings stale or unknown, tasks lost): no chunk ever loses a
    copy below what it had or R, no copy on one of a chunk's R nodes is
    ever dropped, and once every node is up and listed the cluster is
    whole in two rounds. 500 seeds by default, 5,000 pass;
  - the worker against real nodes: a damaged source, no good source, a
    drop with a holder missing or damaged, tasks it must refuse;
  - whole clusters in one process (`chaos/`): a dead node's chunks find
    new homes; every copy on one node rotted and repaired; two nodes
    joining take their share and the old copies go; a node that hangs
    when listed does not hold up planning; a member added under another
    spelling of a node's address stays unlisted and costs no copy;
  - **the chaos test:** five nodes, and while five backups upload, nodes
    are killed and started again (two down at most) and copies rot (at
    most one of any chunk). Then every backup restores byte for byte,
    and every chunk is on exactly its three nodes, each copy good. Two
    seeds by default; 20 pass, in three runs, with 2 to 9 kills and 1 to
    10 rotted copies a seed;
  - `scripts/chaos.sh`: the same with five real processes and `kill -9`.
    WAYNE's source tree (438 chunks), two nodes killed and 20 chunks
    damaged on a third's disk during an upload: healthy 25 to 38 s after
    both are back, 1,314 files on disk, exactly three for each chunk.
- **Checked against bugs planted on purpose.** Each of these fails a test:

  | Planted | Caught by |
  |---|---|
  | Drop before the chunk is whole on its R nodes | planner tests, the random clusters |
  | Drop a copy on one of the chunk's R nodes | the random clusters |
  | Copy to a suspect node | planner tests |
  | Copy in any order, not fewest first | planner tests |
  | Count a stale listing as whole | planner tests |
  | Call a cluster healthy on a stale listing | planner tests |
  | Drop without reading the holders' copies | worker tests |
  | Drop on the holders' word (HEAD), not their copies | worker tests |
  | Count the dropping node as a holder | worker tests |
  | Drop with one holder named | worker tests |
  | A drop that leaves the gen unchanged | store tests |
  | Take every listing as exact | the cluster tests |
  | Plan with dead nodes in placement | the cluster tests |
  | Plan tasks, hand none out | the cluster tests |
  | Wait for every listing before planning | the hung-node test |
  | Read a holder's copy without checking who served it | worker tests: an alias, a rebound address |
  | List a member whoever answers at its address | the alias test |
  | Take a member at another's address | metadata tests |
  | Restore a snapshot with one address twice | metadata tests |
- **Known limits:**
  - a node that lies about what it holds hides its losses from repair:
    its chunks then have R−1 real copies. Proving storage is out of scope;
  - root on the metadata leader can name holders it controls and have
    the nodes drop their copies; like a majority of the Raft nodes, it is
    out of scope;
  - a node added without a key beats on the cluster token alone, so whoever
    holds it can beat for that node, keeping a dead one alive or taking its
    tasks (its repairs wait until they are handed out again 30 s later); it
    cannot make a copy go, since every drop reads and checks real copies
    from nodes that say who they are. Give each node a key (`arknode
    -gen-raft-key`, `-node-key`, `ark member add ID URL KEY`) and its
    heartbeats are signed and not replayable; `ark members` marks the nodes
    that have none. The answer to a heartbeat is not signed;
  - a listing is the node's whole inventory, up to a million chunks, held in
    the leader's memory; it is kept up to date from the node's journal of
    what changed and read in full every ten minutes (`-full-list-every`),
    which is also when a copy removed behind the node's back is noticed;
  - `-replicas` must match on the nodes running replicas and on clients.

## Raft (`raft/`)

The metadata rests on Raft, implemented here.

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
  `ARK_SEED=N`.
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
  file), made read-only, and its directory synced. The API has no delete:
  only repair's checked drops and collection's deletes, in a heartbeat's
  answer, remove a copy.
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
- **Put-only tokens** (`ARK_PUT_TOKENS`) let a writer store chunks and ask
  whether one is held: `PUT` and `HEAD` of `/v1/chunks/{hash}`, nothing else.
  A host whose backups something else commits (Haven's agents, whose control
  plane commits for them) gets one instead of the cluster token: it can add
  data, and it cannot read a chunk, list a node, or reach the metadata.

## The ops assistant (`opsmcp/`, `ark mcp`)

`ark mcp` is a read-only MCP server about the cluster, on stdin and stdout, so
any agent that speaks MCP can be asked how the cluster is and can explain it.
Seven tools: `cluster_overview` (start here), `members`, `repair_status`,
`node_stats`, `list_backups`, `policies`, `gc_status`. With WAYNE, whose MCP
client was checked against it:

```
export ARK_META=URL1,URL2,URL3 ARK_TOKEN=...
wayne -mcp ops/servers.json "$(cat ops/ask.md) Is the cluster healthy?"
```

- **It cannot change anything.** The server reads through a `Source` with six
  methods, all reads (a test fails if one is added); every tool is annotated
  read-only; no argument reaches a write. Nothing in the storage path depends on
  a model: the agent is only ever a reader. With the cluster token in the
  server's environment it could, in principle, be given more, which is why that
  list is short and under test.
- **What the cluster says is data.** A node's name, an address and the error
  text a node returns are cleaned of control and hidden characters, so they
  cannot carry a line that looks like an instruction, and every answer begins by
  saying it is cluster data. Answers are cut at 24 KB and the backup list at the
  newest 200.
- **It asks the live nodes themselves,** and not the dead ones: every call to a
  node carries the cluster token, and a dead node's address may be someone
  else's by now. `node_stats` names the nodes it did not ask; `members` says
  they are dead.
- Checked on a real cluster: `scripts/ops.sh DIR` starts five nodes, asks, kills
  one with `kill -9`, asks again, and compares the catalog before and after.

## Haven on ARK

[Haven](https://github.com/Vasant18/Haven), clean recovery from ransomware, keeps
its snapshots, its ledger and its evidence here. Each protected directory is a set
(`haven/NAME`), and its ledger is two more, locked for a day and for years. Haven's
agents hold a put-only token: they store chunks, and their control plane, the one
holder of the cluster token, checks each snapshot's manifest and commits it in an
upload session. A snapshot judged suspect or infected, and the 48 before it, are
locked as `ark lock` locks them, so retention cannot take what a recovery needs.

## Rewind on ARK

[Rewind](https://github.com/Vasant18/Rewind), the undo for AI agents, can keep
its store here (`rewind -ark URL,... -ark-name NAME -ark-lock 30d`). Its
objects are ARK chunks; each record is a backup in the set `rewind/NAME`, whose
manifest lists the objects put since the last record, so collection counts them
in use; and the set's compliance lock keeps the timeline, and everything it points
to, from being forgotten, whatever the caller. The code is Rewind's (`arkstore/`,
a `store.Backend`), tested against a cluster in process and by
`scripts/ark-e2e.sh` in Rewind with the real binaries. It rests on what is
built here: that a chunk is kept while a backup lists it, that a commit a sweep
overlapped is refused so the writer sends again, and that locks only grow.

## Numbers

On a cluster: one machine (an Apple M2, 8 cores, a local SSD), five nodes and three metadata
replicas in one process over loopback, every chunk on three nodes, 256 MB of
random data in files of 0.25 to 3.5 MB. `ARK_NUMBERS=1 go test ./chaos -run
TestNumbers -v` and `ARK_NUMBERS=1 go test ./meta -run TestCommitNumbers -v` print
them; a run varies by 10 or 20 percent.

| | |
|---|---|
| Back up, first time | 4.6 s, 59 MB/s (each chunk is written, and fsynced, on three nodes) |
| Back up again, nothing changed | 0.47 s, nothing sent |
| Restore, one chunk at a time | 1.2 s, 220 MB/s |
| Restore, 8 read ahead (the default) | 0.84 s, 320 MB/s |
| Restore, 16 or 32 read ahead | 0.71 s, 375 MB/s |
| One 1 MiB chunk, read | p50 2.0 ms, p99 5.2 ms |
| One 1 MiB chunk, written to 3 nodes (2 must answer) | p50 19.5 ms, p99 31 ms |
| A node holding 260 MB dies | every chunk back on three nodes 4.7 s after it is declared dead (58 MB/s of copying); declaring takes 30 s by default |
| Commit a backup in the catalog (two Raft proposals), alone | p50 26 ms, p99 35 ms: two fsyncs in a row, the leader's and a follower's |
| Sixteen clients committing at once | 409 a second; 66 a second before proposals waiting together shared one write of the log |
| The chunker | 1.8 GB/s; SHA-256 is 2.5 GB/s |
| The metadata state machine, begin and commit of a backup | 37 µs |

Where the time goes (a CPU profile of the run): about half is system calls (the
writes and fsyncs of three copies of everything), 18 percent SHA-256 (the client
hashes each chunk, each node hashes what it stores, and reads are checked), the
rest scheduling. The two fixes the numbers led to: a restore reads chunks ahead
of the one it is writing, and the metadata loop takes in everything already
waiting before it writes its log.

On one node: over loopback, on an Apple M-series laptop (APFS), under other
load:

| | |
|---|---|
| Back up 1 GiB of random data, one node | 9.3 s (about 115 MB/s), 911 chunks |
| Back it up again | 4.2 s, nothing sent |
| Back up WAYNE's source tree (422 files, 18 MB) | 434 chunks; `diff -r` on the restore finds nothing |

## Tests

```
go test ./...
scripts/fuzz.sh [SECONDS]  # every fuzz target, 10 s each by default
scripts/e2e.sh DIR       # one node: back up DIR, restore, compare, damage a chunk
scripts/cluster.sh DIR   # five nodes, killed with kill -9 two at a time
scripts/meta.sh DIR      # five nodes with metadata: a node and the leader killed
scripts/chaos.sh DIR     # five nodes repairing themselves after kills and rot
scripts/gc.sh DIR        # three nodes: a locked backup holds, a forgotten one is collected
scripts/ops.sh DIR       # five nodes: the ops assistant's tools asked before and after a kill -9
```

Offline, no network.
