# Operating ARK

What to watch, what the routine tasks are, and what to do when something breaks.
The failure and recovery procedures here were run on a real three-node cluster;
upgrading and adding a node are the documented steps and have not yet been through
a release. For setup see
[deploy.md](deploy.md); for the flags, [configure.md](configure.md).

## Is it healthy?

Three commands answer it. On a healthy three-node cluster:

```
$ ark members
n1   alive   since 2026-12-25 05:44:55   silent 518ms   http://node1:7600   6 chunks, 896 bytes, 0 quarantined
n2   alive   since 2026-12-25 05:44:55   silent 500ms   http://node2:7600   6 chunks, 896 bytes, 0 quarantined
n3   alive   since 2026-12-25 05:44:55   silent 420ms   http://node3:7600   6 chunks, 896 bytes, 0 quarantined

$ ark repair
healthy: 6 chunks, 3 copies each; 0 under, 0 misplaced, 0 with surplus; 0 copies and 0 drops planned
n1   alive   6 chunks (fresh)   0 tasks   copied 0, dropped 0, failed 0
...
```

| What you see | Meaning |
|---|---|
| `alive` | Heartbeats arrive each second. |
| `suspect` | Silent for 5 s (`-suspect-after`). Clients still read from it but stop writing to it. Often a blip. |
| `dead` | Silent for 30 s (`-dead-after`). With a spare node the cluster re-copies its chunks there; with exactly three nodes it waits for the node to return. |
| `repairing: ... N under` | N chunks have fewer than three copies and are being copied. It ends on its own. |
| `quarantined` above 0 | A copy failed its hash check and was set aside. Repair replaces it. A rising number points at a failing disk. |

`ark status` gives the same per node as JSON, with the last scrub, and `ark gc`
shows collection. `ark backups` is the catalog and each backup's lock.

### Monitoring

ARK has no metrics endpoint in v0.1. [examples/check.sh](../examples/check.sh) turns
the commands above into a Nagios-style check (exit 0 OK, 1 warning, 2 critical),
tested through a node stopping, going dead and coming back:

```
OK: 3 nodes alive; healthy: 4 chunks, 3 copies each; ...
WARNING: suspect: n3
CRITICAL: dead: n3
WARNING: repairing: 4 chunks, 3 copies each; 4 under, ...
```

Run it every minute from cron or your monitoring agent. Logs go to standard error:
`journalctl -u arknode`, or `docker compose logs`. Worth alerting on: any line with
`failing` or `more than the leader lists`.

An assistant can read the same facts: `ark mcp` is a read-only MCP server (tools:
`cluster_overview`, `members`, `repair_status`, `node_stats`, `list_backups`,
`policies`, `gc_status`). It cannot change anything.

## Routine tasks

**Back up.** A schedule runs `ark put -set NAME PATH`. Check that the newest backup
in `ark backups NAME` is from last night.

**Drill a restore every month**, from a machine that is not a node:

```sh
ark get "$(ark backups files | tail -1 | awk '{print $4}')" /tmp/drill
diff -r /srv/files /tmp/drill
```

`get` refuses a destination that exists, and it checks every chunk against its
name, so a restore that finishes is a restore that is correct.

**Keep the backup ids somewhere else.** A backup's id is the hash of its manifest.
With the node addresses and an id, a restore needs no catalog at all (tested with
the metadata out of the picture):

```sh
ark -meta= -nodes n1=http://10.0.0.11:7600,n2=http://10.0.0.12:7600,n3=http://10.0.0.13:7600 get ID /restore
```

A nightly `ark backups > /somewhere/safe/ark-ids.txt` is cheap insurance.

**Retention.** Set it once per set (`ark policy`). The cluster forgets backups
whose rules no longer keep them and whose lock has ended, then collects chunks
nothing uses after the grace period (24 h). `ark gc` shows progress.

**Rotate the cluster token** (after a leak or a person leaves): put the new token
in every node's environment and restart them, then update every client. Do it in
one window: nodes that disagree on the token cannot talk to each other, so the
cluster is briefly unavailable. Tested: the new token is accepted, the old one is
refused, and the catalog and locks are untouched.

**Upgrade.** Replace the binary and restart one node at a time, and wait for
`ark repair` to say `healthy` before the next. Release notes in
[CHANGELOG.md](../CHANGELOG.md) say if a release changes a disk or wire format;
until one does, upgrade all nodes in the same window rather than leaving versions
mixed for long.

**Add a node.** Start `arknode` on the new host with a new id, then
`ark member add n4 URL KEY`. Rebalancing moves about its share of the chunks to
it. A new node cannot be a metadata replica: the Raft group's membership is fixed
when it is started.

## When something breaks

### A node died or is unreachable

Nothing to do for a short outage: backups continue on the nodes left (a write needs
two), and when the node returns, repair copies back what it missed. A tested example:
a node stopped for about a minute while a backup ran; backups kept succeeding, and
after the node started, `ark repair` showed `repairing: ... 2 under`, then `healthy`
nine seconds later.

Backups are refused only when fewer than two nodes can be reached.

### A node's data disk was lost or replaced

Start `arknode` on the new, empty disk with the same id and the same keys. It comes
back as an empty node and the cluster refills it. Tested by deleting one node's
chunk directory: four chunks were refilled and `ark repair` was `healthy` nine
seconds after the restart, and a restore afterwards worked.

### A metadata replica lost its Raft log

Keep each replica's `-raft-dir` on a reliable disk (a mirrored system disk), apart
from the chunk disks, which are the ones you expect to replace.

If a replica's Raft log is deleted, v0.1 does not bring it back: the replica starts
empty and its commit index stays at 0 while the others move on. The cluster keeps
working on the other two, but it is now one failure away from losing the catalog
majority, and `ark members` does not show it. Watch the replicas' status
(`GET /v1/meta/status` on each replica, with the token: `commit` should be the
same on all of them) and treat an empty replica as failed. Replacing a replica is
not supported yet; see [roadmap.md](roadmap.md). Your chunks and backups are not
affected by any of this: restoring by id needs only the nodes.

### A node shows quarantined copies

The node found a chunk that did not match its hash (bit rot or a failing disk). It
was set aside and repair fetches a good copy; nothing for you to do unless it keeps
growing. Then replace the disk.

### A backup was refused: `locked`

`refused: locked until ...` is the lock doing its job: a locked backup cannot be
forgotten, and its lock and its set's lock cannot be shortened, by anyone with any
credentials. Asking to shorten a lock leaves the longer one in place. To remove a
backup early there is no way; that is the point.

### I think the token leaked

Rotate it as above. An attacker with the token could not delete locked backups, but
they could have read data and added backups, and they could have locked space. Check
`ark backups` for sets or backups you do not recognise, and `ark policies`.

### Nodes disagree on the time

Lock ends are judged on the leader's clock, and heartbeats are checked against a
window. Keep NTP running on every node.

## Backing up ARK itself

- **The chunks are the data**, and they are already on three nodes. For the worst
  case (a fire), keep one node off site.
- **Keys and the token.** Keep copies of `raft.key`, `node.key` and the token in a
  password manager or safe, and of the replicas' public keys. Without the key a
  replica cannot sign for itself.
- **The Raft log** is replicated on the three replicas. Do not restore a replica from an
  older copy of its log: a replica that has forgotten what it voted for is outside
  what Raft guarantees.
- **Backup ids**, as above.

## What to practise

Once, before you depend on it: stop one node and run a backup; delete a node's chunk
directory and watch repair; restore a backup by id from the nodes without the
catalog. Each takes a minute and tells you what the failure looks like.
