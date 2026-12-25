# Configuration reference

ARK has two programs: `arknode`, the server (a storage node, and also a
metadata replica if you give it a Raft identity), and `ark`, the command line.
Everything is a flag or an environment variable; there is no config file. For
a service, put the flags in the unit file ([deploy.md](deploy.md)) and the
secrets in an environment file.

Defaults below are the ones in v0.1.0; `arknode -h` and `ark` with no
arguments print the same list.

## Environment variables

| Variable | Used by | Meaning |
|---|---|---|
| `ARK_TOKEN` | both | The cluster token, at least 16 characters. Every call to a node or a replica needs it. It is read from the environment, so it stays out of the process list. |
| `ARK_META` | `ark` | The metadata replicas, as `URL,URL,URL`. With it, `ark` asks the leader which nodes exist and how they are. Same as `-meta`. |
| `ARK_NODES` | `ark` | Without metadata: the storage nodes as `id=URL,id=URL`. Same as `-nodes`. |
| `ARK_PUT_TOKENS` | `arknode` | Put-only tokens, `token,token`, each at least 16 characters. A holder can store chunks and ask whether one is held, and nothing else: it cannot read a chunk, list a node or reach the metadata. For a host that sends data while something else commits the backup. |

## `arknode`

Storage and chunks:

| Flag | Default | Meaning |
|---|---|---|
| `-dir` | required | Where the node keeps its chunks. Give it its own disk or volume. |
| `-listen` | `127.0.0.1:7600` | Address to serve on. Use the host's private address, never a public one. |
| `-id` | none | This node's id (`n1`). Needed to send heartbeats. |
| `-scrub-every` | `1h` | How often to rehash every chunk. |
| `-scrub-rate` | `50` | Scrub speed in MB a second; `0` for no limit. |

Cluster and failure detection:

| Flag | Default | Meaning |
|---|---|---|
| `-meta` | none | The metadata replicas to send heartbeats to, `url,url,url`. |
| `-node-key` | none | This node's private key; its heartbeats are signed with it. Make one with `-gen-raft-key` and give the public half to `ark member add`. |
| `-suspect-after` | `5s` | Silence after which the leader marks a node suspect. |
| `-dead-after` | `30s` | Silence after which the leader marks it dead and plans repair. |
| `-replicas` | `3` | Copies of each chunk the leader keeps. Must match the clients' `-replicas`. |

Metadata replica (give all of these on the nodes that run one, 3 or 5 of them):

| Flag | Meaning |
|---|---|
| `-raft-id N` | This replica's number, from 1. |
| `-raft-key FILE` | This replica's private key. |
| `-raft-dir DIR` | Where the replica keeps its log. |
| `-raft-peers` | Every replica's address, `1=URL,2=URL,3=URL`. |
| `-raft-keys` | Every replica's public key, `1=HEX,2=HEX,3=HEX`. |

The Raft group's membership is fixed when it is started.

Collection and uploads (run by whichever replica leads):

| Flag | Default | Meaning |
|---|---|---|
| `-gc-every` | `1h` | How often the leader looks for chunks no backup uses. |
| `-gc-grace` | `24h` | How long an unused chunk stays condemned before it is swept. |
| `-session-ttl` | `24h` | How long an upload may take. |
| `-full-list-every` | `10m` | How often the leader reads a node's whole inventory again; between, it follows what changed. |

Utility:

| Flag | Meaning |
|---|---|
| `-gen-raft-key FILE` | Write a new key to FILE, print its public half and exit. A replica key and a node key are the same kind of key. |
| `-version` | Print the version and exit. |

## `ark`

Global flags, before the command:

| Flag | Default | Meaning |
|---|---|---|
| `-meta` | `$ARK_META` | The metadata replicas. |
| `-nodes` | `$ARK_NODES` | Storage nodes, when there is no metadata. |
| `-replicas` | `3` | Copies of each chunk (3, or all if fewer nodes). |
| `-writes` | `2` | Copies a write must reach (2, or `-replicas` if less). |
| `-version` | | Print the version and exit. |

Commands:

| Command | What it does |
|---|---|
| `put [-set NAME] PATH` | Back up a file or directory. Prints a summary and the backup's id. With metadata and `-set`, records it in the catalog under that set. |
| `ls ID` | List a backup's files. |
| `get [-prefetch N] ID DEST` | Restore into `DEST`, which must not exist. `N` chunks are read ahead (8). |
| `backups [SET]` | The catalog, or one set of it, with each backup's lock. |
| `members` | The storage nodes: health, since when, silence, what each last reported. |
| `member add ID URL [KEY]` | Add a storage node. With its public key, only heartbeats signed by it count. |
| `repair` | Every chunk's copies, as the leader sees them, and what repair is doing. |
| `forget SET ID` | Forget a backup once its lock has ended. |
| `lock SET ID UNTIL` | Lock a backup longer: a time or a duration (`90d`). Never shorter. |
| `policy SET [-lock 30d] [-keep-last N] [-keep-daily N] [-keep-weekly N] [-keep-monthly N]` | A set's retention: how long each backup is locked, and which are kept. A lock may only grow. |
| `policies` | Every set's policy. |
| `gc` | How far collection has got. |
| `status` | Every node's chunk count, bytes, quarantined copies and last scrub (JSON). |
| `mcp` | A read-only MCP server about the cluster on stdin and stdout, for an assistant. |

## Limits

| Limit | Value |
|---|---|
| Storage nodes in a cluster | 1,000 |
| Backups in the catalog | 30,000 (retention keeps it under this) |
| Backup sets with a policy | 1,000 |
| Longest lock | 100 years |
| Longest upload session | 7 days |
| Chunk size | 256 KiB to 4 MiB, about 1 MiB on average |

## Choosing values

- **Keep `-replicas` at 3 and `-writes` at 2** unless you have a reason. Two
  writes of three means a backup succeeds with one node down.
- **`-dead-after`** decides how soon repair starts after a node is lost. The
  default 30 s is right for a LAN. Raise it if nodes sleep or the network
  flaps, so a blip does not trigger a re-copy of a node's data.
- **`-gc-grace`** is your window to notice a mistake before collection frees
  space. A day is a sensible floor.
- **Retention.** A set with `-lock 30d -keep-daily 7 -keep-weekly 4
  -keep-monthly 12` keeps a week of dailies, a month of weeklies and a year of
  monthlies; each backup is locked for 30 days from its commit, so nothing is
  deleted early whatever credentials are used.
