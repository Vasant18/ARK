# Deploying ARK

How to run ARK for real: what it needs, how to lay it out, how to install it,
and how big to make it. For the settings themselves see
[configure.md](configure.md); for running it afterwards, [operate.md](operate.md).

## What a real cluster is

ARK keeps every chunk on three storage nodes and treats a backup as safe once two
have it. That only protects you if the nodes fail independently, so a real cluster
is **three or more separate failure domains**: three machines, three VMs on
different hosts, three NAS boxes, or three disks on three hosts. Three containers
on one disk are a demo, not a backup.

A typical layout for a company of 50 to 500 people:

| Role | Where | Notes |
|---|---|---|
| Node 1 | The server room | A small Linux box or VM with its own disks |
| Node 2 | A different rack, host or building | Separate power and disks |
| Node 3 | Off site: another office or a cloud VM | Over a VPN. It is the copy that survives a fire or a flood. |
| Clients | The machines you back up from | They run `ark` and need only the token and the replicas' addresses |

Each of the three nodes is both a storage node and a metadata replica (a member of
the Raft group that keeps the catalog). With five nodes, run replicas on three of
them.

## Requirements

- Linux (x86-64 or arm64) for the nodes. macOS works for trying it.
- Go is **not** needed: use the release binaries or the Docker image.
- Clocks kept in sync (chrony or systemd-timesyncd). Locks and heartbeats use
  time; the leader's clock decides a lock's end.
- A private network between the nodes and the clients. **ARK speaks plain HTTP
  with a bearer token.** Heartbeats and Raft traffic are signed, but nothing is
  encrypted, so a token on an open network can be read. Use a private LAN, a
  WireGuard or IPsec tunnel between sites, or a TLS-terminating proxy in front of
  each node. Never expose a node's port to the internet.
- One TCP port per node (7600 by default), open between nodes and from clients.

## Sizing

- **Raw disk** is the unique data times three (every chunk is on three nodes).
  Chunks are shared between backups, so ten daily backups of a file server that
  changes 3% a day cost about 1.3 times the data once, not ten times.
- **A limit to plan around today:** the leader lists each node's chunks to plan
  repair, and it will list at most about a million (1,048,576) per node. Chunks
  average 1 MiB, so that is roughly **1 TB of unique data on each node's share**.
  With three nodes every node holds every chunk, so a three-node cluster holds
  about 1 TB of unique data; five nodes hold about 1.7 TB; ten about 3.3 TB. Many
  small files make small chunks and lower the byte figure. Past the limit, repair
  stops working on that node and the leader logs it. Lifting this is on the
  [roadmap](roadmap.md).
- **Catalog:** up to 30,000 backups and 1,000 nodes. Retention keeps a set under
  that.
- **Speed:** on one laptop with five nodes, a first backup ran at 59 MB/s and a
  restore at 320 MB/s, and a node holding 260 MB was repaired in 4.7 s. See
  [how-it-works.md](how-it-works.md#numbers). Over a WAN link the link is the limit.
- **Memory and CPU** are small: a node hashes chunks and serves files.

An example for a 50-person company with 600 GB on its file server, nightly backups
and a year of history (7 dailies, 4 weeklies, 12 monthlies): about 800 GB of unique
chunks, so three nodes with 1 TB each, comfortably inside the limit.

## Install

Pick one.

**Release binary** (Linux or macOS, `amd64` or `arm64`):

```sh
curl -LO https://github.com/Vasant18/ARK/releases/download/v0.1.0/ark-v0.1.0-linux-amd64.tar.gz
curl -LO https://github.com/Vasant18/ARK/releases/download/v0.1.0/SHA256SUMS
sha256sum -c --ignore-missing SHA256SUMS           # shasum -a 256 -c on macOS
tar xzf ark-v0.1.0-linux-amd64.tar.gz
sudo install ark-v0.1.0-linux-amd64/ark ark-v0.1.0-linux-amd64/arknode /usr/local/bin/
arknode --version
```

**From source** (Go 1.27 or later):

```sh
git clone https://github.com/Vasant18/ARK && cd ARK
make build                    # bin/ark and bin/arknode
make dist                     # tarballs for every platform, with SHA256SUMS
```

**Docker:** `make docker` builds `ark:<version>`; the image runs `arknode` as an
unprivileged user and keeps its data in `/var/lib/ark`. The Compose file in the
repository is the demo; for a real cluster run one container per host with the
same flags as below and a volume on a dedicated disk.

## Set up three nodes

The addresses below are examples: nodes `10.0.0.11`, `10.0.0.12` and `10.0.0.13`.

**1. A token**, once, shared by every node and client (at least 16 characters):

```sh
openssl rand -hex 24
```

On each node put it in `/etc/ark/arknode.env` (mode 0600, owned by root):
`ARK_TOKEN=...`. Treat it like a root password: it can read everything and add
backups. Put-only tokens (`ARK_PUT_TOKENS`) are for a sender whose backups something
else commits, as Haven's agents do.

**2. Keys**, on each node. A replica key signs Raft traffic; a node key signs the
node's heartbeats. Each command writes the private key to the file and prints the
public key:

```sh
sudo mkdir -p /etc/ark /var/lib/ark && sudo useradd --system --home /var/lib/ark ark
sudo arknode -gen-raft-key /etc/ark/raft.key      # prints the replica's public key
sudo arknode -gen-raft-key /etc/ark/node.key      # prints the node's public key
sudo chown ark /etc/ark/*.key /var/lib/ark && sudo chmod 600 /etc/ark/*.key
```

Write down the six public keys (they are not secret) and **back up the private
key files**: a replica cannot sign for itself without its key, and the Raft group's
membership is fixed when it starts.

**3. The service**, on each node, from [examples/systemd/arknode.service](../examples/systemd/arknode.service).
Change `-id`, `-listen` and `-raft-id` for the host (`n1`/`1`, `n2`/`2`, `n3`/`3`)
and put the three replica public keys in `-raft-keys` (the unit passes
`systemd-analyze verify`):

```sh
sudo cp examples/systemd/arknode.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now arknode
journalctl -u arknode -f
```

**4. Add the nodes.** A node counts only once it is added. Adding it with its
public key means only heartbeats signed by that node count, so the token alone
cannot speak for it. From any machine:

```sh
. examples/ark.env            # ARK_TOKEN and ARK_META, edited to your addresses
ark member add n1 http://10.0.0.11:7600 <n1 node public key>
ark member add n2 http://10.0.0.12:7600 <n2 node public key>
ark member add n3 http://10.0.0.13:7600 <n3 node public key>
ark members                   # all three alive after a few seconds
```

If `member add` fails right after the services start, wait a few seconds and run it
again: the replicas need a moment to elect a leader.

**5. A first backup and a restore test**, before relying on it:

```sh
ark policy files -lock 30d -keep-daily 7 -keep-weekly 4 -keep-monthly 12
ark put -set files /srv/files
ark get "$(ark backups files | tail -1 | awk '{print $4}')" /tmp/restore-test
diff -r /srv/files /tmp/restore-test && echo identical
```

## Backing up on a schedule

`ark put` is the whole job: it sends only what changed, so a nightly run is quick.
A cron entry or a systemd timer on the machine being backed up is enough:

```
# /etc/cron.d/ark-files
30 1 * * *  backup  . /etc/ark/ark.env && ark put -set files /srv/files >> /var/log/ark-put.log 2>&1
```

Retention and locks are the set's policy, applied by the cluster, so the schedule
does not need cleanup jobs.

## Other layouts

- **Five nodes.** Run `arknode` on five hosts, with replicas (`-raft-id`) on three
  or five of them. More nodes raise the capacity and the number of failures the
  cluster repairs through.
- **Haven and Rewind.** Haven keeps its snapshots and ledger here; Rewind can keep
  its timeline here (`rewind -ark ...`). Give their agents put-only tokens. See
  their documentation.
- **A one-host demo.** `docker compose up -d --build` starts three nodes on one
  machine. See the README. Not a backup. Each node gets only its own private keys;
  on real hosts the same rule applies, because each node makes its keys on itself and
  only the public keys travel (step 2 above).

## Before you rely on it

- Run a restore from a client that has never seen the data.
- Stop one node and confirm a backup still succeeds and repair finishes when it
  returns (`ark members`, `ark repair`).
- Write the token and the key files into your password manager or safe.
- Put the endpoints inside a tunnel or private network.
