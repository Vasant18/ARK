# Roadmap and known gaps

What ARK does not do yet, found while preparing the first release. Each item is
something to plan around today.

| Gap | What it means today | Status |
|---|---|---|
| **No transport encryption** | Nodes serve plain HTTP and the token travels in the clear. Raft and heartbeat traffic is signed, not encrypted. Run on a private network or in a tunnel ([deploy.md](deploy.md)). | planned: TLS on every listener, with a pinned or private CA |
| **About a million chunks per node** | The leader lists a node's chunks to plan repair, up to 1,048,576 each. That is about 1 TB of unique data per three nodes at the average chunk size. Beyond it repair stops for that node. | planned: page the listing through the planner |
| **Replacing a metadata replica** | The Raft group's membership is fixed when it starts. A replica that loses its log does not catch up (its commit index stays 0) and counts as failed. | planned: add and remove replicas; catch-up for an empty replica |
| **Removing a storage node** | `ark member add` exists; there is no `member remove`. A retired node stays listed as dead. | planned |
| **One shared cluster token** | Every client holds the same token. Put-only tokens exist for senders; there are no per-user tokens or roles. | planned |
| **No metrics endpoint** | Health is read from `ark members` and `ark repair`; [examples/check.sh](../examples/check.sh) wraps them for monitoring. | planned: Prometheus metrics |
| **Locks use the leader's clock** | A lock's end is judged by the metadata leader. Keep clocks in sync. | known |
| **No installer or signed releases** | Release tarballs carry SHA-256 sums; they are not signed. | planned |
| **Root on a majority of the replicas** | Can rewrite the catalog. Chunks stay checked by hash, so data is not forgeable, but locks could be dropped. | out of scope; stated in [DESIGN.md](../DESIGN.md#threat-model) |
