# Changelog

## v0.1.0

First public release.

- Storage nodes that keep write-once chunks named by their SHA-256, checked on
  every read and by a background scrubber.
- Placement by rendezvous hashing; three copies of each chunk, two needed to
  acknowledge a write.
- Metadata (members, the backup catalog, locks, policies, collection state) on a
  Raft group of three or five replicas that sign their traffic.
- Failure detection by signed heartbeats, and automatic repair and rebalance.
- Compliance-mode locks that only grow, retention rules, and safe collection of
  chunks no backup uses.
- The `ark` command (`put`, `get`, `ls`, `backups`, `members`, `repair`,
  `forget`, `lock`, `policy`, `gc`, `status`, `mcp`) and the `arknode` server;
  `--version` on both.
- A read-only MCP server (`ark mcp`) for an assistant to explain cluster health.
- A Docker image and a three-node Compose demo.
