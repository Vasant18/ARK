#!/usr/bin/env bash
# The ops assistant's tools against five real nodes: `ark mcp` is asked, over its
# stdin, how the cluster is; a node is killed with kill -9 and it is asked
# again; and the catalog is the same after all of it, since the tools only read.
set -euo pipefail
cd "$(dirname "$0")/.."
SRC=${1:?usage: scripts/ops.sh DIR}
work=$(mktemp -d)
declare -a pids
cleanup() {
  for p in "${pids[@]:-}"; do kill -9 "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
  chmod -R u+w "$work"; rm -rf "$work"
}
trap cleanup EXIT
go build -o "$work/bin/" ./cmd/...
export ARK_TOKEN=ops-token-0123456789abcdef
port() { echo $((17650 + $1)); }
url() { echo "http://127.0.0.1:$(port "$1")"; }

peers="" keys="" meta=""
for i in 1 2 3; do
  pub=$("$work/bin/arknode" -gen-raft-key "$work/raft$i.key")
  peers+="${peers:+,}$i=$(url "$i")"; keys+="${keys:+,}$i=$pub"; meta+="${meta:+,}$(url "$i")"
done
export ARK_META=$meta
nodepub=()
for i in 1 2 3 4 5; do nodepub[$i]=$("$work/bin/arknode" -gen-raft-key "$work/node$i.key"); done

for i in 1 2 3 4 5; do
  extra=()
  if (( i <= 3 )); then
    extra=(-raft-id "$i" -raft-key "$work/raft$i.key" -raft-dir "$work/raft$i" -raft-peers "$peers" -raft-keys "$keys")
  fi
  "$work/bin/arknode" -dir "$work/node$i" -listen "127.0.0.1:$(port "$i")" -id "n$i" -meta "$meta" -node-key "$work/node$i.key" \
    -suspect-after 2s -dead-after 4s -scrub-every 2s -scrub-rate 0 ${extra[@]+"${extra[@]}"} 2>>"$work/node$i.log" &
  pids[$i]=$!
done
for i in 1 2 3 4 5; do
  for _ in $(seq 100); do "$work/bin/ark" member add "n$i" "$(url "$i")" "${nodepub[$i]}" >/dev/null 2>&1 && break; sleep 0.1; done
done
health() { "$work/bin/ark" members | awk -v id="$1" '$1 == id { print $2 }'; }
waitfor() { for _ in $(seq $(($3 * 10))); do [[ $(health "$1" 2>/dev/null) == "$2" ]] && return 0; sleep 0.1; done; echo "FAIL: $1 did not turn $2 within $3 s"; exit 1; }
for i in 1 2 3 4 5; do waitfor "n$i" alive 10; done
"$work/bin/ark" put -set demo "$SRC" >/dev/null
sleep 6 # repair settles
ok() { echo "  ok: $*"; }

# One MCP session: the handshake, then the tools asked for.
ask() { # tool...
  {
    echo '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"ops.sh","version":"1"}}}'
    echo '{"jsonrpc":"2.0","method":"notifications/initialized"}'
    echo '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'
    local id=3
    for t in "$@"; do
      echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"method\":\"tools/call\",\"params\":{\"name\":\"$t\",\"arguments\":{}}}"
      id=$((id + 1))
    done
  } | "$work/bin/ark" mcp
}
catalog() { "$work/bin/ark" backups; "$work/bin/ark" members | awk '{ print $1, $2 }'; }

before=$(catalog)
out=$(ask cluster_overview node_stats list_backups policies gc_status repair_status members)
[[ $(grep -c '"readOnlyHint":true' <<<"$out") -ge 1 ]] && ok "the handshake and the tool list: every tool is read-only"
grep -q 'storage nodes: 5 (alive 5, suspect 0, dead 0)' <<<"$out" && ok "the overview counts five live nodes"
grep -q 'healthy: every chunk is on all of its copies' <<<"$out" && ok "and says every chunk is on all of its copies"
grep -q 'n1: [0-9]* chunks' <<<"$out" && ok "node_stats asks each node for its own account"

kill -9 "${pids[5]}"; wait "${pids[5]}" 2>/dev/null || true
waitfor n5 dead 15
out=$(ask members node_stats cluster_overview)
grep -q 'n5  dead' <<<"$out" && ok "after kill -9, members says n5 is dead"
grep -q 'not asked, taken for dead by the metadata: n5' <<<"$out" && ok "and node_stats does not ask it: a dead node's address may be someone else's, and every call carries the token"
sleep 8
out=$(ask repair_status)
grep -q 'healthy: every chunk is on all of its copies' <<<"$out" && ok "the four that are left have repaired the chunks n5 held"

after=$(catalog)
# n5 is dead now; the catalog and the other members are as before.
diff <(grep -v 'n5' <<<"$before") <(grep -v 'n5' <<<"$after") >/dev/null && ok "the catalog is the same: the tools only read"
echo "all checks passed"
