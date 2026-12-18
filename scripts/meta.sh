#!/usr/bin/env bash
# Five real nodes, three of them also metadata replicas. The nodes are
# added through the metadata and send it heartbeats; a backup is recorded
# in the catalog. A storage node killed with kill -9 turns suspect, then
# dead, and backups go on without it. The metadata leader killed with
# kill -9 gives way to another, with the catalog whole. Both, started
# again, are alive again.
set -euo pipefail
cd "$(dirname "$0")/.."
SRC=${1:?usage: scripts/meta.sh DIR}
work=$(mktemp -d)
declare -a pids
cleanup() {
  for p in "${pids[@]:-}"; do kill -9 "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
  chmod -R u+w "$work"; rm -rf "$work"
}
trap cleanup EXIT
go build -o "$work/bin/" ./cmd/...
export VAULTMESH_TOKEN=meta-token-0123456789
port() { echo $((17620 + $1)); }
url() { echo "http://127.0.0.1:$(port "$1")"; }

peers="" keys="" meta=""
for i in 1 2 3; do
  pub=$("$work/bin/vmnode" -gen-raft-key "$work/raft$i.key")
  peers+="${peers:+,}$i=$(url "$i")"; keys+="${keys:+,}$i=$pub"; meta+="${meta:+,}$(url "$i")"
done
export VAULTMESH_META=$meta

start() {
  local i=$1 extra=()
  if (( i <= 3 )); then
    extra=(-raft-id "$i" -raft-key "$work/raft$i.key" -raft-dir "$work/raft$i" -raft-peers "$peers" -raft-keys "$keys")
  fi
  "$work/bin/vmnode" -dir "$work/node$i" -listen "127.0.0.1:$(port "$i")" -id "n$i" -meta "$meta" \
    -suspect-after 2s -dead-after 5s ${extra[@]+"${extra[@]}"} 2>>"$work/node$i.log" &
  pids[$i]=$!
}
stop() { kill -9 "${pids[$1]}"; wait "${pids[$1]}" 2>/dev/null || true; }
ok() { echo "  ok: $*"; }
fail() { echo "  FAIL: $*"; tail -5 "$work"/node*.log; exit 1; }
health() { "$work/bin/vm" members | awk -v id="$1" '$1 == id { print $2 }'; }
waitfor() { # id health seconds
  for _ in $(seq $(($3 * 10))); do [[ $(health "$1" 2>/dev/null) == "$2" ]] && return 0; sleep 0.1; done
  fail "n${1#n} did not turn $2 within $3 s; it is $(health "$1")"
}
leader() { # the replica whose own view says it leads
  for i in 1 2 3; do
    s=$(curl -s -H "Authorization: Bearer $VAULTMESH_TOKEN" "$(url "$i")/v1/meta/status" || true)
    [[ $s == *'"state":"leader"'* ]] && { echo "$i"; return; }
  done
}

for i in 1 2 3 4 5; do start "$i"; done
for i in 1 2 3 4 5; do
  for _ in $(seq 100); do "$work/bin/vm" member add "n$i" "$(url "$i")" >/dev/null 2>&1 && break; sleep 0.1; done
done
for i in 1 2 3 4 5; do waitfor "n$i" alive 10; done
ok "five nodes added through the metadata, all alive by their heartbeats"

out=$("$work/bin/vm" put -set src "$SRC")
id=$(tail -1 <<<"$out")
"$work/bin/vm" backups src | grep -q "$id" || fail "the backup is not in the catalog"
ok "a backup, recorded in the catalog: $(head -1 <<<"$out" | cut -d';' -f1)"

stop 5
waitfor n5 suspect 6
waitfor n5 dead 10
ok "node 5, killed with kill -9: suspect, then dead"
echo "written with node 5 dead" >"$work/after.txt"
after=$("$work/bin/vm" put -set after "$work/after.txt" | tail -1)
ok "a backup with node 5 dead goes to the four left"

lead=$(leader)
[[ -n $lead ]] || fail "no replica leads"
stop "$lead"
"$work/bin/vm" backups src | grep -q "$id" || fail "the catalog after the leader died"
new=""
for _ in $(seq 100); do new=$(leader); [[ -n $new && $new != "$lead" ]] && break; sleep 0.1; done
[[ -n $new && $new != "$lead" ]] || fail "no new leader"
ok "the metadata leader (node $lead), killed with kill -9: node $new leads, the catalog is whole"
rm -rf "$work/r1" "$work/r2"
"$work/bin/vm" get "$id" "$work/r1" >/dev/null || fail "a restore with nodes $lead and 5 down"
diff -r "$SRC" "$work/r1" >/dev/null || fail "the restore differs"
"$work/bin/vm" get "$after" "$work/r2" >/dev/null && cmp -s "$work/after.txt" "$work/r2/after.txt" || fail "the second backup"
ok "both backups restore with nodes $lead and 5 down, and diff -r finds nothing different"

start "$lead"; start 5
waitfor "n$lead" alive 15
waitfor n5 alive 15
ok "started again, nodes $lead and 5 are alive"
echo "all checks passed"
