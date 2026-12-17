#!/usr/bin/env bash
# Five real nodes. Back a tree up with R=3; kill -9 any two nodes and
# restore it; bring them back and kill two others; restore again. Then a
# backup with three nodes down still lands W=2 copies, which a restore
# finds once they are back.
set -euo pipefail
cd "$(dirname "$0")/.."
SRC=${1:?usage: scripts/cluster.sh DIR}
work=$(mktemp -d)
declare -a pids
cleanup() { for p in "${pids[@]:-}"; do kill -9 "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done; chmod -R u+w "$work"; rm -rf "$work"; }
trap cleanup EXIT
go build -o "$work/bin/" ./cmd/...
export VAULTMESH_TOKEN=cluster-token-0123456789
nodes=""
for i in 1 2 3 4 5; do nodes+="${nodes:+,}n$i=http://127.0.0.1:1761$i"; done
export VAULTMESH_NODES=$nodes
start() { "$work/bin/vmnode" -dir "$work/node$1" -listen "127.0.0.1:1761$1" 2>>"$work/node$1.log" & pids[$1]=$!; }
stop() { kill -9 "${pids[$1]}"; wait "${pids[$1]}" 2>/dev/null || true; }
for i in 1 2 3 4 5; do start $i; done
sleep 0.5

ok() { echo "  ok: $*"; }
fail() { echo "  FAIL: $*"; exit 1; }
restore() {
  rm -rf "$work/restored"
  "$work/bin/vm" get "$1" "$work/restored" >/dev/null || fail "restore with $2"
  diff -r "$SRC" "$work/restored" >/dev/null || fail "the restore with $2 differs"
  ok "restored with $2, and diff -r finds nothing different"
}

out=$("$work/bin/vm" put "$SRC")
id=$(tail -1 <<<"$out")
echo "  $(head -1 <<<"$out")"
copies=$(find "$work"/node*/chunks -type f | wc -l | tr -d ' ')
chunks=$(find "$work"/node*/chunks -type f -exec basename {} \; | sort -u | wc -l | tr -d ' ')
(( copies == 3 * chunks )) || fail "$copies copies of $chunks chunks"
ok "$chunks chunks, $copies copies: three of each"

stop 2; stop 4
restore "$id" "nodes 2 and 4 killed"
start 2; start 4; sleep 0.3
stop 1; stop 5
restore "$id" "nodes 1 and 5 killed"
start 1; start 5; sleep 0.3

stop 1; stop 2; stop 3
echo "new data, written with three nodes down" > "$work/new.txt"
new=$("$work/bin/vm" put "$work/new.txt" | tail -1) || fail "a backup with three nodes down"
ok "a backup with three nodes down still stores it"
start 1; start 2; start 3; sleep 0.3
rm -rf "$work/r2"; "$work/bin/vm" get "$new" "$work/r2" >/dev/null
cmp -s "$work/new.txt" "$work/r2/new.txt" || fail "the backup made with three nodes down"
ok "and restores once they are back"
stop 2; stop 3; stop 4; stop 5
if "$work/bin/vm" put "$work/new.txt" >/dev/null 2>"$work/err"; then fail "a backup with one node up"; fi
grep -q "of the 2 copies needed were stored" "$work/err" || fail "$(cat "$work/err")"
ok "with one node up a backup is refused: 1 of the 2 copies needed"
echo "all checks passed"
