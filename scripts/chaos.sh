#!/usr/bin/env bash
# Five real nodes, three of them metadata replicas, repairing themselves.
# While a backup uploads, two nodes are killed with kill -9 and chunks on
# a third are damaged on disk. The backup goes on without them. The nodes
# start again; the scrubber finds the rot; repair copies what was lost and
# drops what is surplus, until every chunk is on exactly three nodes.
# Then the backups restore, and diff -r finds nothing different.
set -euo pipefail
cd "$(dirname "$0")/.."
SRC=${1:?usage: scripts/chaos.sh DIR}
work=$(mktemp -d)
declare -a pids
cleanup() {
  for p in "${pids[@]:-}"; do kill -9 "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
  chmod -R u+w "$work"; rm -rf "$work"
}
trap cleanup EXIT
go build -o "$work/bin/" ./cmd/...
export ARK_TOKEN=chaos-token-0123456789
port() { echo $((17630 + $1)); }
url() { echo "http://127.0.0.1:$(port "$1")"; }

peers="" keys="" meta=""
for i in 1 2 3; do
  pub=$("$work/bin/arknode" -gen-raft-key "$work/raft$i.key")
  peers+="${peers:+,}$i=$(url "$i")"; keys+="${keys:+,}$i=$pub"; meta+="${meta:+,}$(url "$i")"
done
export ARK_META=$meta
# Every storage node has a key and signs its heartbeats.
nodepub=()
for i in 1 2 3 4 5; do nodepub[$i]=$("$work/bin/arknode" -gen-raft-key "$work/node$i.key"); done

start() {
  local i=$1 extra=()
  if (( i <= 3 )); then
    extra=(-raft-id "$i" -raft-key "$work/raft$i.key" -raft-dir "$work/raft$i" -raft-peers "$peers" -raft-keys "$keys")
  fi
  "$work/bin/arknode" -dir "$work/node$i" -listen "127.0.0.1:$(port "$i")" -id "n$i" -meta "$meta" -node-key "$work/node$i.key" \
    -suspect-after 2s -dead-after 5s -scrub-every 2s -scrub-rate 0 ${extra[@]+"${extra[@]}"} 2>>"$work/node$i.log" &
  pids[$i]=$!
}
stop() { kill -9 "${pids[$1]}"; wait "${pids[$1]}" 2>/dev/null || true; }
ok() { echo "  ok: $*"; }
fail() { echo "  FAIL: $*"; tail -5 "$work"/node*.log; exit 1; }
health() { "$work/bin/ark" members | awk -v id="$1" '$1 == id { print $2 }'; }
waitfor() { # id health seconds
  for _ in $(seq $(($3 * 10))); do [[ $(health "$1" 2>/dev/null) == "$2" ]] && return 0; sleep 0.1; done
  fail "$1 did not turn $2 within $3 s; it is $(health "$1")"
}
copies() { # chunk files on all the nodes' disks, and distinct chunks
  local all distinct
  all=$(find "$work"/node*/chunks -type f | wc -l | tr -d ' ')
  distinct=$(find "$work"/node*/chunks -type f -exec basename {} \; | sort -u | wc -l | tr -d ' ')
  echo "$all $distinct"
}

for i in 1 2 3 4 5; do start "$i"; done
for i in 1 2 3 4 5; do
  for _ in $(seq 100); do "$work/bin/ark" member add "n$i" "$(url "$i")" "${nodepub[$i]}" >/dev/null 2>&1 && break; sleep 0.1; done
done
for i in 1 2 3 4 5; do waitfor "n$i" alive 10; done
first=$("$work/bin/ark" put -set first "$SRC" | tail -1)
ok "five nodes, a first backup: $first"

# A second backup, of a copy with a file changed, uploads while the chaos
# happens.
cp -R "$SRC" "$work/src2"
head -c 3000000 /dev/urandom >"$work/src2/ark-chaos.bin"
("$work/bin/ark" put -set second "$work/src2" >"$work/put2.out" 2>&1; echo $? >"$work/put2.rc") &
put=$!
sleep 0.3
stop 4; stop 5
n=0
for f in $(find "$work/node1/chunks" -type f | head -20); do
  chmod u+w "$f"; printf 'rot' | dd of="$f" bs=1 seek=100 conv=notrunc 2>/dev/null; n=$((n + 1))
done
ok "during the upload: nodes 4 and 5 killed with kill -9, $n chunks damaged on node 1's disk"
wait "$put" || true
if [[ $(cat "$work/put2.rc") != 0 ]]; then
  # Too many nodes went at once for it: a user would try again.
  "$work/bin/ark" put -set second "$work/src2" >"$work/put2.out" 2>&1 || fail "the second backup: $(cat "$work/put2.out")"
fi
second=$(tail -1 "$work/put2.out")
ok "the second backup went in with two nodes down: $second"

start 4; start 5
waitfor n4 alive 15; waitfor n5 alive 15
back=$SECONDS
healthy=""
for _ in $(seq 1200); do
  out=$("$work/bin/ark" repair 2>/dev/null || true)
  if [[ $out == healthy:* ]]; then healthy=$out; break; fi
  sleep 0.1
done
[[ -n $healthy ]] || fail "not healthy within 120 s: $("$work/bin/ark" repair)"
read -r all distinct < <(copies)
(( all == 3 * distinct )) || fail "$all chunk files for $distinct chunks"
q=$(find "$work"/node*/quarantine -type f | wc -l | tr -d ' ')
(( q >= n )) || fail "$q copies quarantined, $n damaged"
ok "repaired $((SECONDS - back)) s after both were back: ${healthy%%;*}; $all files on disk for $distinct chunks, exactly three each; $q damaged copies quarantined"

rm -rf "$work/r1" "$work/r2"
"$work/bin/ark" get "$first" "$work/r1" >/dev/null || fail "restoring the first backup"
diff -r "$SRC" "$work/r1" >/dev/null || fail "the first restore differs"
"$work/bin/ark" get "$second" "$work/r2" >/dev/null || fail "restoring the second backup"
diff -r "$work/src2" "$work/r2" >/dev/null || fail "the second restore differs"
ok "both backups restore, and diff -r finds nothing different"
echo "all checks passed"
