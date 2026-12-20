#!/usr/bin/env bash
# Three real nodes, each a metadata replica, collecting every second with a
# grace of two. A set locked for 60 s: forgetting its backup, and
# shortening its lock, are refused, and collection takes none of its
# chunks. A free set: of two backups, the older is forgotten, and its
# chunks no other backup uses go from every disk while the rest stay.
# Both remaining backups restore, and diff -r finds nothing different.
set -euo pipefail
cd "$(dirname "$0")/.."
SRC=${1:?usage: scripts/gc.sh DIR}
work=$(mktemp -d)
declare -a pids
cleanup() {
  for p in "${pids[@]:-}"; do kill -9 "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
  chmod -R u+w "$work"; rm -rf "$work"
}
trap cleanup EXIT
go build -o "$work/bin/" ./cmd/...
export ARK_TOKEN=gc-token-0123456789
port() { echo $((17640 + $1)); }
url() { echo "http://127.0.0.1:$(port "$1")"; }
peers="" keys="" meta=""
for i in 1 2 3; do
  pub=$("$work/bin/arknode" -gen-raft-key "$work/raft$i.key")
  peers+="${peers:+,}$i=$(url "$i")"; keys+="${keys:+,}$i=$pub"; meta+="${meta:+,}$(url "$i")"
done
export ARK_META=$meta
for i in 1 2 3; do
  "$work/bin/arknode" -dir "$work/node$i" -listen "127.0.0.1:$(port "$i")" -id "n$i" -meta "$meta" \
    -raft-id "$i" -raft-key "$work/raft$i.key" -raft-dir "$work/raft$i" -raft-peers "$peers" -raft-keys "$keys" \
    -gc-every 1s -gc-grace 2s 2>>"$work/node$i.log" &
  pids[$i]=$!
done
ok() { echo "  ok: $*"; }
fail() { echo "  FAIL: $*"; tail -5 "$work"/node*.log; exit 1; }
files() { find "$work"/node*/chunks -type f | wc -l | tr -d ' '; }
for i in 1 2 3; do
  for _ in $(seq 100); do "$work/bin/ark" member add "n$i" "$(url "$i")" >/dev/null 2>&1 && break; sleep 0.1; done
done
sleep 2

"$work/bin/ark" policy locked -lock 60s >/dev/null
locked=$("$work/bin/ark" put -set locked "$SRC" | tail -1)
if "$work/bin/ark" forget locked "$locked" 2>"$work/err"; then fail "a locked backup was forgotten"; fi
grep -q locked "$work/err" || fail "forgetting said: $(cat "$work/err")"
if "$work/bin/ark" policy locked -lock 1s 2>/dev/null; then fail "the set's lock was shortened"; fi
ok "a backup locked for 60 s: forgetting it and shortening the lock are refused"

cp -R "$SRC" "$work/v1"; head -c 4000000 /dev/urandom >"$work/v1/old-only.bin"
cp -R "$SRC" "$work/v2"; head -c 4000000 /dev/urandom >"$work/v2/new-only.bin"
old=$("$work/bin/ark" put -set free "$work/v1" | tail -1)
new=$("$work/bin/ark" put -set free "$work/v2" | tail -1)
before=$(files)
"$work/bin/ark" forget free "$old" >/dev/null
for _ in $(seq 600); do
  now=$(files)
  (( now < before )) && [[ $("$work/bin/ark" gc) == *"0 being swept"* ]] && break
  sleep 0.1
done
(( now < before )) || fail "nothing was collected: $now files, $before before; $("$work/bin/ark" gc)"
ok "the older free backup forgotten: $((before - now)) chunk files collected, $now left"

rm -rf "$work/r1" "$work/r2"
"$work/bin/ark" get "$new" "$work/r1" >/dev/null || fail "restoring the newer free backup"
diff -r "$work/v2" "$work/r1" >/dev/null || fail "the newer free backup differs"
"$work/bin/ark" get "$locked" "$work/r2" >/dev/null || fail "restoring the locked backup"
diff -r "$SRC" "$work/r2" >/dev/null || fail "the locked backup differs"
ok "the locked backup and the newer free one restore, and diff -r finds nothing different"
echo "all checks passed"
