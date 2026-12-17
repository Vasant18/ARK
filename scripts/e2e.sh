#!/usr/bin/env bash
# One node, the real binaries: back up a tree, restore it, compare; back it
# up again and send nothing; damage a chunk and see the restore refuse it.
set -euo pipefail
cd "$(dirname "$0")/.."
SRC=${1:?usage: scripts/e2e.sh DIR}
work=$(mktemp -d)
trap 'kill $pid 2>/dev/null || true; chmod -R u+w "$work"; rm -rf "$work"' EXIT
go build -o "$work/bin/" ./cmd/...
export VAULTMESH_TOKEN=e2e-token-0123456789 VAULTMESH_NODES=n1=http://127.0.0.1:17600
"$work/bin/vmnode" -dir "$work/node" -listen 127.0.0.1:17600 2>"$work/node.log" &
pid=$!
for _ in $(seq 50); do "$work/bin/vm" status >/dev/null 2>&1 && break; sleep 0.1; done

ok() { echo "  ok: $*"; }
out=$("$work/bin/vm" put "$SRC")
id=$(tail -1 <<<"$out")
echo "  $(head -1 <<<"$out")"
"$work/bin/vm" get "$id" "$work/restored" >/dev/null
if ! diff -r "$SRC" "$work/restored" >"$work/diff"; then
  echo "  FAIL: the restore differs"; head "$work/diff"; exit 1
fi
ok "restored, and diff -r finds nothing different"
again=$("$work/bin/vm" put "$SRC")
[[ $(tail -1 <<<"$again") == "$id" && $(head -1 <<<"$again") == *"sent 0 chunks"* ]] || { echo "  FAIL: $again"; exit 1; }
ok "a second backup sends 0 chunks"

victim=$(find "$work/node/chunks" -type f -print -quit)
chmod u+w "$victim"; printf 'X' | dd of="$victim" bs=1 seek=10 conv=notrunc 2>/dev/null
if "$work/bin/vm" get "$id" "$work/again" 2>"$work/err"; then
  echo "  FAIL: a damaged chunk restored"; exit 1
fi
grep -q "$(basename "$victim")" "$work/err" || { echo "  FAIL: $(cat "$work/err")"; exit 1; }
ok "a damaged chunk is refused by name: $(basename "$victim" | cut -c1-12)..."
"$work/bin/vm" status | grep -q '"quarantined": 1' || { echo "  FAIL: not quarantined"; exit 1; }
ok "and the node has it in quarantine"
echo "all checks passed"
