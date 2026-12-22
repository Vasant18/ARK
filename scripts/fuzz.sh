#!/usr/bin/env bash
# Runs every fuzz target in the module for a few seconds each, so that a new
# parser or state machine cannot be added without being fuzzed: the list comes
# from the source, not from a file that can be forgotten.
# Usage: scripts/fuzz.sh [seconds per target, default 10]
set -euo pipefail

cd "$(dirname "$0")/.."

secs=${1:-10}
fail=0
count=0
while IFS=: read -r file name; do
  pkg=./$(dirname "$file")
  count=$((count + 1))
  if out=$(go test "$pkg" -run '^$' -fuzz "^${name}\$" -fuzztime "${secs}s" 2>&1); then
    execs=$(grep -Eo 'execs: [0-9]+' <<<"$out" | tail -1 | tr -d 'a-z: ')
    echo "ok   $pkg $name (${execs:-0} runs)"
  else
    echo "FAIL $pkg $name"
    echo "$out" | tail -15
    fail=1
  fi
done < <(grep -rEn --include='*_test.go' '^func Fuzz[A-Za-z0-9_]+\(' . | sed -E 's|^\./||; s|^([^:]+):[0-9]+:func (Fuzz[A-Za-z0-9_]+)\(.*|\1:\2|')
echo "$count fuzz targets, ${secs}s each"
exit $fail
