#!/bin/sh
# A health check for monitoring (Nagios, Icinga, a cron mail). It needs ARK_TOKEN
# and ARK_META in the environment and `ark` on the PATH.
#
#   exit 0  OK        every node alive, every chunk has all its copies
#   exit 1  WARNING   a node is suspect, or repair is still copying
#   exit 2  CRITICAL  a node is dead, or the cluster cannot be reached

members=$(ark members 2>&1) || { echo "CRITICAL: cannot reach the cluster: $members" | head -1; exit 2; }
dead=$(printf '%s\n' "$members" | awk '$2 == "dead" { printf "%s ", $1 }')
suspect=$(printf '%s\n' "$members" | awk '$2 == "suspect" { printf "%s ", $1 }')
if [ -n "$dead" ]; then echo "CRITICAL: dead: $dead"; exit 2; fi
if [ -n "$suspect" ]; then echo "WARNING: suspect: $suspect"; exit 1; fi

repair=$(ark repair 2>&1 | head -1)
case "$repair" in
  healthy:*) echo "OK: $(printf '%s\n' "$members" | grep -c ' alive ') nodes alive; $repair"; exit 0 ;;
  *)         echo "WARNING: $repair"; exit 1 ;;
esac
