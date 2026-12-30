#!/usr/bin/env bash
# Runs every spec/mutations/*.cfg and requires TLC to report the violation named
# on the cfg's "\* EXPECT <name>" line. Usage: check_mutations.sh <tla2tools.jar>
#
# A parse or configuration error must not pass as an expected failure, so both
# TLC's exit status (12: safety, 13: liveness) and its message are checked. TLC
# 1.7.3 names a violated invariant but not a violated temporal property; for
# those the cfg must check exactly the expected property and nothing else.
set -euo pipefail

jar=$(realpath "${1:?usage: check_mutations.sh <tla2tools.jar>}")
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failed=0
count=0

for cfg in mutations/*.cfg; do
  count=$((count + 1))
  name=$(basename "$cfg" .cfg)
  expect=$(sed -n 's/^\\\* EXPECT \([A-Za-z]*\)$/\1/p' "$cfg")
  # Every name under INVARIANTS or PROPERTIES.
  checked=$(awk '/^[A-Z]/ { on = ($1 == "INVARIANTS" || $1 == "PROPERTIES"); next }
                 on && NF { print $1 }' "$cfg")
  if [ -z "$expect" ] || [ "$checked" != "$expect" ]; then
    echo "FAIL $name: must check exactly its EXPECT property (EXPECT '$expect', checks '$checked')"
    failed=1
    continue
  fi
  if grep -q '^INVARIANTS' "$cfg"; then
    want_status=12
    want_text="Error: Invariant $expect is violated."
  else
    want_status=13
    want_text="Error: Temporal properties were violated."
  fi
  status=0
  java -XX:+UseParallelGC -jar "$jar" -deadlock -workers 2 \
    -metadir "$work/$name" -config "$cfg" PendingProtocol2.tla >"$work/$name.log" 2>&1 || status=$?
  if [ "$status" -eq "$want_status" ] && grep -qxF "$want_text" "$work/$name.log"; then
    echo "ok   $name: $expect violated (exit $status, \"$want_text\")"
  else
    echo "FAIL $name: expected exit $want_status and \"$want_text\", got exit $status"
    tail -n 40 "$work/$name.log"
    failed=1
  fi
done

[ "$count" -gt 0 ] || { echo "FAIL no mutation cfgs found"; exit 1; }
exit "$failed"
