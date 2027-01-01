#!/usr/bin/env bash
# Runs every spec/mutations/*.cfg twice. Usage: check_mutations.sh <tla2tools.jar>
#   mutation  as written: TLC must report the violation named on the cfg's
#             "\* EXPECT <name>" line.
#   control   the same cfg with its Bug* switch off: TLC must finish without an
#             error, so the violation comes from the switch and nothing else.
#
# A parse or configuration error must not pass as an expected failure, so both
# TLC's exit status (12: safety, 13: liveness) and its message are checked. TLC
# 1.7.3 names a violated invariant but not a violated temporal property; for
# those the cfg must check exactly the expected property and nothing else.
#
# JOBS (default 2) TLC runs share the machine, each with 2 workers. Each needs its
# own java.io.tmpdir: TLC unpacks its standard modules there under fixed names and
# deletes them, so runs that share it break each other's parsing.
set -euo pipefail

jar=$(realpath "${1:?usage: check_mutations.sh <tla2tools.jar>}")
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failed=0
count=0
running=0
jobs=${JOBS:-2}

# Waits for one background run; a run that fails returns nonzero.
reap() {
  wait -n || failed=1
  running=$((running - 1))
}

# start_tlc <run_tlc arguments>: runs it in the background, at most $jobs at once.
start_tlc() {
  [ "$running" -lt "$jobs" ] || reap
  run_tlc "$@" &
  running=$((running + 1))
}

# run_tlc <label> <cfg> <exit status> <message line> <what that shows>
run_tlc() {
  local label=$1 cfg=$2 want_status=$3 want_text=$4 shows=$5
  local log="$work/$label.log" status=0 start=$SECONDS explored
  mkdir "$work/$label"
  java -XX:+UseParallelGC -Djava.io.tmpdir="$work/$label" -jar "$jar" -deadlock -workers 2 \
    -metadir "$work/$label" -config "$cfg" PendingProtocol2.tla >"$log" 2>&1 || status=$?
  rm -rf "${work:?}/$label"
  if [ "$status" -eq "$want_status" ] && grep -qxF "$want_text" "$log"; then
    # Reports distinct states (and depth, when TLC prints it) for information
    # only; no minimum is enforced. TLC gives no depth when a temporal property
    # is violated.
    explored=$(sed -n -e 's/^[0-9]* states generated, \([0-9]*\) distinct states found.*/\1 distinct states/p' \
      -e 's/^The depth of the complete state graph search is \([0-9]*\)\.$/ depth \1/p' "$log" | paste -sd, -)
    echo "ok   $label: $shows (exit $status, \"$want_text\", $explored, $((SECONDS - start)) s)"
  else
    echo "FAIL $label: expected exit $want_status and \"$want_text\", got exit $status"
    tail -n 40 "$log"
    return 1
  fi
}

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
  switch=$(sed -n 's/^[[:space:]]*\(Bug[A-Za-z0-9_]*\)[[:space:]]*=[[:space:]]*TRUE[[:space:]]*$/\1/p' "$cfg")
  if [ "$(grep -c . <<<"$switch")" -ne 1 ]; then
    echo "FAIL $name: must turn on exactly one Bug* switch (found '$switch')"
    failed=1
    continue
  fi
  if grep -q '^INVARIANTS' "$cfg"; then
    start_tlc "$name" "$cfg" 12 "Error: Invariant $expect is violated." "$expect violated"
  else
    start_tlc "$name" "$cfg" 13 "Error: Temporal properties were violated." "$expect violated"
  fi
  # Only the switch differs from the mutation cfg.
  sed "s/^\([[:space:]]*$switch[[:space:]]*=[[:space:]]*\)TRUE\([[:space:]]*\)\$/\1FALSE\2/" "$cfg" >"$work/control_$name.cfg"
  start_tlc "control_$name" "$work/control_$name.cfg" 0 \
    "Model checking completed. No error has been found." "$expect holds without $switch"
done

while [ "$running" -gt 0 ]; do reap; done
[ "$count" -gt 0 ] || { echo "FAIL no mutation cfgs found"; exit 1; }
echo "total ${SECONDS} s"
exit "$failed"
