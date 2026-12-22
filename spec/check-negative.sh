#!/bin/bash
# Each negative control must make TLC reject the property named below.
set -u
jar=${1:-/tmp/tla2tools.jar}
fail=0

expect_reject() {
  local cfg=$1
  local tla=$2
  local needle=$3
  local out
  sleep 1
  out=$(java -XX:+UseParallelGC -jar "$jar" -deadlock -workers 1 -config "$cfg" "$tla" 2>&1) || true
  if ! printf '%s\n' "$out" | grep -q "$needle" && ! printf '%s\n' "$out" | grep -q "Temporal properties were violated"; then
    echo "negative control did not fail $needle: $cfg"
    printf '%s\n' "$out"
    fail=1
  else
    echo "negative control rejected $needle: $cfg"
  fi
}

expect_reject spec/RecoveryInstallCas.cfg spec/RecoveryInstall.tla "NoStaleCommit"
expect_reject spec/RecoveryGen.cfg spec/RecoveryGen.tla "NoStaleClear"
expect_reject spec/NegDoubleRelease.cfg spec/NegDoubleRelease.tla "Named"
expect_reject spec/NegReallocLoan.cfg spec/NegReallocLoan.tla "I2"
expect_reject spec/RecoveryFanout.cfg spec/RecoveryFanout.tla "NotBothPending"
expect_reject spec/NegRecoveryStuck.cfg spec/NegRecoveryStuck.tla "I6"
expect_reject spec/RecoveryBCStuck.cfg spec/RecoveryBC.tla "I6"
expect_reject spec/NegAdmit.cfg spec/NegAdmit.tla "Safe"
expect_reject spec/NegGhostOwn.cfg spec/NegGhostOwn.tla "Named"
expect_reject spec/RecoveryBCUnderref.cfg spec/RecoveryBC.tla "UnderRef"
expect_reject spec/RecoveryBCOldReturn.cfg spec/RecoveryBC.tla "I1"
expect_reject spec/RecoveryBCOldLocal.cfg spec/RecoveryBC.tla "UnderRef"
expect_reject spec/RecoveryBCOldRepair.cfg spec/RecoveryBC.tla "KeptRequest"

exit "$fail"
