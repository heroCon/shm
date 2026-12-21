# Phase 2 counterexamples

These traces are the ones that changed the design. Production code was not
patched.

## CAS install, RecoveryInstall

Command:

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -deadlock -workers 2 -config spec/RecoveryInstallCas.cfg spec/RecoveryInstall.tla
```

`NoStaleCommit` failed. Sample `refs = 2`, computed 1, activity 0. Recheck.
Take, release, publish. `refs = 2` again, activity 3. Install writes `refs = 1`.

## Generation wrap, RecoveryGen

Command:

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -deadlock -workers 1 -config spec/RecoveryGen.cfg spec/RecoveryGen.tla
```

`NoStaleClear` failed. The observer records generation 1, epoch 1. The row is
finished and reused twice. Generation is 1 again, epoch 3. The observer clears
the new row and drops `refs` to 0.

## Earlier RecoveryBC traces

These runs were revised in the model. The design text now requires the revised
rule.

1. A paused slot was treated as not live. `s1` paused after the refcount
   increment and before the row was published. Recovery sampled, `s1` finished
   the park, and install wrote `refs = 0` with the armed row still present.
2. The activity counter stopped at 6. A flush started after the sample and
   finished. The recheck saw the same counter. Install wrote 2 after the flush
   had dropped the count to 1.
3. A holder died after the sample. Install returned `kOk` and cleared
   `repair_pending` while the dead holder remained.

## Follow-up after b3c4ff0

These traces changed the model in the review follow-up. Production code was
not patched.

**Unpublished park unit.** `s1` loaned the block, started a park to `g1`,
incremented `refs` to 1, and died before the row was published. Discovery and
`SetPending` ran. Local reclaim dropped the holder. Full recovery scanned no
queue owner, wrote `refs = 0`, freed the block, and cleared `repair_pending`.
`owed[g1]` was still set. The revised model publishes that row before the
holder is dropped, and recovery success requires every owed message to stay
named.

**Taken holder dropped beside a flushing row.** `s2` took `g1` and died. The
cell was empty and the row was still flushing. Local reclaim dropped the
holder because the row was non-empty. The flush then cleared the row. `I9`
failed: `owed[g1]` remained and no cell, row, or holder named the message.
A taken holder is now dropped only after a requeue, or while the cell or an
armed row still names the message.

**Recovery request that never finishes.** `RecoveryBCStuck` sets
`ForbidDone = TRUE`. The recoverer reaches the clear step and leaves
`repair_pending` set. TLC reports that the temporal property was violated.
`NegRecoveryStuck` is the same check on a two-state model.

**Negative controls.** `NegDoubleRelease` drives `refs` to -1. `NegReallocLoan`
frees a block that still has a live loan and rewrites the payload.
`RecoveryInstallCas` commits a stale count. `RecoveryGen` clears a reused row
after the generation wraps. Each of those runs is rejected.

## Convergence after 682af20

These traces changed the model in the admission and observable-recovery round.
Production code was not patched.

**Admission without a recheck.** `NegAdmit` lets the endpoint load `admit`
once, publish activity later, and mutate after recovery has closed admission
and installed. TLC rejects `Safe`.

**Unconfirmed ref drop.** `NegGhostOwn` drops a ref while the pending row still
names the block and the ghost flag says the speculative add never happened.
TLC rejects `Named`.

**Local reclaim during install.** After admission closed, local reclaim armed a
row and dropped a dead holder. The earlier scan no longer matched the named
owners. Recovery now returns `kBusy` instead of finishing on that stale count.

**Park adopted an armed row.** Local reclaim armed a Published row while the
live parker was still about to arm it. The live parker now continues when the
row is already armed.

## Under-ref round after b30e2db

Production code was not patched.

**Old local arm.** `RecoveryBCUnderref` sets `OldUnderRef = TRUE`. `s1` loans
the block, publishes Published, and dies before `ParkInc`. `LocalArm` moves
the row to Armed with `refs = 0` and the holder still set. `UnderRef` fails.
The safe model leaves that row Published and keeps the holder, so Flush cannot
take it.

**Taken holder beside a flushing row.** Dropping the holder while the row was
still Flushing and the cell was empty let `FlushClear` remove the last name.
A consumer holder is dropped only when the cell is committed or the row is
Armed.

**Death after the sample.** Recovery sampled a live holder, the holder died,
and the install wrote `refs = 0`. Local recovery then published a row and full
recovery armed it. A Published row is armed only when the installed count
still matches the named owners.

## Correction after dcc6825

Production code was not patched.

**One ref for two owners.** After `FlushEnq` and before `FlushClear`, the same
group has a committed cell and a Flushing row. Counting once per group accepts
`refs = 1`. `UnderRef` now counts those owners separately.

**Death between the check and the CAS.** `RCas` no longer rechecks `Ready`.
A slot may die after the last activity check. Death does not change the block
word. If local recovery changes the named owners, success is refused and the
call returns `kBusy`.
