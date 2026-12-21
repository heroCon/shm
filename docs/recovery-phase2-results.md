# Recovery Phase 2 model results

Correction after `dcc6825`. B+C stays.
Production code, tests, and `single_include/shm_pubsub.hpp` are unchanged.
The pull request stays unmerged. Phase 3 has not started.
Both chaos I2 failure records stay open.

B+C: no `ref_epoch`, no absolute refcount repair on the normal path, local
recovery drops only a named owner, and full recovery is the only absolute
rewrite. A CAS of the sampled block word is not enough. Install also requires
the admission handshake, a separate activity check, and a separate load of the
block word.

## Models

| File | What it checks |
| --- | --- |
| `spec/RecoveryInstall.tla` | After the idle recheck, a normal endpoint may run before install. |
| `spec/RecoveryInstallCas.cfg` | Negative control. Install if the word still equals the sample. |
| `spec/RecoveryInstallAct.cfg` | Install only if the word and the activity count both still equal the sample. |
| `spec/RecoveryBC.tla` | One block, two groups, two slots, one recoverer. Admission is a split handshake. `RCas` writes the block word only. Local recovery reads durable state only. |
| `spec/RecoveryBC.cfg` | Safety, including recoverer death and recoverer pause. |
| `spec/RecoveryBCLive.cfg` | Liveness I6. Recoverer crashes disabled. New operations and new pauses stop while a request is outstanding. |
| `spec/RecoveryBCStuck.cfg` | Negative control. Recovery completion is forbidden. |
| `spec/RecoveryBCUnderref.cfg` | Negative control. The previous local arm turns a Published row Armed with no matching ref. |
| `spec/NegAdmit.tla` | Negative control. The normal path loads `admit` once and does not recheck. |
| `spec/NegGhostOwn.tla` | Negative control. Local recovery drops a ref from an unconfirmed ghost flag. |
| `spec/RecoveryFanout.tla` | Two blocks, two groups. The second publish parks one block on both groups. |
| `spec/RecoveryProgress.tla` | Two blocks. `s1` stays paused holding `b1`. `s2` still loans `b2`. |
| `spec/RecoveryGen.tla` | Negative control. Generation wrap and a stale clear. |
| `spec/NegDoubleRelease.tla` | Negative control. The same owner drops the unit twice. |
| `spec/NegReallocLoan.tla` | Negative control. A live loan, a free block, reallocation, and a write. |
| `spec/NegRecoveryStuck.tla` | Negative control. A request is raised and never finished. |
| `spec/ShmPubsub.tla` | The existing queue model. Unchanged. |

TLC 1.7.3, jar SHA-256 `ae7a33bbe99e5a3783c28d826d20e0028fc87f5a8cc8f9520afab00eabbc0bb1`.
Checked on this VM, 2026-12-21, Java 21. TLC runs were sequential.
TLC assumes sequential consistency. A pass is not a proof of C++11 weak memory
order. The C++11 order is the pseudocode in
`docs/recovery-architecture-review.md` section 7.

## Commands and results

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -deadlock -workers 2 -config spec/RecoveryBC.cfg spec/RecoveryBC.tla
```

Passed. 76,380,151 states generated, 12,622,250 distinct, depth 118, 4min 23s.
Invariants: `TypeOK`, `I1`, `I2`, `Named`, `UnderRef`, `I5`, `I7`, `I7r`, `I8`, `I9`, `I10`.
`AllowRecovererCrash = TRUE`. `QuiesceOnRequest = FALSE`.

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -workers 2 -config spec/RecoveryBCLive.cfg spec/RecoveryBC.tla
```

Passed `I6`. 6,388,734 states generated, 1,543,280 distinct, depth 109, 4min 28s.
`AllowRecovererCrash = FALSE`. `QuiesceOnRequest = TRUE`.

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -workers 1 -config spec/RecoveryBCStuck.cfg spec/RecoveryBC.tla
```

Failed `I6`. 39,017 states generated, 11,875 distinct, 3s. `ForbidDone = TRUE`,
so the recoverer never clears `repair_pending`.

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -deadlock -workers 2 -config spec/RecoveryInstallAct.cfg spec/RecoveryInstall.tla
```

Passed. 26 states generated, 20 distinct, depth 12, under 1s.

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -deadlock -workers 1 -config spec/RecoveryFanoutSafe.cfg spec/RecoveryFanout.tla
```

Passed `I1`. 3 states generated, 3 distinct, depth 3, under 1s.

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -workers 1 -config spec/RecoveryProgress.cfg spec/RecoveryProgress.tla
```

Passed `Progress`. 4 states generated, 4 distinct, depth 4, under 1s.

```
bash spec/check-negative.sh /tmp/tla2tools.jar
```

Each negative control was rejected:

| Control | Property | Result |
| --- | --- | --- |
| `RecoveryInstallCas` | `NoStaleCommit` | rejected |
| `RecoveryGen` | `NoStaleClear` | rejected |
| `NegDoubleRelease` | `Named` | rejected |
| `NegReallocLoan` | `I2` | rejected |
| `RecoveryFanout` | `NotBothPending` | rejected |
| `NegRecoveryStuck` | `I6` | rejected |
| `RecoveryBCStuck` | `I6` | rejected |
| `NegAdmit` | `Safe` | rejected |
| `NegGhostOwn` | `Named` | rejected |
| `RecoveryBCUnderref` | `UnderRef` | rejected |

`NegAdmit` is the missing admission recheck. `NegGhostOwn` is a ref drop from
an unconfirmed ghost flag. `RecoveryBCUnderref` is the previous local arm:
`s1` loans the block, publishes Published, and dies before the increment.
`LocalArm` moves the row to Armed with `refs = 0`. TLC rejects `UnderRef`.
The same old path also reaches `cell = commit`, `pending = flush`, and
`refs = 1`. The new `UnderRef` rejects that state because the cell and the
Flushing row are separate owners. `RecoveryFanout` rejecting `NotBothPending`
is the reachable trace where both groups hold Pending for the same block.

## What this under-ref round changed

**Old path blocked.** Local recovery no longer arms a Published row and no
longer publishes an Armed row. The holder stays. Flush takes only Armed.
`UnderRef` is `refs >= DeliverableOwners`. `DeliverableOwners` counts
committed cells and Armed or Flushing rows separately, then sums them. The
same group can own both a cell and a Flushing row, and each needs its own
ref. The free rule is the block word reaching zero. The negative control
restores the old arm and TLC rejects `UnderRef` on the main model.

**Crash before the increment.** The row stays Published. The holder stays.
Full recovery installs the count, arms the row, then drops the dead holder.

**Crash after the increment.** The row is still Published until the live
parker arms it. Local recovery still cannot prove the increment from the
activity word, so it leaves Published and the holder. The unit, if present,
is an overcount or a named Published owner. Full recovery installs the count.

**LocalPark.** A dead consumer loan with no row becomes Published. The holder
stays. The row is not Armed.

**Flush before full recovery.** An unconfirmed row is Published, so `FlushCas`
does not take it.

**Last holder.** Local recovery drops a dead holder only when a committed cell
or an Armed row names the message. A Flushing row is not that proof.

**Refcount zero with a committed cell.** `UnderRef` forbids that state.
`LocalFree` follows the real rule and frees when the block word is zero, so
I1 would also fail if a cell still named a freed block.

**Journal.** `journal[s]` names the block. `LocalRearm` rearms only when
exactly one row for that block is Flushing and no live slot is requeueing it.
Otherwise it changes no row.

**Success.** `RClear` and `RFinish` read durable state. They do not read `owed`.

**Activity check.** The recoverer samples each activity word and later compares
the full word. The model records that comparison as `sampledAct` and `changed`.

**RCas.** The last dead-slot check is `RCheck`, one slot at a time. `RWord`
loads the block word. `RCas` compares and installs only the holder bits and
queue refs. A slot may die after `RCheck` and before `RCas`. Death does not
change the block word. Local reclaim does not take the maintenance lock, so
it can run in that window. If it drops a holder, the CAS fails. If it changes
the named owners and the CAS has already installed the scanned count, the
call returns `kBusy`.

## What the previous convergence changed

**Admission.** A new operation loads `admit`, publishes activity, rechecks
`admit`, then mutates, then ends activity. One acquire load is not the
protocol. The extra cost is the activity publish, a `seq_cst` fence, and the
second load. A held loan may be released while admission is closed. That
release still publishes activity.

**Install.** After admission closes, recovery reads each activity word in its
own step, then loads the block word, then CASes that word. `RCas` does not
read activity, liveness, or `admit`.

**Local recovery.** `LocalPark`, `LocalDropHolder`, `LocalRearm`, and
`LocalIdle` read the holder bit, the loan record, the pending row, the cell,
the activity word, and the requeue journal. They do not read `pc`, `spec`,
`goal`, `owed`, or `gate`. `LocalArm` is disabled in the safe model. If a ref
increment or decrement cannot be confirmed, local recovery does not drop a
ref and does not arm the row. It leaves `repair_pending` set. Full recovery
recomputes.

**Park order.** Reserve Published, increment the queue ref, arm, clear the
holder. The architecture doc, the model, and this file use that order.

**Orphans.** `RPush` returns an orphan block to the free list. Full recovery
does not rely on `LocalFree`.

**Recoverer crash.** `RCrash` drops the maintenance lock. It does not write
`repair_pending`, `admit`, or `status`. `RMark` stores `repair_pending` before
the dangerous window. If admission is still closed after takeover, `RSeeClosed`
stores the flag.

**I6.** The checked formula stays `[](Outstanding => <> ~Outstanding)`.
`Outstanding` includes a closed admission flag. The liveness check assumes
that, after the request, live slots finish the operation they already started
and do not start a new one or a new pause. Sustained load may keep
`recover()` at `kBusy`. I6 does not promise completion under infinite load.

## Variable mapping

| Model | Class | C++ |
| --- | --- | --- |
| `refs` | durable | Queue-ref field of the block word, bits 56–63. |
| `holder` | durable | Holder bitmap, bits 0–55. |
| `free`, `payload` | durable | Free-list membership and block payload. |
| `loanPay` | ghost | I2 copy of the payload the holder read. The loan table does not store payload bytes. Recovery does not read it. |
| `loanGroup` | durable observation | Slot `group` plus the loan-table cell. A publisher loan has no group. |
| `cell[g]` | durable | A committed queue cell of that group. |
| `pending[g]` | durable | Pending row phase and generation. The row word also names the block and the group. |
| `journal[s]` | durable | Activity word `kOpRequeue` and its block field. No group, row index, or generation. |
| `act[s]` | durable | Activity word idle or busy. The real word also carries the counter, op, and block. |
| `alive[s]` | durable observation | OFD slot lock. The kernel drops it on death. |
| `repairPending` | durable | `Region::repair_pending`. |
| `admit` | durable, design | `uint32_t` in the padding after `repair_pending`, before the free list. Region size stays 16320. |
| `lock` | durable | Maintenance OFD lock. |
| `discovered[s]` | derived | A later read that the slot lock is gone. |
| `paused[s]` | derived | `SIGSTOP`: the lock stays held and the process is not running. |
| `Ready(s)` | derived | Idle activity, no journal. A dead holder may stay only while it protects a Published row. |
| `Done(s)` | derived | Ready, and the holder bit is clear. |
| `DurableOwners` | derived | Committed cells plus non-empty pending rows. |
| `DeliverableOwners` | derived | Committed cells plus Armed or Flushing rows, counted separately. |
| `UnderRef` | invariant | `refs >= DeliverableOwners`. A Published row may stay protected by the original holder. |
| `pc`, `goal`, `genSeen`, `gate` | ghost | Endpoint locals. Invariants may read them. Recovery writes do not. |
| `spec[g]` | ghost | Whether a live flusher has added the speculative unit. Recovery does not read it. |
| `owed[g]` | ghost | Delivery obligation for I9. Not a shared-memory field. |
| `changed[s]` | ghost | Activity differs from the recoverer's sample. The sample itself is recoverer-local. |
| `rPc`, `sampled`, `sampledHolder`, `sampledAct`, `computed`, `checked` | ghost | Recoverer locals. `sampledAct` is the activity word saved at the sample. |
| `status` | ghost until the call returns | `kOk` / `kBusy`. A dying recoverer does not write it. |

`admit` fits in existing padding. The region size does not change. Layout 12
can keep its version if phase 3 uses that padding. The handshake cost is
atomic operations.

## Verified, assumed, uncovered

Verified in this round, within the models above:

- Safety I1, I2, Named, UnderRef, I5, I7, I7r, I8, I9, and I10 in `RecoveryBC`,
  including recoverer death and recoverer pause.
- I6 under the liveness assumptions below.
- The negative controls listed above are rejected.

Environment assumptions, not proved by the model:

- TLC sequential consistency. The C++11 handshake needs `seq_cst` on the
  admission close, the fence after activity publish, and the admission recheck.
- The 32-bit activity counter does not wrap during one recovery window. The
  model compares the sampled activity state and records a later change. It
  does not enumerate the 32-bit counter. The C++ check compares the full word.
- The 20-bit pending generation does not wrap during one stale operation.
- After a liveness request, live slots finish the operation they already
  started, do not start a new one, and do not start a new pause. A paused
  recoverer eventually continues or dies. Recoverer crashes stop.
- Sustained load can keep returning `kBusy`.

Still uncovered:

- More than two slots, more than two groups, and a real queue with more than
  one cell.
- Slot reuse after reclaim. A dead slot stays dead.
- Dead-letter and non-durable discard.
- `kCorrupted`.
- Both open chaos I2 records. The model assumes a holder keeps the payload it
  copied. It does not explain `changed_while_held = 1`.
- Production C++ still has the pre-B+C recovery path. This round did not
  implement the handshake, the split install, or the observable local reclaim.

## I1 through I10

| Invariant | Result | Not covered |
| --- | --- | --- |
| I1 | Holds in `RecoveryBC` and `RecoveryFanoutSafe`. | Free-list ABA, more than two blocks. |
| I2 | Holds in `RecoveryBC`. `NegReallocLoan` shows the invariant catches a free, a rewrite, and a live loan together. | Both open chaos P1 records. |
| I3 | Holds as `Named` once live slots are idle, dead slots are reclaimed, recovery is idle, and `repair_pending` is clear. `UnderRef` holds on every reachable state: `refs` covers each committed cell and each Armed or Flushing row, counted separately. | More than one block. |
| I4 | A live owner drops only its own unit. Local recovery does not drop an unconfirmed unit. | Not a separate action invariant. |
| I5 | Holds. A dead holder keeps the block off the free list. | Two recoverers scanning at once. |
| I6 | Holds under the liveness assumptions above. `RecoveryBCStuck` and `NegRecoveryStuck` are rejected. | Sustained load. |
| I7 | Holds as safety for a paused data-path slot. `I7r` holds for a paused recoverer. `RecoveryProgress` shows the other block still moves. | A paused recoverer stalling new operations until it continues or dies. |
| I8 | Holds in `RecoveryBC` while the generation does not wrap. `RecoveryGen` shows the wrap. | The real 20-bit wrap. |
| I9 | Holds. An owed message stays named. | Dead-letter and non-durable discard. |
| I10 | Holds. Success requires a clear flag and open admission. | `kCorrupted`. |

## The 17 concurrency cases

The cases stay unchanged. Phase 3 will have to change the exact-count
assertions already listed in the previous revision of this file:

- `pending_published_queue_becomes_available` and
  `pending_after_account_queue_available`
- `pending_account_vs_flush` and `pending_shared_block_account_race`
- `pending_exact_refcount`
- `pending_recount_vs_resume_aba`

Safety assertions that do not depend on an online recount stay.

## Phase 3 constraints

These are not checked in this round. The model was not expanded.

1. Slot reuse while a dead holder is retained.
2. Recovery when the queue is full, slots are full, and no extra executor slot exists.
3. Unique return of a free block between Release and `RPush`.
4. `admit` atomic initialization, layout assertions, and protocol compatibility.
5. Real concurrency when several groups redeliver the same block.
6. Normal-path performance and the `seq_cst` fence cost.

## Open P1, chaos I2

`docs/records/chaos-i2-p1.md` stays open. The clang++ Debug job log is
`docs/records/chaos-i2-clang-debug-job-155668739303.log`. The second failure on
`8237e64` stays recorded with
`docs/records/chaos-i2-gpp-debug-job-155725199047.log`. A green CI on `682af20`
does not close either record. Local passes do not close them.
`tests/chaos_test.cpp` is unchanged. `changed_while_held` is unchanged.
