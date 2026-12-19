# Recovery Phase 2 model results

Follow-up after the review of `b3c4ff0`. B+C stays.
Production code, tests, and `single_include/shm_pubsub.hpp` are unchanged.
The pull request stays unmerged. Phase 3 has not started.
The chaos I2 failure stays an open P1.

B+C: no `ref_epoch`, no absolute refcount repair on the normal path, local
recovery drops only a named owner, and full recovery is the only absolute
rewrite. A CAS of the sampled block word is not enough. Install also requires
the activity sample, every live slot idle, and every dead slot already reclaimed.

## Models

| File | What it checks |
| --- | --- |
| `spec/RecoveryInstall.tla` | After the idle recheck, a normal endpoint may run before install. |
| `spec/RecoveryInstallCas.cfg` | Negative control. Install if the word still equals the sample. |
| `spec/RecoveryInstallAct.cfg` | Install only if the word and the activity count both still equal the sample. |
| `spec/RecoveryBC.tla` | One block, two groups, two slots, one recoverer. Death, discovery, and `repair_pending` are separate. Pending clear and the reference drop are separate. Full recovery is split into lock, sample, scan, recheck, close admission, CAS, free-list update, flag clear, and unlock. |
| `spec/RecoveryBC.cfg` | Safety, including recoverer death. A normal endpoint may start between the recheck and the admission close. |
| `spec/RecoveryBCLive.cfg` | Liveness I6. Recoverer crashes disabled. New operations and new pauses stop while a request is outstanding. |
| `spec/RecoveryBCStuck.cfg` | Negative control. Recovery completion is forbidden. |
| `spec/RecoveryFanout.tla` | Two blocks, two groups. The second publish parks one block on both groups. |
| `spec/RecoveryProgress.tla` | Two blocks. `s1` stays paused holding `b1`. `s2` still loans `b2`. |
| `spec/RecoveryGen.tla` | Negative control. Generation wrap and a stale clear. |
| `spec/NegDoubleRelease.tla` | Negative control. The same owner drops the unit twice. |
| `spec/NegReallocLoan.tla` | Negative control. A live loan, a free block, reallocation, and a write. |
| `spec/NegRecoveryStuck.tla` | Negative control. A request is raised and never finished. |
| `spec/ShmPubsub.tla` | The existing queue model. Unchanged. |

TLC 1.7.3, jar SHA-256 `ae7a33bbe99e5a3783c28d826d20e0028fc87f5a8cc8f9520afab00eabbc0bb1`.
Checked on this VM, 2026-12-19, Java 21. TLC runs were sequential.

## Commands and results

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -deadlock -workers 2 -config spec/RecoveryBC.cfg spec/RecoveryBC.tla
```

Passed. 12,311,935 states generated, 2,299,882 distinct, depth 69, 38s.
Invariants: `TypeOK`, `I1`, `I2`, `Named`, `I5`, `I7`, `I8`, `I9`, `I10`.
`AllowRecovererCrash = TRUE`. `QuiesceOnRequest = FALSE`.

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -workers 2 -config spec/RecoveryBCLive.cfg spec/RecoveryBC.tla
```

Passed `I6`. 4,428,498 states generated, 890,647 distinct, depth 72, 1min 53s.
`AllowRecovererCrash = FALSE`. `QuiesceOnRequest = TRUE`.

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -workers 2 -config spec/RecoveryBCStuck.cfg spec/RecoveryBC.tla
```

Failed `I6`. 88,238 states generated, 25,649 distinct, 3s. `ForbidDone = TRUE`,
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

| Control | Property | Generated | Distinct | Depth |
| --- | --- | --- | --- | --- |
| `RecoveryInstallCas` | `NoStaleCommit` | 12 | 11 | 7 |
| `RecoveryGen` | `NoStaleClear` | 19 | 19 | 7 |
| `NegDoubleRelease` | `Named` | 3 | 3 | 3 |
| `NegReallocLoan` | `I2` | 2 | 2 | 2 |
| `RecoveryFanout` | `NotBothPending` | 3 | 3 | 3 |
| `NegRecoveryStuck` | `I6` | 2 | 2 | 2 |
| `RecoveryBCStuck` | `I6` | 88,238 | 25,649 | — |

`RecoveryFanout` rejecting `NotBothPending` is the reachable trace where both
groups hold Pending for the same block. `RecoveryBC` has one cell per group and
does not fill a queue, so that fan-out is checked in the smaller model.

## What the follow-up changed

**I6.** The old formula `(<>[]Window) => <>(~repairPending)` was already true
at the initial state. The checked formula is now
`[](Outstanding => <> ~Outstanding)`. `Outstanding` is `repair_pending`, an
orphan block, or a dead slot that is not yet discovered and reclaimed.
Completion includes the reference repair and the orphan reclaim. When
completion is forbidden, TLC finds the liveness counterexample.

**Install steps.** `RLock` takes the maintenance lock. Admission stays open
through sample, scan, and recheck. `RClose` then closes admission. `RCas`
writes the scanned count only if the word and the activity sample still match.
`RPush` updates the free list. `RClear` clears `repair_pending`. `RFinish`
reopens admission and drops the lock. A normal endpoint may start after the
recheck and before `RClose`. An operation that already started may finish
between the close and the CAS. The recoverer may die between any two steps.

**Admission.** The implementation is the maintenance lock plus one `admit`
flag. The normal path pays one acquire load of `admit` before it starts a new
operation. An operation already started may finish. Recoverer death drops the
maintenance lock and leaves `admit` closed if the close had already happened.
The next recoverer rescans. It does not resume a half-written install.
`RBusy`, `RAbort`, `RRefuse`, and `RFinish` reopen `admit`.

**Pending clear.** `FlushClear` empties the row. `FlushDropOwn` drops the
reference on the next step. A crash between those steps leaves an extra unit.
Local reclaim drops that one unit in `LocalDropOwn`. Full recovery can also
rewrite the count once every dead slot is reclaimed.

**Death.** `Crash` only marks the slot dead. `Discover` records the death.
`SetPending` stores `repair_pending`. Local reclaim runs after those steps.

**I9.** A group keeps a delivery obligation from the park until a consumer
releases the message. `repair_pending` alone does not satisfy the obligation.
The message must still be on the cell, the pending row, or a holder, except
during the gap before the death is discovered. Local reclaim does not drop a
taken holder while the only other name is a flushing row.

**I2.** A holder, the free flag, and the payload are separate. `NegReallocLoan`
frees a block that still has a loan, reallocates it, and writes a new payload.
TLC rejects `I2`.

**I10.** `status = ok` only with `repair_pending` clear and `admit` true.
`RFinish` also requires the scanned references to match the named queue owners
and every owed message to still be named. A later release may leave an orphan
until `LocalFree`. That later state does not rewrite the previous `ok`.

## Counterexamples that revised this follow-up

These traces changed the model. Production code was not patched. The earlier
CAS, pause, activity, death-after-sample, and generation traces stay in
`docs/records/phase2-counterexamples.md`.

**Unpublished park unit.** `s1` incremented the queue ref and died before the
row was published. Local reclaim dropped the holder. Full recovery saw no queue
owner, wrote `refs = 0`, freed the block, and cleared `repair_pending` while
`g1` was still owed. Local reclaim now publishes that row before it drops the
holder. Recovery success requires every owed message to still be named.

**Flushing row treated as the taken message.** `s2` took `g1` and died. The
row was still flushing and the cell was empty. Local reclaim dropped the
holder because the row was non-empty. The flush then cleared the row. The
obligation had no remaining name. A taken holder is dropped only after the
message is requeued, or while the cell holds it, or while an armed row holds it.

**Published row left by a dead publisher.** The publisher died after the row
was published and before it was armed. Dropping the holder left a Published
row that no flusher would take. Local reclaim now arms that row.

**Park reservation.** A live park had passed the empty-row check and had not
yet published. Local reclaim of the other slot armed the same row. The live
park could not publish and stayed unfinished, so recovery stayed busy.
`ParkStart` now reserves the row.

**Clear before the drop.** The split clear made the extra reference reachable.
Local reclaim drops that unit when the dead flusher is discovered.

## Mapping to C++

| Model | C++ |
| --- | --- |
| `refs` | Queue-ref field of the block word, bits 56–63. Holder bits are separate. |
| `holder` | Holder bitmap, bits 0–55, plus the loan table. |
| `cell[g] = "commit"` | A committed queue cell of that group naming the block. |
| `pending[g]` | The group's pending row: phase and generation. `ParkStart` stores Published. |
| `spec[g]` | Speculative unit added after the armed-to-flushing CAS. |
| `flushOwner[g]` | Slot whose `kOpRequeue` journal names that flush. |
| `owed[g]` | Logical delivery obligation. Not a shared-memory field. |
| `taken[s]` | Group of the message this slot took and has not finished. |
| `pc[s]` | Steps inside one operation. `idle` and `held` are the idle activity states. `fDropOwn` is the drop after the winning clear. |
| `changed[s]` | The slot's activity word differs from the sample. |
| `alive[s]`, `paused[s]`, `discovered[s]` | OFD slot lock, `SIGSTOP`, and the later discovery of a dropped lock. |
| `repairPending`, `status` | `repair_pending`, and `kOk` / `kBusy`. |
| `admit` | Admission flag. One acquire load before a new normal operation. |
| `lock`, `rPc` | Maintenance lock and the recoverer's step. |
| `payload`, `loanPay` | Block payload and the bytes a holder copied. |

Park order: reserve the row as Published, increment the queue ref, confirm the
row, arm it, then clear the holder and the take record. Flush order: CAS to
flushing, add the speculative unit, enqueue or roll back, clear the row, drop
the original unit. Each of those is a separate step. A crash can land between
any two.

Full recovery order: take the maintenance lock, sample, scan, recheck, close
admission, CAS the count, update the free list, clear `repair_pending`, reopen
admission, drop the lock.

## Verified, assumed, uncovered

Verified in this round, within the models above:

- Safety I1, I2, Named, I5, I7, I8, I9, and I10 in `RecoveryBC`, including
  recoverer death between install steps and a normal endpoint between the
  recheck and the admission close.
- I6 for each outstanding request, under the liveness assumptions below.
- Both groups can hold Pending for the same block.
- An unrelated endpoint can loan the other block while one slot stays paused.
- The negative controls listed above are rejected.

Environment assumptions, not proved by the model:

- The 32-bit activity counter does not wrap during one recovery window.
- The 20-bit pending generation does not wrap during one stale operation.
- After a liveness request, live slots finish the operation they already
  started, do not start a new one, and do not start a new pause. A slot that
  is already paused eventually resumes or dies. A dead recoverer is eventually
  replaced. Recovery steps are weakly fair. Recoverer crashes stop.
- Sustained load can keep returning `kBusy`. I6 does not promise completion
  while a live slot keeps starting operations.
- `admit` is an acquire load on the normal path. The model does not measure
  that cost.

Still uncovered:

- More than two slots, more than two groups, and a real queue with more than
  one cell. Fan-out of Pending is the two-block model only.
- Slot reuse after reclaim. A dead slot stays dead.
- Dead-letter and non-durable discard. The model has no allowed drop other
  than a consumer release.
- `kCorrupted`.
- The open chaos I2 failure. The model assumes a holder keeps the payload it
  copied. It does not explain `changed_while_held = 1`.
- Production C++ still has the pre-B+C recovery path. This round did not
  implement the split install, the admission flag, or the split clear.

## I1 through I10

| Invariant | Result | Not covered |
| --- | --- | --- |
| I1 | Holds in `RecoveryBC` and `RecoveryFanoutSafe`. | Free-list ABA, more than two blocks. |
| I2 | Holds in `RecoveryBC`. `NegReallocLoan` shows the invariant catches a free, a rewrite, and a live loan together. | The open chaos P1. |
| I3 | Holds as `Named` once every slot is idle and recovery is not installing. | More than one block. |
| I4 | Each clear and rollback drops one unit, and only for the observed generation. The drop after the clear is its own step. | Not a separate action invariant. |
| I5 | Holds. A dead holder keeps the block off the free list. Discovery and `repair_pending` are later steps. Recoverer death drops the lock. | Two recoverers scanning at once. |
| I6 | Holds under the liveness assumptions above. `RecoveryBCStuck` and `NegRecoveryStuck` are rejected. | Sustained load. A new pause after the request. |
| I7 | Holds as safety in `RecoveryBC`. `RecoveryProgress` shows the other block still moves. | A paused flusher on a queue with more than one cell. |
| I8 | Holds in `RecoveryBC` while the generation does not wrap. `RecoveryGen` shows the wrap. | The real 20-bit wrap. |
| I9 | Holds. An owed message stays on a cell, a pending row, or a holder. | Dead-letter and non-durable discard. Eventual delivery after both slots die. |
| I10 | Holds. Success requires a clear flag, open admission, and a settled scan. | `kCorrupted`. |

## The 17 concurrency cases

The cases stay unchanged. Phase 3 will have to change the exact-count
assertions already listed in the previous revision of this file:

- `pending_published_queue_becomes_available` and
  `pending_after_account_queue_available`
- `pending_account_vs_flush` and `pending_shared_block_account_race`
- `pending_exact_refcount`
- `pending_recount_vs_resume_aba`

Safety assertions that do not depend on an online recount stay: the block is
not free while a row or a holder names it, a stale resume does not clear a
reused row, and `recover()` does not return success with a missing block.

## Open P1, chaos I2

`docs/records/chaos-i2-p1.md` stays open. The clang++ Debug job log is
`docs/records/chaos-i2-clang-debug-job-155668739303.log`. A second failure on
`8237e64` is recorded with
`docs/records/chaos-i2-gpp-debug-job-155725199047.log`. Local passes do not
close it. `tests/chaos_test.cpp` is unchanged.
