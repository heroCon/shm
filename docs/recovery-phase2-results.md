# Recovery Phase 2 model results

Baseline for this round: `d3cf882cc0cc134f9279d13143b4c15fe35ab584`.
Production code, tests, and `single_include/shm_pubsub.hpp` are unchanged.
The pull request stays unmerged. Phase 3 has not started.

B+C stays the design: no `ref_epoch`, no absolute refcount repair on the normal
path, local recovery drops only a named owner, and full recovery is the only
absolute rewrite. The model changed the install rule. A CAS of the sampled
block word is not enough.

## Models

| File | What it checks |
| --- | --- |
| `spec/RecoveryInstall.tla` | After the idle recheck, a normal endpoint may run before install. The block word can return to the sampled value. |
| `spec/RecoveryInstallCas.cfg` | Install if the word still equals the sample. |
| `spec/RecoveryInstallAct.cfg` | Install only if the word and the activity count both still equal the sample. |
| `spec/RecoveryBC.tla` | One block, two groups, two slots, one recoverer. Park, flush, crash, pause, local reclaim, full recovery. |
| `spec/RecoveryBC.cfg` | Safety, including recoverer death. |
| `spec/RecoveryBCLive.cfg` | Liveness I6, with recoverer crashes disabled. |
| `spec/RecoveryGen.tla` | A paused observer, row reuse, and a 2-value generation. |
| `spec/ShmPubsub.tla` | The existing queue model. Unchanged. CI still runs it. |

TLC 1.7.3, jar SHA-256 `ae7a33bbe99e5a3783c28d826d20e0028fc87f5a8cc8f9520afab00eabbc0bb1`.

## Commands and results

Checked on this VM, 2026-12-19, Java 21.

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -deadlock -workers 2 -config spec/RecoveryInstallCas.cfg spec/RecoveryInstall.tla
```

Failed `NoStaleCommit`. 18 states generated, 17 distinct, depth 10, under 1s.
The word returned to `refs = 2` and the CAS wrote the stale count 1.

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -deadlock -workers 2 -config spec/RecoveryInstallAct.cfg spec/RecoveryInstall.tla
```

Passed. 26 states generated, 20 distinct, depth 12, under 1s.

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -deadlock -workers 2 -config spec/RecoveryBC.cfg spec/RecoveryBC.tla
```

Passed. 14,695,275 states generated, 2,507,000 distinct, depth 75, 36s.
Invariants: `TypeOK`, `I1`, `I2`, `Named`, `I5`, `I7`, `I8`, `I9`, `I10`.

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -workers 2 -config spec/RecoveryBCLive.cfg spec/RecoveryBC.tla
```

Passed `I6`. 11,085,580 states generated, 1,949,274 distinct, depth 75, 1min 26s.
`AllowRecovererCrash = FALSE`. Safety invariants `TypeOK`, `I1`, `I2`, and `I7` were also checked.

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -deadlock -workers 1 -config spec/RecoveryGen.cfg spec/RecoveryGen.tla
```

Failed `NoStaleClear`. 19 states generated, 19 distinct, depth 7, under 1s.
After two reuses the generation wrapped from 2 back to 1. The paused observer
cleared the new row and dropped its unit.

## Counterexamples that revised the design

**CAS of the sampled word.** `RecoveryInstall`, `CheckCas = TRUE`.
Sample `refs = 2`, computed 1. Take, release, publish. `refs` is 2 again.
Activity has moved from 0 to 3. Install writes 1. The brief forbids that commit
even when a later count happens to look possible. The revised rule installs
only when the sampled word and the activity words are both unchanged.

**Paused slot treated as not live.** An earlier `RecoveryBC` run treated a
paused slot as not live. `s1` incremented the refcount, paused before the row
was published, recovery sampled, `s1` resumed and armed the row, and install
wrote `refs = 0` while the armed row remained. A paused slot is alive.
Full recovery returns `kBusy` while that slot is not idle.

**Activity counter that stops moving.** An earlier `RecoveryBC` run capped the
activity counter at 6 and left it unchanged once it reached 6. A flush started
after the sample, finished, and the recheck still saw the sampled counter.
Install wrote the scan's count 2 after the flush had already dropped the count
to 1. The revised model records that the slot changed after the sample, and
the design assumes the 32-bit counter does not wrap during one recovery window.

**Death after the sample.** `s1` held a loan. Recovery sampled. `s1` died.
The recheck looked only at live slots, and install returned `kOk` while the
dead holder remained and `repair_pending` was clear. The revised rule aborts
the install if a slot died after the sample and has not been reclaimed.

**Generation wrap.** `RecoveryGen` uses two generation values. The observer
records generation 1. The row is finished and reused twice. Generation is 1
again, on a new epoch. The stale clear succeeds. The 20-bit generation is a
bound, not a proof. A stale CAS matches again only after 1,048,576 claims of
that row while the stale operation still holds the old word. B+C does not
remove that bound, and this round does not widen the field.

## Mapping to C++

| Model | C++ |
| --- | --- |
| `refs` | Queue-ref field of the block word, bits 56–63. Holder bits are separate. |
| `holder` | Holder bitmap, bits 0–55, plus the loan table. |
| `cell[g] = "commit"` | A committed queue cell of that group naming the block. |
| `pending[g]` | The group's pending row: phase and generation. |
| `spec[g]` | Speculative unit added after the armed-to-flushing CAS. |
| `flushOwner[g]` | Slot whose `kOpRequeue` journal names that flush. |
| `pc[s]` | Steps inside one operation. `idle` and `held` are the idle activity states. |
| `changed[s]` | The slot's activity word differs from the sample. C++ compares the whole word, including the counter. |
| `alive[s]`, `paused[s]` | OFD slot lock held. Pause is `SIGSTOP`. Death drops the lock. |
| `repairPending`, `status` | `repair_pending`, and `kOk` / `kBusy`. |
| `lock`, `rPc` | Maintenance lock and the recoverer's step. |
| `payload`, `loanPay` | Block payload and the bytes a holder copied. |

Park order in the model: increment the queue ref, publish the row, arm it,
then clear the holder. Flush order: CAS to flushing, add the speculative unit,
enqueue or roll back, clear the row, drop the original unit. Each of those is
a separate step. A crash can land between any two.

## Assumptions, atomic steps, fairness

- One block. Queue positions, futexes, and the free-list tag are not modeled.
- A normal reference change is one step. The maintenance lock does not stop a
  normal endpoint. An endpoint may run after the recheck and before the install.
- Local recovery drops a dead holder's bit, and drops a speculative unit only
  when that dead slot owns the flush. It does not rewrite a count from a scan.
- Full recovery scans queue owners only. A holder bit is not a queue unit.
- The activity abstraction is "changed since this sample". The C++ counter is
  assumed not to return to the sampled value during one recovery window.
- Generation has two values in `RecoveryGen`, so wrap is reachable. `RecoveryBC`
  checks that a live flusher's generation still matches. It does not wrap a
  row 1,048,576 times.
- I6 assumes a paused slot eventually resumes or dies, a dead slot is
  eventually reclaimed, a dead recoverer is eventually replaced, and recovery
  steps are weakly fair. It also assumes recoverer crashes stop. It requires
  completion only when the idle window holds from some point onward.
- I6 does not require completion while a live slot keeps starting operations.

## I1 through I10

| Invariant | Result | Not covered |
| --- | --- | --- |
| I1 | Holds in `RecoveryBC`. A free block has no holder, cell, pending row, or speculative unit. | Free-list ABA, more than one block. |
| I2 | Holds in `RecoveryBC` and `RecoveryInstall`. A holder sees the payload that was present when it loaned. | The open chaos P1 below. The model assumes the payload stays stable. It does not explain `changed_while_held = 1`. |
| I3 | Holds as `Named` once every slot is idle and recovery is not installing: the queue count covers every named queue owner. An extra unit is allowed only while `repair_pending` is set. | The publisher delivery unit before enqueue is not a separate model variable. |
| I4 | Each clear and rollback drops one unit, and only for the generation the flusher observed. | Not a separate action invariant. A failed CAS is the absence of the clear step. |
| I5 | Holds. Recoverer death drops the lock. A dead holder or flush owner leaves `repair_pending` set. A second recoverer can take over. | Two recoverers scanning at once. The maintenance lock admits one. |
| I6 | Holds under the fairness and window assumptions above. | Sustained load. The model lets a live slot keep the window from holding. |
| I7 | Holds as a safety invariant: a paused slot stays alive and keeps its holder bit and its flushing row. | An unrelated second block. The model has one block, so it does not show another endpoint using a different block. |
| I8 | Holds in `RecoveryBC` for a live flusher while the generation does not wrap. `RecoveryGen` shows a stale clear after the generation wraps. | The real 20-bit wrap. The bound stays. |
| I9 | Holds. A pending row or a committed cell keeps the block off the free list. | Dead-letter and non-durable discard. |
| I10 | Holds. `status = ok` only with `repair_pending` clear. `kBusy` leaves `repair_pending` set. A failed or aborted install does not return `kOk`. | `kCorrupted`. The model has `ok` and `busy` only. |

Two groups share the one block. Both may hold pending rows. The scan counts
both rows.

## Capacity when the idle window does not arrive

Full recovery returns `kBusy` and leaves `repair_pending` set. Local recovery
does not free a block whose count is ambiguous. The block stays allocated.
In this model that is one block. In the region the bound is the pool: every
ambiguous block stays allocated, and the free count can fall by that many
blocks. Normal publish and take continue on blocks whose owners are named.
The design does not promise that full recovery finishes while every live slot
stays busy, or while a live slot stays paused in the middle of an operation.

## The 17 concurrency cases

The cases stay, and this round does not change their assertions:

`two_flushers_one_row`, `paused_before_enqueue`, `take_gc_recover_together`,
`kill_spare_reserve`, `clear_then_reuse`, `kill_during_clear`,
`pending_gc_no_free_slot`, `pending_recover_unjournaled`,
`pending_same_cell_aba`, `pending_stale_resume`, `pending_cross_group_reuse`,
`pending_account_vs_flush`, `pending_shared_block_account_race`,
`pending_published_queue_becomes_available`,
`pending_after_account_queue_available`, `pending_exact_refcount`,
`pending_recount_vs_resume_aba`.

Phase 3 will have to change these exact-count assertions, and only these,
because local recovery will stop installing a count:

- `pending_published_queue_becomes_available` and
  `pending_after_account_queue_available` currently require `queue_refs == 0`
  after a crash before `account_block`. B+C adds the row's unit before the row
  is published, so that crash leaves `queue_refs == 1`. The later assertion
  that refs are 1 before full repair can stay. The unit comes from the park,
  not from an online account.
- `pending_account_vs_flush` and `pending_shared_block_account_race` currently
  require refs exactly 2 at `pending.before_full_repair`, after local reclaim
  has accounted both armed rows. If every unit is still named, that count
  stays 2 without an online account. If a crash left an unnamed speculative
  unit, the count before full recovery may be higher. The assertion that must
  stay is that the block is not free and both rows still name it. The exact
  count 2 moves to the snapshot after full recovery.
- `pending_exact_refcount` requires refs 2 with two armed rows, then refs 1
  after one group consumes. Those counts stay when both parks finished and
  the winning clear dropped one unit. If a crash left an extra unnamed unit,
  the before-recovery count may be higher. The block must still be off the
  free list. The exact count is required again after full recovery.
- `pending_recount_vs_resume_aba` requires refs 1 before `recover()`, after
  the resume rolls the speculative unit back. That drop is relative, so the
  count stays 1 if the rollback ran. The fault point `recount.before_cas`
  goes away with the online recount. The safety assertion stays: the armed
  row's block is not free. After `recover()`, refs 1 stays.

Safety assertions that do not depend on an online recount stay as they are:
the block is not free while a row or a holder names it, a stale resume does
not clear a reused row, and `recover()` does not return success with a
missing block.

## Open P1, chaos I2

`docs/records/chaos-i2-p1.md` stays open. The clang++ Debug job log is
`docs/records/chaos-i2-clang-debug-job-155668739303.log`. Local passes do not
close it. `tests/chaos_test.cpp` is unchanged. The B+C implementation must
re-run `chaos_test 2 pubs poll none 12345`.
