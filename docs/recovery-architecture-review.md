# Recovery architecture review

Baseline: `26ca0933be5be8d196ae25cece9af31ea990b1f8` on `cursor/pending-redelivery-concurrency-7227`.
This document is the design for that pull request. It does not change the implementation.
The pull request stays unmerged. Phase 2 modeled the confirmed B+C design.
The follow-up after `b3c4ff0` split the install, the pending clear, and the
death steps. The convergence after `682af20` splits admission into C++11
steps and stops local recovery from authorizing a write with ghost state.
The under-ref round after `b30e2db` keeps an unconfirmed park Published and
held. Local recovery does not arm that row, and it does not publish an Armed
row with no matching ref. `repair_pending` is not that protection.
The correction after `dcc6825` counts a committed cell and an Armed or
Flushing row as separate owners, and keeps `RCas` a single block-word CAS.
The model results are in `docs/recovery-phase2-results.md`.
Phase 3 implements that frozen B+C protocol in the production header.
Section 1 still describes the pre-change code that the protocol replaces.

The goals stay the same: C++11, Linux, lightweight shared-memory IPC, multi-producer
multi-consumer, broadcast and work queues, zero-copy loans, no daemon, and recovery
after an abnormal exit. The normal data path stays fast and lock-free. Recovery is
rare, may be serialized, and may be slower. The normal path keeps its current
synchronization cost. Recovery may take the extra synchronization it needs.

## 1. Current architecture and where the complexity comes from

Layout 12 stores each block's references in one 64-bit word. Bits 0–55 are a holder
bitmap, one bit per endpoint slot. Bits 56–63 count queue references. A block sits in
a given queue at most once. The word has no spare bits and no generation.

Each endpoint holds an OFD lock on its slot byte. The kernel drops that lock when the
process dies, so another process can prove the owner is gone. `SIGSTOP` keeps the lock
and the slot alive. Each slot also has an activity word `{counter, op, block}`. The
owner writes it before and after a multi-step operation. `activate()` does not
increment the counter. `begin_activity` and `end_activity` do.

Each pending row is one 64-bit word: block, delivery attempt, 20-bit generation, phase,
and group. Phases are empty, published, armed, and flushing. Claiming, arming,
flushing, and clearing are each one CAS of that word. An armed row owns one queue
unit. The CAS from Armed to Flushing does not add a ref. Flushing does not mean
the speculative unit has already been added. That add is a later step. The CAS
that returns the word to empty drops exactly one unit. A failed CAS drops nothing.

Recovery has three layers, and they do not share one owner:

- Local reclaim in `collect_garbage()`. It locks dead slot bytes, repairs the cells
  and loans those slots left behind, and flushes pending rows on a borrowed free
  subscriber slot. It does not take the maintenance lock. Two processes can reclaim
  at the same time. The process-local `mutex_` serializes only callers inside one
  process.
- Online absolute repair. `recount_block()` rewrites the queue-ref field of a block a
  dead publisher or requeuer was delivering. `account_block()` rewrites that field so
  a published or armed row owns its unit. Both run while other endpoints keep
  publishing, taking, and flushing. Both open an activity snapshot, refuse while a
  live `kOpRequeue` names the block, scan queues and pending rows, close the
  snapshot, then CAS the block word.
- Full recovery in `recover()`. It takes the maintenance OFD lock, locks every slot
  it can, reclaims dead slots, flushes pending rows, and calls `repair()`. `repair()`
  requires every live slot to be idle, scans the free list, every block, every queue,
  and every pending row, rechecks activity, then CAS-repairs block words.

The block word alone cannot tell a stale absolute CAS from a later update that
restored the same bits. The reachable timeline on `2d8b930` is:

1. A requeue leaves refs at 2 and dies.
2. `recount_block` scans, computes 1, and pauses at `recount.before_cas`. Its
   operation is `kOpReclaim`, so the requeue check does not treat it as live.
3. A new executor's `account_block` CAS changes 2 to 1, then a speculative
   `fetch_add` restores 2.
4. The paused CAS of 2 to 1 succeeds. The resume rolls back. Refs drop to 0 while
   the armed row still names the block.

`26ca093` closes that timeline with a per-block ref epoch stored in padding of the
64-byte header. Bits 0–7 are the owner slot plus one, bits 8–39 are that owner's
activity counter, and bits 40–63 are a 24-bit generation. Every mutation of the block
word claims the free epoch and publishes the next generation on release.
`recount_block`, `account_block`, and `repair` change the word only after claiming the
generation they sampled. A later update that restores the same refcount leaves a
different epoch, so the stale claim fails and the block CAS is not issued. An
abandoned claim is stolen when the owner's activity counter has moved or the slot
lock is gone. The owner's own file description cannot see its lock, so the check uses
a second description opened through `/proc/self/fd`.

That fix is correct only while every mutator participates, the generation does not
wrap during a stalled repair, and abandonment is detected correctly. It also puts a
claim, and sometimes an `fcntl` lock query, on the normal path.

The complexity comes from three independent absolute writers (`account_block`,
`recount_block`, and `repair`) rewriting a word that live publishers and consumers
also mutate, plus a second word whose only job is to make those writers lose a race
they should not have been allowed to enter. The activity snapshot, the requeue
journal, the OFD locks, the probe description, and the epoch are four protocols
stacked on one refcount.

## 2. Correctness and progress risks of the current design

The epoch closes the restored-refcount ABA that `pending_recount_vs_resume_aba`
records. The remaining risks are in the conditions that make the epoch safe, and in
progress.

**Every mutator must claim the epoch.** Publish, loan, take conversion, release,
drop-oldest, pending enqueue, holder clear, and dead-slot conversion all call
`claim_ref_epoch`, `add_block_state`, `store_block_state`, or `release_bits`. A future
path that updates the block word without the epoch reopens the ABA. The invariant is
easy to miss because the block word itself still looks like a plain refcount.

**A live holder of the epoch blocks every other mutator of that block.**
`claim_ref_epoch` spins with no timeout. A process stopped with `SIGSTOP` while it
holds the claim keeps the same activity counter and the same slot lock, so
`ref_epoch_abandoned` stays false. Other endpoints that need to publish, take, or
release that block spin until the process continues or dies. That is a progress risk
for I7 whenever those other endpoints need that block. Unrelated blocks keep moving,
because the claim is per block. Full `recover()` already returns `kBusy` when a live
slot is not idle. The epoch adds a second, unbounded wait on the data path itself.

**Abandonment depends on three signals.** The claim is abandoned when the activity
counter changed or the slot lock is gone. The lock check calls `fcntl` `F_GETLK` on
the topic descriptor and on the probe descriptor. A false "held" leaves a dead
writer's claim in place until something steals it. A false "gone" lets a repair steal
a claim a live writer still holds. The chaos leak on `6e3b88c` was the first case:
`recover` refused a locked abandoned epoch, skipped the block, and returned `kOk`
with the pool at 63/64. `claim_sampled_epoch` now steals that exact sampled word.
The steal is required for I5 and I6. It is also another rule every absolute repair
must follow.

**The generation is 24 bits.** It wraps after 16,777,216 mutations of one block. A
stale absolute CAS matches again only after that many mutations while the stalled
repair still holds the old sample. That is the same class of bound as the 20-bit
pending generation. The wrap was not executed. Removing the absolute CAS from the
online path removes this bound from the data path.

**`repair()` can skip a failed commit and still return `kOk`.** After the quiescent
scan, each block is committed with `commit_block_count`. A failed commit is
`continue`. `recover_locked` then clears `repair_pending` on `kOk`. A skipped block
whose word is still wrong, or still zero and not on the free list, is an I10 failure:
the result does not reflect the repair. The chaos leak was one instance of a skipped
block reported as success. The steal fix covers an abandoned claim. It does not make
a skipped commit a failed recovery.

**Online absolute repair still races the data path.** The epoch makes a stale CAS
lose. It does not stop `account_block` and `recount_block` from running while a live
flusher adds and later drops a speculative unit. Correctness then depends on the
activity snapshot, the `kOpRequeue` refusal, the epoch sample, and the commit all
agreeing. Each of those checks was added for one counterexample. The next
counterexample is another window between the same writers.

**`collect_garbage` and a live flush can both rewrite the same block.** Local reclaim
does not take the maintenance lock. `resume_flush` calls `account_block`. A dead
publisher's reclaim calls `recount_block`. The epoch serializes the final CAS. It
does not give those two repairs one owner.

**A recoverer that dies mid-repair leaves work for the next caller.** The maintenance
lock is an OFD lock, so the kernel drops it. A claim the dead recoverer held is
abandoned and can be stolen. `repair_pending` stays set if the slot was left
`RECLAIMING` or the flag was stored before the slot became free. The next
`collect_garbage` or `recover` continues. That path exists. It is coupled to the
epoch steal, the activity journal on a borrowed slot, and the rule that a skipped
commit must not clear the flag.

**Normal-path cost.** Before the epoch, a reference change was one atomic on the
block word. Each change now claims the epoch, updates the word, and releases the
epoch. Under contention the claim spins and may query the slot lock. The data path
was documented as having no system call unless a reader is waiting. The epoch
abandonment check can add `fcntl` calls when a claim is held. Unrelated endpoints
contend only when they touch the same block, but a paused holder of that block
turns the contention into a spin.

**Layout.** Layout 12 is unreleased. The epoch occupies padding, so the region size
stays the same. The field is still part of the in-memory header. A process that does
not understand the epoch would treat those bytes as unused and would not claim them.
Mixed use of a `26ca093` region and a later process that ignores the epoch is not a
supported protocol. The released layout should say whether the field exists.

## 3. Detailed comparison of the three candidates

### A. Keep and finish the per-block ref epoch

**Correctness and conditions.** An absolute CAS is safe when every block-word
mutation claims the epoch, the repair claims the exact generation it sampled, an
abandoned claim of that generation is stolen, and the generation has not wrapped
since the sample. Those conditions hold on `26ca093` for the timelines the tests
cover. They are conditions on every future mutator, not on the repair alone.

**Normal-path cost.** Two extra atomic updates on every reference change, plus a
spin and possible `fcntl` queries when the epoch is held. Publish of one message to
several subscribers claims the epoch once per target reference change.

**Blocking and progress.** A live `SIGSTOP` holder of the epoch blocks other
mutators of that block with no timeout. Recovery of that block waits for the same
holder. Unrelated blocks proceed.

**Crash recovery.** A crash while the claim is held leaves the block word as far as
the writer got. The next absolute repair must steal the abandoned claim and must not
replay the dead writer's update. A live writer that is only paused must not be
stolen.

**Recoverer dying again.** The next recoverer steals the abandoned claim if the
sampled word is still that claim. If a later mutation already published a new
generation, the stale sample is refused and the repair rescans. The maintenance lock
is dropped by the kernel.

**Layout compatibility.** The region size stays 64 bytes per header. The padding
word becomes protocol. Layout 12 can keep the version if every participant claims
the epoch. A later removal of the epoch needs either a version bump or a rule that
no released region used the field.

**Implementation and maintenance.** The epoch, the probe descriptor, the steal path,
and the rule that a failed commit is not success all stay. Online `account_block`
and `recount_block` stay. Each new concurrency counterexample is another condition
on the same two words.

A is a workable patch for the ABA that was found. It is the wrong long-term shape
for this library: the normal path pays for a recovery race, and a paused process can
block other endpoints on that block.

### B. Normal path stays atomic; recovery path is serialized

**Correctness and conditions.** Publish, take, loan, and release return to one
atomic update of the block word, as on `d5bff62` before the epoch. Holder bits still
name their owner. A queue reference still converts to a holder bit in one
`fetch_add`. The pending word still moves by one CAS. Serialization of recoverers
does not by itself make an online recount correct. If `recount_block` or
`account_block` still rewrites the word while a live flush can CAS the count down
and a speculative add can restore it, the restored-refcount ABA is back unless some
other generation remains. B is correct only together with an explicit rule for when
an absolute rewrite may run, and with a sync protocol that makes a concurrent normal
update fail that rewrite or wait until it finishes.

**Normal-path cost.** One atomic per reference change. No per-block claim, no epoch
spin, and no `fcntl` on publish, take, or release. Unrelated blocks do not share a
lock.

**Blocking and progress.** A paused live endpoint does not hold a block mutex. Other
endpoints keep using other blocks, and they keep using the same block through the
ordinary atomics. A paused flusher keeps its own pending row, which the current
design already does. Full recovery returns `kBusy` while that endpoint is not idle.
The paused process does not indefinitely block unrelated endpoints.

**Crash recovery.** A dead endpoint leaves the block word as far as its last atomic
got. Local reclaim releases the holder bit that names that slot, repairs the cell
that slot left claimed or reserved, and takes over a pending row by CAS of the
generation it observed. It does not need to steal a block claim.

**Recoverer dying again.** The maintenance OFD lock drops. The next process takes
it. A repair that had not finished leaves `repair_pending` set, or leaves the slot
`RECLAIMING`. The next caller continues. No block is left claimed by the dead
recoverer, because recovery does not claim a per-block mutex.

**Layout compatibility.** The epoch field can return to unused padding. Layout 12
can stay if the released protocol never included the epoch. The pending word, the
generation, and the rest of layout 12 stay.

**Implementation and maintenance.** The maintenance lock already exists for
`recover()`. B extends that serialization to every destructive absolute rewrite and
removes the epoch from the data path. The remaining work is the rule that decides
when a rewrite is allowed. That rule is C.

B without C leaves the three absolute writers in place. A mutex around recoverers
does not stop a live `resume_flush` from calling `account_block` while a collector
calls `recount_block`. The mutex is necessary and not sufficient.

### C. Limit online absolute refcount repair; ambiguous cases go to full recovery

**Correctness and conditions.** Local recovery releases a reference only when the
owner of that reference is unambiguous: the holder bit of a dead slot, the queue
unit of a cell this reclaim proved was claimed and not converted, or the one unit
dropped by the CAS that wins a pending clear. When the count cannot be assigned
from those owners, the block stays allocated, `repair_pending` stays set, and full
recovery rebuilds the word later. Memory safety is preferred to early reuse. I1
holds because a block whose count is ambiguous is not pushed to the free list. I6
holds only if, after faults stop and a quiescent window is obtained, full recovery
returns every reclaimable block and does not report success while one remains.

C does not require the epoch. An absolute rewrite that runs only inside a window
where live slots are idle cannot race a speculative add. A normal `fetch_add` after
that window changes the word, and a CAS of the sampled word fails. The restored
refcount ABA needs two absolute writers, or an absolute writer and a down-then-up
pair, between the sample and the CAS. If online absolute repair is gone, that pair
is gone.

**Normal-path cost.** C alone does not change the data path. Combined with B, the
data path is the single atomic again. Park and flush stop calling `account_block`.
The pending unit is installed by a relative add owned by the row transition, and a
crash between the add and the row is an over-count, which full recovery folds.

**Blocking and progress.** Local reclaim does not wait for a quiescent topic. It
may leave a block allocated. Other endpoints keep working. Full recovery may return
`kBusy` under sustained load. That delays reclaim. It does not block a live
publish or take, except for the short window in which full recovery has required
live slots to be idle and is rewriting words. The current `repair()` already
requires that idle window. C keeps that window and stops asking the data path to
help the rewrite.

**Crash recovery.** A crash that leaves an extra unit, a missing unit, or a word
that local owners cannot explain sets `repair_pending`. The block is not freed on a
guess. The next full recovery, once the idle window holds, installs the count from
queues, loans, and pending rows.

**Recoverer dying again.** The same OFD takeover as B. A half-finished full
recovery must not clear `repair_pending`. The next recoverer rescans. Because the
rewrite happens only in the idle window, a dead recoverer does not leave a
per-block claim for the next one to interpret.

**Layout compatibility.** No new field is required. The epoch can be removed. A
phase or a flag that records "this row's unit is installed" is optional. The
ordering in section 5 avoids a new field: the unit is added before the row becomes
visible, and a crash in between is an over-count.

**Implementation and maintenance.** `account_block` and `recount_block` stop being
online absolute writers. Their duty moves into full recovery, which already scans
every block. Local reclaim keeps the precise releases it can prove. The tests that
today observe an exact count before full recovery still observe that count when
local recovery could prove it, and they observe a safe over-count, not a free
block, when it could not. Assertions are not weakened: a block named by a live
pending row stays off the free list, and full recovery still has to restore the
exact count.

C without B still lets two processes run full recovery's rewrite unless the
maintenance lock covers it. C without removing online absolute repair leaves the
ABA writers in place. The useful form of C is: no online absolute rewrite, and
ambiguous blocks wait for full recovery.

### A simpler design

The strict form of B plus C is simpler than any of the three alone:

- The normal path updates the block word with one atomic and never claims a block
  mutex.
- Local recovery releases only references whose owner is named by a dead slot, a
  repaired cell, or a pending CAS it won.
- One maintenance OFD lock serializes full recovery.
- Full recovery is the only absolute rewrite, and it runs only in the idle window.
- An ambiguous block stays allocated until that rewrite succeeds.

That design has fewer concurrent states than A, and fewer absolute writers than B
or C alone. The analysis below recommends it.

## 4. Recommended architecture and why

Recommend **B combined with C**, in the strict form above, and **remove `ref_epoch`**.

The epoch exists to make a stale online absolute CAS lose after the refcount has
been restored. The restored value is produced by another online absolute repair
followed by a relative add. If those online absolute repairs stop, the epoch has
nothing left to protect on the data path. Keeping it would leave the normal-path
claim, the unbounded spin, the probe descriptor, the 24-bit wrap, and the steal
rule, for a race the design no longer enters.

B needs C with it. Serializing recoverers leaves `recount_block` racing
`account_block` and a live flush on the same word. C needs B with it. Two full
recoveries, or a full recovery and a leftover online recount, can still rewrite
one block. Together they give the normal path back its single atomic, give
absolute repair one owner and one window, and leave an ambiguous block allocated
until full recovery can assign the count.

What stays:

- Pending rows as one 64-bit word, with the generation inside the CAS.
- The activity word, used by full recovery as a seqlock and by local reclaim to
  see what a dead slot was doing.
- OFD slot locks and the maintenance lock.
- Fault injection, the 17 pending concurrency cases, exact refcount and pending
  observation, and separate assertions before and after full recovery.
- Durable at-least-once delivery and non-durable delivery, including the
  documented drops.

What changes, after this design is confirmed:

- The normal path stops claiming a ref epoch.
- `account_block` and `recount_block` stop rewriting block words while the topic
  is live.
- Full recovery becomes the only absolute rewrite, under the maintenance lock,
  and returns a failure when any block it had to repair was not repaired.
- `ref_epoch` leaves the protocol. Layout 12 can keep its version if the released
  region never depended on that field. A region written by `26ca093` is not a
  released layout. The implementation round decides whether to keep version 12
  and ignore the padding, or bump the version so a `26ca093` region is refused.
  Mixed use is refused either way.

## 5. Reference ownership and state-transition design

Every queue unit has one owner. The block word is the sum of those owners. A
release drops the unit of the owner that is finishing. No online path recomputes
the sum.

| Owner | What names it | Who may drop it |
| --- | --- | --- |
| Holder bit | The bit for that slot, and the loan table entry recorded before the bit | That slot, or the reclaim of that dead slot |
| Queue cell | A committed cell that names the block | The consumer that converts the cell, or the reclaim that proves the cell was claimed and not converted |
| Pending row | A non-empty row that names the block | The CAS that wins the clear of that exact generation |
| Speculative flush unit | A flushing row, plus the executor's `kOpRequeue` journal | The executor that added it, on rollback; or the reclaim that proves that executor is dead and the row is still that flushing word |
| Publisher delivery unit | The publisher's activity block, added before enqueue | The publisher, if enqueue fails; otherwise the cell or the holder that received it |

**Publish.** Add the queue unit, then enqueue. If enqueue fails, drop that unit.
A crash after the add and before the enqueue leaves an extra unit. Local reclaim
of the dead publisher does not guess. It sets `repair_pending`. Full recovery
drops the unit if no cell and no row owns it.

**Take.** Record the loan, then convert the queue unit into this slot's holder bit
with one `fetch_add` of `(1 << slot) - kQueueUnit`, then release the cell. A crash
leaves exactly one of the two. A duplicate cell for a block this slot already
holds drops that cell's unit only. The slot's own holder bit stays.

**Release.** Drop this slot's holder bit. If the word reaches zero, push the block.
A crash after the drop and before the push leaves a zero word that is not free.
Local reclaim sees the dead slot's release and sets `repair_pending`. Full
recovery pushes a block whose rebuilt word is zero and that is not on the free
list.

**Park.** One order, used by this document, the model, and the Phase 2 results:
reserve the row as Published, increment the queue ref, arm the row, then clear
the holder. The Published CAS is the unique claim. A crash after the reserve and
before the increment leaves a Published row whose unit may be missing. A crash
after the increment leaves the unit in the word, and the row is still Published
until the parker arms it. Local reclaim cannot tell those two crashes apart
from the activity word. It leaves the row Published and leaves the original
holder set. It does not arm the row, and it does not drop the holder. Flush
takes only an Armed row, so that Published row cannot enter normal delivery.
The holder bit keeps the block word non-zero, so a release or a free-list push
cannot return the block while the unit is unconfirmed. `repair_pending` only
records that a repair is needed. It does not replace the holder or the ref.
`account_block` is not called. Full recovery, after the idle window, installs
the count from the named owners, including the Published row. Only then does
it arm that row and drop the dead holder. The holder does not block that
takeover: full recovery is allowed to sample while the dead holder still
protects the Published row.

**Flush.** The executor publishes `kOpRequeue` before the CAS from armed to
flushing, and before the speculative add. Success leaves the speculative unit with
the new cell and drops the pending unit by the clear CAS. Failure drops the
speculative unit and returns the row to armed. A second executor that sees the
same flushing word does not add another unit and does not drop the pending unit.
If the original executor is alive, including `SIGSTOP`, the row stays with it.
The journal names the block, not the group, so a second executor cannot prove
whether the speculative unit was added. It does not enqueue, does not add a
unit, and does not drop the pending unit. The row stays and `repair_pending`
is set. After the idle window, full recovery rearms a Flushing row when no
live journal names the block. The install has already folded any speculative
unit that no cell and no row owns.

**Clear.** Only the CAS from the observed flushing word to empty drops the pending
unit. A stale generation fails the CAS and drops nothing. A crash after the
winning clear and before the drop leaves an extra unit. The cell keeps the
message. Full recovery folds the extra unit.

**Dead holder.** An unconfirmed Published row keeps the original holder.
Local reclaim may clear a dead consumer's bit only when a committed cell or
an Armed row already names the message. A Flushing row is not that proof.
If the cleared bit was the last reference, the block is freed. If ref
ownership cannot be confirmed, local reclaim does not guess. It keeps the
holder and the resource, and full recovery handles the count.

A block is freed only when the owner that drops the last unit sees the word reach
zero, or when full recovery rebuilds a zero word for a block that is not free.
Local reclaim does not free a block because a scan's sum was lower than the word.

## 6. Crash-recovery state machine

States below are recovery states of one region, not pending phases.

**Idle.** No dead slot, `repair_pending` clear, every block either free or owned.
Normal publish, take, and release run.

**Local reclaim.** A caller locks a dead slot byte and marks the slot
`RECLAIMING`. It waits, bounded, for live endpoints that were inside an operation
on a resource this slot left behind. It then:

- fills a reserved cell with a tombstone, or releases a claimed cell and drops
  that cell's unit if the dead consumer had not converted it;
- parks an unconfirmed loan as Published and keeps the original holder;
- clears a dead consumer holder only when a committed cell or an Armed row
  names the message. A Flushing row is not that proof;
- leaves a Published row Published. It does not arm that row;
- leaves a Flushing row Flushing. A second executor does not continue it.

If every leftover reference was named by one of those owners, the slot becomes
free and the call returns. Other endpoints keep working. This step can finish in
the same call.

If a leftover unit cannot be assigned, `repair_pending` is stored and the block
stays allocated. The call returns. Full recovery is required. This is a
completed local step and an incomplete repair.

**Slot reuse.** The holder bitmap uses the slot index. While a dead holder bit
is still set, that slot stays `RECLAIMING`. `acquire_slot` does not reuse it,
and a new owner does not inherit, clear, or reuse the old holder identity.
Full recovery already holds the dead slot locks. It installs the Published
row's unit, arms the row, drops the bit, and then stores the slot `FREE`. It
does not borrow another free slot to do that.

**Pending takeover.** A live take, or a collector that locked a free subscriber
slot, flushes armed rows. A flushing row whose executor is alive is left alone.
A flushing row whose executor is dead is continued by generation. No executor
means no row is written. The next take or a later collection continues.

**Full recovery requested.** `repair_pending` is set, or the caller asked for
`recover()`. The caller tries the maintenance lock. Failure returns `kBusy`.
The lock is an OFD lock, so a dead holder does not keep it.

**Full recovery running.** The recoverer locks every slot it can and reclaims the
dead ones. If an at-least-once hold cannot be queued and must stay on a live
group, it returns `kBusy` and does not rewrite block words. Otherwise it samples
live activity. Any live slot that is not idle returns `kBusy`. It scans the free
list, block words, queues, and pending rows, then rechecks activity. A change
returns `kBusy`. The scan is then the count. Each block word is installed from
that count. A block whose rebuilt word is zero and that is not free is pushed.
Holder bits of live slots are kept. Full recovery may sample while a dead
holder still protects a Published row. That holder is dropped only after the
installed count includes the row and the row is Armed.

**Full recovery finished.** Every block that the scan required to change was
changed, every zero block that should be free is free, and no unresolved leak
remains. Then, and only then, `repair_pending` is cleared and the call returns
`kOk`. A block that could not be installed leaves `repair_pending` set and the
call returns `kBusy` or `kCorrupted`. `kOk` is not returned for a partial repair.

**Recoverer died.** The maintenance lock drops. Slots the dead recoverer had
locked become lockable. `repair_pending` is still set if the repair had not
finished. The next caller enters full recovery again. It does not resume a
half-written block word from the dead recoverer. It scans again. A block word
the dead recoverer already installed is a normal word. A block it had not
installed is repaired by the new scan.

**Paused live endpoint.** The slot lock stays held. Local reclaim does not treat
the slot as dead. Full recovery returns `kBusy` while that slot is not idle. The
pending row of a paused flusher stays with that flusher. When the process
continues, it finishes its own operation. When it dies, the slot becomes
reclaimable and the machine above runs.

## 7. Sync protocol between the normal path and the recovery path

The normal path does not take the maintenance lock and does not read the epoch.
It publishes its activity word before a multi-step operation and clears it after.
Reference changes are single atomics on the block word. Pending changes are
single CAS operations on the row word.

Local reclaim synchronizes with the normal path by ownership, not by rewriting
counts:

- It locks a slot byte only when the kernel shows the owner is gone.
- It waits, with the existing bound, for a live operation that the dead slot's
  cell or loan still depends on. If the wait expires, the slot stays
  `RECLAIMING` and the next pass resumes it.
- It drops a unit only for an owner named in section 5.
- It does not CAS a recomputed count over a word that a live endpoint may still
  change.

One acquire load of `admit` is not enough. The required interleaving is: a
normal endpoint reads `admit` open, pauses before publishing activity, recovery
closes admission and observes every live slot idle, recovery prepares to install,
and the endpoint resumes. If that endpoint may then mutate, the install races
the mutation. The normal path therefore rechecks `admit` after it publishes
activity. The extra cost, on a new operation only, is one activity publish, one
`seq_cst` fence, and one second load of `admit`. An operation that is already
inside its mutation still finishes. The maintenance lock is not taken on the
normal path.

Normal endpoint, new operation:

```
// 1. admission check
if (!admit.load(std::memory_order_acquire)) return busy_or_retry;
// 2. activity registration
begin_activity(slot, op, block);          // release store of the activity word
std::atomic_thread_fence(std::memory_order_seq_cst);
// 3. admission recheck
if (!admit.load(std::memory_order_seq_cst)) {
  end_activity(slot);                     // release store, idle
  return busy_or_retry;                   // do not mutate
}
// 4. shared-state mutation
//    block-word fetch_add / fetch_and, pending CAS, cell publish
// 5. activity end
end_activity(slot);
```

Already-held loan, while admission is closed:

```
// Release of a loan this slot already holds is not a new admission.
// It still publishes activity so recovery sees the slot busy.
begin_activity(slot, kOpRelease, block);
drop_holder_bit(slot);          // holder bits are in the block word
if (block_word == 0) push_free(block);
end_activity(slot);
```

The release starts by publishing activity. The holder drop, and the free-list
push if that drop makes the block word zero, happen while the activity word is
busy. A recoverer that has already closed admission either sees that busy word
and returns `kBusy`, or loads a block word that no longer matches the sample.
The CAS then fails. The recoverer does not install across the release.

Full recovery:

```
repair_pending.store(1, std::memory_order_release);   // before the dangerous window
admit.store(0, std::memory_order_seq_cst);            // close admission
std::atomic_thread_fence(std::memory_order_seq_cst);
for (slot : slots) {                                  // one activity word at a time
  uint64_t now = activity[slot].load(std::memory_order_seq_cst);
  if (now != sampled_activity[slot]) { reopen_and_busy(); }  // counter, op, and block
  if (!idle_or_reclaimed(slot)) { reopen_and_busy(); }
}
word = block.load(std::memory_order_acquire);         // one block word
if (word != sampled_word) { reopen_and_busy(); }
block.compare_exchange(sampled_word, installed_word); // CAS of that word only
```

The recoverer does not read every activity word, every liveness bit, and the
block word in one atomic step. The last dead-slot check is a separate step.
`RCas` compares and installs only the holder bits and queue refs in that one
block word. It does not jointly check activity, the journal, liveness, pending
rows, or `admit`.

A slot may die after that last check and before the CAS. Death drops the slot
lock. It does not change the block word. If the holder bits and queue refs
still match the sample, the CAS may succeed. Local reclaim does not take the
maintenance lock, so it can run while full recovery is between that check and
the CAS, and after the CAS. Local recovery of the newly dead slot must not
arm an unconfirmed Published row. It must not drop a consumer holder unless a
committed cell or an Armed row names the message. Dropping a holder changes
the block word, so a later CAS fails and the call returns `kBusy`. Parking a
Published row does not change the block word. If that park, or any other
local repair, changes the named owners after the scan, the installed count no
longer matches and the call returns `kBusy`. `repair_pending` stays set. The
next call scans again. Full recovery does not report success across that
change. The recoverer may also return `kBusy` if it observes the new death
before it reports success.

Why both sides cannot miss each other, under `seq_cst` for the close, the
fence, and the recheck: the endpoint stores activity and then loads `admit`;
the recoverer stores `admit` closed and then loads activity. At least one of
those loads observes the other store. If the endpoint sees closed, it ends
activity and does not mutate. If the recoverer sees busy, it returns `kBusy`
and does not install. Acquire/release alone does not give that store-load
order. The model check is sequential consistency. It is not a proof of the
C++11 mapping. The mapping is the order above.

A held loan may be released while admission is closed, by the release sequence
above. Recovery that has already closed admission sees the busy activity word
and returns `kBusy`.

`SIGSTOP` of the maintenance executor after admission is closed keeps the
maintenance OFD lock. `admit` stays closed. New operations cannot start. A
held loan may still release. Other endpoints do not spin on a block mutex.
The stall lasts until that executor continues or dies. That is an I7 limit of
a paused recoverer, separate from a paused data-path slot.

`SIGKILL` of the maintenance executor drops the maintenance lock. The dying
executor does not write `repair_pending`, `admit`, or a status. `admit` stays
closed if the close already happened. The next recoverer sees the free lock
and the closed flag, stores `repair_pending` if it is not already set, and
scans again. I7 for data-path slots is unchanged: they keep their own locks.
New operations wait until a later recoverer reopens `admit`.

Full recovery synchronizes with the normal path by the idle window:

1. Take the maintenance lock. One recoverer runs.
2. Store `repair_pending` before admission closes and before any block-word
   install. A crash is not relied on to write this flag.
3. Reclaim dead slots. Live slots keep their locks and keep running until the
   scan.
4. Sample each live slot's activity. A non-idle slot means a normal operation
   is in progress. Return `kBusy`. Do not rewrite.
5. Scan durable owners only: committed cells and non-empty pending rows. The
   speculative ghost is not visible. The activity words are the seqlock.
6. Recheck activity. A change means a normal operation started or finished
   during the scan. Return `kBusy`. Do not rewrite.
7. Close admission with the `seq_cst` store above.
8. Read each activity word separately and compare the full word, counter, op,
   and block, with the sample. A mismatch, a busy live slot, or a dead slot
   that is not ready, returns `kBusy` and reopens admission. A dead holder may
   stay only while it protects a Published row.
9. Load the block word. A mismatch with the sample returns `kBusy`. This load
   does not recheck activity, the journal, or liveness.
10. CAS that one block word to the scanned count. The compare is the holder
    bits and the queue refs. The CAS does not jointly check activity, the
    journal, liveness, pending rows, or `admit`. A slot may die after the
    last check and before this CAS. Death does not change the block word.
    If the word still matches, the CAS may succeed.
11. Update the free list from the installed count. The real free rule is the
    block word reaching zero. Full recovery itself returns that block to the
    free list. It does not wait for a later local free.
12. Arm each Published row whose unit is now in the installed count. Return a
    flushing row to Armed when no live requeue journal names its block. Drop a
    dead holder only after a committed cell or an Armed row names the message.
13. Clear `repair_pending` only when the installed count matches the named
    queue owners, every dead slot is idle with its holder clear, and no row is
    still Published or Flushing. Success does not read `owed` or any other
    ghost. `owed` may check an invariant. It does not authorize the clear.
14. Reopen admission and release the maintenance lock.

The recoverer may die between any two of these steps. Death drops the
maintenance lock. The dying recoverer does not write `repair_pending`. The flag
was stored before the dangerous window, or the next recoverer stores it after
it sees admission still closed. If admission was already closed, it stays
closed until the next recoverer finishes or returns `kBusy`. The next recoverer
scans again. It does not resume a half-written install.

Local recovery reads durable shared state only: the dropped slot lock, the
holder bit, the loan record, the pending row, the cell, the activity word, and
the requeue journal. It does not read a dead executor's program counter,
speculative-add flag, or other locals. If it cannot tell whether an increment
or a decrement already happened, it does not guess and it does not drop a ref.
It keeps the delivery obligation and the resource, leaves `repair_pending` set,
and waits for full recovery to recompute after a safe idle window.

A dead consumer loan with no row is published as Published, not Armed, and the
holder stays. An Armed row is created only by the live parker after the
increment, or by full recovery after the install.

The activity word is `{counter, op, block}`. It has no group, no pending-row
index, and no generation. `kOpRequeue` names the block. The same block can be
flushing for more than one group, and `collect_garbage` can journal that flush
on a borrowed free slot. Local recovery rearms a flushing row only when exactly
one row names that block, that row is Flushing, and no live slot's activity
word is `kOpRequeue` for the block. The group is read from that row. If two
flushing rows name the block, ownership is not unique. Local recovery changes
no row, drops no ref, and leaves `repair_pending` set. Full recovery rearms
those rows after the idle window.

`admit` is a `uint32_t` in the four padding bytes after `Region::repair_pending`
and before the 64-byte-aligned free list. On the current layout those offsets
are 56 and 64. The region size stays 16320. Layout 12 can keep its version if
phase 3 places `admit` in that padding and includes it in the region hash.
No new cache line is required.

The loan table stores the cell and the group epoch. It does not store payload
bytes. `loanPay` in the model is a ghost copy used by I2. Recovery does not
read it. `loanGroup` stands for the slot's group and the loan cell.

The normal path returns a block to the free list when the block word reaches
zero. A committed cell does not keep the block allocated. An under-referenced
cell or Armed row must therefore be impossible before that free can run.

Step 6 is the only absolute rewrite. It does not run while step 3 or step 5 sees
a live operation, including a live slot that is paused in the middle of an
operation. `SIGSTOP` leaves the slot alive. A paused slot that is not idle makes
the call return `kBusy`. A slot that dies after the sample does not by itself
change the block word. The CAS may still succeed if the word matches. If later
local recovery changes the named owners, the call returns `kBusy` and the next
call scans again.

The activity counter must not return to the sampled value during one recovery
window. `begin_activity` and `end_activity` each increment it. The model treats
a counter that saturates, or that wraps back to the sample, as hiding the later
operation. The C++ counter is 32 bits. One recovery window is assumed not to
wrap it.

`repair_pending` is the handoff from local reclaim to full recovery. Local
reclaim sets it before it forgets the dead slot, so a crash of the reclaimer
still leaves the flag or the `RECLAIMING` slot. Full recovery clears it only
after a complete repair. A caller that sees the flag set attempts full recovery
and reports that attempt. It does not clear the flag itself.

A paused process is live. The protocol waits for it to continue or die. It does
not steal that process's pending row, and it does not spin a normal endpoint on
a block claim.

## 8. Invariants and the verification plan

Safety:

- **I1.** A free block is not named by a queue cell, a loan, or a non-empty
  pending row. Local reclaim frees a block only when the owner that dropped the
  last named unit saw the word reach zero. An ambiguous count leaves the block
  allocated.
- **I2.** A block with a holder bit is not returned to the free list and is not
  loaned again. The loan table records the id before the bit is set.
- **I3.** Each unit in section 5 has one owner. A transfer is one atomic that
  drops one owner and adds the next, or a pending CAS that takes the row's unit.
- **I4.** A unit is dropped by the owner that holds it, once. A pending clear
  drops a unit only when its CAS wins. A failed or stale CAS drops nothing.
- **I5.** Death of a publisher, subscriber, reclaimer, or recoverer leaves either
  a named owner or `repair_pending`. The maintenance lock and the slot locks
  drop. The next caller can enter the state machine in section 6.
- **I8.** A pending CAS names the generation it observed. A reused row has a new
  generation. A stale operation does not clear it and does not drop its unit.
- **I9.** An at-least-once hold stays on the holder, the pending row, or the
  group queue until a member takes it or the documented dead-letter and
  non-durable discard rules drop it. Recovery may deliver it twice. It does not
  drop it because a count was ambiguous. `repair_pending` alone is not the
  hold. A consumer that takes a message and dies leaves the obligation until
  the message is requeued or still named by the cell or an armed row.
- **I10.** `recover()` returns `kOk` only when every required repair was
  installed, `repair_pending` is clear, admission is open, and the installed
  count matches the named owners. `kBusy` means the repair did not finish. A
  skipped block is not success.

Liveness, stated separately:

- **I6.** Each recovery request finishes: `repair_pending` is cleared, dead
  slots are reclaimed, admission is open, and an orphan block returns to the
  free list. The checked assumption is that, after the request, live slots
  finish the operation they already started and do not start a new operation
  or a new pause. Recoverer crashes stop. If that window does not hold,
  including under sustained load, `recover()` returns `kBusy` and a later call
  retries. I6 does not require full recovery to finish while live slots keep
  starting operations.
- **I7.** A paused process keeps its own slot, its own loans, and its own
  flushing row. It does not hold a mutex on a block. Other endpoints continue to
  publish, take, and release other blocks, and they continue to update the same
  block with ordinary atomics. Full recovery of the region waits for that
  process to become idle or die. That wait is `kBusy`, not a spin on the data
  path.

**Immediate completion.** These finish in the call that observes them, with no
later recovery required:

- A live endpoint drops a unit it owns, and the free-list push that follows a
  zero word.
- A pending CAS that wins. The unit drop that belongs to that clear is the
  next step. A crash between the clear and the drop leaves an extra unit.
  Local reclaim drops that one unit. It does not drop a second time.
- Reclaim of a dead slot whose leftover cells, holder bits, and pending rows are
  all named by section 5, and whose live dependencies finish within the reclaim
  wait.
- Full recovery, when the maintenance lock is acquired, every dead slot is
  reclaimed, every live slot stays idle across the scan, and every block install
  succeeds.

**Eventual completion.** These do not finish in the current call. They finish
after the stated condition:

- An ambiguous count. The block stays allocated. Completion waits until faults
  stop and a full-recovery window holds.
- A live operation that makes full recovery return `kBusy`. Completion waits
  until that operation ends and a later `recover()` or `collect_garbage()`
  obtains the window.
- A paused live flusher. That row moves when the process continues or dies.
  Unrelated blocks do not wait for it.
- A reclaim whose wait expires. The slot stays `RECLAIMING`. The next pass
  continues.
- A recoverer that dies mid-repair. Completion waits for the next caller to take
  the maintenance lock and scan again.
- Sustained load that never leaves an idle window. Reclaim of ambiguous blocks
  waits until the load pauses. Normal publish and take continue. The design does
  not promise that full recovery completes while every live slot stays busy.

**Verification plan, after the design is confirmed.** Keep the current tests and
their assertions. Do not delete a case, weaken an exact count, or merge the
before-recovery observation into the after-recovery observation.

- The 17 pending concurrency cases, including `pending_recount_vs_resume_aba`,
  `pending_account_vs_flush`, `pending_shared_block_account_race`,
  `pending_exact_refcount`, and the separate snapshot at
  `pending.before_full_repair`.
- The pre-recovery snapshot stays a separate observation from the post-recovery
  snapshot. A case that today requires an exact count before full recovery keeps
  that requirement whenever local recovery can still prove the count. A case
  whose count is ambiguous before full recovery still requires that the block is
  not free and that the pending row still names it. After full recovery the
  count is exact, `inconsistencies` is 0, and the pool is complete.
- `pending_recount_vs_resume_aba` still pauses the old recount point if that
  point remains, or the equivalent full-recovery install, and still requires
  that a resume cannot free a block an armed row names.
- Chaos replays, including `chaos_test 2 pubs poll none 12345`,
  `chaos_test 2 pubs wait gc 12345`, `chaos_test 3 all poll gc 20261214`, and
  `chaos_test 3 all wait gc 20261214`, still require `free_after == kBlockCount`
  after recovery.
- Durable and non-durable delivery tests, layout rejection, and the existing
  fault points stay. Fault-point names may move with the new steps. A test that
  stops at a removed online recount gets a stop at the new step that replaced
  it, and the same safety assertion.
- New checks for this design: a `SIGSTOP` holder of a block does not stall an
  unrelated endpoint's publish or take; a recoverer killed during full recovery
  leaves `repair_pending` set and a later `recover()` returns the pool; a
  skipped or failed block install does not return `kOk`.

This round does not run that plan. The implementation round does.

## 9. TLA+ modeling plan

Do not implement the model in this round. The model stays small. Write the
abstractions down before adding a variable.

**Abstractions.**

- One block, or two blocks when a case needs an unrelated block to show I7.
- Two endpoint slots, plus one recoverer slot. A third slot only if a case needs
  two groups and two holders.
- One pending row, then two rows when the case is one block shared by two
  groups.
- The block word is a holder set plus a small queue-unit count, not 56 bits.
- The pending word is phase, generation, group, and block. Generation has two
  values, enough to show a stale CAS.
- Activity is idle or busy, plus the block the operation names. The real
  counter is abstracted to "changed since the scan started".
- Liveness is alive, paused, or dead. Paused keeps the slot. Dead drops it.
- The maintenance lock is held or free. A dead recoverer frees it.
- No free-list ABA tag, no queue positions, no futex, no layout hash. A cell is
  empty, committed, or claimed.

**Actions.**

- Normal: add a queue unit, enqueue, convert a cell to a holder, release a
  holder, park a row, arm a row, start a flush, add a speculative unit, enqueue
  or roll back, clear a row.
- Crash and pause: kill or pause an endpoint between any two of its steps; kill
  the recoverer between any two recovery steps.
- Local recovery: reclaim a dead slot, release only a named owner, set
  `repair_pending` when the count is ambiguous.
- Full recovery: take the lock, refuse when a live slot is busy, scan, install,
  clear `repair_pending` only on a complete install.

**Properties.**

- Safety: I1, I2, I3, I4, I5, I8, I9, and I10, each as a state predicate or an
  action predicate.
- Liveness: I6 and I7, under the fairness assumption that a paused process
  eventually continues or dies, a dead recoverer's lock is eventually free, and
  a busy live slot eventually becomes idle or dies. State the assumption next
  to the property. Do not claim immediate completion for the eventual cases in
  section 8.

**Order of expansion.** First the pending transitions and one block. Then the
restored-refcount timeline, to show the recommended design does not need the
epoch. Then pause versus death. Then recoverer crash. Then two groups on one
block. Then local versus full recovery. Stop expanding when a new variable does
not change a property.

The model is a plan for the round after the design is confirmed. It is not part
of this commit.

## 10. Phased implementation and acceptance criteria

**Phase 1, this round.** This document. No change to the core algorithm, the
layout, the tests, or the public recovery description. The pull request stays
open and unmerged. Stop for design confirmation.

**Phase 2, after confirmation.** The TLA+ model in section 9. This round ran
that model and revised the install rule above. No production change. Stop for
review. Results, commands, and the properties the model does not cover are in
`docs/recovery-phase2-results.md`.

**Phase 3 constraints, not this round.** These stay open for the implementation
round. This correction does not expand the model to cover them.

1. Slot reuse while a dead holder is retained.
2. Recovery when the queue is full, slots are full, and no extra executor slot exists.
3. Unique return of a free block between Release and `RPush`.
4. `admit` atomic initialization, layout assertions, and protocol compatibility.
5. Real concurrency when several groups redeliver the same block.
6. Normal-path performance and the `seq_cst` fence cost.

**Phase 3, after the model.** Implement the recommended design.

- Remove the ref epoch from publish, take, loan, release, and recovery.
- Stop online absolute rewrites in `account_block` and `recount_block`.
- Make full recovery the only absolute rewrite, under the maintenance lock.
- Return a non-success status when any required block install fails, and clear
  `repair_pending` only after a complete repair.
- Keep the pending word, the generation, the activity word, and the OFD locks.
- Update the English and Chinese recovery docs, the changelog, and the
  amalgamated header in that same implementation round.
- Decide the layout version in that round, using the rule in section 4.

Acceptance for phase 3:

- The normal path has no per-block claim and no slot-lock query.
- The 17 pending cases pass, with exact counts wherever local recovery can
  prove them, and with the block kept off the free list wherever it cannot.
- Assertions before full recovery and after full recovery stay separate.
- The four chaos replays return the whole pool.
- `recover()` does not return `kOk` while `repair_pending` is set or a required
  install failed.
- A paused live endpoint does not stall an unrelated endpoint.
- A recoverer killed during repair is taken over by a later call.
- Durable at-least-once and non-durable delivery keep their current semantics.
- No test is deleted and no assertion is weakened to make the new path pass.

**Phase 4, later.** Repeated crash and takeover, recovery progress under
sustained load, a full pending table and minimum capacity, a long pause of a
live process, death during recovery, syscall cost, ARM64 beyond the CI jobs,
and layout compatibility beyond the protocol id. Phase 3 recorded throughput,
P50, P99, P99.9, and CPU against `d5bff62` and `26ca093` on one x86_64 VM.
That measurement is not a Phase 4 result, and it is not a claim of a
performance improvement.

The implementation does not start until this design is confirmed.
