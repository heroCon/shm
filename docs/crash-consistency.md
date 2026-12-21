# Crash consistency

The guarantee: if any process attached to a topic is killed at any instruction of the
data path, the remaining processes can return the topic to a state where every block
is either free or legitimately referenced, and publishing and taking work again. The
data path stays lock-free; recovery runs on demand in whichever process calls it.

What is **not** guaranteed: the message being published or taken by the dead process
may be lost (delivery is at most once), and a reader of a group may lose the message it
was taking.

## Mechanisms

**Block state word.** Each block header has a 64-bit atomic. Bits 0–55 are a holder
bitmap, one bit per endpoint slot holding the block as a loan. Bits 56–63 count queue
entries that reference the block (a block sits in a given queue at most once).

**Loan tables.** Each slot lists the blocks it may hold a bit on. An id is recorded
before the bit is set and forgotten after it is cleared, so the table is a superset of
the slot's bits and reclaiming a slot touches only its own entries. A block returns to the free list when the word
reaches zero. `take()` turns a queue reference into the taker's holder bit with one
`fetch_add`, so a crash leaves exactly one of the two. Holder bits name their owner,
which is what lets a dead slot's loans be released precisely; a plain reference count
cannot tell whose references remain.

**Liveness.** Each endpoint holds an OFD lock on its slot byte. The kernel drops it at
process death, so locking the byte proves the owner is gone (see
[lifecycle](lifecycle.md)).

**Group membership.** Each group has a member bitmap. Joining and leaving are a single
`fetch_or` / `fetch_and`, so a member killed at any point leaves the bitmap either with
or without its bit, never half updated; reclamation clears the bit and `recover()`
clears bits of dead slots. (0.3 used a member flag plus a counter; a crash between the
two left the counter permanently wrong.) The bitmap shares a word with a tag of the group's
epoch and a `closing` flag. The incarnation number itself is a separate 64-bit counter
(`GroupInfo::epoch`). The last leaver clears its bit, advances the tag and sets
`closing` in one CAS. Before `closing` is cleared, that counter is caught up to the tag,
then the group's `open_pos` (the queue position where the next incarnation starts) is
raised and `closing` is cleared. A tag only 8 bits wide, which is what 55 subscriber
slots leave, does not alias after 256 leave/rejoin cycles; the default 16 subscriber
slots leave a 47-bit tag and are not that case. If the leaver dies in between, the next joiner,
reclaimer or `recover()` finishes the close, so a group is never left stuck closing and
a later member never inherits the dead incarnation's messages. A non-durable member
that is killed while discarding a stale cell is repaired like any other claimed cell.
A `kDropOldest` publisher killed while it holds an eviction mark on a group's head
leaves the cell committed (or claimed, once it claimed it) again: reclaiming its slot
restores the marks it owns, and `recover()` treats any mark as a dead publisher's.


**Activity word.** Each slot has a word `{counter:32, op:8, block:24}` that the owner
writes before and after every multi-step operation (loan, publish, take, release,
leaving a group, reclaim). A `take()` that finds the queue empty writes nothing. It doubles as a seqlock for `recover()`: if every live slot shows an idle op
with the same counter before and after a scan, the scan saw a quiescent snapshot.
Counters never restart across slot reuse.

**Ordered steps.** Publishers add the queue reference before enqueueing, and drop it
again if the enqueue fails. A publisher that discards the oldest entry under
`kDropOldest` releases the queue cell before dropping that entry's reference. Readers
claim a cell, convert its reference, then release the cell. Every intermediate state is
therefore either over-counted (fixed by recomputation) or visible in a queue cell (fixed
by cell repair); none hides a reference.

## Repair

`collect_garbage()` reclaims dead slots (see [lifecycle](lifecycle.md)) and repairs the
queue cells they left behind. It does not need a quiescent topic. It waits, bounded by
100 ms, until every live endpoint that was inside an operation has moved on, then:

- a cell that is still reserved but not committed becomes a tombstone (`holes_filled`);
- a cell that was claimed and not released is released (`cells_released`), and its queue
  reference is dropped unless a dead slot's holder bit shows the claimer already
  converted it;
- a dead publisher or requeuer whose last operation may have left a unit that
  never reached a queue is not recounted here. Local reclaim sets
  `repair_pending` and leaves the absolute count to full recovery;
- a dead member of an at-least-once group has each held block put back on the group
  queue before its holder bit is cleared. A cell that member claimed but did not
  convert is parked onto its holder bit before the cell is released
  (`repair.after_park`), so the message can be queued into the cell it was
  occupying. That is not a `dropped_newest`. A death after the park and before
  the release retries: the holder bit is already there.

If a wait times out the slot stays `RECLAIMING` and the next pass resumes it. Where a
dead owner may have leaked a block that this pass cannot attribute, it sets a shared
`repair_pending` flag before changing the slot from `RECLAIMING` to `FREE`. If the
reclaimer dies in that window, the next pass still sees the `RECLAIMING` slot and
finishes it; after the slot is `FREE`, the flag remains until the next
`collect_garbage()`, or the next `loan()` that finds the pool empty, runs `recover()`
and clears it. `collect_garbage()` takes
an optional `RecoveryReport`; `full_repair` says that fallback ran.

`recover()` is unchanged in shape:

1. takes the maintenance lock byte, then locks every slot byte it can; those slots are
   dead and are reclaimed. A durable at-least-once hold that does not fit in the group
   queue is parked in `Region::pending` (layout 12, one row per subscriber loan) and
   the slot is freed; the block word keeps a queue-unit for that entry, which step 3
   counts, so the block is not freed. The same block parked for two groups is two
   units. A non-durable group with no live member is closed first and the hold is
   discarded. If a reclamation still cannot finish because a live member's group queue
   has no room for an at-least-once hold, `recover()` returns `kBusy` here and does
   not rebuild block words, so that hold survives for a retry.

   Each pending row is one 64-bit word: block, delivery attempt, a 20-bit generation,
   phase and group. Layout 11 stored the cell and the group tag in two words, and a
   layout 11 region is rejected. Claiming, arming, flushing and clearing are each one
   CAS of that word, so the generation takes part in the transition a stale operation
   would have to match. An armed row owns exactly one queue-unit. The CAS from
   armed to flushing does not add a ref. Flushing does not mean the speculative
   unit has already been added. That add is a later step. The CAS that returns
   the word to empty drops exactly one unit. A failed CAS drops nothing and does
   not bump the redelivery count. A second consumer of the same flushing row,
   including one that runs while the original flusher is paused with `SIGSTOP`
   and still holds its slot lock, does not drop that unit again.

   No requeue runs without an executor. `take` journals `kOpRequeue` on its own slot.
   `collect_garbage` borrows a free subscriber slot and, when none can be locked,
   does not modify a pending row. The next `take` on that group journals on its own
   slot and flushes once a queue cell is free; a later `collect_garbage` or
   `recover` continues once it can lock a free subscriber slot. Full recovery
   does not flush before it installs. After a successful install it may flush
   on a free subscriber slot it already locks. With no such slot the Armed rows
   stay, and the next `take` flushes them. A live journal does not authorize an
   absolute rewrite: the normal path changes a block word only by a relative
   `fetch_add` or `fetch_sub`. `activate()` does not bump the activity
   counter: it stores the same counter with the operation bits cleared, and the
   word changes only when the previous owner left a non-idle operation. An idle
   reused slot holds no speculative unit. A new owner is visible when it begins
   an operation, which increments the counter. A clear compares the word
   the caller observed. A freshly loaded word is not authorization: if the
   generation, group or phase changed, the caller returns without a CAS.

   The block word has no generation and no ref epoch. The last 8 bytes of the
   64-byte header stay reserved, so layout 12's region size does not change.
   `kProtocolId` is mixed into `config_hash()`, so a region written by the
   previous ref-epoch protocol, or by the earlier open/closed `admit`
   encoding, is refused. `admit` bit 0 is the closed flag. Bits 1–31 are the
   maintenance generation. An open word is never zero. Closing keeps the
   generation. Reopening publishes the next generation.

   While `admit` is closed, a new loan, publish, take, or requeue waits. A
   flush that can change a reference publishes activity, executes a `seq_cst`
   fence, and reloads `admit`. If that reload is closed, the flush ends the
   activity and returns without mutating the row. Flush does not call
   `recover()`. A release of a loan the slot already holds is not a new
   admission, and it still publishes activity. Local recovery may drop only a
   locked dead slot's proved references. Full recovery is the only absolute
   rewrite.

   One Topic runs one full recovery. In process, every `recover_locked` holds
   the Topic mutex. Across processes, the maintenance lock is the exclusion.
   A closed window with a live recoverer is waited out. A closed window whose
   recoverer died is finished by the next recoverer. Full recovery does not
   need a free execution slot. A leftover closed window stays closed when a
   later recoverer finds a live slot busy.

   A new operation loads `admit`, publishes its activity word, executes a
   `seq_cst` fence, and loads `admit` again. One acquire load is not that
   handshake. The caller that observes the block word reach zero samples
   `admit` after that transition. It may push only while that same open word
   is still current. A closed window, or a later generation after recovery
   reopened admission, transfers the return to recovery. The old caller sets
   `repair_pending` and does not push, even if the block has already been
   reused. A crash after the zero observation and before the push leaves the
   same orphan. Full recovery rechecks that every live slot is idle, then
   pushes that orphan. `recover()` returns `kOk` only when every zero word is
   on the free list, every free block has a zero word, and every free block
   has no named owner.

   A reclaim that finds a Published or Armed row for the same group, block and
   cell finishes that row before it tries a direct redelivery. The cell is the
   record identity, so another group's row is left alone. The call that creates
   the Published row adds one queue unit and then arms. A later reclaim that
   finds the row still Published does not add a unit, does not arm, and does
   not drop the holder. The holder is the protection. `repair_pending` is not.
   `flush_pending` does not move a Published row. An Armed row is already
   proved, so the holder may be cleared.

   A crash after the winning clear and before the drop leaves an extra unit. The row
   is already empty, the ring cell still holds the message, and full recovery
   folds the extra unit. A crash during the claim leaves one published
   word (group, cell and generation together); the next reclaim keeps the
   holder and asks for full recovery. A crash of `collect_garbage` between rows
   leaves `kOpRequeue` on the borrowed free slot until the next `activate`
   stores an idle word.
2. reads the activity words of the live slots, scans the free list, every block word and
   every queue, then reads the activity words again; any non-idle or changed word
   returns `kBusy`;
3. closes `admit` with `seq_cst`, rechecks each activity word, then compares
   only the sampled holder bits and queue refs of one block word and installs
   the scanned count with one CAS. The CAS does not read activity, the journal,
   liveness, pending rows, or `admit`. A slot may die after the last check.
   Death does not change the block word. If local recovery changes the word,
   the CAS fails and `recover()` returns `kBusy`. If local recovery parks a row
   without changing the word, the CAS can succeed; the owner rescan then sees
   the mismatch, `repair_pending` stays set, and the call returns `kBusy`.
   Holder bits stay until a Published row is Armed. A zero word that is not
   already free is pushed (`orphans_freed`). Member bits of dead slots are
   cleared (`members_cleared`). `recover()` returns `kOk` only when the
   installed counts match the named owners and no row is still Published or
   Flushing;
4. fills cells a dead producer reserved but never committed with a tombstone that
   readers skip (`holes_filled`), and releases cells a dead consumer claimed but never
   released (`cells_released`);
5. clears pin masks left by dead publishers (`pins_cleared`).

Admission stays closed through the install and the orphan sweep. A new
operation that sees `admit` closed waits, and if the recoverer died it
finishes the window. A held release still publishes activity. If that release
brings a word to zero, it pushes only while the open `admit` word it sampled
is still current. Otherwise it leaves the orphan and sets `repair_pending`.
Recovery rechecks that every live slot is idle immediately before it pushes
orphans, and returns `kOk` only when every zero word is free, every free
block has a zero word, and no free block is still named by a queue cell, a
holder, or a pending row.

## Fault matrix

`tests/crash_matrix_test.cpp` is built with `SHM_PUBSUB_FAULT_INJECTION`, which turns
each `SHM_PUBSUB_FAULT_POINT(name)` into a check that sends `SIGKILL` to the process on
the N-th hit named by `SHM_PUBSUB_CRASH_AT=name:N`. In normal builds the macro expands
to nothing.

The victim process runs a publisher, a never-reading `kDropOldest` subscriber, a reader
and a group member, then repeatedly forks a subscriber, kills it and collects it. The
test process keeps a private subscriber and a group-1 member alive throughout. For each
point and hit count 1, 2, 3 and 5 it kills the victim, recovers, and requires all
64 blocks free, 8 publish/take rounds succeeding for both survivors, and zero
inconsistencies. A second pass per point uses only `collect_garbage()` and requires a
later `recover()` to find nothing left to repair.

| Fault point | State left by the crash | Repaired by | Hits passed |
|---|---|---|---|
| `loan.after_pop` | Block popped from the free list, word still 0 | orphan sweep | 1 2 3 5 + gc |
| `loan.after_claim` | Block held by the dead publisher's bit | slot reclaim | 1 2 3 5 + gc |
| `publish.after_ref` | Extra queue reference, no queue entry; stale pin mask | recompute | 1 2 3 5 + gc |
| `queue.after_reserve` | Reserved, uncommitted cell (hole) blocking the queue | tombstone fill, recompute | 1 2 3 5 + gc |
| `publish.after_enqueue` | Message in some queues, not yet in others | slot reclaim | 1 2 3 5 + gc |
| `publish.before_release` | Publisher bit still set after fan-out | slot reclaim | 1 2 3 5 + gc |
| `drop_oldest.after_claim` | Oldest cell claimed by the publisher, not released | recompute | 1 2 3 5 + gc |
| `drop_oldest.after_release_cell` | Cell released, its reference not yet dropped | recompute | 1 2 3 5 + gc |
| `take.after_claim` | Cell claimed, reference not converted | queue drain or cell release | 1 2 3 5 + gc |
| `take.after_convert` | Holder bit set, cell not released | slot reclaim, cell release | 1 2 3 5 + gc |
| `release.before_push` | Word reached zero, block not yet on the free list | orphan sweep | 1 2 3 5 + gc |
| `reclaim.after_pin_wait` | A reclaimer died mid-reclaim | next reclaim (idempotent) | 1 2 3 5 + gc |
| `reclaim.after_mark` | Queue cell marked released, reference not dropped | recompute | 1 2 3 5 + gc |
| `reclaim.after_resolve` | A reclaimer died after resolving other queues | next reclaim | 1 2 3 5 + gc |
| `reclaim.before_free` | `repair_pending` set, slot still `RECLAIMING` | next reclaim and recover | 1 2 3 5 + gc |
| `reclaim.after_free` | Slot `FREE`, `repair_pending` already set | recover | 1 2 3 5 + gc |
| `endpoint.after_construct` | Slot activated, constructor not finished | slot reclaim | 1 2 3 5 + gc |
| `endpoint.before_destroy` | Destructor entered, slot not yet reclaimed | slot reclaim | 1 2 3 5 + gc |
| `subscribe.after_join` | Joined a group, subscribed flag not yet stored | slot reclaim | 1 2 3 5 + gc |
| `unsubscribe.before_leave` | Unsubscribed flag stored, membership bit still set | slot reclaim | 1 2 3 5 + gc |
| `repair.before_tombstone` | A hole was observed, the tombstone not yet stored | next local repair | 1 2 3 5 + gc |
| `repair.after_park` | An at-least-once claim is parked on the dead member, the cell not yet released | next reclaim releases the cell and keeps the reference | 1 2 3 5 + gc |
| `repair.before_cell_release` | A claimed cell was observed, not yet released | next local repair | 1 2 3 5 + gc |
| `redeliver.after_enqueue` | A redelivered reference is queued, the holder bit remains | next reclaim (duplicates, then converges) | 1 2 3 5 + gc |
| `redeliver.after_convert` | Same window, immediately before the holder bit is dropped | next reclaim | 1 2 3 5 + gc |
| `recount.before_cas` | A dead publisher or requeuer was reclaimed, the absolute count was left to full recovery, and the slot is not free yet | next reclaim and `recover()` | 1 2 3 5 + gc |
| `group.drain_after_release` | A drained cell was released, its reference not dropped | recompute | 1 2 3 5 + gc |
| `group.before_reconcile` | The group is closing and the incarnation counter has not caught up to the new tag | the next `finish_close` | 1 2 3 5 + gc |
| `group.after_recheck` | Cell reserved after the incarnation recheck, not yet committed | tombstone fill, recompute | 1 2 3 5 + gc |
| `group.before_sole_close` | A non-durable group has no live member and has not yet closed | the next reclaim closes it, then discards the backlog and a parked hold | 1 2 3 5 + gc |

The generic victim cannot reach two more crash points, so dedicated cases in the same
test cover them:

| Fault point | State left by the crash | Repaired by | Test |
|---|---|---|---|
| `take.duplicate_marked` | A redelivered copy of a block the taker holds is claimed and the block named, the queue reference not yet dropped | slot reclaim keeps the named block off the free list; full recovery installs the count | `duplicate_drop_crash` |
| `take.duplicate_dropped` | The copy's queue reference is dropped, the cell not yet released | slot reclaim keeps the named block off the free list; full recovery installs the count | `duplicate_drop_crash` |

`duplicate_drop_vs_reclaim` stops a live taker at `take.duplicate_dropped` instead of
killing it, and uses the hook-only point `repair.waiting_for_writers` to resume it while
a reclaimer waits for its take to end. `group_epoch_test` kills at the incarnation
points the generic victim does not reach: `queue.before_reserve`, `group.after_close`,
`group.before_reopen`, `drop_oldest.before_claim`, `drop_oldest.after_confirm`,
`take.stale_marked` and `take.stale_released`. `delivery_regression_test` walks
the park path and hooks `group.before_reconcile`; it does not send `SIGKILL`.
`crash_matrix_test` kills at `repair.after_park` and `group.before_reconcile`.
`takeover_test` kills a reclaimer while a durable hold is moving into the pending
table (`pending.after_publish`, `pending.after_account`) and after that hold is
queued again (`pending.after_enqueue`), and while a non-durable close is in
progress (`group.after_close`, `group.before_reconcile`). It also stops a
reclaimer at `group.before_sole_close` so a member can join in that window.
`pending_concurrency_test` stops a live flusher with the fault hook and `SIGSTOP`
at `pending.after_enqueue`, `pending.before_enqueue`, `pending.after_flush_return`,
`pending.after_enqueue_rollback`, `pending.after_cell_clear` and `pending.resume_enter`,
stops local reclaim at `pending.before_full_repair` so an unconfirmed
Published row is still Published and still held. A published-row retry
does not add a second unit. It also kills a claim at `pending.after_reserve`,
`pending.after_publish` and `pending.after_account`. It also checks that
`collect_garbage` with no free subscriber slot does not start a flush, that
two groups sharing one block keep separate rows, that two armed rows on one
block are two queue references, and that a stale clear does not match a row
reused for the same block or for another group. `pending_recount_vs_resume_aba`
leaves a dead flusher's speculative unit and a Flushing row, lets a later
executor run, and checks the target block, group, pending generation, phase,
holder, reference count, and the child's normal exit before `recover()`. After a
successful `recover()`, the refcount matches the named owners.
`recovery_window_test` stops flush, release, and recovery at named points and
checks the closed window, the return right, and takeover. Those
names are hook and `SHM_PUBSUB_CRASH_AT` points; they are not in the generic matrix,
whose victim has no durable group left to park into.

"gc" is the `collect_garbage()`-only pass. Run `build/crash_matrix_test` to print the counters
behind each row. `local_repair_test` kills an endpoint while other endpoints keep
running and checks that `collect_garbage()` alone unblocks the readers. It also
interrupts a collector on both sides of the transition to `FREE`. Even with zero
slots left to reclaim, the next collection must return the orphan and a second
pass must require no full repair. A separate test exhausts a one-block large
pool and checks that a new loan recovers an orphan but respects a live loan. Two more
check that a loan still recovers a leak right after a queue-pressure heal, and that two
threads which find the pool empty while one of them is healing both get a block.

`chaos_test` restarts publishers under busy-polling readers with no supervisor,
and under blocking readers with `collect_garbage()`. The two `chaos_mixed_*`
CTest cases also restart readers. Each mixed run checks progress and restart
coverage for both publishers, both private readers and the group reader.
Separately, `crash_leak_test` simulates the exit of a writer holding two loans, a
reader holding a loan, and a reader holding a loan with a backlog, 40 times each, and
checks that `collect_garbage()` returns the pool to full after every kill.

### Repeating a mixed run

Run these commands from the repository root after configuring a test build.
The short cases run in CI. The optional soak target runs both modes for
600 seconds each by default.

```sh
ctest --test-dir build -R '^chaos_mixed_' --output-on-failure
cmake --build build --target chaos_soak
build/chaos_test 120 all poll gc 20261214
build/chaos_test 120 all wait gc 20261214
```

Set `SHM_PUBSUB_SOAK_SECONDS` and `SHM_PUBSUB_SOAK_SEED` at CMake configure
time to change the soak duration and seed. Each run prints the command
arguments before starting workers. Save that line, the commit SHA and the
per-role counters on failure. The seed reproduces the sequence of role choices,
requested delays and per-worker random inputs. OS scheduling and the number
of restarts within a time limit may vary.

## Remaining windows

These are known and deliberate; none silently loses capacity.

- **No quiescent window.** `recover()` needs a moment where every live endpoint is
  between operations. A process stopped (`SIGSTOP`, debugger) inside an operation, or
  sustained traffic, makes it return `kBusy`; slot reclamation still works. In 0.3 an
  idle reader that busy-polled `take()` also blocked it, because every empty poll wrote
  the activity word; measured success with such a reader was 0% even without traffic.
  Since 0.4 empty polls write nothing (measured: 100% idle, 99.6% at 1k msg/s, 81% at
  50k msg/s on a 4-vCPU VM).
  A hole left by a dead producer stops readers of that queue only until
  `collect_garbage()` runs. With `Options::self_heal` (the default) a reader that finds
  a non-empty queue whose head is not ready, or a publisher that finds a full queue,
  runs it itself, at most once per `self_heal_interval` (default 10 ms) and only if no
  other thread in the process is already collecting. A `loan()` that finds the pool
  empty has its own `self_heal_interval` budget, so those light heals cannot use it up.
  It waits for a heal already running in another thread of the process, runs
  `collect_garbage()` and `recover()`, and retries `recover()` up to three times while
  it returns `kBusy`. It reports `kPoolExhausted` only when no block is free after that,
  or when a pool heal already ran within the interval and freed nothing it could take.
- **Free-list structure.** A crash cannot corrupt the free list: pop and push each
  commit with a single CAS, and the crash points around them are covered above. If the
  list is found structurally damaged anyway (for example by a stray write into shared
  memory), `recover()` reports `kCorrupted` and does not try to rebuild it; recreate the
  region.
- **Lost wake-ups.** A publisher killed after enqueueing but before waking a reader
  delays that reader until the next publish, `stop()`, or its timeout.
- **Paused flusher.** A pending row whose flusher is stopped (`SIGSTOP`) but still
  alive, and has not yet published the ring cell, stays with that flusher. The message
  is not dropped and is not queued a second time. It moves when the process continues
  or dies; death is the case slot reclaim and `recover()` already repair. A requeue
  that cannot lock a free subscriber slot is left armed until the next `take` or a
  later collection can.
- **Block word has no generation.** The last 8 bytes of the 64-byte header stay
  reserved. A stale install CAS matches again if the holder bits and queue refs
  return to the sampled word. Full recovery refuses `kOk` unless the later
  owner rescan still matches.
- **Generation wrap.** A pending row's generation is 20 bits. It wraps after
  1,048,576 claims of that same row. A stale CAS matches again only when the old
  operation still holds the previous word and the block, delivery attempt and
  phase also match. That is the stall and reuse bound. The layout is not bumped
  for it. It is the same class of bound as the 32-bit activity counter.
- **Lost messages.** Private subscribers and at-most-once groups do not get the message
  a dead endpoint was publishing or taking. An at-least-once group puts a message a
  dead member had claimed or was holding back on the group queue; a crash in the middle
  of that step can deliver it twice, which that policy allows. Past `max_deliveries`
  the message is counted in `dead_lettered` and dropped.
- **Counter wrap.** The free-list ABA tag and activity counters are 32 bits. A false
  match needs exactly 2^32 operations on one slot during a single `recover()` scan.
- **Creator death before `READY`.** Attachers time out; see [lifecycle](lifecycle.md).
