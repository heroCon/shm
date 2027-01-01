# Changelog

## 0.4.0 - Unreleased

This release changes the shared-memory layout to layout 12. It is incompatible
with layout 11 and earlier: there is no in-place upgrade. Stop publishing, drain
what you need, stop every process, then call `Topic<>::destroy(name)` or choose a
new name, and start the new processes. Destroying the region discards unread
messages, including durable backlogs and parked holds. Rollback follows the same
steps. Update the C library, the Python package and every C++ program together.

Layout 12 has two incompatible parking protocols, protocol 1 and protocol 2 (this
release). Protocol 1 was used by earlier 0.4 development builds. Both report layout
version 12, but they cannot share a region and there is no in-place upgrade between
them. Upgrading or rolling back between them also requires stopping every process
and destroying or renaming the region. `config_hash` includes the protocol number,
so the attach is rejected. Because the layout version is the same, the error is
`shared-memory layout or configuration mismatch` and does not name a version. If you
see it with a matching `Config`, check that every process uses the same build.

Earlier 0.4 development builds used layout 11 and are rejected at attach; layout
10 and 9 regions are rejected as before. The historical warning about mixing old
and new layout 11 development builds is no longer a mixed-version concern: stop
every process and rebuild the region when moving to layout 12.

### Added

- `shm_pubsub_last_error()` in the C API: a thread-local string with the last
  `shm_pubsub_topic_open()` error text on the calling thread. It is `""` (never
  NULL) after success or before any call; on failure it is the fixed text or the
  caught exception's `what()`, matching the C++ exception text. The pointer stays
  valid until the next `shm_pubsub_topic_open()` on that thread or until the
  thread exits. Python `Error` messages now include this detail.

### Changed

- The pending-redelivery table uses three parallel arrays totaling 20 bytes per
  row (`state[8R]`, `ticket[8R]`, `cell[4R]`), with a generation, phase, owner
  and group packed into `state`, and the group and queue position packed into
  `ticket`. Layout 12 is protocol 2: a parked row owns a queue-unit, and a flush
  transfers that unit onto the queue cell through `try_enqueue_decide()` instead
  of adding a temporary reference. The row is marked `Committed` while the cell
  is reserved; a stale executor's ticket or commit CAS fails, and
  `help_finish()` clears a `Committed` row once its cell is no longer a hole. A
  crashed park is rolled back or armed by `resume_parks()` on the next
  reclamation. `config_hash` includes the protocol number; the default hash is
  `0xe5780eceb83caf9a`. Earlier 0.4 development builds used protocol 1
  (`0x681271e817d4ee35`) and are rejected at attach.
- Reclaiming a slot or running `recover()` now wakes readers and blocked
  publishers unconditionally on every return path, so a crash between a repair
  and its wake-up no longer strands waiters. `resolve_queues()` and `repair()`
  propagate persistent damage (`kCorrupted`) and do not overwrite evidence.
- A layout version mismatch names both versions
  (`shared-memory layout version mismatch: region 11, this build 12`), including
  when the region size differs.
- `wake_after_recovery()` (called on every return path of `recover()` and
  `collect_garbage()`) now issues a single `seq_cst` fence at entry followed by
  relaxed wake-word checks across all group queues, group space words, and active
  private queues, reducing the per-call fence count from one per wake word to 1.
  Standalone `wake_space()` retains its own `seq_cst` fence; waiter registration,
  condition re-check, `generation`, futex, lifecycle, layout, protocol, and
  `config_hash` are unchanged. Formal performance acceptance is pending
  calibrated bare-metal runs (shared-VM diagnostic runs were marked `INVALID`
  due to A/A noise > 2%).

### Fixed

- `recover()` returned `kOk` and dropped the pending repair request when a live endpoint
  changed a block word or queue cell between its scan and its repair, so the block stayed
  lost. It now scans again, at most three times, and otherwise returns `kBusy` and leaves
  the request for the next `collect_garbage()`. A queue whose positions cannot be read,
  or a free block that is still referenced, is reported as `kCorrupted`, not `kOk`.
- A repair request made while another process was inside `recover()` was cleared when that
  older call finished. `repair_pending` now counts requests, and `recover()` clears it
  only if no request arrived after its scan began.
- `recover()` treated a stopped process that was moving a parked hold back to its group
  queue as idle, and dropped or duplicated the reference it was moving. It now returns
  `kBusy` until that process continues or dies. If it dies, `collect_garbage()` alone
  returns the reference; before, only an explicit `recover()` did.
- A durable at-least-once group whose only consumer died holding a message, with the
  group queue already full, could not be taken over: reclaiming the slot gave up
  before leaving the group, `recover()` returned `kBusy` so the holder bit stayed,
  and the replacement was told the endpoint table was full. The hold now moves to a
  region pending table (layout 12, protocol 2, one row per subscriber loan) and
  the slot is freed. A later take or `collect_garbage()` queues it once a cell is free. The same
  block held by two groups is two rows; looking the row up by block id alone dropped
  the second group's copy. A crash while the hold is moving is finished by the next
  reclaimer. Layout 10 and 9 regions are rejected.
- `repair()` now rejects a `Committed` row whose ticket names a position at or
  past the group queue's `enqueue_pos`, and `resolve_queues()`/`repair()` report a
  mismatched ticket group or an out-of-range cell as persistent damage instead of
  counting or overwriting it. For a `Committed` row, `help_finish()` (also used by
  `discard_pending()`), `has_flushable()` and `repair()` require a valid block id
  and a ticket position below `enqueue_pos`. A damaged row is left in place for
  `repair()` to report as `kCorrupted` rather than being retired.
- An `Armed` or `Flushing` pending row whose cell is `kNoEntry` or names a block
  id out of range is now treated as persistent damage, like a damaged `Committed`
  row. `flush_row()` (also reached from `take()` and `collect_garbage()`),
  `has_flushable()` and `discard_pending()` (also used when a non-durable group is
  closed) leave such a row unchanged instead of clearing it and requesting a
  repair, and do not open the flush journal for it. `repair()` reports it as
  `kCorrupted`, so `recover()` keeps returning `kCorrupted` while the row exists.
  The row keeps occupying its pending entry, and the queue-unit it may own is not
  reclaimed; rebuild the region to clear it. A damaged row does not stop other
  healthy rows from being flushed or discarded. While such a row exists,
  `recover()` repairs nothing else, so leaks from other crashes can accumulate
  until the region is rebuilt. `resume_parks()` still clears a damaged
  `Published` row: if `recover()` finds it, that call reports `kCorrupted`; if
  `collect_garbage()` finds it, the row is cleared without reporting
  `kCorrupted`. Later calls have no row left to report.
- `recover()` and `collect_garbage()` wake readers and blocked publishers on
  every return path. `collect_garbage()` previously woke them when it reclaimed a
  slot or ran a full repair; it now also wakes when it runs no full repair, so a
  recovery that filled queue holes and died before its wake-up no longer leaves
  readers and blocked publishers asleep. With no waiters a wake is a `seq_cst`
  fence and a relaxed load, with no system call.
- A non-durable group is closed, and its epoch advanced, when the reclaimer confirms
  every member is dead, before the dead slot is freed. The backlog and a hold that
  was waiting to be requeued are then discarded (`GroupInfo::discarded`). A member
  that joins in that window keeps its bit. A durable group still redelivers.

- A group whose subscriber slots leave only 8 bits of epoch tag (55 subscribers)
  treated 256 leave/rejoin cycles as the original incarnation, so a publish that
  had already sampled that incarnation was delivered to the new one. The
  incarnation number is now a 64-bit counter (layout 9); the membership word keeps
  the low bits as a tag and the counter is caught up before the group reopens.
  A helper that passed the close and resumes after later leave/rejoin cycles
  does not advance that counter: the tag can wrap back to the same bits, and
  moving it then makes every publish withdraw. The default 16-subscriber
  configuration was not affected. Layout 8 regions are rejected.
- Creating a subscriber on a topic that still mapped a region, after another
  topic had unlinked that name and a new region had been created with it,
  locked the new region. The old mapping then reported the slot `live=0` and
  `collect_garbage()` reclaimed it. The endpoint now checks `st_dev`/`st_ino`
  and, when the name was replaced, locks the object the topic already mapped.
  The descriptor opened for that object is close-on-exec, so a later `exec`
  does not keep the slot lock.
- A non-durable group's last member could hand its loan to the next incarnation,
  either by `requeue()` after `unsubscribe()` or by dying so that
  `collect_garbage()` redelivered it. The loan did not remember which
  incarnation took it. Each loan now stores that epoch; an old
  non-durable loan is discarded and counted, and a durable loan is still
  delivered. The stored value is the 64-bit incarnation counter.
- Resolving a claimed cell treated any dead holder of the block as proof that
  this claim had been converted. A sibling group holding the same block made
  the other group's copy disappear: the cell was released, the queue reference
  was left for `recover()` to drop, and that group never saw the message.
  Only a dead member of the same group counts as that claim's conversion.
- Reclaiming a claimed at-least-once cell tried to queue a second copy before
  releasing the cell. On a full queue that copy became `dropped_newest` and
  the original reference was then dropped, so both `collect_garbage()` and
  `recover()` lost the message. The reference is parked on the dead member
  first, the cell is released, and the message is queued into the freed cell.
  A full ring is not counted as `dropped_newest`.
- `recover()` dropped a message a dead at-least-once member was still holding when
  the group queue was full: the full repair keeps only live slots' holder bits, so
  the block was freed and the message never came back (`dropped_newest` stayed 0).
  `recover()` now returns `kBusy` and leaves the hold until a later call has room,
  including when `collect_garbage()` runs that repair because a reclamation may
  have leaked a block.
- `single_include/shm_pubsub.hpp` and `shm_pubsub/io_uring.hpp` failed to compile with
  UAPI headers older than Linux 6.7, such as Ubuntu 22.04's, which lack
  `IORING_OP_FUTEX_WAIT`, `FUTEX2_SIZE_U32` and the SQE's `futex_flags` and `addr3`.
  `SHM_PUBSUB_HAS_IO_URING_FUTEX` now detects them; without them `prepare_futex_wait` is
  compiled out and `<linux/io_uring.h>` is not included, so a later `<sys/mount.h>` still
  compiles with glibc 2.35. Define the macro to 0 to opt out on newer systems.
- Group membership could drift permanently when a member was killed between the two
  steps of joining or leaving (measured: in 1500 kill rounds the count ended wrong in
  730), silently misrouting publishes to a memberless group or skipping a group with a
  live member. Membership is now a per-group bitmap updated in one atomic step, and
  `recover()` clears bits of dead slots.
- Endpoint constructors threw "endpoint slot limit reached" while another process ran
  `recover()` (13.8% of constructions with `recover()` in a tight loop). They now wait
  for the maintenance lock and rescan.
- An idle reader busy-polling `take()` kept `recover()` from ever succeeding, because
  each empty poll wrote the activity journal. Empty polls now write nothing.
- A group's overflow policy was whatever the most recently created member asked for.
- A publish that raced with the last member leaving a group could land after the leave
  drained the queue, so the next member received stale messages from the earlier
  incarnation (20 of 20 rounds under a forced interleaving, for durable and
  non-durable groups). Groups now carry an epoch: a publisher rechecks the
  incarnation after reserving its cell and withdraws the message if it changed, and a
  non-durable member skips cells queued before it joined. `GroupInfo` gains `epoch`
  and `discarded`. A `kDropOldest` publisher of an ended incarnation no longer evicts
  the next incarnation's messages, a withdrawal wakes waiting readers, and the last
  member leaving wakes blocked `kBlock` publishers, which then return
  `kNoSubscribers` instead of waiting out their timeout as `kTimedOut`. A withdrawn
  publish never evicts a durable group's backlog (the head is marked before the epoch
  is confirmed), a publisher that already sees its incarnation over leaves no tombstone
  taking queue capacity, and evicting a tombstone no longer counts as `dropped_oldest`.
  A close after a publisher's pre-check and before its recheck can still leave a
  tombstone that takes a cell until it reaches the head. A `kDropOldest` publish whose
  freed cell another publisher takes retries and, in the same incarnation, may evict a
  second message; after a close, a durable one returns `kQueueFull` instead.
- `Subscriber::take(ReadLoan*, n)` dereferenced a null array when `n > 0` and crashed
  the process; it now returns 0.
- With `self_heal`, `loan()` reported `kPoolExhausted` for a recoverable leak when a
  queue-pressure heal had run within `self_heal_interval`, when another thread was
  already healing, or when its one `recover()` attempt found an endpoint
  mid-operation. A pool heal now has its own rate limit, waits for a heal in progress
  and retries a busy `recover()`.
- Python `Publisher.publish()` and `publish_loan()` raised `Error` for
  `NO_SUBSCRIBERS` and `PARTIAL`, which `PublishResult::ok()` counts as success. They
  now return the status and raise only for the others; `publish_loan()` consumes the
  loan either way.
- The C API and Python tests left their regions in `/dev/shm` after every run. They
  now remove them, through the new `shm_pubsub_destroy()` C function and
  `shm_pubsub.destroy()` Python function.
- `shmtop` showed the `leave` and `requeue` operations as `?` and printed `#16777215`
  for operations without a block. `Snapshot::groups[i]` is group `i + 1`, which was
  undocumented; `Snapshot::group(id)` now looks a group up by id.
- Documentation: the README claimed 13 crash points (there are 36, including the
  group-incarnation points), `lifecycle.md`
  gave layout version 5 and a `live=no` column `shmtop` never prints, and described
  when `collect_garbage()` runs `recover()` wrongly. The fault matrix now lists the
  two duplicate-drop crash points.

### Changed

- A group's policy is fixed by its first member; a member with different options is
  rejected with `std::invalid_argument`.
- When the last member leaves a group (or is reclaimed), the group's backlog is
  discarded unless the group is durable.
- Up to 56 endpoints per topic (was 48) and no separate limit on publishers (was 24).
- Publishers announce their targets in a per-publisher pin mask instead of CASing a
  pin into each subscriber's lifecycle word; owner-written slot words moved to their
  own cache line. Throughput with busy-polling readers roughly doubled (see
  [benchmarks](docs/benchmark.md)).
- Reclaiming a slot clears holder bits through a per-slot loan table, so endpoint
  destruction no longer scans the whole pool.
- `GroupInfo` gains `member_mask`, `policy_set` and `overflow`; `RecoveryReport` gains
  `members_cleared`; `SlotInfo::pins` now reports a publisher's pin mask.

### Added

- `Config::kTimestamps` (default `true`) to skip the per-publish clock read.
- `collect_garbage()` repairs holes, claimed cells and in-flight blocks of dead
  endpoints without a quiescent topic, and falls back to `recover()` only when a leak
  cannot be attributed. `Options::self_heal` (default on) runs that collection from the
  data path, at most once per `self_heal_interval`.
- Work-queue groups: `durable` backlogs, `Delivery::kAtLeastOnce` with
  `ReadLoan::delivery_count()`, `requeue()` and `max_deliveries` / `dead_lettered`, and
  `Overflow::kBlock` with `publish(loan, timeout)`.
- Optional `Config::kLargeBlockCount` / `kLargeBlockSize`, a second free list.
  `loan()` picks the smallest class that fits.
- `TypedPublisher` / `TypedSubscriber`, `EventfdBridge` for epoll loops, and
  `prepare_futex_wait` for `IORING_OP_FUTEX_WAIT` (Linux 6.7+).
- A C API (`libshm_pubsub_c`) and a ctypes Python package with zero-copy loans.
- `scripts/amalgamate.py`, a Conan 2 recipe and a vcpkg overlay port.
- `spec/ShmPubsub.tla`, checked by TLC in CI.
- `Publisher::publish(WriteLoan*, n)`, `Subscriber::take(ReadLoan*, n)` and
  `Subscriber::drain(fn, max)`.
- `membership_test`, `slot_contention_test`, `control_path_benchmark`, and
  `--publishers`, `--batch`, `--no-timestamps`, `--idle` for `throughput_benchmark`.

### Migrating from 0.3

| 0.3 | 0.4 |
|---|---|
| Group members with different `overflow` | Use one policy per group; a conflicting member throws `std::invalid_argument` |
| Group backlog kept after the last member left | Discarded |
| `find_package(shm_pubsub 0.3)` | `find_package(shm_pubsub 0.4)` |
| Custom `Config` deriving from `DefaultConfig` | Unchanged; it inherits `kTimestamps = true` |

Stop every 0.3 process before starting 0.4 on the same name, then call
`Topic<>::destroy(name)` or use a new name; a 0.4 process refuses to attach to a region
from an earlier layout (through layout 8).

## 0.3.0 - Unreleased

This release breaks source and shared-memory compatibility with 0.2. See the migration
notes below. It also includes the changes merged after 0.2.0 and never released on
their own: zero-copy loans, futex-backed blocking receives, and OFD slot ownership
replacing the heartbeat and recycle threads (layout 4).

### Added

- `shm_pubsub::Topic<Config>` with compile-time capacities; the region header stores a
  hash of the `Config` and rejects mismatched attachments.
- Consumer groups (`SubscriberOptions::group`): each publish reaches every private
  subscriber and exactly one member of each group.
- Per-queue overflow policy, `Overflow::kDropNewest` or `kDropOldest`, and a
  compile-time pool budget that stalled subscribers cannot exhaust.
- Per-queue futex words: group publishes wake one member, private publishes wake only
  the owner. `WaitSet` waits on several subscribers or topics with `futex_waitv`.
- Block headers carry the publisher slot, a per-publisher sequence number and a
  `CLOCK_MONOTONIC` timestamp, exposed on `ReadLoan`.
- Crash consistency: holder bitmaps, per-slot activity words, `Topic::recover()` with a
  `RecoveryReport`, and a fault-injection crash matrix in CI
  ([docs](docs/crash-consistency.md)).
- `Topic::snapshot()`, `Topic::inspect()` and the `shmtop` tool.
- `Options::mode`; per-slot statistics (published, taken, drops, held loans).
- Installable CMake package (`find_package(shm_pubsub 0.3)`), CI on gcc/clang,
  sanitizers, arm64, clang-format, and two-process latency benchmarks.

### Changed

- Headers moved to `include/shm_pubsub/`; everything is in namespace `shm_pubsub`.
- Shared-memory layout 5.
- `take()` on an unsubscribed endpoint returns `kNotSubscribed` instead of delivering.
- The free-list header is attributed in `NOTICE`; `LICENSE` is plain MIT.

### Removed

- `ShmPubSub`, its `Role` enum, `DeliveryMode`, `WRONG_ROLE` and the Boolean wrappers.
- `delay_time.h`, and the runtime lock-free checks, which are now compile-time.

### Migrating from 0.2

| 0.2 | 0.3 |
|---|---|
| `#include "shm_pubsub.h"` | `#include "shm_pubsub/shm_pubsub.hpp"` |
| `ShmPubSub pub(ShmPubSub::PUBLISHER, o)` | `Topic<> topic(o); Topic<>::Publisher pub(topic);` |
| `ShmPubSub sub(ShmPubSub::SUBSCRIBER, o); sub.subscribe();` | `Topic<>::Subscriber sub(topic);` (subscribed on construction) |
| `publish_loan(std::move(w), BROADCAST)` | `publish(std::move(w))` |
| `publish_loan(std::move(w), COMPETING)` | create the readers with `SubscriberOptions{group = 1}`, then `publish(std::move(w))` |
| `publish_result(data, len)` | `publish_copy(data, len)` returning `PublishResult` |
| `receive_result(...)` / `receive_wait(...)` | `receive(buf, size)` / `wait_receive(buf, size, timeout)` returning `ReceiveResult` |
| `Status::OK`, `QUEUE_FULL`, ... | `Status::kOk`, `kQueueFull`, ...; `to_string(status)` |
| `ShmPubSub::destroy(name)` | `Topic<>::destroy(name)` |
| `get_valid_subscriber_count()` | `topic.subscriber_count()` |
| Fixed capacities, 4072-byte payload | `Config`; default payload `Topic<>::max_payload_size()` = 4032 bytes |
| `add_subdirectory` + `shm_pubsub::shm_pubsub` | unchanged, or `find_package(shm_pubsub 0.3)` |

Stop every 0.2 process before starting 0.3 on the same name, then call
`Topic<>::destroy(name)` or use a new name; a 0.3 process refuses to attach to a region created by
0.2. Readers that relied on receiving without `subscribe()` must stay subscribed. A
reader that read both its broadcast queue and the competing queue now needs two
subscribers: one private, one in a group.

## 0.2.0 - 2026-09-08

- Defined structured delivery and receive semantics.
- Added creator/attacher initialization, layout validation, explicit destruction, safe subscriber slot reclamation, and lock-free platform checks.
- Added multi-process tests, CI, examples, an exported CMake target, and SHM/UDS benchmarks.
- Added lifecycle, platform, benchmark, contribution, roadmap, license, and release documentation.
