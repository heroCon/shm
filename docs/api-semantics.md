# API semantics

Everything lives in namespace `shm_pubsub`. A `Topic<Config>` owns one mapping of a
named region; `Topic::Publisher` and `Topic::Subscriber` are endpoints created from it.
Each endpoint occupies one slot in the region for its lifetime.

## Configuration

`Config` supplies `kBlockCount`, `kBlockSize` (including a 64-byte block header),
`kQueueCapacity`, `kMaxPublishers`, `kMaxSubscribers`, `kMaxGroups`,
`kMaxLoansPerPublisher`, `kMaxLoansPerSubscriber`, `kTimestamps` (default `true`;
`false` skips the per-publish clock read and leaves `timestamp_ns()` at 0) and an
optional second pool `kLargeBlockCount` / `kLargeBlockSize` (default 0). `loan()` picks
the smallest class that fits. Ids at or above `kBlockCount` index the large class, and
`WriteLoan::capacity()` reports that block's payload. `max_payload_size()` is the
larger of the two classes. The pool budget below covers the small class only: the large
class returns `kPoolExhausted` when it runs out, unless `kLargeBlockCount` alone meets
the same budget. Derive from `DefaultConfig` and redeclare the members you change. Compile-time checks
enforce:

- `kQueueCapacity` is a power of two and smaller than `kBlockCount`;
- at most 56 endpoints (`kMaxPublishers + kMaxSubscribers`), and at most 255 queues
  (`kMaxSubscribers + kMaxGroups`);
- the **pool budget** `kBlockCount >= (kMaxSubscribers + kMaxGroups) * kQueueCapacity +
  kMaxSubscribers * kMaxLoansPerSubscriber + kMaxPublishers * kMaxLoansPerPublisher`.

Because every reference to a block is either a queue entry or a loan, and both are
bounded, the budget means the pool cannot run dry no matter how slowly subscribers read.
`kPoolExhausted` therefore indicates leaked blocks, which `loan()` tries to recover
before it reports the status.

The region header stores a hash of the configuration and the layout version (11). An
attach with a different `Config` or layout throws `std::runtime_error`.

## Publishing

| Call | Result |
|---|---|
| `loan(size, write)` | `kOk` and a block of `size` bytes (1..`max_payload_size()`); `kLoanLimit` when the endpoint already holds `kMaxLoansPerPublisher` loans; `kMessageTooLarge`; `kInvalidArgument` for size 0 or a non-empty `write`; `kPoolExhausted` only after leaks that `collect_garbage()` and `recover()` could not undo. |
| `write.resize(n)` | Shrinks or grows the payload within `capacity()`. |
| `publish(std::move(write))` | Consumes the loan whenever it belongs to this publisher, whatever the status. Returns a `PublishResult`. Waits up to `Options::block_timeout` (default 1 s) for room in a full `kBlock` group. |
| `publish(std::move(write), timeout)` | Same, with an explicit wait. `kTimedOut` if a `kBlock` group stayed full for the whole timeout. |
| `publish(writes, n)` | Publishes up to `kMaxLoansPerPublisher` loans in order with one pass over the subscriber table and at most one wake-up per queue. Counts in the result are summed over the messages. Returns `kInvalidArgument` and consumes nothing unless every loan belongs to this publisher. |
| `publish_copy(data, size)` | `loan` + `memcpy` + `publish`; returns `kNoSubscribers` without allocating when nobody is eligible. |

`PublishResult` has `targets` (subscribed private subscribers plus groups with at least
one member), `delivered`, `dropped_oldest` and `status`:

| Status | Meaning |
|---|---|
| `kOk` | Every target queued the message. |
| `kNoSubscribers` | No targets; the message was dropped on purpose. |
| `kPartial` | Some targets queued it; the others were full under `kDropNewest`. |
| `kQueueFull` | Every target was full under `kDropNewest`. |
| `kTimedOut` | A `kBlock` group stayed full until the timeout. The loan is consumed. |

`ok()` is true for `kOk`, `kNoSubscribers` and `kPartial`. Every block header records
the publisher slot, a per-publisher `sequence` that increments on every publish, and a
`CLOCK_MONOTONIC` timestamp. A reader that sees a gap in `sequence` for one publisher
missed messages, through a full queue, `kDropOldest`, or a group sibling taking them.

## Subscribing

`Subscriber(topic, SubscriberOptions{group, overflow, durable, delivery, max_deliveries})`:

- `group == 0` gives the subscriber a **private queue**; every publish is offered to it.
  `kBlock`, `durable`, `delivery` and `max_deliveries` are rejected on a private queue.
- `group` in `1..kMaxGroups` joins a **consumer group**. Each group has one queue; every
  publish is offered once per group, and exactly one member takes it.
- `overflow` selects `kDropNewest` (a full queue rejects the new message),
  `kDropOldest` (the publisher discards the oldest queued message to make room) or,
  for groups only, `kBlock` (the publisher waits for a free cell, woken through the
  group's `space` word).
- `durable` keeps the group's backlog when the last member leaves, so a later member
  receives it. The default discards that backlog.
- `delivery` is `kAtMostOnce` (the default; a message a member held when it died is
  dropped) or `kAtLeastOnce` (it goes back on the group queue).
- `max_deliveries` (0 means unlimited, at most 254) drops a message on `requeue()` or
  on redelivery and counts it in `GroupInfo::dead_lettered`. `ReadLoan::delivery_count()`
  is 1 the first time and higher after a redelivery. `ReadLoan::requeue()` hands a
  group message back; `kQueueFull` keeps the loan, `kDeadLettered` consumes it.
  The loan records the incarnation that took it. `requeue()` of a non-durable
  loan from an incarnation that has ended discards it (`GroupInfo::discarded`)
  instead of delivering it to the next incarnation, including when the holder
  has already exited and `collect_garbage()` is the one returning the loan.
  A durable loan is still queued.

A group's policy is fixed by its first member for the lifetime of the region. A later
member whose options differ is rejected with `std::invalid_argument`, instead of
silently changing the policy for everyone.

A subscriber is subscribed on construction. `unsubscribe()` makes it ineligible for new
messages; its private queue keeps what it already holds, and `take()` returns
`kNotSubscribed` until `subscribe()`. A group member that unsubscribes leaves the group.
Messages queued for the group stay for the remaining members. When the **last** member
leaves, or a reclaimer finds that every member of a non-durable group is dead, that
group's incarnation ends before the dead slot is freed: the epoch advances, and the
backlog and any hold still waiting to be requeued are discarded
(`GroupInfo::discarded`). A member that joins in the same moment keeps the bit it
adds and is not removed. A later member does not receive that incarnation's work.
A `durable` group keeps the backlog, and a hold the full queue could not take is
parked off the dead slot so another member can join and receive it. Membership is a
bitmap in shared memory,
so `GroupInfo::members` is always the number of member slots. `GroupInfo` also reports
`durable`, `delivery`, `max_deliveries`, `redelivered`, `dead_lettered`, `epoch` and
`discarded`.

**Group incarnations.** A group is *open* from the moment a member joins an empty group
until its last member leaves; that span is one incarnation, numbered by
`GroupInfo::epoch`, a 64-bit counter which advances each time the last member leaves.
The membership word also stores the low bits of that counter (everything above the
member bitmap and below the closing flag) so the last leave can publish the new tag in
the same atomic step as clearing the member bit. The counter is caught up before the
group reopens. A configuration that leaves only 8 tag bits (55 subscriber slots) therefore
does not treat 256 leave/rejoin cycles as the original incarnation. The default 16
subscriber slots leave a 47-bit tag; publishers compare the counter in every
configuration. A publish targets
the incarnation it observed, reserves a cell in the group queue, and then checks again.
If the incarnation ended or was replaced in between, the publisher withdraws the
message: the cell becomes a skipped tombstone, the group does not count as a target, and
the result reports it as not delivered (`kNoSubscribers` if nothing else took it). The
check happens after the reservation, so a publish that was already past it when the
last member left lands in the queue behind the leave.

- **Not durable.** A member receives only messages accepted by its own incarnation.
  When the last member leaves, everything queued before that point is discarded
  (counted in `GroupInfo::discarded`), including messages whose publisher had passed
  the check but had not yet written its cell; a member of a later incarnation skips
  those when it reaches them.
- **Durable.** A message accepted by any incarnation stays in the backlog until a member
  takes it, across any number of incarnations; a message whose publisher's check found
  the group empty or replaced is withdrawn instead. `delivered` is exact: the message
  is in the backlog if and only if the publish counted the group. A publish accepted
  just before the last member left can still land after `unsubscribe()` returns; it
  belongs to the backlog like the rest.
- **Both.** A withdrawn publish never evicts anything. A `kDropOldest` publisher that
  finds the group queue full marks the oldest cell, so that no member can take it, and
  only then confirms its incarnation: if the incarnation is over it restores the cell and
  withdraws its message; otherwise the eviction takes effect at that confirmation, while
  the incarnation is open. If another publisher fills the freed cell first, the publisher
  retries: while its incarnation is still open it evicts again, so one publish may evict
  more than one message (at most two) and the queue keeps the newest entries. In a
  durable group, once the publish has evicted, its message is part of the backlog even
  if the last member leaves before it is written: if the incarnation has ended by the
  retry, it is dropped as newest (`kQueueFull`, counted in `dropped_newest`), never
  withdrawn; a non-durable group withdraws it. Members wait behind a marked cell while
  its publisher decides, as they wait behind a reserved one; a dead publisher's mark is
undone by `collect_garbage()` or `recover()`. While a member is in the middle of an
operation, such as a take that met a marked head, `recover()` and the full-repair
fallback of `collect_garbage()` may return `kBusy`; retry them. The same `kBusy`
is returned when a dead at-least-once member still holds a message, a **live**
member of that group remains, and the queue has no free cell: the hold is left in
place (it is not freed and not counted in `dropped_newest`) until a consumer drains
a cell. A durable group with no free cell parks the hold in a region table, one row per
subscriber loan, and frees the dead slot, so a replacement can join without another
endpoint leaving; the parked message is queued once a cell is free. The same block
held in two groups is two rows and two queue references. Each row is one word that
includes a generation, and each of those references is released once, by the CAS that
returns that word to empty. A second consumer finishing the same flush, including one
that runs while the original flusher is stopped but still alive, does not drop it
again. A stale clear does not match a row that has been reused, so a block that is
still queued never enters the free list. A flush that cannot lock a slot to journal
on leaves the row for the next `take` or a later collection. Normal refcount changes are relative `fetch_add` or `fetch_sub`. There is no
online absolute recount and no per-block epoch. Full recovery is the only
absolute rewrite. It takes the maintenance lock, closes `admit`, rechecks each
activity word, and CASes one block word from the sampled holder bits and queue
refs. `activate()` does not change the activity counter. It clears a non-idle
operation left on the slot. A reused idle slot holds no speculative unit; the
counter changes when the new owner begins an operation. The block word has no
generation. The last 8 bytes of the 64-byte header stay reserved, so layout
12's region size is unchanged. `kProtocolId` is mixed into `config_hash()`, so
a region written by the previous ref-epoch protocol, or by the earlier
open/closed `admit` encoding, is refused. `admit` carries a maintenance
generation. A release may return a block only while the open `admit` word it
sampled after the block word reached zero is still current.
A later reclaim that still sees a published or armed row for the same loan
finishes that row. It does not deliver a second copy and leave the row with no
owner. Before the row has been accounted the retry installs its one queue
reference; after that, the reference is already present and is not installed
again.
A non-durable group whose reclaimer sees no
live member closes that incarnation instead, and the hold is discarded. A later
`recover()` counts a parked hold as a reference, so it does not free the block.
A `kBlock` publisher
  waiting for room is woken when its incarnation ends and returns at once with the
  message withdrawn (`kNoSubscribers` if no other target took it), not `kTimedOut`. A
  withdrawal wakes readers waiting behind the withdrawn cell.
- **Capacity.** A publisher that already sees its incarnation over withdraws without
  reserving a cell. A close that falls after its pre-check passed and before its recheck
  after reserving leaves a tombstone, which occupies one cell of the queue's capacity
  until it reaches the head: cells of the ring are freed in order, so a tombstone cannot
  be reclaimed from the middle. For example, with capacity 4, if the old publisher
  passed its pre-check before the last member left and reserves after the next
  incarnation wrote A, B, C, its tombstone sits behind C and a fourth message D evicts
  A. Evicting a tombstone drops no message and is not counted in `dropped_oldest`.

| Call | Result |
|---|---|
| `take(read)` | `kOk` with a read-only view; `kWouldBlock` if the queue is empty; `kNotSubscribed`; `kLoanLimit` at `kMaxLoansPerSubscriber` held loans; `kInvalidArgument` for a non-empty `read`; `kCorrupted` if a queued block id or size fails validation (the entry is skipped). |
| `wait_take(read, timeout)` | Blocks on the queue's futex word. `kTimedOut` at the deadline, `kStopped` after `stop()`. A zero timeout makes one attempt; negative timeouts are invalid. |
| `receive(buf, size)` / `wait_receive(...)` | Copy variants returning `ReceiveResult{status, size}`. `kBufferTooSmall` reports the size; the message is consumed and not copied. |
| `take(reads, n)` | Takes up to `n` messages into empty loans (stops at the loan limit, an empty queue or a non-empty loan) and returns how many. A null `reads` or `n == 0` takes nothing and returns 0. |
| `drain(fn, max)` | Takes up to `max` messages one at a time, calls `fn(const ReadLoan&)` and releases each before the next; returns how many. |
| `stop()` | Any thread may call it. Current and future blocking calls return `kStopped`. A stopping group member passes a pending wake-up on to another member. |

`ReadLoan` exposes `data()`, `size()`, `sequence()`, `timestamp_ns()` and
`publisher_id()`. Both loan types are move-only and release their reference on
`reset()` or destruction; the endpoint must outlive its loans.

## Ordering and delivery

- Each queue is FIFO. Messages of one publisher reach one queue in publish order.
  Concurrent publishers have no global order.
- Delivery is at most once per private subscriber. A group is at most once unless its
  policy says `kAtLeastOnce`, in which case a message a member was holding or had
  claimed when it died is delivered again, and `requeue()` asks for that explicitly.
  A claimed cell is parked on that member before it is released, so a full queue
  redelivers it into the freed cell instead of counting `dropped_newest`. A hold
  in another group that shares the block is not that conversion: each group
  still receives its own copy.
  Reconnecting creates a new slot generation and does not replay a non-durable group's
  history.
- `Options::self_heal` (default on) lets an endpoint that observes a stalled queue, a
  full queue or an empty pool run `collect_garbage()` itself. See
  [crash consistency](crash-consistency.md).

## Inspection

`topic.snapshot()` and `Topic::inspect(name, snap)` (read-only, without registering)
fill a `Snapshot` with pool counters and two vectors. `slots[i]` describes slot `i`,
the value `Publisher::slot()` and `Subscriber::slot()` return. `groups` holds groups
`1..kMaxGroups` only, so `groups[i]` is group `i + 1`; `snap.group(id)` looks one up by
id and returns `nullptr` outside that range. `SlotInfo::op` is the operation in flight
(`kOpIdle` when none) and `op_block` its block, or `0xffffff` when it has none. The
values are read without stopping the topic, so counters from different slots may be
from slightly different moments.

## WaitSet

`WaitSet` waits on up to 128 subscribers, which may belong to topics with different
`Config`s, with one `futex_waitv` call (Linux 5.16+). `WaitSet::supported()` probes the
kernel once; `wait()` returns `kNotSupported` without it. `wait(timeout, &index)`
returns `kOk` with the index (in insertion order) of a subscriber whose queue head is
ready, `kStopped` if one was stopped, or `kTimedOut`. Readiness is a hint: for groups
another member may take the message first, so call `take()` and handle `kWouldBlock`.
A process woken for a group message should take it, otherwise the wake-up is not
passed on.

## Errors

Constructors throw `std::system_error` for system call failures and
`std::runtime_error` for layout or configuration mismatches, initialization timeouts
and full slot tables (a constructor that races `recover()` waits up to 100 ms and
rescans before reporting a full table); `Subscriber` throws `std::invalid_argument` for
a group outside `0..kMaxGroups` or options that conflict with the group's policy, and `Topic` throws it for a name that does not begin with `/`.
