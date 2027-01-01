# Lock-free design and platform contract

## Data structures

- **Free list** (`detail/lock_free_list.hpp`): the iceoryx `MpmcLoFFLi` index list. The
  head packs a 32-bit index and a 32-bit ABA tag into one 64-bit atomic; pop and push
  each commit with one CAS. `force_push` (used only by `recover()` on blocks proven
  unreferenced) and `for_each_free` (a bounded, cycle-detecting walk) were added for
  repair.
- **Queues** (`detail/mpmc_queue.hpp`): Vyukov's bounded MPMC queue with 64-bit
  positions, so positions never wrap. Dequeue is split into `try_claim` and `release`,
  which lets a reader convert the cell's reference into its holder bit before the cell
  becomes reusable. Enqueue and dequeue positions sit on separate cache lines. Every
  private subscriber and every consumer group has one queue.
- **Block words** and **slot words** are described in
  [crash consistency](crash-consistency.md).

## Publish path

The publisher collects the `ACTIVE`, subscribed, private subscriber slots into a mask,
stores it in its own `pinned` word, issues a `seq_cst` fence and rechecks that each
target is still `ACTIVE`. Reclamation does the mirror image: it marks the slot
`RECLAIMING`, fences, and waits until no live publisher's mask names the slot. One of
the two always sees the other (Dekker), and no publisher writes a word that another
publisher or a reader writes, so publishers do not contend on subscriber cache lines.
For each target it adds a queue reference and enqueues; then one enqueue per group with
members. `publish(writes, n)` reuses the mask and fence for all `n` messages and wakes
each queue once. Under `kDropOldest` a full queue is made room for by claiming and releasing its
oldest cell (at most two attempts). A successful publish involves no system call unless
a reader is waiting.

## Wake-ups

Each queue has a `WakeWord {generation, waiters}` on its own cache line, and each
consumer group has a second `WakeWord` (`group.space`) for `Overflow::kBlock`
publishers waiting for room. All three wake paths rely on the Dekker StoreLoad
pattern between a waiter's `waiters.fetch_add(1, seq_cst)` + `seq_cst` fence +
state re-check and a waker's state publication + `seq_cst` fence + relaxed
`waiters.load()` + `generation.fetch_add(1, release)` + `futex_wake`.

### Memory-order correctness

1. **Reader waiters (`wait_take()` and `WaitSet`)**:
   - *Waiter*: stores `waiters.fetch_add(1, seq_cst)`, issues
     `atomic_thread_fence(seq_cst)`, loads `generation` (`acquire`), re-checks
     `running_` and `take()` (queue cell sequence / head), and only then calls
     `FUTEX_WAIT(&generation, expected)` (or `futex_waitv` in `WaitSet`).
   - *Normal publisher waker*: commits the queue cell(s), issues
     `atomic_thread_fence(seq_cst)`, and loads `q.wake.waiters` (`relaxed`). If
     non-zero, it increments `q.wake.generation` (`release`) and calls
     `futex_wake`.
   - *No lost wake*: the two `seq_cst` fences are totally ordered. If the
     publisher's fence precedes the waiter's fence, the cell commit is visible to
     the waiter's re-check in `take()` and the waiter does not sleep. Otherwise
     the waiter's `waiters.fetch_add(1)` precedes the publisher's load, so the
     publisher observes `waiters != 0` and bumps `generation`, causing
     `FUTEX_WAIT` to either return `EAGAIN` or be woken.

2. **`Overflow::kBlock` publisher waiters (`deliver_blocking()` and standalone `wake_space()`)**:
   - *Waiter*: in `deliver_blocking()`, increments `group.space.waiters`
     (`seq_cst`), issues `atomic_thread_fence(seq_cst)`, loads
     `group.space.generation` (`acquire`), re-attempts `deliver()` and checks
     `same_incarnation(group, seen)`, and sleeps in `FUTEX_WAIT` only if the
     queue is still full and the incarnation is still alive.
   - *Standalone waker (`wake_space()`)*: called on its own when `take()` frees
     a group queue cell or when a group close ends an incarnation. `wake_space()`
     retains its own `atomic_thread_fence(seq_cst)` before calling
     `wake_space_relaxed()`, which loads `group.space.waiters` (`relaxed`) and
     bumps `generation` + `futex_wake` if non-zero.
   - *No lost wake*: by the same total order of `seq_cst` fences, either the
     freed cell / ended incarnation is visible to `deliver_blocking()`'s re-check,
     or `wake_space()` observes `waiters != 0` and wakes the publisher.

3. **Abnormal-recovery compensating wake (`wake_after_recovery()`)**:
   - *Scope*: every return path of `recover()` and `collect_garbage()` calls
     `wake_after_recovery()`, which checks every group's reader queue, every
     group's `space` word, and every non-free private subscriber's reader queue
     (up to `2 * kMaxGroups + kMaxSubscribers` wake words).
   - *Single `seq_cst` fence*: `wake_after_recovery()` issues **one**
     `atomic_thread_fence(seq_cst)` at entry, after all recovery/reclaim state
     changes have completed and before the first `waiters` load, and then calls
     `wake_readers_relaxed()` / `wake_space_relaxed()` for each target.
   - *Why one fence is sufficient*: in C++11's memory model, a single `seq_cst`
     fence `F_waker` at the start of `wake_after_recovery()` precedes every
     subsequent `waiters.load(relaxed)` in program order and follows every
     preceding state modification in program order. For any individual waiter
     `W_i` with its own `seq_cst` fence `F_waiter`, either `F_waker` precedes
     `F_waiter` in the global `seq_cst` total order (so the atomic state
     each waiter re-checks is visible to `W_i`) or `F_waiter` precedes `F_waker`
     (so `W_i`'s `waiters.fetch_add(1)` is visible to `wake_after_recovery()`'s
     relaxed load of `W_i`'s wake word). Issuing an additional `seq_cst` fence
     before each subsequent wake word would not strengthen this ordering.
   - *Why it cannot be weakened*: `acquire`/`release` does not enforce StoreLoad
     ordering between a store to queue/lifecycle state and a load of an unrelated
     `waiters` atomic; weakening the fence would permit both sides to miss each
     other and lose a wake-up. Waiter registration, condition re-check,
     `generation`, futex, and lifecycle protocols are unchanged.

`WaitSet` registers on several `WakeWord`s at once and sleeps in `futex_waitv`
(Linux 5.16+) with an absolute `CLOCK_MONOTONIC` deadline.

## Progress

The data path is lock-free in the usual sense, not wait-free: a reader can be blocked by
a producer that reserved a cell and has not yet committed it. If that producer dies,
`recover()` fills the cell. Reclamation and recovery take OFD locks and are not on the
data path.

## Platform requirements

- Linux 3.15+ for OFD locks; 5.16+ for `WaitSet`.
- 32- and 64-bit atomics that are always lock-free (`ATOMIC_INT_LOCK_FREE == 2` and
  `ATOMIC_LLONG_LOCK_FREE == 2`), checked at compile time, and coherent `MAP_SHARED`
  mappings. Tested on x86-64 and AArch64.
- All participants use the same architecture, ABI, `Config` and layout version; the
  region header checks the last two.
