# Lifecycle

## Creating and attaching

The process that wins `shm_open(O_CREAT | O_EXCL)` sizes the object, applies
`Options::mode` with `fchmod` (the umask would otherwise narrow it), constructs the
region and publishes `READY` with a release store. Other processes wait up to
`Options::initialization_timeout` for the expected size and for `READY`, then compare
the magic, layout version (12), size and `Config` hash. A mismatch throws; nothing in the
region is modified.

If the creator dies before `READY`, attachers time out. Remove the name with
`Topic<>::destroy(name)` and create it again. `Options::unlink_on_destroy` unlinks the
name when that `Topic` object is destroyed; by default the region outlives every
process, which is what lets a restarted process rejoin.

## Endpoints and liveness

Every endpoint opens its own file descriptor for the region and holds a Linux
open-file-description (OFD) write lock on one byte, its slot index. The kernel drops the
lock when the last descriptor of that description closes, including on `SIGKILL`, so a
slot whose byte can be locked by someone else belongs to a dead owner. No heartbeat or
PID check is involved, so PID reuse cannot confuse it.

- Create endpoints after `fork()`. A child that inherits an endpoint's descriptor also
  keeps the lock alive and must not use the inherited endpoint.
- `SIGSTOP` keeps a slot alive. A stopped process in the middle of an operation also
  makes `recover()` report `kBusy` until it continues or dies.
- Several endpoints in one process are independent; each has its own description.
- An endpoint compares that descriptor with the topic's (`st_dev` and `st_ino`).
  If the name was unlinked or now names a new region, the endpoint reopens the
  object the topic already mapped (`/proc/self/fd/N`, a new description, not
  `dup`). That descriptor is close-on-exec, as `shm_open` is, so a later
  `exec` does not keep the slot lock. A subscriber created on the old mapping
  stays live there; `collect_garbage()` on that mapping does not reclaim it.

Slots carry a generation that changes on every reuse, and a per-slot activity word (see
[crash consistency](crash-consistency.md)) whose counter never restarts.

On one `Topic` object, endpoint construction (`acquire_slot()`, which may call
`reclaim_slot()`) and `collect_garbage()`/`recover()` share the topic's `fd_` without a
mutex. OFD locks held on the same file description do not conflict with each other, and
the instance-level `flushing_` flag only covers a maintenance flush, not the whole
reclamation path. Do not create an endpoint on a `Topic` while another thread calls
`collect_garbage()` or `recover()` on that same `Topic`; finish creating endpoints first,
or use a separate `Topic` object. Endpoints on different `Topic` objects have separate
descriptions, so the OFD locks serialize them.

## Reclamation

The library has no threads, so reclamation happens on demand:

| Trigger | What runs |
|---|---|
| A new endpoint lands on a slot whose owner died | `reclaim_slot` for that slot. |
| `Topic::collect_garbage()` | `reclaim_slot` for every dead slot. One `recover()` attempt if a reclaimed slot may have leaked a block that local repair cannot attribute, or if `repair_pending` still counts a request from an earlier reclamation or from a maintenance call that died or could not finish. Returns the number of slots reclaimed. |
| `loan()` finds the pool empty | `collect_garbage()`, then `recover()` (retried while `kBusy` under `self_heal`), then `kPoolExhausted`. With `self_heal` this runs at most once per `self_heal_interval`, and a thread that finds it running waits for it. |
| `Topic::recover(&report)` | Full repair, see [crash consistency](crash-consistency.md). |

Reclaiming a slot, while holding its lock byte:

1. moves the lifecycle word from `ACTIVE` to `RECLAIMING`, so publishers stop pinning
   it;
2. for a subscriber slot, waits up to 100 ms until no **live** publisher's pin mask
   names it (masks of dead publishers are ignored). If they do not, the slot stays
   `RECLAIMING` and a later call finishes it;
3. drains the private queue, releasing every queued reference, including cells that
   were claimed but not yet released, and leaves the consumer group. If this was an
   at-least-once member and the reclaimer can lock every member slot of a non-durable
   group, it closes that incarnation first: the epoch advances, then the backlog and
   a hold that was waiting to be requeued are discarded. A member that adds its bit
   in that window is left in place. A durable hold that does not fit in the group
   queue is parked on the region and the slot is freed anyway, so the next member
   can join and take it. Otherwise, if it was the last member, the incarnation ends
   as before: the epoch advances, and a non-durable group discards its backlog,
   including cells still being written by publishers that accepted the message
   before the leave (see [group incarnations](api-semantics.md#subscribing));
4. for a publisher slot, clears its pin mask;
5. clears the slot's holder bit on the blocks listed in its loan table, releasing
   blocks held as loans, and marks the slot `FREE`. The next owner bumps the
   generation. Cost is proportional to the loans, not the pool size.

Every step is idempotent, so a reclaimer that is itself killed is finished by the next
one. Graceful endpoint destruction uses the same path; destroy loans before their
endpoint and endpoints before their `Topic`.

A supervisor that restarts crashed workers should call `collect_garbage()` after a child
exits (or periodically). `shmtop /name` shows dead slots with `DEAD` in the `live`
column before they are reclaimed.

## Upgrading a region

Layout 12 is incompatible with layout 11 and earlier. There is no in-place upgrade. Stop
publishing, drain what you need, stop every process, then call `Topic<>::destroy(name)`
or choose a new name, and start the new processes. Destroying the region discards unread
messages, including durable backlogs and parked holds. Rollback follows the same steps.
Update the C library, the Python package and every C++ program together.

Layout 12 has two incompatible parking protocols, protocol 1 and protocol 2 (this
release). Protocol 1 was used by earlier 0.4 development builds. Both report layout
version 12, but they cannot share a region and there is no in-place upgrade between
them. Upgrading or rolling back between
them also requires stopping every process and destroying or renaming the region.
`config_hash` includes the protocol number, so the attach is rejected. Because the
layout version is the same, the error is `shared-memory layout or configuration
mismatch` and does not name a version. If you see it with a matching `Config`, check
that every process uses the same build.

A `Config` change is also a layout change for this purpose: the hash check rejects it.
