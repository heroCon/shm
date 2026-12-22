# Recovery-window protocol revision

Baseline: `1ce8c4fa647e2edd68af57c1a7ceb57f6ddf7fe4` on
`cursor/pending-redelivery-concurrency-7227`.
This note revises the recovery-window protocol only. Production code, tests,
and the single header are unchanged. The pull request stays unmerged.
Chaos I2 stays open.

B+C stays. There is no `ref_epoch`. The normal path still changes a block
word with one relative atomic. Full recovery is still the only absolute
rewrite. `admit` keeps bit 0 as the closed flag and the other bits as the
maintenance generation. The normal send and receive path gains no atomic.

R1, R2, and R3 are one window. A return right, a local ownership change, and
a repair request are claims on the current maintenance generation and on the
maintenance lock. A later generation does not revive an earlier claim.

## Return right

The caller that still holds the reference samples `admit` before the atomic
that can bring the block word to zero. That sample is the return ticket.

- The ticket authorizes a free-list push only while it is an open word and
  `admit` is still exactly that word. The comparison is repeated immediately
  before the push.
- A closed ticket, or a ticket whose generation is no longer current,
  transfers the return to recovery. The caller does not push. It publishes a
  repair request.
- Sampling after the zero is too late. Recovery can reclaim the block,
  reopen admission, and a publisher can reuse the block before that first
  sample. Both later samples can then see the new open generation.
- The ticket covers the window before the zero, the window after the zero
  and before any later sample, and the window after the last comparison and
  before the push. The returner stays in its release activity until the push
  decision is finished. Recovery rechecks that every live slot is idle
  before it sweeps orphans, and a busy returner makes that attempt `kBusy`.
- `release_bits`, `clear_holder`, and the recovery path that clears a dead
  holder use this same ticket. A clear performed while admission is closed
  leaves the zero word for recovery.

## External local recovery

Every maintenance path that changes reference ownership, a queue, or a
Pending row is included: `collect_garbage`, `heal`, `reclaim_slot`,
`requeue_held`, `redeliver`, local park, and the holder clear those paths
perform.

- External local recovery takes the maintenance lock before those mutations.
  If full recovery already holds the lock, the external call does not mutate.
  It may publish a repair request and return.
- Full recovery holds that lock from before the reference scan through the
  block-word install and the final check.
- A call made from inside full recovery already holds the lock. It does not
  acquire or release the lock again. A nested unlock on the same descriptor
  would drop the outer lock.
- The install reloads the block word after the scan and CASes that reloaded
  word. With the lock held, local recovery cannot finish a redelivery
  between the scan and the reload. The installed count is the scanned count.
- A failed exit, including `kBusy`, does not reopen admission onto an
  under-referenced install. The scan and the install stay inside the lock,
  and a failed CAS publishes no new count.

## Repair-request completion

`repair_pending` is a request count. Zero means no outstanding request.
Publishing a request increments the count.

- Recovery claims the count when it records the request at the start of the
  window.
- The linearization point of completion is the confirm that the count is
  still the claimed count, after the final ownership check and before
  admission reopens.
- Recovery clears only that claimed count. If the count moved, a new request
  arrived. Recovery leaves the new count, does not report a clean
  completion, and the next recovery claims the new count.
- A release that creates an orphan while admission is closed publishes a
  request. That publication cannot be overwritten by the recovery that did
  not handle it.
- `kOk` means admission is open and the claimed request was confirmed.
  A request published after that confirm is a new request.

## Invariants

- A free-list push by a returner uses an open ticket sampled before the
  zeroing atomic and still current at the push.
- External local recovery does not change refs, queues, or Pending state
  while full recovery holds the maintenance lock.
- Recovery clears only the repair-request count it claimed.
- An orphan left while admission is open, and no live returner still owns
  the push decision, has a repair request.
- The normal send and receive path keeps its current atomic cost.

## What this does not change

The confirmed B+C core is the normal-path reference protocol: no block
generation, one relative atomic per reference change, no per-block exclusive
claim, and full recovery as the only absolute rewrite. This revision keeps
that core and the admit generation. It changes the recovery-window protocol:
the return ticket moves before the zero, external local recovery takes the
maintenance lock, and recovery completion confirms a claimed request count.
Those are recovery-path rules. They are not implemented in this round.

## Model

`spec/RecoveryBC.tla` now samples the return ticket before the holder drop,
reloads the block word after the scan, excludes external local recovery
while the maintenance lock is held, and confirms a claimed repair count.
`OldReturnSample`, `OldLocalRace`, and `OldRepairClear` restore the
`1ce8c4f` window. The negative controls are `spec/RecoveryBCOldReturn.cfg`,
`spec/RecoveryBCOldLocal.cfg`, and `spec/RecoveryBCOldRepair.cfg`.
The model generation bound is `MaxAdmitGen = 2` and the request-count bound
is `MaxRepair = 2`. Reopen does not advance past that generation bound.
A ticket from an earlier generation still fails the comparison after the
first reopen. TLC assumes sequential consistency. A pass is not a C++11 proof.

Checked on this VM with TLC 1.7.3 and Java 21. The safety run used
`-deadlock -workers 2` and no explicit heap setting.

| Check | Result |
| --- | --- |
| `spec/RecoveryBC.cfg` | Passed. 1,852,747,952 states generated, 396,342,406 distinct, depth 149, 2h 43min. Fingerprint collision estimate 0.0081. |
| `spec/RecoveryBCLive.cfg` | Passed `I6`. 62,675,733 states generated, 18,597,165 distinct, depth 148, 1h 02min. TLC warned that liveness checking was low on memory. The temporal check then finished in 10min 04s. |
| `spec/RecoveryBCStuck.cfg` | Rejected `I6`. |
| `spec/RecoveryBCOldReturn.cfg` | Rejected `I1`. The old late sample pushes a reused block. |
| `spec/RecoveryBCOldLocal.cfg` | Rejected `UnderRef`. External redelivery between the scan and the reload installs the old count. |
| `spec/RecoveryBCOldRepair.cfg` | Rejected `KeptRequest`. The old completion clears a request published after the claim. |
| `bash spec/check-negative.sh` | Every listed negative control was rejected. |

Production code, tests, and the single header are unchanged.
