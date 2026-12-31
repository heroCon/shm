# TLA+ models

| Module | What it checks |
|---|---|
| `ShmPubsub.tla` | One queue, the block reference word and local repair. Publishers and consumers crash between steps; repair is **one atomic step**. |
| `PendingProtocol2.tla` | Parked rows (Pending Protocol 2), flush and takeover, crash repair in several steps, and the reader and space wake words. |

The second module is separate because a repair that is one step cannot crash
after its fix and before its wake, which is where wakes get lost.

Both are small models of the design, not of the C++ text. They support the
tests; they do not replace them.

## Running

TLC 1.7.3 (it prints `TLC2 Version 2.18`), from the repository root:

```sh
java -XX:+UseParallelGC -jar tla2tools.jar -deadlock -workers 2 \
  -metadir /tmp/tlc -config spec/PendingSafety.cfg spec/PendingProtocol2.tla
spec/check_mutations.sh tla2tools.jar
```

`-deadlock` turns deadlock checking **off**. Waiting forever for a message, and
stopping at a bound, are valid here. Lost wakes are found by the liveness
properties instead.

## `PendingProtocol2.tla`

One durable at-least-once group and its queue, with these processes:

| Process | Role |
|---|---|
| `reader` | A member in `wait_take()`. Each `take()` flushes parked rows first. |
| `publisher` | A `kBlock` publisher in `deliver_blocking()`. |
| `maintainer` | Repeated `collect_garbage()` calls. Reclaims, parks, flushes and repairs, without an endpoint slot. |
| `ghost` | A member slot that died before the initial state. It takes no steps. |

"Actors = 2" means the reader and the maintainer: both can flush a row and take
over a `Flushing` one. Only the maintainer repairs, so the two are not
interchangeable and there is no symmetry over them.

### Initial states

A crash that happened before the initial state does not use up `MaxCrash`.

| History | State |
|---|---|
| `clean` | Nothing happened yet. |
| `held` | A member died holding a block while the queue is full, so its hold gets parked. |
| `flusher` | A maintainer died after reserving a cell and before committing the row. |
| `claimed` | A member died after claiming a tombstone and before releasing the cell. |

### Actions and code

Line numbers are for `include/shm_pubsub/shm_pubsub.hpp` at `2addcb4`; `Q:` marks
`include/shm_pubsub/detail/mpmc_queue.hpp`.

| Action | Code |
|---|---|
| `ParkClaim` | `park_loan()` 2200, claim CAS 2209–2216; called by `requeue_held()` 2805 |
| `ParkPublish` | cell store 2219, `Published` CAS 2224 |
| `ParkConvert` | `convert_hold_to_unit()` 2182, called at 2229 |
| `ParkArm` | `Armed` CAS 2232, `forget_loan()` 2242 |
| `ResumeParks` | `resume_parks()` 2258 |
| `Redeliver`, `RedeliverClear` | `redeliver()` 2126, from `requeue_held()` 2805 |
| `FlushStart` | `flush_for_collect()` 1471 with `has_flushable()` 2504 |
| `FlushLoad` | `flush_pending()` 2449; state and cell checks at the top of `flush_row()` 2364–2379 |
| `FlushAcquire`, `FlushAcquireLost` | acquire CAS in `flush_row()` 2382–2388 |
| `FlushCheck` | ticket load and state recheck 2390–2392 |
| `Reserve` | `try_enqueue_decide()` Q:111, `reserve()` Q:196 |
| `InstallTicket` | ticket CAS loop in `decide` 2394–2404 |
| `CommitRow` | commit CAS in `decide` 2406–2413 |
| `PublishCell`, `Withdraw` | `commit()` Q:214 with the block or a tombstone |
| `ClearRow` | final CAS 2436–2442 |
| `RollbackFull` | full-queue branch 2418–2433 |
| `HelpFinish` | `help_finish()` 2325 |
| `FlushWake` | end of `flush_pending()` 2471–2478 |
| `RepairScan`, `RepairRefused` | snapshot and early returns of `repair()` 3460–3615; `resolve_queues()` 3003 |
| `RepairRearm` | row repairs 3621–3657; 3047–3064 in `resolve_queues()` |
| `RepairFix` | cell and block repairs 3659–3727; clearing `repair_pending` 1563–1567 |
| `RepairWake` | `wake_after_recovery()` 2104, called at 1498 |
| `CollectWake` | `else` branch of `collect_locked()` 1442–1449 |
| `RegisterReader`, `RecheckReader`, `SleepReader` | `wait_take()` 890; `head_ready()` Q:184, `try_claim()` Q:122 |
| `TakeTombstone`, `TakeConvert`, `TakeRelease`, `TakeWakeSpace` | `take()` 763; `wake_space()` 2086 |
| `PubLoan`, `RegisterPub`, `RecheckPub`, `SleepPub`, `PubCommit`, `PubWake` | `try_loan()` 573; `deliver_blocking()` 532; `wake()` 567 |
| `Crash`, `Restart`, `Corrupt` | `SIGKILL`; a new endpoint on a reclaimed slot; a parked cell word that names no block |

### Properties

Safety: `TypeOK`, `UnitConservation`, `NoUseAfterFree`, `FreeExactlyOnce`,
`TicketAgreement`, `NoStaleCommit`, `NoCrossGenerationReuse`,
`NoDuplicateEnqueue`, `DamagedRowPreserved`.

- `UnitConservation` holds in **every** state, not only at quiescence. A cell
  that is committed while its row is still `Committed` counts once.
- `NoCrossGenerationReuse` allows what the code allows: a stale executor may
  write the ticket, and after a failed rollback `flush_row()` reloads the state
  and may finish the row it finds, using that row's current generation.

Liveness: `ReaderWake`, `SpaceWake`, `ParkedDrains`.

- A sleeper must be alive. Otherwise a process killed in its sleep would be a
  counterexample that has nothing to do with wakes. Its waiter count stays, as
  after a real `SIGKILL`.
- Fairness: live processes keep taking steps and a dead maintainer is replaced.
  `MaxCrash` makes crashes finite. Nothing forces a publisher to publish or a
  dead endpoint to be replaced.
- Wait timeouts and the periodic self-heal are not modeled. They would hide a
  lost wake.
- `ParkedDrains` gives up only when the row reaches `MaxGen`, a row is damaged,
  or the reader is dead. It fails when the reader's fairness is removed, so it
  is not vacuous.
- Reaching `MaxPos` alone does not excuse a row, but `MaxPos` is permanent in the
  model: `enq` never decreases, and the queue then counts as full. A row still
  parked there is retried, each retry takes a generation, and it ends at
  `MaxGen`. So the property shows that such a row keeps being retried, not that
  it drains. Draining is shown only for rows that get a cell below `MaxPos`
  before their generations run out.

### Why `PendingLivenessDirect.cfg` exists

`CollectWake` always runs eventually, so it covers up a missing or early wake
elsewhere. `LivenessDirect` turns it off to check the primary wakes alone. The
maintainer does not crash there, since `CollectWake` is the only cover for that.
Confirmed: `BugWakeBeforeFix` passes unnoticed with `CollectWake` on (see
Results).

### Bounds

- Bounds are action guards, never a `CONSTRAINT`, which would cut behaviours
  short and distort liveness. At `MaxPos` the queue counts as full; at `MaxGen` a
  row can be neither claimed nor acquired. Processes keep running and waking.
- `SYMMETRY` covers `Blocks`, in the safety configurations only: it is unsound
  for liveness. The liveness configurations use `OneInitPerHistory`, which
  starts from one block assignment per history. That loses nothing, because
  nothing in the model depends on a block's name.
- `PendingSafety.cfg` uses `MaxPos = 4`. The planned `MaxPos = 5` took longer
  than five minutes; it was run in full once and is recorded below.

### Simplifications and what is not modeled

Coarser than the code:

- `resolve_queues()` (for a dead slot) and `repair()` (for a request) are one
  scan, rearm, fix, wake pass. In the code a slot stays `RECLAIMING` until its
  wake is done, so a crash there is redone; in the model any fix can lose its
  wake. This allows more lost wakes than the code. The `SpaceWake` mutation
  depends on it.
- The recount of block words is reduced to dropping a dead publisher's own unit
  and moving an unconverted claim onto the dead member's holder bit.
- A publisher's unit and reservation, and the enqueue in `redeliver()`, are one
  step each. The futex sleeper's `fetch_sub` is part of the wake.
- The reader's first, unregistered `take()` is left out; the registered one takes
  the same steps. The reader holds one loan at a time.
- A new endpoint starts only after its old slot is reclaimed.
- The repair-request count is capped at 1 when the maintainer dies.

Not modeled:

- Weak memory. Steps are sequentially consistent; the fences are argued in the
  code and exercised on ARM.
- Non-durable groups (`discard_pending()`), `kDropOldest` marks, private queues,
  several groups, `max_deliveries`, pins, and counter wrap-around.
- Damage other than an invalid block id in an `Armed` or `Flushing` row, and
  damage that appears while an executor that already checked the cell is working
  on the row.
- More than one maintainer at a time, or more than one live reader.

## Results

TLC 1.7.3, OpenJDK 21.0.13.1, `-workers 2`, 8-core x86-64 VM. Every run explored
the full state space with no errors. All use `Cap = 2` and two blocks. Times are
wall time. `PendingLiveness` and `PendingLivenessDirect` ran alone; the other
re-runs shared the machine, so they would be shorter alone. The `MaxPos = 5` run
predates the current `ParkedDrains`, which it does not check.

| Config | Rows | MaxCrash | MaxGen | MaxPos | States generated | Distinct | Diameter | Time |
|---|---|---|---|---|---|---|---|---|
| `ShmPubsub` | – | – | – | – | 171,651 | 54,878 | 22 | 7 s |
| `PendingSafety` | 1 | 2 | 4 | 4 | 25,495,569 | 6,737,699 | 83 | 4 min 05 s |
| `PendingLiveness` | 1 | 1 | 3 | 4 | 2,664,059 | 768,965 | 67 | 4 min 07 s |
| `PendingLivenessDirect` | 1 | 1 | 3 | 4 | 1,807,270 | 542,305 | 67 | 2 min 39 s |
| `PendingSafety2Row` | 2 | 1 | 3 | 4 | 3,542,117 | 999,297 | 93 | 45 s |
| `PendingSafety` with `MaxPos = 5` | 1 | 2 | 4 | 5 | 41,779,256 | 11,097,404 | 91 | 5 min 57 s |

Two one-off runs back the claims above. Both are `PendingLiveness.cfg` with one
change; neither is in CI.

| Change | Result | States generated | Distinct | Diameter | Time |
|---|---|---|---|---|---|
| `BugWakeBeforeFix = TRUE`, `CollectWake` still on | no error, full exploration: the bug goes unnoticed | 2,323,745 | 677,170 | 65 | 4 min 20 s |
| `WF_vars(ReaderStep)` removed, checking only `ParkedDrains` (and `TypeOK`) | exit 13, violated: the row stays `Armed` while the live reader never steps | 68,353 | 24,605 | – (stopped at the violation) | 4 s |

`PendingSafety2Row.cfg` is meant for nightly CI once `nightly.yml` is on `main`.
Until then no workflow runs it.

## Mutations

Each file in `mutations/` turns on one `Bug*` switch and checks only the property
that must fail. Its bounds and histories are those of the named configuration or
a subset. `check_mutations.sh` also runs each file with its switch set to `FALSE`,
as a negative control, and requires TLC to finish without an error. The controls
use the same bounds as the mutations; nothing is reduced.

| Config | Switch | Based on | Must violate | TLC output |
|---|---|---|---|---|
| `mut_commit_ignores_gen` | `BugCommitIgnoresGen` | Safety | `NoStaleCommit` | exit 12, `Invariant NoStaleCommit is violated.` |
| `mut_release_row_before_cell` | `BugReleaseRowBeforeCell` | Safety | `UnitConservation` | exit 12, `Invariant UnitConservation is violated.` |
| `mut_clear_damaged_row` | `BugClearDamagedRow` | Safety | `DamagedRowPreserved` | exit 12, `Invariant DamagedRowPreserved is violated.` |
| `mut_no_collect_wake_reader` | `BugNoCollectWake` | Liveness | `ReaderWake` | exit 13, `Temporal properties were violated.` |
| `mut_no_collect_wake_space` | `BugNoCollectWake` | Liveness | `SpaceWake` | exit 13, `Temporal properties were violated.` |
| `mut_wake_before_fix` | `BugWakeBeforeFix` | LivenessDirect | `ReaderWake` | exit 13, `Temporal properties were violated.` |
| `mut_no_flush_wake` | `BugNoFlushWake` | LivenessDirect | `ReaderWake` | exit 13, `Temporal properties were violated.` |

TLC 1.7.3 does not name a violated temporal property. `check_mutations.sh`
therefore requires each file to check exactly one property, the one on its
`EXPECT` line, and matches both the message and the exit status. A parse or
configuration error exits with another status and fails the check.

### Negative controls and timing

Measured with `-workers 2` and the default two runs at a time, on 4 of the VM's
cores to match the CI runner's 4 vCPUs. "Distinct" and "Diameter" are the
control's; each control explored its full state space with no errors.

| Config | Mutation | Control | Distinct | Diameter |
|---|---|---|---|---|
| `mut_commit_ignores_gen` | 2 s | 168 s | 6,737,699 | 83 |
| `mut_release_row_before_cell` | 3 s | 164 s | 6,737,699 | 83 |
| `mut_clear_damaged_row` | 1 s | 171 s | 6,737,699 | 83 |
| `mut_no_collect_wake_reader` | 16 s | 19 s | 127,751 | 64 |
| `mut_no_collect_wake_space` | 5 s | 10 s | 54,774 | 68 |
| `mut_wake_before_fix` | 4 s | 10 s | 54,066 | 68 |
| `mut_no_flush_wake` | 4 s | 10 s | 56,072 | 62 |

The whole script took 6 min 8 s, so `timeout-minutes: 15` leaves room for a
runner 2.4 times slower. The runs add up to 9 min 47 s, which is why the script
runs two at a time: one after another they would leave a factor of only 1.5. The
slowest configuration of the `model` job took 4 min 7 s, a factor of 3.6. These
are local times; the hosted runner has not been measured.

## CI

`ci.yml` runs `ShmPubsub`, `PendingSafety`, `PendingLiveness` and
`PendingLivenessDirect` as a matrix, and the mutations with their negative controls in their own job. The
`tla` job passes only if all of them did, so it is the one check to require in
branch protection.
