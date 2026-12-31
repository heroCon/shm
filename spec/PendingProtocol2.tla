--------------------------- MODULE PendingProtocol2 ---------------------------
\* Pending Protocol 2 (Layout 12) of include/shm_pubsub/shm_pubsub.hpp: parked
\* rows, flush and takeover, crash repair, and the reader and space wake words
\* of one durable at-least-once group. Independent of ShmPubsub.tla, whose
\* repair is one atomic step and so cannot crash between a fix and its wake.
\*
\* Atomicity: a step is one shared-memory CAS/store, or several that no other
\* process can tell apart. Wider steps are called out where they appear and are
\* listed in README.md. Memory is sequentially consistent. Waits never time out:
\* a timeout would hide a lost wake.
\*
\* All bounds are action guards, never a CONSTRAINT. At MaxPos the queue counts
\* as full; at MaxGen a row can be neither claimed nor acquired. Every process
\* therefore keeps running at the bounds and still wakes its peers.
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
  Cap,                     \* queue capacity
  Blocks,                  \* message blocks (model values)
  Rows,                    \* pending rows
  MaxCrash,                \* crashes after Init
  MaxGen, MaxPos,          \* bounds on row generations and queue positions
  MaxDamage,               \* rows that may become damaged
  CrashSet,                \* processes that may crash
  Histories,               \* what happened before Init, see below
  OneInitPerHistory,       \* start each history from one block assignment
  EnableCollectWake,       \* collect_locked()'s compensating wake
  BugCommitIgnoresGen, BugReleaseRowBeforeCell, BugNoCollectWake,
  BugWakeBeforeFix, BugNoFlushWake, BugClearDamagedRow

Reader == "reader"         \* endpoint: a group member in wait_take()
Pub    == "publisher"      \* a kBlock publisher in deliver_blocking()
Maint  == "maintainer"     \* a collect_garbage() loop; flushes without a slot
Ghost  == "ghost"          \* a member slot that died before Init

Procs   == {Reader, Pub, Maint}
Actors  == {Reader, Maint}         \* who can flush a row
Members == {Reader, Ghost}         \* whose holds are redelivered
Slots   == {Reader, Pub, Ghost}    \* endpoints with a slot to reclaim
Waiters == {Reader, Pub}           \* Reader: queue.wake, Pub: group.space
RowIds  == 1..Rows

None    == "none"
NoBlock == "noblock"
Tomb    == "tomb"
NoPos   == -1

VARIABLES
  rows,       \* [phase, gen, owner, block, tpos, dmg]
  cells,      \* [seq, val, by]; `by` is the claimer of a claimed cell
  enq, deq,
  units, holders, free,
  pc,         \* main program counter per process
  fpc, loc,   \* flush_row() program counter and local snapshot per actor
  pub,        \* publisher locals [blk, pos]; pos # NoPos: a reserved hole
  mloc,       \* maintainer's repair snapshot [holes, slots, fin]
  waiters, wgen,
  alive, slot, crashes,
  repairPending,
  copies,     \* ghost: value cells published since the row was claimed
  evidence,   \* ghost: the row as it was when it became damaged
  ghost       \* ghost: [stale, dfree]

vars == <<rows, cells, enq, deq, units, holders, free, pc, fpc, loc, pub, mloc,
          waiters, wgen, alive, slot, crashes, repairPending, copies, evidence, ghost>>

qvars == <<cells, enq, deq>>
bvars == <<units, holders, free, ghost>>
wvars == <<waiters, wgen>>
lvars == <<alive, slot, crashes>>
gvars == <<copies, evidence>>

-----------------------------------------------------------------------------
\* Helpers

NilLoc  == [r |-> 0, gen |-> 0, ph |-> None, t |-> NoPos, pos |-> NoPos,
            blk |-> NoBlock, woke |-> FALSE]
NilM    == [holes |-> {}, slots |-> {}, fin |-> {}]
NilPub  == [blk |-> NoBlock, pos |-> NoPos]
EmptyRow == [phase |-> "Empty", gen |-> 0, owner |-> None, block |-> NoBlock,
             tpos |-> NoPos, dmg |-> FALSE]

Cell(p)   == cells[p % Cap]
IsHole(p) == p >= deq /\ p < enq /\ Cell(p).seq = p
\* reserve(): the cell at enqueue_pos is not free yet (or the model's bound).
QueueFull == enq = MaxPos \/ Cell(enq).seq # enq
SpaceFree == ~QueueFull
\* head_ready(): a committed cell, tombstones included.
HeadReady == Cell(deq).seq = deq + 1

ToEmpty(row) == [row EXCEPT !.phase = "Empty", !.owner = None, !.block = NoBlock]
ToArmed(row) == [row EXCEPT !.phase = "Armed", !.owner = None]

\* Installs new block words; a word that reaches zero is pushed on the free
\* list, and pushing a block that is already there is recorded.
SetWords(u, h) ==
  LET zero == {b \in Blocks : u[b] = 0 /\ h[b] = {} /\ (u[b] # units[b] \/ h[b] # holders[b])}
  IN /\ units' = u
     /\ holders' = h
     /\ free' = free \cup zero
     /\ ghost' = [ghost EXCEPT !.dfree = @ \/ (zero \cap free # {})]

\* A registered waiter that is not asleep compares the wake generation when it
\* calls futex_wait(). Each word has one live waiter and only equality with its
\* snapshot matters, so registering resets wgen to 0 and any later wake sets 1.
Registered == {"armed", "head", "claimed", "tombwake", "presleep"}

\* Publisher::wake() / wake_space(): nothing without waiters; otherwise bump
\* the generation and wake every sleeper. A dead waiter stays counted but is
\* not asleep. The sleeper's own fetch_sub is merged into the wake.
WakePc(S, f) == [x \in Procs |-> IF x \in S /\ waiters[x] > 0 /\ f[x] = "asleep"
                                 THEN "run" ELSE f[x]]
WakeWaiters(S, n) == [x \in Waiters |-> IF x \in S /\ n[x] > 0 /\ pc[x] = "asleep"
                                        THEN n[x] - 1 ELSE n[x]]
WakeGen(S) == [x \in Waiters |-> IF x \in S /\ waiters[x] > 0 /\ pc[x] \in Registered
                                 THEN 1 ELSE wgen[x]]

-----------------------------------------------------------------------------
\* Initial states: what an earlier, already dead process left behind. They do
\* not count against MaxCrash.
\*   clean    nothing.
\*   held     a member died holding a block while the queue was full, the case
\*            requeue_held() parks. The queue is a message and a tombstone.
\*   flusher  a maintainer died between reserving a cell and committing the row;
\*            its repair request is still pending.
\*   claimed  a member died after claiming a tombstone and before releasing it.

\* For configurations without SYMMETRY. Every behaviour is a renaming of one that
\* starts from the chosen blocks, and Next, the fairness and the properties do
\* not name blocks, so nothing is lost, liveness included.
Starting(S) == IF OneInitPerHistory THEN {CHOOSE b \in S : TRUE} ELSE S

Fresh == [i \in 0..Cap-1 |-> [seq |-> i, val |-> Tomb, by |-> None]]

InitCommon ==
  /\ pc = [x \in Procs |-> IF x = Reader THEN "run" ELSE "idle"]
  /\ fpc = [a \in Actors |-> None]
  /\ loc = [a \in Actors |-> NilLoc]
  /\ pub = NilPub
  /\ mloc = NilM
  /\ waiters = [w \in Waiters |-> 0]
  /\ wgen = [w \in Waiters |-> 0]
  /\ alive = [x \in Procs |-> TRUE]
  /\ crashes = 0
  /\ copies = [r \in RowIds |-> 0]
  /\ evidence = [r \in RowIds |-> EmptyRow]
  /\ ghost = [stale |-> FALSE, dfree |-> FALSE]

SlotsWith(g) == [x \in Slots |-> IF x = Ghost THEN g ELSE "active"]

InitClean ==
  /\ rows = [r \in RowIds |-> EmptyRow]
  /\ cells = Fresh /\ enq = 0 /\ deq = 0
  /\ units = [b \in Blocks |-> 0] /\ holders = [b \in Blocks |-> {}] /\ free = Blocks
  /\ slot = SlotsWith("free") /\ repairPending = 0

InitHeld ==
  \E b \in Starting(Blocks) : \E c \in Starting(Blocks \ {b}) :
    /\ rows = [r \in RowIds |-> EmptyRow]
    /\ cells = [i \in 0..Cap-1 |-> [seq |-> i + 1, val |-> IF i = 0 THEN c ELSE Tomb, by |-> None]]
    /\ enq = Cap /\ deq = 0
    /\ units = [x \in Blocks |-> IF x = c THEN 1 ELSE 0]
    /\ holders = [x \in Blocks |-> IF x = b THEN {Ghost} ELSE {}]
    /\ free = Blocks \ {b, c}
    /\ slot = SlotsWith("resolved") /\ repairPending = 0

InitFlusher ==
  \E b \in Starting(Blocks) :
    /\ rows = [r \in RowIds |-> IF r = 1
                 THEN [EmptyRow EXCEPT !.phase = "Flushing", !.gen = 2, !.owner = Maint, !.block = b]
                 ELSE EmptyRow]
    /\ cells = Fresh /\ enq = 1 /\ deq = 0
    /\ units = [x \in Blocks |-> IF x = b THEN 1 ELSE 0]
    /\ holders = [x \in Blocks |-> {}] /\ free = Blocks \ {b}
    /\ slot = SlotsWith("free") /\ repairPending = 1

InitClaimed ==
  \E b \in Starting(Blocks) :
    /\ rows = [r \in RowIds |-> EmptyRow]
    /\ cells = [i \in 0..Cap-1 |-> [seq |-> i + 1, val |-> IF i = 1 THEN b ELSE Tomb,
                                    by |-> IF i = 0 THEN Ghost ELSE None]]
    /\ enq = Cap /\ deq = 1
    /\ units = [x \in Blocks |-> IF x = b THEN 1 ELSE 0]
    /\ holders = [x \in Blocks |-> {}] /\ free = Blocks \ {b}
    /\ slot = SlotsWith("dead") /\ repairPending = 0

Init ==
  /\ InitCommon
  /\ \/ "clean" \in Histories /\ InitClean
     \/ "held" \in Histories /\ InitHeld
     \/ "flusher" \in Histories /\ InitFlusher
     \/ "claimed" \in Histories /\ InitClaimed

-----------------------------------------------------------------------------
\* flush_pending() and flush_row(), run by the reader inside take() and by the
\* maintainer inside collect_garbage()/recover().

Mine(a) == LET row == rows[loc[a].r] IN row.phase = "Flushing" /\ row.gen = loc[a].gen
FlushCan(row) ==
  /\ ~row.dmg
  /\ \/ row.phase \in {"Armed", "Flushing"} /\ row.gen < MaxGen
     \/ row.phase = "Committed"

\* The maintainer withdraws its repair request when the flush is over.
FlushDone(a, f) ==
  /\ fpc' = [fpc EXCEPT ![a] = None]
  /\ loc' = [loc EXCEPT ![a] = NilLoc]
  /\ pc' = [f EXCEPT ![a] = IF a = Reader THEN "head" ELSE "decide"]
  /\ repairPending' = IF a = Maint THEN repairPending - 1 ELSE repairPending

\* On to the next row; after the last one, or when the queue is full, wake if
\* any row was queued or withdrawn.
FlushNext(a, woke, stop) ==
  LET w == woke \/ loc[a].woke IN
  IF ~stop /\ loc[a].r < Rows
    THEN /\ fpc' = [fpc EXCEPT ![a] = "load"]
         /\ loc' = [loc EXCEPT ![a] = [NilLoc EXCEPT !.r = loc[a].r + 1, !.woke = w]]
         /\ UNCHANGED <<pc, repairPending>>
    ELSE IF w /\ ~BugNoFlushWake
      THEN /\ fpc' = [fpc EXCEPT ![a] = "wake"]
           /\ loc' = [loc EXCEPT ![a] = NilLoc]
           /\ UNCHANGED <<pc, repairPending>>
      ELSE FlushDone(a, pc)

FlushGoto(a, to) == fpc' = [fpc EXCEPT ![a] = to] /\ UNCHANGED <<pc, repairPending>>

\* Reads the state word and validates the cell before anything is written.
FlushLoad(a) ==
  /\ fpc[a] = "load"
  /\ LET r == loc[a].r
         row == rows[r] IN
     IF BugClearDamagedRow /\ row.dmg
       THEN \* Before PR-0.6: the row is dropped and its unit released.
            /\ rows' = [rows EXCEPT ![r] = [ToEmpty(row) EXCEPT !.dmg = FALSE]]
            /\ SetWords([units EXCEPT ![row.block] = @ - 1], holders)
            /\ FlushNext(a, FALSE, FALSE)
       ELSE /\ IF FlushCan(row)
                 THEN /\ FlushGoto(a, "cas")
                      /\ loc' = [loc EXCEPT ![a].gen = row.gen, ![a].ph = row.phase,
                                            ![a].blk = row.block]
                 ELSE FlushNext(a, FALSE, FALSE)
            /\ UNCHANGED <<rows, bvars>>
  /\ UNCHANGED <<qvars, pub, mloc, wvars, lvars, gvars>>

Loaded(a) == LET row == rows[loc[a].r] IN row.phase = loc[a].ph /\ row.gen = loc[a].gen

\* Armed or Flushing -> Flushing with a new generation; takes over any executor.
FlushAcquire(a) ==
  /\ fpc[a] = "cas" /\ loc[a].ph # "Committed" /\ Loaded(a)
  /\ rows' = [rows EXCEPT ![loc[a].r].phase = "Flushing", ![loc[a].r].gen = @ + 1,
                          ![loc[a].r].owner = a]
  /\ loc' = [loc EXCEPT ![a].gen = @ + 1, ![a].ph = None]
  /\ FlushGoto(a, "check")
  /\ UNCHANGED <<qvars, bvars, pub, mloc, wvars, lvars, gvars>>

FlushAcquireLost(a) ==
  /\ fpc[a] = "cas" /\ loc[a].ph # "Committed" /\ ~Loaded(a)
  /\ FlushNext(a, FALSE, FALSE)
  /\ UNCHANGED <<rows, qvars, bvars, pub, mloc, wvars, lvars, gvars>>

\* help_finish(): a Committed row whose cell is no longer a hole is retired. It
\* reports "queued" even when another process retired the row first.
CanFinish(r) == rows[r].phase = "Committed" /\ ~rows[r].dmg /\ rows[r].tpos < enq
                /\ Cell(rows[r].tpos).seq # rows[r].tpos

HelpFinish(a) ==
  /\ fpc[a] = "cas" /\ loc[a].ph = "Committed"
  /\ LET r == loc[a].r IN
     IF ~Loaded(a)
       THEN rows' = rows /\ FlushNext(a, TRUE, FALSE)
       ELSE IF CanFinish(r)
         THEN rows' = [rows EXCEPT ![r] = ToEmpty(@)] /\ FlushNext(a, TRUE, FALSE)
         ELSE rows' = rows /\ FlushNext(a, FALSE, FALSE)
  /\ UNCHANGED <<qvars, bvars, pub, mloc, wvars, lvars, gvars>>

\* Loads the ticket and rechecks the state word. One step: the recheck only
\* passes if the row was ours at the earlier load too.
FlushCheck(a) ==
  /\ fpc[a] = "check"
  /\ IF Mine(a)
       THEN loc' = [loc EXCEPT ![a].t = rows[loc[a].r].tpos] /\ FlushGoto(a, "reserve")
       ELSE FlushNext(a, FALSE, FALSE)
  /\ UNCHANGED <<rows, qvars, bvars, pub, mloc, wvars, lvars, gvars>>

Reserve(a) ==
  /\ fpc[a] = "reserve"
  /\ IF QueueFull
       THEN /\ loc' = [loc EXCEPT ![a].t = NoPos, ![a].blk = NoBlock]
            /\ FlushGoto(a, "rollback") /\ UNCHANGED enq
       ELSE /\ enq' = enq + 1
            /\ loc' = [loc EXCEPT ![a].pos = enq]
            /\ FlushGoto(a, "ticket")
  /\ UNCHANGED <<rows, cells, deq, bvars, pub, mloc, wvars, lvars, gvars>>

\* Locals are reset once the code no longer reads them, to merge equal states.
Withdrawn(a) == [loc EXCEPT ![a] = [NilLoc EXCEPT !.r = loc[a].r, !.pos = loc[a].pos,
                                                  !.woke = loc[a].woke]]

\* The ticket CAS loop of decide(). A stale executor may still win this CAS;
\* the new owner's own CAS then fails, reloads and overwrites it.
InstallTicket(a) ==
  /\ fpc[a] = "ticket"
  /\ LET r == loc[a].r IN
     IF rows[r].tpos = loc[a].t
       THEN /\ rows' = [rows EXCEPT ![r].tpos = loc[a].pos]
            /\ loc' = [loc EXCEPT ![a].t = NoPos]
            /\ FlushGoto(a, "commit")
       ELSE /\ rows' = rows
            /\ IF Mine(a)
                 THEN loc' = [loc EXCEPT ![a].t = rows[r].tpos] /\ FlushGoto(a, "ticket")
                 ELSE loc' = Withdrawn(a) /\ FlushGoto(a, "withdraw")
  /\ UNCHANGED <<qvars, bvars, pub, mloc, wvars, lvars, gvars>>

CommitRow(a) ==
  /\ fpc[a] = "commit"
  /\ LET r == loc[a].r
         ok == IF BugCommitIgnoresGen THEN rows[r].phase = "Flushing" ELSE Mine(a) IN
     IF ok
       THEN /\ rows' = [rows EXCEPT ![r].phase = "Committed"]
            /\ ghost' = [ghost EXCEPT !.stale = @ \/ rows[r].gen # loc[a].gen]
            /\ FlushGoto(a, IF BugReleaseRowBeforeCell THEN "clear" ELSE "publish")
            /\ UNCHANGED loc
       ELSE /\ UNCHANGED <<rows, ghost>>
            /\ loc' = Withdrawn(a) /\ FlushGoto(a, "withdraw")
  /\ UNCHANGED <<qvars, units, holders, free, pub, mloc, wvars, lvars, gvars>>

\* MpmcQueue::commit() stores the value and then the sequence; nobody reads the
\* value before the sequence, so it is one step.
FillCell(p, v) == cells' = [cells EXCEPT ![p % Cap] = [seq |-> p + 1, val |-> v, by |-> None]]

PublishCell(a) ==
  /\ fpc[a] = "publish"
  /\ FillCell(loc[a].pos, loc[a].blk)
  /\ copies' = [copies EXCEPT ![loc[a].r] = IF @ < 2 THEN @ + 1 ELSE @]
  /\ IF BugReleaseRowBeforeCell THEN FlushNext(a, TRUE, FALSE)
                                ELSE /\ FlushGoto(a, "clear")
                                     /\ loc' = [loc EXCEPT ![a].pos = NoPos, ![a].blk = NoBlock]
  /\ UNCHANGED <<rows, enq, deq, bvars, pub, mloc, wvars, lvars, evidence>>

\* Another process may already have finished the row through help_finish().
ClearRow(a) ==
  /\ fpc[a] = "clear"
  /\ LET r == loc[a].r
         ok == rows[r].phase = "Committed" /\ rows[r].gen = loc[a].gen IN
     rows' = IF ok THEN [rows EXCEPT ![r] = ToEmpty(@)] ELSE rows
  /\ IF BugReleaseRowBeforeCell THEN FlushGoto(a, "publish") /\ UNCHANGED loc
                                ELSE FlushNext(a, TRUE, FALSE)
  /\ UNCHANGED <<qvars, bvars, pub, mloc, wvars, lvars, gvars>>

\* The executor lost its row after reserving: the cell becomes a tombstone.
Withdraw(a) ==
  /\ fpc[a] = "withdraw"
  /\ FillCell(loc[a].pos, Tomb)
  /\ FlushNext(a, TRUE, FALSE)
  /\ UNCHANGED <<rows, enq, deq, bvars, pub, mloc, wvars, lvars, gvars>>

\* Full queue: back to Armed, keeping the new generation. If the row was lost
\* meanwhile and is Committed, try to finish it.
RollbackFull(a) ==
  /\ fpc[a] = "rollback"
  /\ LET r == loc[a].r IN
     IF Mine(a)
       THEN rows' = [rows EXCEPT ![r] = ToArmed(@)] /\ FlushNext(a, FALSE, TRUE)
       ELSE IF CanFinish(r)
         THEN rows' = [rows EXCEPT ![r] = ToEmpty(@)] /\ FlushNext(a, TRUE, FALSE)
         ELSE rows' = rows /\ FlushNext(a, FALSE, FALSE)
  /\ UNCHANGED <<qvars, bvars, pub, mloc, wvars, lvars, gvars>>

FlushWake(a) ==
  /\ fpc[a] = "wake"
  /\ FlushDone(a, WakePc({Reader}, pc))
  /\ waiters' = WakeWaiters({Reader}, waiters)
  /\ wgen' = WakeGen({Reader})
  /\ UNCHANGED <<rows, qvars, bvars, pub, mloc, lvars, gvars>>

FlushStep(a) ==
  \/ FlushLoad(a) \/ FlushAcquire(a) \/ FlushAcquireLost(a) \/ HelpFinish(a)
  \/ FlushCheck(a) \/ Reserve(a) \/ InstallTicket(a) \/ CommitRow(a)
  \/ PublishCell(a) \/ ClearRow(a) \/ Withdraw(a) \/ RollbackFull(a) \/ FlushWake(a)

-----------------------------------------------------------------------------
\* Reader: wait_take(). The unregistered first take() is left out: the second,
\* registered one performs the same steps.

RegisterReader ==
  /\ pc[Reader] = "run"
  /\ waiters' = [waiters EXCEPT ![Reader] = @ + 1]
  /\ wgen' = [wgen EXCEPT ![Reader] = 0]
  /\ pc' = [pc EXCEPT ![Reader] = "armed"]
  /\ fpc' = [fpc EXCEPT ![Reader] = "load"]
  /\ loc' = [loc EXCEPT ![Reader] = [NilLoc EXCEPT !.r = 1]]
  /\ UNCHANGED <<rows, qvars, bvars, pub, mloc, lvars, repairPending, gvars>>

\* head_ready() and try_claim(), after the flush scan of the same take().
RecheckReader ==
  /\ pc[Reader] = "head"
  /\ IF HeadReady
       THEN /\ cells' = [cells EXCEPT ![deq % Cap].by = Reader]
            /\ deq' = deq + 1
            /\ pc' = [pc EXCEPT ![Reader] = "claimed"]
       ELSE UNCHANGED <<cells, deq>> /\ pc' = [pc EXCEPT ![Reader] = "presleep"]
  /\ UNCHANGED <<rows, enq, bvars, fpc, loc, pub, mloc, wvars, lvars, repairPending, gvars>>

\* futex_wait(): sleeps only if the generation is still the one read.
SleepOn(w, retry) ==
  /\ pc[w] = "presleep"
  /\ IF wgen[w] = 0
       THEN pc' = [pc EXCEPT ![w] = "asleep"] /\ UNCHANGED wvars
       ELSE /\ pc' = [pc EXCEPT ![w] = retry]
            /\ waiters' = [waiters EXCEPT ![w] = @ - 1]
            /\ wgen' = [wgen EXCEPT ![w] = 0]
  /\ UNCHANGED <<rows, qvars, bvars, fpc, loc, pub, mloc, lvars, repairPending, gvars>>
SleepReader == SleepOn(Reader, "run")

ReaderCell == CHOOSE i \in 0..Cap-1 : cells[i].by = Reader
ReleaseCell(i) == [cells[i] EXCEPT !.seq = @ - 1 + Cap, !.val = Tomb, !.by = None]

TakeTombstone ==
  /\ pc[Reader] = "claimed" /\ cells[ReaderCell].val = Tomb
  /\ cells' = [cells EXCEPT ![ReaderCell] = ReleaseCell(ReaderCell)]
  /\ pc' = [pc EXCEPT ![Reader] = "tombwake"]
  /\ UNCHANGED <<rows, enq, deq, bvars, fpc, loc, pub, mloc, wvars, lvars, repairPending, gvars>>

\* Queue unit -> holder bit in one CAS. Leaving wait_take() (waiters - 1) is
\* merged here.
TakeConvert ==
  /\ pc[Reader] = "claimed" /\ cells[ReaderCell].val # Tomb
  /\ LET b == cells[ReaderCell].val IN
     SetWords([units EXCEPT ![b] = @ - 1], [holders EXCEPT ![b] = @ \cup {Reader}])
  /\ waiters' = [waiters EXCEPT ![Reader] = @ - 1]
  /\ wgen' = [wgen EXCEPT ![Reader] = 0]
  /\ pc' = [pc EXCEPT ![Reader] = "converted"]
  /\ UNCHANGED <<rows, qvars, fpc, loc, pub, mloc, lvars, repairPending, gvars>>

TakeRelease ==
  /\ pc[Reader] = "converted"
  /\ cells' = [cells EXCEPT ![ReaderCell] = ReleaseCell(ReaderCell)]
  /\ pc' = [pc EXCEPT ![Reader] = "takewake"]
  /\ UNCHANGED <<rows, enq, deq, bvars, fpc, loc, pub, mloc, wvars, lvars, repairPending, gvars>>

TakeWakeSpace ==
  /\ pc[Reader] \in {"tombwake", "takewake"}
  /\ pc' = [WakePc({Pub}, pc) EXCEPT
              ![Reader] = IF pc[Reader] = "tombwake" THEN "head" ELSE "holding"]
  /\ waiters' = WakeWaiters({Pub}, waiters)
  /\ wgen' = WakeGen({Pub})
  /\ UNCHANGED <<rows, qvars, bvars, fpc, loc, pub, mloc, lvars, repairPending, gvars>>

ReleaseLoan ==
  /\ pc[Reader] = "holding"
  /\ SetWords(units, [b \in Blocks |-> holders[b] \ {Reader}])
  /\ pc' = [pc EXCEPT ![Reader] = "run"]
  /\ UNCHANGED <<rows, qvars, fpc, loc, pub, mloc, wvars, lvars, repairPending, gvars>>

ReaderStep ==
  \/ RegisterReader \/ FlushStep(Reader) \/ RecheckReader \/ SleepReader
  \/ TakeTombstone \/ TakeConvert \/ TakeRelease \/ TakeWakeSpace \/ ReleaseLoan

-----------------------------------------------------------------------------
\* Publisher: a loan, then deliver_blocking().

PubLoan ==
  /\ pc[Pub] = "idle"
  /\ \E b \in free :
       /\ free' = free \ {b}
       /\ holders' = [holders EXCEPT ![b] = {Pub}]
       /\ pub' = [NilPub EXCEPT !.blk = b]
  /\ pc' = [pc EXCEPT ![Pub] = "run"]
  /\ UNCHANGED <<rows, qvars, units, ghost, fpc, loc, mloc, wvars, lvars, repairPending, gvars>>

RegisterPub ==
  /\ pc[Pub] = "run"
  /\ waiters' = [waiters EXCEPT ![Pub] = @ + 1]
  /\ wgen' = [wgen EXCEPT ![Pub] = 0]
  /\ pc' = [pc EXCEPT ![Pub] = "armed"]
  /\ UNCHANGED <<rows, qvars, bvars, fpc, loc, pub, mloc, lvars, repairPending, gvars>>

\* deliver(): adds the unit and reserves; a full queue takes the unit back. The
\* unit and the reservation are one step.
RecheckPub ==
  /\ pc[Pub] = "armed"
  /\ IF QueueFull
       THEN /\ pc' = [pc EXCEPT ![Pub] = "presleep"]
            /\ UNCHANGED <<enq, units, pub>>
       ELSE /\ pc' = [pc EXCEPT ![Pub] = "hole"]
            /\ units' = [units EXCEPT ![pub.blk] = @ + 1]
            /\ pub' = [pub EXCEPT !.pos = enq]
            /\ enq' = enq + 1
  /\ UNCHANGED <<rows, cells, deq, holders, free, ghost, fpc, loc, mloc, wvars, lvars,
                 repairPending, gvars>>

SleepPub == SleepOn(Pub, "run")

PubCommit ==
  /\ pc[Pub] = "hole"
  /\ FillCell(pub.pos, pub.blk)
  /\ pub' = [pub EXCEPT !.pos = NoPos]
  /\ pc' = [pc EXCEPT ![Pub] = "pubwake"]
  /\ UNCHANGED <<rows, enq, deq, bvars, fpc, loc, mloc, wvars, lvars, repairPending, gvars>>

\* Leaves the wait, wakes a reader and drops the publisher's own holder bit.
PubWake ==
  /\ pc[Pub] = "pubwake"
  /\ pc' = [WakePc({Reader}, pc) EXCEPT ![Pub] = "idle"]
  /\ waiters' = WakeWaiters({Reader}, [waiters EXCEPT ![Pub] = @ - 1])
  /\ wgen' = [WakeGen({Reader}) EXCEPT ![Pub] = 0]
  /\ SetWords(units, [b \in Blocks |-> holders[b] \ {Pub}])
  /\ pub' = NilPub
  /\ UNCHANGED <<rows, qvars, fpc, loc, mloc, lvars, repairPending, gvars>>

PubStep == RegisterPub \/ RecheckPub \/ SleepPub \/ PubCommit \/ PubWake

-----------------------------------------------------------------------------
\* Maintainer: one collect_locked() pass after another:
\*   idle: reclaim dead slots -> flush parked rows -> repair if requested,
\*   otherwise the compensating wake -> idle.
\* A dead slot goes "dead" -> "resolved" (its cells are resolved, a hold may
\* remain) -> "free".

OwnedRows(x) == {r \in RowIds : rows[r].owner = x /\ rows[r].phase \in {"Claimed", "Published"}}
HasHold(x) == \E b \in Blocks : x \in holders[b]
EmptyRows == {r \in RowIds : rows[r].phase = "Empty" /\ rows[r].gen < MaxGen}

ParksToResume == {x \in Members : slot[x] \in {"dead", "resolved"} /\ OwnedRows(x) # {}}
DeadSlots == {x \in Slots : slot[x] = "dead"}
HoldsToMove == {x \in Members : slot[x] = "resolved" /\ HasHold(x)}
CanMoveHold == HoldsToMove # {} /\ (~QueueFull \/ EmptyRows # {})
NeedReclaim == ParksToResume # {} \/ DeadSlots # {} \/ CanMoveHold

\* has_flushable(); a row at MaxGen is beyond the model's bound.
HasFlushable == \E r \in RowIds : IF rows[r].phase = "Committed" THEN CanFinish(r)
                                                                  ELSE FlushCan(rows[r])

AtReclaim == pc[Maint] = "idle"
AtFlush   == pc[Maint] = "idle" /\ ~NeedReclaim
AtDecide  == pc[Maint] = "decide" \/ (AtFlush /\ ~HasFlushable)

MGoto(to) == pc' = [pc EXCEPT ![Maint] = to]

\* resume_parks(): a Claimed row, or a Published row whose holder bit is still
\* set, goes back to Empty; a Published row whose bit is gone owns its unit.
ResumeParks ==
  /\ AtReclaim
  /\ \E x \in ParksToResume :
       LET armed == {r \in OwnedRows(x) : rows[r].phase = "Published"
                                          /\ x \notin holders[rows[r].block]} IN
       /\ rows' = [r \in RowIds |-> IF r \in armed THEN ToArmed(rows[r])
                                    ELSE IF r \in OwnedRows(x) THEN ToEmpty(rows[r])
                                    ELSE rows[r]]
       /\ slot' = [slot EXCEPT ![x] = IF @ = "resolved" /\ ~HasHold(x) THEN "free" ELSE @]
  /\ MGoto("fixed")
  /\ UNCHANGED <<qvars, bvars, fpc, loc, pub, mloc, wvars, alive, crashes, repairPending, gvars>>

AtMoveHold(x, b) ==
  /\ AtReclaim /\ ParksToResume = {} /\ DeadSlots = {}
  /\ x \in HoldsToMove /\ x \in holders[b]

\* requeue_held(), queue not full: redeliver() adds a unit and queues the block
\* (one step here), then clears the holder bit. A crash in between duplicates.
Redeliver ==
  /\ \E x \in Members, b \in Blocks :
       /\ AtMoveHold(x, b) /\ ~QueueFull
       /\ units' = [units EXCEPT ![b] = @ + 1]
       /\ FillCell(enq, b)
       /\ enq' = enq + 1
       /\ mloc' = [NilM EXCEPT !.slots = {x}]
  /\ MGoto("requeued")
  /\ UNCHANGED <<rows, deq, holders, free, ghost, fpc, loc, pub, wvars, lvars, repairPending, gvars>>

RedeliverClear ==
  /\ pc[Maint] = "requeued"
  /\ SetWords(units, [b \in Blocks |-> holders[b] \ mloc.slots])
  /\ slot' = [x \in Slots |-> IF x \in mloc.slots THEN "free" ELSE slot[x]]
  /\ mloc' = NilM
  /\ MGoto("fixed")
  /\ UNCHANGED <<rows, qvars, fpc, loc, pub, wvars, alive, crashes, repairPending, gvars>>

\* requeue_held(), queue full: park_loan().
ParkClaim ==
  /\ QueueFull /\ EmptyRows # {}
  /\ LET r == CHOOSE q \in EmptyRows : \A o \in EmptyRows : q <= o IN
     \E x \in Members, b \in Blocks :
       /\ AtMoveHold(x, b)
       /\ rows' = [rows EXCEPT ![r].phase = "Claimed", ![r].gen = @ + 1, ![r].owner = x]
       /\ loc' = [loc EXCEPT ![Maint] = [NilLoc EXCEPT !.r = r, !.blk = b]]
       /\ copies' = [copies EXCEPT ![r] = 0]
  /\ MGoto("claimed")
  /\ UNCHANGED <<qvars, bvars, fpc, pub, mloc, wvars, lvars, repairPending, evidence>>

\* Stores the cell word and publishes it. A death between the two leaves a
\* Claimed row, whose cell nobody reads.
ParkPublish ==
  /\ pc[Maint] = "claimed"
  /\ rows' = [rows EXCEPT ![loc[Maint].r].phase = "Published", ![loc[Maint].r].block = loc[Maint].blk]
  /\ MGoto("published")
  /\ UNCHANGED <<qvars, bvars, fpc, loc, pub, mloc, wvars, lvars, repairPending, gvars>>

\* convert_hold_to_unit()
ParkConvert ==
  /\ pc[Maint] = "published"
  /\ LET b == loc[Maint].blk IN
     SetWords([units EXCEPT ![b] = @ + 1],
              [holders EXCEPT ![b] = @ \ {rows[loc[Maint].r].owner}])
  /\ MGoto("accounted")
  /\ UNCHANGED <<rows, qvars, fpc, loc, pub, mloc, wvars, lvars, repairPending, gvars>>

\* Arms the row, forgets the loan and frees the slot.
ParkArm ==
  /\ pc[Maint] = "accounted"
  /\ rows' = [rows EXCEPT ![loc[Maint].r] = ToArmed(@)]
  /\ slot' = [slot EXCEPT ![rows[loc[Maint].r].owner] = "free"]
  /\ loc' = [loc EXCEPT ![Maint] = NilLoc]
  /\ MGoto("fixed")
  /\ UNCHANGED <<qvars, bvars, fpc, pub, mloc, wvars, alive, crashes, repairPending, gvars>>

\* flush_for_collect(): the repair request outlives a flusher that dies.
FlushStart ==
  /\ AtFlush /\ HasFlushable
  /\ repairPending' = repairPending + 1
  /\ MGoto("flushing")
  /\ fpc' = [fpc EXCEPT ![Maint] = "load"]
  /\ loc' = [loc EXCEPT ![Maint] = [NilLoc EXCEPT !.r = 1]]
  /\ UNCHANGED <<rows, qvars, bvars, pub, mloc, wvars, lvars, gvars>>

\* resolve_queues() for a dead slot and repair() for a request, as one pass.
RepairWanted == \/ AtReclaim /\ ParksToResume = {} /\ DeadSlots # {}
                \/ AtDecide /\ repairPending > 0

\* No live endpoint is inside an operation: every hole and every claim of a
\* dead slot was left by a dead process.
LiveIdle ==
  /\ fpc[Reader] \in {None, "load", "cas"}
  /\ pc[Reader] \notin {"claimed", "tombwake", "converted"}
  /\ pc[Pub] # "hole"

Damaged == \E r \in RowIds : rows[r].dmg

RepairScan ==
  /\ RepairWanted /\ LiveIdle /\ (DeadSlots # {} \/ ~Damaged)
  /\ mloc' = [holes |-> {p \in 0..MaxPos-1 : IsHole(p)}, slots |-> DeadSlots,
              fin |-> {r \in RowIds : CanFinish(r)}]
  /\ MGoto("scanned")
  /\ UNCHANGED <<rows, qvars, bvars, fpc, loc, pub, wvars, lvars, repairPending, gvars>>

\* kBusy (a live endpoint is mid-operation) and kCorrupted (a damaged row):
\* nothing is changed and the request stays, but every return path wakes.
RepairRefused ==
  /\ RepairWanted /\ ~(LiveIdle /\ (DeadSlots # {} \/ ~Damaged))
  /\ MGoto("fixed")
  /\ UNCHANGED <<rows, qvars, bvars, fpc, loc, pub, mloc, wvars, lvars, repairPending, gvars>>

\* A Committed row that names an abandoned hole goes back to Armed before the
\* hole becomes a tombstone; one whose cell was committed is finished.
RepairRearm ==
  /\ pc[Maint] = "scanned"
  /\ rows' = [r \in RowIds |->
                IF rows[r].phase = "Committed" /\ rows[r].tpos \in mloc.holes THEN ToArmed(rows[r])
                ELSE IF rows[r].phase = "Committed" /\ r \in mloc.fin THEN ToEmpty(rows[r])
                ELSE rows[r]]
  /\ IF BugWakeBeforeFix
       THEN /\ pc' = [WakePc(Waiters, pc) EXCEPT ![Maint] = "rearmed"]
            /\ waiters' = WakeWaiters(Waiters, waiters)
            /\ wgen' = WakeGen(Waiters)
       ELSE MGoto("rearmed") /\ UNCHANGED wvars
  /\ mloc' = [mloc EXCEPT !.fin = {}]
  /\ UNCHANGED <<qvars, bvars, fpc, loc, pub, lvars, repairPending, gvars>>

\* Holes become tombstones. Claims of the dead slots are released; a unit that
\* was not converted moves onto the dead member's holder bit (park_claimed()),
\* to be redelivered. A dead publisher loses its bit and the unit of its hole.
RepairFix ==
  /\ pc[Maint] = "rearmed"
  /\ LET S == mloc.slots
         dead(i) == cells[i].by \in S
         moved(b) == {i \in 0..Cap-1 : dead(i) /\ cells[i].val = b /\ cells[i].by \notin holders[b]}
         h == [b \in Blocks |-> (holders[b] \cup {cells[i].by : i \in moved(b)}) \ (S \cap {Pub})]
         u == [b \in Blocks |-> units[b] - Cardinality(moved(b))
                 - (IF Pub \in S /\ pub.pos # NoPos /\ pub.blk = b THEN 1 ELSE 0)]
     IN /\ cells' = [i \in 0..Cap-1 |->
                       IF dead(i) THEN ReleaseCell(i)
                       ELSE IF cells[i].seq \in mloc.holes /\ cells[i].seq % Cap = i
                               /\ IsHole(cells[i].seq)
                         THEN [seq |-> cells[i].seq + 1, val |-> Tomb, by |-> None]
                       ELSE cells[i]]
        /\ SetWords(u, h)
        /\ slot' = [x \in Slots |-> IF x \notin S THEN slot[x]
                                    ELSE IF \E b \in Blocks : x \in h[b] THEN "resolved" ELSE "free"]
        /\ pub' = IF Pub \in S THEN NilPub ELSE pub
  /\ repairPending' = IF Damaged THEN repairPending ELSE 0
  /\ mloc' = NilM
  /\ MGoto(IF BugWakeBeforeFix THEN "idle" ELSE "fixed")
  /\ UNCHANGED <<rows, enq, deq, fpc, loc, wvars, alive, crashes, gvars>>

\* wake_after_recovery(): readers first, then space waiters.
WakeBoth(from, w, to) ==
  /\ pc[Maint] = from
  /\ pc' = [WakePc({w}, pc) EXCEPT ![Maint] = to]
  /\ waiters' = WakeWaiters({w}, waiters)
  /\ wgen' = WakeGen({w})
  /\ UNCHANGED <<rows, qvars, bvars, fpc, loc, pub, mloc, lvars, repairPending, gvars>>
RepairWake == WakeBoth("fixed", Reader, "waking") \/ WakeBoth("waking", Pub, "idle")

\* collect_locked()'s else branch. One step: a crash inside it is followed by
\* another complete one.
CollectWake ==
  /\ AtDecide /\ repairPending = 0 /\ ~(pc[Maint] = "idle" /\ NeedReclaim)
  /\ IF EnableCollectWake /\ ~BugNoCollectWake
       THEN /\ pc' = [WakePc(Waiters, pc) EXCEPT ![Maint] = "idle"]
            /\ waiters' = WakeWaiters(Waiters, waiters)
            /\ wgen' = WakeGen(Waiters)
       ELSE MGoto("idle") /\ UNCHANGED wvars
  /\ UNCHANGED <<rows, qvars, bvars, fpc, loc, pub, mloc, lvars, repairPending, gvars>>

MaintStep ==
  \/ ResumeParks \/ Redeliver \/ RedeliverClear
  \/ ParkClaim \/ ParkPublish \/ ParkConvert \/ ParkArm
  \/ FlushStart \/ FlushStep(Maint)
  \/ RepairScan \/ RepairRefused \/ RepairRearm \/ RepairFix \/ RepairWake
  \/ CollectWake

-----------------------------------------------------------------------------
\* Faults

\* SIGKILL. A dead process is not asleep, but its waiter count stays. So does a
\* dead maintainer's repair request; the count is capped at 1 because only zero
\* or nonzero matters: a live flush withdraws just its own request, and a
\* repair clears them all.
Crash(x) ==
  /\ x \in CrashSet /\ alive[x] /\ crashes < MaxCrash
  /\ crashes' = crashes + 1
  /\ alive' = [alive EXCEPT ![x] = FALSE]
  /\ pc' = [pc EXCEPT ![x] = "dead"]
  /\ fpc' = [a \in Actors |-> IF a = x THEN None ELSE fpc[a]]
  /\ loc' = [a \in Actors |-> IF a = x THEN NilLoc ELSE loc[a]]
  /\ wgen' = [w \in Waiters |-> IF w = x THEN 0 ELSE wgen[w]]
  /\ mloc' = IF x = Maint THEN NilM ELSE mloc
  /\ slot' = [s \in Slots |-> IF s = x THEN "dead" ELSE slot[s]]
  /\ repairPending' = IF x = Maint /\ repairPending > 1 THEN 1 ELSE repairPending
  /\ UNCHANGED <<rows, qvars, bvars, pub, waiters, gvars>>

\* A replacement joins the slot once it is reclaimed. It inherits nothing.
Restart(x) ==
  /\ ~alive[x]
  /\ x \in Slots => slot[x] = "free"
  /\ alive' = [alive EXCEPT ![x] = TRUE]
  /\ pc' = [pc EXCEPT ![x] = IF x = Reader THEN "run" ELSE "idle"]
  /\ slot' = [s \in Slots |-> IF s = x THEN "active" ELSE slot[s]]
  /\ UNCHANGED <<rows, qvars, bvars, fpc, loc, pub, mloc, wvars, crashes, repairPending, gvars>>

\* The cell word of a parked row stops naming a block. `block` keeps the block
\* whose unit the row still owns. Not while an executor that already validated
\* the cell is working on the row: the protocol does not claim to detect that.
Corrupt(r) ==
  /\ Cardinality({q \in RowIds : rows[q].dmg}) < MaxDamage
  /\ rows[r].phase \in {"Armed", "Flushing"} /\ ~rows[r].dmg
  /\ \A a \in Actors : fpc[a] \in {None, "load", "wake"} \/ loc[a].r # r
  /\ rows' = [rows EXCEPT ![r].dmg = TRUE]
  /\ evidence' = [evidence EXCEPT ![r] = rows'[r]]
  /\ UNCHANGED <<qvars, bvars, pc, fpc, loc, pub, mloc, wvars, lvars, repairPending, copies>>

Next ==
  \/ ReaderStep \/ PubLoan \/ PubStep \/ MaintStep
  \/ \E x \in Procs : Crash(x) \/ Restart(x)
  \/ \E r \in RowIds : Corrupt(r)

\* Crashes are finite and a dead maintainer is replaced; every live process
\* keeps taking steps. Nothing forces a publisher to publish, or an endpoint to
\* be replaced.
Fairness ==
  /\ WF_vars(ReaderStep)
  /\ WF_vars(PubStep)
  /\ WF_vars(MaintStep)
  /\ WF_vars(Restart(Maint))

SafetySpec == Init /\ [][Next]_vars
Spec == SafetySpec /\ Fairness

Symmetry == Permutations(Blocks)

-----------------------------------------------------------------------------
\* Safety

RowPhases == {"Empty", "Claimed", "Published", "Armed", "Flushing", "Committed"}
FlushPcs == {None, "load", "cas", "check", "reserve", "ticket", "commit", "publish",
             "clear", "withdraw", "rollback", "wake"}
Positions == NoPos..MaxPos

TypeOK ==
  /\ rows \in [RowIds -> [phase : RowPhases, gen : 0..MaxGen, owner : Actors \cup {Ghost, None},
                          block : Blocks \cup {NoBlock}, tpos : Positions, dmg : BOOLEAN]]
  /\ cells \in [0..Cap-1 -> [seq : 0..MaxPos+Cap, val : Blocks \cup {Tomb}, by : Members \cup {None}]]
  /\ deq \in 0..enq /\ enq \in 0..MaxPos /\ enq - deq <= Cap
  /\ units \in [Blocks -> 0..Cap+Rows+1]
  /\ holders \in [Blocks -> SUBSET Slots]
  /\ free \subseteq Blocks
  /\ pc[Reader] \in {"run", "armed", "head", "claimed", "tombwake", "converted", "takewake",
                     "holding", "presleep", "asleep", "dead"}
  /\ pc[Pub] \in {"idle", "run", "armed", "hole", "pubwake", "presleep", "asleep", "dead"}
  /\ pc[Maint] \in {"idle", "claimed", "published", "accounted", "requeued", "flushing", "decide",
                    "scanned", "rearmed", "fixed", "waking", "dead"}
  /\ fpc \in [Actors -> FlushPcs]
  /\ \A a \in Actors : loc[a].r \in 0..Rows /\ loc[a].gen \in 0..MaxGen
                       /\ loc[a].t \in Positions /\ loc[a].pos \in Positions
  /\ \A x \in Procs : alive[x] <=> pc[x] # "dead"
  /\ waiters \in [Waiters -> 0..MaxCrash+1] /\ wgen \in [Waiters -> 0..1]
  /\ slot \in [Slots -> {"active", "dead", "resolved", "free"}]
  /\ crashes \in 0..MaxCrash
  /\ repairPending \in 0..2

\* Does row r own a queue unit of block b? Once a Committed row's cell is no
\* longer a hole, the cell owns the unit, so the two are counted once.
RowOwns(r, b) ==
  /\ rows[r].block = b
  /\ \/ rows[r].phase \in {"Armed", "Flushing"}
     \/ rows[r].phase = "Published" /\ rows[r].owner \notin holders[b]
     \/ rows[r].phase = "Committed" /\ IsHole(rows[r].tpos)

\* Stronger than required: it holds in every state, not only at quiescence.
Owed(b) ==
  Cardinality({p \in deq..enq-1 : Cell(p).seq = p + 1 /\ Cell(p).val = b})
  + Cardinality({i \in 0..Cap-1 : cells[i].by # None /\ cells[i].val = b
                                  /\ cells[i].by \notin holders[b]})
  + Cardinality({r \in RowIds : RowOwns(r, b)})
  + (IF pub.blk = b /\ pub.pos # NoPos THEN 1 ELSE 0)
UnitConservation == \A b \in Blocks : units[b] = Owed(b)

NoUseAfterFree ==
  \A b \in free : units[b] = 0 /\ holders[b] = {} /\ Owed(b) = 0 /\ pub.blk # b

\* A block is pushed when its word becomes zero, and only then.
FreeExactlyOnce ==
  /\ ~ghost.dfree
  /\ \A b \in Blocks : (b \in free) <=> (units[b] = 0 /\ holders[b] = {})

TicketAgreement ==
  \A r \in RowIds : rows[r].phase = "Committed" =>
    LET p == rows[r].tpos IN
    /\ p # NoPos /\ p < enq
    /\ \/ IsHole(p)
       \/ Cell(p).seq = p + 1 /\ Cell(p).val = rows[r].block
       \/ Cell(p).seq > p + 1

NoStaleCommit == ~ghost.stale

NoDuplicateEnqueue == \A r \in RowIds : copies[r] <= 1

DamagedRowPreserved == \A r \in RowIds : evidence[r].dmg => rows[r] = evidence[r]

\* A step of an actor whose generation is not the row's leaves the state word
\* alone. Two exemptions follow the code: a stale executor may still write the
\* ticket, and after a failed rollback flush_row() reloads the state word and
\* finishes the row it finds there, using that row's own generation.
StateWord(row) == [phase |-> row.phase, gen |-> row.gen, owner |-> row.owner, block |-> row.block]
NoCrossGenerationReuse ==
  [][\A a \in Actors :
       (/\ fpc[a] \notin {None, "load", "withdraw", "wake"}
        /\ loc[a].gen # rows[loc[a].r].gen
        /\ (fpc'[a] # fpc[a] \/ loc'[a] # loc[a]))
       => \/ StateWord(rows'[loc[a].r]) = StateWord(rows[loc[a].r])
          \/ fpc[a] = "rollback" /\ CanFinish(loc[a].r)
             /\ rows'[loc[a].r] = ToEmpty(rows[loc[a].r])]_vars

-----------------------------------------------------------------------------
\* Liveness. A dead process is not a sleeper: nothing can wake it.

readerAsleep == alive[Reader] /\ pc[Reader] = "asleep"
pubAsleep    == alive[Pub] /\ pc[Pub] = "asleep"

ReaderWake == (readerAsleep /\ HeadReady) ~> (~readerAsleep \/ ~HeadReady)
SpaceWake  == (pubAsleep /\ SpaceFree) ~> (~pubAsleep \/ ~SpaceFree)

\* A parked row drains unless it runs out of generations, some row is damaged, or
\* no consumer is left. Reaching MaxPos alone does not excuse a row.
AtBound(r) == rows[r].phase \in {"Armed", "Flushing"} /\ rows[r].gen = MaxGen
ParkedDrains ==
  \A r \in RowIds :
    (rows[r].phase = "Armed" /\ ~AtBound(r) /\ ~Damaged /\ alive[Reader])
      ~> (rows[r].phase = "Empty" \/ AtBound(r) \/ Damaged \/ ~alive[Reader])

=============================================================================
