------------------------------ MODULE RecoveryBC ------------------------------
\* B+C recovery. One block, two groups, two slots, one recoverer.
\* Death, discovery, and repair_pending are separate steps.
\* Pending clear and the reference drop are separate steps.
\* Full recovery closes admission, then CASes, then frees, then clears the
\* flag, then reopens admission. A recoverer can die between those steps.
EXTENDS Integers, FiniteSets, TLC

CONSTANTS AllowRecovererCrash, QuiesceOnRequest, ForbidDone

Slots == {"s1", "s2"}
Groups == {"g1", "g2"}
MaxGen == 1

VARIABLES
  refs, holder, free, payload, loanPay,
  cell, pending, spec, flushOwner, owed, taken,
  alive, paused, discovered, pc, goal, genSeen, changed,
  repairPending, status, admit,
  rAlive, rPc, sampled, computed, lock

vars == <<refs, holder, free, payload, loanPay, cell, pending, spec, flushOwner,
          owed, taken, alive, paused, discovered, pc, goal, genSeen, changed,
          repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

Running(s) == alive[s] /\ ~paused[s]
IdlePc(s) == pc[s] \in {"idle", "held"}
FlushPc(s) == pc[s] \in {"fInc", "fEnq", "fClear", "fDropOwn", "fDrop", "fRearm"}

QueueOwners ==
  Cardinality({g \in Groups : cell[g] = "commit"})
  + Cardinality({g \in Groups : pending[g].phase /= "empty"})
  + Cardinality({g \in Groups : spec[g]})

OwnerCount == Cardinality(holder) + QueueOwners

Orphan == ~free /\ refs = 0 /\ holder = {} /\ QueueOwners = 0

Reclaimed(s) ==
  /\ pc[s] = "idle"
  /\ s \notin holder
  /\ \A g \in Groups : flushOwner[g] /= s
  /\ taken[s] = "none"

Outstanding ==
  \/ repairPending
  \/ Orphan
  \/ \E s \in Slots : ~alive[s] /\ (~discovered[s] \/ ~Reclaimed(s))

\* New operations stop while a liveness check is waiting for a request to
\* finish. The safety config leaves this false, so an endpoint may still run
\* during recovery.
Quiesced == QuiesceOnRequest /\ Outstanding

MayStart == admit /\ ~Quiesced

Init ==
  /\ refs = 0
  /\ holder = {}
  /\ free = TRUE
  /\ payload = 1
  /\ loanPay = [s \in Slots |-> 0]
  /\ cell = [g \in Groups |-> "none"]
  /\ pending = [g \in Groups |-> [phase |-> "empty", gen |-> 0]]
  /\ spec = [g \in Groups |-> FALSE]
  /\ flushOwner = [g \in Groups |-> "none"]
  /\ owed = [g \in Groups |-> 0]
  /\ taken = [s \in Slots |-> "none"]
  /\ alive = [s \in Slots |-> TRUE]
  /\ paused = [s \in Slots |-> FALSE]
  /\ discovered = [s \in Slots |-> TRUE]
  /\ pc = [s \in Slots |-> "idle"]
  /\ goal = [s \in Slots |-> "none"]
  /\ genSeen = [s \in Slots |-> 0]
  /\ changed = [s \in Slots |-> FALSE]
  /\ repairPending = FALSE
  /\ status = "none"
  /\ admit = TRUE
  /\ rAlive = TRUE
  /\ rPc = "idle"
  /\ sampled = 0
  /\ computed = 0
  /\ lock = FALSE

TypeOK ==
  /\ refs \in 0..6
  /\ holder \subseteq Slots
  /\ free \in BOOLEAN
  /\ payload \in 1..2
  /\ loanPay \in [Slots -> 0..2]
  /\ cell \in [Groups -> {"none", "commit"}]
  /\ pending \in [Groups -> [phase: {"empty", "pub", "armed", "flush"}, gen: 0..MaxGen]]
  /\ spec \in [Groups -> BOOLEAN]
  /\ flushOwner \in [Groups -> Slots \cup {"none"}]
  /\ owed \in [Groups -> 0..2]
  /\ taken \in [Slots -> Groups \cup {"none"}]
  /\ alive \in [Slots -> BOOLEAN]
  /\ paused \in [Slots -> BOOLEAN]
  /\ discovered \in [Slots -> BOOLEAN]
  /\ pc \in [Slots -> {"idle", "held", "pInc", "pPub", "pArm", "pClear",
                       "fInc", "fEnq", "fClear", "fDropOwn", "fDrop", "fRearm",
                       "requeue"}]
  /\ goal \in [Slots -> Groups \cup {"none"}]
  /\ genSeen \in [Slots -> 0..MaxGen]
  /\ changed \in [Slots -> BOOLEAN]
  /\ repairPending \in BOOLEAN
  /\ status \in {"none", "ok", "busy"}
  /\ admit \in BOOLEAN
  /\ rAlive \in BOOLEAN
  /\ rPc \in {"idle", "locked", "sampled", "scanned", "rechecked",
              "closed", "cased", "pushed"}
  /\ sampled \in 0..6
  /\ computed \in 0..6
  /\ lock \in BOOLEAN

I1 == free => /\ refs = 0
              /\ holder = {}
              /\ \A g \in Groups :
                   /\ cell[g] = "none"
                   /\ pending[g].phase = "empty"
                   /\ ~spec[g]

\* A live loan, a free block, and a rewritten payload are separate fields.
\* The invariant fails if those ever describe the same block.
I2 == \A s \in holder : /\ loanPay[s] = payload
                        /\ ~free

Named ==
  /\ \A s \in Slots : IdlePc(s)
  /\ rPc = "idle"
  => /\ refs >= QueueOwners
     /\ (refs = QueueOwners \/ repairPending \/ Outstanding)

\* The message stays owed until a consumer finishes it. Death and local
\* reclaim do not end the obligation.
I9 ==
  \A g \in Groups :
    /\ (pending[g].phase /= "empty" \/ cell[g] = "commit") => ~free
    /\ owed[g] /= 0 =>
         \/ cell[g] = "commit"
         \/ pending[g].phase /= "empty"
         \/ \E s \in Slots : taken[s] = g /\ s \in holder
         \/ \E s \in Slots : s \in holder /\ goal[s] = g
         \/ \E s \in Slots : ~alive[s] /\ ~discovered[s]
              /\ (taken[s] = g \/ goal[s] = g)

\* status is the last recovery result. A later release may leave an orphan
\* until LocalFree. The finish step itself requires Settled.
I10 ==
  /\ status = "ok" => ~repairPending /\ admit
  /\ status = "busy" => repairPending

\* Discovery and the flag store are separate steps. Until local reclaim
\* clears a dead holder, the holder bit itself remains the named owner.
I5 ==
  /\ ~rAlive => ~lock
  /\ \A s \in Slots : ~alive[s] /\ s \in holder => ~free

I8 ==
  \A s \in Slots :
    alive[s] /\ FlushPc(s) /\ pc[s] /= "fDropOwn"
      => pending[goal[s]].gen = genSeen[s]

I7 ==
  \A s \in Slots :
    paused[s] =>
      /\ alive[s]
      /\ (pc[s] = "held" => s \in holder)
      /\ (FlushPc(s) /\ pc[s] /= "fDropOwn" => flushOwner[goal[s]] = s)

Bump(s) == changed' = [changed EXCEPT ![s] = TRUE]


Loan(s) ==
  /\ MayStart
  /\ Running(s) /\ pc[s] = "idle" /\ free
  /\ holder' = holder \cup {s}
  /\ free' = FALSE
  /\ pc' = [pc EXCEPT ![s] = "held"]
  /\ loanPay' = [loanPay EXCEPT ![s] = payload]
  /\ Bump(s)
  /\ UNCHANGED <<refs, payload, cell, pending, spec, flushOwner, owed, taken,
                 alive, paused, discovered, goal, genSeen, repairPending, status,
                 admit, rAlive, rPc, sampled, computed, lock>>

ParkStart(s, g) ==
  /\ MayStart
  /\ Running(s) /\ pc[s] = "held" /\ s \in holder
  /\ pending[g].phase = "empty"
  /\ taken[s] = "none" \/ taken[s] = g
  /\ pending' = [pending EXCEPT ![g] = [phase |-> "pub", gen |-> 1]]
  /\ pc' = [pc EXCEPT ![s] = "pInc"]
  /\ goal' = [goal EXCEPT ![s] = g]
  /\ Bump(s)
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, spec,
                 flushOwner, owed, taken, alive, paused, discovered, genSeen,
                 repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

ParkInc(s) ==
  /\ Running(s) /\ pc[s] = "pInc" /\ refs < 6
  /\ refs' = refs + 1
  /\ pc' = [pc EXCEPT ![s] = "pPub"]
  /\ owed' = [owed EXCEPT ![goal[s]] = payload]
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, pending, spec, flushOwner,
                 taken, alive, paused, discovered, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

ParkPub(s) ==
  /\ Running(s) /\ pc[s] = "pPub"
  /\ pending[goal[s]].phase = "pub"
  /\ pc' = [pc EXCEPT ![s] = "pArm"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec, flushOwner,
                 owed, taken, alive, paused, discovered, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

ParkArm(s) ==
  /\ Running(s) /\ pc[s] = "pArm"
  /\ LET g == goal[s] IN
       /\ pending[g].phase = "pub"
       /\ pending' = [pending EXCEPT ![g].phase = "armed"]
  /\ pc' = [pc EXCEPT ![s] = "pClear"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, spec, flushOwner,
                 owed, taken, alive, paused, discovered, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

ParkClear(s) ==
  /\ Running(s) /\ pc[s] = "pClear" /\ s \in holder
  /\ holder' = holder \ {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ taken' = [taken EXCEPT ![s] = "none"]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ UNCHANGED <<refs, free, payload, cell, pending, spec, flushOwner, owed,
                 alive, paused, discovered, genSeen, changed, repairPending, status,
                 admit, rAlive, rPc, sampled, computed, lock>>

FlushCas(s, g) ==
  /\ MayStart
  /\ Running(s) /\ pc[s] = "idle"
  /\ pending[g].phase = "armed"
  /\ pending' = [pending EXCEPT ![g].phase = "flush"]
  /\ flushOwner' = [flushOwner EXCEPT ![g] = s]
  /\ pc' = [pc EXCEPT ![s] = "fInc"]
  /\ goal' = [goal EXCEPT ![s] = g]
  /\ genSeen' = [genSeen EXCEPT ![s] = pending[g].gen]
  /\ Bump(s)
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, spec, owed, taken,
                 alive, paused, discovered, repairPending, status, admit, rAlive,
                 rPc, sampled, computed, lock>>

FlushInc(s) ==
  /\ Running(s) /\ pc[s] = "fInc" /\ refs < 6
  /\ spec' = [spec EXCEPT ![goal[s]] = TRUE]
  /\ refs' = refs + 1
  /\ pc' = [pc EXCEPT ![s] = "fEnq"]
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, pending, flushOwner, owed,
                 taken, alive, paused, discovered, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

FlushEnq(s) ==
  /\ Running(s) /\ pc[s] = "fEnq"
  /\ LET g == goal[s] IN
       /\ pending[g].phase = "flush"
       /\ pending[g].gen = genSeen[s]
       /\ cell[g] = "none"
       /\ cell' = [cell EXCEPT ![g] = "commit"]
       /\ spec' = [spec EXCEPT ![g] = FALSE]
  /\ pc' = [pc EXCEPT ![s] = "fClear"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, pending, flushOwner, owed,
                 taken, alive, paused, discovered, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

FlushFail(s) ==
  /\ Running(s) /\ pc[s] = "fEnq"
  /\ pc' = [pc EXCEPT ![s] = "fDrop"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, goal, genSeen,
                 changed, repairPending, status, admit, rAlive, rPc, sampled,
                 computed, lock>>

FlushDrop(s) ==
  /\ Running(s) /\ pc[s] = "fDrop"
  /\ LET g == goal[s] IN
       /\ spec[g] /\ refs > 0
       /\ refs' = refs - 1
       /\ spec' = [spec EXCEPT ![g] = FALSE]
  /\ pc' = [pc EXCEPT ![s] = "fRearm"]
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, pending, flushOwner, owed,
                 taken, alive, paused, discovered, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

FlushRearm(s) ==
  /\ Running(s) /\ pc[s] = "fRearm"
  /\ LET g == goal[s] IN
       /\ pending[g].phase = "flush"
       /\ pending[g].gen = genSeen[s]
       /\ pending' = [pending EXCEPT ![g].phase = "armed"]
       /\ flushOwner' = [flushOwner EXCEPT ![g] = "none"]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ genSeen' = [genSeen EXCEPT ![s] = 0]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, spec, owed, taken,
                 alive, paused, discovered, changed, repairPending, status, admit,
                 rAlive, rPc, sampled, computed, lock>>

\* The winning clear empties the row. The reference drop is the next step.
FlushClear(s) ==
  /\ Running(s) /\ pc[s] = "fClear"
  /\ LET g == goal[s] IN
       /\ pending[g].phase = "flush"
       /\ pending[g].gen = genSeen[s]
       /\ pending' = [pending EXCEPT ![g].phase = "empty"]
       /\ flushOwner' = [flushOwner EXCEPT ![g] = "none"]
  /\ pc' = [pc EXCEPT ![s] = "fDropOwn"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, spec, owed, taken,
                 alive, paused, discovered, goal, genSeen, changed, repairPending,
                 status, admit, rAlive, rPc, sampled, computed, lock>>

FlushDropOwn(s) ==
  /\ Running(s) /\ pc[s] = "fDropOwn" /\ refs > 0
  /\ refs' = refs - 1
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ genSeen' = [genSeen EXCEPT ![s] = 0]
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, pending, spec, flushOwner,
                 owed, taken, alive, paused, discovered, changed, repairPending,
                 status, admit, rAlive, rPc, sampled, computed, lock>>

Take(s, g) ==
  /\ MayStart
  /\ Running(s) /\ pc[s] = "idle" /\ cell[g] = "commit" /\ s \notin holder
  /\ refs > 0
  /\ cell' = [cell EXCEPT ![g] = "none"]
  /\ refs' = refs - 1
  /\ holder' = holder \cup {s}
  /\ taken' = [taken EXCEPT ![s] = g]
  /\ owed' = [owed EXCEPT ![g] = payload]
  /\ loanPay' = [loanPay EXCEPT ![s] = payload]
  /\ pc' = [pc EXCEPT ![s] = "held"]
  /\ Bump(s)
  /\ UNCHANGED <<free, payload, pending, spec, flushOwner, alive, paused,
                 discovered, goal, genSeen, repairPending, status, admit, rAlive,
                 rPc, sampled, computed, lock>>

\* Normal completion ends the delivery obligation.
Release(s) ==
  /\ Running(s) /\ pc[s] = "held" /\ s \in holder
  /\ holder' = holder \ {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ owed' = IF taken[s] = "none" THEN owed ELSE [owed EXCEPT ![taken[s]] = 0]
  /\ taken' = [taken EXCEPT ![s] = "none"]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ Bump(s)
  /\ UNCHANGED <<refs, free, payload, cell, pending, spec, flushOwner, alive,
                 paused, discovered, goal, genSeen, repairPending, status, admit,
                 rAlive, rPc, sampled, computed, lock>>

Pause(s) ==
  /\ alive[s] /\ ~paused[s]
  \* The liveness check assumes a request is not interrupted by a new pause.
  \* Safety leaves QuiesceOnRequest false, so a pause may still start then.
  /\ ~(QuiesceOnRequest /\ Outstanding)
  /\ paused' = [paused EXCEPT ![s] = TRUE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, discovered, pc, goal, genSeen,
                 changed, repairPending, status, admit, rAlive, rPc, sampled,
                 computed, lock>>

Resume(s) ==
  /\ alive[s] /\ paused[s]
  /\ paused' = [paused EXCEPT ![s] = FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, discovered, pc, goal, genSeen,
                 changed, repairPending, status, admit, rAlive, rPc, sampled,
                 computed, lock>>

\* Death drops the slot. It does not discover the death and does not set the flag.
Crash(s) ==
  /\ alive[s]
  /\ alive' = [alive EXCEPT ![s] = FALSE]
  /\ paused' = [paused EXCEPT ![s] = FALSE]
  /\ discovered' = [discovered EXCEPT ![s] = FALSE]
  /\ status' = "none"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, pc, goal, genSeen, changed, repairPending,
                 admit, rAlive, rPc, sampled, computed, lock>>

Discover(s) ==
  /\ ~alive[s] /\ ~discovered[s]
  /\ discovered' = [discovered EXCEPT ![s] = TRUE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, pc, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

SetPending(s) ==
  /\ ~alive[s] /\ discovered[s] /\ ~repairPending
  /\ repairPending' = TRUE
  /\ status' = "none"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, changed, admit, rAlive, rPc, sampled, computed, lock>>

\* A dead holder is requeued before its holder bit is cleared. The obligation stays.
LocalPark(s) ==
  /\ ~alive[s] /\ discovered[s] /\ repairPending
  /\ s \in holder
  /\ LET g == IF taken[s] /= "none" THEN taken[s] ELSE goal[s]
     IN /\ g /= "none"
        /\ pending[g].phase = "empty"
        /\ pending' = [pending EXCEPT ![g] = [phase |-> "armed", gen |-> 1]]
  /\ refs' = refs + 1
  /\ pc' = [pc EXCEPT ![s] = "requeue"]
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, spec, flushOwner, owed,
                 taken, alive, paused, discovered, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

\* A dead publisher that added the unit and died before the row was visible
\* still owes that group. Local reclaim publishes the row before it drops
\* the holder.
LocalAdopt(s) ==
  /\ ~alive[s] /\ discovered[s] /\ repairPending
  /\ s \in holder
  /\ goal[s] /= "none"
  /\ pc[s] \in {"pInc", "pPub"}
  /\ pending[goal[s]].phase \in {"empty", "pub"}
  /\ refs' = IF pc[s] = "pInc" THEN refs + 1 ELSE refs
  /\ pending' = [pending EXCEPT ![goal[s]] = [phase |-> "armed", gen |-> 1]]
  /\ pc' = [pc EXCEPT ![s] = "requeue"]
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, spec, flushOwner,
                 owed, taken, alive, paused, discovered, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

\* The publisher died after the row was published and before it was armed.
LocalArm(s) ==
  /\ ~alive[s] /\ discovered[s] /\ repairPending
  /\ s \in holder
  /\ pc[s] = "pArm"
  /\ goal[s] /= "none"
  /\ pending[goal[s]].phase = "pub"
  /\ pending' = [pending EXCEPT ![goal[s]].phase = "armed"]
  /\ pc' = [pc EXCEPT ![s] = "requeue"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, spec, flushOwner,
                 owed, taken, alive, paused, discovered, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

LocalDropHolder(s) ==
  /\ ~alive[s] /\ discovered[s] /\ repairPending
  /\ s \in holder
  /\ IF goal[s] = "none" THEN TRUE
     ELSE \/ pending[goal[s]].phase \in {"armed", "flush"}
          \/ cell[goal[s]] = "commit"
  /\ IF taken[s] = "none" THEN TRUE
     ELSE \/ pc[s] = "requeue"
          \/ cell[taken[s]] = "commit"
          \/ pending[taken[s]].phase = "armed"
  /\ holder' = holder \ {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ taken' = [taken EXCEPT ![s] = "none"]
  /\ pc' = [pc EXCEPT ![s] = IF \E g \in Groups : flushOwner[g] = s THEN pc[s] ELSE "idle"]
  /\ UNCHANGED <<refs, free, payload, cell, pending, spec, flushOwner, owed,
                 alive, paused, discovered, goal, genSeen, changed, repairPending,
                 status, admit, rAlive, rPc, sampled, computed, lock>>

LocalDropSpec(s) ==
  /\ ~alive[s] /\ discovered[s] /\ repairPending
  /\ \E g \in Groups : flushOwner[g] = s
  /\ LET drop == Cardinality({g \in Groups : flushOwner[g] = s /\ spec[g]})
     IN /\ refs' = IF refs >= drop THEN refs - drop ELSE refs
        /\ spec' = [g \in Groups |-> IF flushOwner[g] = s THEN FALSE ELSE spec[g]]
        /\ flushOwner' = [g \in Groups |-> IF flushOwner[g] = s THEN "none" ELSE flushOwner[g]]
        /\ pending' = [g \in Groups |->
             IF flushOwner[g] = s /\ pending[g].phase = "flush"
               THEN [pending[g] EXCEPT !.phase = "armed"]
               ELSE pending[g]]
  /\ pc' = [pc EXCEPT ![s] = IF s \in holder THEN pc[s] ELSE "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, owed, taken,
                 alive, paused, discovered, genSeen, changed, repairPending, status,
                 admit, rAlive, rPc, sampled, computed, lock>>

\* The winning clear already emptied the row. The dead flusher still owes
\* the reference drop. Local reclaim drops that one unit and no other.
LocalDropOwn(s) ==
  /\ ~alive[s] /\ discovered[s] /\ repairPending
  /\ pc[s] = "fDropOwn"
  /\ refs > 0
  /\ refs' = refs - 1
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ genSeen' = [genSeen EXCEPT ![s] = 0]
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, pending, spec, flushOwner,
                 owed, taken, alive, paused, discovered, changed, repairPending,
                 status, admit, rAlive, rPc, sampled, computed, lock>>

LocalFree ==
  /\ Orphan
  /\ free' = TRUE
  /\ payload' = IF payload < 2 THEN payload + 1 ELSE payload
  /\ UNCHANGED <<refs, holder, loanPay, cell, pending, spec, flushOwner, owed,
                 taken, alive, paused, discovered, pc, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, rPc, sampled, computed, lock>>

RLock ==
  /\ rAlive /\ rPc = "idle" /\ ~lock
  /\ lock' = TRUE
  /\ rPc' = "locked"
  /\ status' = "none"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, changed, repairPending, admit, rAlive, sampled, computed>>

RBusy ==
  /\ rAlive /\ rPc \in {"locked", "closed"}
  /\ \/ \E s \in Slots : alive[s] /\ ~IdlePc(s)
     \/ \E s \in Slots : ~alive[s] /\ (~discovered[s] \/ ~Reclaimed(s))
  /\ status' = "busy"
  /\ repairPending' = TRUE
  /\ admit' = TRUE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, changed, rAlive, sampled, computed>>

RSample ==
  /\ rAlive /\ rPc = "locked"
  /\ \A s \in Slots : alive[s] => IdlePc(s)
  /\ \A s \in Slots : ~alive[s] => discovered[s] /\ Reclaimed(s)
  /\ sampled' = refs
  /\ changed' = [s \in Slots |-> FALSE]
  /\ rPc' = "sampled"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, repairPending, status, admit, rAlive, computed, lock>>

RScan ==
  /\ rAlive /\ rPc = "sampled"
  /\ computed' = QueueOwners
  /\ rPc' = "scanned"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, changed, repairPending, status, admit, rAlive, sampled, lock>>

RRecheck ==
  /\ rAlive /\ rPc = "scanned"
  /\ \A s \in Slots : ~changed[s]
  /\ \A s \in Slots : alive[s] => IdlePc(s)
  /\ \A s \in Slots : ~alive[s] => discovered[s] /\ Reclaimed(s)
  /\ rPc' = "rechecked"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, changed, repairPending, status, admit, rAlive, sampled,
                 computed, lock>>

\* The recheck has passed. Admission closes here, after that check. A normal
\* endpoint may still start between the recheck and this close, and an
\* operation that already started may finish between the close and the CAS.
RClose ==
  /\ rAlive /\ rPc = "rechecked"
  /\ admit' = FALSE
  /\ rPc' = "closed"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, changed, repairPending, status, rAlive, sampled,
                 computed, lock>>

RAbort ==
  /\ rAlive /\ rPc \in {"sampled", "scanned", "rechecked", "closed", "cased", "pushed"}
  /\ \/ \E s \in Slots : changed[s]
     \/ \E s \in Slots : alive[s] /\ ~IdlePc(s)
     \/ \E s \in Slots : ~alive[s] /\ (~discovered[s] \/ ~Reclaimed(s))
  /\ status' = "busy"
  /\ repairPending' = TRUE
  /\ admit' = TRUE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, changed, rAlive, sampled, computed>>

\* The CAS is its own step. It commits only if the word and the activity
\* sample still match. ForbidDone leaves the flag set, for the negative control.
RCas ==
  /\ rAlive /\ rPc = "closed"
  /\ refs = sampled
  /\ \A s \in Slots : ~changed[s]
  /\ \A s \in Slots : alive[s] => IdlePc(s)
  /\ \A s \in Slots : ~alive[s] => discovered[s] /\ Reclaimed(s)
  /\ refs' = computed
  /\ rPc' = "cased"
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, pending, spec, flushOwner,
                 owed, taken, alive, paused, discovered, pc, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, sampled, computed, lock>>

RRefuse ==
  /\ rAlive /\ rPc = "closed"
  /\ refs /= sampled
  /\ status' = "busy"
  /\ repairPending' = TRUE
  /\ admit' = TRUE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, changed, rAlive, sampled, computed>>

NamedOwed ==
  \A g \in Groups :
    owed[g] = 0
      \/ cell[g] = "commit"
      \/ pending[g].phase /= "empty"
      \/ \E s \in Slots : s \in holder /\ (taken[s] = g \/ goal[s] = g)

Settled ==
  /\ refs = QueueOwners
  /\ ~Orphan
  /\ NamedOwed
  /\ \A s \in Slots : alive[s] => IdlePc(s)
  /\ \A s \in Slots : ~alive[s] => discovered[s] /\ Reclaimed(s)

RPush ==
  /\ rAlive /\ rPc = "cased"
  /\ Settled
  /\ free' = (refs = 0 /\ holder = {} /\ QueueOwners = 0)
  /\ payload' = IF refs = 0 /\ holder = {} /\ QueueOwners = 0 /\ ~free /\ payload < 2
                   THEN payload + 1 ELSE payload
  /\ rPc' = "pushed"
  /\ UNCHANGED <<refs, holder, loanPay, cell, pending, spec, flushOwner, owed,
                 taken, alive, paused, discovered, pc, goal, genSeen, changed,
                 repairPending, status, admit, rAlive, sampled, computed, lock>>

RClear ==
  /\ rAlive /\ rPc = "pushed"
  /\ ~ForbidDone
  /\ Settled
  /\ repairPending' = FALSE
  /\ rPc' = "pushed"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, changed, status, admit, rAlive, sampled, computed, lock>>

RFinish ==
  /\ rAlive /\ rPc = "pushed"
  /\ ~repairPending
  /\ Settled
  /\ admit' = TRUE
  /\ lock' = FALSE
  /\ status' = "ok"
  /\ rPc' = "idle"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, changed, repairPending, rAlive, sampled, computed>>

RCrash ==
  /\ AllowRecovererCrash
  /\ rAlive /\ rPc /= "idle"
  /\ rAlive' = FALSE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ repairPending' = TRUE
  /\ status' = "busy"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, changed, admit, sampled, computed>>

\* Takeover sees the maintenance lock free. Admission stays closed until the
\* new recoverer finishes or returns busy. The next scan starts over.
RRestart ==
  /\ ~rAlive
  /\ rAlive' = TRUE
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, owed, taken, alive, paused, discovered, pc, goal,
                 genSeen, changed, repairPending, status, admit, rPc, sampled,
                 computed, lock>>

Next ==
  \/ \E s \in Slots :
       \/ Loan(s) \/ ParkInc(s) \/ ParkPub(s) \/ ParkArm(s) \/ ParkClear(s)
       \/ FlushInc(s) \/ FlushEnq(s) \/ FlushFail(s) \/ FlushDrop(s)
       \/ FlushRearm(s) \/ FlushClear(s) \/ FlushDropOwn(s) \/ Release(s)
       \/ Pause(s) \/ Resume(s) \/ Crash(s) \/ Discover(s) \/ SetPending(s)
       \/ LocalPark(s) \/ LocalAdopt(s) \/ LocalArm(s) \/ LocalDropHolder(s)
       \/ LocalDropSpec(s) \/ LocalDropOwn(s)
       \/ \E g \in Groups : ParkStart(s, g) \/ FlushCas(s, g) \/ Take(s, g)
  \/ LocalFree
  \/ RLock \/ RSample \/ RBusy \/ RScan \/ RRecheck \/ RClose \/ RAbort
  \/ RCas \/ RRefuse \/ RPush \/ RClear \/ RFinish \/ RCrash \/ RRestart

Window ==
  /\ rAlive
  /\ \A s \in Slots : alive[s] => IdlePc(s)
  /\ \A s \in Slots : ~alive[s] => discovered[s] /\ Reclaimed(s)

\* Each outstanding request finishes: the flag is clear, dead slots are
\* reclaimed, and an orphan block is back on the free list.
I6 == [](Outstanding => <> ~Outstanding)

Spec == Init /\ [][Next]_vars

FairSpec ==
  /\ Spec
  /\ \A s \in Slots :
       /\ WF_vars(Resume(s))
       /\ WF_vars(Discover(s))
       /\ WF_vars(SetPending(s))
       /\ WF_vars(LocalPark(s))
       /\ WF_vars(LocalAdopt(s))
       /\ WF_vars(LocalArm(s))
       /\ WF_vars(LocalDropHolder(s))
       /\ WF_vars(LocalDropSpec(s))
       /\ WF_vars(LocalDropOwn(s))
       /\ WF_vars(ParkInc(s)) /\ WF_vars(ParkPub(s)) /\ WF_vars(ParkArm(s))
       /\ WF_vars(ParkClear(s))
       /\ WF_vars(FlushInc(s)) /\ WF_vars(FlushEnq(s)) /\ WF_vars(FlushFail(s))
       /\ WF_vars(FlushClear(s))
       /\ WF_vars(FlushDropOwn(s)) /\ WF_vars(FlushDrop(s)) /\ WF_vars(FlushRearm(s))
       /\ WF_vars(Release(s))
  /\ WF_vars(LocalFree)
  /\ WF_vars(RRestart)
  /\ WF_vars(RLock)
  /\ WF_vars(RSample)
  /\ WF_vars(RScan)
  /\ WF_vars(RRecheck)
  /\ WF_vars(RClose)
  /\ WF_vars(RCas)
  /\ WF_vars(RPush)
  /\ WF_vars(RClear)
  /\ WF_vars(RFinish)
  /\ WF_vars(RAbort)
  /\ WF_vars(RRefuse)
  /\ WF_vars(RBusy)

=============================================================================
