------------------------------ MODULE RecoveryBC ------------------------------
\* B+C recovery. One block, two groups, two slots, one recoverer.
\* Normal steps are separate. Local recovery drops only a named owner.
\* Full recovery is the only absolute rewrite, and it installs only when the
\* sampled word and the activity counts are both unchanged.
EXTENDS Integers, FiniteSets, TLC

CONSTANT AllowRecovererCrash

Slots == {"s1", "s2"}
Groups == {"g1", "g2"}
MaxGen == 2

VARIABLES
  refs, holder, free, payload, loanPay,
  cell, pending, spec, flushOwner,
  alive, paused, pc, goal, genSeen, changed,
  repairPending, status,
  rAlive, rPc, sampled, computed, lock

vars == <<refs, holder, free, payload, loanPay, cell, pending, spec, flushOwner,
          alive, paused, pc, goal, genSeen, changed, repairPending, status,
          rAlive, rPc, sampled, computed, lock>>

\* A paused slot is still alive. SIGSTOP does not make its operation idle.
Running(s) == alive[s] /\ ~paused[s]
IdlePc(s) == pc[s] \in {"idle", "held"}

QueueOwners ==
  Cardinality({g \in Groups : cell[g] = "commit"})
  + Cardinality({g \in Groups : pending[g].phase /= "empty"})
  + Cardinality({g \in Groups : spec[g]})

OwnerCount == Cardinality(holder) + QueueOwners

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
  /\ alive = [s \in Slots |-> TRUE]
  /\ paused = [s \in Slots |-> FALSE]
  /\ pc = [s \in Slots |-> "idle"]
  /\ goal = [s \in Slots |-> "none"]
  /\ genSeen = [s \in Slots |-> 0]
  /\ changed = [s \in Slots |-> FALSE]
  /\ repairPending = FALSE
  /\ status = "none"
  /\ rAlive = TRUE
  /\ rPc = "idle"
  /\ sampled = 0
  /\ computed = 0
  /\ lock = FALSE

TypeOK ==
  /\ refs \in 0..6
  /\ holder \subseteq Slots
  /\ free \in BOOLEAN
  /\ payload \in 1..3
  /\ loanPay \in [Slots -> 0..3]
  /\ cell \in [Groups -> {"none", "commit"}]
  /\ pending \in [Groups -> [phase: {"empty", "pub", "armed", "flush"}, gen: 0..MaxGen]]
  /\ spec \in [Groups -> BOOLEAN]
  /\ flushOwner \in [Groups -> Slots \cup {"none"}]
  /\ alive \in [Slots -> BOOLEAN]
  /\ paused \in [Slots -> BOOLEAN]
  /\ pc \in [Slots -> {"idle", "held", "pInc", "pPub", "pArm", "pClear",
                       "fInc", "fEnq", "fClear", "fDrop", "fRearm"}]
  /\ goal \in [Slots -> Groups \cup {"none"}]
  /\ genSeen \in [Slots -> 0..MaxGen]
  /\ changed \in [Slots -> BOOLEAN]
  /\ repairPending \in BOOLEAN
  /\ status \in {"none", "ok", "busy"}
  /\ rAlive \in BOOLEAN
  /\ rPc \in {"idle", "locked", "sampled", "scanned", "rechecked"}
  /\ sampled \in 0..6
  /\ computed \in 0..6
  /\ lock \in BOOLEAN

I1 == free => /\ refs = 0
              /\ holder = {}
              /\ \A g \in Groups :
                   /\ cell[g] = "none"
                   /\ pending[g].phase = "empty"
                   /\ ~spec[g]

I2 == \A s \in holder : loanPay[s] = payload

\* When every slot is idle or only holding, and recovery is not installing,
\* the count covers every named owner. An extra unit is allowed only while
\* repair_pending stays set. A named owner with no unit is never allowed.
Named ==
  /\ \A s \in Slots : IdlePc(s)
  /\ rPc = "idle"
  => /\ refs >= QueueOwners
     /\ (refs = QueueOwners \/ repairPending)

I9 ==
  \A g \in Groups :
    (pending[g].phase /= "empty" \/ cell[g] = "commit") => ~free

I10 ==
  /\ status = "ok" => ~repairPending
  /\ status = "busy" => repairPending

\* Death leaves the maintenance lock free. A dead slot's leftover holder or
\* flushing ownership stays until local reclaim, and repair_pending stays set
\* until a complete install.
I5 ==
  /\ ~rAlive => ~lock
  /\ \A s \in Slots :
       ~alive[s] /\ (s \in holder \/ \E g \in Groups : flushOwner[g] = s)
         => repairPending

\* A live flusher's observed generation still names the row it is flushing.
I8 ==
  \A s \in Slots :
    alive[s] /\ pc[s] \in {"fInc", "fEnq", "fClear", "fDrop", "fRearm"}
      => pending[goal[s]].gen = genSeen[s]

Reclaimed(s) ==
  /\ pc[s] = "idle"
  /\ s \notin holder
  /\ \A g \in Groups : flushOwner[g] /= s

\* C++ begin_activity and end_activity both move the counter. The model
\* records only that the slot changed after the current sample. The counter
\* is assumed not to return to the sampled value during one recovery window.
Bump(s) == changed' = [changed EXCEPT ![s] = TRUE]

Loan(s) ==
  /\ Running(s) /\ pc[s] = "idle" /\ free
  /\ holder' = holder \cup {s}
  /\ free' = FALSE
  /\ pc' = [pc EXCEPT ![s] = "held"]
  /\ loanPay' = [loanPay EXCEPT ![s] = payload]
  /\ Bump(s)
  /\ UNCHANGED <<refs, payload, cell, pending, spec, flushOwner, alive, paused,
                 goal, genSeen, repairPending, status, rAlive, rPc, sampled,
                 computed, lock>>

ParkStart(s, g) ==
  /\ Running(s) /\ pc[s] = "held" /\ s \in holder
  /\ pending[g].phase = "empty"
  /\ pc' = [pc EXCEPT ![s] = "pInc"]
  /\ goal' = [goal EXCEPT ![s] = g]
  /\ Bump(s)
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, paused, genSeen, repairPending, status,
                 rAlive, rPc, sampled, computed, lock>>

ParkInc(s) ==
  /\ Running(s) /\ pc[s] = "pInc" /\ refs < 6
  /\ refs' = refs + 1
  /\ pc' = [pc EXCEPT ![s] = "pPub"]
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, pending, spec, flushOwner,
                 alive, paused, goal, genSeen, changed, repairPending, status, rAlive,
                 rPc, sampled, computed, lock>>

ParkPub(s) ==
  /\ Running(s) /\ pc[s] = "pPub"
  /\ LET g == goal[s]
         next == IF pending[g].gen < MaxGen THEN pending[g].gen + 1 ELSE 1
     IN /\ pending[g].phase = "empty"
        /\ pending' = [pending EXCEPT ![g] = [phase |-> "pub", gen |-> next]]
  /\ pc' = [pc EXCEPT ![s] = "pArm"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, spec, flushOwner,
                 alive, paused, goal, genSeen, changed, repairPending, status, rAlive,
                 rPc, sampled, computed, lock>>

ParkArm(s) ==
  /\ Running(s) /\ pc[s] = "pArm"
  /\ LET g == goal[s]
     IN /\ pending[g].phase = "pub"
        /\ pending' = [pending EXCEPT ![g].phase = "armed"]
  /\ pc' = [pc EXCEPT ![s] = "pClear"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, spec, flushOwner,
                 alive, paused, goal, genSeen, changed, repairPending, status, rAlive,
                 rPc, sampled, computed, lock>>

ParkClear(s) ==
  /\ Running(s) /\ pc[s] = "pClear" /\ s \in holder
  /\ holder' = holder \ {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ UNCHANGED <<refs, free, payload, cell, pending, spec, flushOwner, alive,
                 paused, genSeen, changed, repairPending, status, rAlive, rPc,
                 sampled, computed, lock>>

FlushCas(s, g) ==
  /\ Running(s) /\ pc[s] = "idle"
  /\ pending[g].phase = "armed"
  /\ pending' = [pending EXCEPT ![g].phase = "flush"]
  /\ flushOwner' = [flushOwner EXCEPT ![g] = s]
  /\ pc' = [pc EXCEPT ![s] = "fInc"]
  /\ goal' = [goal EXCEPT ![s] = g]
  /\ genSeen' = [genSeen EXCEPT ![s] = pending[g].gen]
  /\ Bump(s)
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, spec, alive, paused,
                 repairPending, status, rAlive, rPc, sampled, computed, lock>>

FlushInc(s) ==
  /\ Running(s) /\ pc[s] = "fInc" /\ refs < 6
  /\ LET g == goal[s]
     IN /\ spec' = [spec EXCEPT ![g] = TRUE]
  /\ refs' = refs + 1
  /\ pc' = [pc EXCEPT ![s] = "fEnq"]
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, pending, flushOwner, alive,
                 paused, goal, genSeen, changed, repairPending, status, rAlive, rPc,
                 sampled, computed, lock>>

FlushEnq(s) ==
  /\ Running(s) /\ pc[s] = "fEnq"
  /\ LET g == goal[s]
     IN /\ pending[g].phase = "flush"
        /\ pending[g].gen = genSeen[s]
        /\ cell[g] = "none"
        /\ cell' = [cell EXCEPT ![g] = "commit"]
        /\ spec' = [spec EXCEPT ![g] = FALSE]
  /\ pc' = [pc EXCEPT ![s] = "fClear"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, pending, flushOwner, alive,
                 paused, goal, genSeen, changed, repairPending, status, rAlive, rPc,
                 sampled, computed, lock>>

FlushFail(s) ==
  /\ Running(s) /\ pc[s] = "fEnq"
  /\ pc' = [pc EXCEPT ![s] = "fDrop"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, paused, goal, genSeen, changed, repairPending,
                 status, rAlive, rPc, sampled, computed, lock>>

FlushDrop(s) ==
  /\ Running(s) /\ pc[s] = "fDrop"
  /\ LET g == goal[s]
     IN /\ spec[g] /\ refs > 0
        /\ refs' = refs - 1
        /\ spec' = [spec EXCEPT ![g] = FALSE]
  /\ pc' = [pc EXCEPT ![s] = "fRearm"]
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, pending, flushOwner, alive,
                 paused, goal, genSeen, changed, repairPending, status, rAlive, rPc,
                 sampled, computed, lock>>

FlushRearm(s) ==
  /\ Running(s) /\ pc[s] = "fRearm"
  /\ LET g == goal[s]
     IN /\ pending[g].phase = "flush"
        /\ pending[g].gen = genSeen[s]
        /\ pending' = [pending EXCEPT ![g].phase = "armed"]
        /\ flushOwner' = [flushOwner EXCEPT ![g] = "none"]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ genSeen' = [genSeen EXCEPT ![s] = 0]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, spec, alive, paused,
                 changed, repairPending, status, rAlive, rPc, sampled, computed,
                 lock>>

FlushClear(s) ==
  /\ Running(s) /\ pc[s] = "fClear"
  /\ LET g == goal[s]
     IN /\ pending[g].phase = "flush"
        /\ pending[g].gen = genSeen[s]
        /\ refs > 0
        /\ pending' = [pending EXCEPT ![g].phase = "empty"]
        /\ refs' = refs - 1
        /\ flushOwner' = [flushOwner EXCEPT ![g] = "none"]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ genSeen' = [genSeen EXCEPT ![s] = 0]
  /\ UNCHANGED <<holder, free, payload, loanPay, cell, spec, alive, paused, changed,
                 repairPending, status, rAlive, rPc, sampled, computed, lock>>

Take(s, g) ==
  /\ Running(s) /\ pc[s] = "idle" /\ cell[g] = "commit" /\ s \notin holder
  /\ refs > 0
  /\ cell' = [cell EXCEPT ![g] = "none"]
  /\ refs' = refs - 1
  /\ holder' = holder \cup {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = payload]
  /\ pc' = [pc EXCEPT ![s] = "held"]
  /\ Bump(s)
  /\ UNCHANGED <<free, payload, pending, spec, flushOwner, alive, paused, goal,
                 genSeen, repairPending, status, rAlive, rPc, sampled, computed,
                 lock>>

Release(s) ==
  /\ Running(s) /\ pc[s] = "held" /\ s \in holder
  /\ holder' = holder \ {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ Bump(s)
  /\ UNCHANGED <<refs, free, payload, cell, pending, spec, flushOwner, alive,
                 paused, goal, genSeen, repairPending, status, rAlive, rPc,
                 sampled, computed, lock>>

Pause(s) ==
  /\ alive[s] /\ ~paused[s]
  /\ paused' = [paused EXCEPT ![s] = TRUE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, pc, goal, genSeen, changed, repairPending, status,
                 rAlive, rPc, sampled, computed, lock>>

Resume(s) ==
  /\ alive[s] /\ paused[s]
  /\ paused' = [paused EXCEPT ![s] = FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, pc, goal, genSeen, changed, repairPending, status,
                 rAlive, rPc, sampled, computed, lock>>

Crash(s) ==
  /\ alive[s]
  /\ alive' = [alive EXCEPT ![s] = FALSE]
  /\ paused' = [paused EXCEPT ![s] = FALSE]
  /\ repairPending' = TRUE
  /\ status' = "none"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, pc, goal, genSeen, changed, rAlive, rPc,
                 sampled, computed, lock>>

\* Drop the dead slot's holder bit. Drop a speculative unit only when the
\* flushing owner is this dead slot. Leave every other unit in place.
Local(s) ==
  /\ ~alive[s]
  /\ \/ s \in holder
     \/ \E g \in Groups : flushOwner[g] = s
  /\ LET drop == Cardinality({g \in Groups : flushOwner[g] = s /\ spec[g]})
     IN /\ holder' = holder \ {s}
        /\ refs' = IF refs >= drop THEN refs - drop ELSE refs
        /\ spec' = [g \in Groups |-> IF flushOwner[g] = s THEN FALSE ELSE spec[g]]
        /\ flushOwner' = [g \in Groups |-> IF flushOwner[g] = s THEN "none" ELSE flushOwner[g]]
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ repairPending' = TRUE
  /\ status' = "none"
  /\ UNCHANGED <<free, payload, cell, pending, alive, paused, genSeen, changed,
                 rAlive, rPc, sampled, computed, lock>>

LocalFree ==
  /\ ~free
  /\ refs = 0
  /\ holder = {}
  /\ OwnerCount = 0
  /\ free' = TRUE
  /\ payload' = IF payload < 3 THEN payload + 1 ELSE payload
  /\ UNCHANGED <<refs, holder, loanPay, cell, pending, spec, flushOwner, alive,
                 paused, pc, goal, genSeen, changed, repairPending, status, rAlive,
                 rPc, sampled, computed, lock>>

RLock ==
  /\ rAlive /\ rPc = "idle" /\ ~lock
  /\ lock' = TRUE
  /\ rPc' = "locked"
  /\ status' = "none"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, paused, pc, goal, genSeen, changed, repairPending,
                 rAlive, sampled, computed>>

RBusy ==
  /\ rAlive /\ rPc = "locked"
  /\ \E s \in Slots : alive[s] /\ ~IdlePc(s)
  /\ status' = "busy"
  /\ repairPending' = TRUE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, paused, pc, goal, genSeen, changed, rAlive,
                 sampled, computed>>

RSample ==
  /\ rAlive /\ rPc = "locked"
  /\ \A s \in Slots : alive[s] => IdlePc(s)
  /\ \A s \in Slots : ~alive[s] => Reclaimed(s)
  /\ sampled' = refs
  /\ changed' = [s \in Slots |-> FALSE]
  /\ rPc' = "sampled"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, paused, pc, goal, genSeen, repairPending,
                 status, rAlive, computed, lock>>

RScan ==
  /\ rAlive /\ rPc = "sampled"
  /\ computed' = QueueOwners
  /\ rPc' = "scanned"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, paused, pc, goal, genSeen, changed, repairPending,
                 status, rAlive, sampled, lock>>

RRecheck ==
  /\ rAlive /\ rPc = "scanned"
  /\ \A s \in Slots : ~changed[s]
  /\ \A s \in Slots : alive[s] => IdlePc(s)
  /\ \A s \in Slots : ~alive[s] => Reclaimed(s)
  /\ rPc' = "rechecked"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, paused, pc, goal, genSeen, changed, repairPending,
                 status, rAlive, sampled, computed, lock>>

RAbort ==
  /\ rAlive /\ rPc \in {"sampled", "scanned", "rechecked"}
  /\ \/ \E s \in Slots : changed[s]
     \/ \E s \in Slots : alive[s] /\ ~IdlePc(s)
     \/ \E s \in Slots : ~alive[s] /\ ~Reclaimed(s)
  /\ status' = "busy"
  /\ repairPending' = TRUE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, paused, pc, goal, genSeen, changed, rAlive,
                 sampled, computed>>

RInstall ==
  /\ rAlive /\ rPc = "rechecked"
  /\ refs = sampled
  /\ \A s \in Slots : ~changed[s]
  /\ \A s \in Slots : alive[s] => IdlePc(s)
  /\ \A s \in Slots : ~alive[s] => Reclaimed(s)
  /\ refs' = computed
  /\ free' = (computed = 0 /\ holder = {} /\ OwnerCount = 0)
  /\ repairPending' = FALSE
  /\ status' = "ok"
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ UNCHANGED <<holder, payload, loanPay, cell, pending, spec, flushOwner, alive,
                 paused, pc, goal, genSeen, changed, rAlive, sampled, computed>>

RRefuse ==
  /\ rAlive /\ rPc = "rechecked"
  /\ refs /= sampled
  /\ status' = "busy"
  /\ repairPending' = TRUE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, paused, pc, goal, genSeen, changed, rAlive,
                 sampled, computed>>

RCrash ==
  /\ AllowRecovererCrash
  /\ rAlive /\ rPc /= "idle"
  /\ rAlive' = FALSE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ repairPending' = TRUE
  /\ status' = "busy"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, paused, pc, goal, genSeen, changed, sampled,
                 computed>>

RRestart ==
  /\ ~rAlive
  /\ rAlive' = TRUE
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, cell, pending, spec,
                 flushOwner, alive, paused, pc, goal, genSeen, changed, repairPending,
                 status, rPc, sampled, computed, lock>>

Next ==
  \/ \E s \in Slots :
       \/ Loan(s) \/ ParkInc(s) \/ ParkPub(s) \/ ParkArm(s) \/ ParkClear(s)
       \/ FlushInc(s) \/ FlushEnq(s) \/ FlushFail(s) \/ FlushDrop(s)
       \/ FlushRearm(s) \/ FlushClear(s) \/ Release(s)
       \/ Pause(s) \/ Resume(s) \/ Crash(s) \/ Local(s)
       \/ \E g \in Groups : ParkStart(s, g) \/ FlushCas(s, g) \/ Take(s, g)
  \/ LocalFree
  \/ RLock \/ RSample \/ RBusy \/ RScan \/ RRecheck \/ RAbort
  \/ RInstall \/ RRefuse \/ RCrash \/ RRestart

Window ==
  /\ rAlive
  /\ \A s \in Slots : alive[s] => IdlePc(s)
  /\ \A s \in Slots : ~alive[s] => Reclaimed(s)

\* I6 is eventual. A window that appears for one state and then ends does
\* not oblige recovery to finish. Completion is required only when the
\* window holds from some point onward. Sustained load is outside I6.
I6 == (<>[]Window) => <>(~repairPending)

\* A paused slot keeps its holder bit and its flushing row.
I7 ==
  \A s \in Slots :
    paused[s] =>
      /\ alive[s]
      /\ (pc[s] = "held" => s \in holder)
      /\ (pc[s] \in {"fInc", "fEnq", "fClear", "fDrop", "fRearm"}
            => flushOwner[goal[s]] = s)

Spec == Init /\ [][Next]_vars

FairSpec ==
  /\ Spec
  /\ \A s \in Slots : WF_vars(Resume(s)) /\ WF_vars(Local(s))
  /\ WF_vars(RRestart)
  /\ WF_vars(RLock)
  /\ WF_vars(RSample)
  /\ WF_vars(RScan)
  /\ WF_vars(RRecheck)
  /\ WF_vars(RInstall)
  /\ WF_vars(RAbort)
  /\ WF_vars(RRefuse)
  /\ WF_vars(RBusy)

=============================================================================
