------------------------------ MODULE RecoveryBC ------------------------------
\* B+C recovery. One block, two groups, two slots, one recoverer.
\* Death, discovery, and repair_pending are separate steps.
\* Pending clear and the reference drop are separate steps.
\* Admission is a Dekker handshake: a normal endpoint publishes activity and
\* rechecks admit before it mutates shared state. Recovery closes admit, then
\* reads each activity word, then loads the block word, then CASes that word.
\* RCas compares and installs only the holder bits and queue refs in one
\* block word. The last dead-slot check is a separate step before that CAS.
\* Local recovery mutates only from durable shared state. Ghost variables may
\* check invariants. They do not authorize a recovery write.
\* TLC checks this module under sequential consistency. That is not a C++11
\* weak-memory proof. The C++11 order is in docs/recovery-architecture-review.md.
\*
\* An unconfirmed park stays Published and keeps the original holder. Local
\* recovery does not arm that row and does not publish an Armed row with no
\* matching ref. repair_pending is not protection. OldUnderRef restores the
\* previous local arm, so the negative control can expose that gap.
\* The activity journal names the block only. It does not name a group.
EXTENDS Integers, FiniteSets, TLC

CONSTANTS AllowRecovererCrash, QuiesceOnRequest, ForbidDone, OldUnderRef

Slots == {"s1", "s2"}
Groups == {"g1", "g2"}
MaxGen == 1

VARIABLES
  \* Durable shared memory.
  refs, holder, free, payload, loanPay, loanGroup,
  cell, pending, journal, act,
  alive, repairPending, status, admit, lock,
  \* Durable observation of a dropped slot lock. The kernel drops the lock;
  \* discovery is a later read of that fact.
  discovered, paused,
  \* Ghost: endpoint and recoverer locals, plus the delivery obligation.
  pc, goal, genSeen, gate, spec, owed, changed,
  rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked

vars == <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
          journal, act, alive, repairPending, status, admit, lock, discovered, paused,
          pc, goal, genSeen, gate, spec, owed, changed,
          rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

Running(s) == alive[s] /\ ~paused[s]
RRunning == rAlive /\ ~rPaused
IdleAct(s) == act[s] = "idle"
IdlePc(s) == pc[s] \in {"idle", "held"} /\ gate[s] = "none" /\ IdleAct(s)

DurableOwners ==
  Cardinality({g \in Groups : cell[g] = "commit"})
  + Cardinality({g \in Groups : pending[g].phase /= "empty"})

\* The block word is holder bits plus queue refs. The real release pushes the
\* block when that whole word reaches zero. A committed cell does not keep it
\* allocated.
Orphan == ~free /\ refs = 0 /\ holder = {}

\* A dead holder may stay only while it is the protection for a Published row
\* whose ref increment was not confirmed. That row cannot be flushed.
ParkHold(s) ==
  /\ ~alive[s]
  /\ s \in holder
  /\ \/ /\ loanGroup[s] /= "none"
        /\ pending[loanGroup[s]].phase = "pub"
     \/ /\ loanGroup[s] = "none"
        /\ \E g \in Groups : pending[g].phase = "pub"

\* Ready is read from shared state. It does not read pc, spec, goal, or owed.
Ready(s) ==
  /\ act[s] = "idle"
  /\ journal[s] = "none"
  /\ s \notin holder \/ ParkHold(s)
  /\ ~alive[s] => discovered[s]

Done(s) == Ready(s) /\ s \notin holder

\* A committed cell and an Armed or Flushing row are separate owners.
\* The same group can hold both after enqueue and before the row is cleared.
DeliverableOwners ==
  Cardinality({g \in Groups : cell[g] = "commit"})
  + Cardinality({g \in Groups : pending[g].phase \in {"armed", "flush"}})

Flushing == {g \in Groups : pending[g].phase = "flush"}

LiveJournal == \E s \in Slots : alive[s] /\ journal[s] = "blk"

Outstanding ==
  \/ repairPending
  \/ Orphan
  \/ \E s \in Slots : ~alive[s] /\ (~discovered[s] \/ ~Done(s))
  \/ ~admit

Quiesced == QuiesceOnRequest /\ Outstanding

NamedMsg(g) ==
  \/ cell[g] = "commit"
  \/ pending[g].phase /= "empty"
  \/ \E s \in Slots : s \in holder /\ (loanGroup[s] = g \/ loanGroup[s] = "none")

Bump(s) == changed' = [changed EXCEPT ![s] = TRUE]

Init ==
  /\ refs = 0
  /\ holder = {}
  /\ free = TRUE
  /\ payload = 1
  /\ loanPay = [s \in Slots |-> 0]
  /\ loanGroup = [s \in Slots |-> "none"]
  /\ cell = [g \in Groups |-> "none"]
  /\ pending = [g \in Groups |-> [phase |-> "empty", gen |-> 0]]
  /\ journal = [s \in Slots |-> "none"]
  /\ act = [s \in Slots |-> "idle"]
  /\ alive = [s \in Slots |-> TRUE]
  /\ repairPending = FALSE
  /\ status = "none"
  /\ admit = TRUE
  /\ lock = FALSE
  /\ discovered = [s \in Slots |-> TRUE]
  /\ paused = [s \in Slots |-> FALSE]
  /\ pc = [s \in Slots |-> "idle"]
  /\ goal = [s \in Slots |-> "none"]
  /\ genSeen = [s \in Slots |-> 0]
  /\ gate = [s \in Slots |-> "none"]
  /\ spec = [g \in Groups |-> FALSE]
  /\ owed = [g \in Groups |-> 0]
  /\ changed = [s \in Slots |-> FALSE]
  /\ rAlive = TRUE
  /\ rPaused = FALSE
  /\ rPc = "idle"
  /\ sampled = 0
  /\ sampledHolder = {}
  /\ sampledAct = [s \in Slots |-> "idle"]
  /\ computed = 0
  /\ checked = [s \in Slots |-> FALSE]

TypeOK ==
  /\ refs \in 0..6
  /\ holder \subseteq Slots
  /\ free \in BOOLEAN
  /\ payload \in 1..2
  /\ loanPay \in [Slots -> 0..2]
  /\ loanGroup \in [Slots -> Groups \cup {"none"}]
  /\ cell \in [Groups -> {"none", "commit"}]
  /\ pending \in [Groups -> [phase: {"empty", "pub", "armed", "flush"}, gen: 0..MaxGen]]
  /\ journal \in [Slots -> {"none", "blk"}]
  /\ act \in [Slots -> {"idle", "busy"}]
  /\ alive \in [Slots -> BOOLEAN]
  /\ repairPending \in BOOLEAN
  /\ status \in {"none", "ok", "busy"}
  /\ admit \in BOOLEAN
  /\ lock \in BOOLEAN
  /\ discovered \in [Slots -> BOOLEAN]
  /\ paused \in [Slots -> BOOLEAN]
  /\ pc \in [Slots -> {"idle", "held", "pInc", "pArm", "pClear",
                       "fInc", "fEnq", "fClear", "fDropOwn", "fDrop", "fRearm"}]
  /\ goal \in [Slots -> Groups \cup {"none"}]
  /\ genSeen \in [Slots -> 0..MaxGen]
  /\ gate \in [Slots -> {"none", "saw", "reg", "go", "rel"}]
  /\ spec \in [Groups -> BOOLEAN]
  /\ owed \in [Groups -> 0..2]
  /\ changed \in [Slots -> BOOLEAN]
  /\ rAlive \in BOOLEAN
  /\ rPaused \in BOOLEAN
  /\ rPc \in {"idle", "locked", "marked", "sampled", "scanned", "rechecked",
              "closed", "checked", "worded", "cased", "pushed"}
  /\ sampled \in 0..6
  /\ sampledHolder \subseteq Slots
  /\ sampledAct \in [Slots -> {"idle", "busy"}]
  /\ computed \in 0..6
  /\ checked \in [Slots -> BOOLEAN]

I1 == free => /\ refs = 0
              /\ holder = {}
              /\ \A g \in Groups :
                   /\ cell[g] = "none"
                   /\ pending[g].phase = "empty"

I2 == \A s \in holder : /\ loanPay[s] = payload
                        /\ ~free

Named ==
  /\ \A s \in Slots : alive[s] => IdleAct(s)
  /\ \A s \in Slots : ~alive[s] => discovered[s] /\ Done(s)
  /\ rPc = "idle"
  /\ ~repairPending
  => refs = DurableOwners

\* Each committed cell and each Armed or Flushing row needs its own queue
\* unit. Counting once per group would accept one ref while both a cell and
\* a Flushing row name the block. A holder bit does not replace that unit.
\* repair_pending is not protection. A Published row may stay protected by
\* the original holder.
UnderRef == refs >= DeliverableOwners

I9 ==
  \A g \in Groups :
    /\ (pending[g].phase /= "empty" \/ cell[g] = "commit") => ~free
    /\ owed[g] /= 0 =>
         \/ NamedMsg(g)
         \/ \E s \in Slots : ~alive[s] /\ ~discovered[s] /\ s \in holder

I10 ==
  /\ status = "ok" => ~repairPending /\ admit
  /\ status = "busy" => repairPending

I5 ==
  /\ ~rAlive => ~lock
  /\ \A s \in Slots : ~alive[s] /\ s \in holder => ~free

I8 ==
  \A s \in Slots :
    alive[s] /\ pc[s] \in {"fInc", "fEnq", "fClear", "fDrop", "fRearm"}
      => pending[goal[s]].gen = genSeen[s]

I7 ==
  \A s \in Slots :
    paused[s] =>
      /\ alive[s]
      /\ (pc[s] = "held" => s \in holder)

\* A recoverer paused after it closed admission keeps the maintenance lock.
\* New operations cannot start. A held loan may still register a release.
I7r ==
  rPaused => /\ rAlive
             /\ lock
             /\ rPc /= "idle"

\* --------------------------------------------------------------------------
\* Normal path. New operations use the admission handshake.
\* Order: load admit, publish activity, recheck admit, mutate, end activity.
\* --------------------------------------------------------------------------

AdmitPeek(s) ==
  /\ Running(s) /\ gate[s] = "none" /\ IdleAct(s)
  /\ pc[s] \in {"idle", "held"}
  /\ admit
  /\ ~Quiesced
  /\ gate' = [gate EXCEPT ![s] = "saw"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

ActReg(s) ==
  /\ Running(s) /\ gate[s] = "saw"
  /\ act' = [act EXCEPT ![s] = "busy"]
  /\ gate' = [gate EXCEPT ![s] = "reg"]
  /\ Bump(s)
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, spec, owed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

AdmitConfirm(s) ==
  /\ Running(s) /\ gate[s] = "reg"
  /\ admit
  /\ gate' = [gate EXCEPT ![s] = "go"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

\* Recheck saw admission closed. End activity and do not mutate.
AdmitAbort(s) ==
  /\ Running(s) /\ gate[s] = "reg"
  /\ ~admit
  /\ gate' = [gate EXCEPT ![s] = "none"]
  /\ act' = [act EXCEPT ![s] = "idle"]
  /\ Bump(s)
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, spec, owed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

ActEnd(s) ==
  /\ Running(s)
  /\ \/ /\ gate[s] = "go"
        /\ pc[s] \in {"idle", "held"}
     \/ /\ gate[s] = "rel"
        /\ pc[s] = "idle"
  /\ act' = [act EXCEPT ![s] = "idle"]
  /\ gate' = [gate EXCEPT ![s] = "none"]
  /\ Bump(s)
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, spec, owed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

Loan(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "idle" /\ free
  /\ ~Quiesced
  /\ holder' = holder \cup {s}
  /\ free' = FALSE
  /\ pc' = [pc EXCEPT ![s] = "held"]
  /\ loanPay' = [loanPay EXCEPT ![s] = payload]
  /\ loanGroup' = [loanGroup EXCEPT ![s] = "none"]
  /\ UNCHANGED <<refs, payload, cell, pending, journal, act, alive, repairPending, status,
                 admit, lock, discovered, paused, goal, genSeen, gate, spec, owed,
                 changed, rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

\* Park order, shared with the architecture doc and the Phase 2 results:
\* reserve Published, increment the queue ref, arm, clear the holder.
ParkStart(s, g) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "held" /\ s \in holder
  /\ ~Quiesced
  /\ pending[g].phase = "empty"
  /\ loanGroup[s] = "none" \/ loanGroup[s] = g
  /\ pending' = [pending EXCEPT ![g] = [phase |-> "pub", gen |-> 1]]
  /\ pc' = [pc EXCEPT ![s] = "pInc"]
  /\ goal' = [goal EXCEPT ![s] = g]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused, genSeen,
                 gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

ParkInc(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "pInc" /\ refs < 6
  /\ refs' = refs + 1
  /\ pc' = [pc EXCEPT ![s] = "pArm"]
  /\ owed' = [owed EXCEPT ![goal[s]] = payload]
  /\ UNCHANGED <<holder, free, payload, loanPay, loanGroup, cell, pending, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused, goal,
                 genSeen, gate, spec, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

ParkArm(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "pArm"
  /\ LET g == goal[s] IN
       \* Local reclaim may already have armed this published row.
       /\ pending[g].phase \in {"pub", "armed"}
       /\ pending' = IF pending[g].phase = "pub"
                        THEN [pending EXCEPT ![g].phase = "armed"]
                        ELSE pending
  /\ pc' = [pc EXCEPT ![s] = "pClear"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

ParkClear(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "pClear" /\ s \in holder
  /\ holder' = holder \ {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ loanGroup' = [loanGroup EXCEPT ![s] = "none"]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ UNCHANGED <<refs, free, payload, cell, pending, journal, act, alive,
                 repairPending, status, admit, lock, discovered, paused, genSeen, gate, spec,
                 owed, changed, rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct,
                 computed, checked>>

FlushCas(s, g) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "idle"
  /\ ~Quiesced
  /\ pending[g].phase = "armed"
  /\ journal[s] = "none"
  /\ journal' = [journal EXCEPT ![s] = "blk"]
  /\ pending' = [pending EXCEPT ![g].phase = "flush"]
  /\ pc' = [pc EXCEPT ![s] = "fInc"]
  /\ goal' = [goal EXCEPT ![s] = g]
  /\ genSeen' = [genSeen EXCEPT ![s] = pending[g].gen]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, act, alive,
                 repairPending, status, admit, lock, discovered, paused, gate, spec, owed,
                 changed, rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

FlushInc(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "fInc" /\ refs < 6
  /\ spec' = [spec EXCEPT ![goal[s]] = TRUE]
  /\ refs' = refs + 1
  /\ pc' = [pc EXCEPT ![s] = "fEnq"]
  /\ UNCHANGED <<holder, free, payload, loanPay, loanGroup, cell, pending, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused, goal,
                 genSeen, gate, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

FlushEnq(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "fEnq"
  /\ LET g == goal[s] IN
       /\ pending[g].phase = "flush"
       /\ pending[g].gen = genSeen[s]
       /\ cell[g] = "none"
       /\ cell' = [cell EXCEPT ![g] = "commit"]
       /\ spec' = [spec EXCEPT ![g] = FALSE]
  /\ pc' = [pc EXCEPT ![s] = "fClear"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, pending, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused, goal,
                 genSeen, gate, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

FlushFail(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "fEnq"
  /\ pc' = [pc EXCEPT ![s] = "fDrop"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 goal, genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc,
                 sampled, sampledHolder, sampledAct, computed, checked>>

FlushDrop(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "fDrop"
  /\ LET g == goal[s] IN
       /\ spec[g] /\ refs > 0
       /\ refs' = refs - 1
       /\ spec' = [spec EXCEPT ![g] = FALSE]
  /\ pc' = [pc EXCEPT ![s] = "fRearm"]
  /\ UNCHANGED <<holder, free, payload, loanPay, loanGroup, cell, pending, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused, goal,
                 genSeen, gate, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

FlushRearm(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "fRearm"
  /\ LET g == goal[s] IN
       /\ pending[g].gen = genSeen[s]
       /\ pending[g].phase \in {"flush", "armed"}
       /\ pending' = IF pending[g].phase = "flush"
                        THEN [pending EXCEPT ![g].phase = "armed"]
                        ELSE pending
       /\ journal' = [journal EXCEPT ![s] = "none"]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ genSeen' = [genSeen EXCEPT ![s] = 0]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, act, alive,
                 repairPending, status, admit, lock, discovered, paused, gate, spec, owed,
                 changed, rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

FlushClear(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "fClear"
  /\ LET g == goal[s] IN
       /\ pending[g].phase = "flush"
       /\ pending[g].gen = genSeen[s]
       /\ pending' = [pending EXCEPT ![g].phase = "empty"]
       /\ journal' = [journal EXCEPT ![s] = "none"]
  /\ pc' = [pc EXCEPT ![s] = "fDropOwn"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, act, alive,
                 repairPending, status, admit, lock, discovered, paused, goal, genSeen, gate,
                 spec, owed, changed, rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct,
                 computed, checked>>

FlushDropOwn(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "fDropOwn" /\ refs > 0
  /\ refs' = refs - 1
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ genSeen' = [genSeen EXCEPT ![s] = 0]
  /\ UNCHANGED <<holder, free, payload, loanPay, loanGroup, cell, pending, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused, gate,
                 spec, owed, changed, rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct,
                 computed, checked>>

Take(s, g) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "idle" /\ cell[g] = "commit"
  /\ ~Quiesced
  /\ s \notin holder /\ refs > 0
  /\ cell' = [cell EXCEPT ![g] = "none"]
  /\ refs' = refs - 1
  /\ holder' = holder \cup {s}
  /\ loanGroup' = [loanGroup EXCEPT ![s] = g]
  /\ owed' = [owed EXCEPT ![g] = payload]
  /\ loanPay' = [loanPay EXCEPT ![s] = payload]
  /\ pc' = [pc EXCEPT ![s] = "held"]
  /\ UNCHANGED <<free, payload, pending, journal, act, alive, repairPending, status, admit,
                 lock, discovered, paused, goal, genSeen, gate, spec, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

\* A held loan is already owned. Release does not need admit to be open.
\* It still publishes activity, so a recoverer that has closed admission sees
\* the slot busy and does not install across the release.
RelReg(s) ==
  /\ Running(s) /\ gate[s] = "none" /\ IdleAct(s)
  /\ pc[s] = "held" /\ s \in holder
  /\ act' = [act EXCEPT ![s] = "busy"]
  /\ gate' = [gate EXCEPT ![s] = "rel"]
  /\ Bump(s)
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, spec, owed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

Release(s) ==
  /\ Running(s) /\ gate[s] = "rel" /\ pc[s] = "held" /\ s \in holder
  /\ holder' = holder \ {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ owed' = IF loanGroup[s] = "none" THEN owed ELSE [owed EXCEPT ![loanGroup[s]] = 0]
  /\ loanGroup' = [loanGroup EXCEPT ![s] = "none"]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ UNCHANGED <<refs, free, payload, cell, pending, journal, act, alive,
                 repairPending, status, admit, lock, discovered, paused, goal, genSeen, gate,
                 spec, changed, rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct,
                 computed, checked>>

Pause(s) ==
  /\ alive[s] /\ ~paused[s]
  /\ ~(QuiesceOnRequest /\ Outstanding)
  /\ paused' = [paused EXCEPT ![s] = TRUE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered,
                 pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

Resume(s) ==
  /\ alive[s] /\ paused[s]
  /\ paused' = [paused EXCEPT ![s] = FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered,
                 pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

\* Death drops the slot lock. Locals die with the process. The activity word,
\* the journal, the holder bit, and the loan record stay in shared memory.
Crash(s) ==
  /\ alive[s]
  /\ alive' = [alive EXCEPT ![s] = FALSE]
  /\ paused' = [paused EXCEPT ![s] = FALSE]
  /\ discovered' = [discovered EXCEPT ![s] = FALSE]
  /\ gate' = [gate EXCEPT ![s] = "none"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, repairPending, status, admit, lock, pc, goal, genSeen, spec,
                 owed, changed, rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct,
                 computed, checked>>

Discover(s) ==
  /\ ~alive[s] /\ ~discovered[s]
  /\ discovered' = [discovered EXCEPT ![s] = TRUE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, paused,
                 pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

SetPending(s) ==
  /\ ~alive[s] /\ discovered[s] /\ ~repairPending
  /\ ~Done(s)
  /\ repairPending' = TRUE
  /\ status' = "none"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

\* --------------------------------------------------------------------------
\* Local recovery. Every guard below is durable shared state: the dropped
\* lock, the holder bit, the loan record, the pending row, the cell, the
\* activity word, and the requeue journal. pc, spec, goal, owed, and gate
\* are not read.
\* --------------------------------------------------------------------------

\* OldUnderRef restores the rejected rule: arm a Published row without a
\* confirmed ref. The safe rule leaves the row Published. Full recovery arms
\* it only after the installed count includes that row.
LocalArm(s) ==
  /\ OldUnderRef
  /\ ~alive[s] /\ discovered[s] /\ repairPending
  /\ s \in holder
  /\ \E g \in Groups :
       /\ pending[g].phase = "pub"
       /\ (loanGroup[s] = "none" \/ loanGroup[s] = g)
       /\ pending' = [pending EXCEPT ![g].phase = "armed"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

\* The loan record names the group, the row is empty, and the cell is empty.
\* The safe rule publishes Published and keeps the holder. It does not add a
\* ref, and Flush cannot take Published. OldUnderRef publishes Armed instead.
LocalPark(s) ==
  /\ ~alive[s] /\ discovered[s] /\ repairPending
  /\ s \in holder
  /\ loanGroup[s] /= "none"
  /\ LET g == loanGroup[s] IN
       /\ pending[g].phase = "empty"
       /\ cell[g] = "none"
       /\ pending' = [pending EXCEPT ![g] = [phase |-> IF OldUnderRef THEN "armed" ELSE "pub",
                                            gen |-> 1]]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

\* Drop a dead consumer holder only when a committed cell or an Armed row
\* already names the message. A Flushing row is not that proof. A Published
\* row is not that proof either: the increment may be missing, so the holder
\* stays. OldUnderRef drops the holder as soon as the row is Armed.
LocalDropHolder(s) ==
  /\ ~alive[s] /\ discovered[s] /\ repairPending
  /\ s \in holder
  /\ IF loanGroup[s] /= "none"
       THEN \/ cell[loanGroup[s]] = "commit"
            \/ pending[loanGroup[s]].phase = "armed"
       ELSE \/ \E g \in Groups : pending[g].phase \in {"armed", "flush"}
                               \/ cell[g] = "commit"
            \/ /\ \A g \in Groups : pending[g].phase = "empty" /\ cell[g] = "none"
               /\ ~OldUnderRef
            \/ /\ OldUnderRef
               /\ \A g \in Groups : pending[g].phase = "empty" /\ cell[g] = "none"
  /\ holder' = holder \ {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ loanGroup' = [loanGroup EXCEPT ![s] = "none"]
  /\ UNCHANGED <<refs, free, payload, cell, pending, journal, act, alive,
                 repairPending, status, admit, lock, discovered, paused, pc, goal, genSeen,
                 gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

\* The journal names the block, not the group. Rearm only when exactly one
\* row for that block is flushing and no live slot is inside a requeue.
\* Otherwise leave every row unchanged. Do not drop a ref.
LocalRearm(s) ==
  /\ ~alive[s] /\ discovered[s] /\ repairPending
  /\ journal[s] = "blk"
  /\ LET unique == Cardinality(Flushing) = 1 /\ ~LiveJournal IN
       /\ unique =>
            pending' = [g \in Groups |->
                          IF pending[g].phase = "flush"
                          THEN [phase |-> "armed", gen |-> pending[g].gen]
                          ELSE pending[g]]
       /\ ~unique => UNCHANGED pending
  /\ journal' = [journal EXCEPT ![s] = "none"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, act, alive,
                 repairPending, status, admit, lock, discovered, paused, pc, goal, genSeen,
                 gate, spec, owed, changed, rAlive, rPaused, rPc, sampled, sampledHolder,
                 sampledAct, computed, checked>>

\* Clear the leftover activity word. The holder may stay while it protects a
\* Published row. Do not drop a ref.
LocalIdle(s) ==
  /\ ~alive[s] /\ discovered[s] /\ repairPending
  /\ journal[s] = "none"
  /\ act[s] = "busy"
  /\ act' = [act EXCEPT ![s] = "idle"]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ genSeen' = [genSeen EXCEPT ![s] = 0]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, alive, repairPending, status, admit, lock, discovered, paused,
                 gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

\* Real free rule: the block word reached zero. DurableOwners is not read.
LocalFree ==
  /\ Orphan
  /\ free' = TRUE
  /\ payload' = IF payload < 2 THEN payload + 1 ELSE payload
  /\ UNCHANGED <<refs, holder, loanPay, loanGroup, cell, pending, journal, act,
                 alive, repairPending, status, admit, lock, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

\* --------------------------------------------------------------------------
\* Full recovery. The flag is stored before admission closes and before any
\* block-word install. Crash does not write the flag.
\* --------------------------------------------------------------------------

RLock ==
  /\ RRunning /\ rPc = "idle" /\ ~lock
  /\ lock' = TRUE
  /\ rPc' = "locked"
  /\ status' = "none"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, admit, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPaused,
                 sampled, sampledHolder, sampledAct, computed, checked>>

\* Persist repair_pending before the dangerous window. A later crash cannot
\* be relied on to write this flag.
RMark ==
  /\ RRunning /\ rPc = "locked"
  /\ repairPending' = TRUE
  /\ rPc' = "marked"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, status, admit, lock, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed, checked>>

RBusy ==
  /\ RRunning /\ rPc \in {"marked", "closed", "checked", "worded"}
  /\ \/ \E s \in Slots : alive[s] /\ ~IdleAct(s)
     \/ \E s \in Slots : ~alive[s] /\ ~Ready(s)
  /\ admit' = TRUE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ repairPending' = TRUE
  /\ status' = "busy"
  /\ checked' = [s \in Slots |-> FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed>>

RSample ==
  /\ RRunning /\ rPc = "marked"
  /\ \A s \in Slots : alive[s] => IdleAct(s)
  /\ \A s \in Slots : ~alive[s] => Ready(s)
  /\ sampled' = refs
  /\ sampledHolder' = holder
  /\ sampledAct' = act
  /\ changed' = [s \in Slots |-> FALSE]
  /\ rPc' = "sampled"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, rAlive, rPaused, computed, checked>>

\* Scan counts durable owners only. The speculative ghost is not visible.
RScan ==
  /\ RRunning /\ rPc = "sampled"
  /\ computed' = DurableOwners
  /\ rPc' = "scanned"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPaused,
                 sampled, sampledHolder, sampledAct, checked>>

RRecheck ==
  /\ RRunning /\ rPc = "scanned"
  /\ \A s \in Slots : ~changed[s]
  /\ \A s \in Slots : act[s] = sampledAct[s]
  /\ \A s \in Slots : alive[s] => IdleAct(s)
  /\ \A s \in Slots : ~alive[s] => Ready(s)
  /\ rPc' = "rechecked"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPaused,
                 sampled, sampledHolder, sampledAct, computed, checked>>

RClose ==
  /\ RRunning /\ rPc = "rechecked"
  /\ admit' = FALSE
  /\ rPc' = "closed"
  /\ checked' = [s \in Slots |-> FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPaused,
                 sampled, sampledHolder, sampledAct, computed>>

\* One activity word per step. This is not a multi-word atomic read.
RCheck(s) ==
  /\ RRunning /\ rPc \in {"closed", "checked"}
  /\ ~checked[s]
  /\ act[s] = sampledAct[s]
  /\ alive[s] => IdleAct(s)
  /\ ~alive[s] => Ready(s)
  /\ ~changed[s]
  /\ checked' = [checked EXCEPT ![s] = TRUE]
  /\ rPc' = IF \A t \in Slots : t = s \/ checked[t] THEN "checked" ELSE rPc
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPaused,
                 sampled, sampledHolder, sampledAct, computed>>

RAbort ==
  /\ RRunning /\ rPc \in {"sampled", "scanned", "rechecked", "closed", "checked",
                          "worded", "cased", "pushed"}
  /\ \/ \E s \in Slots : changed[s]
     \/ \E s \in Slots : alive[s] /\ ~IdleAct(s)
     \/ /\ rPc /= "pushed"
        /\ \E s \in Slots : ~alive[s] /\ ~Ready(s)
     \/ /\ rPc = "pushed"
        /\ \E s \in Slots : ~alive[s] /\ (~discovered[s] \/ act[s] /= "idle"
                                         \/ journal[s] /= "none")
     \/ /\ rPc \in {"checked", "worded", "cased"}
        /\ \E s \in Slots : ~alive[s] /\ ~Ready(s)
     \/ \E s \in Slots : act[s] /= sampledAct[s] /\ rPc \in {"sampled", "scanned", "rechecked",
                                                            "closed", "checked", "worded"}
     \/ /\ rPc \in {"cased", "pushed"}
        /\ refs /= DurableOwners
  /\ admit' = TRUE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ repairPending' = TRUE
  /\ status' = "busy"
  /\ checked' = [s \in Slots |-> FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed>>

\* Load the block word. Holder bits and queue refs are one word. This load
\* does not check activity, the journal, or liveness.
RWord ==
  /\ RRunning /\ rPc = "checked"
  /\ \A s \in Slots : checked[s]
  /\ refs = sampled
  /\ holder = sampledHolder
  /\ rPc' = "worded"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPaused,
                 sampled, sampledHolder, sampledAct, computed, checked>>

RRefuse ==
  /\ RRunning /\ rPc \in {"checked", "worded"}
  /\ \/ refs /= sampled
     \/ holder /= sampledHolder
  /\ admit' = TRUE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ repairPending' = TRUE
  /\ status' = "busy"
  /\ checked' = [s \in Slots |-> FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed>>

\* CAS of the sampled block word only. The compare is the holder bits and
\* the queue refs in that word. It does not read activity, the journal,
\* liveness, pending rows, or admit. A slot may die after the last check
\* and before this CAS. Death itself does not change the block word.
RCas ==
  /\ RRunning /\ rPc = "worded"
  /\ refs = sampled
  /\ holder = sampledHolder
  /\ refs' = computed
  /\ rPc' = "cased"
  /\ UNCHANGED <<holder, free, payload, loanPay, loanGroup, cell, pending, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed, checked>>

\* Success reads durable state only. owed is a ghost invariant. It does not
\* authorize RClear or RFinish.
Settled ==
  /\ refs = DurableOwners
  /\ ~Orphan
  /\ \A g \in Groups : pending[g].phase \notin {"pub", "flush"}
  /\ \A s \in Slots : alive[s] => IdleAct(s)
  /\ \A s \in Slots : ~alive[s] => discovered[s] /\ Done(s)

\* Full recovery reclaims an orphan itself. It does not wait for LocalFree.
\* The push follows the block word reaching zero.
RPush ==
  /\ RRunning /\ rPc = "cased"
  /\ refs = DurableOwners
  /\ LET empty == refs = 0 /\ holder = {} IN
       /\ free' = IF empty THEN TRUE ELSE free
       /\ payload' = IF empty /\ ~free /\ payload < 2 THEN payload + 1 ELSE payload
  /\ rPc' = "pushed"
  /\ UNCHANGED <<refs, holder, loanPay, loanGroup, cell, pending, journal, act,
                 alive, repairPending, status, admit, lock, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed, checked>>

\* The installed count already includes a Published row. Arm it, then the
\* dead holder can be dropped. Admission stays closed, so Flush cannot run.
RArmPub(g) ==
  /\ RRunning /\ rPc = "pushed"
  /\ refs = DurableOwners
  /\ pending[g].phase = "pub"
  /\ pending' = [pending EXCEPT ![g].phase = "armed"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

\* A flushing row left by a dead executor returns to Armed. The speculative
\* ref is not dropped here. The installed count already matches the named rows.
RRearmFlush(g) ==
  /\ RRunning /\ rPc = "pushed"
  /\ refs = DurableOwners
  /\ pending[g].phase = "flush"
  /\ ~LiveJournal
  /\ pending' = [pending EXCEPT ![g].phase = "armed"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked>>

\* Drop a dead holder only after a committed cell or an armed row names the
\* message. A Published row is armed first.
RDropPark(s) ==
  /\ RRunning /\ rPc = "pushed"
  /\ refs = DurableOwners
  /\ ~alive[s] /\ discovered[s] /\ s \in holder
  /\ IF loanGroup[s] /= "none"
       THEN \/ cell[loanGroup[s]] = "commit"
            \/ pending[loanGroup[s]].phase = "armed"
       ELSE \/ \E g \in Groups : pending[g].phase = "armed"
                               \/ cell[g] = "commit"
            \/ \A g \in Groups : pending[g].phase = "empty" /\ cell[g] = "none"
  /\ holder' = holder \ {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ loanGroup' = [loanGroup EXCEPT ![s] = "none"]
  /\ UNCHANGED <<refs, free, payload, cell, pending, journal, act, alive,
                 repairPending, status, admit, lock, discovered, paused, pc, goal, genSeen,
                 gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

RClear ==
  /\ RRunning /\ rPc = "pushed"
  /\ ~ForbidDone
  /\ Settled
  /\ repairPending' = FALSE
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, status, admit, lock, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

RFinish ==
  /\ RRunning /\ rPc = "pushed"
  /\ ~repairPending
  /\ Settled
  /\ admit' = TRUE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ status' = "ok"
  /\ checked' = [s \in Slots |-> FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed>>

\* SIGSTOP of the recoverer. The OFD lock stays held. Admission stays as it is.
RPause ==
  /\ rAlive /\ ~rPaused /\ rPc /= "idle"
  /\ ~(QuiesceOnRequest /\ Outstanding)
  /\ rPaused' = TRUE
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

RResume ==
  /\ rAlive /\ rPaused
  /\ rPaused' = FALSE
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

\* SIGKILL. The kernel drops the maintenance lock. The dying recoverer does
\* not write repair_pending, admit, or a status. If admission was closed, it
\* stays closed. The next recoverer sees the free lock and the closed flag.
RCrash ==
  /\ AllowRecovererCrash
  /\ rAlive /\ rPc /= "idle"
  /\ rAlive' = FALSE
  /\ rPaused' = FALSE
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ checked' = [s \in Slots |-> FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, sampled,
                 sampledHolder, sampledAct, computed>>

RRestart ==
  /\ ~rAlive
  /\ rAlive' = TRUE
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

\* After takeover, a closed admission flag is itself the anomaly. The next
\* recoverer stores repair_pending if the dead recoverer had already marked
\* the region, or if admission is still closed.
RSeeClosed ==
  /\ RRunning /\ rPc = "idle" /\ ~admit /\ ~repairPending
  /\ repairPending' = TRUE
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, status, admit, lock, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked>>

Next ==
  \/ \E s \in Slots :
       \/ AdmitPeek(s) \/ ActReg(s) \/ AdmitConfirm(s) \/ AdmitAbort(s) \/ ActEnd(s)
       \/ Loan(s) \/ ParkInc(s) \/ ParkArm(s) \/ ParkClear(s)
       \/ FlushInc(s) \/ FlushEnq(s) \/ FlushFail(s) \/ FlushDrop(s)
       \/ FlushRearm(s) \/ FlushClear(s) \/ FlushDropOwn(s)
       \/ RelReg(s) \/ Release(s)
       \/ Pause(s) \/ Resume(s) \/ Crash(s) \/ Discover(s) \/ SetPending(s)
       \/ LocalArm(s) \/ LocalPark(s) \/ LocalDropHolder(s) \/ LocalRearm(s)
       \/ LocalIdle(s) \/ RCheck(s)
       \/ \E g \in Groups : ParkStart(s, g) \/ FlushCas(s, g) \/ Take(s, g)
  \/ LocalFree
  \/ RLock \/ RMark \/ RSample \/ RBusy \/ RScan \/ RRecheck \/ RClose \/ RAbort
  \/ RWord \/ RCas \/ RRefuse \/ RPush \/ RClear \/ RFinish
  \/ \E g \in Groups : RArmPub(g) \/ RRearmFlush(g)
  \/ \E s \in Slots : RDropPark(s)
  \/ RPause \/ RResume \/ RCrash \/ RRestart \/ RSeeClosed

I6 == [](Outstanding => <> ~Outstanding)

Spec == Init /\ [][Next]_vars

FairSpec ==
  /\ Spec
  /\ \A s \in Slots :
       /\ WF_vars(Resume(s))
       /\ WF_vars(Discover(s))
       /\ WF_vars(SetPending(s))
       /\ WF_vars(LocalArm(s))
       /\ WF_vars(LocalPark(s))
       /\ WF_vars(LocalDropHolder(s))
       /\ WF_vars(LocalRearm(s))
       /\ WF_vars(LocalIdle(s))
       /\ WF_vars(ActReg(s))
       /\ WF_vars(AdmitConfirm(s))
       /\ WF_vars(AdmitAbort(s))
       /\ WF_vars(ActEnd(s))
       /\ WF_vars(ParkInc(s)) /\ WF_vars(ParkArm(s)) /\ WF_vars(ParkClear(s))
       /\ WF_vars(FlushInc(s)) /\ WF_vars(FlushEnq(s)) /\ WF_vars(FlushFail(s))
       /\ WF_vars(FlushClear(s))
       /\ WF_vars(FlushDropOwn(s)) /\ WF_vars(FlushDrop(s)) /\ WF_vars(FlushRearm(s))
       /\ WF_vars(RelReg(s)) /\ WF_vars(Release(s))
       /\ WF_vars(RCheck(s))
  /\ WF_vars(LocalFree)
  /\ WF_vars(RRestart)
  /\ WF_vars(RSeeClosed)
  /\ WF_vars(RLock)
  /\ WF_vars(RMark)
  /\ WF_vars(RSample)
  /\ WF_vars(RScan)
  /\ WF_vars(RRecheck)
  /\ WF_vars(RClose)
  /\ WF_vars(RWord)
  /\ WF_vars(RCas)
  /\ WF_vars(RPush)
  /\ \A g \in Groups : WF_vars(RArmPub(g)) /\ WF_vars(RRearmFlush(g))
  /\ \A s \in Slots : WF_vars(RDropPark(s))
  /\ WF_vars(RClear)
  /\ WF_vars(RFinish)
  /\ WF_vars(RAbort)
  /\ WF_vars(RRefuse)
  /\ WF_vars(RBusy)
  /\ WF_vars(RResume)

=============================================================================
