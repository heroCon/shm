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

CONSTANTS AllowRecovererCrash, QuiesceOnRequest, ForbidDone, OldUnderRef,
          OldReturnSample, OldLocalRace, OldRepairClear

Slots == {"s1", "s2"}
Groups == {"g1", "g2"}
MaxGen == 1
MaxAdmitGen == 2
MaxRepair == 2

VARIABLES
  \* Durable shared memory.
  refs, holder, free, payload, loanPay, loanGroup,
  cell, pending, journal, act,
  alive, repairPending, repairSeq, status, admit, admitGen, lock,
  \* Durable observation of a dropped slot lock. The kernel drops the lock;
  \* discovery is a later read of that fact.
  discovered, paused,
  \* Ghost: endpoint and recoverer locals, plus the delivery obligation.
  pc, goal, genSeen, gate, spec, owed, changed,
  rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked,
  retTicket, claimedSeq

vars == <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
          journal, act, alive, repairPending, repairSeq, status, admit, admitGen, lock,
          discovered, paused, pc, goal, genSeen, gate, spec, owed, changed,
          rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked,
          retTicket, claimedSeq>>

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

NextAdmitGen == IF admitGen < MaxAdmitGen THEN admitGen + 1 ELSE admitGen
NextRepair == IF repairSeq < MaxRepair THEN repairSeq + 1 ELSE repairSeq
LocalOpen == OldLocalRace \/ ~lock
MidReturn == \E s \in Slots : alive[s] /\ pc[s] = "rPush"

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
  /\ repairSeq = 0
  /\ status = "none"
  /\ admit = TRUE
  /\ admitGen = 1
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
  /\ retTicket = [s \in Slots |-> 0]
  /\ claimedSeq = 0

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
  /\ repairSeq \in 0..MaxRepair
  /\ repairPending <=> repairSeq > 0
  /\ status \in {"none", "ok", "busy"}
  /\ admit \in BOOLEAN
  /\ admitGen \in 1..MaxAdmitGen
  /\ lock \in BOOLEAN
  /\ discovered \in [Slots -> BOOLEAN]
  /\ paused \in [Slots -> BOOLEAN]
  /\ pc \in [Slots -> {"idle", "held", "pInc", "pArm", "pClear",
                       "fInc", "fEnq", "fClear", "fDropOwn", "fDrop", "fRearm",
                       "rPush"}]
  /\ goal \in [Slots -> Groups \cup {"none"}]
  /\ genSeen \in [Slots -> 0..MaxGen]
  /\ gate \in [Slots -> {"none", "saw", "reg", "go", "rel"}]
  /\ spec \in [Groups -> BOOLEAN]
  /\ owed \in [Groups -> 0..2]
  /\ changed \in [Slots -> BOOLEAN]
  /\ rAlive \in BOOLEAN
  /\ rPaused \in BOOLEAN
  /\ rPc \in {"idle", "locked", "marked", "sampled", "scanned", "rechecked",
              "closed", "checked", "worded", "cased", "pushed", "acked"}
  /\ sampled \in 0..6
  /\ sampledHolder \subseteq Slots
  /\ sampledAct \in [Slots -> {"idle", "busy"}]
  /\ computed \in 0..6
  /\ checked \in [Slots -> BOOLEAN]
  /\ retTicket \in [Slots -> 0..MaxAdmitGen]
  /\ claimedSeq \in 0..MaxRepair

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
  /\ status = "ok" => admit
  /\ status = "busy" => repairPending

\* An orphan left after admission is open, with no live returner still
\* deciding the push, must still have a repair request.
KeptRequest ==
  Orphan /\ admit /\ ~MidReturn /\ (\A s \in Slots : alive[s] => IdleAct(s))
    => repairPending \/ (\E s \in Slots : ~alive[s] /\ ~Done(s))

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
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

ActReg(s) ==
  /\ Running(s) /\ gate[s] = "saw"
  /\ act' = [act EXCEPT ![s] = "busy"]
  /\ gate' = [gate EXCEPT ![s] = "reg"]
  /\ Bump(s)
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, spec, owed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

AdmitConfirm(s) ==
  /\ Running(s) /\ gate[s] = "reg"
  /\ admit
  /\ gate' = [gate EXCEPT ![s] = "go"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 changed, rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

ParkInc(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "pInc" /\ refs < 6
  /\ refs' = refs + 1
  /\ pc' = [pc EXCEPT ![s] = "pArm"]
  /\ owed' = [owed EXCEPT ![goal[s]] = payload]
  /\ UNCHANGED <<holder, free, payload, loanPay, loanGroup, cell, pending, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused, goal,
                 genSeen, gate, spec, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 changed, rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

FlushInc(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "fInc" /\ refs < 6
  /\ spec' = [spec EXCEPT ![goal[s]] = TRUE]
  /\ refs' = refs + 1
  /\ pc' = [pc EXCEPT ![s] = "fEnq"]
  /\ UNCHANGED <<holder, free, payload, loanPay, loanGroup, cell, pending, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused, goal,
                 genSeen, gate, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

FlushFail(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "fEnq"
  /\ pc' = [pc EXCEPT ![s] = "fDrop"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 goal, genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc,
                 sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 changed, rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

FlushDropOwn(s) ==
  /\ Running(s) /\ gate[s] = "go" /\ pc[s] = "fDropOwn" /\ refs > 0
  /\ refs' = refs - 1
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ goal' = [goal EXCEPT ![s] = "none"]
  /\ genSeen' = [genSeen EXCEPT ![s] = 0]
  /\ UNCHANGED <<holder, free, payload, loanPay, loanGroup, cell, pending, journal,
                 act, alive, repairPending, status, admit, lock, discovered, paused, gate,
                 spec, owed, changed, rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct,
                 computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

\* A held loan is already owned. Release does not need admit to be open.
\* It still publishes activity, so a recoverer that has closed admission sees
\* the slot busy and does not install across the release.
\* The return ticket is sampled before the holder drop. OldReturnSample
\* leaves the ticket empty until after the zero, which is the 1ce8c4f rule.
RelReg(s) ==
  /\ Running(s) /\ gate[s] = "none" /\ IdleAct(s)
  /\ pc[s] = "held" /\ s \in holder
  /\ act' = [act EXCEPT ![s] = "busy"]
  /\ gate' = [gate EXCEPT ![s] = "rel"]
  /\ retTicket' = [retTicket EXCEPT ![s] = IF OldReturnSample THEN 0
                                          ELSE IF admit THEN admitGen ELSE 0]
  /\ Bump(s)
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, alive, repairPending, repairSeq, status, admit, admitGen, lock,
                 discovered, paused, pc, goal, genSeen, spec, owed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked,
                 claimedSeq>>

Release(s) ==
  /\ Running(s) /\ gate[s] = "rel" /\ pc[s] = "held" /\ s \in holder
  /\ holder' = holder \ {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ owed' = IF loanGroup[s] = "none" THEN owed ELSE [owed EXCEPT ![loanGroup[s]] = 0]
  /\ loanGroup' = [loanGroup EXCEPT ![s] = "none"]
  /\ pc' = [pc EXCEPT ![s] = IF refs = 0 /\ holder = {s} THEN "rPush" ELSE "idle"]
  /\ UNCHANGED <<refs, free, payload, cell, pending, journal, act, alive,
                 repairPending, repairSeq, status, admit, admitGen, lock, discovered, paused,
                 goal, genSeen, gate, spec, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, retTicket, claimedSeq>>

\* Old protocol: the first admit sample is after the zero.
RelSample(s) ==
  /\ OldReturnSample
  /\ Running(s) /\ gate[s] = "rel" /\ pc[s] = "rPush"
  /\ retTicket[s] = 0
  /\ retTicket' = [retTicket EXCEPT ![s] = admitGen]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, repairSeq, status, admit, admitGen, lock,
                 discovered, paused, pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked,
                 claimedSeq>>

\* Push only while the ticket is the current open generation. The old
\* protocol pushes whenever admission is open at this sample.
RelPush(s) ==
  /\ Running(s) /\ gate[s] = "rel" /\ pc[s] = "rPush"
  /\ IF OldReturnSample
       THEN admit /\ retTicket[s] /= 0
       ELSE Orphan /\ admit /\ retTicket[s] = admitGen /\ retTicket[s] /= 0
  /\ free' = TRUE
  /\ payload' = IF payload < 2 THEN payload + 1 ELSE payload
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ retTicket' = [retTicket EXCEPT ![s] = 0]
  /\ UNCHANGED <<refs, holder, loanPay, loanGroup, cell, pending, journal, act, alive,
                 repairPending, repairSeq, status, admit, admitGen, lock, discovered, paused,
                 goal, genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, claimedSeq>>

\* The ticket is closed or stale. Recovery owns the return.
RelDefer(s) ==
  /\ Running(s) /\ gate[s] = "rel" /\ pc[s] = "rPush"
  /\ Orphan
  /\ IF OldReturnSample
       THEN ~admit /\ retTicket[s] /= 0
       ELSE ~admit \/ retTicket[s] /= admitGen \/ retTicket[s] = 0
  /\ repairPending' = TRUE
  /\ repairSeq' = NextRepair
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ retTicket' = [retTicket EXCEPT ![s] = 0]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, status, admit, admitGen, lock, discovered, paused,
                 goal, genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, claimedSeq>>

\* The block is already free or already reused. The safe returner gives up.
\* The old returner can still push, which is the stale free-list write.
RelGiveUp(s) ==
  /\ Running(s) /\ gate[s] = "rel" /\ pc[s] = "rPush"
  /\ ~Orphan
  /\ IF OldReturnSample THEN ~admit /\ retTicket[s] /= 0 ELSE TRUE
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ retTicket' = [retTicket EXCEPT ![s] = 0]
  /\ repairPending' = TRUE
  /\ repairSeq' = NextRepair
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, status, admit, admitGen, lock, discovered, paused,
                 goal, genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, claimedSeq>>

Pause(s) ==
  /\ alive[s] /\ ~paused[s]
  /\ ~(QuiesceOnRequest /\ Outstanding)
  /\ paused' = [paused EXCEPT ![s] = TRUE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered,
                 pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

Resume(s) ==
  /\ alive[s] /\ paused[s]
  /\ paused' = [paused EXCEPT ![s] = FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered,
                 pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

Discover(s) ==
  /\ ~alive[s] /\ ~discovered[s]
  /\ discovered' = [discovered EXCEPT ![s] = TRUE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, paused,
                 pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

SetPending(s) ==
  /\ ~alive[s] /\ discovered[s] /\ ~repairPending
  /\ ~Done(s)
  /\ repairPending' = TRUE
  /\ repairSeq' = NextRepair
  /\ status' = "none"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, admit, admitGen, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked,
                 retTicket, claimedSeq>>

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
  /\ LocalOpen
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
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

\* The loan record names the group, the row is empty, and the cell is empty.
\* The safe rule publishes Published and keeps the holder. It does not add a
\* ref, and Flush cannot take Published. OldUnderRef publishes Armed instead.
LocalPark(s) ==
  /\ LocalOpen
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
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

\* Drop a dead consumer holder only when a committed cell or an Armed row
\* already names the message. A Flushing row is not that proof. A Published
\* row is not that proof either: the increment may be missing, so the holder
\* stays. OldUnderRef drops the holder as soon as the row is Armed.
LocalDropHolder(s) ==
  /\ LocalOpen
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
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

\* The journal names the block, not the group. Rearm only when exactly one
\* row for that block is flushing and no live slot is inside a requeue.
\* Otherwise leave every row unchanged. Do not drop a ref.
LocalRearm(s) ==
  /\ LocalOpen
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
                 sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

\* Real free rule: the block word reached zero. DurableOwners is not read.
LocalFree ==
  /\ LocalOpen
  /\ admit
  /\ ~MidReturn
  /\ Orphan
  /\ free' = TRUE
  /\ payload' = IF payload < 2 THEN payload + 1 ELSE payload
  /\ UNCHANGED <<refs, holder, loanPay, loanGroup, cell, pending, journal, act,
                 alive, repairPending, status, admit, lock, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

\* External local redelivery. It adds the queue ref and the committed cell,
\* then drops the holder. The safe rule cannot run while full recovery holds
\* the maintenance lock. OldLocalRace restores that overlap.
LocalRedeliver(s) ==
  /\ LocalOpen
  /\ ~alive[s] /\ discovered[s] /\ repairPending
  /\ s \in holder
  /\ refs < 6
  /\ \A g \in Groups : cell[g] = "none" /\ pending[g].phase = "empty"
  /\ \E g \in Groups :
       /\ loanGroup[s] = "none" \/ loanGroup[s] = g
       /\ cell' = [cell EXCEPT ![g] = "commit"]
  /\ refs' = refs + 1
  /\ holder' = holder \ {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ loanGroup' = [loanGroup EXCEPT ![s] = "none"]
  /\ UNCHANGED <<free, payload, pending, journal, act, alive, repairPending, repairSeq,
                 status, admit, admitGen, lock, discovered, paused, pc, goal, genSeen,
                 gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, retTicket, claimedSeq>>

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
                 sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

\* Persist repair_pending before the dangerous window. A later crash cannot
\* be relied on to write this flag.
RMark ==
  /\ RRunning /\ rPc = "locked"
  /\ repairPending' = TRUE
  /\ repairSeq' = IF repairSeq = 0 THEN 1 ELSE repairSeq
  /\ claimedSeq' = IF repairSeq = 0 THEN 1 ELSE repairSeq
  /\ rPc' = "marked"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, status, admit, admitGen, lock, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed, checked, retTicket>>

\* While the recoverer holds the lock, it reclaims a discovered dead slot
\* itself. External local recovery stays out. A dead holder that still
\* protects a Published row stays until the install arms that row.
RIdleDead(s) ==
  /\ RRunning /\ rPc \in {"marked", "pushed"}
  /\ ~alive[s] /\ discovered[s] /\ act[s] = "busy"
  /\ act' = [act EXCEPT ![s] = "idle"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, alive, repairPending, repairSeq, status, admit, admitGen, lock,
                 discovered, paused, pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked,
                 retTicket, claimedSeq>>

RRearmDead(s) ==
  /\ RRunning /\ rPc \in {"marked", "pushed"}
  /\ ~alive[s] /\ discovered[s] /\ journal[s] = "blk"
  /\ LET unique == Cardinality(Flushing) = 1 /\ ~LiveJournal IN
       /\ unique =>
            pending' = [g \in Groups |->
                          IF pending[g].phase = "flush"
                          THEN [phase |-> "armed", gen |-> pending[g].gen]
                          ELSE pending[g]]
       /\ ~unique => UNCHANGED pending
  /\ journal' = [journal EXCEPT ![s] = "none"]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, act, alive,
                 repairPending, repairSeq, status, admit, admitGen, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, retTicket, claimedSeq>>

RParkDead(s) ==
  /\ RRunning /\ rPc \in {"marked", "pushed"}
  /\ ~alive[s] /\ discovered[s] /\ s \in holder
  /\ loanGroup[s] /= "none"
  /\ LET g == loanGroup[s] IN
       /\ pending[g].phase = "empty"
       /\ cell[g] = "none"
       /\ pending' = [pending EXCEPT ![g] = [phase |-> "pub", gen |-> 1]]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, journal,
                 act, alive, repairPending, repairSeq, status, admit, admitGen, lock,
                 discovered, paused, pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked,
                 retTicket, claimedSeq>>

RDropDead(s) ==
  /\ RRunning /\ rPc \in {"marked", "pushed"}
  /\ ~alive[s] /\ discovered[s] /\ s \in holder
  /\ IF loanGroup[s] /= "none"
       THEN \/ cell[loanGroup[s]] = "commit"
            \/ pending[loanGroup[s]].phase = "armed"
       ELSE \/ \E g \in Groups : pending[g].phase \in {"armed", "flush"}
                               \/ cell[g] = "commit"
            \/ \A g \in Groups : pending[g].phase = "empty" /\ cell[g] = "none"
  /\ holder' = holder \ {s}
  /\ loanPay' = [loanPay EXCEPT ![s] = 0]
  /\ loanGroup' = [loanGroup EXCEPT ![s] = "none"]
  /\ UNCHANGED <<refs, free, payload, cell, pending, journal, act, alive,
                 repairPending, repairSeq, status, admit, admitGen, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, retTicket, claimedSeq>>

RBusy ==
  /\ RRunning /\ rPc \in {"marked", "closed", "checked", "worded"}
  /\ \/ \E s \in Slots : alive[s] /\ ~IdleAct(s)
     \/ /\ rPc /= "marked"
        /\ \E s \in Slots : ~alive[s] /\ ~Ready(s)
     \/ /\ rPc = "marked"
        /\ \E s \in Slots : ~alive[s] /\ ~discovered[s]
  /\ admit' = TRUE
  /\ admitGen' = NextAdmitGen
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ repairPending' = TRUE
  /\ repairSeq' = IF repairSeq = 0 THEN 1 ELSE repairSeq
  /\ status' = "busy"
  /\ checked' = [s \in Slots |-> FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed, retTicket, claimedSeq>>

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
                 pc, goal, genSeen, gate, spec, owed, rAlive, rPaused, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

\* Scan counts durable owners only. The speculative ghost is not visible.
RScan ==
  /\ RRunning /\ rPc = "sampled"
  /\ computed' = DurableOwners
  /\ rPc' = "scanned"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPaused,
                 sampled, sampledHolder, sampledAct, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

RClose ==
  /\ RRunning /\ rPc = "rechecked"
  /\ admit' = FALSE
  /\ rPc' = "closed"
  /\ checked' = [s \in Slots |-> FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPaused,
                 sampled, sampledHolder, sampledAct, computed, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 sampled, sampledHolder, sampledAct, computed, repairSeq, admitGen, retTicket, claimedSeq>>

RAbort ==
  /\ RRunning /\ rPc \in {"sampled", "scanned", "rechecked", "closed", "checked",
                          "worded", "cased", "pushed", "acked"}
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
  /\ admitGen' = NextAdmitGen
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ repairPending' = TRUE
  /\ repairSeq' = IF repairSeq = 0 THEN 1 ELSE repairSeq
  /\ status' = "busy"
  /\ checked' = [s \in Slots |-> FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed, retTicket, claimedSeq>>

\* Load the block word. Holder bits and queue refs are one word. This load
\* does not check activity, the journal, or liveness.
\* Reload the block word after the scan. The earlier sample is not the
\* compare value. A local redelivery between the scan and this reload is
\* visible here, and the later CAS installs the earlier count.
RWord ==
  /\ RRunning /\ rPc = "checked"
  /\ \A s \in Slots : checked[s]
  /\ sampled' = refs
  /\ sampledHolder' = holder
  /\ rPc' = "worded"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, repairSeq, status, admit, admitGen, lock,
                 discovered, paused, pc, goal, genSeen, gate, spec, owed, changed,
                 rAlive, rPaused, sampledAct, computed, checked, retTicket, claimedSeq>>

RRefuse ==
  /\ RRunning /\ rPc = "worded"
  /\ \/ refs /= sampled
     \/ holder /= sampledHolder
  /\ admit' = TRUE
  /\ admitGen' = NextAdmitGen
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ repairPending' = TRUE
  /\ repairSeq' = IF repairSeq = 0 THEN 1 ELSE repairSeq
  /\ status' = "busy"
  /\ checked' = [s \in Slots |-> FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed, retTicket, claimedSeq>>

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
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 rAlive, rPaused, rPc, sampled, sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

\* Confirm the claimed repair count. OldRepairClear clears whatever count
\* is present, including a request published after the final check.
RAck ==
  /\ RRunning /\ rPc = "pushed"
  /\ ~ForbidDone
  /\ Settled
  /\ OldRepairClear \/ repairSeq = claimedSeq
  /\ repairPending' = FALSE
  /\ repairSeq' = 0
  /\ claimedSeq' = 0
  /\ rPc' = "acked"
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, status, admit, admitGen, lock, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed, checked, retTicket>>

\* A new request, or a new orphan, arrived after the claim. Leave the
\* request and do not report a clean completion. Recovery may still arm a
\* Published row and drop a proved holder before this exit is considered.
OwnersSettled ==
  /\ refs = DurableOwners
  /\ \A g \in Groups : pending[g].phase \notin {"pub", "flush"}
  /\ \A s \in Slots : alive[s] => IdleAct(s)
  /\ \A s \in Slots : ~alive[s] => discovered[s] /\ Done(s)

RStale ==
  /\ ~OldRepairClear
  /\ RRunning /\ rPc \in {"pushed", "acked"}
  /\ ~ForbidDone
  /\ \/ /\ rPc = "pushed"
        /\ OwnersSettled
        /\ \/ ~Settled
           \/ repairSeq /= claimedSeq
     \/ /\ rPc = "acked"
        /\ \/ ~Settled
           \/ repairSeq /= 0
  /\ admit' = TRUE
  /\ admitGen' = NextAdmitGen
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ repairPending' = TRUE
  /\ repairSeq' = IF repairSeq = 0 THEN 1 ELSE repairSeq
  /\ status' = "busy"
  /\ checked' = [s \in Slots |-> FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed, retTicket, claimedSeq>>

\* Holder clears after the first orphan push can leave a new zero word.
\* Recovery sweeps that word before it confirms the request.
RSweep ==
  /\ RRunning /\ rPc \in {"pushed", "acked"}
  /\ Orphan
  /\ free' = TRUE
  /\ payload' = IF payload < 2 THEN payload + 1 ELSE payload
  /\ UNCHANGED <<refs, holder, loanPay, loanGroup, cell, pending, journal, act,
                 alive, repairPending, repairSeq, status, admit, admitGen, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, retTicket, claimedSeq>>

RFinish ==
  /\ RRunning /\ rPc = "acked"
  /\ IF OldRepairClear THEN TRUE ELSE ~repairPending /\ Settled
  /\ admit' = TRUE
  /\ admitGen' = NextAdmitGen
  /\ lock' = FALSE
  /\ rPc' = "idle"
  /\ status' = "ok"
  /\ repairPending' = IF OldRepairClear THEN FALSE ELSE repairPending
  /\ repairSeq' = IF OldRepairClear THEN 0 ELSE repairSeq
  /\ checked' = [s \in Slots |-> FALSE]
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, sampled,
                 sampledHolder, sampledAct, computed, retTicket, claimedSeq>>

\* SIGSTOP of the recoverer. The OFD lock stays held. Admission stays as it is.
RPause ==
  /\ rAlive /\ ~rPaused /\ rPc /= "idle"
  /\ ~(QuiesceOnRequest /\ Outstanding)
  /\ rPaused' = TRUE
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

RResume ==
  /\ rAlive /\ rPaused
  /\ rPaused' = FALSE
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rAlive, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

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
                 sampledHolder, sampledAct, computed, repairSeq, admitGen, retTicket, claimedSeq>>

RRestart ==
  /\ ~rAlive
  /\ rAlive' = TRUE
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, repairPending, status, admit, lock, discovered, paused,
                 pc, goal, genSeen, gate, spec, owed, changed, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, repairSeq, admitGen, retTicket, claimedSeq>>

\* After takeover, a closed admission flag is itself the anomaly. The next
\* recoverer stores repair_pending if the dead recoverer had already marked
\* the region, or if admission is still closed.
RSeeClosed ==
  /\ RRunning /\ rPc = "idle" /\ ~admit /\ ~repairPending
  /\ repairPending' = TRUE
  /\ repairSeq' = NextRepair
  /\ UNCHANGED <<refs, holder, free, payload, loanPay, loanGroup, cell, pending,
                 journal, act, alive, status, admit, admitGen, lock, discovered, paused, pc, goal,
                 genSeen, gate, spec, owed, changed, rAlive, rPaused, rPc, sampled,
                 sampledHolder, sampledAct, computed, checked, retTicket, claimedSeq>>

Next ==
  \/ \E s \in Slots :
       \/ AdmitPeek(s) \/ ActReg(s) \/ AdmitConfirm(s) \/ AdmitAbort(s) \/ ActEnd(s)
       \/ Loan(s) \/ ParkInc(s) \/ ParkArm(s) \/ ParkClear(s)
       \/ FlushInc(s) \/ FlushEnq(s) \/ FlushFail(s) \/ FlushDrop(s)
       \/ FlushRearm(s) \/ FlushClear(s) \/ FlushDropOwn(s)
       \/ RelReg(s) \/ Release(s) \/ RelSample(s) \/ RelPush(s) \/ RelDefer(s)
       \/ RelGiveUp(s)
       \/ Pause(s) \/ Resume(s) \/ Crash(s) \/ Discover(s) \/ SetPending(s)
       \/ LocalArm(s) \/ LocalPark(s) \/ LocalDropHolder(s) \/ LocalRearm(s)
       \/ LocalIdle(s) \/ LocalRedeliver(s) \/ RCheck(s)
       \/ \E g \in Groups : ParkStart(s, g) \/ FlushCas(s, g) \/ Take(s, g)
  \/ LocalFree
  \/ RLock \/ RMark \/ RSample \/ RBusy \/ RScan \/ RRecheck \/ RClose \/ RAbort
  \/ \E s \in Slots : RIdleDead(s) \/ RRearmDead(s) \/ RParkDead(s) \/ RDropDead(s)
  \/ RWord \/ RCas \/ RRefuse \/ RPush \/ RSweep \/ RAck \/ RStale \/ RFinish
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
       /\ WF_vars(LocalRedeliver(s))
       /\ WF_vars(ActReg(s))
       /\ WF_vars(AdmitConfirm(s))
       /\ WF_vars(AdmitAbort(s))
       /\ WF_vars(ActEnd(s))
       /\ WF_vars(ParkInc(s)) /\ WF_vars(ParkArm(s)) /\ WF_vars(ParkClear(s))
       /\ WF_vars(FlushInc(s)) /\ WF_vars(FlushEnq(s)) /\ WF_vars(FlushFail(s))
       /\ WF_vars(FlushClear(s))
       /\ WF_vars(FlushDropOwn(s)) /\ WF_vars(FlushDrop(s)) /\ WF_vars(FlushRearm(s))
       /\ WF_vars(RelReg(s)) /\ WF_vars(Release(s))
       /\ WF_vars(RelSample(s)) /\ WF_vars(RelPush(s)) /\ WF_vars(RelDefer(s))
       /\ WF_vars(RelGiveUp(s))
       /\ WF_vars(RCheck(s))
  /\ WF_vars(LocalFree)
  /\ WF_vars(RRestart)
  /\ WF_vars(RSeeClosed)
  /\ WF_vars(RLock)
  /\ WF_vars(RMark)
  /\ \A s \in Slots :
       /\ WF_vars(RIdleDead(s)) /\ WF_vars(RRearmDead(s))
       /\ WF_vars(RParkDead(s)) /\ WF_vars(RDropDead(s))
  /\ WF_vars(RSample)
  /\ WF_vars(RScan)
  /\ WF_vars(RRecheck)
  /\ WF_vars(RClose)
  /\ WF_vars(RWord)
  /\ WF_vars(RCas)
  /\ WF_vars(RPush)
  /\ WF_vars(RSweep)
  /\ \A g \in Groups : WF_vars(RArmPub(g)) /\ WF_vars(RRearmFlush(g))
  /\ \A s \in Slots : WF_vars(RDropPark(s))
  /\ WF_vars(RAck)
  /\ WF_vars(RStale)
  /\ WF_vars(RFinish)
  /\ WF_vars(RAbort)
  /\ WF_vars(RRefuse)
  /\ WF_vars(RBusy)
  /\ WF_vars(RResume)

=============================================================================
