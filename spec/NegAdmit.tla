------------------------------ MODULE NegAdmit ------------------------------
\* Negative control. The normal path loads admit once and does not recheck
\* after publishing activity. Recovery can close admission, observe every
\* slot idle, and install, then the endpoint mutates.
EXTENDS Integers, TLC

VARIABLES admit, saw, act, installed, refs, mutated

vars == <<admit, saw, act, installed, refs, mutated>>

Init ==
  /\ admit = TRUE
  /\ saw = FALSE
  /\ act = "idle"
  /\ installed = FALSE
  /\ refs = 1
  /\ mutated = FALSE

TypeOK ==
  /\ admit \in BOOLEAN
  /\ saw \in BOOLEAN
  /\ act \in {"idle", "busy"}
  /\ installed \in BOOLEAN
  /\ refs \in 0..1
  /\ mutated \in BOOLEAN

Peek ==
  /\ admit
  /\ ~saw
  /\ saw' = TRUE
  /\ UNCHANGED <<admit, act, installed, refs, mutated>>

Reg ==
  /\ saw
  /\ act = "idle"
  /\ act' = "busy"
  /\ UNCHANGED <<admit, saw, installed, refs, mutated>>

\* No second load of admit.
Mutate ==
  /\ saw
  /\ act = "busy"
  /\ ~mutated
  /\ mutated' = TRUE
  /\ refs' = 0
  /\ UNCHANGED <<admit, saw, act, installed>>

Close ==
  /\ admit
  /\ admit' = FALSE
  /\ UNCHANGED <<saw, act, installed, refs, mutated>>

Install ==
  /\ ~admit
  /\ act = "idle"
  /\ ~installed
  /\ installed' = TRUE
  /\ refs' = 0
  /\ UNCHANGED <<admit, saw, act, mutated>>

\* An install that observed idle must not be followed by a mutation that
\* started from the earlier admit load.
Safe == ~(installed /\ mutated)

Next == Peek \/ Reg \/ Mutate \/ Close \/ Install

Spec == Init /\ [][Next]_vars

=============================================================================
