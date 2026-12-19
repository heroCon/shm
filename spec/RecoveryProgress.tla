-------------------------- MODULE RecoveryProgress --------------------------
\* Two blocks. s1 is paused holding b1. s2 can still loan b2.
EXTENDS Integers, TLC

VARIABLES paused, hold1, hold2, free2, pay1, loan1, progressed

vars == <<paused, hold1, hold2, free2, pay1, loan1, progressed>>

Init ==
  /\ paused = FALSE
  /\ hold1 = FALSE
  /\ hold2 = FALSE
  /\ free2 = TRUE
  /\ pay1 = 1
  /\ loan1 = 0
  /\ progressed = FALSE

TypeOK ==
  /\ paused \in BOOLEAN
  /\ hold1 \in BOOLEAN
  /\ hold2 \in BOOLEAN
  /\ free2 \in BOOLEAN
  /\ pay1 \in 1..2
  /\ loan1 \in 0..2
  /\ progressed \in BOOLEAN

Loan1 ==
  /\ ~hold1
  /\ hold1' = TRUE
  /\ loan1' = pay1
  /\ UNCHANGED <<paused, hold2, free2, pay1, progressed>>

Pause1 ==
  /\ hold1 /\ ~paused
  /\ paused' = TRUE
  /\ UNCHANGED <<hold1, hold2, free2, pay1, loan1, progressed>>

\* The unrelated endpoint loans the other block while s1 stays paused.
Loan2 ==
  /\ paused /\ hold1 /\ free2 /\ ~hold2
  /\ free2' = FALSE
  /\ hold2' = TRUE
  /\ progressed' = TRUE
  /\ UNCHANGED <<paused, hold1, pay1, loan1>>

I2 == hold1 => loan1 = pay1 /\ pay1 = 1

Done == progressed /\ paused /\ hold1 /\ hold2

\* Negation, so a passing search would mean the unrelated loan never happens.
\* The live config checks the positive property instead.
NotDone == ~Done

Next == Loan1 \/ Pause1 \/ Loan2

Spec == Init /\ [][Next]_vars

FairSpec == Spec /\ WF_vars(Loan1) /\ WF_vars(Pause1) /\ WF_vars(Loan2)

Progress == <>Done

=============================================================================
