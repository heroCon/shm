--------------------------- MODULE NegReallocLoan ---------------------------
\* Negative control. A block with a live loan is freed, reallocated, and written.
EXTENDS Integers, TLC

VARIABLES free, holder, payload, loan

vars == <<free, holder, payload, loan>>

Init == /\ free = FALSE /\ holder = TRUE /\ payload = 1 /\ loan = 1

TypeOK ==
  /\ free \in BOOLEAN
  /\ holder \in BOOLEAN
  /\ payload \in 1..2
  /\ loan \in 0..2

WrongFree ==
  /\ holder /\ ~free
  /\ free' = TRUE
  /\ UNCHANGED <<holder, payload, loan>>

Rewrite ==
  /\ free /\ holder
  /\ payload' = 2
  /\ free' = FALSE
  /\ UNCHANGED <<holder, loan>>

I2 == holder => loan = payload /\ ~free

Next == WrongFree \/ Rewrite

Spec == Init /\ [][Next]_vars

=============================================================================
