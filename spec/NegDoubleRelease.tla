-------------------------- MODULE NegDoubleRelease --------------------------
\* Negative control. One owner, and release drops the unit twice.
EXTENDS Integers, TLC

VARIABLES refs, owned

vars == <<refs, owned>>

Init == /\ refs = 1 /\ owned = TRUE

TypeOK == /\ refs \in -1..2 /\ owned \in BOOLEAN

ReleaseOnce ==
  /\ owned
  /\ owned' = FALSE
  /\ refs' = refs - 1

\* The second drop is the bug.
ReleaseAgain ==
  /\ ~owned
  /\ refs' = refs - 1
  /\ UNCHANGED owned

Named == refs = IF owned THEN 1 ELSE 0

Next == ReleaseOnce \/ ReleaseAgain

Spec == Init /\ [][Next]_vars

=============================================================================
