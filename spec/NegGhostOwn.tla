---------------------------- MODULE NegGhostOwn ----------------------------
\* Negative control. Local recovery drops a speculative ref because a ghost
\* flag says the add happened. The add did not happen. The pending row still
\* names the block.
EXTENDS Integers, TLC

VARIABLES refs, row, ghostAdded

vars == <<refs, row, ghostAdded>>

Init ==
  /\ refs = 1
  /\ row = TRUE
  /\ ghostAdded = FALSE

TypeOK ==
  /\ refs \in 0..1
  /\ row \in BOOLEAN
  /\ ghostAdded \in BOOLEAN

\* The bug: drop a ref without durable proof that this owner added it.
GuessDrop ==
  /\ row
  /\ refs > 0
  /\ refs' = refs - 1
  /\ UNCHANGED <<row, ghostAdded>>

Named == row => refs >= 1

Next == GuessDrop

Spec == Init /\ [][Next]_vars

=============================================================================
