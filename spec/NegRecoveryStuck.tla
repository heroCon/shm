-------------------------- MODULE NegRecoveryStuck --------------------------
\* Negative control. A recovery request is raised and never finished.
EXTENDS TLC

VARIABLES repairPending, requested

vars == <<repairPending, requested>>

Init == /\ repairPending = FALSE /\ requested = FALSE

Request ==
  /\ ~requested
  /\ requested' = TRUE
  /\ repairPending' = TRUE

\* Completion is deliberately absent.

Outstanding == repairPending

I6 == [](Outstanding => <> ~Outstanding)

Next == Request

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(Request)

=============================================================================
