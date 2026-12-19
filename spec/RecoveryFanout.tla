--------------------------- MODULE RecoveryFanout ---------------------------
\* Two blocks, two groups. The first publish fills both queues. The second
\* publish parks the same block on both groups.
EXTENDS Integers, TLC

VARIABLES free1, free2, cell, pending, refs2, published

vars == <<free1, free2, cell, pending, refs2, published>>

Init ==
  /\ free1 = TRUE
  /\ free2 = TRUE
  /\ cell = [g \in {"g1", "g2"} |-> "none"]
  /\ pending = [g \in {"g1", "g2"} |-> FALSE]
  /\ refs2 = 0
  /\ published = 0

TypeOK ==
  /\ free1 \in BOOLEAN
  /\ free2 \in BOOLEAN
  /\ cell \in [{"g1", "g2"} -> {"none", "b1"}]
  /\ pending \in [{"g1", "g2"} -> BOOLEAN]
  /\ refs2 \in 0..2
  /\ published \in 0..2

PublishFirst ==
  /\ published = 0
  /\ free1
  /\ free1' = FALSE
  /\ cell' = [g \in {"g1", "g2"} |-> "b1"]
  /\ published' = 1
  /\ UNCHANGED <<free2, pending, refs2>>

PublishSecond ==
  /\ published = 1
  /\ free2
  /\ cell["g1"] = "b1"
  /\ cell["g2"] = "b1"
  /\ free2' = FALSE
  /\ pending' = [g \in {"g1", "g2"} |-> TRUE]
  /\ refs2' = 2
  /\ published' = 2
  /\ UNCHANGED <<free1, cell>>

BothPending == pending["g1"] /\ pending["g2"] /\ refs2 = 2 /\ ~free2

\* Invariant is the negation, so TLC prints the fan-out trace.
NotBothPending == ~BothPending

I1 == (~free2 => refs2 = 2 /\ pending["g1"] /\ pending["g2"]) \/ free2

Next == PublishFirst \/ PublishSecond

Spec == Init /\ [][Next]_vars

=============================================================================
