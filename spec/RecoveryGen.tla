------------------------------ MODULE RecoveryGen ------------------------------
\* One pending row. A paused observer records the generation, the row is
\* finished and reused, and the observer later tries to clear the row.
\* MaxGen = 2, so two reuses restore the generation the observer recorded.
EXTENDS Integers, TLC

MaxGen == 2
MaxEpoch == 4

VARIABLES phase, gen, epoch, refs, seenGen, seenEpoch, paused, cleared

vars == <<phase, gen, epoch, refs, seenGen, seenEpoch, paused, cleared>>

Init ==
  /\ phase = "flush"
  /\ gen = 1
  /\ epoch = 1
  /\ refs = 1
  /\ seenGen = 0
  /\ seenEpoch = 0
  /\ paused = FALSE
  /\ cleared = FALSE

TypeOK ==
  /\ phase \in {"empty", "armed", "flush"}
  /\ gen \in 1..MaxGen
  /\ epoch \in 1..MaxEpoch
  /\ refs \in 0..2
  /\ seenGen \in 0..MaxGen
  /\ seenEpoch \in 0..MaxEpoch
  /\ paused \in BOOLEAN
  /\ cleared \in BOOLEAN

Observe ==
  /\ phase = "flush"
  /\ seenEpoch = 0
  /\ seenGen' = gen
  /\ seenEpoch' = epoch
  /\ paused' = TRUE
  /\ UNCHANGED <<phase, gen, epoch, refs, cleared>>

\* The live owner finishes the observed row and drops its unit.
Finish ==
  /\ phase = "flush"
  /\ phase' = "empty"
  /\ refs' = 0
  /\ UNCHANGED <<gen, epoch, seenGen, seenEpoch, paused, cleared>>

\* Reuse publishes the next generation. After MaxGen the generation wraps
\* and can equal the generation the paused observer recorded.
Reuse ==
  /\ phase = "empty"
  /\ epoch < MaxEpoch
  /\ epoch' = epoch + 1
  /\ gen' = IF gen < MaxGen THEN gen + 1 ELSE 1
  /\ phase' = "flush"
  /\ refs' = 1
  /\ UNCHANGED <<seenGen, seenEpoch, paused, cleared>>

\* The paused observer resumes after the row has been reused. It clears only
\* when the generation matches. It does not compare the epoch.
StaleClear ==
  /\ paused
  /\ epoch /= seenEpoch
  /\ phase = "flush"
  /\ gen = seenGen
  /\ phase' = "empty"
  /\ refs' = 0
  /\ paused' = FALSE
  /\ cleared' = TRUE
  /\ UNCHANGED <<gen, epoch, seenGen, seenEpoch>>

StaleMiss ==
  /\ paused
  /\ epoch /= seenEpoch
  /\ phase = "flush"
  /\ gen /= seenGen
  /\ paused' = FALSE
  /\ UNCHANGED <<phase, gen, epoch, refs, seenGen, seenEpoch, cleared>>

\* A clear is stale when the row's epoch is not the epoch that was observed.
NoStaleClear ==
  cleared => seenEpoch = epoch

Next == Observe \/ Finish \/ Reuse \/ StaleClear \/ StaleMiss

Spec == Init /\ [][Next]_vars

=============================================================================
