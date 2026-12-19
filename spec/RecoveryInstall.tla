--------------------------- MODULE RecoveryInstall ---------------------------
\* After full recovery has sampled an idle word and closed the activity check,
\* a normal endpoint may run before the install. The block word can return to
\* the sampled value. This module asks whether a CAS of that sampled word can
\* commit a count that does not match the owners present at install time.
\*
\* CheckCas = TRUE  : install if the word still equals the sample.
\* CheckCas = FALSE : install only if the word and the activity count both
\*                    still equal the sample.
EXTENDS Integers, TLC

CONSTANTS CheckCas

VARIABLES refs, cell, leak, holder, act, pc, sampled, computed, snapAct,
          installed, wrote, payload, seen

vars == <<refs, cell, leak, holder, act, pc, sampled, computed, snapAct,
          installed, wrote, payload, seen>>

Owned == (IF cell THEN 1 ELSE 0) + (IF holder THEN 1 ELSE 0)

Init ==
  \* One committed cell and one unowned extra unit. The idle scan will count 1.
  /\ refs = 2
  /\ cell = TRUE
  /\ leak = TRUE
  /\ holder = FALSE
  /\ act = 0
  /\ pc = "idle"
  /\ sampled = 0
  /\ computed = 0
  /\ snapAct = 0
  /\ installed = FALSE
  /\ wrote = FALSE
  /\ payload = 1
  /\ seen = 0

TypeOK ==
  /\ refs \in 0..4
  /\ cell \in BOOLEAN
  /\ leak \in BOOLEAN
  /\ holder \in BOOLEAN
  /\ act \in 0..8
  /\ pc \in {"idle", "sampled", "rechecked", "done"}
  /\ sampled \in 0..4
  /\ computed \in 0..4
  /\ snapAct \in 0..8

\* The cell and the holder are never left with no unit.
I1I2 ==
  /\ cell => refs >= 1 /\ ~holder
  /\ holder => seen = payload
  /\ ~(cell /\ holder)
  /\ payload \in 1..3
  /\ seen \in 0..3

Sample ==
  /\ pc = "idle"
  /\ sampled' = refs
  /\ computed' = Owned
  /\ snapAct' = act
  /\ pc' = "sampled"
  /\ UNCHANGED <<refs, cell, leak, holder, act, installed, wrote, payload, seen>>

Recheck ==
  /\ pc = "sampled"
  /\ act = snapAct
  /\ pc' = "rechecked"
  /\ UNCHANGED <<refs, cell, leak, holder, act, sampled, computed, snapAct,
                 installed, wrote, payload, seen>>

\* Normal path after the recheck: take converts the cell, release drops the
\* holder, publish commits the cell again. The extra unit stays put, so the
\* word can return to refs = 2.
Take ==
  /\ pc = "rechecked"
  /\ act < 8
  /\ cell /\ ~holder /\ refs > 0
  /\ cell' = FALSE
  /\ holder' = TRUE
  /\ refs' = refs - 1
  /\ act' = act + 1
  /\ seen' = payload
  /\ UNCHANGED <<leak, pc, sampled, computed, snapAct, installed, wrote, payload>>

Release ==
  /\ pc = "rechecked"
  /\ act < 8
  /\ holder
  /\ holder' = FALSE
  /\ act' = act + 1
  /\ seen' = 0
  /\ UNCHANGED <<refs, cell, leak, pc, sampled, computed, snapAct, installed, wrote,
                 payload>>

Publish ==
  /\ pc = "rechecked"
  /\ act < 8
  /\ ~cell /\ ~holder /\ refs < 4
  /\ cell' = TRUE
  /\ refs' = refs + 1
  /\ act' = act + 1
  \* Reuse after the last unit is gone replaces the payload.
  /\ payload' = IF refs = 0 /\ payload < 3 THEN payload + 1 ELSE payload
  /\ UNCHANGED <<leak, holder, pc, sampled, computed, snapAct, installed, wrote, seen>>

Install ==
  /\ pc = "rechecked"
  /\ ~installed
  /\ refs = sampled
  /\ (CheckCas \/ act = snapAct)
  /\ refs' = computed
  /\ leak' = FALSE
  /\ wrote' = TRUE
  /\ installed' = TRUE
  /\ pc' = "done"
  /\ UNCHANGED <<cell, holder, act, sampled, computed, snapAct, payload, seen>>

Refuse ==
  /\ pc = "rechecked"
  /\ ~installed
  /\ \/ refs /= sampled
     \/ (~CheckCas /\ act /= snapAct)
  /\ installed' = TRUE
  /\ pc' = "done"
  /\ UNCHANGED <<refs, cell, leak, holder, act, sampled, computed, snapAct, wrote,
                 payload, seen>>

\* A committed install must leave the count the current owners require.
\* The extra unit is not an owner. Writing the sampled count after the word
\* has left and returned can drop a unit the current cell still needs, or
\* drop the extra unit while leaving the cell's unit. The second result can
\* look numerically possible and still be a stale commit.
InstallMatchesOwners ==
  installed /\ wrote => /\ refs = Owned
                        /\ ~leak

\* The brief requires that a stale install not commit, even when the word
\* has returned to the sampled value.
NoStaleCommit ==
  ~(installed /\ wrote /\ act /= snapAct)

Next ==
  \/ Sample
  \/ Recheck
  \/ Take
  \/ Release
  \/ Publish
  \/ Install
  \/ Refuse

Spec == Init /\ [][Next]_vars

=============================================================================
