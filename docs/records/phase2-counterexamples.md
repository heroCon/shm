# Phase 2 counterexamples

These traces are the ones that changed the design. Production code was not
patched.

## CAS install, RecoveryInstall

Command:

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -deadlock -workers 2 -config spec/RecoveryInstallCas.cfg spec/RecoveryInstall.tla
```

`NoStaleCommit` failed. Sample `refs = 2`, computed 1, activity 0. Recheck.
Take, release, publish. `refs = 2` again, activity 3. Install writes `refs = 1`.

## Generation wrap, RecoveryGen

Command:

```
java -XX:+UseParallelGC -jar /tmp/tla2tools.jar -deadlock -workers 1 -config spec/RecoveryGen.cfg spec/RecoveryGen.tla
```

`NoStaleClear` failed. The observer records generation 1, epoch 1. The row is
finished and reused twice. Generation is 1 again, epoch 3. The observer clears
the new row and drops `refs` to 0.

## Earlier RecoveryBC traces

These runs were revised in the model. The design text now requires the revised
rule.

1. A paused slot was treated as not live. `s1` paused after the refcount
   increment and before the row was published. Recovery sampled, `s1` finished
   the park, and install wrote `refs = 0` with the armed row still present.
2. The activity counter stopped at 6. A flush started after the sample and
   finished. The recheck saw the same counter. Install wrote 2 after the flush
   had dropped the count to 1.
3. A holder died after the sample. Install returned `kOk` and cleared
   `repair_pending` while the dead holder remained.
