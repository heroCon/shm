# P1: chaos_test I2 failure

Status: open. Local passes do not close this.

Invariant I2: payload of an active zero-copy loan is not overwritten.

## Failure

- Commit: `d3cf882cc0cc134f9279d13143b4c15fe35ab584` (docs only, on top of `26ca093`)
- Job: https://github.com/heroCon/shm/actions/runs/50450952847/job/155668739303
- Run: https://github.com/heroCon/shm/actions/runs/50450952847
- Check: `clang++ Debug ubuntu-24.04`
- Event: push, run attempt 1
- Started: 2026-12-19 13:50:04 Asia/Shanghai
- Finished: 2026-12-19 13:51:24 Asia/Shanghai
- Result: `chaos_test` failed. Other tests in that job passed.

```
Replay: chaos_test 2 pubs poll none 12345
tests/chaos_test.cpp:245: CHECK failed: g->changed_while_held.load() == 0
readers=poll maintenance=none: 2s 137 restarts corrupt=0 held=1 exceptions=0 worst_reader_stall=2ms free=64/64 recover=ok works=1
```

`changed_while_held` means a reader copied 16 bytes of a loan, took another
message, yielded, and then saw those bytes or the payload check change while the
first loan was still held.

The same commit's pull-request job `clang++ Debug ubuntu-24.04`
(https://github.com/heroCon/shm/actions/runs/50450956402/job/155668748394)
passed. Commit `26ca093` was green.

## Environment

From the failed job log, saved beside this note as
`chaos-i2-clang-debug-job-155668739303.log`:

- Runner image: ubuntu-24.04, version 20261129.29.1
- OS: Ubuntu 24.04.5 LTS
- Compiler: Clang 18.1.3, `-DCMAKE_BUILD_TYPE=Debug -DCMAKE_CXX_FLAGS=-Werror`
- Configure: `cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug -DCMAKE_CXX_COMPILER=clang++ -DCMAKE_CXX_FLAGS=-Werror -DSHM_PUBSUB_BUILD_BENCHMARKS=ON`
- Test command: `ctest --test-dir build --output-on-failure`
- `chaos_test` with no arguments runs `2 pubs poll none 12345`, then `2 pubs wait gc 12345`

## Local replay

clang++ Debug, same replay, 12 runs on `d3cf882` and 12 runs on `26ca093`.
All 24 passed with `held=0`. Those passes do not close this P1.

## Required follow-up

Do not delete, skip, or weaken `tests/chaos_test.cpp`. Do not patch `ref_epoch`
for this failure. The B+C implementation must re-run this replay, including
`chaos_test 2 pubs poll none 12345`, and the loan payload check must stay.
The TLA+ model assumes a held loan's payload stays stable. It does not explain
this CI observation.

## Second failure, head 8237e64

Status stays open. Head `8237e64` did not change production code or
`tests/chaos_test.cpp`. Local passes do not close this.

- Commit: `8237e64dfa65ea885d19e98bafb898c158274daa`
- Job: https://github.com/heroCon/shm/actions/runs/50468906899/job/155725199047
- Run: https://github.com/heroCon/shm/actions/runs/50468906899
- Check: `g++ Debug ubuntu-24.04`
- Event: pull_request, run attempt 1
- Started: 2026-12-19 17:07:45 Asia/Shanghai
- Finished: 2026-12-19 17:08:52 Asia/Shanghai
- Result: `chaos_mixed_poll` failed. `chaos_test` in the same job passed.
  The other tests in that job passed.

```
Replay: chaos_test 3 all poll gc 20261214
tests/chaos_test.cpp:245: CHECK failed: g->changed_while_held.load() == 0
readers=poll maintenance=gc: 3s 193 restarts corrupt=0 held=1 exceptions=0 worst_reader_stall=2ms free=64/64 recover=ok works=1
```

The same commit's other `g++ Debug ubuntu-24.04` job
(https://github.com/heroCon/shm/actions/runs/50468905345/job/155725194618)
passed. Both `tla` jobs on this commit passed.

### Environment

From the failed job log, saved beside this note as
`chaos-i2-gpp-debug-job-155725199047.log`:

- Runner image: ubuntu-24.04, version 20261129.29.1
- OS: Ubuntu 24.04.5 LTS
- Region: centralus
- Compiler: GNU 13.3.0, `-DCMAKE_BUILD_TYPE=Debug -DCMAKE_CXX_FLAGS=-Werror`
- Configure: `cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug -DCMAKE_CXX_COMPILER=g++ -DCMAKE_CXX_FLAGS=-Werror -DSHM_PUBSUB_BUILD_BENCHMARKS=ON`
- Test command: `ctest --test-dir build --output-on-failure`
- Checkout: pull request merge ref `148a7a1e35fc3de64ea66ef63551b836565b1235`, which merges `8237e64` into `d5bff62`
- Failed test: `chaos_mixed_poll`, replay `chaos_test 3 all poll gc 20261214`

Do not delete, skip, or weaken `tests/chaos_test.cpp`. This second observation
does not close the P1, and a later local pass would not close it either.

## Phase 3 replay

Status stays open. The production protocol no longer uses `ref_epoch`. That
removal is the B+C change, not a patch aimed at this failure.

The two original CI observations, on `d3cf882` and `8237e64`, were not
reproduced. Their root cause is still unknown.

On `678bb0f`, a local clang Release replay of `chaos_test 2 pubs poll none
12345` hit `changed_while_held == 1` together with `free=63/64` after
`recover=ok`. That hit was the free-list double return fixed in `6f993cb`: a
live release could push a zero word while full recovery also `force_push`ed
the same orphan, a later reuse let a publisher overwrite a block a previous
owner still named, and the following holder release underflowed the block
word. `6f993cb` keeps one return. That local hit is not the original CI
observation, and closing that path does not close this P1.

On `6f993cb`, g++ Debug, each command was run 20 times:

- `chaos_test 2 pubs poll none 12345`: 20 passes, `held=0`, `corrupt=0`
- `chaos_test 3 all poll gc 20261214`: 20 passes, `held=0`, `corrupt=0`

These local passes and the green CI on `6f993cb` do not close the P1.
`changed_while_held` must stay 0.

## Phase 3 static-review replay

Status stays open. `6f993cb` closed one double-return interleaving. It did
not close every double-return window. The later static review found a
release that could resume after recovery reopened admission and push a
reused block. The maintenance generation in `admit` is the return-right
fix for that window. It is not a diagnosis of the original CI failures.

On the static-review fix, g++ Debug, each original replay was run once:

- `chaos_test 2 pubs poll none 12345`: pass, `held=0`, `corrupt=0`
- `chaos_test 3 all poll gc 20261214`: pass, `held=0`, `corrupt=0`

These local passes do not close the P1. The original records for `d3cf882`
and `8237e64`, and the local anomaly on `678bb0f`, stay open.
