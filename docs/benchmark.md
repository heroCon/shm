# Benchmarks

`./scripts/run-benchmarks.sh` builds the benchmarks in Release and writes
`benchmark-results/{metadata.txt,latency.csv,throughput.csv,uds.csv}`. The metadata
records the date, commit, kernel, CPU model and count, compiler and pinning. Override
`COUNT`, `LATENCY_COUNT`, `BUILD_DIR`, `OUTPUT_DIR`, and `PUB_CPU`/`SUB_CPU` to pin the
latency benchmark's processes.

| Binary | What it measures |
|---|---|
| `latency_benchmark [count] [bytes] [futex\|spin] [pub_cpu] [sub_cpu] [interval_us]` | Two processes. The publisher stamps `CLOCK_MONOTONIC` into each loan every `interval_us` (default 100); the subscriber records receive minus send, either blocking in `wait_take()` (`futex`) or busy-polling `take()` (`spin`). Prints p50, p99, p99.9 and max in microseconds. |
| `throughput_benchmark [subscribers] [messages] [bytes] [--publishers N] [--batch N] [--no-timestamps] [--idle]` | One process, P publisher threads (default 1) and N busy-polling subscriber threads on private queues. `--batch` uses `publish(writes, n)` and `drain()`; `--no-timestamps` uses a `Config` with `kTimestamps = false`; `--idle` makes subscribers never read and use `kDropOldest`, which isolates publisher-side cost. Loans are written only in their first byte, so the result is independent of `bytes` by design: it measures the zero-copy hand-off, not `memcpy`. A publish counts once at least one subscriber queued it; `partial`, `delivered` and `received` are reported, and `delivered == received` checks that nothing was lost or duplicated. |
| `control_path_benchmark` | Region creation, endpoint construction plus destruction, `recover()`, and `collect_garbage()` after one killed subscriber, for 256, 4096, 16384 and 65536 blocks. |
| `collect_idle_benchmark [iterations] [subscribers]` | Cost of one `collect_garbage()` call with nothing to do: no dead endpoint, no parked hold, no waiter, no repair pending, and 0 to 16 live subscribers. Prints `subscribers,iterations,ns_per_call`. The topic is kept alive for the whole loop and `self_heal` is off, so the measured call is the only maintenance that runs. |
| `uds_benchmark [messages] [bytes]` | `AF_UNIX`/`SOCK_DGRAM` between two threads, as a kernel-copy baseline. |

## Comparing versions: `scripts/compare-commits.sh`

`scripts/compare-commits.sh [OPTIONS] REPO OUT_DIR BASELINE CANDIDATE [CANDIDATE...]`
measures one or more candidate versions against a baseline on one machine and
decides whether any candidate regressed. Each run compiles every version in a
fresh independent build directory (`OUT_DIR/build.<random>/bin/`) so stale
binaries from earlier runs can never be measured. Every benchmark is compiled
from that version's own sources and `include/` with the same compiler and flags
(`CXX`, default `g++`; `CXXFLAGS`, default `-O3 -DNDEBUG -std=c++11 -pthread -lrt`);
`collect_idle_benchmark.cpp` is taken from the checkout the script lives in and
compiled against each version's headers. Compilation is parallel; measurement is
strictly serial, pinned with `taskset` when installed, rotating the version
order every round (`ROUNDS` defaults to 30).

### Modes and historical reference isolation

- `--formal` (default): formal acceptance mode. Requires a clean git working
  tree and traceable commit SHAs for every version argument; directory paths and
  dirty working trees are rejected with exit code `3` (`ERROR`).
- `--diagnostic`: explicit non-acceptance mode. Allows directory paths and
  dirty working trees; every output (`summary.txt`, `verdict.json`, stdout) is
  permanently stamped `NON-ACCEPTANCE / DIAGNOSTIC`.
- `--reference REV` (repeatable): measures and reports a historical version for
  reference only, without allowing its regressions or data gaps to fail or
  invalidate the candidate's overall verdict.

```bash
# Formal acceptance on a quiet bare-metal host (clean tree, committed SHAs):
scripts/compare-commits.sh --formal . /tmp/perf <baseline_sha> <candidate_sha>

# With historical reference versions (non-gating):
scripts/compare-commits.sh --formal --reference 34819ad --reference aaa6633 \
  . /tmp/perf <baseline_sha> <candidate_sha>

# Non-acceptance diagnostic smoke run on a working tree:
ROUNDS=2 scripts/compare-commits.sh --diagnostic . /tmp/smoke 2addcb4 .
```

### Metrics and thresholds

| Metric | Command | Role / Limit |
|---|---|---|
| empty take | `empty_take_benchmark 2000000` | gated, <= 5 % |
| control ctor/dtor, `recover()` | `control_path_benchmark` (default config row) | gated, <= 5 % |
| throughput (higher is better; decrease measured) | `throughput_benchmark 1 1000000 64`, `4 1000000 64`, `1 1000000 4000`, `4 1000000 4000`, `2 1000000 64 --publishers 2 --batch 2` | gated, decrease <= 5 % |
| latency p50 | `latency_benchmark 20000 64 futex` and `spin`, pinned CPUs | gated, <= 5 % |
| idle collect | `collect_idle_benchmark` with 0, 1 and 16 subscribers, iteration count calibrated once on the baseline to ~60 ms | gated, increment <= max(5 % of baseline median, 25 ns) |
| latency p99 | same `latency_benchmark` runs | `REPORT` (reported only, not gated) |
| control collect | `control_path_benchmark` `collect_garbage_us` | `OBSERVE` (excluded from formal A/A and regression gates; see below) |

`control_collect_us` is kept as an observation-only metric (`OBSERVE`) rather
than a formal A/A or regression gate because `control_path_benchmark` invokes
`collect_garbage()` only once after a killed subscriber: that single-shot,
syscall-heavy reclaim has run-to-run variance orders of magnitude larger than a
tens-of-nanoseconds fence delta, whereas `collect_idle_benchmark` measures idle
`collect_garbage()` over tens of thousands of iterations. Before re-enabling
`control_collect_us` as a gated metric, `control_path_benchmark` should be
updated to repeat the measurement many times and report a median of N calls.
Moving `control_collect_us` to `OBSERVE` does **not** retroactively alter the
`INVALID` verdict of earlier shared-VM x86 diagnostic runs (which also failed
A/A calibration on multiple other gated metrics).

### Overall verdicts, exit codes, and provenance

The script always adds an A/A control — a second, separately compiled build of
the baseline labelled `<baseline>-AA`. Missing required metrics, insufficient
samples (`< ROUNDS`), `NaN`/`Inf`, non-positive baselines, and benchmark
failures never silently pass.

Exit codes follow the strict priority **`ERROR (3) > INVALID (2) > FAIL (1) > PASS (0)`**:

| Verdict | Exit code | Meaning |
|---|---|---|
| `PASS` | `0` | Data valid, A/A within `AA_MAX` (default 2 %) on every gated metric, and every gated candidate metric within its threshold. |
| `FAIL` | `1` | Data valid and A/A calibrated, but at least one gated candidate metric regressed past its threshold. |
| `INVALID` | `2` | A/A deviation exceeded `AA_MAX` on a gated metric, or required data is missing / incomplete / `NaN` / `Inf` / invalid baseline. |
| `ERROR` | `3` | Usage, git, dirty-tree (in `--formal` mode), compilation, benchmark execution, or parse error. |

Output in `OUT_DIR`: `provenance.json` (mode, baseline/candidate/reference
commit SHAs, compiler + version, build flags, fresh build directory, per-binary
SHA-256 digests, and host/kernel/CPU/VM-vs-bare-metal environment),
`raw_runs.txt`, `raw.csv`, `summary.txt`, `summary.csv`, and `verdict.json`.
Automated offline tests for the verdict engine, exit codes, priority ordering,
stale-binary prevention, dirty-tree rejection, and historical reference
isolation live in `tests/compare_commits_test.py` (registered in CTest as
`compare_commits_test`).

### Status of 0.4 wake-fence performance evaluation

Distinguish three things when reading PR-0.7 results:

1. **Structural optimization**: `wake_after_recovery()` reduces the number of
   `seq_cst` fences per call from one per wake word to one at the start of the
   function (see [lock-free design](lock-free-design.md#wake-ups)).
2. **Diagnostic measurements (shared VM, `INVALID`)**: two 30-round x86 runs
   were collected on a shared virtual machine and marked **`INVALID`** because
   the A/A control exceeded 2 % on multiple gated metrics. Raw data are retained
   for diagnostics only and must not be used to claim a performance gain or to
   prove the absence of a regression.
3. **Formal acceptance conclusion**: **pending** — awaiting calibrated bare-metal
   runs (A/A <= 2 %) on x86_64 and AArch64 using `--formal` against the
   committed candidate SHA.

## 0.4 against 0.3

Measured on 2026-11-27 on the same kind of 4-vCPU cloud VM (Linux 6.12, g++ 13.3,
Release), without pinning, interleaving runs of `main` (0.3) and 0.4, 12 repetitions of
1 M messages each for throughput. Medians, with the range in parentheses.

| Measurement | 0.3 | 0.4 |
|---|---|---|
| Throughput, 1 subscriber, 64 B | 2.32 M msg/s (2.03–2.50) | 4.44 M msg/s (4.01–4.73) |
| Throughput, 2 subscribers, 64 B | 1.38 M msg/s (1.17–1.58) | 3.36 M msg/s (2.02–3.57) |
| Latency, futex, p50 / p99 | 3.9–4.0 / 10.5–11.9 µs | 3.9–4.0 / 11.3–12.9 µs |
| Endpoint construction + destruction, 256 / 4096 / 16384 / 65536 blocks | 1.6–2.5 / 22–25 / 85–98 / 304–336 µs | 2.6–3.0 µs at every size |
| `recover()`, 256 / 65536 blocks | 11.5–14.3 / 518–527 µs | 12.2–12.9 / 568–600 µs |

The throughput gain comes from three changes: the owner-written activity word moved
off the cache line that publishers read on every publish, publishers no longer CAS a
pin bit into each subscriber's lifecycle word, and an empty `take()` writes nothing.
Endpoint destruction reclaims through the slot's loan table instead of scanning every
block. `collect_garbage()` still ends with a global `recover()` and therefore still
grows with the pool.

Measured and **not** improved:

- `--batch 2` (4.20 / 3.14 M msg/s) and `--no-timestamps` (4.12 / 3.17 M msg/s) are
  within noise of the defaults with one publisher thread and busy-polling readers: the
  cost is in cross-core cache-line transfers, not in the clock read (about 24 ns of a
  103 ns single-thread round trip) or the per-message pin pass.
- Two publishers into one idle `kDropOldest` subscriber: 1 publisher 7.0–10.1 M
  publishes/s, 2 publishers 2.2–2.7 M in total, the same as 0.3. Every publish both
  enqueues into and evicts from the same 8-cell queue, so the queue positions are the
  contended words. A per-publisher block cache (keep blocks whose only reference is the
  publisher, adopt evicted blocks) was tried: about +10% with one publisher, noisy with
  two (1.4–3.5 M), and slower with more retries when subscribers read, so it was not
  kept.

## 0.3 against 0.2

Measured on 2026-11-26 on a 4-vCPU cloud VM (Intel Xeon, Linux 6.12, g++ 13.3,
Release), without pinning, interleaving 0.2 and 0.3 runs, 3 repetitions each. These
numbers come from a shared VM: compare runs on one machine, not across machines.

| Measurement | 0.2 (main) | 0.3 |
|---|---|---|
| Throughput, 1 subscriber, 64 B | 1.29–1.57 M msg/s | 2.26–2.31 M msg/s |
| Throughput, 2 subscribers, 64 B | 0.71–0.78 M msg/s | 1.26–1.48 M msg/s |
| Latency, futex, p50 / p99 | 4.0–4.2 / 10.3–10.8 µs | 3.9–4.1 / 10.7–11.0 µs |
| Latency, busy-poll, p50 / p99 | 0.40–0.49 / 0.66–0.82 µs | 0.28–0.31 / 0.49–1.12 µs |
| UDS datagram, 64 B (baseline) | – | 1.06–1.15 M msg/s |

0.2 counted a publish only when every subscriber queued it and retried otherwise, so
with 2 subscribers its rate is a lower bound; in 0.3, under 0.25% of those publishes
were partial. With 4 busy-polling subscribers on 4 vCPUs, 0.2 did not finish within
5 minutes. The p99.9 and max columns are dominated by VM scheduling noise on this host
(hundreds of microseconds for both versions) and are not compared.

Behavioural changes measured with the same experiments as the 0.2 analysis:

| Experiment | 0.2 | 0.3 |
|---|---|---|
| One stalled reader, 1000 publishes: fast reader receives | 32 (968 `QUEUE_FULL`) | all 1000 (`fairness_test`) |
| Writer killed holding loans, 40 times: free blocks after | 0 of 32 | all (`crash_leak_test`) |
| Wake-ups per message, competing readers | 8.0 with 8 readers | 1.0 with 6 group members (`wakeup_test`) |
| Unsubscribed endpoint receives broadcast | yes | no, `kNotSubscribed` (`semantics_test`) |
