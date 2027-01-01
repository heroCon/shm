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
measures one or more candidates against a baseline on one machine and decides under
**Gate v3** whether any of them regressed.

| Script | Purpose |
|---|---|
| `scripts/perf-env-check.sh` | Is this machine fit for a measurement, and which CPUs should it use? |
| `scripts/compare-commits.sh` | Build, measure, record provenance, judge. |
| `scripts/perf_verdict.py` | The verdict engine; the only place where the policy is implemented. |
| `scripts/analyze-perf.py` | Re-analyze existing data under Gate v3, for diagnosis only. |

```bash
# 1. Check the machine; prints warnings and a CPU recommendation.
scripts/perf-env-check.sh

# 2. Formal acceptance on a quiet bare-metal host, from a clean checkout.
CPU=2 SUB_CPU=4 ALL_CPUS=0,2,4,6,8,10 \
  scripts/compare-commits.sh . /tmp/perf <baseline_sha> <candidate_sha>

# 3. Only if the verdict is INCONCLUSIVE: 60 rounds in total, then 90.
scripts/compare-commits.sh --extend-dir /tmp/perf --target-rounds 60

# Diagnostic run of a working tree with a historical reference.
ROUNDS=6 scripts/compare-commits.sh --diagnostic --reference 34819ad . /tmp/smoke 2addcb4 .
```

### Build and measurement

- Every version is compiled into a fresh `OUT_DIR/build.<random>/bin/`, with the same
  compiler and flags (`CXX`, default `g++`; `CXXFLAGS`, default
  `-O3 -DNDEBUG -std=c++11 -pthread -lrt`), from its own sources and `include/`. Only
  `collect_idle_benchmark.cpp` comes from the checkout the script lives in.
- The script adds an **A/A control**: a second, separate build of the baseline, labelled
  `<baseline>-AA`.
- `WARMUP_ROUNDS` (default 1) rounds run first and are discarded.
- The **version order is balanced and randomized**. With three versions, each block of
  6 rounds is a shuffled copy of all 6 orders, so each version runs first, second and
  third equally often. With more versions, blocks are randomized Latin squares. The order
  follows from `ORDER_SEED` (default 20261230); the seed and the resulting
  `round_schedule` are recorded.
- Measurement is serial. `CPU` pins the single-threaded benchmarks, `CPU` and `SUB_CPU`
  the two latency processes, and `ALL_CPUS` (default: every allowed CPU) the
  multi-threaded benchmarks.

### Formal and diagnostic mode

`--formal` is the default. It accepts a baseline and candidates given as commits, plus the
automatic A/A control, and nothing else. These are errors (exit code 3): a dirty repository
or uncommitted harness files, a directory instead of a commit, `--reference`,
`--only-metrics`, `ROUNDS` below 30, `BOOTSTRAP_RESAMPLES` below 10000, `WARMUP_ROUNDS`
below 1, any threshold variable, and an `OUT_DIR` that already has a `verdict.json`. The
engine checks the recorded configuration again, so data collected with other settings, or
before Gate v3, cannot be analyzed into an acceptance.

`--diagnostic` allows all of that, including the thresholds `AA_IDEAL_PCT`,
`AA_INVALID_PCT`, `AA_IDLE_NS`, `REGRESS_PCT` and `IDLE_REGRESS_NS`. Its output is
permanently labelled `NON-ACCEPTANCE / DIAGNOSTIC` and `formal_acceptance` is always
`false`. Versions added with `--reference` are measured and reported, but their
regressions, gaps and failures never reach the verdict.

### Metrics

| Metric | Command | Participants | Role |
|---|---|---|---|
| `empty_take_ns` | `empty_take_benchmark 2000000` | 1 | gated, 5 % |
| `control_ctor_dtor_us`, `control_recover_us` | `control_path_benchmark`, default config row | 1 | gated, 5 % |
| `throughput_1p_1s_{64,4000}B` | `throughput_benchmark 1 1000000 {64,4000}` | 2 | gated, 5 % |
| `throughput_1p_4s_{64,4000}B` | `throughput_benchmark 4 1000000 {64,4000}` | 5 | gated, 5 % |
| `throughput_4p_4s_{64,4000}B` | the same with `--publishers 4` | 8 | gated, 5 % |
| `throughput_2p_2s_64B_batch2` | `throughput_benchmark 2 1000000 64 --publishers 2 --batch 2` | 4 | gated, 5 % |
| `latency_{futex,spin}_p50_us` | `latency_benchmark 20000 64 {futex,spin}` | 2 | gated, 5 % |
| `collect_idle_{0,1,16}_ns` | `collect_idle_benchmark`, about 60 ms per run | 1 | gated, max(5 %, 25 ns) |
| `latency_{futex,spin}_{p99,p999,max}_us` | same latency runs | 2 | `REPORT_ONLY` |
| `control_collect_us` | same control-path run | 1 | `OBSERVE` |

- **Renamed in v3:** the runs called `4p_4s` before v3 had one publisher. The same load is
  now called `1p_4s`, and `4p_4s` really runs four publishers. The publisher and subscriber
  counts printed by the benchmark are checked against the metric; a mismatch is an `ERROR`.
- **Throughput** is gated on `publish_per_sec`. Reported next to it: `delivered_per_sec`
  (`delivered / seconds`), `delivery_ratio` (`delivered / (messages * subscribers)`),
  `partial` and `retries`. A publish counts once one subscriber got it, so a publish rate
  that rises while the delivery ratio falls is not a gain.
- **Tail latencies** (p99, p99.9, max) have their own section and are not gated.
- **`control_collect_us`** is excluded from A/A and A/B: `control_path_benchmark` calls
  `collect_garbage()` once after a killed subscriber, and a single syscall-heavy shot is
  far noisier than the differences of interest. It would have to report a median of many
  repetitions before it could be gated.

Non-gated values must still be present and finite.

### Gate v3

**A/A repeatability** compares the medians of the baseline and its second build:

| Status | Data and control path | Idle collect | Consequence |
|---|---|---|---|
| `IDEAL` | up to 2 % | up to max(2 %, 10 ns) | judged by A/B |
| `CONDITIONAL` | above 2 %, up to 5 % | up to max(5 %, 10 ns) | also judged by A/B; listed in the report |
| `INVALID` | above 5 % | above max(5 %, 10 ns) | metric not judged; improve the environment and measure again |

**A/B** uses a paired bootstrap. Round *r* of the baseline is paired with round *r* of the
candidate. Whole pairs are resampled with replacement (`BOOTSTRAP_RESAMPLES`, default and
formal minimum 10000; `BOOTSTRAP_SEED`, default 20261230, recorded), and each resample
gives one difference between the two medians. The 2.5th and 97.5th percentiles are the
95 % confidence interval. Two separate per-version intervals are never used as an interval
of the difference. The same interval is reported for A/A, for information only.

Everything is judged in the **regression direction**, where positive means worse:
`(candidate - baseline) / baseline` for times, `(baseline - candidate) / baseline` for
throughput. For idle collect, each resample instead gives the excess over the allowance,
`(candidate - baseline) - max(5 % of baseline, 25 ns)`.

| Metric verdict | Data and control path | Idle collect |
|---|---|---|
| `PASS` | upper bound <= 5 % | upper bound of the excess <= 0 |
| `FAIL` | lower bound > 5 % | lower bound of the excess > 0 |
| `INCONCLUSIVE` | the interval contains the limit | the interval contains 0 |

The **overall verdict** is the worst one, in the order
`ERROR > INVALID > FAIL > INCONCLUSIVE > PASS`:

| Verdict | Exit code | Meaning |
|---|---|---|
| `PASS` | 0 | Every gated metric of every candidate passed. |
| `FAIL` | 1 | A gated metric regressed beyond its limit. |
| `INVALID` | 2 | A/A deviation too large; missing metrics or rounds; `NaN`, infinite, negative or zero values; missing commit SHAs or binary hashes in formal mode. |
| `ERROR` | 3 | Usage, git, build, benchmark or parse error; wrong participant counts; locked setting changed. |
| `INCONCLUSIVE` | 4 | The data are valid but do not decide. |

`formal_acceptance` is `true` only for a formal run with verdict `PASS`.

### Escalation: 30, 60, 90 rounds

The only answer to `INCONCLUSIVE` is the escalation fixed here in advance: 60 rounds in
total, then 90. `--extend-dir DIR --target-rounds N` appends rounds to the same
`raw_runs.txt` with the same binaries, settings and order seed, and judges all rounds
together. It refuses if the binaries do not match their recorded SHA-256, a commit is
missing, a setting differs, or (formal) the harness or the machine changed. The previous
verdict is kept as `verdict_round<N>.json` and recorded under `escalations` in
`provenance.json`. New rounds are appended only once all of them are measured, so an
interrupted extension changes nothing.

A run still `INCONCLUSIVE` at 90 rounds is not accepted. Do not extend a `FAIL` in the hope
of a better result: the script warns about it and records the verdict it started from.

### Oversubscription

A metric is oversubscribed if it has more participants than `environment.cpu_count`, the
number of CPUs in `ALL_CPUS`. Such results also measure the scheduler. They still count
towards the overall verdict, but `summary.txt` lists them separately, and `verdict.json`
has a `non_oversubscribed_verdict` and an `oversubscribed_verdict`.

### Checking the environment: `scripts/perf-env-check.sh`

The script reports topology, P/E cores or big.LITTLE capacities, SMT siblings, cpufreq,
turbo, power supply, temperature, load, interrupts, virtualization and the allowed CPUs. It
warns about battery power, a governor other than `performance`, high load or temperature,
virtual machines, selected SMT siblings, mixed core types and oversubscription. It
recommends `CPU`, `SUB_CPU` and `ALL_CPUS` from distinct physical cores of one type.
Neighbouring CPU numbers are often SMT siblings or different core types, so the defaults
of `compare-commits.sh` (the first two allowed CPUs) are rarely the best choice.
`--json` prints everything in machine-readable form; `compare-commits.sh` stores that in
`provenance.json`.

### Output

| File in `OUT_DIR` | Contents |
|---|---|
| `provenance.json` | Commits, binary and harness SHA-256, compiler and flags, seeds, round schedule, policy, escalations, environment |
| `raw_runs.txt`, `raw.csv` | Raw benchmark output; parsed values per round |
| `summary.txt`, `summary.csv` | Report for people; the same per metric and version |
| `verdict.json` | Verdict, reasons, and A/A and A/B results per metric |

An existing `verdict.json` is never overwritten silently: `perf_verdict.py` and
`--analyze-only` need `--overwrite-verdict`.

### Re-analyzing existing data: `scripts/analyze-perf.py`

`scripts/analyze-perf.py DATA_DIR` applies Gate v3 to an existing data set and writes to
`DATA_DIR/analysis-v3`, leaving the original verdict alone. The result is always
`NON-ACCEPTANCE / DIAGNOSTIC`. Data from before v3 need `--legacy-v2-raw`, which reads the
misnamed `4p_4s` runs as `1p_4s`. Such data have no genuine 4P4S runs, a rotated instead of
a randomized order, no warm-up and no order seed; the report lists these limitations.

The harness is tested offline by `tests/compare_commits_test.py` (CTest:
`compare_commits_test`).

### Status of the 0.4 wake-fence performance evaluation

1. **Structural optimization**: `wake_after_recovery()` reduces the number of `seq_cst`
   fences per call from one per wake word to one at the start of the function (see
   [lock-free design](lock-free-design.md#wake-ups)).
2. **Measurements so far are `INVALID`**. The two PR-0.7 runs on ARM (Semidrive D9 board) and x86
   (i9-13900H), 30 rounds each, baseline `2addcb4` against candidate `e02e207`, were
   `INVALID` under the rules in effect when they ran, and **they remain `INVALID`**. Gate v3
   does not apply to them retroactively. They may be re-analyzed for diagnosis, but
   whatever that shows is not acceptance evidence. The same holds for the two earlier
   30-round x86 runs on a shared virtual machine. None of these data may be used to claim a
   gain or the absence of a regression.
3. **Formal acceptance is pending**: it needs new formal Gate v3 runs with verdict `PASS`
   on x86_64 and AArch64 hardware.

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
