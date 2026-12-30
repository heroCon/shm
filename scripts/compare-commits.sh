#!/usr/bin/env bash
# compare-commits.sh: performance comparison of shm_pubsub versions on one
# machine. Runs the same benchmarks against every version, round by round,
# rotating the version order, and reports per-metric medians with a bootstrap
# confidence interval, change against the baseline, provenance, and a strict
# PASS/FAIL/INVALID/ERROR verdict with matching exit codes.
#
# Usage:
#   scripts/compare-commits.sh [OPTIONS] REPO OUT_DIR BASELINE CANDIDATE [CANDIDATE...]
#
# Options:
#   --formal             Formal acceptance mode (default). Rejects dirty working
#                        trees and directory path versions; requires traceable
#                        git commit SHAs.
#   --diagnostic         Non-acceptance / diagnostic mode. Allows directory paths
#                        and dirty working trees; output is permanently labelled
#                        NON-ACCEPTANCE / DIAGNOSTIC.
#   --reference REV      Add a historical reference version. Measured and
#                        reported, but excluded from the candidate's overall
#                        PASS/FAIL/INVALID verdict. Repeatable.
#   --analyze-only       Skip building and measuring; evaluate OUT_DIR/raw_runs.txt
#                        (used by automated verdict tests).
#   -h, --help           Show this help and exit 0.
#
# Exit codes (priority: ERROR > INVALID > FAIL > PASS):
#   0  PASS     Data valid and all gated candidate metrics within thresholds.
#   1  FAIL     Data valid, but at least one gated candidate metric regressed.
#   2  INVALID  A/A deviation exceeded AA_MAX, or data incomplete / NaN / Inf /
#               invalid baseline.
#   3  ERROR    Usage, git, dirty-tree, build, benchmark execution, or parse error.
#
# Environment:
#   CXX                  Compiler (default: g++)
#   CXXFLAGS             Compiler flags (default: "-O3 -DNDEBUG -std=c++11 -pthread -lrt")
#   ROUNDS               Measured rounds (default: 30)
#   JOBS                 Parallel compile jobs (default: nproc)
#   CPU                  First CPU to pin single-threaded benchmarks to
#   SUB_CPU              Second CPU for latency_benchmark
#   LATENCY_INTERVAL_US  Send interval of latency_benchmark (default: 100)
#   AA_MAX               Allowed A/A deviation in percent (default: 2)
#   KEEP_WORKTREES=1     Keep temporary git worktrees
#
# Thresholds (unchanged):
#   data path     empty_take_ns, control_ctor_dtor_us, control_recover_us,
#                 throughput_* (decrease), latency_*_p50_us: <= 5%
#   idle collect  collect_idle_{0,1,16}_ns: increment <= max(5% of baseline, 25 ns)
#   report only   latency_futex_p99_us, latency_spin_p99_us (not gated)
#   observation   control_collect_us (single-shot syscall-heavy; excluded from
#                 formal A/A and regression gates for now)
#
# Works on x86_64 and aarch64 Linux. Needs bash, coreutils, git, sha256sum,
# and python3; uses taskset when installed.
set -uo pipefail

EXIT_PASS=0
EXIT_FAIL=1
EXIT_INVALID=2
EXIT_ERROR=3

usage() {
  sed -n '2,/^set -uo/p' "$0" | sed -e '$d' -e 's/^# \{0,1\}//'
}

MODE="formal"
ANALYZE_ONLY=0
REF_ARGS=()
POS_ARGS=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --formal)
      MODE="formal"
      shift
      ;;
    --diagnostic)
      MODE="diagnostic"
      shift
      ;;
    --reference)
      if [[ $# -lt 2 ]]; then
        echo "compare-commits: --reference requires an argument" >&2
        exit "$EXIT_ERROR"
      fi
      REF_ARGS+=("$2")
      shift 2
      ;;
    --analyze-only)
      ANALYZE_ONLY=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    --)
      shift
      while [[ $# -gt 0 ]]; do POS_ARGS+=("$1"); shift; done
      ;;
    -*)
      echo "compare-commits: unknown option: $1" >&2
      exit "$EXIT_ERROR"
      ;;
    *)
      POS_ARGS+=("$1")
      shift
      ;;
  esac
done

run_analysis() {
  local raw_path=$1 out_dir=$2 meta_json=$3
  python3 - "$raw_path" "$out_dir" "$meta_json" <<'PY'
import csv
import json
import math
import os
import random
import statistics
import sys

EXIT_PASS = 0
EXIT_FAIL = 1
EXIT_INVALID = 2
EXIT_ERROR = 3

def _fatal(msg):
    sys.stderr.write("compare-commits: ERROR: %s\n" % msg)
    sys.exit(EXIT_ERROR)

raw_path, out_dir, meta_path = sys.argv[1:4]
try:
    with open(meta_path, "r", encoding="utf-8") as fh:
        meta = json.load(fh)
    if not isinstance(meta, dict) or "base_label" not in meta:
        _fatal("provenance.json missing required 'base_label' key")
except Exception as exc:
    _fatal("cannot read provenance.json (%s): %s" % (meta_path, exc))

mode = meta.get("mode", "formal")
base_label = meta["base_label"]
candidate_labels = list(meta.get("candidate_labels", []))
reference_labels = set(meta.get("reference_labels", []))
aa_label = meta.get("aa_label")
aa_max = float(meta.get("aa_max", 2.0))
rounds = int(meta.get("rounds", 30))
failed = int(meta.get("failed", 0))
cpu = str(meta.get("cpu", "?"))
sub_cpu = str(meta.get("sub_cpu", "?"))
cxx = str(meta.get("compiler", "?"))
cxx_ver = str(meta.get("compiler_version", "?"))
cxxflags = str(meta.get("build_flags", "?"))
build_dir = str(meta.get("build_dir", "?"))
env_info = meta.get("environment", {})

# key, unit, direction, class, absolute floor (in unit), source
# class:
#   "data"    -> gated (<= 5% regression) + A/A gated (<= aa_max%)
#   "idle"    -> gated (<= max(5%, floor)) + A/A gated (<= aa_max%)
#   "report"  -> reported only (latency p99), required to parse/be finite, not gated
#   "observe" -> observation only (control_collect_us), excluded from A/A and regression gates
METRICS = [
    ("empty_take_ns", "ns", "lower", "data", 0.0, "empty_take_benchmark 2000000"),
    ("control_ctor_dtor_us", "us", "lower", "data", 0.0, "control_path_benchmark endpoint_ctor_dtor_us"),
    ("control_recover_us", "us", "lower", "data", 0.0, "control_path_benchmark recover_us"),
    ("control_collect_us", "us", "lower", "observe", 0.0,
     "control_path_benchmark collect_garbage_us (observation only)"),
    ("throughput_1p_1s_64B", "msg/s", "higher", "data", 0.0, "throughput 1 1000000 64"),
    ("throughput_4p_4s_64B", "msg/s", "higher", "data", 0.0, "throughput 4 1000000 64"),
    ("throughput_1p_1s_4000B", "msg/s", "higher", "data", 0.0, "throughput 1 1000000 4000"),
    ("throughput_4p_4s_4000B", "msg/s", "higher", "data", 0.0, "throughput 4 1000000 4000"),
    ("throughput_2p_2s_64B_batch2", "msg/s", "higher", "data", 0.0,
     "throughput 2 1000000 64 --publishers 2 --batch 2"),
    ("latency_futex_p50_us", "us", "lower", "data", 0.0, "latency 20000 64 futex p50"),
    ("latency_futex_p99_us", "us", "lower", "report", 0.0, "latency 20000 64 futex p99"),
    ("latency_spin_p50_us", "us", "lower", "data", 0.0, "latency 20000 64 spin p50"),
    ("latency_spin_p99_us", "us", "lower", "report", 0.0, "latency 20000 64 spin p99"),
    ("collect_idle_0_ns", "ns", "lower", "idle", 25.0, "collect_idle_benchmark 0 subscribers"),
    ("collect_idle_1_ns", "ns", "lower", "idle", 25.0, "collect_idle_benchmark 1 subscriber"),
    ("collect_idle_16_ns", "ns", "lower", "idle", 25.0, "collect_idle_benchmark 16 subscribers"),
]
METRIC_KEYS = [m[0] for m in METRICS]


def parse_float(tok):
    val = float(tok.strip())
    return val


def parse_line(key, payload):
    """Yields (metric, float_value) from one benchmark run's output. Raises ValueError on bad float."""
    out = []
    for line in payload.split(";"):
        f = [x.strip() for x in line.split(",")]
        if key == "empty_take":
            if len(f) >= 2 and f[0].isdigit():
                out.append(("empty_take_ns", parse_float(f[1])))
        elif key == "control_path":
            if len(f) >= 8 and f[0] == "default":
                out.append(("control_ctor_dtor_us", parse_float(f[4])))
                out.append(("control_recover_us", parse_float(f[5])))
                out.append(("control_collect_us", parse_float(f[7])))
        elif key.startswith("throughput:"):
            if len(f) >= 10 and f[0] == "shm":
                out.append(("throughput_" + key.split(":", 1)[1], parse_float(f[9])))
        elif key.startswith("latency:"):
            mode_s = key.split(":", 1)[1]
            if len(f) >= 6 and f[0] == "shm":
                out.append(("latency_%s_p50_us" % mode_s, parse_float(f[4])))
                out.append(("latency_%s_p99_us" % mode_s, parse_float(f[5])))
        elif key.startswith("collect_idle:"):
            n = key.split(":", 1)[1]
            if len(f) >= 3 and f[0].isdigit():
                out.append(("collect_idle_%s_ns" % n, parse_float(f[2])))
    return out


overall_errors = []
overall_invalid = []
overall_fail = []
aa_offenders = []

if rounds < 1:
    overall_errors.append("ROUNDS must be >= 1 (got %d)" % rounds)
if not candidate_labels:
    overall_errors.append("no candidate version specified")
if failed:
    overall_errors.append("at least one benchmark process exited with a non-zero status")

values = {}      # (metric, label) -> {round: value}
nonfinite = {}   # (metric, label) -> list of (round, raw_value)
seen_labels = []

if not os.path.isfile(raw_path):
    overall_errors.append("raw_runs file missing: %s" % raw_path)
else:
    with open(raw_path, "r", encoding="utf-8") as fh:
        for lineno, line in enumerate(fh, 1):
            line = line.rstrip("\n")
            if not line:
                continue
            parts = line.split("\t")
            if len(parts) != 4:
                overall_errors.append("malformed raw line %d: %s" % (lineno, line[:120]))
                continue
            rnd_s, label, key, payload = parts
            if label not in seen_labels:
                seen_labels.append(label)
            try:
                rnd = int(rnd_s)
            except ValueError:
                overall_errors.append("bad round at line %d: %s" % (lineno, rnd_s))
                continue
            try:
                parsed = parse_line(key, payload)
            except ValueError as exc:
                if label not in reference_labels:
                    overall_errors.append(
                        "unparseable float at line %d (%s %s): %s" % (lineno, label, key, exc)
                    )
                continue
            if not parsed:
                if label not in reference_labels:
                    overall_errors.append(
                        "no values parsed at line %d (round %d %s %s): %s"
                        % (lineno, rnd, label, key, payload[:120])
                    )
                continue
            for metric, value in parsed:
                if not math.isfinite(value):
                    nonfinite.setdefault((metric, label), []).append((rnd, value))
                else:
                    values.setdefault((metric, label), {})[rnd] = value

# Preserve declared order: baseline, candidates, references, AA, plus any extra seen
labels = []
for lbl in [base_label] + candidate_labels + sorted(reference_labels) + ([aa_label] if aa_label else []):
    if lbl and lbl not in labels:
        labels.append(lbl)

# Write raw.csv
with open(os.path.join(out_dir, "raw.csv"), "w", newline="", encoding="utf-8") as fh:
    w = csv.writer(fh)
    w.writerow(["round", "version", "metric", "value"])
    for (metric, label), per_round in sorted(values.items()):
        for rnd in sorted(per_round):
            w.writerow([rnd, label, metric, "%.6g" % per_round[rnd]])

rng = random.Random(20261229)
BOOT = 2000


def median(xs):
    return statistics.median(xs)


def mad(xs, med):
    return median([abs(x - med) for x in xs])


def boot_ci(xs, med):
    n = len(xs)
    if n < 2:
        return med, med
    res = []
    for _ in range(BOOT):
        res.append(median([xs[rng.randrange(n)] for _ in range(n)]))
    res.sort()
    return res[int(0.025 * (BOOT - 1))], res[int(0.975 * (BOOT - 1))]


def pct(xs, q):
    s = sorted(xs)
    if not s:
        return float("nan")
    pos = q * (len(s) - 1)
    lo = int(pos)
    hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


# Determine which labels participate in formal validity checks
gating_labels = [base_label] + list(candidate_labels) + ([aa_label] if aa_label else [])
if not aa_label or aa_label not in seen_labels:
    overall_invalid.append("missing A/A control (%s)" % (aa_label or "none"))

stats = {}  # (metric, label) -> dict
for metric, unit, direction, klass, floor, source in METRICS:
    for label in labels:
        is_ref = label in reference_labels
        nf = nonfinite.get((metric, label), [])
        if nf and not is_ref:
            overall_invalid.append(
                "%s / %s has non-finite value(s) (%s)"
                % (metric, label, ", ".join("r%d=%s" % (r, v) for r, v in nf[:3]))
            )
            continue
        if nf and is_ref:
            continue
        per_round = values.get((metric, label), {})
        xs = [per_round[r] for r in sorted(per_round)]
        if len(xs) == 0:
            if not is_ref and klass != "observe":
                overall_invalid.append("%s / %s missing (0 of %d rounds)" % (metric, label, rounds))
            continue
        if len(xs) < rounds:
            if not is_ref and klass != "observe":
                overall_invalid.append(
                    "%s / %s insufficient samples (%d of %d rounds)" % (metric, label, len(xs), rounds)
                )
            continue
        med = median(xs)
        if not math.isfinite(med):
            if not is_ref:
                overall_invalid.append("%s / %s non-finite median" % (metric, label))
            continue
        lo, hi = boot_ci(xs, med)
        stats[(metric, label)] = {
            "n": len(xs),
            "median": med,
            "mad": mad(xs, med),
            "ci_lo": lo,
            "ci_hi": hi,
            "p95": pct(xs, 0.95),
        }

rows = []
lines = []
header = [
    "metric", "unit", "version", "role", "class", "n", "median", "mad", "ci95_lo", "ci95_hi",
    "p95_over_rounds", "change_vs_base_pct", "delta_abs_ns", "limit", "verdict",
]

for metric, unit, direction, klass, floor, source in METRICS:
    base = stats.get((metric, base_label))
    lines.append("")
    lines.append("%s  [%s, %s is better; %s]" % (metric, unit, direction, source))
    if base is None:
        lines.append("  no usable data for baseline %s" % base_label)
        if klass != "observe":
            overall_invalid.append("%s: baseline %s has no usable data" % (metric, base_label))
        continue
    if base["median"] <= 0.0 or not math.isfinite(base["median"]):
        lines.append("  invalid baseline median (%.6g) for %s" % (base["median"], base_label))
        if klass != "observe":
            overall_invalid.append(
                "%s: invalid baseline median %.6g for %s" % (metric, base["median"], base_label)
            )
        continue

    for label in labels:
        s = stats.get((metric, label))
        if label == base_label:
            role = "baseline"
        elif label == aa_label:
            role = "aa"
        elif label in reference_labels:
            role = "reference"
        else:
            role = "candidate"

        if s is None:
            lines.append("  %-24s [%s] no usable data" % (label, role))
            continue

        change = (s["median"] - base["median"]) / base["median"] * 100.0
        delta = s["median"] - base["median"]
        delta_ns = delta * 1000.0 if unit == "us" else (delta if unit == "ns" else float("nan"))

        if role == "baseline":
            verdict = "BASELINE"
            limit_text = "-"
        elif klass == "observe":
            verdict = "OBSERVE"
            limit_text = "observation only (not gated)"
        elif klass == "report":
            verdict = "REPORT"
            limit_text = "reported only (not gated)"
        elif role == "aa":
            dev = abs(change)
            limit_text = "|delta| <= %.2f%% (A/A)" % aa_max
            if dev > aa_max:
                verdict = "INVALID_AA"
                aa_offenders.append("%s (%.2f%%)" % (metric, dev))
            else:
                verdict = "PASS_AA"
        else:
            if klass == "idle":
                allowed = max(0.05 * base["median"], floor)
                regress = delta
                regress_pct = change
                limit_text = "<= max(5%%, %g ns)" % (floor * 1000.0 if unit == "us" else floor)
            else:
                allowed = 0.05 * base["median"]
                regress = -delta if direction == "higher" else delta
                regress_pct = -change if direction == "higher" else change
                limit_text = "<= 5%"

            if role == "reference":
                verdict = "REFERENCE" if regress <= allowed else "REFERENCE_REGRESSED"
            else:
                if regress <= allowed:
                    verdict = "PASS"
                else:
                    verdict = "FAIL"
                    overall_fail.append("%s / %s (%+.2f%%)" % (metric, label, regress_pct))

        p95_text = "%.3f" % s["p95"] if metric.startswith("latency_") else "-"
        lines.append(
            "  %-24s [%-9s] n=%-3d median=%-14.3f MAD=%-10.3f CI95=[%.3f, %.3f] p95=%-10s "
            "vs base %+8.2f%%  d=%s  limit %s  %s"
            % (
                label, role, s["n"], s["median"], s["mad"], s["ci_lo"], s["ci_hi"], p95_text,
                change,
                ("%+0.1f ns" % delta_ns) if math.isfinite(delta_ns) else "n/a",
                limit_text, verdict,
            )
        )
        rows.append([
            metric, unit, label, role, klass, s["n"], "%.6g" % s["median"], "%.6g" % s["mad"],
            "%.6g" % s["ci_lo"], "%.6g" % s["ci_hi"],
            p95_text if p95_text != "-" else "",
            "%.4f" % change,
            "%.4g" % delta_ns if math.isfinite(delta_ns) else "",
            limit_text, verdict,
        ])

if aa_offenders:
    overall_invalid.append("A/A deviation > %.2f%% on: %s" % (aa_max, ", ".join(aa_offenders)))

# Strict priority: ERROR > INVALID > FAIL > PASS
if overall_errors:
    final_verdict = "ERROR"
    exit_code = EXIT_ERROR
    verdict_detail = "; ".join(overall_errors[:8])
elif overall_invalid:
    final_verdict = "INVALID"
    exit_code = EXIT_INVALID
    verdict_detail = "; ".join(overall_invalid[:8])
elif overall_fail:
    final_verdict = "FAIL"
    exit_code = EXIT_FAIL
    verdict_detail = "; ".join(overall_fail[:8])
else:
    final_verdict = "PASS"
    exit_code = EXIT_PASS
    verdict_detail = "every gated metric of every candidate version is within its limit and A/A is calibrated"

with open(os.path.join(out_dir, "summary.csv"), "w", newline="", encoding="utf-8") as fh:
    w = csv.writer(fh)
    w.writerow(header)
    w.writerows(rows)

verdict_obj = {
    "verdict": final_verdict,
    "exit_code": exit_code,
    "mode": mode,
    "banner": None if mode == "formal" else "NON-ACCEPTANCE / DIAGNOSTIC",
    "formal_acceptance": (mode == "formal" and final_verdict == "PASS"),
    "detail": verdict_detail,
    "errors": overall_errors,
    "invalid_reasons": overall_invalid,
    "fail_reasons": overall_fail,
    "aa_offenders": aa_offenders,
}
with open(os.path.join(out_dir, "verdict.json"), "w", encoding="utf-8") as fh:
    json.dump(verdict_obj, fh, indent=2)
    fh.write("\n")

head = []
head.append("compare-commits summary")
if mode != "formal":
    head.append("*** NON-ACCEPTANCE / DIAGNOSTIC RUN — NOT VALID FOR FORMAL PERFORMANCE ACCEPTANCE ***")
head.append("mode: %s" % mode)
head.append("baseline: %s (sha: %s)" % (base_label, meta.get("baseline_sha") or "untracked"))
head.append("candidates: %s" % ", ".join(
    "%s (sha: %s)" % (c, meta.get("version_shas", {}).get(c) or "untracked") for c in candidate_labels
))
if reference_labels:
    head.append("references (non-gating): %s" % ", ".join(
        "%s (sha: %s)" % (r, meta.get("version_shas", {}).get(r) or "untracked") for r in sorted(reference_labels)
    ))
head.append("rounds: %d   aa_max: %.2f%%   cpus: %s / %s" % (rounds, aa_max, cpu, sub_cpu))
head.append("compiler: %s (%s)" % (cxx, cxx_ver))
head.append("build_flags: %s" % cxxflags)
head.append("build_dir: %s" % build_dir)
if env_info:
    head.append("environment: arch=%s kernel=%s virt=%s cpu=%s" % (
        env_info.get("arch", "?"), env_info.get("kernel", "?"),
        env_info.get("virtualization", "?"), env_info.get("cpu_model", "?"),
    ))
head.append("thresholds: data path <= 5%; idle collect increment <= max(5% of baseline, 25 ns);")
head.append("            control_collect_us = OBSERVE (excluded from A/A and regression gates);")
head.append("            latency p99 = REPORT; reference versions excluded from candidate verdict.")
head.append("")
aa_line = "A/A control (%s vs %s): " % (aa_label or "none", base_label)
if not aa_label or aa_label not in seen_labels:
    aa_line += "missing"
elif aa_offenders:
    aa_line += "INVALID — deviation above %.2f%% on %s" % (aa_max, ", ".join(aa_offenders))
else:
    aa_line += "within %.2f%% on every gated metric" % aa_max
head.append(aa_line)

verdict_line = "VERDICT: %s: %s" % (final_verdict, verdict_detail)
if mode != "formal":
    verdict_line += " [DIAGNOSTIC / NON-ACCEPTANCE]"

report = "\n".join(head + lines + ["", verdict_line, ""])
with open(os.path.join(out_dir, "summary.txt"), "w", encoding="utf-8") as fh:
    fh.write(report)
print(report)
sys.exit(exit_code)
PY
  local py_rc=$?
  case "$py_rc" in
    0|1|2|3) return "$py_rc" ;;
    *) return "$EXIT_ERROR" ;;
  esac
}

if (( ANALYZE_ONLY )); then
  if [[ ${#POS_ARGS[@]} -lt 1 ]]; then
    echo "compare-commits: --analyze-only requires OUT_DIR" >&2
    exit "$EXIT_ERROR"
  fi
  OUT=$(cd "${POS_ARGS[0]}" 2>/dev/null && pwd) || {
    echo "compare-commits: OUT_DIR ${POS_ARGS[0]} does not exist" >&2
    exit "$EXIT_ERROR"
  }
  META_JSON="$OUT/provenance.json"
  if [[ ! -f $META_JSON ]]; then
    echo "compare-commits: --analyze-only requires $META_JSON" >&2
    exit "$EXIT_ERROR"
  fi
  run_analysis "$OUT/raw_runs.txt" "$OUT" "$META_JSON"
  exit $?
fi

if [[ ${#POS_ARGS[@]} -lt 4 ]]; then
  usage
  exit "$EXIT_ERROR"
fi

REPO_ARG=${POS_ARGS[0]}
OUT_ARG=${POS_ARGS[1]}
VERSION_ARGS=("${POS_ARGS[@]:2}")

if [[ ! -d $REPO_ARG ]]; then
  echo "compare-commits: REPO $REPO_ARG is not a directory" >&2
  exit "$EXIT_ERROR"
fi
REPO=$(cd "$REPO_ARG" && pwd)
if ! git -C "$REPO" rev-parse --git-dir >/dev/null 2>&1; then
  echo "compare-commits: $REPO is not a git repository" >&2
  exit "$EXIT_ERROR"
fi
SELF_DIR=$(cd "$(dirname "$0")/.." && pwd)
OUT=$(mkdir -p "$OUT_ARG" && cd "$OUT_ARG" && pwd) || exit "$EXIT_ERROR"

for tool in python3 git sha256sum; do
  command -v "$tool" >/dev/null 2>&1 || {
    echo "compare-commits: $tool is required" >&2
    exit "$EXIT_ERROR"
  }
done

CXX=${CXX:-g++}
CXXFLAGS=${CXXFLAGS:--O3 -DNDEBUG -std=c++11 -pthread -lrt}
ROUNDS=${ROUNDS:-30}
JOBS=${JOBS:-$(nproc 2>/dev/null || echo 2)}
AA_MAX=${AA_MAX:-2}
if [[ ! $ROUNDS =~ ^[0-9]+$ ]] || (( ROUNDS < 1 )); then
  echo "compare-commits: ERROR: ROUNDS must be a positive integer (got '$ROUNDS')" >&2
  exit "$EXIT_ERROR"
fi
if [[ ! $JOBS =~ ^[0-9]+$ ]] || (( JOBS < 1 )); then
  echo "compare-commits: ERROR: JOBS must be a positive integer (got '$JOBS')" >&2
  exit "$EXIT_ERROR"
fi
if ! python3 -c "import math,sys; v=float(sys.argv[1]); sys.exit(0 if (math.isfinite(v) and v >= 0.0) else 1)" "$AA_MAX" 2>/dev/null; then
  echo "compare-commits: ERROR: AA_MAX must be a finite non-negative number (got '$AA_MAX')" >&2
  exit "$EXIT_ERROR"
fi
command -v "$CXX" >/dev/null 2>&1 || {
  echo "compare-commits: compiler $CXX not found" >&2
  exit "$EXIT_ERROR"
}
CXX_VERSION=$("$CXX" --version 2>&1 | head -n 1)

# --- Formal mode cleanliness checks ----------------------------------------
REPO_DIRTY=0
if [[ -n $(git -C "$REPO" status --porcelain --untracked-files=no 2>/dev/null) ]]; then
  REPO_DIRTY=1
fi
SELF_IS_GIT=0
SELF_HEAD=""
SELF_DIRTY=0
if git -C "$SELF_DIR" rev-parse --git-dir >/dev/null 2>&1; then
  SELF_IS_GIT=1
  SELF_HEAD=$(git -C "$SELF_DIR" rev-parse HEAD 2>/dev/null || true)
  if [[ -n $(git -C "$SELF_DIR" status --porcelain -- scripts/compare-commits.sh benchmarks/collect_idle_benchmark.cpp 2>/dev/null) ]]; then
    SELF_DIRTY=1
  fi
fi

if [[ $MODE == "formal" ]]; then
  if (( REPO_DIRTY )); then
    echo "compare-commits: ERROR: formal acceptance rejects a dirty working tree in $REPO." >&2
    echo "compare-commits: Commit your changes and pass commit SHAs, or re-run with --diagnostic for a non-acceptance run." >&2
    exit "$EXIT_ERROR"
  fi
  if (( ! SELF_IS_GIT )); then
    echo "compare-commits: ERROR: formal acceptance requires scripts/compare-commits.sh to run from a git checkout." >&2
    exit "$EXIT_ERROR"
  fi
  if (( SELF_DIRTY )); then
    echo "compare-commits: ERROR: formal acceptance rejects uncommitted changes to scripts/compare-commits.sh or benchmarks/collect_idle_benchmark.cpp." >&2
    exit "$EXIT_ERROR"
  fi
fi

# --- Fresh independent build directory (never reuse old binaries) -----------
BUILD_DIR=$(mktemp -d "$OUT/build.XXXXXX") || exit "$EXIT_ERROR"
BIN_ROOT=$BUILD_DIR/bin
mkdir -p "$BIN_ROOT" || exit "$EXIT_ERROR"
RAW=$OUT/raw_runs.txt
: > "$RAW"

# --- CPUs and environment ---------------------------------------------------
CPUS_ALLOWED=$(awk '/^Cpus_allowed_list:/ {print $2}' /proc/self/status 2>/dev/null)
[[ -n $CPUS_ALLOWED ]] || CPUS_ALLOWED=0
read -r CPU_DEFAULT SUB_DEFAULT CPU_COUNT <<< "$(python3 - "$CPUS_ALLOWED" <<'PY'
import sys
cpus = []
for part in sys.argv[1].split(','):
    if '-' in part:
        lo, hi = part.split('-', 1)
        cpus.extend(range(int(lo), int(hi) + 1))
    elif part:
        cpus.append(int(part))
first = cpus[0] if cpus else 0
second = cpus[1] if len(cpus) > 1 else first
print(first, second, max(len(cpus), 1))
PY
)"
CPU=${CPU:-$CPU_DEFAULT}
SUB_CPU=${SUB_CPU:-$SUB_DEFAULT}
HAVE_TASKSET=0
command -v taskset >/dev/null 2>&1 && HAVE_TASKSET=1
PIN=()
PIN_ALL=()
if (( HAVE_TASKSET )); then
  PIN=(taskset -c "$CPU")
  PIN_ALL=(taskset -c "$CPUS_ALLOWED")
fi

detect_virt() {
  if command -v systemd-detect-virt >/dev/null 2>&1; then
    local v
    v=$(systemd-detect-virt 2>/dev/null || true)
    if [[ -n $v && $v != "none" ]]; then
      echo "vm ($v)"
      return
    elif [[ $v == "none" ]]; then
      echo "bare-metal"
      return
    fi
  fi
  if grep -qw hypervisor /proc/cpuinfo 2>/dev/null; then
    echo "vm (hypervisor)"
    return
  fi
  if [[ -r /sys/class/dmi/id/product_name ]]; then
    local prod
    prod=$(cat /sys/class/dmi/id/product_name 2>/dev/null || true)
    case "$prod" in
      *KVM*|*QEMU*|*VMware*|*VirtualBox*|*Xen*|*Hyper-V*|*Google*|*Amazon*|*Bochs*)
        echo "vm ($prod)"
        return
        ;;
    esac
  fi
  echo "unknown"
}
VIRT_INFO=$(detect_virt)
KERNEL_INFO=$(uname -srmo 2>/dev/null || uname -a)
ARCH_INFO=$(uname -m 2>/dev/null || echo unknown)
HOST_INFO=$(hostname 2>/dev/null || echo unknown)
CPU_MODEL=$(awk -F: '/^(model name|Model|Hardware)[[:space:]]*:/ {gsub(/^[ \t]+/, "", $2); print $2; exit}' /proc/cpuinfo 2>/dev/null || echo unknown)
[[ -n $CPU_MODEL ]] || CPU_MODEL="unknown"

# --- Versions ---------------------------------------------------------------
WORKTREE_ROOT=$(mktemp -d "${TMPDIR:-/tmp}/compare-commits.XXXXXX") || exit "$EXIT_ERROR"
LABELS=()
SRCS=()
SHAS=()
ROLES=()
BASE_LABEL=""
BASE_SHA=""
CANDIDATE_LABELS=()
REFERENCE_LABELS=()
AA_LABEL=""
AA_SHA=""

cleanup() {
  if [[ ${KEEP_WORKTREES:-0} != 1 ]]; then
    for dir in "$WORKTREE_ROOT"/*; do
      [[ -d $dir ]] && git -C "$REPO" worktree remove --force "$dir" >/dev/null 2>&1
    done
    git -C "$REPO" worktree prune >/dev/null 2>&1
    rm -rf "$WORKTREE_ROOT"
  fi
}
trap cleanup EXIT

register_version() {  # arg role
  local arg=$1 role=$2 src label sha base_label n
  if [[ -d $arg ]]; then
    if [[ $MODE == "formal" ]]; then
      echo "compare-commits: ERROR: formal acceptance rejects directory path '$arg'; pass a git commit SHA (or use --diagnostic)." >&2
      exit "$EXIT_ERROR"
    fi
    src=$(cd "$arg" && pwd)
    [[ -f $src/include/shm_pubsub/shm_pubsub.hpp ]] || {
      echo "compare-commits: $src has no include/shm_pubsub/shm_pubsub.hpp" >&2
      exit "$EXIT_ERROR"
    }
    label="tree-$(basename "$src")"
    sha=""
  else
    sha=$(git -C "$REPO" rev-parse --verify --quiet "${arg}^{commit}") || {
      echo "compare-commits: $arg is not a commit in $REPO" >&2
      exit "$EXIT_ERROR"
    }
    label=$(git -C "$REPO" rev-parse --short=7 "$sha")
    src=$WORKTREE_ROOT/$label
    # Ensure unique worktree directory even if same SHA is given twice
    local wt_suffix=2
    while [[ -e $src ]]; do
      src="$WORKTREE_ROOT/$label-$wt_suffix"
      wt_suffix=$((wt_suffix + 1))
    done
    if ! git -C "$REPO" worktree add --detach "$src" "$sha" >/dev/null 2>&1; then
      echo "compare-commits: cannot create a worktree for $arg" >&2
      exit "$EXIT_ERROR"
    fi
  fi

  base_label=$label
  n=2
  while printf '%s\n' "${LABELS[@]:-}" | grep -qx "$label"; do
    label="$base_label-$n"
    n=$((n + 1))
  done
  LABELS+=("$label")
  SRCS+=("$src")
  SHAS+=("$sha")
  ROLES+=("$role")
  if [[ $role == "baseline" ]]; then
    BASE_LABEL=$label
    BASE_SHA=$sha
  elif [[ $role == "candidate" ]]; then
    CANDIDATE_LABELS+=("$label")
  elif [[ $role == "reference" ]]; then
    REFERENCE_LABELS+=("$label")
  fi
}

# Register baseline (first positional version) and candidates (rest)
register_version "${VERSION_ARGS[0]}" "baseline"
for ((i = 1; i < ${#VERSION_ARGS[@]}; ++i)); do
  register_version "${VERSION_ARGS[$i]}" "candidate"
done
# Register any historical reference versions
for ref in "${REF_ARGS[@]:-}"; do
  [[ -n $ref ]] && register_version "$ref" "reference"
done

# Register A/A control: second independent worktree + build of baseline
if [[ -n $BASE_SHA ]]; then
  AA_LABEL="$BASE_LABEL-AA"
  AA_SHA=$BASE_SHA
  AA_SRC=$WORKTREE_ROOT/$AA_LABEL
  if ! git -C "$REPO" worktree add --detach "$AA_SRC" "$AA_SHA" >/dev/null 2>&1; then
    echo "compare-commits: ERROR: cannot create A/A worktree for baseline $BASE_SHA" >&2
    exit "$EXIT_ERROR"
  fi
  LABELS+=("$AA_LABEL")
  SRCS+=("$AA_SRC")
  SHAS+=("$AA_SHA")
  ROLES+=("aa")
else
  AA_LABEL="$BASE_LABEL-AA"
  AA_SHA=""
  LABELS+=("$AA_LABEL")
  SRCS+=("${SRCS[0]}")
  SHAS+=("")
  ROLES+=("aa")
fi

# --- Build (parallel into fresh BUILD_DIR) ----------------------------------
BENCH_SRC_NAMES="empty_take control_path throughput latency"
compile_one() {  # src include_dir bin_dir name
  local src=$1 inc=$2 bin=$3 name=$4
  "$CXX" $CXXFLAGS -I"$inc" -o "$bin/$name" "$src"
}
export -f compile_one
export CXX CXXFLAGS

echo "compare-commits: building ${#LABELS[@]} versions into fresh dir $BIN_ROOT with $CXX $CXXFLAGS"
jobs=()
for i in "${!LABELS[@]}"; do
  label=${LABELS[$i]}
  src=${SRCS[$i]}
  bin=$BIN_ROOT/$label
  mkdir -p "$bin" || exit "$EXIT_ERROR"
  for name in $BENCH_SRC_NAMES; do
    [[ -f $src/benchmarks/${name}_benchmark.cpp ]] || {
      echo "compare-commits: $label has no benchmarks/${name}_benchmark.cpp" >&2
      exit "$EXIT_ERROR"
    }
    jobs+=("$src/benchmarks/${name}_benchmark.cpp $src/include $bin ${name}_benchmark")
  done
  jobs+=("$SELF_DIR/benchmarks/collect_idle_benchmark.cpp $src/include $bin collect_idle_benchmark")
done

if ! printf '%s\n' "${jobs[@]}" | xargs -P "$JOBS" -L 1 bash -c 'compile_one "$0" "$1" "$2" "$3"'; then
  echo "compare-commits: ERROR: compilation failed" >&2
  exit "$EXIT_ERROR"
fi

for i in "${!LABELS[@]}"; do
  for name in $BENCH_SRC_NAMES collect_idle; do
    if [[ ! -x $BIN_ROOT/${LABELS[$i]}/${name}_benchmark ]]; then
      echo "compare-commits: ERROR: missing binary $BIN_ROOT/${LABELS[$i]}/${name}_benchmark" >&2
      exit "$EXIT_ERROR"
    fi
  done
done

# --- Write provenance.json (including binary SHA-256s) ----------------------
PROVENANCE_JSON=$OUT/provenance.json
SCRIPT_SHA256=$(sha256sum "$SELF_DIR/scripts/compare-commits.sh" | awk '{print $1}')
COLLECT_IDLE_SRC_SHA256=$(sha256sum "$SELF_DIR/benchmarks/collect_idle_benchmark.cpp" | awk '{print $1}')
if ! python3 - "$PROVENANCE_JSON" "$BIN_ROOT" "$MODE" "$BASE_LABEL" "$BASE_SHA" "$AA_LABEL" "$AA_SHA"   "$ROUNDS" "$AA_MAX" "$CPU" "$SUB_CPU" "$CXX" "$CXX_VERSION" "$CXXFLAGS" "$BUILD_DIR"   "$REPO_DIRTY" "$HOST_INFO" "$KERNEL_INFO" "$ARCH_INFO" "$CPU_MODEL" "$CPU_COUNT" "$CPUS_ALLOWED" "$VIRT_INFO" "$SCRIPT_SHA256" "$COLLECT_IDLE_SRC_SHA256" "$SELF_HEAD" -- "${LABELS[@]}" -- "${SHAS[@]}" -- "${ROLES[@]}" <<'PY'
import datetime
import hashlib
import json
import os
import sys

args = sys.argv[1:]
sep1 = args.index("--")
fixed = args[:sep1]
rest = args[sep1 + 1:]
sep2 = rest.index("--")
labels = rest[:sep2]
rest2 = rest[sep2 + 1:]
sep3 = rest2.index("--")
shas = rest2[:sep3]
roles = rest2[sep3 + 1:]

(out_path, bin_root, mode, base_label, base_sha, aa_label, aa_sha,
 rounds, aa_max, cpu, sub_cpu, cxx, cxx_ver, cxxflags, build_dir,
 repo_dirty, host_info, kernel_info, arch_info, cpu_model, cpu_count, cpus_allowed, virt_info, script_sha256, collect_idle_src_sha256, self_head) = fixed

bins = ["empty_take_benchmark", "control_path_benchmark", "throughput_benchmark",
        "latency_benchmark", "collect_idle_benchmark"]
binary_sha256 = {}
for lbl in labels:
    binary_sha256[lbl] = {}
    for b in bins:
        p = os.path.join(bin_root, lbl, b)
        h = hashlib.sha256()
        with open(p, "rb") as fh:
            for chunk in iter(lambda: fh.read(65536), b""):
                h.update(chunk)
        binary_sha256[lbl][b] = h.hexdigest()

version_shas = {lbl: (sha if sha else None) for lbl, sha in zip(labels, shas)}
candidate_labels = [lbl for lbl, r in zip(labels, roles) if r == "candidate"]
reference_labels = [lbl for lbl, r in zip(labels, roles) if r == "reference"]

doc = {
    "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "mode": mode,
    "repo_dirty": bool(int(repo_dirty)),
    "base_label": base_label,
    "baseline_sha": base_sha if base_sha else None,
    "candidate_labels": candidate_labels,
    "reference_labels": reference_labels,
    "aa_label": aa_label,
    "aa_sha": aa_sha if aa_sha else None,
    "version_shas": version_shas,
    "rounds": int(rounds),
    "aa_max": float(aa_max),
    "failed": 0,
    "compiler": cxx,
    "compiler_version": cxx_ver,
    "build_flags": cxxflags,
    "build_dir": build_dir,
    "script_sha256": script_sha256,
    "collect_idle_source_sha256": collect_idle_src_sha256,
    "script_repo_head": self_head if self_head else None,
    "cpu": cpu,
    "sub_cpu": sub_cpu,
    "binary_sha256": binary_sha256,
    "environment": {
        "hostname": host_info,
        "kernel": kernel_info,
        "arch": arch_info,
        "cpu_model": cpu_model,
        "cpu_count": int(cpu_count),
        "cpus_allowed": cpus_allowed,
        "pinned_cpu": cpu,
        "pinned_sub_cpu": sub_cpu,
        "virtualization": virt_info,
    },
}
with open(out_path, "w", encoding="utf-8") as fh:
    json.dump(doc, fh, indent=2)
    fh.write("\n")
PY
then
  echo "compare-commits: ERROR: failed to write provenance.json" >&2
  exit "$EXIT_ERROR"
fi

# --- Measurement (serial) ---------------------------------------------------
FAILED=0
run_bench() {  # round label key command...
  local round=$1 label=$2 key=$3 out rc
  shift 3
  out=$("$@" 2>&1)
  rc=$?
  printf '%s\t%s\t%s\t%s\n' "$round" "$label" "$key" "$(printf '%s' "$out" | tr '\n' ';')" >> "$RAW"
  if (( rc != 0 )); then
    local is_ref=0
    for rlbl in "${REFERENCE_LABELS[@]:-}"; do
      [[ -n $rlbl && $rlbl == "$label" ]] && is_ref=1
    done
    if (( is_ref )); then
      echo "compare-commits: WARN: reference version $label round $round $key exited with $rc (non-gating)" >&2
    else
      echo "compare-commits: ERROR: round $round $label $key exited with $rc" >&2
      FAILED=1
    fi
  fi
}

# Iteration counts for collect_idle_benchmark, calibrated on the baseline.
IDLE_ITERS=()
for n in 0 1 16; do
  cal_out=$("${PIN[@]}" "$BIN_ROOT/$BASE_LABEL/collect_idle_benchmark" 20000 "$n" 2>&1)
  cal_rc=$?
  if (( cal_rc != 0 )); then
    echo "compare-commits: ERROR: collect_idle calibration failed for n=$n (rc=$cal_rc)" >&2
    exit "$EXIT_ERROR"
  fi
  out=$(printf '%s\n' "$cal_out" | tail -n 1)
  ns=${out##*,}
  case $ns in
    '' | *[!0-9.]*)
      echo "compare-commits: ERROR: bad collect_idle calibration output for n=$n: $out" >&2
      exit "$EXIT_ERROR"
      ;;
  esac
  iters=$(python3 -c "import sys; ns=max(float(sys.argv[1]),1.0); print(int(min(max(6e7/ns,1000),5e7)))" "$ns")
  IDLE_ITERS+=("$iters")
done

latency_args() {  # mode
  local mode=$1
  local args=(20000 64 "$mode" -1 -1)
  if (( CPU_COUNT > 1 )); then args=(20000 64 "$mode" "$CPU" "$SUB_CPU"); fi
  if [[ -n ${LATENCY_INTERVAL_US:-} ]]; then args+=("$LATENCY_INTERVAL_US"); fi
  printf '%s\n' "${args[@]}"
}

measure_version() {  # round label
  local round=$1 label=$2 bin=$BIN_ROOT/$label
  run_bench "$round" "$label" empty_take "${PIN[@]}" "$bin/empty_take_benchmark" 2000000
  run_bench "$round" "$label" control_path "${PIN[@]}" "$bin/control_path_benchmark"
  run_bench "$round" "$label" throughput:1p_1s_64B "${PIN_ALL[@]}"     "$bin/throughput_benchmark" 1 1000000 64
  run_bench "$round" "$label" throughput:4p_4s_64B "${PIN_ALL[@]}"     "$bin/throughput_benchmark" 4 1000000 64
  run_bench "$round" "$label" throughput:1p_1s_4000B "${PIN_ALL[@]}"     "$bin/throughput_benchmark" 1 1000000 4000
  run_bench "$round" "$label" throughput:4p_4s_4000B "${PIN_ALL[@]}"     "$bin/throughput_benchmark" 4 1000000 4000
  run_bench "$round" "$label" throughput:2p_2s_64B_batch2 "${PIN_ALL[@]}"     "$bin/throughput_benchmark" 2 1000000 64 --publishers 2 --batch 2
  mapfile -t args < <(latency_args futex)
  run_bench "$round" "$label" latency:futex "$bin/latency_benchmark" "${args[@]}"
  mapfile -t args < <(latency_args spin)
  run_bench "$round" "$label" latency:spin "$bin/latency_benchmark" "${args[@]}"
  local i=0
  for n in 0 1 16; do
    run_bench "$round" "$label" "collect_idle:$n" "${PIN[@]}"       "$bin/collect_idle_benchmark" "${IDLE_ITERS[$i]}" "$n"
    i=$((i + 1))
  done
}

echo "compare-commits: measuring $ROUNDS rounds (mode=$MODE) on CPU $CPU (latency: $CPU / $SUB_CPU),"   "collect_idle iterations: ${IDLE_ITERS[*]}"
count=${#LABELS[@]}
for ((round = 1; round <= ROUNDS; ++round)); do
  for ((k = 0; k < count; ++k)); do
    idx=$(((round - 1 + k) % count))
    measure_version "$round" "${LABELS[$idx]}"
  done
  echo "compare-commits: round $round/$ROUNDS done"
done

# Record FAILED status into provenance.json before analysis
if (( FAILED )); then
  python3 - "$PROVENANCE_JSON" <<'PY'
import json, sys
with open(sys.argv[1], "r", encoding="utf-8") as fh:
    doc = json.load(fh)
doc["failed"] = 1
with open(sys.argv[1], "w", encoding="utf-8") as fh:
    json.dump(doc, fh, indent=2)
    fh.write("\n")
PY
fi

run_analysis "$RAW" "$OUT" "$PROVENANCE_JSON"
status=$?
echo "compare-commits: wrote $OUT/provenance.json, $OUT/raw.csv, $OUT/summary.txt, $OUT/summary.csv, $OUT/verdict.json (exit=$status)"
exit "$status"
