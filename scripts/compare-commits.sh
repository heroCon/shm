#!/usr/bin/env bash
# compare-commits.sh: performance comparison of shm_pubsub versions on one
# machine under Gate v3. Builds every version into a fresh directory, runs the
# same benchmarks round by round in a balanced randomized order, records the
# full provenance, and lets scripts/perf_verdict.py decide.
#
# Usage:
#   scripts/compare-commits.sh [OPTIONS] REPO OUT_DIR BASELINE CANDIDATE [CANDIDATE...]
#   scripts/compare-commits.sh --extend-dir DIR --target-rounds N [REPO [BASELINE CANDIDATE...]]
#   scripts/compare-commits.sh --analyze-only [--diagnostic] [--overwrite-verdict] OUT_DIR
#
# Options:
#   --formal             Formal acceptance mode (default). Accepts only a
#                        baseline and candidates given as commits, from a clean
#                        checkout, with the locked configuration below.
#   --diagnostic         Non-acceptance mode. Allows directory paths, dirty
#                        trees, references, metric subsets and custom settings;
#                        output is permanently labelled NON-ACCEPTANCE /
#                        DIAGNOSTIC.
#   --reference REV      Also measure a historical version; it never affects
#                        the verdict. Repeatable. Diagnostic mode only.
#   --only-metrics A,B   Measure and judge only these metrics. Diagnostic only.
#   --order-seed N       Same as ORDER_SEED=N.
#   --extend-dir DIR     Pre-registered escalation: add rounds to a finished run
#                        with the same binaries, then judge all rounds together.
#   --target-rounds N    Total rounds after --extend-dir (formal: 60 or 90).
#   --analyze-only       Only evaluate OUT_DIR/raw_runs.txt.
#   --overwrite-verdict  Allow replacing OUT_DIR/verdict.json (diagnostic runs
#                        and --analyze-only).
#   -h, --help           Show this help and exit 0.
#
# Exit codes (priority: ERROR > INVALID > FAIL > INCONCLUSIVE > PASS):
#   0  PASS          Every gated candidate metric is within its limit.
#   1  FAIL          A gated candidate metric regressed beyond its limit.
#   2  INVALID       A/A deviation too large, or incomplete / unusable data.
#   3  ERROR         Usage, git, build, benchmark or parse error.
#   4  INCONCLUSIVE  A confidence interval straddles a limit; add rounds.
#
# Environment:
#   CXX, CXXFLAGS        Compiler (g++) and flags
#                        (-O3 -DNDEBUG -std=c++11 -pthread -lrt)
#   JOBS                 Parallel compile jobs (default: nproc)
#   ROUNDS               Measured rounds (default: 30; formal: at least 30)
#   WARMUP_ROUNDS        Discarded rounds first (default: 1; formal: at least 1)
#   ORDER_SEED           Seed of the version order (default: 20261230)
#   BOOTSTRAP_RESAMPLES  Default 10000; formal: at least 10000
#   BOOTSTRAP_SEED       Default 20261230
#   CPU, SUB_CPU         CPUs of the single-threaded and latency benchmarks
#   ALL_CPUS             CPU list of the multi-threaded benchmarks (default: all
#                        allowed). scripts/perf-env-check.sh recommends values.
#   LATENCY_INTERVAL_US  Send interval of latency_benchmark (default: 100)
#   KEEP_WORKTREES=1     Keep temporary git worktrees
#   AA_IDEAL_PCT (2), AA_INVALID_PCT (5), AA_IDLE_NS (10), REGRESS_PCT (5),
#   IDLE_REGRESS_NS (25) Thresholds; may only be set in diagnostic mode.
#
# The policy is documented in docs/benchmark.md. Works on x86_64 and aarch64
# Linux. Needs bash, coreutils, git and python3; uses taskset when installed.
set -uo pipefail

EXIT_ERROR=3
SELF_DIR=$(cd "$(dirname "$0")/.." && pwd)
HARNESS_FILES=(scripts/compare-commits.sh scripts/perf_verdict.py scripts/perf-env-check.sh
  benchmarks/collect_idle_benchmark.cpp)
BENCH_NAMES=(empty_take control_path throughput latency)  # built from each version's sources
THRESHOLD_VARS=(AA_IDEAL_PCT AA_INVALID_PCT AA_IDLE_NS REGRESS_PCT IDLE_REGRESS_NS)

usage() {
  sed -n '2,/^set -uo/p' "$0" | sed -e '$d' -e 's/^# \{0,1\}//'
}
warn() { echo "compare-commits: WARN: $*" >&2; }
die() {
  echo "compare-commits: ERROR: $*" >&2
  exit "$EXIT_ERROR"
}
# Python with perf_verdict importable; the program comes from stdin.
py() { PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$SELF_DIR/scripts" python3 - "$@"; }

# --- Options ----------------------------------------------------------------
MODE=formal
MODE_GIVEN=""
ANALYZE_ONLY=0
OVERWRITE=0
EXTEND_DIR=""
TARGET_ROUNDS=""
ONLY_METRICS=""
REF_ARGS=()
POS_ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --reference | --only-metrics | --order-seed | --extend-dir | --target-rounds)
      [[ $# -ge 2 && -n $2 ]] || die "$1 requires an argument"
      case "$1" in
        --reference) REF_ARGS+=("$2") ;;
        --only-metrics) ONLY_METRICS=${ONLY_METRICS:+$ONLY_METRICS,}$2 ;;
        --order-seed) ORDER_SEED=$2 ;;
        --extend-dir) EXTEND_DIR=$2 ;;
        --target-rounds) TARGET_ROUNDS=$2 ;;
      esac
      shift 2
      ;;
    --formal | --diagnostic)
      [[ -z $MODE_GIVEN || $MODE_GIVEN == "${1#--}" ]] || die "--formal and --diagnostic exclude each other"
      MODE=${1#--}
      MODE_GIVEN=$MODE
      shift
      ;;
    --analyze-only) ANALYZE_ONLY=1; shift ;;
    --overwrite-verdict) OVERWRITE=1; shift ;;
    -h | --help) usage; exit 0 ;;
    --) shift; POS_ARGS+=("$@"); break ;;
    -*) die "unknown option: $1" ;;
    *) POS_ARGS+=("$1"); shift ;;
  esac
done

for tool in python3 git; do
  command -v "$tool" >/dev/null 2>&1 || die "$tool is required"
done

run_analysis() {  # perf_verdict options...
  python3 "$SELF_DIR/scripts/perf_verdict.py" "$OUT" "$@"
  local rc=$?
  # Exit code 1 is also what a crashed interpreter returns: a verdict only
  # counts if verdict.json was written.
  case "$rc" in
    0 | 1 | 2 | 4) [[ -f $OUT/verdict.json ]] && return "$rc" ;;
  esac
  return "$EXIT_ERROR"
}

if (( ANALYZE_ONLY )); then
  [[ ${#POS_ARGS[@]} -eq 1 ]] || die "--analyze-only requires exactly one OUT_DIR"
  OUT=$(cd "${POS_ARGS[0]}" 2>/dev/null && pwd) || die "OUT_DIR ${POS_ARGS[0]} does not exist"
  analysis_args=()
  [[ $MODE_GIVEN == diagnostic ]] && analysis_args+=(--diagnostic)
  (( OVERWRITE )) && analysis_args+=(--overwrite-verdict)
  run_analysis ${analysis_args[@]+"${analysis_args[@]}"}
  exit $?
fi

# --- Shared steps -----------------------------------------------------------
require_uint() {  # name minimum
  local value=${!1}
  [[ $value =~ ^(0|[1-9][0-9]{0,8})$ ]] && (( value >= $2 )) ||
    die "$1 must be an integer >= $2 (got '$value')"
}

require_clean_checkouts() {
  [[ $MODE == formal ]] || return 0
  (( ! REPO_DIRTY )) ||
    die "formal acceptance rejects a dirty working tree in $REPO; commit your changes, or use --diagnostic"
  git -C "$SELF_DIR" rev-parse --git-dir >/dev/null 2>&1 ||
    die "formal acceptance requires compare-commits.sh to run from a git checkout"
  [[ -z $(git -C "$SELF_DIR" status --porcelain -- "${HARNESS_FILES[@]}" 2>&1) ]] ||
    die "formal acceptance rejects uncommitted changes to the harness (${HARNESS_FILES[*]})"
}

open_repo() {  # path
  [[ -d $1 ]] || die "REPO $1 is not a directory"
  REPO=$(cd "$1" && pwd)
  git -C "$REPO" rev-parse --git-dir >/dev/null 2>&1 || die "$REPO is not a git repository"
  REPO_DIRTY=0
  [[ -z $(git -C "$REPO" status --porcelain --untracked-files=no 2>&1) ]] || REPO_DIRTY=1
  require_clean_checkouts
}

SCRATCH=$(mktemp -d "${TMPDIR:-/tmp}/compare-commits.XXXXXX") || exit "$EXIT_ERROR"
WORKTREE_ROOT=$SCRATCH/worktrees
mkdir -p "$WORKTREE_ROOT" || exit "$EXIT_ERROR"
cleanup() {
  if [[ ${KEEP_WORKTREES:-0} != 1 ]]; then
    for dir in "$WORKTREE_ROOT"/*; do
      [[ -d $dir ]] && git -C "$REPO" worktree remove --force "$dir" >/dev/null 2>&1
    done
    rm -rf "$SCRATCH"
    [[ -z ${REPO:-} ]] || git -C "$REPO" worktree prune >/dev/null 2>&1
  fi
}
trap cleanup EXIT

# Snapshot of the machine plus the resolved and validated CPU selection.
capture_environment() {
  ENV_JSON=$SCRATCH/environment.json
  CPU=${CPU:-} SUB_CPU=${SUB_CPU:-} ALL_CPUS=${ALL_CPUS:-} \
    "$SELF_DIR/scripts/perf-env-check.sh" --json > "$ENV_JSON" || die "environment check failed"
  local requested_all=${ALL_CPUS:-}
  { read -r CPU; read -r SUB_CPU; read -r ALL_CPUS; read -r ALLOWED_COUNT; } < <(py "$ENV_JSON" <<'PY'
import json, sys
env = json.load(open(sys.argv[1], encoding="utf-8"))
sel = env["selected"]
print(sel["cpu"], sel["sub_cpu"], sel["all_cpus"], env["cpus_allowed_count"], sep="\n")
for warning in env["warnings"]:
    sys.stderr.write("compare-commits: WARN: environment: %s\n" % warning)
PY
  )
  [[ -n ${CPU:-} && -n ${SUB_CPU:-} && -n ${ALL_CPUS:-} && -n ${ALLOWED_COUNT:-} ]] ||
    die "failed to parse environment check output"
  PIN=()
  PIN_ALL=()
  if command -v taskset >/dev/null 2>&1; then
    PIN=(taskset -c "$CPU")
    PIN_ALL=(taskset -c "$ALL_CPUS")
  elif [[ -n $requested_all ]]; then
    die "ALL_CPUS needs taskset, which is not installed"
  else
    warn "taskset is not installed; only latency_benchmark is pinned"
  fi
}

run_bench() {  # round label key command...
  local round=$1 label=$2 key=$3 out rc
  shift 3
  [[ " $BENCH_KEYS " == *" $key "* ]] || return 0
  out=$("$@" 2>&1)
  rc=$?
  printf '%s\t%s\t%s\t%s\n' "$round" "$label" "$key" "${out//$'\n'/;}" >> "$RAW_SINK"
  if (( rc != 0 )); then
    if [[ " ${REFERENCE_LABELS[*]:-} " == *" $label "* ]]; then
      warn "reference $label round $round $key exited with $rc (non-gating)"
    else
      echo "compare-commits: ERROR: round $round $label $key exited with $rc" >&2
      FAILED=1
    fi
  fi
}

throughput() {  # round label name args...
  local round=$1 label=$2 name=$3
  shift 3
  run_bench "$round" "$label" "throughput:$name" ${PIN_ALL[@]+"${PIN_ALL[@]}"} \
    "$BIN_ROOT/$label/throughput_benchmark" "$@"
}

measure_version() {  # round label
  local round=$1 label=$2 bin=$BIN_ROOT/$2 mode i
  local latency_cpus=(-1 -1)
  (( ALLOWED_COUNT > 1 )) && latency_cpus=("$CPU" "$SUB_CPU")
  run_bench "$round" "$label" empty_take ${PIN[@]+"${PIN[@]}"} "$bin/empty_take_benchmark" 2000000
  run_bench "$round" "$label" control_path ${PIN[@]+"${PIN[@]}"} "$bin/control_path_benchmark"
  throughput "$round" "$label" 1p_1s_64B 1 1000000 64
  throughput "$round" "$label" 1p_4s_64B 4 1000000 64
  throughput "$round" "$label" 4p_4s_64B 4 1000000 64 --publishers 4
  throughput "$round" "$label" 1p_1s_4000B 1 1000000 4000
  throughput "$round" "$label" 1p_4s_4000B 4 1000000 4000
  throughput "$round" "$label" 4p_4s_4000B 4 1000000 4000 --publishers 4
  throughput "$round" "$label" 2p_2s_64B_batch2 2 1000000 64 --publishers 2 --batch 2
  for mode in futex spin; do
    run_bench "$round" "$label" "latency:$mode" \
      "$bin/latency_benchmark" 20000 64 "$mode" "${latency_cpus[@]}" "$LATENCY_INTERVAL_US"
  done
  for i in 0 1 2; do
    run_bench "$round" "$label" "collect_idle:${IDLE_SUBSCRIBERS[$i]}" ${PIN[@]+"${PIN[@]}"} \
      "$bin/collect_idle_benchmark" "${IDLE_ITERS[$i]}" "${IDLE_SUBSCRIBERS[$i]}"
  done
}
IDLE_SUBSCRIBERS=(0 1 16)

# Warm-up, then rounds first..last in the order of SCHEDULE (index 0 = round 1).
measure_rounds() {  # first last raw_file
  local first=$1 last=$2 raw=$3 round label
  local order=()
  FAILED=0
  RAW_SINK=/dev/null
  for ((round = 1; round <= WARMUP_ROUNDS; ++round)); do
    for label in "${LABELS[@]}"; do measure_version "warm-up" "$label"; done
    echo "compare-commits: warm-up $round/$WARMUP_ROUNDS done (discarded)"
  done
  RAW_SINK=$raw
  for ((round = first; round <= last; ++round)); do
    read -r -a order <<< "${SCHEDULE[$((round - 1))]}"
    for label in "${order[@]}"; do measure_version "$round" "$label"; done
    echo "compare-commits: round $round/$last done (${order[*]})"
  done
}

finish() {
  run_analysis "$@"
  local status=$?
  echo "compare-commits: results in $OUT (exit=$status)"
  exit "$status"
}

# --- Escalation: add rounds to a finished run -------------------------------
extend_run() {
  local recorded
  [[ -n $TARGET_ROUNDS ]] || die "--extend-dir requires --target-rounds"
  require_uint TARGET_ROUNDS 1
  [[ -z $ONLY_METRICS && ${#REF_ARGS[@]} -eq 0 ]] ||
    die "--extend-dir keeps the recorded versions and metrics; drop --reference / --only-metrics"
  OUT=$(cd "$EXTEND_DIR" 2>/dev/null && pwd) || die "--extend-dir $EXTEND_DIR does not exist"

  # Validates DIR and prints its recorded settings as shell assignments.
  recorded=$(py "$OUT" "$TARGET_ROUNDS" "$MODE_GIVEN" "$SELF_DIR" "${HARNESS_FILES[@]}" <<'PY'
import hashlib, os, shlex, sys
import perf_verdict as pv

out, target, mode_given, self_dir = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
harness = sys.argv[5:]


def die(message):
    sys.exit("compare-commits: ERROR: --extend-dir: " + message)


def sha256(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def main():
    meta = pv.load_provenance(os.path.join(out, "provenance.json"))
    if meta.get("gate_version") != pv.GATE_VERSION:
        die("the data was not collected under gate v%d" % pv.GATE_VERSION)
    mode, current = meta["mode"], meta["rounds"]
    if mode_given and mode_given != mode:
        die("the run is %s; its mode cannot be changed" % mode)
    if target <= current:
        die("target rounds (%d) must exceed the recorded rounds (%d)" % (target, current))
    if mode == "formal" and target not in pv.FORMAL_ESCALATION_ROUNDS:
        die("formal target rounds must be one of %s" % (pv.FORMAL_ESCALATION_ROUNDS,))
    if meta.get("failed"):
        die("a benchmark failed in the recorded rounds; more rounds cannot repair that")

    # Settings must stay what they were; ones merely repeated are fine.
    recorded = {"ROUNDS": target, "WARMUP_ROUNDS": meta["warmup_rounds"],
                "ORDER_SEED": meta["order_seed"], "LATENCY_INTERVAL_US": meta["latency_interval_us"],
                "BOOTSTRAP_RESAMPLES": meta["bootstrap_resamples"], "BOOTSTRAP_SEED": meta["bootstrap_seed"]}
    recorded.update({k.upper(): v for k, v in meta["policy"].items()})
    for name, value in recorded.items():
        given = os.environ.get(name)
        if given and float(given) != float(value):
            die("%s=%s differs from the recorded value %s" % (name, given, value))

    with open(os.path.join(out, "raw_runs.txt"), encoding="utf-8") as fh:
        last = max((int(line.split("\t", 1)[0]) for line in fh if line.strip()), default=0)
    if last != current:
        die("raw_runs.txt ends at round %d, provenance.json says %d" % (last, current))

    labels = meta["labels"]
    if pv.build_round_schedule(labels, current, meta["order_seed"]) != meta["round_schedule"]:
        die("round_schedule does not follow from order_seed")
    bin_root = os.path.join(meta["build_dir"], "bin")
    for label in labels:
        for name in pv.BINARIES:
            path = os.path.join(bin_root, label, name)
            if not os.path.isfile(path):
                die("missing binary %s" % path)
            if sha256(path) != meta["binary_sha256"][label][name]:
                die("%s does not match its recorded SHA-256" % path)
    changed = [f for f in harness if sha256(os.path.join(self_dir, f)) != meta["harness_sha256"].get(f)]
    if changed:
        message = "the harness changed since the first rounds: %s" % ", ".join(changed)
        if mode == "formal":
            die(message)
        sys.stderr.write("compare-commits: WARN: %s\n" % message)

    def assign(name, value):
        print("%s=%s" % (name, shlex.quote(str(value))))

    def assign_array(name, values):
        print("%s=(%s)" % (name, " ".join(shlex.quote(str(v)) for v in values)))

    assign("MODE", mode)
    assign("CURRENT_ROUNDS", current)
    assign("RECORDED_REPO", meta["repo"])
    assign("BIN_ROOT", bin_root)
    assign("WARMUP_ROUNDS", meta["warmup_rounds"])
    assign("LATENCY_INTERVAL_US", meta["latency_interval_us"])
    assign("BENCH_KEYS", " ".join(dict.fromkeys(m.bench_key for m in pv.select_metrics(meta["only_metrics"]))))
    for name in ("CPU", "SUB_CPU", "ALL_CPUS"):
        assign("RECORDED_" + name, meta[name.lower()])
    assign_array("LABELS", labels)
    assign_array("SHAS", [meta["version_shas"][x] or "" for x in labels])
    assign_array("REFERENCE_LABELS", meta["reference_labels"])
    assign_array("COMPARED_SHAS", [meta["version_shas"][x] or ""
                                   for x in [meta["base_label"]] + meta["candidate_labels"]])
    assign_array("IDLE_ITERS", meta["idle_iterations"])
    assign_array("SCHEDULE", [" ".join(r) for r in pv.build_round_schedule(labels, target, meta["order_seed"])])
    return 0


sys.exit(pv.guarded(main, "compare-commits: --extend-dir"))
PY
  ) || exit "$EXIT_ERROR"
  eval "$recorded"

  open_repo "${POS_ARGS[0]:-$RECORDED_REPO}"
  local sha i
  for sha in "${SHAS[@]}"; do
    [[ -z $sha ]] || git -C "$REPO" cat-file -e "$sha^{commit}" 2>/dev/null ||
      die "recorded commit $sha does not exist in $REPO"
  done
  if (( ${#POS_ARGS[@]} > 1 )); then
    (( ${#POS_ARGS[@]} == ${#COMPARED_SHAS[@]} + 1 )) || die "the given versions are not the recorded ones"
    for i in "${!COMPARED_SHAS[@]}"; do
      sha=$(git -C "$REPO" rev-parse --verify --quiet "${POS_ARGS[$((i + 1))]}^{commit}")
      [[ -n $sha && $sha == "${COMPARED_SHAS[$i]}" ]] ||
        die "${POS_ARGS[$((i + 1))]} is not the recorded commit ${COMPARED_SHAS[$i]:-(directory)}"
    done
  fi

  CPU=${CPU:-$RECORDED_CPU} SUB_CPU=${SUB_CPU:-$RECORDED_SUB_CPU} ALL_CPUS=${ALL_CPUS:-$RECORDED_ALL_CPUS}
  capture_environment
  [[ "$CPU/$SUB_CPU/$ALL_CPUS" == "$RECORDED_CPU/$RECORDED_SUB_CPU/$RECORDED_ALL_CPUS" ]] ||
    die "CPU, SUB_CPU and ALL_CPUS must stay $RECORDED_CPU, $RECORDED_SUB_CPU and $RECORDED_ALL_CPUS"
  py "$OUT/provenance.json" "$ENV_JSON" "$OUT" <<'PY' || exit "$EXIT_ERROR"
import json, os, sys
meta, now = (json.load(open(p, encoding="utf-8")) for p in sys.argv[1:3])
then = meta["environment"]
diff = ["%s: %s -> %s" % (k, then.get(k), now.get(k))
        for k in ("hostname", "arch", "kernel", "cpu_model") if then.get(k) != now.get(k)]
if diff:
    text = "not the machine the first rounds ran on (%s)" % "; ".join(diff)
    if meta["mode"] == "formal":
        sys.exit("compare-commits: ERROR: --extend-dir: " + text)
    sys.stderr.write("compare-commits: WARN: %s\n" % text)
try:
    before = json.load(open(os.path.join(sys.argv[3], "verdict.json"), encoding="utf-8"))["verdict"]
except (OSError, ValueError, KeyError):
    before = None
if before != "INCONCLUSIVE":
    if meta["mode"] == "formal":
        sys.exit("compare-commits: ERROR: --extend-dir: formal escalation is only allowed when the current verdict is INCONCLUSIVE (got %s)" % before)
    sys.stderr.write("compare-commits: WARN: escalation is meant for INCONCLUSIVE runs; the verdict so far is "
                     "%s (this is recorded)\n" % before)
PY

  # New rounds are staged, so an interrupted extension leaves DIR as it was.
  local stage=$SCRATCH/raw_runs.extension
  : > "$stage"
  echo "compare-commits: extending $OUT from $CURRENT_ROUNDS to $TARGET_ROUNDS rounds (mode=$MODE)"
  measure_rounds $((CURRENT_ROUNDS + 1)) "$TARGET_ROUNDS" "$stage"

  py "$OUT" "$stage" "$TARGET_ROUNDS" "$FAILED" "$ENV_JSON" <<'PY' || die "could not record the extension"
import datetime, json, os, shutil, sys
import perf_verdict as pv

out, stage, target, failed, env_path = sys.argv[1:6]
path = os.path.join(out, "provenance.json")
meta = pv.load_provenance(path)
before = meta["rounds"]
verdict_path = os.path.join(out, "verdict.json")
previous = backup = None
if os.path.exists(verdict_path):
    with open(verdict_path, encoding="utf-8") as fh:
        previous = json.load(fh).get("verdict")
    backup = "verdict_round%d.json" % before
    os.replace(verdict_path, os.path.join(out, backup))
if os.path.exists(os.path.join(out, "summary.txt")):
    shutil.copyfile(os.path.join(out, "summary.txt"), os.path.join(out, "summary_round%d.txt" % before))
with open(env_path, encoding="utf-8") as fh:
    environment = json.load(fh)
meta["rounds"] = int(target)
meta["failed"] = int(failed)
meta["round_schedule"] = pv.build_round_schedule(meta["labels"], int(target), meta["order_seed"])
meta.setdefault("escalations", []).append({
    "from_rounds": before, "to_rounds": int(target), "previous_verdict": previous, "verdict_backup": backup,
    "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "environment": environment,
})
with open(stage, encoding="utf-8") as src, open(os.path.join(out, "raw_runs.txt"), "a", encoding="utf-8") as dst:
    shutil.copyfileobj(src, dst)
with open(path + ".tmp", "w", encoding="utf-8") as fh:
    json.dump(meta, fh, indent=2)
    fh.write("\n")
os.replace(path + ".tmp", path)
PY
  finish
}

if [[ $MODE == formal ]]; then
  for name in "${THRESHOLD_VARS[@]}"; do
    [[ -z ${!name:-} ]] || die "$name cannot be set in formal mode; thresholds are locked (use --diagnostic)"
  done
fi
[[ -z ${AA_MAX:-} ]] || die "AA_MAX was replaced by AA_IDEAL_PCT and AA_INVALID_PCT in Gate v3"
[[ -n $EXTEND_DIR ]] && extend_run
[[ -z $TARGET_ROUNDS ]] || die "--target-rounds requires --extend-dir"

# --- Fresh run: configuration -----------------------------------------------
if [[ ${#POS_ARGS[@]} -lt 4 ]]; then
  usage >&2
  exit "$EXIT_ERROR"
fi
CXX=${CXX:-g++}
CXXFLAGS=${CXXFLAGS:--O3 -DNDEBUG -std=c++11 -pthread -lrt}
JOBS=${JOBS:-$(nproc 2>/dev/null || echo 2)}
ROUNDS=${ROUNDS:-30}
WARMUP_ROUNDS=${WARMUP_ROUNDS:-1}
ORDER_SEED=${ORDER_SEED:-20261230}
BOOTSTRAP_RESAMPLES=${BOOTSTRAP_RESAMPLES:-10000}
BOOTSTRAP_SEED=${BOOTSTRAP_SEED:-20261230}
LATENCY_INTERVAL_US=${LATENCY_INTERVAL_US:-100}
require_uint JOBS 1
require_uint ROUNDS 1
require_uint WARMUP_ROUNDS 0
require_uint ORDER_SEED 0
require_uint BOOTSTRAP_RESAMPLES 1
require_uint BOOTSTRAP_SEED 0
require_uint LATENCY_INTERVAL_US 0
if [[ $MODE == formal ]]; then
  (( ${#REF_ARGS[@]} == 0 )) || die "--reference is not allowed in formal mode; use --diagnostic for historical references"
  [[ -z $ONLY_METRICS ]] || die "--only-metrics is not allowed in formal mode (use --diagnostic)"
  (( OVERWRITE == 0 )) || die "--overwrite-verdict is not allowed for a formal run; use a new OUT_DIR"
  (( ROUNDS >= 30 )) || die "formal mode requires ROUNDS >= 30 (got $ROUNDS)"
  (( WARMUP_ROUNDS >= 1 )) || die "formal mode requires WARMUP_ROUNDS >= 1 (got $WARMUP_ROUNDS)"
  (( BOOTSTRAP_RESAMPLES >= 10000 )) || die "formal mode requires BOOTSTRAP_RESAMPLES >= 10000 (got $BOOTSTRAP_RESAMPLES)"
fi
# Validates thresholds and metric names before anything is built.
BENCH_KEYS=$(AA_IDEAL_PCT=${AA_IDEAL_PCT:-} AA_INVALID_PCT=${AA_INVALID_PCT:-} AA_IDLE_NS=${AA_IDLE_NS:-} \
  REGRESS_PCT=${REGRESS_PCT:-} IDLE_REGRESS_NS=${IDLE_REGRESS_NS:-} py "$ONLY_METRICS" "$SCRATCH/policy.json" <<'PY'
import json, os, sys
import perf_verdict as pv


def main():
    given = {f: os.environ[f.upper()] for f in pv.Policy._fields if os.environ.get(f.upper())}
    policy = pv.Policy.from_meta({"policy": given})
    names = [n.strip() for n in sys.argv[1].split(",") if n.strip()]
    metrics = pv.select_metrics(names)
    if not any(m.gated for m in metrics):
        raise pv.GateError("--only-metrics needs at least one gated metric")
    with open(sys.argv[2], "w", encoding="utf-8") as fh:
        json.dump({"policy": policy._asdict(), "only_metrics": names or None}, fh)
    print(" ".join(dict.fromkeys(m.bench_key for m in metrics)))
    return 0


sys.exit(pv.guarded(main, "compare-commits"))
PY
) || exit "$EXIT_ERROR"

open_repo "${POS_ARGS[0]}"
OUT=$(mkdir -p "${POS_ARGS[1]}" && cd "${POS_ARGS[1]}" && pwd) || exit "$EXIT_ERROR"
VERSION_ARGS=("${POS_ARGS[@]:2}")
if [[ -e $OUT/verdict.json ]]; then
  (( OVERWRITE )) || die "$OUT/verdict.json already exists; use a new OUT_DIR, or --extend-dir to add rounds"
  rm -f "$OUT/verdict.json"
fi
command -v "$CXX" >/dev/null 2>&1 || die "compiler $CXX not found"
CXX_VERSION=$("$CXX" --version 2>&1 | head -n 1)
capture_environment

# --- Versions ---------------------------------------------------------------
LABELS=()
SRCS=()
SHAS=()
ROLES=()
REFERENCE_LABELS=()

add_worktree() {  # sha name; sets WORKTREE
  local n=2
  WORKTREE=$WORKTREE_ROOT/$2
  while [[ -e $WORKTREE ]]; do
    WORKTREE=$WORKTREE_ROOT/$2-$n
    n=$((n + 1))
  done
  git -C "$REPO" worktree add --detach "$WORKTREE" "$1" >/dev/null 2>&1 || die "cannot create a worktree for $1"
}

register_version() {  # revision-or-directory role
  local arg=$1 role=$2 src sha label base n=2
  if [[ -d $arg ]]; then
    [[ $MODE == diagnostic ]] ||
      die "formal acceptance rejects directory path '$arg'; pass a git commit SHA (or use --diagnostic)"
    src=$(cd "$arg" && pwd)
    [[ -f $src/include/shm_pubsub/shm_pubsub.hpp ]] || die "$src has no include/shm_pubsub/shm_pubsub.hpp"
    label=tree-$(basename "$src")
    label=${label//[^A-Za-z0-9._-]/_}  # labels are words in raw_runs.txt and the schedule
    sha=""
  else
    sha=$(git -C "$REPO" rev-parse --verify --quiet "${arg}^{commit}") || die "$arg is not a commit in $REPO"
    label=$(git -C "$REPO" rev-parse --short=7 "$sha")
    add_worktree "$sha" "$label"
    src=$WORKTREE
  fi
  base=$label
  while [[ " ${LABELS[*]:-} " == *" $label "* ]]; do
    label=$base-$n
    n=$((n + 1))
  done
  LABELS+=("$label")
  SRCS+=("$src")
  SHAS+=("$sha")
  ROLES+=("$role")
  [[ $role != reference ]] || REFERENCE_LABELS+=("$label")
}

register_version "${VERSION_ARGS[0]}" baseline
for arg in "${VERSION_ARGS[@]:1}"; do register_version "$arg" candidate; done
for arg in ${REF_ARGS[@]+"${REF_ARGS[@]}"}; do register_version "$arg" reference; done

# A/A control: the baseline again, from its own worktree and its own build.
BASE_LABEL=${LABELS[0]}
if [[ -n ${SHAS[0]} ]]; then
  add_worktree "${SHAS[0]}" "$BASE_LABEL-AA"
else
  WORKTREE=${SRCS[0]}
fi
LABELS+=("$BASE_LABEL-AA")
SRCS+=("$WORKTREE")
SHAS+=("${SHAS[0]}")
ROLES+=(aa)

# --- Build into a fresh directory (never reuse old binaries) ----------------
BUILD_DIR=$(mktemp -d "$OUT/build.XXXXXX") || exit "$EXIT_ERROR"
BIN_ROOT=$BUILD_DIR/bin
compile_one() {  # source include_dir binary
  "$CXX" $CXXFLAGS -I"$2" -o "$3" "$1"
}
export -f compile_one
export CXX CXXFLAGS

echo "compare-commits: building ${#LABELS[@]} versions into $BIN_ROOT with $CXX $CXXFLAGS"
jobs=()
for i in "${!LABELS[@]}"; do
  src=${SRCS[$i]}
  bin=$BIN_ROOT/${LABELS[$i]}
  mkdir -p "$bin" || exit "$EXIT_ERROR"
  for name in "${BENCH_NAMES[@]}"; do
    [[ -f $src/benchmarks/${name}_benchmark.cpp ]] || die "${LABELS[$i]} has no benchmarks/${name}_benchmark.cpp"
    jobs+=("$src/benchmarks/${name}_benchmark.cpp" "$src/include" "$bin/${name}_benchmark")
  done
  jobs+=("$SELF_DIR/benchmarks/collect_idle_benchmark.cpp" "$src/include" "$bin/collect_idle_benchmark")
done
printf '%s\0' "${jobs[@]}" | xargs -0 -P "$JOBS" -n 3 bash -c 'compile_one "$0" "$1" "$2"' ||
  die "compilation failed"

# Iteration counts of collect_idle_benchmark: about 60 ms on the baseline.
IDLE_ITERS=()
for n in "${IDLE_SUBSCRIBERS[@]}"; do
  out=$(${PIN[@]+"${PIN[@]}"} "$BIN_ROOT/$BASE_LABEL/collect_idle_benchmark" 20000 "$n" 2>&1) ||
    die "collect_idle calibration failed for $n subscribers: $out"
  ns=${out##*,}
  [[ $ns =~ ^[0-9]+(\.[0-9]+)?$ ]] || die "bad collect_idle calibration output for $n subscribers: $out"
  IDLE_ITERS+=("$(python3 -c 'import sys; print(int(min(max(6e7 / max(float(sys.argv[1]), 1.0), 1000), 5e7)))' "$ns")")
done

# --- provenance.json --------------------------------------------------------
join_words() { local IFS=' '; echo "$*"; }
py "$OUT/provenance.json" "$SCRATCH/policy.json" "$ENV_JSON" "$SELF_DIR" \
  mode="$MODE" repo="$REPO" repo_dirty="$REPO_DIRTY" build_dir="$BUILD_DIR" \
  labels="$(join_words "${LABELS[@]}")" roles="$(join_words "${ROLES[@]}")" \
  shas="$(join_words "${SHAS[@]/#/x}")" harness="$(join_words "${HARNESS_FILES[@]}")" \
  rounds="$ROUNDS" warmup_rounds="$WARMUP_ROUNDS" order_seed="$ORDER_SEED" \
  bootstrap_resamples="$BOOTSTRAP_RESAMPLES" bootstrap_seed="$BOOTSTRAP_SEED" \
  latency_interval_us="$LATENCY_INTERVAL_US" idle_iterations="$(join_words "${IDLE_ITERS[@]}")" \
  cpu="$CPU" sub_cpu="$SUB_CPU" all_cpus="$ALL_CPUS" pinned="${#PIN_ALL[@]}" \
  compiler="$CXX" compiler_version="$CXX_VERSION" build_flags="$CXXFLAGS" \
  script_repo_head="$(git -C "$SELF_DIR" rev-parse HEAD 2>/dev/null)" <<'PY' || die "failed to write provenance.json"
import datetime, hashlib, json, os, sys
import perf_verdict as pv

out_path, policy_path, env_path, self_dir = sys.argv[1:5]
arg = dict(a.split("=", 1) for a in sys.argv[5:])


def sha256(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


labels, roles = arg["labels"].split(), arg["roles"].split()
shas = [s[1:] or None for s in arg["shas"].split()]  # "x" keeps empty entries
by_role = {r: [l for l, x in zip(labels, roles) if x == r] for r in ("baseline", "candidate", "reference", "aa")}
harness = {f: sha256(os.path.join(self_dir, f)) for f in arg["harness"].split()}
with open(policy_path, encoding="utf-8") as fh:
    policy = json.load(fh)
with open(env_path, encoding="utf-8") as fh:
    env = json.load(fh)
# CPUs the multi-threaded benchmarks can really use; decides oversubscription.
env["cpu_count"] = env["selected"]["all_cpus_count"] if int(arg["pinned"]) else env["cpus_allowed_count"]
env.update(pinned_cpu=arg["cpu"], pinned_sub_cpu=arg["sub_cpu"], pinned_all_cpus=arg["all_cpus"])

rounds, order_seed = int(arg["rounds"]), int(arg["order_seed"])
doc = {
    "gate_version": pv.GATE_VERSION,
    "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "mode": arg["mode"],
    "repo": arg["repo"],
    "repo_dirty": arg["repo_dirty"] == "1",
    "labels": labels,
    "base_label": by_role["baseline"][0],
    "baseline_sha": shas[0],
    "candidate_labels": by_role["candidate"],
    "reference_labels": by_role["reference"],
    "aa_label": by_role["aa"][0],
    "aa_sha": shas[-1],
    "version_shas": dict(zip(labels, shas)),
    "rounds": rounds,
    "warmup_rounds": int(arg["warmup_rounds"]),
    "order_seed": order_seed,
    "round_schedule": pv.build_round_schedule(labels, rounds, order_seed),
    "bootstrap_resamples": int(arg["bootstrap_resamples"]),
    "bootstrap_seed": int(arg["bootstrap_seed"]),
    "policy": policy["policy"],
    "only_metrics": policy["only_metrics"],
    "latency_interval_us": int(arg["latency_interval_us"]),
    "idle_iterations": [int(n) for n in arg["idle_iterations"].split()],
    "failed": 0,
    "escalations": [],
    "compiler": arg["compiler"],
    "compiler_version": arg["compiler_version"],
    "build_flags": arg["build_flags"],
    "build_dir": arg["build_dir"],
    "script_repo_head": arg["script_repo_head"] or None,
    "script_sha256": harness["scripts/compare-commits.sh"],
    "collect_idle_source_sha256": harness["benchmarks/collect_idle_benchmark.cpp"],
    "harness_sha256": harness,
    "binary_sha256": {l: {b: sha256(os.path.join(arg["build_dir"], "bin", l, b)) for b in pv.BINARIES}
                      for l in labels},
    "cpu": arg["cpu"],
    "sub_cpu": arg["sub_cpu"],
    "all_cpus": arg["all_cpus"],
    "environment": env,
}
with open(out_path, "w", encoding="utf-8") as fh:
    json.dump(doc, fh, indent=2)
    fh.write("\n")
PY

mapfile -t SCHEDULE < <(py "$OUT/provenance.json" <<'PY'
import json, sys
for row in json.load(open(sys.argv[1], encoding="utf-8"))["round_schedule"]:
    print(" ".join(row))
PY
)
(( ${#SCHEDULE[@]} == ROUNDS )) || die "round schedule has ${#SCHEDULE[@]} rounds, expected $ROUNDS"

# --- Measurement (serial) and verdict ---------------------------------------
echo "compare-commits: measuring $ROUNDS rounds (mode=$MODE, order seed $ORDER_SEED) on CPU=$CPU" \
  "SUB_CPU=$SUB_CPU ALL_CPUS=$ALL_CPUS; collect_idle iterations: ${IDLE_ITERS[*]}"
: > "$OUT/raw_runs.txt"
measure_rounds 1 "$ROUNDS" "$OUT/raw_runs.txt"

if (( FAILED )); then
  py "$OUT/provenance.json" <<'PY' || die "could not record the benchmark failure"
import json, sys
with open(sys.argv[1], encoding="utf-8") as fh:
    doc = json.load(fh)
doc["failed"] = 1
with open(sys.argv[1], "w", encoding="utf-8") as fh:
    json.dump(doc, fh, indent=2)
    fh.write("\n")
PY
fi
finish
