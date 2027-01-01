#!/usr/bin/env python3
"""Gate v3: verdict engine for shm_pubsub performance comparisons.

Reads OUT_DIR/raw_runs.txt and OUT_DIR/provenance.json (written by
scripts/compare-commits.sh) and writes verdict.json, summary.txt, summary.csv
and raw.csv. Standard library only; also imported by scripts/analyze-perf.py,
scripts/compare-commits.sh and tests/compare_commits_test.py.

The policy is documented in docs/benchmark.md. In short:
  * A/A (baseline against a second build of it) checks repeatability on medians:
    IDEAL, CONDITIONAL (usable) or INVALID (not usable).
  * A/B is judged on the 95% interval of a paired bootstrap: whole rounds
    (base_r, cand_r) are resampled, never each version on its own.
  * Everything is judged in the regression direction: positive means worse.

Exit codes: 0 PASS, 1 FAIL, 2 INVALID, 3 ERROR, 4 INCONCLUSIVE.
"""
import argparse
import csv
import functools
import itertools
import json
import math
import operator
import os
import random
import re
import statistics
import sys
from typing import NamedTuple, Optional

GATE_VERSION = 3

PASS, FAIL, INVALID, ERROR, INCONCLUSIVE = "PASS", "FAIL", "INVALID", "ERROR", "INCONCLUSIVE"
EXIT_CODES = {PASS: 0, FAIL: 1, INVALID: 2, ERROR: 3, INCONCLUSIVE: 4}
PRIORITY_ORDER = [ERROR, INVALID, FAIL, INCONCLUSIVE, PASS]

IDEAL, CONDITIONAL = "IDEAL", "CONDITIONAL"
NOT_JUDGED = "NOT_JUDGED"

DIAGNOSTIC_BANNER = "NON-ACCEPTANCE / DIAGNOSTIC"

DEFAULT_ROUNDS = 30
DEFAULT_WARMUP_ROUNDS = 1
DEFAULT_ORDER_SEED = 20261230
DEFAULT_BOOTSTRAP_SEED = 20261230
DEFAULT_BOOTSTRAP_RESAMPLES = 10000
FORMAL_MIN_ROUNDS = 30
FORMAL_MIN_RESAMPLES = 10000
FORMAL_MIN_WARMUP_ROUNDS = 1
FORMAL_ESCALATION_ROUNDS = (60, 90)

BINARIES = ("empty_take_benchmark", "control_path_benchmark", "throughput_benchmark",
            "latency_benchmark", "collect_idle_benchmark")

# Tolerance for limits that are exact in decimal but not in binary (e.g. 5.0%).
EPS = 1e-9


class GateError(Exception):
    """The analysis cannot run at all (exit code 3, no verdict.json)."""


class Policy(NamedTuple):
    aa_ideal_pct: float = 2.0
    aa_invalid_pct: float = 5.0
    aa_idle_ns: float = 10.0
    regress_pct: float = 5.0
    idle_regress_ns: float = 25.0

    @classmethod
    def from_meta(cls, meta):
        raw = meta.get("policy") or {}
        unknown = set(raw) - set(cls._fields)
        if unknown:
            raise GateError("unknown policy keys in provenance: %s" % ", ".join(sorted(unknown)))
        policy = cls(**{k: float(v) for k, v in raw.items()})
        if not all(math.isfinite(v) and v >= 0.0 for v in policy):
            raise GateError("policy thresholds must be finite and non-negative: %s" % (policy,))
        if policy.aa_ideal_pct > policy.aa_invalid_pct:
            raise GateError("aa_ideal_pct must not exceed aa_invalid_pct")
        return policy


DEFAULT_POLICY = Policy()


class Metric(NamedTuple):
    key: str
    unit: str           # "ns", "us" or "msg/s"
    klass: str          # "data" and "idle" are gated; "report" and "observe" are not
    participants: int   # concurrently running threads or processes
    bench_key: str      # third column of raw_runs.txt
    source: str
    publishers: Optional[int] = None
    subscribers: Optional[int] = None

    @property
    def higher_is_better(self):
        return self.unit == "msg/s"

    @property
    def gated(self):
        return self.klass in ("data", "idle")

    @property
    def role(self):
        return {"report": "REPORT_ONLY", "observe": "OBSERVE"}.get(self.klass, "GATED")

    @property
    def ns_scale(self):
        """Factor from the metric's unit to ns, or None for throughput."""
        return {"ns": 1.0, "us": 1000.0}.get(self.unit)


def _throughput(name, pubs, subs, args):
    return Metric("throughput_" + name, "msg/s", "data", pubs + subs, "throughput:" + name,
                  "throughput_benchmark " + args, pubs, subs)


def _latency(mode, stat, klass):
    return Metric("latency_%s_%s_us" % (mode, stat), "us", klass, 2, "latency:" + mode,
                  "latency_benchmark 20000 64 %s, %s" % (mode, stat))


METRICS = [
    Metric("empty_take_ns", "ns", "data", 1, "empty_take", "empty_take_benchmark 2000000"),
    Metric("control_ctor_dtor_us", "us", "data", 1, "control_path",
           "control_path_benchmark, endpoint_ctor_dtor_us"),
    Metric("control_recover_us", "us", "data", 1, "control_path",
           "control_path_benchmark, recover_us"),
    Metric("control_collect_us", "us", "observe", 1, "control_path",
           "control_path_benchmark, collect_garbage_us (single shot)"),
    _throughput("1p_1s_64B", 1, 1, "1 1000000 64"),
    _throughput("1p_4s_64B", 1, 4, "4 1000000 64"),
    _throughput("4p_4s_64B", 4, 4, "4 1000000 64 --publishers 4"),
    _throughput("1p_1s_4000B", 1, 1, "1 1000000 4000"),
    _throughput("1p_4s_4000B", 1, 4, "4 1000000 4000"),
    _throughput("4p_4s_4000B", 4, 4, "4 1000000 4000 --publishers 4"),
    _throughput("2p_2s_64B_batch2", 2, 2, "2 1000000 64 --publishers 2 --batch 2"),
    _latency("futex", "p50", "data"),
    _latency("futex", "p99", "report"),
    _latency("futex", "p999", "report"),
    _latency("futex", "max", "report"),
    _latency("spin", "p50", "data"),
    _latency("spin", "p99", "report"),
    _latency("spin", "p999", "report"),
    _latency("spin", "max", "report"),
    Metric("collect_idle_0_ns", "ns", "idle", 1, "collect_idle:0", "collect_idle_benchmark, 0 subscribers"),
    Metric("collect_idle_1_ns", "ns", "idle", 1, "collect_idle:1", "collect_idle_benchmark, 1 subscriber"),
    Metric("collect_idle_16_ns", "ns", "idle", 1, "collect_idle:16",
           "collect_idle_benchmark, 16 subscribers"),
]
METRIC_BY_KEY = {m.key: m for m in METRICS}
METRICS_BY_BENCH = {
    key: list(group) for key, group in itertools.groupby(METRICS, key=lambda m: m.bench_key)
}
AUX_FIELDS = ("delivered_per_sec", "delivery_ratio", "partial", "retries", "publishers", "subscribers")


def select_metrics(names):
    """Metrics for a list of names (None or empty means all). Raises GateError."""
    if not names:
        return list(METRICS)
    unknown = [n for n in names if n not in METRIC_BY_KEY]
    if unknown:
        raise GateError("unknown metric(s): %s (known: %s)"
                        % (", ".join(unknown), ", ".join(METRIC_BY_KEY)))
    return [m for m in METRICS if m.key in set(names)]


def worst(verdicts):
    """The highest-priority verdict of an iterable (PASS if it is empty)."""
    return min(verdicts, key=PRIORITY_ORDER.index, default=PASS)


# --- Round order -------------------------------------------------------------

def build_round_schedule(labels, rounds, seed):
    """Balanced randomized version order, one list of labels per round.

    Up to 3 versions: each block of N! rounds is a shuffled copy of all
    permutations. More: each block of N rounds is a randomly relabelled and
    shuffled Latin square. Either way every version takes every slot equally
    often per complete block. A longer schedule with the same seed starts with
    the shorter one, which is what --extend-dir relies on.
    """
    rng = random.Random(seed)
    schedule = []
    n = len(labels)
    while len(schedule) < rounds:
        if n <= 3:
            block = [list(p) for p in itertools.permutations(labels)]
        else:
            symbols = list(labels)
            rng.shuffle(symbols)
            block = [symbols[i:] + symbols[:i] for i in range(n)]
        rng.shuffle(block)
        schedule.extend(block)
    return schedule[:rounds]


# --- Statistics --------------------------------------------------------------

def percentile(sorted_xs, q):
    """Linear interpolation between order statistics; q in [0, 1]."""
    pos = q * (len(sorted_xs) - 1)
    lo = int(pos)
    hi = min(lo + 1, len(sorted_xs) - 1)
    return sorted_xs[lo] + (sorted_xs[hi] - sorted_xs[lo]) * (pos - lo)


@functools.lru_cache(maxsize=4)
def _resample_getters(n, resamples, seed):
    rng = random.Random(seed)
    population = range(n)
    return [operator.itemgetter(*rng.choices(population, k=n)) for _ in range(resamples)]


def _bootstrap_medians(base, cand, resamples, seed):
    """(median(base_b), median(cand_b)) for each resample of whole rounds."""
    n = len(base)
    if n <= 1 or len(set(zip(base, cand))) == 1:  # every resample is identical
        return [(base[0], cand[0])]
    lo, hi = (n - 1) // 2, n // 2
    out = []
    for pick in _resample_getters(n, resamples, seed):
        b, c = sorted(pick(base)), sorted(pick(cand))
        out.append(((b[lo] + b[hi]) / 2.0, (c[lo] + c[hi]) / 2.0))
    return out


def _effects(m_base, m_cand, metric, policy):
    """Effect sizes of one pair of medians. *_ns are None for throughput."""
    signed_pct = (m_cand - m_base) / m_base * 100.0
    out = {
        "reg_pct": -signed_pct if metric.higher_is_better else signed_pct,
        "signed_pct": signed_pct,
        "delta_ns": None,
        "excess_ns": None,
    }
    if metric.ns_scale is not None:
        out["delta_ns"] = (m_cand - m_base) * metric.ns_scale
    if metric.klass == "idle":
        out["excess_ns"] = (m_cand - m_base) - idle_allowance(m_base, policy)
    return out


def idle_allowance(m_base, policy=DEFAULT_POLICY):
    return max(policy.regress_pct / 100.0 * m_base, policy.idle_regress_ns)


def paired_bootstrap(base, cand, metric, policy=DEFAULT_POLICY,
                     resamples=DEFAULT_BOOTSTRAP_RESAMPLES, seed=DEFAULT_BOOTSTRAP_SEED):
    """Paired comparison; base[i] and cand[i] must come from the same round.

    Returns {effect: {"point": x, "ci95": [lo, hi]}}, with None instead of a
    dict for effects the metric does not have. "point" is the effect between
    the medians of the original samples.
    """
    if len(base) != len(cand) or not base:
        raise ValueError("paired bootstrap needs equally many, at least one, paired rounds")
    point = _effects(statistics.median(base), statistics.median(cand), metric, policy)
    boot = [_effects(b, c, metric, policy) for b, c in _bootstrap_medians(base, cand, resamples, seed)]
    result = {}
    for name, value in point.items():
        if value is None:
            result[name] = None
            continue
        xs = sorted(e[name] for e in boot)
        result[name] = {"point": value, "ci95": [percentile(xs, 0.025), percentile(xs, 0.975)]}
    return result


# --- Gates -------------------------------------------------------------------

def judge_aa(metric, base_median, aa_median, policy=DEFAULT_POLICY):
    """Repeatability of the baseline: IDEAL, CONDITIONAL or INVALID."""
    dev = abs(aa_median - base_median)
    ideal = policy.aa_ideal_pct / 100.0 * base_median
    usable = policy.aa_invalid_pct / 100.0 * base_median
    if metric.klass == "idle":
        ideal = max(ideal, policy.aa_idle_ns)
        usable = max(usable, policy.aa_idle_ns)
    slack = EPS * base_median
    if dev <= ideal + slack:
        return IDEAL
    return CONDITIONAL if dev <= usable + slack else INVALID


def judge_ab(metric, effects, policy=DEFAULT_POLICY):
    """PASS, FAIL or INCONCLUSIVE from the paired 95% interval."""
    if metric.klass == "idle":
        (lo, hi), limit = effects["excess_ns"]["ci95"], 0.0
    else:
        (lo, hi), limit = effects["reg_pct"]["ci95"], policy.regress_pct
    if hi <= limit + EPS:
        return PASS
    return FAIL if lo > limit + EPS else INCONCLUSIVE


# --- raw_runs.txt ------------------------------------------------------------

class ParseError(Exception):
    pass


def _rows(payload):
    return [[x.strip() for x in line.split(",")] for line in payload.split(";")]


def _single_row(rows, description):
    if len(rows) != 1:
        raise ParseError("expected one %s, found %d" % (description, len(rows)))
    return rows[0]


def parse_payload(bench_key, payload):
    """Returns ({metric_key: value}, aux) for one benchmark run.

    aux is None except for throughput, where it holds AUX_FIELDS. Values may be
    NaN, infinite or negative here; load_raw() decides about those.
    """
    rows = _rows(payload)
    try:
        if bench_key == "empty_take":
            f = _single_row([r for r in rows if len(r) == 2 and r[0].isdigit()], "result row")
            return {"empty_take_ns": float(f[1])}, None
        if bench_key == "control_path":
            f = _single_row([r for r in rows if len(r) >= 8 and r[0] == "default"], "'default' row")
            return {"control_ctor_dtor_us": float(f[4]), "control_recover_us": float(f[5]),
                    "control_collect_us": float(f[7])}, None
        kind, _, name = bench_key.partition(":")
        if kind == "latency":
            f = _single_row([r for r in rows if len(r) >= 8 and r[0] == "shm"], "'shm' row")
            return {"latency_%s_%s_us" % (name, stat): float(f[4 + i])
                    for i, stat in enumerate(("p50", "p99", "p999", "max"))}, None
        if kind == "collect_idle":
            f = _single_row([r for r in rows if len(r) == 3 and r[0].isdigit()], "result row")
            return {"collect_idle_%s_ns" % name: float(f[2])}, None
        if kind == "throughput":
            f = _single_row([r for r in rows if len(r) >= 13 and r[0] == "shm"], "'shm' row")
            subscribers, messages, seconds = int(f[3]), int(f[7]), float(f[8])
            delivered = int(f[12])
            if subscribers < 1 or messages < 1 or not seconds > 0.0:
                raise ParseError("subscribers, messages and seconds must be positive")
            aux = {
                "publishers": int(f[2]),
                "subscribers": subscribers,
                "retries": int(f[10]),
                "partial": int(f[11]),
                "delivered_per_sec": delivered / seconds,
                "delivery_ratio": delivered / (messages * subscribers),
            }
            return {"throughput_" + name: float(f[9])}, aux
    except ValueError as exc:
        raise ParseError(str(exc))
    raise ParseError("unknown benchmark key %r" % bench_key)


class RawData:
    """Parsed raw_runs.txt plus every problem found in it."""

    def __init__(self):
        self.values = {}          # (metric, label) -> {round: value}
        self.aux = {}             # (metric, label) -> {round: aux dict}
        self.bad = {}             # (metric, label) -> ["r3=nan", ...]
        self.global_errors = []
        self.metric_errors = {}   # metric -> [message]
        self.warnings = []


def load_raw(raw_path, rounds, gating_labels, reference_labels, legacy=False):
    data = RawData()
    seen = set()
    remapped = 0
    if not os.path.isfile(raw_path):
        data.global_errors.append("raw_runs file missing: %s" % raw_path)
        return data
    with open(raw_path, "r", encoding="utf-8", errors="replace") as fh:
        lines = fh.read().split("\n")
    for lineno, line in enumerate(lines, 1):
        if not line:
            continue
        parts = line.split("\t", 3)
        if len(parts) != 4:
            data.global_errors.append("malformed raw line %d: %s" % (lineno, line[:120]))
            continue
        rnd_s, label, bench_key, payload = parts
        is_ref = label in reference_labels
        where = "line %d (round %s, %s, %s)" % (lineno, rnd_s, label, bench_key)

        def problem(message, metrics=()):
            text = "%s: %s" % (where, message)
            if is_ref:
                data.warnings.append("reference ignored at " + text)
            elif metrics:
                for m in metrics:
                    data.metric_errors.setdefault(m.key, []).append(text)
            else:
                data.global_errors.append(text)

        if not is_ref and label not in gating_labels:
            problem("version is not listed in provenance.json")
            continue
        if not rnd_s.isdigit() or not 1 <= int(rnd_s) <= rounds:
            problem("round is not in 1..%d" % rounds)
            continue
        rnd = int(rnd_s)
        if bench_key not in METRICS_BY_BENCH:
            problem("unknown benchmark key")
            continue
        try:
            values, aux = parse_payload(bench_key, payload)
        except ParseError as exc:
            problem("cannot parse output: %s; output: %s" % (exc, payload[:120]),
                    METRICS_BY_BENCH[bench_key])
            continue

        if aux is not None:
            metric = METRICS_BY_BENCH[bench_key][0]
            actual = (aux["publishers"], aux["subscribers"])
            if legacy and bench_key.startswith("throughput:4p_4s_") and actual == (1, 4):
                bench_key = bench_key.replace("4p_4s_", "1p_4s_")
                metric = METRICS_BY_BENCH[bench_key][0]
                values = {metric.key: next(iter(values.values()))}
                remapped += 1
            if actual != (metric.publishers, metric.subscribers):
                problem("ran with publishers=%d, subscribers=%d but %s needs publishers=%d, "
                        "subscribers=%d" % (actual + (metric.key, metric.publishers, metric.subscribers)),
                        [metric])
                continue

        if (rnd, label, bench_key) in seen:
            problem("duplicate measurement", METRICS_BY_BENCH[bench_key])
            continue
        seen.add((rnd, label, bench_key))

        for key, value in values.items():
            gated = METRIC_BY_KEY[key].gated
            ok = math.isfinite(value) and (value > 0.0 if gated else value >= 0.0)
            checked = [] if aux is None else [aux["delivered_per_sec"], aux["delivery_ratio"],
                                              aux["partial"], aux["retries"]]
            if not ok:
                data.bad.setdefault((key, label), []).append("r%d=%s" % (rnd, value))
            elif not all(math.isfinite(x) and x >= 0 for x in checked):
                data.bad.setdefault((key, label), []).append("r%d has bad delivery counters" % rnd)
            else:
                data.values.setdefault((key, label), {})[rnd] = value
                if aux is not None:
                    data.aux.setdefault((key, label), {})[rnd] = aux
    if remapped:
        data.warnings.append(
            "legacy v2 raw data: %d run(s) labelled throughput:4p_4s_* had publishers=1, subscribers=4 "
            "and were remapped to throughput_1p_4s_*" % remapped)
    return data


# --- Provenance --------------------------------------------------------------

def load_provenance(path):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            meta = json.load(fh)
    except (OSError, ValueError) as exc:
        raise GateError("cannot read %s: %s" % (path, exc))
    if not isinstance(meta, dict) or not meta.get("base_label"):
        raise GateError("%s has no 'base_label'" % path)
    if meta.get("mode", "diagnostic") not in ("formal", "diagnostic"):
        raise GateError("%s has unknown mode %r" % (path, meta["mode"]))
    return meta


def _is_hex(value, lengths):
    return (isinstance(value, str) and len(value) in lengths
            and re.fullmatch(r"[0-9a-f]+", value) is not None)


def formal_config_errors(meta, policy, resamples):
    """Settings a formal run must not have, however provenance.json was made."""
    errors = []
    if meta.get("gate_version") != GATE_VERSION:
        errors.append("formal acceptance needs data collected under gate v%d (found gate_version=%r)"
                      % (GATE_VERSION, meta.get("gate_version")))
    if int(meta.get("rounds", 0)) < FORMAL_MIN_ROUNDS:
        errors.append("formal acceptance needs ROUNDS >= %d (found %s)"
                      % (FORMAL_MIN_ROUNDS, meta.get("rounds")))
    if resamples < FORMAL_MIN_RESAMPLES:
        errors.append("formal acceptance needs BOOTSTRAP_RESAMPLES >= %d (found %d)"
                      % (FORMAL_MIN_RESAMPLES, resamples))
    if int(meta.get("warmup_rounds") or 0) < FORMAL_MIN_WARMUP_ROUNDS:
        errors.append("formal acceptance needs WARMUP_ROUNDS >= %d" % FORMAL_MIN_WARMUP_ROUNDS)
    if policy != DEFAULT_POLICY:
        errors.append("formal acceptance does not allow custom thresholds")
    if meta.get("reference_labels"):
        errors.append("formal acceptance does not allow reference versions")
    if meta.get("only_metrics"):
        errors.append("formal acceptance does not allow a metric subset")
    if meta.get("repo_dirty"):
        errors.append("formal acceptance does not allow a dirty repository")
    return errors


def formal_evidence_gaps(meta, labels, base_label, aa_label):
    """Missing or malformed evidence that makes a formal run INVALID."""
    gaps = []
    shas = meta.get("version_shas") or {}
    binaries = meta.get("binary_sha256") or {}
    for label in labels:
        if not _is_hex(shas.get(label), (40, 64)):
            gaps.append("no valid commit SHA recorded for %s" % label)
        hashes = binaries.get(label) or {}
        missing = [b for b in BINARIES if not _is_hex(hashes.get(b), (64,))]
        if missing:
            gaps.append("no valid SHA-256 recorded for %s of %s" % (", ".join(missing), label))
    if meta.get("baseline_sha") != shas.get(base_label):
        gaps.append("baseline_sha does not match version_shas[%s]" % base_label)
    if aa_label and shas.get(aa_label) != shas.get(base_label):
        gaps.append("the A/A control was not built from the baseline commit")
    if not isinstance(meta.get("order_seed"), int):
        gaps.append("no order_seed recorded")
    schedule = meta.get("round_schedule")
    if (not isinstance(schedule, list) or len(schedule) != int(meta.get("rounds", 0))
            or any(sorted(row) != sorted(labels) for row in schedule)):
        gaps.append("round_schedule does not cover every round with every version")
    elif isinstance(meta.get("order_seed"), int):
        expected_sched = build_round_schedule(labels, int(meta.get("rounds", 0)), meta["order_seed"])
        if schedule != expected_sched:
            gaps.append("round_schedule does not match the balanced schedule for order_seed")
    return gaps


# --- Analysis ----------------------------------------------------------------

def _ci(effect):
    return None if effect is None else [round(x, 6) for x in effect["ci95"]]


def _point(effect):
    return None if effect is None else round(effect["point"], 6)


def _aux_stats(per_round):
    rows = list(per_round.values())
    if not rows:
        return None
    out = {
        "publishers": rows[0]["publishers"],
        "subscribers": rows[0]["subscribers"],
        "delivered_per_sec_median": statistics.median(r["delivered_per_sec"] for r in rows),
        "delivery_ratio_median": statistics.median(r["delivery_ratio"] for r in rows),
    }
    for name in ("partial", "retries"):
        out[name + "_median"] = statistics.median(r[name] for r in rows)
        out[name + "_total"] = sum(r[name] for r in rows)
    return out


class Analysis:
    """One evaluation of a data set. run() fills in `verdict` and `rows`."""

    def __init__(self, meta, raw_path, diagnostic=False, legacy=False, resamples=None, seed=None):
        self.meta = meta
        self.legacy = legacy
        self.mode = "diagnostic" if diagnostic or legacy else meta.get("mode", "diagnostic")
        self.formal = self.mode == "formal"
        if self.formal and (resamples is not None or seed is not None):
            raise GateError("bootstrap overrides are only allowed with --diagnostic")
        self.resamples = int(meta.get("bootstrap_resamples", DEFAULT_BOOTSTRAP_RESAMPLES)
                             if resamples is None else resamples)
        self.seed = int(meta.get("bootstrap_seed", DEFAULT_BOOTSTRAP_SEED) if seed is None else seed)
        if self.resamples < 1:
            raise GateError("BOOTSTRAP_RESAMPLES must be >= 1")
        self.policy = Policy.from_meta(meta)
        self.rounds = int(meta.get("rounds", 0))
        self.base = meta["base_label"]
        self.candidates = list(meta.get("candidate_labels") or [])
        self.references = list(meta.get("reference_labels") or [])
        self.aa = meta.get("aa_label")
        self.gating = [self.base] + self.candidates + ([self.aa] if self.aa else [])
        env = meta.get("environment") or {}
        self.cpu_count = int(env["cpu_count"]) if env.get("cpu_count") else None

        self.metrics = select_metrics(meta.get("only_metrics"))
        self.data = load_raw(raw_path, self.rounds, self.gating, self.references, legacy)
        self.warnings = list(self.data.warnings)
        self.limitations = []
        if legacy:
            self._apply_legacy_limits()

        self.errors, self.invalid, self.fail, self.inconclusive = [], [], [], []
        self.aa_offenders, self.aa_conditional = [], []
        self.global_verdict = PASS
        self.metric_status = {}   # metric -> verdict; ungated ones only for bad data
        self.per_metric = {}
        self.reported = {}
        self.reference_results = {}
        self.rows = []

    def _apply_legacy_limits(self):
        present = {key for key, _ in self.data.values}
        absent = [m.key for m in self.metrics if m.key.startswith("throughput_4p_4s_") and m.key not in present]
        self.metrics = [m for m in self.metrics if m.key not in absent]
        if absent:
            self.limitations.append(
                "no genuine 4-publisher/4-subscriber data: %s cannot be evaluated" % ", ".join(absent))
        self.limitations += [
            "the version order was rotated, not randomized and balanced",
            "there was no warm-up round before round 1",
            "no order seed or round schedule was recorded",
        ]

    # Helpers -----------------------------------------------------------------

    def _global(self, verdict, message):
        (self.errors if verdict == ERROR else self.invalid).append(message)
        self.global_verdict = worst([self.global_verdict, verdict])

    def _mark(self, metric, verdict):
        self.metric_status[metric.key] = worst([self.metric_status.get(metric.key, PASS), verdict])

    def _oversubscribed(self, metric):
        return None if self.cpu_count is None else metric.participants > self.cpu_count

    def _series(self, metric, label):
        """Values in round order if complete, else None."""
        per_round = self.data.values.get((metric.key, label), {})
        if self.rounds < 1 or len(per_round) != self.rounds:
            return None
        return [per_round[r] for r in range(1, self.rounds + 1)]

    def _compare(self, metric, base, other):
        return paired_bootstrap(base, other, metric, self.policy, self.resamples, self.seed)

    # Steps -------------------------------------------------------------------

    def run(self):
        self._check_config()
        for metric in self.metrics:
            self._check_data(metric)
            if metric.gated:
                self._evaluate_gated(metric)
            else:
                self._evaluate_reported(metric)
        self._build_verdict()
        return self

    def _check_config(self):
        if self.rounds < 1:
            self._global(ERROR, "ROUNDS must be >= 1 (found %d)" % self.rounds)
        if not self.candidates:
            self._global(ERROR, "no candidate version")
        if len(set(self.gating + self.references)) != len(self.gating + self.references):
            self._global(ERROR, "duplicate version labels in provenance.json")
        if self.meta.get("failed"):
            self._global(ERROR, "at least one benchmark process exited with a non-zero status")
        for message in self.data.global_errors:
            self._global(ERROR, message)
        if not self.aa:
            self._global(INVALID, "missing A/A control")
        if self.formal:
            for message in formal_config_errors(self.meta, self.policy, self.resamples):
                self._global(ERROR, message)
            for message in formal_evidence_gaps(self.meta, self.gating, self.base, self.aa):
                self._global(INVALID, message)
        if self.cpu_count is None:
            message = "environment.cpu_count is not recorded; oversubscription is unknown"
            if self.formal:
                self._global(INVALID, message)
            else:
                self.warnings.append(message)

    def _check_data(self, metric):
        self._mark(metric, PASS)
        for message in self.data.metric_errors.get(metric.key, []):
            if message not in self.errors:   # one line can feed several metrics
                self.errors.append(message)
            self._mark(metric, ERROR)
        for label in self.gating:
            bad = self.data.bad.get((metric.key, label))
            have = len(self.data.values.get((metric.key, label), {}))
            if bad:
                self.invalid.append("%s / %s has non-finite or out-of-range values (%s)"
                                    % (metric.key, label, ", ".join(bad[:3])))
            elif have != self.rounds:
                self.invalid.append("%s / %s has %d of %d rounds" % (metric.key, label, have, self.rounds))
            else:
                continue
            self._mark(metric, INVALID)

    def _evaluate_gated(self, metric):
        base = self._series(metric, self.base)
        aa = self._series(metric, self.aa) if self.aa else None
        record = {
            "unit": metric.unit,
            "class": metric.klass,
            "participants": metric.participants,
            "oversubscribed": self._oversubscribed(metric),
            "baseline_median": statistics.median(base) if base else None,
            "aa_status": None,
            "aa_dev_pct": None,
            "aa_dev_ns": None,
            "aa_reg_pct_ci95": None,
            "aa_signed_pct_ci95": None,
            "aa_delta_ns_ci95": None,
        }
        if base and aa:
            m_base, m_aa = statistics.median(base), statistics.median(aa)
            effects = self._compare(metric, base, aa)
            record["aa_status"] = status = judge_aa(metric, m_base, m_aa, self.policy)
            record["aa_dev_pct"] = abs(_point(effects["signed_pct"]))
            if effects["delta_ns"]:
                record["aa_dev_ns"] = abs(_point(effects["delta_ns"]))
            record["aa_reg_pct_ci95"] = _ci(effects["reg_pct"])
            record["aa_signed_pct_ci95"] = _ci(effects["signed_pct"])
            record["aa_delta_ns_ci95"] = _ci(effects["delta_ns"])
            text = "%s (%.2f%%)" % (metric.key, record["aa_dev_pct"])
            if status == INVALID:
                self.aa_offenders.append(text)
                self.invalid.append("A/A deviation too large: " + text)
                self._mark(metric, INVALID)
            elif status == CONDITIONAL:
                self.aa_conditional.append(text)
            self._row(metric, self.aa, "aa", aa, effects, "AA_" + status, status)
        if base:
            self._row(metric, self.base, "baseline", base, None, "BASELINE", record["aa_status"])

        if record["aa_status"] is None:  # no A/A, no judgement
            self._mark(metric, INVALID)
        data_ok = self.metric_status[metric.key] == PASS
        by_candidate = {label: self._evaluate_candidate(metric, label, base, data_ok, record["aa_status"])
                        for label in self.candidates}
        if by_candidate:
            # Flat ab_* fields describe the worst candidate (the only one, usually).
            chosen = min(by_candidate, key=lambda c: PRIORITY_ORDER.index(by_candidate[c]["metric_verdict"]))
            record["candidate"] = chosen
            record.update(by_candidate[chosen])
            record["candidates"] = by_candidate
        record["metric_verdict"] = self.metric_status[metric.key]
        if metric.publishers is not None:
            record["throughput"] = {
                label: _aux_stats(self.data.aux.get((metric.key, label), {}))
                for label in self.gating + self.references}
        self.per_metric[metric.key] = record

        for label in self.references:
            self._evaluate_reference(metric, label, base)

    def _evaluate_candidate(self, metric, label, base, data_ok, aa_status):
        out = {"candidate_median": None, "ab_verdict": NOT_JUDGED}
        cand = self._series(metric, label)
        effects = None
        if base and cand:
            effects = self._compare(metric, base, cand)
            out["candidate_median"] = statistics.median(cand)
        for name in ("reg_pct", "signed_pct", "delta_ns", "excess_ns"):
            effect = effects[name] if effects else None
            out["ab_%s_median" % name] = _point(effect)
            out["ab_%s_ci95" % name] = _ci(effect)
        if effects and data_ok:
            out["ab_verdict"] = verdict = judge_ab(metric, effects, self.policy)
            if verdict != PASS:
                text = "%s / %s: %s" % (metric.key, label, self._describe(metric, effects))
                (self.fail if verdict == FAIL else self.inconclusive).append(text)
                self._mark(metric, verdict)
            out["metric_verdict"] = verdict
        else:
            out["metric_verdict"] = self.metric_status[metric.key]
        if effects:
            self._row(metric, label, "candidate", cand, effects, out["metric_verdict"], aa_status)
        return out

    def _evaluate_reference(self, metric, label, base):
        """Reported only: nothing here may touch a verdict or a reason list."""
        values = self._series(metric, label)
        verdict = "REFERENCE_NO_DATA"
        effects = None
        if base and values and (metric.key, label) not in self.data.bad:
            effects = self._compare(metric, base, values)
            verdict = {PASS: "REFERENCE", FAIL: "REFERENCE_REGRESSED",
                       INCONCLUSIVE: "REFERENCE_INCONCLUSIVE"}[judge_ab(metric, effects, self.policy)]
        self.reference_results.setdefault(label, {})[metric.key] = {
            "status": verdict,
            "median": statistics.median(values) if values else None,
            "signed_pct_median": _point(effects["signed_pct"]) if effects else None,
            "signed_pct_ci95": _ci(effects["signed_pct"]) if effects else None,
        }
        self._row(metric, label, "reference", values, effects, verdict, None)

    def _evaluate_reported(self, metric):
        base = self._series(metric, self.base)
        medians = {}
        for label in self.gating + self.references:
            values = self._series(metric, label)
            if not values:
                continue
            medians[label] = statistics.median(values)
            role = ("baseline" if label == self.base else "aa" if label == self.aa
                    else "reference" if label in self.references else "candidate")
            # A zero median is legal here, so the relative change may not exist.
            change = None
            if base and medians[self.base] > 0.0:
                change = (medians[label] - medians[self.base]) / medians[self.base] * 100.0
            self._row(metric, label, role, values, None, metric.role, None, change)
        self.reported[metric.key] = {
            "role": metric.role, "unit": metric.unit, "participants": metric.participants,
            "oversubscribed": self._oversubscribed(metric), "medians": medians,
        }

    def _describe(self, metric, effects):
        reg = effects["reg_pct"]
        text = "regression %+.2f%%, 95%% CI [%+.2f%%, %+.2f%%]" % ((reg["point"],) + tuple(reg["ci95"]))
        if metric.klass == "idle":
            text += ", %+.1f ns [%+.1f, %+.1f]; over the allowance by [%+.1f, %+.1f] ns" % (
                (effects["delta_ns"]["point"],) + tuple(effects["delta_ns"]["ci95"])
                + tuple(effects["excess_ns"]["ci95"]))
        return text

    def limit_text(self, metric):
        if not metric.gated:
            return "not gated"
        if metric.klass == "idle":
            return "<= max(%g%%, %g ns)" % (self.policy.regress_pct, self.policy.idle_regress_ns)
        return "<= %g%%" % self.policy.regress_pct

    def _row(self, metric, label, role, values, effects, verdict, aa_status, change=None):
        def cells(name):
            effect = effects[name] if effects else None
            return [_point(effect)] + (_ci(effect) or [None, None])

        median = statistics.median(values) if values else None
        row = {
            "metric": metric.key, "unit": metric.unit, "version": label, "role": role,
            "class": metric.role, "participants": metric.participants,
            "oversubscribed": self._oversubscribed(metric),
            "n": len(values) if values else 0, "median": median,
            "mad": statistics.median(abs(v - median) for v in values) if values else None,
            "aa_status": aa_status, "limit": self.limit_text(metric), "verdict": verdict,
        }
        for name in ("signed_pct", "reg_pct", "delta_ns", "excess_ns"):
            row[name], row[name + "_ci_lo"], row[name + "_ci_hi"] = cells(name)
        if change is not None:
            row["signed_pct"] = round(change, 6)
        row.update(_aux_stats(self.data.aux.get((metric.key, label), {})) or {})
        self.rows.append(row)

    def _sub_verdict(self, oversubscribed):
        """Verdict of one oversubscription group; None if it has no metrics."""
        group = [m for m in self.metrics if bool(self._oversubscribed(m)) == oversubscribed]
        if not any(m.gated for m in group):
            return None
        return worst([self.global_verdict] + [self.metric_status[m.key] for m in group])

    def _build_verdict(self):
        verdict = worst([self.global_verdict] + list(self.metric_status.values()))
        reasons = {ERROR: self.errors, INVALID: self.invalid, FAIL: self.fail,
                   INCONCLUSIVE: self.inconclusive}.get(verdict)
        detail = "; ".join(reasons[:8]) if reasons else (
            "every gated metric of every candidate is within its limit")
        self.verdict = {
            "gate_version": GATE_VERSION,
            "verdict": verdict,
            "exit_code": EXIT_CODES[verdict],
            "formal_acceptance": self.formal and verdict == PASS,
            "mode": self.mode,
            "banner": None if self.formal else DIAGNOSTIC_BANNER,
            "detail": detail,
            "rounds": self.rounds,
            "policy": self.policy._asdict(),
            "bootstrap_resamples": self.resamples,
            "bootstrap_seed": self.seed,
            "priority_order": PRIORITY_ORDER,
            "cpu_count": self.cpu_count,
            "non_oversubscribed_verdict": self._sub_verdict(False),
            "oversubscribed_verdict": self._sub_verdict(True),
            "per_metric": self.per_metric,
            "reported_metrics": self.reported,
            "references": self.reference_results,
            "errors": self.errors,
            "invalid_reasons": self.invalid,
            "fail_reasons": self.fail,
            "inconclusive_reasons": self.inconclusive,
            "aa_offenders": self.aa_offenders,
            "aa_conditional": self.aa_conditional,
            "warnings": self.warnings,
            "limitations": self.limitations,
        }


# --- Report ------------------------------------------------------------------

def guidance(analysis, out_dir):
    """What to do next, for the end of summary.txt."""
    verdict, rounds = analysis.verdict["verdict"], analysis.rounds
    if verdict == PASS:
        return ("Formal acceptance criteria are met." if analysis.formal
                else "Diagnostic only: this does not count as acceptance.")
    if verdict == INCONCLUSIVE:
        target = next((t for t in FORMAL_ESCALATION_ROUNDS if t > rounds), None)
        if target is None:
            return ("Still undecided at %d rounds, the last pre-registered step: not accepted. Reduce the "
                    "noise (scripts/perf-env-check.sh) and start over in a new OUT_DIR." % rounds)
        return ("The 95%% interval straddles a limit. Pre-registered next step: "
                "scripts/compare-commits.sh --extend-dir %s --target-rounds %d" % (out_dir, target))
    if verdict == INVALID:
        return ("The data cannot support a decision. Improve the environment "
                "(scripts/perf-env-check.sh) and measure again in a new OUT_DIR.")
    if verdict == FAIL:
        return "Regression beyond a limit: investigate the candidate. More rounds are not a remedy."
    return "Fix the reported errors and measure again in a new OUT_DIR."


def _format_row(row):
    text = "    %-22s %-9s n=%-3d median=%-13.6g" % (row["version"], row["role"], row["n"], row["median"])
    if row["reg_pct"] is not None:
        text += " change %+.2f%% CI95 [%+.2f%%, %+.2f%%]" % (
            row["signed_pct"], row["signed_pct_ci_lo"], row["signed_pct_ci_hi"])
        if row["delta_ns"] is not None:
            text += " d=%+.2f ns [%+.2f, %+.2f]" % (
                row["delta_ns"], row["delta_ns_ci_lo"], row["delta_ns_ci_hi"])
    elif row["signed_pct"] is not None and row["role"] != "baseline":
        text += " change %+.2f%%" % row["signed_pct"]
    return text + "  " + row["verdict"]


def _environment_lines(analysis):
    meta, env = analysis.meta, analysis.meta.get("environment") or {}
    shas = meta.get("version_shas") or {}

    def named(label):
        return "%s (%s)" % (label, shas.get(label) or "untracked")

    lines = [
        "mode: %s   gate: v%d" % (analysis.mode, GATE_VERSION),
        "baseline: %s" % named(analysis.base),
        "candidates: %s" % ", ".join(named(c) for c in analysis.candidates),
    ]
    if analysis.references:
        lines.append("references (never gating): %s" % ", ".join(named(r) for r in analysis.references))
    lines += [
        "rounds: %d   warm-up rounds: %s   order seed: %s" % (
            analysis.rounds, meta.get("warmup_rounds", "not recorded"), meta.get("order_seed", "not recorded")),
        "bootstrap: paired by round, %d resamples, seed %d" % (analysis.resamples, analysis.seed),
        "compiler: %s (%s)" % (meta.get("compiler", "?"), meta.get("compiler_version", "?")),
        "build flags: %s" % meta.get("build_flags", "?"),
        "environment: %s, %s, %s, %s" % (env.get("arch", "?"), env.get("cpu_model", "?"),
                                         env.get("kernel", "?"), env.get("virtualization", "?")),
        "cpus: CPU=%s SUB_CPU=%s ALL_CPUS=%s (%s CPUs for multi-threaded runs)" % (
            meta.get("cpu", "?"), meta.get("sub_cpu", "?"), meta.get("all_cpus", "not recorded"),
            analysis.cpu_count if analysis.cpu_count is not None else "unknown"),
    ]
    for step in meta.get("escalations") or []:
        lines.append("escalation: %s -> %s rounds at %s (verdict before: %s)" % (
            step.get("from_rounds"), step.get("to_rounds"), step.get("timestamp_utc"),
            step.get("previous_verdict")))
    lines += ["environment warning: %s" % w for w in env.get("warnings") or []]
    return lines


def render_summary(analysis, out_dir):
    v = analysis.verdict
    rows = {}
    for row in analysis.rows:
        rows.setdefault(row["metric"], []).append(row)
    order = {"baseline": 0, "aa": 1, "candidate": 2, "reference": 3}

    lines = ["shm_pubsub performance comparison"]
    if not analysis.formal:
        lines.append("*** %s: not valid for performance acceptance ***" % DIAGNOSTIC_BANNER)
    lines += _environment_lines(analysis)
    lines += ["limitation: %s" % x for x in analysis.limitations]
    lines += ["warning: %s" % x for x in analysis.warnings]

    def section(title, metrics, with_references=False):
        lines.extend(["", "== %s ==" % title])
        if not metrics:
            lines.append("  (none)")
        for m in metrics:
            head = "  %s [%s, %s is better, %s, participants: %d]" % (
                m.key, m.unit, "higher" if m.higher_is_better else "lower",
                ("limit " if m.gated else "") + analysis.limit_text(m), m.participants)
            record = analysis.per_metric.get(m.key)
            if record:
                head += "  A/A %s  => %s" % (record["aa_status"] or "n/a", record["metric_verdict"])
            lines.append(head)
            for row in sorted(rows.get(m.key, []), key=lambda r: order[r["role"]]):
                if (row["role"] != "reference" or with_references) and row["n"]:
                    lines.append(_format_row(row))

    gated = [m for m in analysis.metrics if m.gated]
    section("Gated metrics, not oversubscribed: %s" % (v["non_oversubscribed_verdict"] or "n/a"),
            [m for m in gated if not analysis._oversubscribed(m)])
    section("Gated metrics, OVERSUBSCRIBED (more participants than CPUs): %s"
            % (v["oversubscribed_verdict"] or "n/a"),
            [m for m in gated if analysis._oversubscribed(m)])
    section("Tail latencies (REPORT_ONLY)", [m for m in analysis.metrics if m.klass == "report"], True)
    section("Observed (OBSERVE, excluded from A/A and A/B)",
            [m for m in analysis.metrics if m.klass == "observe"], True)

    lines += ["", "== Throughput delivery (reported only) =="]
    for m in gated:
        for label, aux in (analysis.per_metric[m.key].get("throughput") or {}).items():
            if aux:
                lines.append(
                    "  %-28s %-22s %dP%dS delivered/s=%.0f ratio=%.4f partial median=%g total=%d "
                    "retries median=%g total=%d" % (
                        m.key, label, aux["publishers"], aux["subscribers"], aux["delivered_per_sec_median"],
                        aux["delivery_ratio_median"], aux["partial_median"], aux["partial_total"],
                        aux["retries_median"], aux["retries_total"]))
    if analysis.references:
        lines += ["", "== Reference versions (never part of the verdict) =="]
        for m in gated:
            for row in rows.get(m.key, []):
                if row["role"] == "reference":
                    lines.append("  " + m.key)
                    lines.append(_format_row(row) if row["n"] else
                                 "    %-22s reference no usable data" % row["version"])

    lines += ["", "== Verdict =="]
    if v["aa_conditional"]:
        lines.append("A/A CONDITIONAL (usable, judged on the A/B interval): %s" % ", ".join(v["aa_conditional"]))
    if v["aa_offenders"]:
        lines.append("A/A INVALID: %s" % ", ".join(v["aa_offenders"]))
    for name, reasons in ((ERROR, analysis.errors), (INVALID, analysis.invalid),
                          (FAIL, analysis.fail), (INCONCLUSIVE, analysis.inconclusive)):
        lines += ["%s: %s" % (name, r) for r in reasons]
    suffix = "" if analysis.formal else " [%s]" % DIAGNOSTIC_BANNER
    lines.append("not oversubscribed: %s   oversubscribed: %s" % (
        v["non_oversubscribed_verdict"] or "n/a", v["oversubscribed_verdict"] or "n/a"))
    lines.append("VERDICT: %s (exit %d)%s" % (v["verdict"], v["exit_code"], suffix))
    lines.append("formal_acceptance: %s" % str(v["formal_acceptance"]).lower())
    lines.append("next: %s" % guidance(analysis, out_dir))
    return "\n".join(lines) + "\n"


SUMMARY_COLUMNS = (
    ["metric", "unit", "version", "role", "class", "participants", "oversubscribed", "n", "median", "mad"]
    + [name + suffix for name in ("signed_pct", "reg_pct", "delta_ns", "excess_ns")
       for suffix in ("", "_ci_lo", "_ci_hi")]
    + ["aa_status", "limit", "verdict", "publishers", "subscribers", "delivered_per_sec_median",
       "delivery_ratio_median", "partial_median", "partial_total", "retries_median", "retries_total"])


def write_outputs(analysis, out_dir):
    """Writes every output file, verdict.json last. Returns the summary text."""
    with open(os.path.join(out_dir, "raw.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["round", "version", "metric", "value"])
        for (metric, label), per_round in sorted(analysis.data.values.items()):
            for rnd, value in sorted(per_round.items()):
                w.writerow([rnd, label, metric, repr(value)])
        for (metric, label), per_round in sorted(analysis.data.aux.items()):
            for rnd, aux in sorted(per_round.items()):
                for field in AUX_FIELDS:
                    w.writerow([rnd, label, "%s.%s" % (metric, field), repr(aux[field])])
    with open(os.path.join(out_dir, "summary.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, SUMMARY_COLUMNS, restval="")
        w.writeheader()
        w.writerows(analysis.rows)
    text = render_summary(analysis, out_dir)
    with open(os.path.join(out_dir, "summary.txt"), "w", encoding="utf-8") as fh:
        fh.write(text)
    path = os.path.join(out_dir, "verdict.json")
    with open(path + ".tmp", "w", encoding="utf-8") as fh:
        json.dump(analysis.verdict, fh, indent=2, allow_nan=False)
        fh.write("\n")
    os.replace(path + ".tmp", path)
    return text


def evaluate(out_dir, raw_path=None, provenance_path=None, overwrite=False, source_dir=None, **options):
    """Analyzes a data set and writes the outputs to out_dir; returns the Analysis."""
    source_dir = source_dir or out_dir
    verdict_path = os.path.join(out_dir, "verdict.json")
    if os.path.lexists(verdict_path):
        if not overwrite:
            raise GateError("%s already exists; refusing to overwrite it without --overwrite-verdict"
                            % verdict_path)
        os.unlink(verdict_path)  # a crash below must not leave the old verdict behind
    meta = load_provenance(provenance_path or os.path.join(source_dir, "provenance.json"))
    analysis = Analysis(meta, raw_path or os.path.join(source_dir, "raw_runs.txt"), **options).run()
    sys.stdout.write(write_outputs(analysis, out_dir))
    return analysis


class ArgumentParser(argparse.ArgumentParser):
    """argparse exits with 2 on bad usage, which means INVALID here."""

    def error(self, message):
        self.print_usage(sys.stderr)
        self.exit(EXIT_CODES[ERROR], "%s: ERROR: %s\n" % (self.prog, message))


def guarded(main, prog):
    """Runs main(), turning every unexpected failure into ERROR (never exit 1 = FAIL)."""
    try:
        return main()
    except GateError as exc:
        sys.stderr.write("%s: ERROR: %s\n" % (prog, exc))
    except Exception as exc:  # pylint: disable=broad-except
        sys.stderr.write("%s: ERROR: %s: %s\n" % (prog, type(exc).__name__, exc))
    return EXIT_CODES[ERROR]


def add_common_arguments(parser):
    parser.add_argument("--raw", help="raw runs file (default: raw_runs.txt in the data directory)")
    parser.add_argument("--provenance", help="provenance file (default: provenance.json there)")
    parser.add_argument("--legacy-v2-raw", action="store_true",
                        help="diagnostic only: read pre-v3 data whose 4p_4s runs had one publisher")
    parser.add_argument("--bootstrap-resamples", type=int, help="override (diagnostic only)")
    parser.add_argument("--bootstrap-seed", type=int, help="override (diagnostic only)")
    parser.add_argument("--overwrite-verdict", action="store_true", help="replace an existing verdict.json")


def main():
    parser = ArgumentParser(prog="perf_verdict", description=__doc__,
                            formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("out_dir", help="directory with the data; outputs go here too")
    parser.add_argument("--diagnostic", action="store_true",
                        help="evaluate as a non-acceptance run whatever provenance.json says")
    add_common_arguments(parser)
    args = parser.parse_args()
    analysis = evaluate(
        args.out_dir, args.raw, args.provenance, args.overwrite_verdict,
        diagnostic=args.diagnostic, legacy=args.legacy_v2_raw,
        resamples=args.bootstrap_resamples, seed=args.bootstrap_seed)
    return analysis.verdict["exit_code"]


if __name__ == "__main__":
    sys.exit(guarded(main, "perf_verdict"))
