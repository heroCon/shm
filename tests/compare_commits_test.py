#!/usr/bin/env python3
"""Offline tests of the Gate v3 performance harness: scripts/perf_verdict.py,
compare-commits.sh, analyze-perf.py and perf-env-check.sh.

Nothing here measures performance. The end-to-end tests build tiny fake
benchmarks that print constants.
"""
import collections
import csv
import itertools
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SCRIPTS = os.path.join(REPO_ROOT, "scripts")
SCRIPT = os.path.join(SCRIPTS, "compare-commits.sh")
VERDICT = os.path.join(SCRIPTS, "perf_verdict.py")
ANALYZE = os.path.join(SCRIPTS, "analyze-perf.py")
ENV_CHECK = os.path.join(SCRIPTS, "perf-env-check.sh")
HARNESS = ["scripts/compare-commits.sh", "scripts/perf_verdict.py", "scripts/perf-env-check.sh"]

sys.dont_write_bytecode = True
sys.path.insert(0, SCRIPTS)
import perf_verdict as pv  # noqa: E402

BASE, AA, CAND, HIST = "base001", "base001-AA", "cand001", "hist001"
SHA = {BASE: "1" * 40, AA: "1" * 40, CAND: "2" * 40, HIST: "3" * 40}

DEFAULTS = {
    "empty_take_ns": 20.0,
    "control_ctor_dtor_us": 4.0,
    "control_recover_us": 17.0,
    "control_collect_us": 4.0,
    "throughput_1p_1s_64B": 2000000.0,
    "throughput_1p_4s_64B": 900000.0,
    "throughput_4p_4s_64B": 700000.0,
    "throughput_1p_1s_4000B": 2000000.0,
    "throughput_1p_4s_4000B": 900000.0,
    "throughput_4p_4s_4000B": 700000.0,
    "throughput_2p_2s_64B_batch2": 2200000.0,
    "latency_futex_p50_us": 5.0,
    "latency_futex_p99_us": 12.0,
    "latency_futex_p999_us": 40.0,
    "latency_futex_max_us": 300.0,
    "latency_spin_p50_us": 0.7,
    "latency_spin_p99_us": 2.0,
    "latency_spin_p999_us": 9.0,
    "latency_spin_max_us": 80.0,
    "collect_idle_0_ns": 100.0,
    "collect_idle_1_ns": 400.0,
    "collect_idle_16_ns": 5000.0,
}
THROUGHPUT = {"1p_1s_64B": (1, 1), "1p_4s_64B": (1, 4), "4p_4s_64B": (4, 4),
              "1p_1s_4000B": (1, 1), "1p_4s_4000B": (1, 4), "4p_4s_4000B": (4, 4),
              "2p_2s_64B_batch2": (2, 2)}


def swing(low, high):
    """A value alternating between rounds: its median interval is [low, high]."""
    return lambda rnd: low if rnd % 2 else high


def raw_lines(rounds, versions, first=1):
    """raw_runs.txt text. versions: label -> {metric: value or f(round)}.

    Special keys: _skip (bench keys), _skip_rounds ({bench key: rounds}),
    _participants ({throughput name: (P, S)}), _delivery ({throughput name:
    (messages, seconds, retries, partial, delivered)}), _bench ({throughput
    name: name written to the file}).
    """
    lines = []
    for rnd in range(first, first + rounds):
        for label, given in versions.items():
            m = dict(DEFAULTS, **{k: v for k, v in given.items() if not k.startswith("_")})
            m = {k: v(rnd) if callable(v) else v for k, v in m.items()}

            def emit(key, payload, bench=None):
                if key in given.get("_skip", ()) or rnd in given.get("_skip_rounds", {}).get(key, ()):
                    return
                lines.append("%d\t%s\t%s\t%s" % (rnd, label, bench or key, payload))

            emit("empty_take", "iterations,ns_per_call;2000000,%s" % m["empty_take_ns"])
            emit("control_path", "config,blocks,size,create_us,ctor_us,recover_us,x,collect_us;"
                 "default,256,64,10,%s,%s,0,%s;large,4096,64,10,99,99,0,99" % (
                     m["control_ctor_dtor_us"], m["control_recover_us"], m["control_collect_us"]))
            for name, participants in THROUGHPUT.items():
                pubs, subs = given.get("_participants", {}).get(name, participants)
                messages, seconds, retries, partial, delivered = given.get("_delivery", {}).get(
                    name, (1000, 0.5, 0, 0, 1000 * subs))
                bench = given.get("_bench", {}).get(name, name)
                emit("throughput:" + name, "transport,config;shm,default,%d,%d,1,0,64,%d,%s,%s,%d,%d,%d,%d" % (
                    pubs, subs, messages, seconds, m["throughput_" + name], retries, partial,
                    delivered, delivered), "throughput:" + bench)
            for mode in ("futex", "spin"):
                emit("latency:" + mode, "transport,mode;shm,%s,64,20000,%s" % (mode, ",".join(
                    str(m["latency_%s_%s_us" % (mode, stat)]) for stat in ("p50", "p99", "p999", "max"))))
            for n in (0, 1, 16):
                emit("collect_idle:%d" % n,
                     "subscribers,iterations,ns_per_call;%d,10000,%s" % (n, m["collect_idle_%d_ns" % n]))
    return "\n".join(lines) + "\n"


def provenance(rounds=30, mode="formal", candidates=(CAND,), references=(), aa=AA, cpu_count=8, **extra):
    labels = [BASE] + list(candidates) + list(references) + ([aa] if aa else [])
    meta = {
        "gate_version": 3,
        "mode": mode,
        "labels": labels,
        "base_label": BASE,
        "baseline_sha": SHA[BASE],
        "candidate_labels": list(candidates),
        "reference_labels": list(references),
        "aa_label": aa,
        "version_shas": {x: SHA.get(x, "4" * 40) for x in labels},
        "binary_sha256": {x: {b: "a" * 64 for b in pv.BINARIES} for x in labels},
        "rounds": rounds,
        "warmup_rounds": 1,
        "order_seed": 7,
        "round_schedule": pv.build_round_schedule(labels, rounds, 7),
        "bootstrap_resamples": 10000,
        "bootstrap_seed": 20261230,
        "failed": 0,
        "environment": {"arch": "x86_64", "cpu_count": cpu_count},
    }
    meta.update(extra)
    return meta


def load(path):
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def save(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(content if isinstance(content, str) else json.dumps(content))


def run(*argv, **env):
    """Runs a command without inherited harness settings."""
    clean = {k: v for k, v in os.environ.items() if k not in (
        "ROUNDS", "WARMUP_ROUNDS", "ORDER_SEED", "BOOTSTRAP_RESAMPLES", "BOOTSTRAP_SEED", "CPU", "SUB_CPU",
        "ALL_CPUS", "AA_IDEAL_PCT", "AA_INVALID_PCT", "AA_IDLE_NS", "REGRESS_PCT", "IDLE_REGRESS_NS")}
    clean.update(env)
    return subprocess.run(argv, env=clean, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          universal_newlines=True)


class TempDirTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="compare_commits_test_")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)

    def path(self, *parts):
        return os.path.join(self.tmp, *parts)

    def read(self, *parts):
        with open(self.path(*parts), "r", encoding="utf-8") as fh:
            return fh.read()

    def rows(self, name="summary.csv", **match):
        with open(self.path(name), "r", encoding="utf-8", newline="") as fh:
            return [r for r in csv.DictReader(fh) if all(r[k] == v for k, v in match.items())]


class AnalysisTest(TempDirTest):
    """Drives perf_verdict in-process on a synthetic data set."""

    def analyze(self, versions, raw_suffix="", **meta):
        meta = provenance(**meta)
        versions = dict({BASE: {}, AA: {}, CAND: {}}, **versions)
        versions = {k: v for k, v in versions.items() if v is not None}
        save(self.path("provenance.json"), meta)
        save(self.path("raw_runs.txt"), raw_lines(meta["rounds"], versions) + raw_suffix)
        devnull = open(os.devnull, "w")
        self.addCleanup(devnull.close)
        stdout, sys.stdout = sys.stdout, devnull
        try:
            pv.evaluate(self.tmp, overwrite=True)
        finally:
            sys.stdout = stdout
        v = load(self.path("verdict.json"))
        self.assertEqual(v["gate_version"], 3)
        self.assertEqual(v["exit_code"], pv.EXIT_CODES[v["verdict"]])
        self.assertEqual(v["formal_acceptance"], meta["mode"] == "formal" and v["verdict"] == "PASS")
        return v

    def assert_verdict(self, expected, versions, **kwargs):
        v = self.analyze(versions, **kwargs)
        self.assertEqual(v["verdict"], expected, v["detail"])
        return v

    # The five states and their priority ---------------------------------------

    def test_pass(self):
        v = self.assert_verdict("PASS", {CAND: {"empty_take_ns": 20.8, "collect_idle_0_ns": 124.0}})
        self.assertTrue(v["formal_acceptance"])
        self.assertIsNone(v["banner"])
        self.assertEqual(v["bootstrap_resamples"], 10000)
        self.assertEqual(v["priority_order"], ["ERROR", "INVALID", "FAIL", "INCONCLUSIVE", "PASS"])

    def test_priority(self):
        inconclusive = {"empty_take_ns": swing(20.0, 22.0)}
        fail = {"control_recover_us": 20.0}
        aa_bad = {"latency_spin_p50_us": 0.8}
        self.assert_verdict("INCONCLUSIVE", {CAND: inconclusive})
        v = self.assert_verdict("FAIL", {CAND: dict(inconclusive, **fail)})
        self.assertTrue(v["inconclusive_reasons"])
        v = self.assert_verdict("INVALID", {AA: aa_bad, CAND: dict(inconclusive, **fail)})
        self.assertTrue(v["fail_reasons"])
        v = self.assert_verdict("ERROR", {AA: aa_bad, CAND: dict(inconclusive, **fail)}, failed=1)
        for key in ("errors", "invalid_reasons", "fail_reasons", "inconclusive_reasons"):
            self.assertTrue(v[key], key)

    def test_exit_codes_of_both_command_lines(self):
        cases = {
            0: {},
            1: {CAND: {"empty_take_ns": 30.0}},
            2: {AA: {"empty_take_ns": 30.0}},
            3: {CAND: {"_participants": {"4p_4s_64B": (1, 4)}}},
            4: {CAND: {"empty_take_ns": swing(20.0, 22.0)}},
        }
        for code, versions in cases.items():
            self.analyze(versions)
            for command in ([SCRIPT, "--analyze-only", "--overwrite-verdict"],
                            [VERDICT, "--overwrite-verdict"]):
                proc = run(*command, self.tmp)
                self.assertEqual(proc.returncode, code, proc.stdout + proc.stderr)

    # A/B limits, both directions ---------------------------------------------

    def test_ab_boundaries_lower_is_better(self):
        for metric in ("empty_take_ns", "control_ctor_dtor_us", "latency_futex_p50_us"):
            base = DEFAULTS[metric]
            for factor, expected in ((0.5, "PASS"), (1.05, "PASS"), (1.051, "FAIL")):
                self.assert_verdict(expected, {CAND: {metric: base * factor}})
            v = self.assert_verdict("INCONCLUSIVE", {CAND: {metric: swing(base * 1.04, base * 1.06)}})
            lo, hi = v["per_metric"][metric]["ab_reg_pct_ci95"]
            self.assertLessEqual(lo, 5.0)
            self.assertGreater(hi, 5.0)

    def test_ab_boundaries_higher_is_better(self):
        metric = "throughput_1p_1s_64B"
        base = DEFAULTS[metric]
        for factor, expected in ((2.0, "PASS"), (0.95, "PASS"), (0.949, "FAIL")):
            v = self.assert_verdict(expected, {CAND: {metric: base * factor}})
            m = v["per_metric"][metric]
            self.assertAlmostEqual(m["ab_reg_pct_median"], (1 - factor) * 100, places=4)
            self.assertAlmostEqual(m["ab_signed_pct_median"], (factor - 1) * 100, places=4)
            self.assertIsNone(m["ab_delta_ns_median"])
        v = self.assert_verdict("INCONCLUSIVE", {CAND: {metric: swing(base * 0.96, base * 0.94)}})
        m = v["per_metric"][metric]
        self.assertAlmostEqual(m["ab_reg_pct_ci95"][0], -m["ab_signed_pct_ci95"][1])

    def test_idle_ab_uses_the_larger_of_5_percent_and_25_ns(self):
        for metric, limit in (("collect_idle_0_ns", 125.0), ("collect_idle_16_ns", 5250.0)):
            self.assert_verdict("PASS", {CAND: {metric: limit}})
            v = self.assert_verdict("FAIL", {CAND: {metric: limit + 1}})
            self.assertAlmostEqual(v["per_metric"][metric]["ab_excess_ns_median"], 1.0)
            self.assert_verdict("INCONCLUSIVE", {CAND: {metric: swing(limit - 5, limit + 5)}})

    # A/A bands ---------------------------------------------------------------

    def test_aa_bands(self):
        metric = "empty_take_ns"
        for factor, status in ((1.02, "IDEAL"), (0.98, "IDEAL"), (1.021, "CONDITIONAL"),
                               (1.05, "CONDITIONAL"), (0.95, "CONDITIONAL"), (1.051, "INVALID")):
            v = self.assert_verdict("INVALID" if status == "INVALID" else "PASS",
                                    {AA: {metric: 20.0 * factor}})
            self.assertEqual(v["per_metric"][metric]["aa_status"], status, factor)
            self.assertEqual(bool(v["aa_conditional"]), status == "CONDITIONAL")
            self.assertEqual(bool(v["aa_offenders"]), status == "INVALID")

    def test_aa_conditional_is_decided_by_ab(self):
        aa = {"empty_take_ns": 20.7}
        for value, expected in ((20.4, "PASS"), (22.0, "FAIL"), (swing(20.0, 22.0), "INCONCLUSIVE")):
            v = self.assert_verdict(expected, {AA: aa, CAND: {"empty_take_ns": value}})
            self.assertEqual(v["per_metric"]["empty_take_ns"]["aa_status"], "CONDITIONAL")

    def test_aa_invalid_metric_is_not_judged(self):
        v = self.assert_verdict("INVALID", {AA: {"empty_take_ns": 25.0}, CAND: {"empty_take_ns": 50.0}})
        m = v["per_metric"]["empty_take_ns"]
        self.assertEqual((m["ab_verdict"], m["metric_verdict"]), ("NOT_JUDGED", "INVALID"))
        self.assertFalse(v["fail_reasons"])

    def test_idle_aa_floors(self):
        judge = pv.judge_aa
        small, large = pv.METRIC_BY_KEY["collect_idle_0_ns"], pv.METRIC_BY_KEY["collect_idle_16_ns"]
        # At 100 ns both percentages are below 10 ns, so there is no conditional band.
        self.assertEqual(judge(small, 100.0, 110.0), "IDEAL")
        self.assertEqual(judge(small, 100.0, 110.1), "INVALID")
        self.assertEqual(judge(large, 5000.0, 5100.0), "IDEAL")
        self.assertEqual(judge(large, 5000.0, 4899.0), "CONDITIONAL")
        self.assertEqual(judge(large, 5000.0, 5250.0), "CONDITIONAL")
        self.assertEqual(judge(large, 5000.0, 5251.0), "INVALID")

    # Bootstrap ---------------------------------------------------------------

    def test_bootstrap_is_deterministic(self):
        metric = pv.METRIC_BY_KEY["empty_take_ns"]
        base = [20.0 + (i * 7 % 11) / 10.0 for i in range(30)]
        cand = [20.5 + (i * 5 % 13) / 10.0 for i in range(30)]
        first = pv.paired_bootstrap(base, cand, metric)
        pv._resample_getters.cache_clear()
        self.assertEqual(first, pv.paired_bootstrap(base, cand, metric))
        self.assertNotEqual(first, pv.paired_bootstrap(base, cand, metric, seed=1))
        self.assertEqual(len(pv._bootstrap_medians(base, cand, pv.DEFAULT_BOOTSTRAP_RESAMPLES, 1)), 10000)
        lo, hi = first["reg_pct"]["ci95"]
        self.assertLess(lo, first["reg_pct"]["point"])
        self.assertGreater(hi, first["reg_pct"]["point"])

    def test_rounds_are_paired_by_number(self):
        # Both versions drift by 60%, the candidate is always 1% slower. Only
        # pairing by round sees that; the file order must not matter.
        def drift(rnd):
            return 20.0 * (1 + 0.02 * rnd)

        slower = {CAND: {"empty_take_ns": lambda r: 1.01 * drift(r)},
                  BASE: {"empty_take_ns": drift}, AA: {"empty_take_ns": drift}}
        v = self.assert_verdict("PASS", slower)
        ci = v["per_metric"]["empty_take_ns"]["ab_reg_pct_ci95"]
        for bound in ci:
            self.assertAlmostEqual(bound, 1.0, places=4)
        lines = self.read("raw_runs.txt").splitlines()
        save(self.path("raw_runs.txt"), "\n".join(reversed(lines)) + "\n")
        run(VERDICT, "--overwrite-verdict", self.tmp)
        self.assertEqual(load(self.path("verdict.json"))["per_metric"]["empty_take_ns"]["ab_reg_pct_ci95"], ci)
        # The same values assigned to other rounds are a different experiment.
        slower[CAND] = {"empty_take_ns": lambda r: 1.01 * drift(31 - r)}
        self.assert_verdict("INCONCLUSIVE", slower)

    # Metrics outside the gates -----------------------------------------------

    def test_observed_and_tail_metrics_never_gate(self):
        worse = {k: DEFAULTS[k] * 3 for k in DEFAULTS
                 if k == "control_collect_us" or k.split("_")[-2] in ("p99", "p999", "max")}
        self.assertEqual(len(worse), 7)
        v = self.assert_verdict("PASS", {AA: {k: x / 2 for k, x in worse.items()}, CAND: worse})
        self.assertFalse(set(worse) & set(v["per_metric"]))
        self.assertEqual(v["reported_metrics"]["control_collect_us"]["role"], "OBSERVE")
        self.assertEqual(v["reported_metrics"]["latency_spin_max_us"]["role"], "REPORT_ONLY")
        self.assertEqual(v["reported_metrics"]["latency_futex_p999_us"]["medians"][CAND], 120.0)
        self.assertEqual(self.rows(metric="control_collect_us", version=CAND)[0]["verdict"], "OBSERVE")
        self.assertEqual(self.rows(metric="latency_futex_max_us", version=CAND)[0]["verdict"], "REPORT_ONLY")
        self.assertIn("Tail latencies", self.read("summary.txt"))

    def test_throughput_delivery_stats(self):
        v = self.assert_verdict("PASS", {CAND: {"_delivery": {"1p_4s_64B": (1000, 0.5, 3, 7, 3600)}}})
        stats = v["per_metric"]["throughput_1p_4s_64B"]["throughput"][CAND]
        self.assertEqual(stats, {
            "publishers": 1, "subscribers": 4, "delivered_per_sec_median": 7200.0,
            "delivery_ratio_median": 0.9, "partial_median": 7, "partial_total": 210,
            "retries_median": 3, "retries_total": 90})
        row = self.rows(metric="throughput_1p_4s_64B", version=CAND)[0]
        self.assertEqual((row["delivery_ratio_median"], row["partial_total"]), ("0.9", "210"))
        raw = self.rows("raw.csv", metric="throughput_1p_4s_64B.delivered_per_sec", version=CAND)
        self.assertEqual([float(r["value"]) for r in raw], [7200.0] * 30)
        self.assertIn("ratio=0.9000", self.read("summary.txt"))

    def test_oversubscription_groups(self):
        v = self.assert_verdict("FAIL", {CAND: {"throughput_4p_4s_64B": 1000.0}}, cpu_count=3)
        over = {k for k, m in v["per_metric"].items() if m["oversubscribed"]}
        self.assertEqual(over, {"throughput_" + n for n, (p, s) in THROUGHPUT.items() if p + s > 3})
        self.assertEqual(v["per_metric"]["throughput_4p_4s_64B"]["participants"], 8)
        self.assertEqual(v["per_metric"]["throughput_1p_4s_64B"]["participants"], 5)
        self.assertEqual(v["per_metric"]["latency_spin_p50_us"]["participants"], 2)
        self.assertEqual((v["non_oversubscribed_verdict"], v["oversubscribed_verdict"]), ("PASS", "FAIL"))
        plain, _, rest = self.read("summary.txt").partition("OVERSUBSCRIBED")
        self.assertIn("throughput_1p_1s_64B", plain)
        self.assertNotIn("throughput_4p_4s_64B", plain)
        self.assertIn("throughput_4p_4s_64B", rest)
        v = self.assert_verdict("PASS", {}, cpu_count=8)
        self.assertIsNone(v["oversubscribed_verdict"])

    # Bad data ----------------------------------------------------------------

    def test_participant_mismatch_is_an_error(self):
        v = self.assert_verdict("ERROR", {CAND: {"_participants": {"4p_4s_64B": (1, 4)}}})
        self.assertIn("publishers=1, subscribers=4", v["errors"][0])
        self.assertEqual(v["per_metric"]["throughput_4p_4s_64B"]["metric_verdict"], "ERROR")

    def test_bad_values_are_invalid(self):
        for metric, value in itertools.product(
                ("empty_take_ns", "throughput_1p_1s_64B"), ("nan", "inf", "-inf", "-1.0", "0.0")):
            for label in (BASE, AA, CAND):
                self.assert_verdict("INVALID", {label: {metric: lambda r, x=value: x if r == 3 else 50.0}})
        self.assert_verdict("INVALID", {CAND: {"latency_spin_max_us": "nan"}})
        self.assert_verdict("INVALID", {BASE: {"empty_take_ns": 0.0}, AA: {"empty_take_ns": 0.0}})

    def test_missing_data_is_invalid(self):
        for label in (BASE, AA, CAND):
            self.assert_verdict("INVALID", {label: {"_skip": {"empty_take"}}})
            v = self.assert_verdict("INVALID", {label: {"_skip_rounds": {"latency:spin": {17}}}})
            self.assertIn("29 of 30 rounds", v["invalid_reasons"][0])
        self.assert_verdict("INVALID", {AA: None})
        v = self.assert_verdict("INVALID", {AA: None}, aa=None)
        self.assertNotIn("PASS", {m["metric_verdict"] for m in v["per_metric"].values()})

    def test_unusable_raw_lines_are_errors(self):
        for line in ("not_enough_columns", "31\t%s\tempty_take\t2000000,20" % CAND,
                     "x\t%s\tempty_take\t2000000,20" % CAND, "1\t%s\tempty_take\t2000000,20" % CAND,
                     "1\tstranger\tempty_take\t2000000,20", "1\t%s\tunknown\t1,2" % CAND):
            self.assert_verdict("ERROR", {}, raw_suffix=line + "\n")
        self.assert_verdict("ERROR", {CAND: {"empty_take_ns": "garbage"}})
        self.assert_verdict("ERROR", {}, candidates=())

    # Formal rules, also enforced on the recorded provenance ------------------

    def test_formal_configuration_is_locked(self):
        for change in ({"rounds": 29}, {"bootstrap_resamples": 9999}, {"warmup_rounds": 0},
                       {"policy": {"regress_pct": 50.0}}, {"only_metrics": ["empty_take_ns"]},
                       {"repo_dirty": True}, {"gate_version": 2}):
            self.assert_verdict("ERROR", {}, **change)
            if "gate_version" not in change:
                v = self.assert_verdict("PASS", {}, mode="diagnostic", **change)
                self.assertEqual(v["banner"], "NON-ACCEPTANCE / DIAGNOSTIC")
        self.assert_verdict("ERROR", {HIST: {}}, references=(HIST,))

    def test_formal_needs_complete_provenance(self):
        good = provenance()
        for change in ({"version_shas": dict(good["version_shas"], **{CAND: None})},
                       {"version_shas": dict(good["version_shas"], **{CAND: "HEAD"})},
                       {"version_shas": dict(good["version_shas"], **{AA: "9" * 40})},
                       {"binary_sha256": {}},
                       {"round_schedule": good["round_schedule"][:-1]},
                       {"order_seed": None},
                       {"environment": {}}):
            self.assert_verdict("INVALID", {}, **change)

    def test_only_metrics_limits_what_is_required(self):
        versions = {x: {"_skip": {"control_path", "latency:spin"}} for x in (BASE, AA, CAND)}
        v = self.assert_verdict("PASS", versions, mode="diagnostic", only_metrics=["empty_take_ns"])
        self.assertEqual(list(v["per_metric"]), ["empty_take_ns"])

    def test_reference_never_affects_the_verdict(self):
        hist = {"empty_take_ns": 40.0, "collect_idle_0_ns": "nan", "_skip": {"control_path", "latency:spin"},
                "_participants": {"4p_4s_64B": (1, 4)}}
        v = self.assert_verdict("PASS", {HIST: hist}, mode="diagnostic", references=(HIST,),
                                raw_suffix="1\t%s\tcontrol_path\told_schema\n" % HIST)
        for key in ("errors", "invalid_reasons", "fail_reasons", "inconclusive_reasons"):
            self.assertEqual(v[key], [])
        self.assertEqual(self.rows(metric="empty_take_ns", version=HIST)[0]["verdict"], "REFERENCE_REGRESSED")
        self.assertEqual(v["references"][HIST]["collect_idle_0_ns"]["status"], "REFERENCE_NO_DATA")
        self.assertIn("Reference versions", self.read("summary.txt"))

    def test_multiple_candidates(self):
        v = self.assert_verdict("FAIL", {"cand002": {"empty_take_ns": 30.0}}, candidates=(CAND, "cand002"))
        m = v["per_metric"]["empty_take_ns"]
        self.assertEqual(m["candidate"], "cand002")
        self.assertEqual(m["candidates"][CAND]["metric_verdict"], "PASS")

    def test_guidance_follows_the_escalation_plan(self):
        undecided = {CAND: {"empty_take_ns": swing(20.0, 22.0)}}
        for rounds, expected in ((30, "--target-rounds 60"), (60, "--target-rounds 90"), (90, "not accepted")):
            self.assert_verdict("INCONCLUSIVE", undecided, rounds=rounds)
            self.assertIn(expected, self.read("summary.txt"))

    # Stale results and broken input ------------------------------------------

    def test_existing_verdict_is_not_overwritten(self):
        self.analyze({})
        save(self.path("verdict.json"), '{"verdict": "OLD"}')
        for command in ([SCRIPT, "--analyze-only"], [VERDICT]):
            proc = run(*command, self.tmp)
            self.assertEqual(proc.returncode, 3, proc.stdout + proc.stderr)
            self.assertIn("already exists", proc.stderr)
            self.assertEqual(load(self.path("verdict.json")), {"verdict": "OLD"})
        self.assertEqual(run(VERDICT, self.tmp, "--overwrite-verdict").returncode, 0)
        self.assertEqual(load(self.path("verdict.json"))["verdict"], "PASS")

    def test_unusable_input_exits_with_error(self):
        # 1 and 2 would read as FAIL and INVALID.
        self.assertEqual(run(VERDICT).returncode, 3)
        self.assertEqual(run(VERDICT, self.tmp).returncode, 3)
        for broken in ("{corrupt json", "[]", '{"mode": "formal"}', '{"base_label": "a", "rounds": "many"}'):
            save(self.path("provenance.json"), broken)
            for command in ([SCRIPT, "--analyze-only"], [VERDICT], [ANALYZE]):
                proc = run(*command, self.tmp)
                self.assertEqual(proc.returncode, 3, proc.stdout + proc.stderr)
        self.assertFalse(os.path.exists(self.path("verdict.json")))

    def test_bootstrap_overrides_need_diagnostic_mode(self):
        self.analyze({})
        flags = [VERDICT, self.tmp, "--overwrite-verdict", "--bootstrap-resamples", "500"]
        self.assertEqual(run(*flags).returncode, 3)
        self.assertEqual(run(*flags, "--diagnostic").returncode, 0)
        v = load(self.path("verdict.json"))
        self.assertEqual((v["bootstrap_resamples"], v["formal_acceptance"]), (500, False))

    # analyze-perf.py ---------------------------------------------------------

    def test_analyze_perf_is_always_diagnostic(self):
        self.analyze({})
        self.assertTrue(load(self.path("verdict.json"))["formal_acceptance"])
        proc = run(ANALYZE, self.tmp)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        v = load(self.path("analysis-v3", "verdict.json"))
        self.assertEqual((v["verdict"], v["mode"], v["formal_acceptance"], v["banner"]),
                         ("PASS", "diagnostic", False, "NON-ACCEPTANCE / DIAGNOSTIC"))
        self.assertIn("NON-ACCEPTANCE / DIAGNOSTIC", self.read("analysis-v3", "summary.txt"))
        # The original verdict is untouched, and the new one is protected too.
        self.assertTrue(load(self.path("verdict.json"))["formal_acceptance"])
        self.assertEqual(run(ANALYZE, self.tmp).returncode, 3)

    def test_legacy_v2_data(self):
        old = {"_skip": {"throughput:4p_4s_64B", "throughput:4p_4s_4000B"},
               "_bench": {"1p_4s_64B": "4p_4s_64B", "1p_4s_4000B": "4p_4s_4000B"}}
        meta = {k: v for k, v in provenance().items() if k in (
            "mode", "base_label", "baseline_sha", "candidate_labels", "reference_labels", "aa_label",
            "version_shas", "rounds", "failed", "environment")}
        save(self.path("provenance.json"), dict(meta, aa_max=2.0))
        save(self.path("raw_runs.txt"), raw_lines(30, {BASE: old, AA: old, CAND: old}))
        self.assertEqual(run(SCRIPT, "--analyze-only", self.tmp).returncode, 3)
        self.assertEqual(run(ANALYZE, self.tmp, "--out-dir", self.path("strict")).returncode, 3)

        proc = run(ANALYZE, self.tmp, "--legacy-v2-raw")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        v = load(self.path("analysis-v3", "verdict.json"))
        self.assertFalse(v["formal_acceptance"])
        self.assertIn("throughput_1p_4s_64B", v["per_metric"])
        self.assertNotIn("throughput_4p_4s_64B", v["per_metric"])
        self.assertIn("remapped", " ".join(v["warnings"]))
        limits = " ".join(v["limitations"])
        for text in ("throughput_4p_4s_64B", "not randomized", "warm-up", "seed"):
            self.assertIn(text, limits)


class RoundScheduleTest(unittest.TestCase):
    def test_every_block_is_balanced(self):
        for n, block in ((2, 2), (3, 6), (4, 4), (5, 5)):
            labels = ["v%d" % i for i in range(n)]
            schedule = pv.build_round_schedule(labels, 10 * block, 42)
            for start in range(0, len(schedule), block):
                rounds = schedule[start:start + block]
                for slot in range(n):
                    counts = collections.Counter(r[slot] for r in rounds)
                    self.assertEqual(counts, {x: block // n for x in labels})
            if n == 3:
                self.assertEqual({tuple(r) for r in schedule[:6]}, set(itertools.permutations(labels)))

    def test_seed_and_continuation(self):
        labels = [BASE, CAND, AA]
        short = pv.build_round_schedule(labels, 30, 1)
        self.assertEqual(short, pv.build_round_schedule(labels, 30, 1))
        self.assertNotEqual(short, pv.build_round_schedule(labels, 30, 2))
        self.assertEqual(short, pv.build_round_schedule(labels, 90, 1)[:30])


class CommandLineTest(TempDirTest):
    """Option checks of compare-commits.sh; all fail before anything is built."""

    def rejected(self, message, *args, **env):
        proc = run(SCRIPT, *args, REPO_ROOT, self.path("out"), "HEAD", "HEAD", **env)
        self.assertEqual(proc.returncode, 3, proc.stdout + proc.stderr)
        self.assertIn(message, proc.stderr)

    def test_formal_locks(self):
        self.rejected("ROUNDS >= 30", ROUNDS="29")
        self.rejected("BOOTSTRAP_RESAMPLES >= 10000", BOOTSTRAP_RESAMPLES="9999")
        self.rejected("WARMUP_ROUNDS >= 1", WARMUP_ROUNDS="0")
        self.rejected("--reference is not allowed", "--formal", "--reference", "HEAD")
        self.rejected("--only-metrics is not allowed", "--only-metrics", "empty_take_ns")
        self.rejected("--overwrite-verdict is not allowed", "--overwrite-verdict")
        for name in ("AA_IDEAL_PCT", "AA_INVALID_PCT", "AA_IDLE_NS", "REGRESS_PCT", "IDLE_REGRESS_NS"):
            self.rejected(name + " cannot be set", **{name: "7"})

    def test_bad_settings(self):
        for value in ("abc", "0", "-1", "030", "1.5"):
            self.rejected("ROUNDS must be an integer", ROUNDS=value)
        self.rejected("AA_MAX was replaced", AA_MAX="2")
        self.rejected("unknown metric", "--diagnostic", "--only-metrics", "nope")
        self.rejected("could not convert", "--diagnostic", REGRESS_PCT="lots")
        self.rejected("finite", "--diagnostic", REGRESS_PCT="nan")
        self.rejected("unknown option", "--no-such-option")
        self.rejected("exclude each other", "--formal", "--diagnostic")
        self.rejected("requires --extend-dir", "--target-rounds", "60")


FAKE_BENCHMARKS = {
    "empty_take": 'std::printf("iterations,ns\\n2000000,20.0\\n");',
    "control_path": 'std::printf("c\\ndefault,256,64,10.0,4.0,17.0,0,4.0\\n");',
    "throughput": 'int p=1; for(int i=4;i+1<argc;++i) if(!std::strcmp(argv[i],"--publishers")) '
                  'p=std::atoi(argv[i+1]); int s=std::atoi(argv[1]); '
                  'std::printf("h\\nshm,d,%d,%d,1,0,%s,1000,0.5,2000000,0,0,%d,%d\\n",p,s,argv[3],1000*s,1000*s);',
    "latency": 'std::printf("h\\nshm,%s,64,20000,5.0,12.0,40.0,300.0\\n",argv[3]);',
    "collect_idle": 'std::printf("subscribers,iterations,ns\\n%s,%s,100.0\\n",argv[2],argv[1]);',
}


def make_fake_repo(repo):
    """A git repository with the real harness and fake benchmarks.

    Returns the SHAs of a baseline, a candidate and a commit that does not
    compile; the candidate is checked out.
    """
    for name in HARNESS:
        os.makedirs(os.path.join(repo, os.path.dirname(name)), exist_ok=True)
        shutil.copy2(os.path.join(REPO_ROOT, name), os.path.join(repo, name))
    for name, body in FAKE_BENCHMARKS.items():
        save(os.path.join(repo, "benchmarks", name + "_benchmark.cpp"),
             '#include <cstdio>\n#include <cstdlib>\n#include <cstring>\n#include "shm_pubsub/shm_pubsub.hpp"\n'
             "int main(int argc,char**argv){(void)argc;(void)argv;%s return 0;}\n" % body)

    def git(*args):
        return subprocess.check_output(["git", "-C", repo] + list(args), stderr=subprocess.DEVNULL,
                                       universal_newlines=True).strip()

    def commit(path, content):
        save(os.path.join(repo, path), content)
        git("add", ".")
        git("commit", "-q", "-m", path)
        return git("rev-parse", "HEAD")

    git("init", "-q")
    git("config", "advice.detachedHead", "false")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "Test")
    git("config", "commit.gpgsign", "false")
    header = "include/shm_pubsub/shm_pubsub.hpp"
    base = commit(header, "#pragma once\n#define FAKE 1\n")
    cand = commit(header, "#pragma once\n#define FAKE 2\n")
    broken = commit("benchmarks/empty_take_benchmark.cpp", "not C++\n")
    git("checkout", "-q", cand)
    return base, cand, broken


class EndToEndTest(TempDirTest):
    def setUp(self):
        super().setUp()
        self.repo, self.out = self.path("repo"), self.path("out")
        self.base, self.cand, self.broken = make_fake_repo(self.repo)
        self.script = os.path.join(self.repo, "scripts", "compare-commits.sh")

    def compare(self, *args, **env):
        return run(self.script, *args, CXXFLAGS="-O0 -std=c++11", **env)

    def assert_exit(self, code, proc, message=""):
        self.assertEqual(proc.returncode, code, proc.stdout + proc.stderr)
        self.assertIn(message, proc.stdout + proc.stderr)

    def raw_order(self):
        """Version order per round as found in raw_runs.txt."""
        order = collections.OrderedDict()
        for line in self.read("out", "raw_runs.txt").splitlines():
            rnd, label = line.split("\t")[:2]
            if label not in order.setdefault(int(rnd), []):
                order[int(rnd)].append(label)
        return order

    def test_formal_run_and_escalation(self):
        self.assert_exit(0, self.compare(self.repo, self.out, self.base, self.cand))
        prov = load(self.path("out", "provenance.json"))
        verdict = load(self.path("out", "verdict.json"))
        self.assertTrue(verdict["formal_acceptance"])
        self.assertEqual((prov["gate_version"], prov["mode"], prov["rounds"], prov["warmup_rounds"]),
                         (3, "formal", 30, 1))
        self.assertEqual((prov["order_seed"], prov["bootstrap_resamples"]), (20261230, 10000))
        self.assertEqual(prov["baseline_sha"], self.base)
        self.assertEqual(prov["version_shas"][prov["candidate_labels"][0]], self.cand)
        self.assertEqual(set(prov["binary_sha256"]), set(prov["labels"]))
        for hashes in list(prov["binary_sha256"].values()) + [prov["harness_sha256"]]:
            self.assertTrue(all(len(h) == 64 for h in hashes.values()))
        for key in ("cpus", "loadavg", "irq", "scheduler", "thermal", "power_supply", "virtualization",
                    "cpu_count", "pinned_cpu", "pinned_all_cpus", "p_cores", "e_cores", "no_turbo"):
            self.assertIn(key, prov["environment"])
        # Measured exactly in the recorded order; the warm-up left no rows.
        order = self.raw_order()
        self.assertEqual(list(order), list(range(1, 31)))
        self.assertEqual(list(order.values()), prov["round_schedule"])
        raw_before = self.read("out", "raw_runs.txt")
        self.assertRegex(raw_before, r"throughput:4p_4s_64B\t.*shm,d,4,4,")
        self.assertRegex(raw_before, r"throughput:1p_4s_64B\t.*shm,d,1,4,")

        # A finished directory is never reused, only extended.
        self.assert_exit(3, self.compare(self.repo, self.out, self.base, self.cand), "already exists")
        extend = ("--extend-dir", self.out, "--target-rounds")
        self.assert_exit(3, self.compare("--extend-dir", self.out), "requires --target-rounds")
        self.assert_exit(3, self.compare(*extend, "30"), "must exceed")
        self.assert_exit(3, self.compare(*extend, "45"), "must be one of")
        self.assert_exit(3, self.compare("--diagnostic", *extend, "60"), "mode cannot be changed")
        self.assert_exit(3, self.compare(*extend, "60", ORDER_SEED="5"), "differs from the recorded")
        self.assert_exit(3, self.compare(*extend, "60", self.repo, self.base, self.broken),
                         "not the recorded commit")
        binary = os.path.join(prov["build_dir"], "bin", prov["base_label"], "latency_benchmark")
        with open(binary, "ab") as fh:
            fh.write(b"x")
        self.assert_exit(3, self.compare(*extend, "60"), "SHA-256")
        with open(binary, "rb+") as fh:
            fh.truncate(os.path.getsize(binary) - 1)
        self.assertEqual(self.read("out", "raw_runs.txt"), raw_before)
        self.assertEqual(load(self.path("out", "verdict.json")), verdict)

        # Formal escalation refuses non-INCONCLUSIVE verdicts (guards against optional stopping / p-hacking).
        self.assert_exit(3, self.compare(*extend, "60"), "only allowed when the current verdict is INCONCLUSIVE")

        # Mark the recorded verdict INCONCLUSIVE before each escalation step to verify 30 -> 60 -> 90.
        for before, target in ((30, 60), (60, 90)):
            vp = self.path("out", "verdict.json")
            vdoc = load(vp)
            vdoc["verdict"] = "INCONCLUSIVE"
            vdoc["exit_code"] = 4
            vdoc["formal_acceptance"] = False
            with open(vp, "w", encoding="utf-8") as fh:
                json.dump(vdoc, fh)
            proc = self.compare(*extend, str(target), self.repo, self.base, self.cand)
            self.assert_exit(0, proc)
            now = load(self.path("out", "provenance.json"))
            self.assertEqual(now["rounds"], target)
            self.assertEqual(now["round_schedule"][:before], prov["round_schedule"])
            self.assertEqual(list(self.raw_order().values()), now["round_schedule"])
            self.assertTrue(self.read("out", "raw_runs.txt").startswith(raw_before))
            step = now["escalations"][-1]
            self.assertEqual((step["from_rounds"], step["to_rounds"], step["previous_verdict"]),
                             (before, target, "INCONCLUSIVE"))
            self.assertEqual(load(self.path("out", step["verdict_backup"]))["rounds"], before)
            self.assertEqual(load(self.path("out", "verdict.json"))["rounds"], target)
            prov, raw_before = now, self.read("out", "raw_runs.txt")
        self.assertEqual(len(prov["escalations"]), 2)
        self.assert_exit(3, self.compare(*extend, "90"), "must exceed")

    def test_formal_rejections_and_fresh_builds(self):
        # A failed build must not fall back to binaries of an earlier run.
        for expected in (1, 2):
            self.assert_exit(3, self.compare(self.repo, self.out, self.base, self.broken), "compilation failed")
            self.assertEqual(len([d for d in os.listdir(self.out) if d.startswith("build.")]), expected)
            self.assertFalse(os.path.exists(self.path("out", "verdict.json")))
        self.assert_exit(3, self.compare(self.repo, self.out, self.base, self.repo), "rejects directory path")
        with open(os.path.join(self.repo, "include", "shm_pubsub", "shm_pubsub.hpp"), "a") as fh:
            fh.write("// dirty\n")
        self.assert_exit(3, self.compare(self.repo, self.out, self.base, self.cand), "dirty working tree")

    def test_dirty_harness_is_rejected(self):
        # The harness may live in another checkout than the measured repository.
        other = self.path("other")
        subprocess.check_call(["git", "clone", "-q", self.repo, other], stderr=subprocess.DEVNULL)
        for name in HARNESS + ["benchmarks/collect_idle_benchmark.cpp"]:
            path = os.path.join(other, name)
            with open(path, "a") as fh:
                fh.write("\n")
            proc = run(os.path.join(other, "scripts", "compare-commits.sh"),
                       self.repo, self.out, self.base, self.cand)
            self.assert_exit(3, proc, "uncommitted changes to the harness")
            shutil.copy2(os.path.join(self.repo, name), path)

    def test_diagnostic_run(self):
        # The reference reports the wrong participants and must not matter.
        with open(os.path.join(self.repo, "include", "shm_pubsub", "shm_pubsub.hpp"), "a") as fh:
            fh.write("// dirty\n")
        args = ("--diagnostic", "--reference", self.base, "--order-seed", "9",
                "--only-metrics", "empty_take_ns,throughput_4p_4s_64B", self.repo, self.out, self.base, self.repo)
        env = dict(ROUNDS="4", WARMUP_ROUNDS="0", REGRESS_PCT="7", BOOTSTRAP_RESAMPLES="200", ALL_CPUS="0")
        self.assert_exit(0, self.compare(*args, **env), "NON-ACCEPTANCE / DIAGNOSTIC")
        v = load(self.path("out", "verdict.json"))
        self.assertFalse(v["formal_acceptance"])
        self.assertEqual(v["banner"], "NON-ACCEPTANCE / DIAGNOSTIC")
        self.assertEqual(set(v["per_metric"]), {"empty_take_ns", "throughput_4p_4s_64B"})
        self.assertEqual(v["policy"]["regress_pct"], 7.0)
        # ALL_CPUS decides oversubscription, not the size of the machine.
        self.assertTrue(v["per_metric"]["throughput_4p_4s_64B"]["oversubscribed"])
        prov = load(self.path("out", "provenance.json"))
        self.assertEqual((prov["order_seed"], len(prov["labels"]), prov["repo_dirty"]), (9, 4, True))
        self.assertEqual({line.split("\t")[2] for line in self.read("out", "raw_runs.txt").splitlines()},
                         {"empty_take", "throughput:4p_4s_64B"})
        self.assert_exit(3, self.compare(*args, **env), "already exists")
        self.assert_exit(0, self.compare("--overwrite-verdict", *args, **env))
        # Diagnostic runs may be extended to any number of rounds.
        self.assert_exit(0, self.compare("--diagnostic", "--extend-dir", self.out, "--target-rounds", "5"))
        self.assertEqual(load(self.path("out", "verdict.json"))["rounds"], 5)

    def test_failing_benchmark_is_an_error(self):
        source = os.path.join(self.repo, "benchmarks", "latency_benchmark.cpp")
        with open(source) as fh:
            text = fh.read()
        save(source, text.replace("return 0;", "return 5;"))
        proc = self.compare("--diagnostic", self.repo, self.out, self.base, self.repo, ROUNDS="1")
        self.assert_exit(3, proc, "exited with 5")
        self.assertEqual(load(self.path("out", "verdict.json"))["verdict"], "ERROR")
        self.assert_exit(3, self.compare("--diagnostic", "--extend-dir", self.out, "--target-rounds", "2"),
                         "a benchmark failed")


class EnvironmentCheckTest(TempDirTest):
    def check(self, **env):
        proc = run(ENV_CHECK, "--json", "--sysroot", self.tmp, **env)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads(proc.stdout)

    def machine(self, cores, allowed, governor="performance", load="0.10", **files):
        """cores: list of sibling tuples, or {tuple: cpu_capacity}."""
        for i, siblings in enumerate(cores):
            for cpu in siblings:
                base = "sys/devices/system/cpu/cpu%d/" % cpu
                save(self.path(base + "topology/physical_package_id"), "0\n")
                save(self.path(base + "topology/core_id"), "%d\n" % i)
                save(self.path(base + "topology/thread_siblings_list"), ",".join(map(str, siblings)) + "\n")
                save(self.path(base + "cpufreq/scaling_governor"), governor + "\n")
                if isinstance(cores, dict):
                    save(self.path(base + "cpu_capacity"), "%d\n" % cores[siblings])
        save(self.path("proc/self/status"), "Name:\tx\nCpus_allowed_list:\t%s\n" % allowed)
        save(self.path("proc/loadavg"), "%s 0.1 0.1 1/100 1\n" % load)
        for path, content in files.items():
            save(self.path(path.replace("__", "/")), content + "\n")

    def hybrid(self, **kwargs):
        """i9-13900H: six P-cores with SMT (0-11) and eight E-cores (12-19)."""
        self.machine([(2 * i, 2 * i + 1) for i in range(6)] + [(c,) for c in range(12, 20)], "0-19",
                     sys__devices__cpu_core__cpus="0-11", sys__devices__cpu_atom__cpus="12-19", **kwargs)

    def test_runs_on_this_machine(self):
        proc = run(ENV_CHECK)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("allowed CPUs", proc.stdout)
        proc = run(ENV_CHECK, "--json")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        doc = json.loads(proc.stdout)
        for key in ("cpus", "selected", "recommended", "warnings", "loadavg", "irq", "scheduler"):
            self.assertIn(key, doc)

    def test_hybrid_x86(self):
        self.hybrid()
        doc = self.check()
        rec = doc["recommended"]
        self.assertEqual((rec["CPU"], rec["SUB_CPU"], rec["ALL_CPUS"], rec["core_type"]),
                         ("2", "4", "0,2,4,6,8,10", "P"))
        self.assertIn("4P4S needs 8", " ".join(rec["notes"]))
        self.assertIn("core type E has more physical cores (8)", " ".join(rec["notes"]))
        # The defaults, CPU 0 and 1, are one physical core.
        text = "\n".join(doc["warnings"])
        self.assertIn("CPU=0 and SUB_CPU=1 are SMT siblings", text)
        self.assertIn("ALL_CPUS mixes core types: E, P", text)
        # Following the advice leaves only the oversubscription warning.
        doc = self.check(CPU=rec["CPU"], SUB_CPU=rec["SUB_CPU"], ALL_CPUS=rec["ALL_CPUS"])
        self.assertEqual(doc["warnings"], ["4P4S runs 8 threads on 6 CPUs (oversubscribed)"])

    def test_big_little_arm(self):
        # Big cores are neither contiguous nor numbered last.
        self.machine({(0,): 400, (1,): 1024, (2,): 400, (3,): 1024, (4,): 400, (5,): 1024}, "0-5")
        rec = self.check()["recommended"]
        self.assertEqual((rec["CPU"], rec["SUB_CPU"], rec["ALL_CPUS"]), ("1", "3", "1,3,5"))

    def test_recommendation_respects_allowed_cpus(self):
        self.hybrid()
        save(self.path("proc/self/status"), "Cpus_allowed_list:\t1,3,12-13\n")
        rec = self.check()["recommended"]
        # CPU 1 shares its core with CPU 0, where interrupts land: used last.
        self.assertEqual((rec["CPU"], rec["SUB_CPU"], rec["ALL_CPUS"]), ("3", "1", "1,3"))
        proc = run(ENV_CHECK, "--sysroot", self.tmp, CPU="0")
        self.assertEqual(proc.returncode, 3)
        self.assertIn("not in Cpus_allowed_list", proc.stderr)

    def test_environment_warnings(self):
        self.hybrid(governor="powersave", load="9.50",
                    sys__class__power_supply__BAT0__type="Battery",
                    sys__class__power_supply__BAT0__status="Discharging",
                    sys__class__thermal__thermal_zone0__type="x86_pkg_temp",
                    sys__class__thermal__thermal_zone0__temp="93000",
                    sys__class__dmi__id__product_name="KVM")
        text = "\n".join(self.check()["warnings"])
        for expected in ("battery", "powersave", "load average: 9.50", "93 C", "virtual machine"):
            self.assertIn(expected, text)


if __name__ == "__main__":
    unittest.main(verbosity=2)
