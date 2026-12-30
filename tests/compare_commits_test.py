#!/usr/bin/env python3
"""Automated tests for scripts/compare-commits.sh verdict engine, provenance,
fresh-build isolation, dirty-tree rejection, and historical-version isolation.
"""
import csv
import json
import os
import shutil
import subprocess
import tempfile
import unittest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SCRIPT = os.path.join(REPO_ROOT, "scripts", "compare-commits.sh")


def make_raw_lines(rounds, versions_data):
    """Build raw_runs.txt lines from a dict: label -> metric_overrides."""
    defaults = {
        "empty_take_ns": 20.0,
        "control_ctor_dtor_us": 4.0,
        "control_recover_us": 17.0,
        "control_collect_us": 4.0,
        "throughput_1p_1s_64B": 2000000.0,
        "throughput_4p_4s_64B": 900000.0,
        "throughput_1p_1s_4000B": 2000000.0,
        "throughput_4p_4s_4000B": 900000.0,
        "throughput_2p_2s_64B_batch2": 2200000.0,
        "latency_futex_p50_us": 5.0,
        "latency_futex_p99_us": 12.0,
        "latency_spin_p50_us": 0.7,
        "latency_spin_p99_us": 2.0,
        "collect_idle_0_ns": 100.0,
        "collect_idle_1_ns": 400.0,
        "collect_idle_16_ns": 5000.0,
    }
    lines = []
    for rnd in range(1, rounds + 1):
        for label, overrides in versions_data.items():
            m = dict(defaults)
            m.update(overrides)
            skip = set(m.pop("_skip_keys", ()))
            skip_rounds = m.pop("_skip_rounds", {})
            if "empty_take" not in skip and rnd not in skip_rounds.get("empty_take", ()):
                lines.append(f"{rnd}\t{label}\tempty_take\titerations,ns_per_call;2000000,{m['empty_take_ns']}")
            if "control_path" not in skip and rnd not in skip_rounds.get("control_path", ()):
                lines.append(
                    f"{rnd}\t{label}\tcontrol_path\tconfig,blocks,size,create_us,ctor_us,recover_us,x,collect_us;"
                    f"default,256,64,10.0,{m['control_ctor_dtor_us']},{m['control_recover_us']},0.0,{m['control_collect_us']}"
                )
            for k in ("1p_1s_64B", "4p_4s_64B", "1p_1s_4000B", "4p_4s_4000B", "2p_2s_64B_batch2"):
                key = f"throughput:{k}"
                if key not in skip and rnd not in skip_rounds.get(key, ()):
                    lines.append(
                        f"{rnd}\t{label}\t{key}\thdr;shm,1,1,64,1000,0,1000,1000,0.5,{m['throughput_' + k]}"
                    )
            for mode in ("futex", "spin"):
                key = f"latency:{mode}"
                if key not in skip and rnd not in skip_rounds.get(key, ()):
                    lines.append(
                        f"{rnd}\t{label}\t{key}\thdr;shm,20000,64,{mode},{m[f'latency_{mode}_p50_us']},{m[f'latency_{mode}_p99_us']}"
                    )
            for n in (0, 1, 16):
                key = f"collect_idle:{n}"
                if key not in skip and rnd not in skip_rounds.get(key, ()):
                    lines.append(
                        f"{rnd}\t{label}\t{key}\tsubscribers,iterations,ns_per_call;{n},10000,{m[f'collect_idle_{n}_ns']}"
                    )
    return "\n".join(lines) + "\n"


def run_analyze(tmpdir, raw_text, *, mode="formal", base_label="base001",
                candidate_labels=("cand001",), reference_labels=(), aa_label="base001-AA",
                rounds=5, aa_max=2.0, failed=0):
    meta = {
        "mode": mode,
        "base_label": base_label,
        "baseline_sha": "1111111111111111111111111111111111111111",
        "candidate_labels": list(candidate_labels),
        "reference_labels": list(reference_labels),
        "aa_label": aa_label,
        "version_shas": {
            base_label: "1111111111111111111111111111111111111111",
            **{c: "2222222222222222222222222222222222222222" for c in candidate_labels},
            **{r: "3333333333333333333333333333333333333333" for r in reference_labels},
        },
        "rounds": rounds,
        "aa_max": aa_max,
        "failed": failed,
        "compiler": "g++",
        "compiler_version": "g++ (test)",
        "build_flags": "-O3",
        "build_dir": os.path.join(tmpdir, "build.fake"),
        "cpu": "0",
        "sub_cpu": "1",
        "environment": {
            "arch": "x86_64",
            "kernel": "Linux test",
            "virtualization": "bare-metal",
            "cpu_model": "Test CPU",
        },
    }
    with open(os.path.join(tmpdir, "provenance.json"), "w", encoding="utf-8") as fh:
        json.dump(meta, fh)
    with open(os.path.join(tmpdir, "raw_runs.txt"), "w", encoding="utf-8") as fh:
        fh.write(raw_text)
    proc = subprocess.run(
        [SCRIPT, "--analyze-only", tmpdir],
        capture_output=True,
        text=True,
    )
    verdict_path = os.path.join(tmpdir, "verdict.json")
    verdict = None
    if os.path.isfile(verdict_path):
        with open(verdict_path, "r", encoding="utf-8") as fh:
            verdict = json.load(fh)
    return proc, verdict


def make_fake_repo(repo_dir):
    """Create a tiny valid git repo with minimal fast-compiling mock benchmarks."""
    os.makedirs(os.path.join(repo_dir, "include", "shm_pubsub"), exist_ok=True)
    os.makedirs(os.path.join(repo_dir, "benchmarks"), exist_ok=True)
    os.makedirs(os.path.join(repo_dir, "scripts"), exist_ok=True)
    shutil.copy2(SCRIPT, os.path.join(repo_dir, "scripts", "compare-commits.sh"))

    with open(os.path.join(repo_dir, "include", "shm_pubsub", "shm_pubsub.hpp"), "w") as fh:
        fh.write("#pragma once\n#define FAKE_SHM_VER 1\n")

    bench_sources = {
        "empty_take_benchmark.cpp": '#include <cstdio>\n#include "shm_pubsub/shm_pubsub.hpp"\nint main(){std::printf("iterations,ns_per_call\\n2000000,20.0\\n");return 0;}\n',
        "control_path_benchmark.cpp": '#include <cstdio>\n#include "shm_pubsub/shm_pubsub.hpp"\nint main(){std::printf("c,b,s,cr,ct,rc,x,cl\\ndefault,256,64,10.0,4.0,17.0,0.0,4.0\\n");return 0;}\n',
        "throughput_benchmark.cpp": '#include <cstdio>\n#include "shm_pubsub/shm_pubsub.hpp"\nint main(){std::printf("h\\nshm,1,1,64,1000,0,1000,1000,0.5,2000000.0\\n");return 0;}\n',
        "latency_benchmark.cpp": '#include <cstdio>\n#include "shm_pubsub/shm_pubsub.hpp"\nint main(){std::printf("h\\nshm,20000,64,m,5.0,12.0\\n");return 0;}\n',
        "collect_idle_benchmark.cpp": '#include <cstdio>\n#include <cstdlib>\n#include "shm_pubsub/shm_pubsub.hpp"\nint main(int argc,char**argv){long n=argc>2?std::strtol(argv[2],0,10):0;std::printf("subscribers,iterations,ns_per_call\\n%ld,10000,100.0\\n",n);return 0;}\n',
    }
    for name, src in bench_sources.items():
        with open(os.path.join(repo_dir, "benchmarks", name), "w") as fh:
            fh.write(src)

    def git(*args):
        subprocess.run(["git", "-C", repo_dir, *args], check=True, capture_output=True)

    git("init", "-q")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "Test")
    git("add", ".")
    git("commit", "-q", "-m", "base")
    base_sha = subprocess.check_output(["git", "-C", repo_dir, "rev-parse", "HEAD"], text=True).strip()

    # Commit 2: clean candidate
    with open(os.path.join(repo_dir, "include", "shm_pubsub", "shm_pubsub.hpp"), "w") as fh:
        fh.write("#pragma once\n#define FAKE_SHM_VER 2\n")
    git("commit", "-q", "-am", "candidate")
    cand_sha = subprocess.check_output(["git", "-C", repo_dir, "rev-parse", "HEAD"], text=True).strip()

    # Commit 3: broken compile
    with open(os.path.join(repo_dir, "benchmarks", "empty_take_benchmark.cpp"), "w") as fh:
        fh.write("THIS IS NOT VALID C++ AT ALL;\n")
    git("commit", "-q", "-am", "broken")
    broken_sha = subprocess.check_output(["git", "-C", repo_dir, "rev-parse", "HEAD"], text=True).strip()

    # Return HEAD to clean candidate
    git("checkout", "-q", cand_sha)
    return base_sha, cand_sha, broken_sha


class CompareCommitsVerdictTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="compare_commits_test_")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_pass_verdict_and_idle_25ns_floor(self):
        # collect_idle_0_ns goes 100 -> 124 (+24%, but +24 ns <= 25 ns floor) => PASS
        raw = make_raw_lines(5, {
            "base001": {},
            "base001-AA": {"empty_take_ns": 20.2},  # +1.0% <= 2%
            "cand001": {"empty_take_ns": 20.8, "collect_idle_0_ns": 124.0},
        })
        proc, v = run_analyze(self.tmp, raw)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "PASS")
        self.assertEqual(v["exit_code"], 0)
        self.assertTrue(v["formal_acceptance"])

    def test_fail_data_path_regression(self):
        raw = make_raw_lines(5, {
            "base001": {},
            "base001-AA": {},
            "cand001": {"throughput_1p_1s_64B": 1800000.0},  # -10% > 5%
        })
        proc, v = run_analyze(self.tmp, raw)
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "FAIL")
        self.assertEqual(v["exit_code"], 1)

    def test_fail_idle_collect_regression(self):
        raw = make_raw_lines(5, {
            "base001": {},
            "base001-AA": {},
            "cand001": {"collect_idle_0_ns": 126.0},  # +26 ns > max(5 ns, 25 ns)
        })
        proc, v = run_analyze(self.tmp, raw)
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "FAIL")

    def test_invalid_aa_exceeded(self):
        raw = make_raw_lines(5, {
            "base001": {},
            "base001-AA": {"empty_take_ns": 21.0},  # +5% > 2% A/A limit
            "cand001": {},
        })
        proc, v = run_analyze(self.tmp, raw)
        self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "INVALID")
        self.assertTrue(v["aa_offenders"])

    def test_invalid_missing_metric(self):
        raw = make_raw_lines(5, {
            "base001": {},
            "base001-AA": {},
            "cand001": {"_skip_keys": {"empty_take"}},
        })
        proc, v = run_analyze(self.tmp, raw)
        self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "INVALID")

    def test_invalid_insufficient_samples(self):
        raw = make_raw_lines(5, {
            "base001": {},
            "base001-AA": {},
            "cand001": {"_skip_rounds": {"empty_take": {5}}},  # 4 of 5 rounds
        })
        proc, v = run_analyze(self.tmp, raw)
        self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "INVALID")

    def test_invalid_nan_and_inf(self):
        for bad in ("nan", "inf", "-inf"):
            sub = tempfile.mkdtemp(dir=self.tmp)
            raw = make_raw_lines(3, {
                "base001": {},
                "base001-AA": {},
                "cand001": {"empty_take_ns": bad},
            })
            proc, v = run_analyze(sub, raw, rounds=3)
            self.assertEqual(proc.returncode, 2, f"bad={bad}: {proc.stdout}")
            self.assertEqual(v["verdict"], "INVALID")

    def test_invalid_nonpositive_baseline(self):
        raw = make_raw_lines(3, {
            "base001": {"empty_take_ns": 0.0},
            "base001-AA": {"empty_take_ns": 0.0},
            "cand001": {"empty_take_ns": 1.0},
        })
        proc, v = run_analyze(self.tmp, raw, rounds=3)
        self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "INVALID")

    def test_invalid_missing_aa_control(self):
        raw = make_raw_lines(3, {
            "base001": {},
            "cand001": {},
        })
        proc, v = run_analyze(self.tmp, raw, rounds=3, aa_label=None)
        self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "INVALID")

    def test_error_measurement_failed(self):
        raw = make_raw_lines(3, {
            "base001": {},
            "base001-AA": {},
            "cand001": {},
        })
        proc, v = run_analyze(self.tmp, raw, rounds=3, failed=1)
        self.assertEqual(proc.returncode, 3, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "ERROR")

    def test_error_malformed_raw_line(self):
        raw = make_raw_lines(3, {
            "base001": {},
            "base001-AA": {},
            "cand001": {},
        }) + "not_enough_columns\n"
        proc, v = run_analyze(self.tmp, raw, rounds=3)
        self.assertEqual(proc.returncode, 3, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "ERROR")

    def test_priority_error_over_invalid_and_fail(self):
        raw = make_raw_lines(3, {
            "base001": {},
            "base001-AA": {"empty_take_ns": 25.0},  # INVALID A/A
            "cand001": {"empty_take_ns": 50.0},     # FAIL regression
        })
        proc, v = run_analyze(self.tmp, raw, rounds=3, failed=1)  # ERROR
        self.assertEqual(proc.returncode, 3, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "ERROR")
        self.assertTrue(v["errors"])
        self.assertTrue(v["invalid_reasons"])
        self.assertTrue(v["fail_reasons"])

    def test_priority_invalid_over_fail(self):
        raw = make_raw_lines(3, {
            "base001": {},
            "base001-AA": {"empty_take_ns": 25.0},  # INVALID A/A
            "cand001": {"empty_take_ns": 50.0},     # FAIL regression
        })
        proc, v = run_analyze(self.tmp, raw, rounds=3)
        self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "INVALID")
        self.assertTrue(v["fail_reasons"])

    def test_historical_reference_version_isolation(self):
        # Historical reference regresses massively (+100%) and has NaN, yet candidate passes => PASS (0)
        raw = make_raw_lines(3, {
            "base001": {},
            "base001-AA": {},
            "cand001": {},
            "hist001": {"empty_take_ns": 40.0, "collect_idle_0_ns": "nan"},
        })
        proc, v = run_analyze(self.tmp, raw, rounds=3, reference_labels=("hist001",))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "PASS")
        with open(os.path.join(self.tmp, "summary.csv"), "r", encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        hist_empty = [r for r in rows if r["version"] == "hist001" and r["metric"] == "empty_take_ns"]
        self.assertEqual(len(hist_empty), 1)
        self.assertEqual(hist_empty[0]["role"], "reference")
        self.assertEqual(hist_empty[0]["verdict"], "REFERENCE_REGRESSED")

    def test_control_collect_us_observation_only(self):
        # Huge A/A deviation (50%) and candidate delta (+100%) on control_collect_us alone => PASS (0)
        raw = make_raw_lines(3, {
            "base001": {"control_collect_us": 4.0},
            "base001-AA": {"control_collect_us": 6.0},
            "cand001": {"control_collect_us": 8.0},
        })
        proc, v = run_analyze(self.tmp, raw, rounds=3)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "PASS")
        with open(os.path.join(self.tmp, "summary.csv"), "r", encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        obs = [r for r in rows if r["metric"] == "control_collect_us" and r["version"] == "cand001"]
        self.assertEqual(len(obs), 1)
        self.assertEqual(obs[0]["verdict"], "OBSERVE")

    def test_e2e_fresh_build_no_stale_reuse_provenance_and_dirty_rejection(self):
        repo_dir = os.path.join(self.tmp, "repo")
        out_dir = os.path.join(self.tmp, "out")
        base_sha, cand_sha, broken_sha = make_fake_repo(repo_dir)
        repo_script = os.path.join(repo_dir, "scripts", "compare-commits.sh")
        env = dict(os.environ, ROUNDS="2", CXXFLAGS="-O0 -std=c++11")

        # 1) Formal run with clean commits -> PASS (0) + provenance recorded
        p1 = subprocess.run(
            [repo_script, "--formal", repo_dir, out_dir, base_sha, cand_sha],
            env=env, capture_output=True, text=True,
        )
        self.assertEqual(p1.returncode, 0, p1.stdout + p1.stderr)
        with open(os.path.join(out_dir, "provenance.json"), "r", encoding="utf-8") as fh:
            prov = json.load(fh)
        self.assertEqual(prov["mode"], "formal")
        self.assertEqual(prov["baseline_sha"], base_sha)
        self.assertIn(cand_sha, prov["version_shas"].values())
        self.assertTrue(prov["compiler_version"])
        self.assertTrue(prov["binary_sha256"])
        for lbl, bins in prov["binary_sha256"].items():
            self.assertEqual(len(bins), 5, lbl)
            for sha in bins.values():
                self.assertEqual(len(sha), 64)
        self.assertIn("virtualization", prov["environment"])
        self.assertEqual(len(prov["script_sha256"]), 64)
        self.assertEqual(len(prov["collect_idle_source_sha256"]), 64)
        build_dir_1 = prov["build_dir"]
        self.assertTrue(os.path.isdir(build_dir_1))

        # 2) Formal run into the SAME out_dir with a broken commit must NOT reuse stale binaries -> ERROR (3)
        p2 = subprocess.run(
            [repo_script, "--formal", repo_dir, out_dir, base_sha, broken_sha],
            env=env, capture_output=True, text=True,
        )
        self.assertEqual(p2.returncode, 3, p2.stdout + p2.stderr)
        build_dirs = [d for d in os.listdir(out_dir) if d.startswith("build.")]
        self.assertGreaterEqual(len(build_dirs), 2, "must create a fresh build dir each run")

        # 3) Formal mode rejects directory path -> ERROR (3)
        p3 = subprocess.run(
            [repo_script, "--formal", repo_dir, out_dir, base_sha, repo_dir],
            env=env, capture_output=True, text=True,
        )
        self.assertEqual(p3.returncode, 3, p3.stdout + p3.stderr)

        # 4) Formal mode rejects dirty working tree -> ERROR (3)
        with open(os.path.join(repo_dir, "include", "shm_pubsub", "shm_pubsub.hpp"), "a") as fh:
            fh.write("// dirty\n")
        p4 = subprocess.run(
            [repo_script, "--formal", repo_dir, out_dir, base_sha, cand_sha],
            env=env, capture_output=True, text=True,
        )
        self.assertEqual(p4.returncode, 3, p4.stdout + p4.stderr)

        # 5) Diagnostic mode allows dirty tree + directory path, stamps NON-ACCEPTANCE
        diag_out = os.path.join(self.tmp, "diag_out")
        p5 = subprocess.run(
            [repo_script, "--diagnostic", repo_dir, diag_out, base_sha, repo_dir],
            env=env, capture_output=True, text=True,
        )
        self.assertEqual(p5.returncode, 0, p5.stdout + p5.stderr)
        with open(os.path.join(diag_out, "summary.txt"), "r", encoding="utf-8") as fh:
            summary_txt = fh.read()
        self.assertIn("NON-ACCEPTANCE / DIAGNOSTIC", summary_txt)
        with open(os.path.join(diag_out, "verdict.json"), "r", encoding="utf-8") as fh:
            diag_v = json.load(fh)
        self.assertFalse(diag_v["formal_acceptance"])
        self.assertEqual(diag_v["banner"], "NON-ACCEPTANCE / DIAGNOSTIC")



    def test_error_on_invalid_env_and_corrupt_provenance(self):
        # Blocker regression: bad ROUNDS / AA_MAX / corrupt provenance.json must exit 3 (ERROR), never 1 (FAIL)
        p_rounds = subprocess.run(
            [SCRIPT, "--formal", REPO_ROOT, self.tmp, "HEAD", "HEAD"],
            env=dict(os.environ, ROUNDS="abc"),
            capture_output=True, text=True,
        )
        self.assertEqual(p_rounds.returncode, 3, p_rounds.stdout + p_rounds.stderr)

        p_aa = subprocess.run(
            [SCRIPT, "--formal", REPO_ROOT, self.tmp, "HEAD", "HEAD"],
            env=dict(os.environ, AA_MAX="notanumber"),
            capture_output=True, text=True,
        )
        self.assertEqual(p_aa.returncode, 3, p_aa.stdout + p_aa.stderr)

        with open(os.path.join(self.tmp, "provenance.json"), "w", encoding="utf-8") as fh:
            fh.write("{corrupt json")
        p_corrupt = subprocess.run(
            [SCRIPT, "--analyze-only", self.tmp],
            capture_output=True, text=True,
        )
        self.assertEqual(p_corrupt.returncode, 3, p_corrupt.stdout + p_corrupt.stderr)

    def test_reference_parse_error_isolated(self):
        raw = make_raw_lines(3, {
            "base001": {},
            "base001-AA": {},
            "cand001": {},
        }) + "1\thist001\tcontrol_path\tcompletely_different_old_schema\n"
        proc, v = run_analyze(self.tmp, raw, rounds=3, reference_labels=("hist001",))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(v["verdict"], "PASS")


if __name__ == "__main__":
    unittest.main(verbosity=2)
