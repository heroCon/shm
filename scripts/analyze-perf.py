#!/usr/bin/env python3
"""Re-analyzes an existing performance data set under Gate v3, for diagnosis.

Whatever mode the data was collected in, the result is NON-ACCEPTANCE /
DIAGNOSTIC and formal_acceptance is false. Use --legacy-v2-raw for data
collected before Gate v3. The exit code is that of the diagnostic verdict:
0 PASS, 1 FAIL, 2 INVALID, 3 ERROR, 4 INCONCLUSIVE.
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import perf_verdict  # noqa: E402


def main():
    parser = perf_verdict.ArgumentParser(prog="analyze-perf", description=__doc__,
                                         formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("data_dir", help="directory with raw_runs.txt and provenance.json")
    parser.add_argument("--out-dir", help="where to write the results (default: DATA_DIR/analysis-v3)")
    perf_verdict.add_common_arguments(parser)
    args = parser.parse_args()
    # A separate directory keeps the verdict that was valid at the time intact.
    out_dir = args.out_dir or os.path.join(args.data_dir, "analysis-v3")
    os.makedirs(out_dir, exist_ok=True)
    analysis = perf_verdict.evaluate(
        out_dir, args.raw, args.provenance, args.overwrite_verdict, source_dir=args.data_dir,
        diagnostic=True, legacy=args.legacy_v2_raw,
        resamples=args.bootstrap_resamples, seed=args.bootstrap_seed)
    return analysis.verdict["exit_code"]


if __name__ == "__main__":
    sys.exit(perf_verdict.guarded(main, "analyze-perf"))
