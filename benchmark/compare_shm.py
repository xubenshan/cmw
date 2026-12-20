#!/usr/bin/env python3
"""Compare serialized and loaned SHM under fixed workloads, with full payload checks."""

import argparse
import csv
from pathlib import Path
from statistics import median

from run_transport_matrix import ROOT, append_result, run_case


# Mode, bytes, messages, consumers, Hz (0 = unpaced), first consumer delay (us).
WORKLOADS = (
    ("process", 64, 50000, 1, 0, 0),
    ("process", 1024, 30000, 1, 0, 0),
    ("process", 65536, 4000, 1, 0, 0),
    ("process", 1048576, 600, 1, 0, 0),
    ("process", 4194304, 240, 1, 0, 0),
    ("process", 4194304, 160, 2, 0, 0),
    ("process", 1048576, 120, 1, 100, 0),
    ("process", 4194304, 120, 1, 100, 0),
    ("local", 4194304, 200, 1, 0, 0),
    ("process", 1024, 2000, 1, 0, 100),
)
PATHS = ("shm", "shm_zero_copy")


def summarize(path, results):
    with path.open("x", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(("mode", "bytes", "sent", "consumers", "rate_hz", "slow_us",
                         "runs_per_path", "shm_per_s", "zc_per_s", "speedup",
                         "shm_p50_us", "zc_p50_us", "shm_p99_us", "zc_p99_us",
                         "shm_cpu_us", "zc_cpu_us", "cpu_saved_pct"))
        for workload, pair in results.items():
            def medians(field, scale=1):
                return [median(float(row[field]) / scale for row in pair[t]) for t in PATHS]

            rate = medians("throughput_msg_per_s")
            cpu = medians("cpu_us_per_delivery")
            saved = (1 - cpu[1] / cpu[0]) * 100 if cpu[0] else 0
            metrics = [*rate, rate[1] / rate[0], *medians("p50_ns", 1000),
                       *medians("p99_ns", 1000), *cpu, saved]
            writer.writerow([*workload, len(pair["shm"]), *(round(x, 3) for x in metrics)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-o", "--output", required=True, type=Path, help="new raw CSV file")
    parser.add_argument("--binary", type=Path, default=ROOT / "build/cmw_benchmark_transport")
    parser.add_argument("--repeat", type=int, default=5, help="paired repetitions per workload")
    args = parser.parse_args()
    if args.repeat < 1:
        parser.error("--repeat must be positive")
    args.binary = args.binary.resolve()
    args.shm_compare = args.strict = True
    args.timeout = 45
    summary = args.output.with_name(args.output.stem + "-summary.csv")
    if args.output.exists() or summary.exists():
        parser.error("please choose new paths for both raw and summary CSV files")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.touch(exist_ok=False)
    results = {work: {t: [] for t in PATHS} for work in WORKLOADS}
    columns = []
    for rep in range(1, args.repeat + 1):
        for work in WORKLOADS:
            mode, size, args.count, consumers, hz, args.slow_us = work
            # Alternate the order of each pair to reduce warm-cache and drift effects.
            for name in PATHS if rep % 2 else reversed(PATHS):
                row = run_case(args, (name, mode, size, consumers, hz), rep)
                columns = append_result(args.output, columns, row)
                if (row["run_status"] != "ok" or row.get("delivery_status") != "complete"
                        or row.get("validation") != "full"
                        or int(row["received"]) != consumers * args.count):
                    raise SystemExit(f"Incomplete run {work}, {name}. See {args.output}")
                results[work][name].append(row)
        print(f"Completed round {rep}/{args.repeat}", flush=True)
    summarize(summary, results)
    print(f"Raw measurements in {args.output}, paired medians in {summary}")


if __name__ == "__main__":
    main()
