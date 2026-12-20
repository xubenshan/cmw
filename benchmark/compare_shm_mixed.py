#!/usr/bin/env python3
"""Compare two builds of cmw_benchmark_shm_mixed on the same host."""

import argparse
import csv
import os
from pathlib import Path
from statistics import median
import subprocess
import tempfile

from run_transport_matrix import ROOT, append_result


def measure(binary, variant, repeat, seconds, delay):
    row = dict(run_variant=variant, run_binary=str(binary), run_repeat=repeat,
               run_seconds=seconds, run_delay_ms=delay, run_exit_code="", run_error="")
    cmd = [str(binary), "--seconds", str(seconds), "--delay-ms", str(delay)]
    # Include both the offered workload and a slow callback's entire drain budget.
    timeout = 15 + 2 * seconds * (1 + 30 * delay / 1000)
    try:
        with tempfile.TemporaryDirectory(prefix="cmw-mixed-") as cwd:
            process = subprocess.run(cmd, cwd=cwd, env=dict(os.environ, CMW_PATH=str(ROOT)),
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                     text=True, errors="replace", timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as exc:
        row["run_error"] = str(exc)
        return row
    row["run_exit_code"] = process.returncode
    lines = [line for line in process.stdout.splitlines() if line.startswith("shm_mixed ")]
    try:
        if len(lines) != 1:
            raise ValueError("expected exactly one shm_mixed result")
        for token in lines[0].split()[1:]:
            key, value = token.split("=", 1)
            if not key or key in row:
                raise ValueError(f"invalid result field {key}")
            row[key] = value
        if process.returncode or row["delivery_status"] != "complete":
            raise ValueError(f"failed run (exit {process.returncode})")
        if int(row["seconds"]) != seconds or int(row["delay_ms"]) != delay:
            raise ValueError("unexpected workload")
        for stream, hz, size in (("control", 100, 64), ("image", 30, 1048576)):
            expected = dict(hz=hz, bytes=size, sent=seconds * hz, received=seconds * hz,
                            lost=0, duplicates=0, out_of_order=0, invalid=0)
            for field, value in expected.items():
                if int(row[f"{stream}_{field}"]) != value:
                    raise ValueError(f"unexpected {stream}_{field}")
    except (KeyError, ValueError) as exc:
        row["run_error"] = f"{exc} | {process.stdout.strip()[-500:]}"
    return row


def summarize(path, groups):
    with path.open("x", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(("delay_ms", "variant", "runs", "seconds_per_run",
                         "control_received_total", "image_received_total",
                         "control_over_10ms_total", "control_over_10ms_pct",
                         "median_control_over_10ms", "median_control_p50_ms",
                         "median_control_p99_ms", "median_control_max_ms",
                         "median_control_max_release_lag_ms", "median_image_p99_ms",
                         "median_image_max_release_lag_ms", "median_elapsed_s",
                         "median_process_cpu_ms", "median_process_cpu_pct"))
        for (delay, variant), rows in groups.items():
            def total(field):
                return sum(int(row[field]) for row in rows)

            def med(field, scale=1):
                return round(median(float(row[field]) for row in rows) / scale, 6)

            count = total("control_received")
            over = total("control_over_10ms")
            writer.writerow((delay, variant, len(rows), rows[0]["seconds"], count,
                             total("image_received"), over, round(100 * over / count, 6),
                             med("control_over_10ms"), med("control_p50_ns", 1e6),
                             med("control_p99_ns", 1e6), med("control_max_ns", 1e6),
                             med("control_max_release_lag_ns", 1e6), med("image_p99_ns", 1e6),
                             med("image_max_release_lag_ns", 1e6), med("elapsed_ns", 1e9),
                             med("process_cpu_us", 1000), med("process_cpu_pct")))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True, help="old benchmark executable")
    parser.add_argument("--binary", type=Path, default=ROOT / "build/cmw_benchmark_shm_mixed")
    parser.add_argument("-o", "--output", type=Path, required=True, help="new raw CSV path")
    parser.add_argument("--repeat", type=int, default=5, help="runs per build and delay")
    parser.add_argument("--seconds", type=int, default=2, help="offered workload per run")
    parser.add_argument("--delay-ms", type=int, nargs="+", default=[0, 25, 40],
                        help="image callback delays in ms (default 0 25 40)")
    args = parser.parse_args()
    if args.repeat < 1 or not 1 <= args.seconds <= 3600:
        parser.error("require positive --repeat and --seconds in 1..3600")
    if len(set(args.delay_ms)) != len(args.delay_ms) or any(not 0 <= d <= 100 for d in args.delay_ms):
        parser.error("require distinct --delay-ms values in 0..100")
    builds = [("baseline", args.baseline.resolve()), ("current", args.binary.resolve())]
    for _, binary in builds:
        if not binary.is_file() or not os.access(binary, os.X_OK):
            parser.error(f"not executable: {binary}")
    summary = args.output.with_name(args.output.stem + "-summary.csv")
    if args.output.exists() or summary.exists():
        parser.error("choose new output and summary paths")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.touch(exist_ok=False)
    columns = []
    groups = {(delay, variant): [] for delay in args.delay_ms for variant, _ in builds}
    for repeat in range(1, args.repeat + 1):
        for delay in args.delay_ms:
            for variant, binary in builds if repeat % 2 else reversed(builds):
                row = measure(binary, variant, repeat, args.seconds, delay)
                columns = append_result(args.output, columns, row)
                if row["run_error"]:
                    raise SystemExit(f"Failed {variant}, {delay} ms: {row['run_error']}. See {args.output}")
                groups[delay, variant].append(row)
        print(f"Completed round {repeat}/{args.repeat}", flush=True)
    summarize(summary, groups)
    print(f"Raw measurements in {args.output}, per-build medians in {summary}")


if __name__ == "__main__":
    main()
