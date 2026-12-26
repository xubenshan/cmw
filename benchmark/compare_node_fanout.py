#!/usr/bin/env python3
"""Compare synchronous and deferred delivery to a slow Node subscriber."""

import argparse
import csv
import os
from pathlib import Path
import signal
from statistics import median
import subprocess
import tempfile


ROOT = Path(__file__).resolve().parents[1]
CAPACITIES = (0, 8)
COUNTERS = ("sent", "fast_received", "fast_on_time", "fast_dropped", "slow_received",
            "slow_dropped", "slow_blocked", "slow_timeout", "slow_overload", "pauses")
LATENCIES = ("fast_p50_ns", "fast_p99_ns", "fast_max_ns")


def parse_result(output, workload):
    lines = [line for line in output.splitlines() if line.startswith("node_fanout ")]
    if len(lines) != 1:
        raise ValueError("expected one node_fanout result")
    metrics = {}
    for token in lines[0].split()[1:]:
        key, sep, value = token.partition("=")
        if not sep or not key or key in metrics or key in ("repeat", "run_exit_code", "run_error"):
            raise ValueError(f"invalid field {token}")
        metrics[key] = value
    expected_fields = dict(workload, workers=2, run_status="ok", validation="full",
                           invalid=0, duplicates=0, out_of_order=0)
    for key, expected in expected_fields.items():
        if metrics[key] != str(expected):
            raise ValueError(f"unexpected {key}={metrics[key]}")
    for key in COUNTERS + LATENCIES:
        metrics[key] = int(metrics[key])
        if metrics[key] < 0:
            raise ValueError(f"negative {key}")
    count = workload["count"]
    scheduled = (count + 9) // 10 if workload["delay_ms"] else 0
    if (metrics["sent"] != count or
            metrics["fast_received"] + metrics["fast_dropped"] != count or
            metrics["slow_received"] + metrics["slow_dropped"] != count or
            metrics["slow_timeout"] + metrics["slow_overload"] != metrics["slow_dropped"] or
            not metrics["slow_dropped"] <= metrics["slow_blocked"] <= count or
            not scheduled - metrics["slow_dropped"] <= metrics["pauses"] <= scheduled or
            metrics["pauses"] > metrics["slow_received"] or
            metrics["fast_on_time"] > metrics["fast_received"]):
        raise ValueError("inconsistent delivery counters")
    if not metrics["fast_received"] or not (
            metrics["fast_p50_ns"] <= metrics["fast_p99_ns"] <= metrics["fast_max_ns"]):
        raise ValueError("missing or inconsistent fast callback latency")
    return metrics


def measure(binary, workload, repeat):
    row = dict(repeat=repeat, run_exit_code="", run_error="", **workload)
    command = [str(binary)]
    for key, value in workload.items():
        command.extend(["--" + key.replace("_", "-"), str(value)])
    duration = (workload["warmup"] + workload["count"]) / workload["rate"]
    pauses = (workload["count"] + 9) // 10
    timeout = 30 + 2 * (duration + pauses * workload["delay_ms"] / 1000)
    env = dict(os.environ, CMW_PATH=str(ROOT), CMW_IP="127.0.0.1")
    with tempfile.TemporaryDirectory(prefix="cmw-fanout-") as cwd:
        try:
            process = subprocess.Popen(command, cwd=cwd, env=env, start_new_session=True,
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                       text=True, errors="replace")
        except OSError as exc:
            row.update(run_status="failed", run_error=str(exc))
            return row
        output = ""
        try:
            output, _ = process.communicate(timeout=timeout)
            if process.returncode:
                raise ValueError(f"exit {process.returncode}")
            row.update(parse_result(output, workload))
        except (KeyError, ValueError, subprocess.TimeoutExpired) as exc:
            row.update(run_status="failed", run_error=f"{exc} | {output.strip()[-500:]}")
        finally:
            # Both peers share a process group. The parent may have exited first.
            if process.returncode is None or row["run_error"]:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()
        row["run_exit_code"] = process.returncode
    return row


def aggregate(rows):
    fields = ("fanout_wait_capacity", "size", "count", "warmup", "rate", "delay_ms", "workers")
    result = {key: rows[0][key] for key in fields}
    attempted = len(rows) * int(result["count"])
    result.update(runs=len(rows), attempted_total=attempted)
    for key in COUNTERS:
        result[key + "_total"] = sum(row[key] for row in rows)
    result["fast_on_time_pct"] = round(100 * result["fast_on_time_total"] / attempted, 6)
    for key in LATENCIES:
        result["median_" + key] = median(row[key] for row in rows)
    p99 = [row["fast_p99_ns"] for row in rows]
    result.update(fast_p99_min_ns=min(p99), fast_p99_max_ns=max(p99))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    parser.add_argument("--binary", type=Path, default=ROOT / "build/cmw_benchmark_node_fanout")
    parser.add_argument("-o", "--output", type=Path, required=True, help="new raw CSV file")
    parser.add_argument("--repeat", type=int, default=5, help="rounds per capacity")
    parser.add_argument("--size", type=int, default=4194304, help="frame size in bytes")
    parser.add_argument("--rate", type=int, default=30, help="target frames per second")
    parser.add_argument("--count", type=int, default=120, help="measured frames per run")
    parser.add_argument("--warmup", type=int, default=32, help="warmup frames per run")
    parser.add_argument("--delay-ms", type=int, default=120, help="slow callback pause in ms")
    args = parser.parse_args()
    if args.repeat < 1 or not 32 <= args.size <= 33554432 or not 1 <= args.rate <= 10000:
        parser.error("require positive --repeat, --size in 32..33554432 and --rate in 1..10000")
    if (not 1 <= args.count <= 100000 or not 0 <= args.warmup <= 10000 or
            not 0 <= args.delay_ms <= 1000):
        parser.error("require --count in 1..100000, --warmup in 0..10000 and --delay-ms in 0..1000")
    binary = args.binary.resolve()
    if not binary.is_file() or not os.access(binary, os.X_OK):
        parser.error(f"not executable: {binary}")
    summary = args.output.with_name(args.output.stem + "-summary.csv")
    if args.output.exists() or summary.exists():
        parser.error("choose new paths for both raw and summary CSV files")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    groups = {capacity: [] for capacity in CAPACITIES}
    with args.output.open("x", newline="", encoding="utf-8") as raw:
        writer = None
        for repeat in range(1, args.repeat + 1):
            for capacity in CAPACITIES if repeat % 2 else reversed(CAPACITIES):
                workload = dict(size=args.size, count=args.count, warmup=args.warmup,
                                rate=args.rate, delay_ms=args.delay_ms,
                                fanout_wait_capacity=capacity)
                row = measure(binary, workload, repeat)
                if writer is None:
                    writer = csv.DictWriter(raw, fieldnames=list(row), lineterminator="\n")
                    writer.writeheader()
                writer.writerow(row)
                raw.flush()
                if row["run_error"]:
                    raise SystemExit(f"Failed capacity {capacity}: {row['run_error']}. "
                                     f"See {args.output}")
                groups[capacity].append(row)
            print(f"Completed round {repeat}/{args.repeat}", flush=True)
    results = [aggregate(rows) for rows in groups.values()]
    with summary.open("x", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=list(results[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(results)
    print(f"Raw measurements in {args.output}, per-capacity summary in {summary}")


if __name__ == "__main__":
    main()
