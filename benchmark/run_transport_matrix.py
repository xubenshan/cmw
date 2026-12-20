#!/usr/bin/env python3
"""Run independent CMW transport benchmarks and save each result to a new CSV."""

import argparse
import csv
import itertools
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
from collections import deque


ROOT = Path(__file__).resolve().parents[1]
TRANSPORTS = ("shm", "rtps")
SIZES = (64, 1024, 65536, 1048576, 4194304)


def cases(full, with_ros2=False, shm_compare=False):
    if full:
        workloads = list(itertools.product(
            ("local", "process"), SIZES, (1, 2, 4, 8), (100, 1000, 0)
        ))
    else:
        workloads = [
            (mode, size, consumers, 100)
            for size, (mode, consumers) in zip(SIZES, (
                ("local", 1), ("process", 2), ("local", 2),
                ("process", 1), ("process", 1),
            ))
        ]
    if shm_compare:
        # Run each pair back-to-back with identical payload generation and checks.
        for workload in workloads:
            yield ("shm",) + workload
            yield ("shm_zero_copy",) + workload
        return
    transports = TRANSPORTS + ("ros2",) if with_ros2 else TRANSPORTS
    for transport in transports:
        for workload in workloads:
            yield (transport,) + workload


def append_result(path, columns, row):
    """Append immediately. A new mode can introduce additional CPU columns."""
    fields = columns + [key for key in row if key not in columns]
    if not columns or fields == columns:
        with path.open("a", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=fields)
            if not columns:
                writer.writeheader()
            writer.writerow(row)
    else:
        # Keep the previous file intact until all rows have the expanded schema.
        with tempfile.TemporaryDirectory(dir=path.parent) as scratch:
            expanded = Path(scratch) / "expanded.csv"
            with path.open(encoding="utf-8", newline="") as source, \
                    expanded.open("w", encoding="utf-8", newline="") as output:
                writer = csv.DictWriter(output, fieldnames=fields)
                writer.writeheader()
                writer.writerows(csv.DictReader(source))
                writer.writerow(row)
            expanded.replace(path)
    return fields


def parse_output(log, transport):
    log.seek(0)
    prefix = "transport_" + transport
    metrics = {}
    tail = deque(maxlen=4)
    for line in log:
        tokens = line.split()
        if not tokens:
            continue
        if tokens[0] != prefix:
            tail.append(line.strip()[-300:])
            continue
        if metrics or len(tokens) == 1:
            return {}, "ambiguous or empty " + prefix + " result"
        for token in tokens[1:]:
            key, sep, value = token.partition("=")
            if not sep or not key or key in metrics:
                return {}, "invalid result field " + token[:100]
            metrics[key] = value
    return metrics, " | ".join(tail)


def run_case(args, case, repeat):
    transport, mode, size, consumers, rate = case
    row = {
        "run_transport": transport, "run_mode": mode, "run_size": size,
        "run_consumers": consumers, "run_rate": rate, "run_count": args.count,
        "run_slow_us": args.slow_us, "run_repeat": repeat,
        "run_status": "ok", "run_exit_code": "", "run_error": "",
    }
    command = [
        str(args.ros2_binary if transport == "ros2" else args.binary),
        transport, "--mode", mode, "--size", str(size),
        "--count", str(args.count), "--rate", str(rate),
        "--consumers", str(consumers), "--slow-us", str(args.slow_us),
    ]
    if args.shm_compare:
        command.append("--fill")
    if args.strict:
        command.append("--strict")
    # Include startup, discovery and drain time in addition to the intended load.
    duration = (args.count / rate if rate else 0) + args.count * consumers * args.slow_us / 1e6
    timeout = args.timeout or (30 + 2 * duration)
    with tempfile.TemporaryDirectory(prefix="cmw-bench-") as cwd, \
            tempfile.TemporaryFile(mode="w+", encoding="utf-8", errors="replace") as log:
        try:
            env = dict(os.environ, CMW_PATH=str(ROOT))
            if transport == "ros2":
                env.update(RMW_IMPLEMENTATION="rmw_fastrtps_cpp",
                           ROS_AUTOMATIC_DISCOVERY_RANGE="LOCALHOST")
            process = subprocess.Popen(
                command, cwd=cwd, env=env,
                stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
            )
        except OSError as exc:
            row.update(run_status="launch_error", run_error=str(exc))
            return row
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            row.update(run_status="timeout", run_error=f"exceeded {timeout:g}s")
        finally:
            # The process-mode benchmark forks. Stop the entire group on a
            # timeout or interrupt so no peer is left waiting in the background.
            if process.returncode is None:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()
        row["run_exit_code"] = process.returncode
        metrics, diagnostic = parse_output(log, transport)
    if row["run_status"] == "ok":
        if process.returncode:
            row.update(run_status="failed", run_error=f"exit {process.returncode}")
        elif not metrics:
            row.update(run_status="parse_error", run_error="missing valid transport result")
    if row["run_error"] and diagnostic:
        row["run_error"] += " | " + diagnostic
    for key, value in metrics.items():
        row[key if key not in row else "metric_" + key] = value
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-o", "--output", required=True, type=Path, help="new CSV file")
    parser.add_argument("--binary", type=Path, default=ROOT / "build/cmw_benchmark_transport")
    comparison = parser.add_mutually_exclusive_group()
    comparison.add_argument("--ros2-binary", type=Path, help="add the optional ROS 2 comparison")
    comparison.add_argument("--shm-compare", action="store_true",
                            help="compare shm --fill and shm_zero_copy on identical frames")
    parser.add_argument("--strict", action="store_true",
                        help="fail a run on lost, duplicate or out-of-order deliveries")
    parser.add_argument("--full", action="store_true", help="run 240 cases instead of 10")
    parser.add_argument("--repeat", type=int, default=1, help="matrix repetitions (default 1)")
    parser.add_argument("--count", type=int, help="messages per case (smoke 20, full 100)")
    parser.add_argument("--slow-us", type=int, default=0, help="consumer delay in microseconds")
    parser.add_argument("--timeout", type=float, help="override per-case timeout in seconds")
    args = parser.parse_args()
    if args.count is None:
        args.count = 100 if args.full else 20
    if args.count < 1 or args.repeat < 1 or not 0 <= args.slow_us <= 1000000:
        parser.error("require positive --count/--repeat and --slow-us in 0..1000000")
    if args.count * (8 if args.full else 2) > 16000000:
        parser.error("count times the largest consumer group must be at most 16000000")
    if args.timeout is not None and (not math.isfinite(args.timeout) or args.timeout <= 0):
        parser.error("--timeout must be a finite positive number")
    args.binary = args.binary.resolve()
    if not args.binary.is_file() or not os.access(args.binary, os.X_OK):
        parser.error(f"not an executable file: {args.binary}")
    if args.ros2_binary:
        args.ros2_binary = args.ros2_binary.resolve()
        if not args.ros2_binary.is_file() or not os.access(args.ros2_binary, os.X_OK):
            parser.error(f"not an executable file: {args.ros2_binary}")
    try:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.touch(exist_ok=False)
    except FileExistsError:
        parser.error(f"refusing to overwrite {args.output}")
    except OSError as exc:
        parser.error(str(exc))

    columns = []
    failures = 0
    anomalies = 0
    matrix = list(cases(args.full, args.ros2_binary is not None, args.shm_compare))
    total = len(matrix) * args.repeat
    for repeat in range(1, args.repeat + 1):
        for index, case in enumerate(matrix, 1):
            number = (repeat - 1) * len(matrix) + index
            row = run_case(args, case, repeat)
            columns = append_result(args.output, columns, row)
            failures += row["run_status"] != "ok"
            delivery = row.get("delivery_status", "unknown")
            anomalies += delivery in ("partial", "invalid", "anomalies")
            print(f"[{number}/{total}]", *case, row["run_status"], delivery, row["run_error"],
                  file=sys.stderr, flush=True)
    print(f"Saved {total} runs to {args.output} ({failures} run failures, "
          f"{anomalies} with delivery anomalies)", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
