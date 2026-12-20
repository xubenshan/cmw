#!/usr/bin/env python3
"""Compare Classic builds and worker counts, serially, in isolated temporary configs."""

import argparse
from collections import defaultdict
from contextlib import ExitStack
import csv
import json
import math
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
import tempfile

from compare_node import ROOT, TRANSPORTS, Work, aggregate, measure


VARIANTS = (("before", 16), ("before", 2), ("after", 16), ("after", 2))
BINARIES = {"scheduler": "cmw_benchmark_classic", "node": "cmw_benchmark_node",
            "rtps-large": "cmw_benchmark_node"}
LARGE = Work("paced", 4194304, 30, 120, 32, 32)
SCHED_METRICS = ("elapsed_ns", "cpu_us", "cpu_pct", "nvcsw", "nivcsw", "samples",
                 "sleep_p50_ns", "sleep_p99_ns", "overshoot_p50_ns", "overshoot_p99_ns",
                 "early", "unexpected_wakes")


def workloads(suites):
    if "scheduler" in suites:
        for timer_us in (0, 500):
            yield "scheduler", timer_us, None, VARIANTS
    if "node" in suites:
        for transport in TRANSPORTS:
            yield "node", Work("paced", 1024, 1000, 1500, 512, 32), transport, VARIANTS
        for transport in TRANSPORTS:
            yield "node", LARGE, transport, (VARIANTS[0], VARIANTS[-1])
    if "rtps-large" in suites:
        # Separate diagnostic run to distinguish thread count from wake-up policy.
        yield "rtps-large", LARGE, "rtps", VARIANTS


def measure_scheduler(args, timer_us, repeat):
    row = dict(repeat=repeat, workers=args.worker_count, idle_tasks=8,
               duration_ms=args.duration_ms, timer_us=timer_us,
               run_status="ok", run_exit_code="", run_error="")
    cmd = [str(args.binary), "--duration-ms", str(args.duration_ms),
           "--idle-tasks", "8", "--timer-us", str(timer_us)]
    with tempfile.TemporaryDirectory(prefix="cmw-classic-") as cwd:
        target = Path(cwd) / "conf/cmw.pb.conf"
        target.parent.mkdir()
        target.write_text(args.override_config, encoding="utf-8")
        env = dict(os.environ, CMW_PATH=cwd, CMW_IP="127.0.0.1")
        try:
            proc = subprocess.run(cmd, cwd=cwd, env=env, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, text=True, errors="replace",
                                  timeout=args.duration_ms / 1000 + 15)
        except (OSError, subprocess.TimeoutExpired) as exc:
            row.update(run_status="failed", run_error=str(exc))
            return row
    row["run_exit_code"] = proc.returncode
    try:
        lines = [line for line in proc.stdout.splitlines() if line.startswith("classic ")]
        if len(lines) != 1:
            raise ValueError("expected exactly one classic result")
        fields = lines[0].split()[1:]
        data = dict(token.split("=", 1) for token in fields)
        if len(data) != len(fields):
            raise ValueError("duplicate result field")
        for key in ("workers", "idle_tasks", "duration_ms", "timer_us"):
            if int(data[key]) != row[key]:
                raise ValueError(f"unexpected {key}={data[key]}")
        for key in SCHED_METRICS:
            value = float(data[key]) if key == "cpu_pct" else int(data[key])
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"invalid {key}")
            row[key] = value
        if (proc.returncode or row["early"] or row["unexpected_wakes"]
                or bool(row["samples"]) != bool(timer_us)
                or row["elapsed_ns"] < args.duration_ms * 1000000
                or row["sleep_p50_ns"] > row["sleep_p99_ns"]):
            raise ValueError("scheduler run or wake-up check failed")
        for p in ("p50", "p99"):
            if row[f"sleep_{p}_ns"] != timer_us * 1000 + row[f"overshoot_{p}_ns"]:
                raise ValueError(f"inconsistent {p} overshoot")
    except (KeyError, ValueError, OverflowError) as exc:
        row.update(run_status="failed", run_error=f"{exc} | {proc.stdout.strip()[-500:]}")
    return row


def scheduler_summary(rows):
    result = {k: rows[0][k] for k in ("workers", "idle_tasks", "duration_ms", "timer_us")}
    valid = [r for r in rows if r["run_status"] == "ok"]
    result.update(runs=len(rows), median_runs=len(valid), failed_runs=len(rows) - len(valid))
    for key in SCHED_METRICS:
        result["median_" + key] = median(r[key] for r in valid) if valid else ""
    return result


def write_rows(output, rows):
    # A failed run can have fewer columns. Keep all fields even if it was first.
    fields = dict.fromkeys(key for row in rows for key in row)
    output.seek(0)
    if fields:
        writer = csv.DictWriter(output, fieldnames=list(fields), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    output.truncate()
    output.flush()


def run(args, suites, files):
    matrix = list(workloads(suites))
    total = args.repeat * sum(len(variants) for _, _, _, variants in matrix)
    config = json.loads((ROOT / "conf/cmw.pb.conf").read_text(encoding="utf-8"))
    raw = defaultdict(list)
    groups = defaultdict(list)
    done = failures = partial = 0
    try:
        for repeat in range(1, args.repeat + 1):
            for index, (suite, work, transport, variants) in enumerate(matrix):
                offset = (repeat - 1 + index) % len(variants)
                for variant, workers in variants[offset:] + variants[:offset]:
                    config["scheduler_conf"]["default_proc_num"] = workers
                    opts = argparse.Namespace(binary=getattr(args, variant) / BINARIES[suite],
                                              override_config=json.dumps(config), worker_count=workers,
                                              duration_ms=args.duration_ms, timeout=90,
                                              block_timeout_ms=100, writer_depth=None)
                    if suite == "scheduler":
                        row = measure_scheduler(opts, work, repeat)
                        label = f"timer_us={work}"
                    else:
                        row = measure(opts, work, transport, "block", repeat)
                        label = f"{transport} bytes={work.payload_bytes}"
                    row = dict(variant=variant, **row)
                    groups[suite, work, transport, variant, workers].append(row)
                    raw[suite].append(row)
                    write_rows(files[suite, "raw"], raw[suite])
                    done += 1
                    failures += row["run_status"] != "ok"
                    partial += row.get("delivery_status") == "partial"
                    print(f"[{done}/{total}] round={repeat} {variant} workers={workers} {label}",
                          row["run_status"], row.get("delivery_status", ""), row["run_error"],
                          file=sys.stderr, flush=True)
    except KeyboardInterrupt:
        print("Interrupted. Saving completed runs.", file=sys.stderr)
        return 130
    finally:
        summaries = defaultdict(list)
        for (suite, work, transport, variant, workers), rows in groups.items():
            summary = (scheduler_summary(rows) if suite == "scheduler"
                       else aggregate(work, transport, rows, "block"))
            summaries[suite].append(dict(variant=variant, **summary))
        for suite in suites:
            write_rows(files[suite, "summary"], summaries[suite])
        print(f"Saved {done}/{total} runs ({partial} partial, {failures} failed) "
              f"to {args.output_dir}", file=sys.stderr)
    return int(bool(failures))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("before", "after", "output-dir"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--suite", choices=(*BINARIES, "all"), default="all",
                        help="all runs the main scheduler and Node matrix; "
                             "rtps-large runs an extra four-way diagnostic")
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--duration-ms", type=int, default=1500,
                        help="scheduler measurement window, 10..60000 ms (default 1500)")
    args = parser.parse_args()
    if args.repeat < 1 or not 10 <= args.duration_ms <= 60000:
        parser.error("require positive --repeat and --duration-ms in 10..60000")
    suites = ("scheduler", "node") if args.suite == "all" else (args.suite,)
    args.before, args.after = args.before.resolve(), args.after.resolve()
    for directory in (args.before, args.after):
        for suite in suites:
            binary = directory / BINARIES[suite]
            if not binary.is_file() or not os.access(binary, os.X_OK):
                parser.error(f"not executable: {binary}")
    paths = {(suite, kind): args.output_dir / f"{suite}-{kind}.csv"
             for suite in suites for kind in ("raw", "summary")}
    for path in paths.values():
        if path.exists():
            parser.error(f"refusing to overwrite {path}")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        files = {key: stack.enter_context(path.open("x", newline="", encoding="utf-8"))
                 for key, path in paths.items()}
        return run(args, suites, files)


if __name__ == "__main__":
    sys.exit(main())
