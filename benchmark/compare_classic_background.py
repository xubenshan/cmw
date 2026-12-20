#!/usr/bin/env python3
"""Repeat large RTPS runs with an idle or periodically waking companion process."""

import argparse
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import tempfile
import time

from compare_classic import LARGE, ROOT, aggregate, measure, write_rows


def run_pair(options, repeat, timer_us):
    with tempfile.TemporaryDirectory(prefix="cmw-background-") as cwd:
        config = Path(cwd) / "conf/cmw.pb.conf"
        config.parent.mkdir()
        config.write_text(options.override_config, encoding="utf-8")
        cmd = [str(options.binary.with_name("cmw_benchmark_classic")),
               "--duration-ms", "5600", "--idle-tasks", "1", "--timer-us", str(timer_us)]
        start = time.monotonic()
        proc = subprocess.Popen(cmd, env=dict(os.environ, CMW_PATH=cwd), cwd=cwd,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        try:
            time.sleep(0.25)  # Allow startup and the 50 ms warm-up.
            row = measure(options, LARGE, "rtps", "block", repeat)
            elapsed = time.monotonic() - start
            if proc.poll() is not None or elapsed >= 5.6:
                raise RuntimeError("Node run exceeded the companion window")
            output = proc.communicate(timeout=5)[0]
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    if proc.returncode or row["run_status"] != "ok" or row.get("delivery_status") != "complete":
        raise RuntimeError(f"failed pair: {row} {output[-500:]}")
    lines = [line for line in output.splitlines() if line.startswith("classic ")]
    if len(lines) != 1:
        raise ValueError(f"missing companion result: {output[-500:]}")
    data = dict(field.split("=", 1) for field in lines[0].split()[1:])
    if (int(data["timer_us"]) != timer_us or data["workers"] != "2" or
            int(data["early"]) or int(data["unexpected_wakes"])):
        raise ValueError(f"invalid companion data: {data}")
    row.update({"companion_" + key: value for key, value in data.items()})
    row["node_done_after_s"] = round(elapsed, 5)
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", type=Path, default=ROOT / "build")
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    config = json.loads((ROOT / "conf/cmw.pb.conf").read_text(encoding="utf-8"))
    config["scheduler_conf"]["default_proc_num"] = 2
    options = argparse.Namespace(binary=args.build.resolve() / "cmw_benchmark_node",
                                 override_config=json.dumps(config), worker_count=2,
                                 timeout=60, block_timeout_ms=100, writer_depth=None)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    rows = []
    with (args.output_dir / "rtps-background-raw.csv").open("x", newline="") as raw, \
            (args.output_dir / "rtps-background-summary.csv").open("x", newline="") as summary:
        for repeat in range(1, 6):
            for timer_us in ((0, 1000) if repeat % 2 else (1000, 0)):
                rows.append(run_pair(options, repeat, timer_us))
                write_rows(raw, rows)
                print(f"round={repeat} timer_us={timer_us} p99_ns={rows[-1]['p99_ns']}", flush=True)
        totals = []
        for timer in ("0", "1000"):
            group = [r for r in rows if r["companion_timer_us"] == timer]
            result = aggregate(LARGE, "rtps", group, "block")
            result["companion_timer_us"] = timer
            for field in ("cpu_pct", "samples", "nvcsw"):
                key = "companion_" + field
                result["median_" + key] = median(float(r[key]) for r in group)
            totals.append(result)
        write_rows(summary, totals)


if __name__ == "__main__":
    main()
