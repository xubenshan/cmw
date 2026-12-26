"""Exercise paired fanout runs and verify CSV accounting without latency thresholds."""

import csv
from pathlib import Path
from statistics import median
import subprocess
import sys
import tempfile


def read(path):
    with path.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


def check(binary):
    script = Path(__file__).resolve().parents[1] / "benchmark/compare_node_fanout.py"
    with tempfile.TemporaryDirectory() as directory:
        raw = Path(directory) / "test.csv"
        summary = raw.with_name("test-summary.csv")
        command = [sys.executable, str(script), "--binary", binary, "--repeat", "2",
                   "--size", "64", "--count", "12", "--rate", "100", "--warmup", "0",
                   "--delay-ms", "0", "-o", str(raw)]
        subprocess.run(command, check=True)
        runs, groups = read(raw), read(summary)
        if [(r["repeat"], r["fanout_wait_capacity"]) for r in runs] != [
                ("1", "0"), ("1", "8"), ("2", "8"), ("2", "0")]:
            raise RuntimeError("expected alternating fanout pairs")
        if [g["fanout_wait_capacity"] for g in groups] != ["0", "8"]:
            raise RuntimeError("missing fanout summary")
        for group in groups:
            pair = [r for r in runs if r["fanout_wait_capacity"] == group["fanout_wait_capacity"]]
            on_time = sum(int(r["fast_on_time"]) for r in pair)
            p99 = median(int(r["fast_p99_ns"]) for r in pair)
            if (int(group["attempted_total"]) != 24 or int(group["pauses_total"]) or
                    float(group["fast_on_time_pct"]) != round(100 * on_time / 24, 6) or
                    float(group["median_fast_p99_ns"]) != p99):
                raise RuntimeError(f"inconsistent fanout summary: {group}")
        # Even if the raw file was moved, keep its existing summary intact.
        raw.unlink()
        if subprocess.run(command).returncode != 2 or raw.exists() or read(summary) != groups:
            raise RuntimeError("expected refusal to overwrite the summary")


if __name__ == "__main__":
    check(sys.argv[1])
