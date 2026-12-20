#!/usr/bin/env python3
"""Compare Node transports in fresh process pairs. Write raw and *-summary.csv files."""

import argparse
from collections import namedtuple
import csv
import json
import math
import os
from pathlib import Path
import signal
from statistics import median
import subprocess
import sys
import tempfile

from run_transport_matrix import ROOT, append_result, parse_output


TRANSPORTS = ("rtps", "shm", "shm_zero_copy")
POLICIES = ("drop_oldest", "drop_newest", "keep_latest", "block")
Work = namedtuple("Work", "suite payload_bytes rate_hz count warmup pending")
PACED = ((64, 1000, 1500, 512), (1024, 1000, 1500, 512), (65536, 500, 750, 128),
         (1048576, 100, 200, 32), (4194304, 30, 120, 32))
BURST_COUNTS = (50000, 30000, 4000, 600, 240)
DROP_COUNTERS = ("queue_dropped_oldest", "queue_dropped_newest",
                 "queue_dropped_timeout", "queue_dropped_shutdown", "queue_dropped_overload")
COUNTERS = ("attempted", "sent", "send_failed", "received", "lost", "invalid",
            "duplicates", "out_of_order", "deadline_missed", "queue_received",
            "queue_enqueued", "queue_dequeued", "queue_dropped", "queue_blocked",
            "unaccounted_lost", "rx_tail_seen", "drain_timeout") + DROP_COUNTERS
PER_DELIVERY = ("entry_p50_ns", "entry_p99_ns", "p50_ns", "p95_ns", "p99_ns",
                "max_ns", "cpu_us_per_delivery")
MEASURES = ("elapsed_ns", "throughput_msg_per_s", "mib_per_s", "tx_p50_ns", "tx_p99_ns",
            "queue_high_watermark", "warmup_high_watermark", "queue_pending", "queue_waiting",
            "tx_cpu_us", "rx_cpu_us", "tx_peak_rss_kib", "rx_peak_rss_kib") + PER_DELIVERY
RESOURCES = tuple(f"{side}_{name}" for side in ("tx", "rx")
                  for name in ("window_ns", "cpu_pct", "nvcsw", "nivcsw"))


def workloads(suite, pending):
    if suite in ("paced", "all"):
        for spec in PACED:
            yield Work("paced", *spec, pending)
    if suite in ("burst", "all"):
        for (size, _, _, warmup), count in zip(PACED, BURST_COUNTS):
            yield Work("burst", size, 0, count, warmup, pending)
    if suite in ("default", "all"):
        for spec in (PACED[1], PACED[-1]):
            yield Work("default", *spec, 1)


def validate(metrics, work):
    for field, expected in (("mode", "process"), ("layer", "node"), ("validation", "full"),
                            ("payload_bytes", work.payload_bytes), ("rate_hz", work.rate_hz),
                            ("pending", work.pending), ("warmup", work.warmup),
                            ("attempted", work.count)):
        if metrics[field] != str(expected):
            raise ValueError(f"expected {field}={expected}, got {metrics[field]}")
    if metrics["sender_pid"] == metrics["receiver_pid"]:
        raise ValueError("sender and receiver must run in separate processes")
    if (int(metrics["sent"]) + int(metrics["send_failed"]) != work.count or
            int(metrics["received"]) + int(metrics["lost"]) != int(metrics["sent"]) or
            int(metrics["deadline_missed"]) > int(metrics["received"])):
        raise ValueError("inconsistent delivery counters")
    corrupt = any(int(metrics[name]) for name in ("invalid", "duplicates", "out_of_order"))
    received = int(metrics["received"])
    expected = ("invalid" if corrupt or not received else
                "complete" if received == work.count else "partial")
    if metrics["delivery_status"] != expected:
        raise ValueError("delivery status disagrees with counters")
    dropped = int(metrics["queue_dropped"])
    if (dropped != sum(int(metrics[k]) for k in DROP_COUNTERS) or
            dropped + int(metrics["unaccounted_lost"]) != int(metrics["lost"]) or
            int(metrics["queue_received"]) != int(metrics["queue_dequeued"]) + dropped or
            int(metrics["queue_dequeued"]) != received or
            int(metrics["queue_pending"]) or int(metrics["queue_waiting"]) or
            not 0 <= int(metrics["warmup_high_watermark"]) <= int(metrics["queue_high_watermark"]) <= work.pending):
        raise ValueError("inconsistent queue counters")
    for field in COUNTERS:
        if int(metrics[field]) < 0:
            raise ValueError(f"negative {field}")
    for field in MEASURES + RESOURCES:
        if field in RESOURCES and field not in metrics:
            continue
        if field in PER_DELIVERY and not int(metrics["received"]):
            continue
        value = float(metrics[field])
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"invalid {field}")


def measure(args, work, transport, overflow, repeat):
    row = dict(suite=work.suite, repeat=repeat, transport=transport, overflow=overflow,
               block_timeout_ms=args.block_timeout_ms)
    row.update(work._asdict(), workers=args.worker_count,
               drain_ms=1000, run_status="ok", run_exit_code="",
               run_error="", metrics_valid=0)
    cmd = [str(args.binary), transport, "--size", str(work.payload_bytes),
           "--rate", str(work.rate_hz), "--count", str(work.count), "--warmup", str(work.warmup),
           "--pending", str(work.pending), "--drain-ms", str(row["drain_ms"]),
           "--overflow", overflow, "--block-timeout-ms", str(args.block_timeout_ms)]
    if args.writer_depth is not None:
        cmd.extend(["--writer-depth", str(args.writer_depth)])
    env = dict(os.environ, CMW_PATH=str(ROOT), CMW_IP="127.0.0.1")
    with tempfile.TemporaryDirectory(prefix="cmw-node-") as cwd, \
            tempfile.TemporaryFile(mode="w+", encoding="utf-8", errors="replace") as log:
        if args.override_config is not None:
            # Only the selected runs see this temporary scheduler setting.
            target = Path(cwd) / "conf/cmw.pb.conf"
            target.parent.mkdir()
            target.write_text(args.override_config, encoding="utf-8")
            env["CMW_PATH"] = cwd
        try:
            proc = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=log,
                                    stderr=subprocess.STDOUT, start_new_session=True)
        except OSError as exc:
            row.update(run_status="launch_error", run_error=str(exc))
            return row
        try:
            proc.wait(timeout=args.timeout)
        except subprocess.TimeoutExpired:
            row.update(run_status="timeout", run_error=f"exceeded {args.timeout:g}s")
        finally:
            # The benchmark forks a peer. On timeout or Ctrl-C stop the pair.
            if proc.returncode is None:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait()
        row["run_exit_code"] = proc.returncode
        metrics, diagnostic = parse_output(log, transport)

    # Older baseline binaries predate the per-subscriber overflow counter.
    metrics.setdefault("queue_dropped_overload", "0")
    for key, value in metrics.items():
        if key not in row:
            row[key] = value
        elif value != str(row[key]):
            row["reported_" + key] = value
    if proc.returncode and not row["run_error"]:
        row.update(run_status="failed", run_error=f"exit {proc.returncode}")
    try:
        validate(metrics, work)
        if metrics["overflow"] != overflow or int(metrics["block_timeout_ms"]) != args.block_timeout_ms:
            raise ValueError("unexpected overflow policy or timeout")
        expected_depth = (args.writer_depth or 2) if transport == "rtps" else 0
        if int(metrics["writer_depth"]) != expected_depth:
            raise ValueError("unexpected RTPS writer depth")
        row["metrics_valid"] = 1
        if metrics["delivery_status"] == "invalid" and not row["run_error"]:
            row.update(run_status="invalid", run_error="invalid deliveries")
    except (KeyError, ValueError) as exc:
        if not row["run_error"]:
            row.update(run_status="parse_error", run_error=f"missing or invalid metric: {exc}")
    if row["run_error"] and diagnostic:
        row["run_error"] += " | " + diagnostic
    return row


def aggregate(work, transport, rows, overflow=None):
    # Retain reported error counts, but only compare successful complete/partial runs.
    valid = [row for row in rows if int(row["metrics_valid"])]
    usable = [row for row in valid if row["run_status"] == "ok"]
    delivered = [row for row in usable if int(row["received"])]
    result = dict(suite=work.suite, payload_bytes=work.payload_bytes, transport=transport,
                  overflow=rows[0]["overflow"] if rows else overflow,
                  block_timeout_ms=rows[0]["block_timeout_ms"] if rows else None)
    result.update(work._asdict(), workers=rows[0].get("workers") if rows else None,
                  writer_depth=valid[0].get("writer_depth") if valid else None,
                  drain_ms=1000, runs=len(rows), measured_runs=len(valid),
                  median_runs=len(usable), failed_runs=len(rows) - len(usable))
    for status in ("complete", "partial", "invalid"):
        result[status + "_runs"] = sum(row["delivery_status"] == status for row in valid)
    for field in COUNTERS:
        result[field + "_total"] = sum(int(row[field]) for row in valid) if valid else ""
    # Missed deadlines count received frames only. Keep missing deliveries separate.
    result["undelivered_total"] = (result["attempted_total"] - result["received_total"]
                                   if valid else "")
    result["delivery_pct"] = (100 * result["received_total"] / result["attempted_total"]
                              if valid else "")
    result["on_time_pct"] = (
        100 * (result["received_total"] - result["deadline_missed_total"]) / result["attempted_total"]
        if valid and work.rate_hz else "")
    rates = [1e9 * int(row["attempted"]) / int(row["tx_window_ns"])
             for row in usable if int(row.get("tx_window_ns", 0)) > 0]
    result["median_attempt_hz"] = median(rates) if rates else ""
    for field in COUNTERS + MEASURES + RESOURCES:
        sample = delivered if field in PER_DELIVERY else usable
        values = [float(row[field]) for row in sample if field in row]
        result["median_" + field] = median(values) if values else ""
    p99 = [float(row["p99_ns"]) for row in delivered]
    result["p99_min_ns"] = min(p99) if p99 else ""
    result["p99_max_ns"] = max(p99) if p99 else ""
    result["p99_range_ns"] = max(p99) - min(p99) if p99 else ""
    return result


def summarize(path, groups):
    with path.open("x", newline="", encoding="utf-8") as output:
        writer = None
        for (work, transport, overflow), rows in groups.items():
            result = aggregate(work, transport, rows, overflow)
            if writer is None:
                writer = csv.DictWriter(output, fieldnames=list(result))
                writer.writeheader()
            writer.writerow(result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "build/cmw_benchmark_node")
    parser.add_argument("-o", "--output", type=Path, required=True, help="new raw CSV path")
    parser.add_argument("--repeat", type=int, default=5, help="rounds per workload (default 5)")
    parser.add_argument("--count", type=int, help="override the measured frames per run")
    parser.add_argument("--rate", type=int, help="override the target Hz for --suite paced")
    parser.add_argument("--suite", choices=("paced", "burst", "default", "all"), default="all")
    parser.add_argument("--pending", type=int, default=32, help="paced and burst depth (default 32)")
    parser.add_argument("--overflow", nargs="+", choices=POLICIES, default=["drop_oldest"],
                        help="rotate one or more pending queue policies (default drop_oldest)")
    parser.add_argument("--block-timeout-ms", type=int, default=100,
                        help="BLOCK wait in milliseconds (0 = indefinite, default 100)")
    parser.add_argument("--sizes", type=int, choices=[spec[0] for spec in PACED], nargs="+",
                        help="restrict the matrix to selected payload sizes in bytes")
    parser.add_argument("--transports", choices=TRANSPORTS, nargs="+", default=TRANSPORTS)
    parser.add_argument("--writer-depth", type=int, help="vary only RTPS writer history depth")
    parser.add_argument("--workers", type=int, help="override Classic worker count in a temporary config")
    parser.add_argument("--timeout", type=float, default=90, help="seconds per run (default 90)")
    args = parser.parse_args()
    if args.repeat < 1 or not 1 <= args.pending <= 65536:
        parser.error("require positive --repeat and --pending in 1..65536")
    if not 0 <= args.block_timeout_ms <= 60000:
        parser.error("require --block-timeout-ms in 0..60000")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--timeout must be finite and positive")
    if args.workers is not None and not 1 <= args.workers <= 128:
        parser.error("require 1..128 scheduler workers")
    matrix = [w for w in workloads(args.suite, args.pending)
              if not args.sizes or w.payload_bytes in args.sizes]
    if args.rate is not None:
        if args.suite != "paced" or not 1 <= args.rate <= 1000000:
            parser.error("--rate requires --suite paced and a frequency in 1..1000000 Hz")
        matrix = [work._replace(rate_hz=args.rate) for work in matrix]
    if args.count is not None:
        if not 1 <= args.count <= 1000000:
            parser.error("require --count in 1..1000000")
        matrix = [work._replace(count=args.count) for work in matrix]
    if not matrix:
        parser.error("the suite contains none of the selected sizes")
    transports = tuple(dict.fromkeys(args.transports))
    policies = tuple(dict.fromkeys(args.overflow))
    if args.writer_depth is not None and (transports != ("rtps",) or not 1 <= args.writer_depth <= 64):
        parser.error("--writer-depth requires --transports rtps and a depth of 1..64")
    args.binary = args.binary.resolve()
    if not args.binary.is_file() or not os.access(args.binary, os.X_OK):
        parser.error(f"not executable: {args.binary}")
    config = json.loads((ROOT / "conf/cmw.pb.conf").read_text(encoding="utf-8"))
    args.override_config = None
    if args.workers is not None:
        config["scheduler_conf"]["default_proc_num"] = args.workers
        args.override_config = json.dumps(config)
    args.worker_count = config["scheduler_conf"].get("default_proc_num") or 2
    summary = args.output.with_name(args.output.stem + "-summary.csv")
    if args.output.exists() or summary.exists():
        parser.error("choose new paths for both raw and summary CSV files")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.touch(exist_ok=False)
    groups = {(work, transport, policy): [] for work in matrix
              for transport in transports for policy in policies}
    total = len(groups) * args.repeat
    done = failures = partial = 0
    columns = []
    try:
        for repeat in range(1, args.repeat + 1):
            for index, work in enumerate(matrix):
                offset = (repeat - 1 + index) % len(transports)
                for transport in transports[offset:] + transports[:offset]:
                    start = (repeat - 1 + index + transports.index(transport)) % len(policies)
                    for policy in policies[start:] + policies[:start]:
                        row = measure(args, work, transport, policy, repeat)
                        columns = append_result(args.output, columns, row)
                        groups[work, transport, policy].append(row)
                        done += 1
                        failures += row["run_status"] != "ok"
                        partial += row.get("delivery_status") == "partial"
                        print(f"[{done}/{total}]", work.suite, work.payload_bytes, transport, policy,
                              row["run_status"], row.get("delivery_status", "-"), row["run_error"],
                              file=sys.stderr, flush=True)
    except KeyboardInterrupt:
        print("Interrupted. Saving completed runs.", file=sys.stderr)
        return 130
    finally:
        summarize(summary, groups)
        print(f"Saved {done}/{total} runs ({partial} partial, {failures} failed) "
              f"to {args.output} and {summary}", file=sys.stderr)
    return int(bool(failures))


if __name__ == "__main__":
    sys.exit(main())
