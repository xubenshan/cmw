"""Run both standalone roles over loopback without a fixed TCP port."""

import subprocess
import sys


def check(binary, *, synced=False, mismatch=False):
    common = [binary, "rtps", "--count", "8", "--rate", "100", "--strict"]
    if synced:
        common.append("--synced-clocks")
    with subprocess.Popen(common + ["--listen", "127.0.0.1:0"],
                          text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as receiver:
        try:
            greeting = receiver.stderr.readline().strip()
            if not greeting.startswith("waiting for publisher on 127.0.0.1:"):
                raise RuntimeError(f"receiver startup failed: {greeting}")
            address = greeting.split()[-1]
            command = common + ["--connect", address]
            if mismatch:
                command.extend(["--size", "64"])
            sender = subprocess.run(command, text=True, capture_output=True, timeout=18)
            output, errors = receiver.communicate(timeout=5)
        finally:
            if receiver.poll() is None:
                receiver.kill()
    if mismatch:
        if (sender.returncode != 1 or receiver.returncode != 1 or
                "workload mismatch" not in errors or "workload mismatch" not in sender.stderr):
            raise RuntimeError("peers did not reject inconsistent workloads")
        return
    if receiver.returncode or sender.returncode:
        raise RuntimeError(errors + sender.stderr + output)
    lines = [line for line in output.splitlines() if line.startswith("transport_rtps ")]
    if len(lines) != 1:
        raise RuntimeError(f"expected one result, got {output}")
    fields = dict(token.split("=", 1) for token in lines[0].split()[1:])
    if (fields["mode"] != "remote" or fields["received"] != "8" or
            fields["sender_pid"] == fields["receiver_pid"] or
            fields["delivery_status"] != "complete" or
            fields["latency_clock"] != ("realtime" if synced else "unavailable") or
            (fields["p99_ns"] == "NA") == synced):
        raise RuntimeError(f"invalid split-role result: {fields}")


if __name__ == "__main__":
    check(sys.argv[1])
    check(sys.argv[1], synced=True)
    check(sys.argv[1], mismatch=True)
