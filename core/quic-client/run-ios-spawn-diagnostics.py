#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
import math
import os
from pathlib import Path
import signal
import statistics
import subprocess
import sys
import tempfile
import time

ATTEMPTS = 100
# Match the timeout of the 30+30 comparison in run 49133762858.
TIMEOUT_SECONDS = 35
ENTRY_MARKER = b"QUIC SPAWN ENTERED MAIN"


def spawn(udid, executable):
    command = ["xcrun", "simctl", "spawn", udid, executable]
    started = time.monotonic()
    with tempfile.TemporaryFile() as output:
        with subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT,
                              start_new_session=True) as child:
            stalled = False
            try:
                child.wait(timeout=TIMEOUT_SECONDS)
            except subprocess.TimeoutExpired:
                stalled = True
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                child.wait()
        elapsed = time.monotonic() - started
        output.seek(0)
        transcript = output.read()
    entered = ENTRY_MARKER in transcript.splitlines()
    if stalled:
        status = "post-main timeout" if entered else "pre-main timeout"
    else:
        status = "pass" if child.returncode == 0 and entered else "error"
    return status, elapsed, transcript.decode(errors="replace").strip()


def summarize(samples):
    durations = sorted(elapsed for _, elapsed in samples)
    pre_main = sum(status == "pre-main timeout" for status, _ in samples)
    post_main = sum(status == "post-main timeout" for status, _ in samples)
    errors = sum(status == "error" for status, _ in samples)
    p95 = durations[math.ceil(len(durations) * 0.95) - 1]
    return (f"{len(samples)} | {pre_main} | {post_main} | {errors} | "
            f"{durations[0]:.2f} | {statistics.median(durations):.2f} | {p95:.2f} | {durations[-1]:.2f}")


def main(udid, manifest):
    empty, static = Path(manifest).read_text().splitlines()
    probes = (("empty", empty), ("static", static))
    samples = {kind: [] for kind, _ in probes}
    for trial in range(1, ATTEMPTS + 1):
        # Alternate order so both apps see the simulator first equally often.
        for kind, executable in probes if trial % 2 else reversed(probes):
            status, elapsed, output = spawn(udid, executable)
            samples[kind].append((status, elapsed))
            print(f"{kind} {trial}/{ATTEMPTS} {status} {elapsed:.2f}s", flush=True)
            if status != "pass" and output:
                print(output, flush=True)
    summary = [
        "| App | Attempts | Pre-main timeouts | Post-main timeouts | Errors | Min (s) | Median (s) | P95 (s) | Max (s) |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        *(f"| {kind} | {summarize(results)} |" for kind, results in samples.items()),
    ]
    empty_stalled = any(status == "pre-main timeout" for status, _ in samples["empty"])
    static_stalled = any(status == "pre-main timeout" for status, _ in samples["static"])
    static_only = static_stalled and not empty_stalled
    if static_only:
        summary.append("Pre-main stalls occurred only in the statically linked app.")
    text = "\n".join(summary)
    print(text, flush=True)
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as output:
            print(text, file=output)
    return int(static_only or any(status in ("error", "post-main timeout")
                                 for results in samples.values() for status, _ in results))


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
