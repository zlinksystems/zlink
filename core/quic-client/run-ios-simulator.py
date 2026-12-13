#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
import os
from pathlib import Path
import signal
import subprocess
import sys
import time


def run_suite(log_path, spawn_budget, case_budget, command):
    with log_path.open("wb") as output:
        with subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT,
                              start_new_session=True) as child:
            try:
                deadline = time.monotonic() + spawn_budget
                while child.poll() is None:
                    if any(line.startswith(b"QUIC BEGIN ") for line in log_path.read_bytes().splitlines()):
                        child.wait(timeout=case_budget)
                        break
                    if time.monotonic() >= deadline:
                        raise subprocess.TimeoutExpired(command, spawn_budget)
                    time.sleep(0.05)
            except subprocess.TimeoutExpired as error:
                print(f"Simulator suite exceeded its {error.timeout:g} s deadline", flush=True)
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                child.wait()
            print(f"Simulator suite exit status {child.returncode}", flush=True)
    transcript = log_path.read_text(errors="replace")
    print(transcript, end="")
    # The fixture leaves partial results for the named tests to check.
    if child.returncode != 0 and "QUIC SUITE COMPLETE" in transcript.splitlines():
        return 1
    return 0


def check_case(log_path, name):
    lines = log_path.read_text(errors="replace").splitlines()
    if f"QUIC PASS {name}" in lines:
        print(f"PASS {name}")
        return 0
    if f"QUIC FAIL {name}" in lines:
        print(f"FAIL {name}")
    elif f"QUIC BEGIN {name}" in lines:
        print(f"FAIL {name}: started without a result")
    else:
        print(f"FAIL {name}: simulator did not start this case")
    return 1


if __name__ == "__main__":
    mode, log, *args = sys.argv[1:]
    if mode == "run":
        spawn, cases, *command = args
        sys.exit(run_suite(Path(log), int(spawn), int(cases), command))
    if mode == "check":
        sys.exit(check_case(Path(log), *args))
    sys.exit(f"Unknown simulator test mode: {mode}")
