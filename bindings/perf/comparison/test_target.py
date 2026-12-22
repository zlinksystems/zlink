#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
"""Drive each comparison target, then its own request source, over the public ZLink socket API."""
import argparse
import base64
from contextlib import contextmanager
import json
import os
from pathlib import Path
import select
import subprocess
import tempfile

from run_cell import LANGUAGES, SOURCE_HANDLING_LANGUAGES, TARGET_HANDLINGS, configured_target_handling

ROOT = Path(__file__).resolve().parents[3]
RUN_ID = "test"
CELL_ID = "stream-clientserver-comparison/1024/send-echo-test-cell"
READINESS_TIMEOUT_SECONDS = 10
STARTUP_FAILURE_TIMEOUT_SECONDS = 3
PROBE_TIMEOUT_SECONDS = 8
TARGET_EXIT_TIMEOUT_SECONDS = 5
SOURCE_STREAMS = 4
SOURCE_PHASE_SECONDS = 1
SOURCE_DRAIN_MS = 5000
SOURCE_TIMEOUT_SECONDS = 2 * (SOURCE_PHASE_SECONDS + SOURCE_DRAIN_MS / 1000) + READINESS_TIMEOUT_SECONDS
CASES = {
    "identity": ("invalid request identity or payload", "invalid echo identity or payload"),
    "payload": ("invalid request identity or payload", "invalid echo identity or payload"),
    "token": ("unexpected workload operation kind",),
    "count": ("target validated more operations than source submitted",),
    "valid": (),
}


def body(case):
    payload = base64.b64encode(bytes((31 * i + 17 * (i // 251) + 29) % 256
                                    for i in range(1024))).decode()
    return json.dumps({
        "runId": RUN_ID, "cellId": CELL_ID, "resetSeq": "0", "phase": "warmup",
        "clientId": 0, "sequence": "1",
        "correlationId": "wrong" if case == "identity" else f"{CELL_ID}/warmup/0/1",
        "sentTicks": "1", "clockDomainId": "test-clock",
        "returnSpotId": None, "returnChannel": None,
        "payload": "A" + payload[1:] if case == "payload" else payload,
    })


@contextmanager
def start_target(launcher, env, handling, mode="send"):
    with subprocess.Popen([str(launcher), mode, "1024", RUN_ID, CELL_ID, *handling], stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, env=env) as target:
        try:
            if not select.select([target.stdout], [], [], READINESS_TIMEOUT_SECONDS)[0]:
                raise TimeoutError("target did not publish its endpoint")
            line = target.stdout.readline()
            if not line:
                _, errors = target.communicate(timeout=STARTUP_FAILURE_TIMEOUT_SECONDS)
                raise AssertionError(f"target failed before readiness: {errors.decode()}")
            yield target, json.loads(line)
        finally:
            if target.poll() is None:
                target.kill()
                target.wait()


def check_target(launcher, handling, env=None):
    env = dict(os.environ if env is None else env)
    for workload, last in ((["send", "1024"], handling),
                           (["send", "1024", "1", "1", "1", "30000", "tcp://127.0.0.1:1"], [])):
        for supplied in ([], [RUN_ID]):
            rejected = subprocess.run([str(launcher), *workload, *supplied, *last], input=b"",
                                      capture_output=True, env=env, timeout=STARTUP_FAILURE_TIMEOUT_SECONDS)
            assert rejected.returncode and not rejected.stdout and b"run and cell IDs" in rejected.stderr, rejected
    print("missing run or cell ID: both roles rejected before readiness", flush=True)
    if handling:
        rejected = subprocess.run([str(launcher), "send", "1024", RUN_ID, CELL_ID, "unknown"], input=b"",
                                  capture_output=True, env=env, timeout=STARTUP_FAILURE_TIMEOUT_SECONDS)
        assert rejected.returncode and not rejected.stdout, rejected
        print("unknown target handling: rejected before readiness", flush=True)
    with tempfile.TemporaryDirectory() as folder:
        library = Path(folder) / "libzlink.so.0"
        probe = Path(folder) / "target-probe"
        # Build before starting the targets that will receive the workload.
        with start_target(launcher, env, handling) as (_, ready):
            library.write_bytes(Path(ready["loadedCoreFile"]).read_bytes())
        subprocess.run([
            "cc", "-std=c11", "-I", str(ROOT / "core/include"),
            str(Path(__file__).with_name("target_probe.c")), str(library),
            "-Wl,-rpath,$ORIGIN", "-o", str(probe),
        ], check=True)

        for case, reasons in CASES.items():
            with start_target(launcher, env, handling) as (target, ready):
                sent = subprocess.run([str(probe), ready["endpoint"], case],
                                      input=body(case), text=True, capture_output=True,
                                      env=env, timeout=PROBE_TIMEOUT_SECONDS)
                if sent.returncode:
                    target_error = target.stderr.read().decode() if target.poll() is not None else ""
                    raise AssertionError((case, sent.stderr, target_error))
                output, errors = target.communicate(timeout=TARGET_EXIT_TIMEOUT_SECONDS)
                if reasons:
                    assert target.returncode != 0 and any(
                        reason in errors.decode() for reason in reasons
                    ), (case, target.returncode, output, errors)
                else:
                    assert target.returncode == 0, errors
                    assert json.loads(output)["peerFramesTotal"] == 1
                outcome = f"rejected (exit {target.returncode})" if reasons else "accepted (one frame)"
                print(f"{case}: {outcome}", flush=True)


def check_request_source(launcher, handling, source_handling, env=None):
    """A request stream advances at admission, so more requests than streams are in flight (perf README section 11.4)."""
    env = dict(os.environ if env is None else env)
    with start_target(launcher, env, handling, "request") as (target, ready):
        source = subprocess.run(
            [str(launcher), "request", "1024", str(SOURCE_STREAMS), str(SOURCE_PHASE_SECONDS),
             str(SOURCE_PHASE_SECONDS), str(SOURCE_DRAIN_MS), ready["endpoint"], RUN_ID, CELL_ID,
             *source_handling],
            input="START\n", text=True, capture_output=True, env=env, timeout=SOURCE_TIMEOUT_SECONDS)
        assert source.returncode == 0, source.stderr
        output, errors = target.communicate(timeout=TARGET_EXIT_TIMEOUT_SECONDS)
        assert target.returncode == 0, errors
        observed = json.loads(source.stdout.splitlines()[-1])
        assert json.loads(output)["peerFramesTotal"] == observed["submitted"], (output, observed)
        assert observed["completed"] > 0, observed
        peak = int(observed["metrics"]["load.inflight.max"])
        assert peak > SOURCE_STREAMS, f"{peak} requests in flight with {SOURCE_STREAMS} streams"
        print(f"request source: {peak} requests in flight with {SOURCE_STREAMS} streams", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("launcher", type=Path)
    parser.add_argument("--language", choices=LANGUAGES, required=True,
                        help="drive both target structures when target_handling.json lists this language")
    args = parser.parse_args()
    takes_handling = configured_target_handling(args.language, "send") is not None
    for handling in ([[name] for name in TARGET_HANDLINGS] if takes_handling else [[]]):
        print(f"target handling: {handling[0] if handling else 'not an argument'}", flush=True)
        check_target(args.launcher.resolve(), handling)
        source_handling = handling if args.language in SOURCE_HANDLING_LANGUAGES else []
        check_request_source(args.launcher.resolve(), handling, source_handling)
