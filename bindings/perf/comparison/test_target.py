#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
"""Drive each comparison target over the public ZLink DEALER socket API."""
import argparse
import base64
from contextlib import contextmanager
import json
import os
from pathlib import Path
import select
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[3]
RUN_ID = "test"
CELL_ID = "stream-clientserver-comparison/1024/send-echo-test-cell"
READINESS_TIMEOUT_SECONDS = 10
STARTUP_FAILURE_TIMEOUT_SECONDS = 3
PROBE_TIMEOUT_SECONDS = 8
TARGET_EXIT_TIMEOUT_SECONDS = 5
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
def start_target(launcher, env):
    with subprocess.Popen([str(launcher), "send", "1024", RUN_ID, CELL_ID], stdout=subprocess.PIPE,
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


def check_target(launcher, env=None):
    env = dict(os.environ if env is None else env)
    for workload in (["send", "1024"], ["send", "1024", "1", "1", "1", "30000", "tcp://127.0.0.1:1"]):
        for supplied in ([], [RUN_ID]):
            rejected = subprocess.run([str(launcher), *workload, *supplied], input=b"",
                                      capture_output=True, env=env, timeout=STARTUP_FAILURE_TIMEOUT_SECONDS)
            assert rejected.returncode and not rejected.stdout and b"run and cell IDs" in rejected.stderr, rejected
    print("missing run or cell ID: both roles rejected before readiness", flush=True)
    with tempfile.TemporaryDirectory() as folder:
        library = Path(folder) / "libzlink.so.0"
        probe = Path(folder) / "target-probe"
        # Build before starting the targets that will receive the workload.
        with start_target(launcher, env) as (_, ready):
            library.write_bytes(Path(ready["loadedCoreFile"]).read_bytes())
        subprocess.run([
            "cc", "-std=c11", "-I", str(ROOT / "core/include"),
            str(Path(__file__).with_name("target_probe.c")), str(library),
            "-Wl,-rpath,$ORIGIN", "-o", str(probe),
        ], check=True)

        for case, reasons in CASES.items():
            with start_target(launcher, env) as (target, ready):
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("launcher", type=Path)
    args = parser.parse_args()
    check_target(args.launcher.resolve())
