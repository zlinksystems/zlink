#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
"""Exercise the public binding requester and target through the comparison runner."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "perf/comparison"))
from run_cell import TARGET_HANDLINGS
from test_target import CELL_ID, RUN_ID, check_request_source, check_target

CELL = Path(__file__).resolve().parents[3] / "perf/comparison/run_cell.py"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--runner", type=Path, required=True)
    parser.add_argument("--target-handling", choices=TARGET_HANDLINGS, required=True)
    args = parser.parse_args()
    handling = args.target_handling
    check_target(args.runner.resolve(), [handling])
    check_request_source(args.runner.resolve(), [handling], [handling])
    check_cells(args.runner, handling)


def check_cells(runner, handling):
    with tempfile.TemporaryDirectory() as folder:
        for mode in ("request", "send"):
            output = Path(folder) / f"{mode}.json"
            subprocess.run([
                sys.executable, str(CELL), "--language", "cpp", "--launcher", str(runner),
                "--peer-binary", str(runner), "--binary", str(runner),
                "--build-provenance", str(runner) + ".build.json", "--mode", mode,
                "--target-handling", handling,
                "--payload-size", "1024", "--concurrency", "4",
                "--warmup-seconds", "1", "--duration-seconds", "1", "--output", str(output),
                "--run-id", RUN_ID, "--cell-id", CELL_ID,
            ], check=True)
            result = json.loads(output.read_bytes())
            assert result["peerFramesTotal"] == result["submitted"]
            assert result["peerBytesReceived"] == result["peerFramesReceived"] * 1024
            assert result["transport"] == "DEALER-ROUTER"
            assert result["targetHandling"] == handling
            assert (result["sourceWorkers"] > 0) == (handling == "workers" and mode == "request")
            assert all(seconds > 0 for seconds in result["cpuSecondsPerOperation"].values())
            if mode == "request":
                source = json.loads(Path(f"{output}.source.json").read_bytes())
                assert int(source["metrics"]["load.inflight.max"]) > 4


if __name__ == "__main__":
    main()
