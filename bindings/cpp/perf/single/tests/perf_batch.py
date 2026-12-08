"""Exercise the default single batch and a request/reply batch override."""

import os
import subprocess
import sys
import tempfile
from pathlib import Path


def check_case(binary, pattern, size, batch, override):
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("PERF_SINGLE_", "PERF_CONNECT_READY_"))
    }
    env.update(PERF_SINGLE_DURATION_SECONDS="1", PERF_IO_THREADS="1", PERF_PART_COUNT="2")
    if override:
        env["PERF_SINGLE_BATCH"] = str(batch)

    run = subprocess.run(
        [binary, "current", "inproc", str(size)],
        env=env,
        capture_output=True,
        text=True,
        timeout=10,
    )
    print(run.stdout, end="")
    print(run.stderr, end="", file=sys.stderr)
    run.check_returncode()

    metrics = {}
    for line in run.stdout.splitlines():
        kind, lib, observed_pattern, transport, observed_size, metric, value = line.split(",")
        assert (kind, lib, observed_pattern, transport, observed_size) == (
            "RESULT", "current", pattern, "inproc", str(size)
        ), line
        assert metric not in metrics, line
        metrics[metric] = float(value)

    assert set(metrics) == {"throughput", "bandwidth", "latency", "latency_p95", "latency_p99"}
    assert metrics["throughput"] > 0
    assert abs(metrics["bandwidth"] - metrics["throughput"] * size / 1_000_000) <= 0.0005
    assert set(run.stderr.splitlines()) == {
        f"SOCKET_OPTIONS,{role},0,0,{batch}" for role in ("sender", "receiver")
    }


check_case(sys.argv[1], "PAIR", 65536, 64, False)
check_case(sys.argv[1], "PAIR", 64, 1025, True)
for size, batch in ((4096, 466), (16384, 7), (65536, 1)):
    check_case(sys.argv[2], "DEALER_ROUTER_REQREP", size, batch, False)
check_case(sys.argv[2], "DEALER_ROUTER_REQREP", 64, 3, True)

env = {key: value for key, value in os.environ.items() if not key.startswith("PERF_SINGLE_")}
env["PERF_SINGLE_BATCH"] = "1"
unsupported_size = subprocess.run(
    [sys.argv[2], "current", "inproc", "2048"],
    env=env,
    capture_output=True,
    text=True,
    timeout=10,
)
print(unsupported_size.stderr, end="", file=sys.stderr)
assert unsupported_size.returncode != 0
assert "no REQREP batch size for payload 2048" in unsupported_size.stderr
assert not unsupported_size.stdout


for name, binary in (
    ("PERF_SINGLE_SNDTIMEO_MS", sys.argv[1]),
    ("PERF_SINGLE_RCVTIMEO_MS", sys.argv[1]),
    ("PERF_SINGLE_PUBSUB_RCVTIMEO_MS", sys.argv[3]),
):
    invalid = subprocess.run(
        [binary, "--single-settings"],
        env={**env, name: "0"},
        capture_output=True,
        text=True,
        timeout=10,
    )
    print(invalid.stderr, end="", file=sys.stderr)
    assert invalid.returncode != 0
    assert name in invalid.stderr
    assert not invalid.stdout

with tempfile.TemporaryDirectory(prefix="cpp-single-report-test-") as directory:
    report = Path(directory) / "report.txt"
    copy = Path(directory) / "copy.txt"
    runner = Path(__file__).resolve().parents[1] / "run_comparison.py"
    subprocess.run(
        [sys.executable, str(runner), "PAIR", "--build-dir", str(Path(sys.argv[1]).parent),
         "--duration", "1", "--runs", "1", "--result-file", str(report), "--output", str(copy)],
        env={**env, "PERF_TRANSPORTS": "inproc", "PERF_MSG_SIZES": "64", "PERF_SINGLE_BATCH": "1024",
             "PERF_SINGLE_PUBSUB_RCVTIMEO_MS": "321"},
        check=True,
        timeout=10,
    )
    rendered = report.read_text(encoding="utf-8")
    assert copy.read_bytes() == report.read_bytes()
    lines = rendered.splitlines()
    for line in (
        "- timeout_seconds: 30",
        "- pubsub_rcvtimeo_ms: 321",
        "| PAIR | inproc | 64 | 1 | sender | 0 | 0 | 1024 |",
        "| PAIR | inproc | 64 | 1 | receiver | 0 | 0 | 1024 |",
        "- status: complete",
    ):
        assert line in lines, (line, rendered)

    assert any(
        line.startswith("RESULT,current,PAIR,inproc,64,throughput,")
        and 0 < float(line.rsplit(",", 1)[1]) < float("inf")
        for line in lines
    ), rendered
