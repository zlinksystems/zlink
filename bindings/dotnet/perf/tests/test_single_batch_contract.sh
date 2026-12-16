#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0

set -euo pipefail

perf_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
runner="${perf_dir}/run_benchmarks.sh"
emitter="${perf_dir}/single/run_emit.py"
run_dir="$(mktemp -d)"
trap 'rm -rf -- "${run_dir}"' EXIT

unset PERF_SINGLE_BATCH PERF_SINGLE_HWM PERF_SINGLE_SNDHWM PERF_SINGLE_RCVHWM
unset PERF_SINGLE_SNDBUF PERF_SINGLE_RCVBUF PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES
unset PERF_SINGLE_TIMEOUT_SECONDS PERF_SINGLE_SNDTIMEO_MS PERF_SINGLE_RCVTIMEO_MS
unset PERF_SINGLE_PUBSUB_RCVTIMEO_MS
args=(--transports inproc --duration 1 --runs 1 --part-count 2 --results-dir "${run_dir}")

require_rejection() {
  local name="$1" expected="$2"
  shift 2
  local log="${run_dir}/${name}.log"
  if "${runner}" "${args[@]}" "$@" >"${log}" 2>&1 || ! grep -Fq "${expected}" "${log}"; then
    echo "Expected rejection for ${name} with '${expected}'" >&2
    cat "${log}" >&2
    exit 1
  fi
  echo "PASS single rejects ${name}"
}

run_case() {
  local name="$1"
  shift
  local log="${run_dir}/${name}.log"
  "${runner}" "${args[@]}" --results-tag "${name}" "$@" >"${log}" 2>&1 || {
    cat "${log}" >&2
    exit 1
  }
}

require_rejection unguarded-hwm 'PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1' --hwm 1
PERF_SINGLE_SNDTIMEO_MS=0 require_rejection send-timeout-zero \
  'PERF_SINGLE_SNDTIMEO_MS must be a positive 32-bit integer' --reuse-build
PERF_SINGLE_RCVTIMEO_MS=0 require_rejection receive-timeout-zero \
  'PERF_SINGLE_RCVTIMEO_MS must be a positive 32-bit integer' --reuse-build
PERF_SINGLE_PUBSUB_RCVTIMEO_MS=0 require_rejection pubsub-receive-timeout-zero \
  'PERF_SINGLE_PUBSUB_RCVTIMEO_MS must be a positive 32-bit integer' --reuse-build

PERF_SINGLE_RCVTIMEO_MS=1000 run_case one-way-default "$@" --pattern PAIR --msg-sizes 64,16384,65536
run_case router-reqrep-default --reuse-build --pattern ROUTER_ROUTER_REQREP \
  --msg-sizes 64,256,1024,4096,16384,65536
run_case dealer-reqrep-default --reuse-build --pattern DEALER_ROUTER_REQREP \
  --msg-sizes 4096,16384,65536
PERF_SINGLE_BATCH=7 PERF_SINGLE_PUBSUB_RCVTIMEO_MS=450 run_case override \
  --reuse-build --pattern ROUTER_ROUTER_REQREP \
  --msg-sizes 64 --batch 3
require_rejection reqrep-unsupported-size 'REQREP requires a message size in doc/perf/PERF_SINGLE_TEST_POLICY.md' \
  --reuse-build --pattern ROUTER_ROUTER_REQREP --msg-sizes 128 --duration 3
grep -Fxq -- '- timeout_seconds: 33' "${run_dir}/reqrep-unsupported-size.log"
echo "PASS single report uses the duration-based case timeout"
require_rejection reqrep-backpressure 'Request submit 2/2 returned Backpressured' \
  --reuse-build --pattern ROUTER_ROUTER_REQREP --msg-sizes 65536 --batch 2

python3 - "${run_dir}" "${emitter}" <<'PY'
import os
import pathlib
import re
import runpy
import sys
from unittest.mock import Mock, patch

root = pathlib.Path(sys.argv[1])
reqrep_batches = {64: 1024, 256: 1024, 1024: 1024, 4096: 466, 16384: 7, 65536: 1}
for name, expected in (
    ("one-way-default", {("PAIR", 64): 1024, ("PAIR", 16384): 256, ("PAIR", 65536): 64}),
    ("router-reqrep-default", {("ROUTER_ROUTER_REQREP", size): batch
                              for size, batch in reqrep_batches.items()}),
    ("dealer-reqrep-default", {("DEALER_ROUTER_REQREP", size): reqrep_batches[size]
                              for size in (4096, 16384, 65536)}),
    ("override", {("ROUTER_ROUTER_REQREP", 64): 3}),
):
    rows = {}
    results = {}
    complete = False
    lines = (root / f"{name}.log").read_text().splitlines()
    assert any(re.fullmatch(r"META,core_revision,[0-9a-f]{40}(-dirty)?", line)
               for line in lines), name
    assert lines.count("- timeout_seconds: 30") == 2, name
    if name == "one-way-default":
        assert lines.count("- pubsub_rcvtimeo_ms: 1000") == 2, name
    if name == "override":
        assert lines.count("- pubsub_rcvtimeo_ms: 450") == 2, name
    for line in lines:
        if line.startswith("| ") and len(fields := line.strip("|").split("|")) == 8:
            pattern, transport, size, run, role, sndhwm, rcvhwm, batch = map(str.strip, fields)
            if pattern not in {pattern for pattern, size in expected}:
                continue
            assert transport == "inproc" and int(run) == 1, line
            assert sndhwm == rcvhwm == "0", line
            assert role in ("sender", "receiver"), line
            assert (pattern, int(size), role) not in rows, line
            rows[pattern, int(size), role] = int(batch)
        if line.startswith("RESULT,current,"):
            _, _, pattern, transport, size, metric, value = line.split(",")
            assert transport == "inproc", line
            metrics = results.setdefault((pattern, int(size)), {})
            metrics[metric] = float(value)
        if line == "- status: complete":
            complete = True

    expected_rows = {(pattern, size, role): batch for (pattern, size), batch in expected.items()
                     for role in ("sender", "receiver")}
    assert complete and rows == expected_rows and results.keys() == expected.keys(), (name, rows, results)
    for (pattern, size), metrics in results.items():
        if pattern.endswith("_REQREP"):
            bandwidth = metrics["throughput"] * size / 1_000_000
            assert abs(metrics["bandwidth"] - bandwidth) < 0.001, (pattern, size, metrics)
    batches = ", ".join(f"{pattern} {size} B = {batch}" for (pattern, size), batch in expected.items())
    print(f"PASS single batch {name}: {batches}")

emitter = pathlib.Path(sys.argv[2]).resolve()
main = runpy.run_path(str(emitter))["main"]
namespace = main.__globals__
runtime = next(line.split(",", 2)[2] for line in (root / "one-way-default.log").read_text().splitlines()
               if line.startswith("META,core_runtime,"))
report = root / "windows-ipc.txt"
environment = {
    "PERF_TRANSPORTS": "",
    "PERF_MSG_SIZES": "64,256",
    "ZLINK_LIBRARY_PATH": runtime,
    "PERF_CORE_RUNTIME": "unused-runtime",
}
arguments = [str(emitter), "PAIR", "--result-file", str(report)]
benchmark = Mock()
with (patch.dict(os.environ, environment), patch.object(sys, "argv", arguments),
      patch.dict(namespace, {"IS_WINDOWS": True,
                             "resolve_dotnet_binary": lambda *_: str(emitter),
                             "run_command_with_metrics": benchmark})):
    assert namespace["select_transports"]() == ["tcp", "tls", "ws", "wss", "inproc"]
    os.environ["PERF_TRANSPORTS"] = "ipc"
    assert main() == 1
benchmark.assert_not_called()
report_lines = report.read_text().splitlines()
assert sum("| SKIP | SKIP | SKIP | SKIP | SKIP |" in line for line in report_lines) == 2
assert f"META,core_runtime,{runtime}" in report_lines
assert "- status: partial" in report_lines
assert "- reason: no measured case" in report_lines
assert not any(line.startswith("RESULT,current,") for line in report_lines)
print("PASS Windows defaults omit IPC and explicit IPC yields SKIP with renderer rc 1")

environment["PERF_TRANSPORTS"] = "inproc"
environment["PERF_MSG_SIZES"] = "64"
report = root / "renderer-validation.txt"
arguments = [str(emitter), "PAIR", "--result-file", str(report)]
throughput = "RESULT,dotnet,PAIR,inproc,64,throughput,"
for stdout, expected_rc in (
    (throughput + "abc", 1),
    (throughput + "2\n" + throughput + "2", 2),
    ("RESULT,dotnet,PAIR,inproc,64,speed,2", 2),
    ("RESULT,dotnet,PAIR,inproc,128,throughput,2", 2),
):
    benchmark = Mock(return_value={
        "returncode": 0, "timed_out": False, "stdout": stdout, "stderr": "",
    })
    with (patch.dict(os.environ, environment), patch.object(sys, "argv", arguments),
          patch.dict(namespace, {"resolve_dotnet_binary": lambda *_: str(emitter),
                                 "run_command_with_metrics": benchmark})):
        assert main() == expected_rc, stdout
    benchmark.assert_called_once()
    if expected_rc == 1:
        assert "invalid throughput value 'abc'" in report.read_text(), stdout
        report.unlink()
    else:
        assert not report.exists(), stdout
print("PASS single forwards invalid values and malformed metric rows to the renderer")
PY
