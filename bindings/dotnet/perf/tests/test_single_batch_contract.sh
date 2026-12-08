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
import json
import os
import pathlib
import re
import runpy
import subprocess
import sys
from unittest.mock import patch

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
            assert metric not in metrics, line
            metrics[metric] = float(value)
        if line == "- status: complete":
            complete = True

    expected_rows = {(pattern, size, role): batch for (pattern, size), batch in expected.items()
                     for role in ("sender", "receiver")}
    assert complete and rows == expected_rows and results.keys() == expected.keys(), (name, rows, results)
    for (pattern, size), metrics in results.items():
        assert set(metrics) == {"throughput", "bandwidth", "latency", "latency_p95", "latency_p99"}
        assert metrics["throughput"] > 0, metrics
        if pattern.endswith("_REQREP"):
            bandwidth = metrics["throughput"] * size / 1_000_000
            assert abs(metrics["bandwidth"] - bandwidth) < 0.001, (pattern, size, metrics)
    batches = ", ".join(f"{pattern} {size} B = {batch}" for (pattern, size), batch in expected.items())
    print(f"PASS single batch {name}: {batches}")

emitter = pathlib.Path(sys.argv[2]).resolve()
core_metadata = runpy.run_path(str(emitter))["core_report_metadata"]
prefix = root / "core-build"
runtime = prefix / "lib" / "libzlink.so"
runtime.parent.mkdir(parents=True)
runtime.touch()
manifest = root / "core-package-provenance.json"
release_revision = "a" * 40
manifest.write_text(json.dumps({"source": {"revision": release_revision}}))
environment = {"ZLINK_LIBRARY_PATH": str(runtime), "PERF_CORE_PACKAGE_PROVENANCE": str(manifest)}
with patch.dict(os.environ, environment):
    assert core_metadata() == (release_revision, "unknown")
    targets = prefix / "lib" / "cmake" / "zlink" / "zlinkTargets-release.cmake"
    targets.parent.mkdir(parents=True)
    targets.write_text(
        '# Generated CMake target import file for configuration "Release".\n'
        '  IMPORTED_LOCATION_RELEASE "${_IMPORT_PREFIX}/lib/libzlink.so"\n'
    )
    assert core_metadata() == (release_revision, "Release")

targets.unlink()
source = emitter.parents[4] / "core"
(prefix / "CMakeCache.txt").write_text(
    f"CMAKE_HOME_DIRECTORY:INTERNAL={source}\nCMAKE_BUILD_TYPE:STRING=RelWithDebInfo\n"
)
git = ["git", "-C", str(source)]
revision = subprocess.check_output(git + ["rev-parse", "HEAD"], text=True).strip()
if subprocess.check_output(git + ["status", "--porcelain"], text=True):
    revision += "-dirty"
with patch.dict(os.environ, {"ZLINK_LIBRARY_PATH": str(runtime), "PERF_CORE_PACKAGE_PROVENANCE": ""}):
    assert core_metadata() == (revision, "RelWithDebInfo")
print("PASS single Core provenance and build type")
PY
