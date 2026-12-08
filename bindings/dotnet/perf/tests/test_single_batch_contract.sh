#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0

set -euo pipefail

perf_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
runner="${perf_dir}/run_benchmarks.sh"
run_dir="$(mktemp -d)"
trap 'rm -rf -- "${run_dir}"' EXIT

unset PERF_SINGLE_BATCH PERF_SINGLE_HWM PERF_SINGLE_SNDHWM PERF_SINGLE_RCVHWM
unset PERF_SINGLE_SNDBUF PERF_SINGLE_RCVBUF PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES
args=(--transports inproc --duration 1 --runs 1 --results-dir "${run_dir}")

if "${runner}" "${args[@]}" --hwm 1 >"${run_dir}/unguarded.log" 2>&1; then
  echo "Unguarded single HWM override succeeded" >&2
  exit 1
fi
grep -q 'PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1' "${run_dir}/unguarded.log"

"${runner}" "${args[@]}" --pattern PAIR --msg-sizes 64,65536 \
  --results-tag batch-default >"${run_dir}/default.log" 2>&1 || {
  cat "${run_dir}/default.log" >&2
  exit 1
}
PERF_SINGLE_BATCH=7 "${runner}" "${args[@]}" --pattern ROUTER_ROUTER_REQREP \
  --msg-sizes 64 --batch 3 --reuse-build --results-tag batch-override \
  >"${run_dir}/override.log" 2>&1 || {
  cat "${run_dir}/override.log" >&2
  exit 1
}

python3 - "${run_dir}" <<'PY'
import pathlib
import sys

root = pathlib.Path(sys.argv[1])
for name, expected in (
    ("default", {("PAIR", 64): 1024, ("PAIR", 65536): 64}),
    ("override", {("ROUTER_ROUTER_REQREP", 64): 3}),
):
    rows = {}
    results = {}
    complete = False
    for line in (root / f"{name}.log").read_text().splitlines():
        if line.startswith("| ") and len(fields := line.strip("|").split("|")) == 9:
            pattern, transport, size, run, batch, *hwms = map(str.strip, fields)
            if pattern not in {pattern for pattern, size in expected}:
                continue
            assert transport == "inproc" and int(run) == 1, line
            assert hwms == ["0"] * 4, line
            assert (pattern, int(size)) not in rows, line
            rows[pattern, int(size)] = int(batch)
        if line.startswith("RESULT,current,"):
            _, _, pattern, transport, size, metric, value = line.split(",")
            assert transport == "inproc", line
            metrics = results.setdefault((pattern, int(size)), {})
            assert metric not in metrics, line
            metrics[metric] = float(value)
        if line == "- status: complete":
            complete = True

    assert complete and rows == expected and results.keys() == expected.keys(), (name, rows, results)
    for metrics in results.values():
        assert set(metrics) == {"throughput", "bandwidth", "latency", "latency_p95", "latency_p99"}
        assert metrics["throughput"] > 0, metrics
    print(f"PASS single batch {name}")
PY
