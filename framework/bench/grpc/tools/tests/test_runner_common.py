"""Contract checks for the shared server-driven runner steps."""

import json
import os
import socket
import subprocess
import tempfile
import unittest
from pathlib import Path


COMMON = Path(__file__).resolve().parents[2] / "runner_common.sh"


class RunnerCommonTest(unittest.TestCase):
    def test_trigger_uses_submit_concurrency_for_every_pattern(self):
        script = '''
source "$1"
curl() {
  while [[ $# -gt 0 ]]; do
    if [[ "$1" == -d ]]; then printf '%s' "$2"; return; fi
    shift
  done
}
trigger_phase http://127.0.0.1:5285 run cell "$2" 1024 active 5000
'''
        for pattern in ("request-serial", "request-backpressure", "send-saturation"):
            result = subprocess.run(["bash", "-c", script, "_", str(COMMON), pattern],
                                    capture_output=True, text=True, check=True)
            trigger = json.loads(result.stdout)
            self.assertEqual(trigger["submitConcurrency"], 8)
            self.assertEqual(trigger["requestWindow"], 100)
            self.assertNotIn("sendConcurrency", trigger)

    def test_warmup_settle_observes_all_phase_receives(self):
        # Active-only received stays zero while the target drains warmup sends.
        script = '''
source "$1"
COMMAND_SETTLE_MS=100
calls_file="$2"
echo 0 >"$calls_file"
curl() {
  if [[ "$*" == *source*/bench/stats* ]]; then
    printf '%s\\n' '{"completed":1079543,"currentInFlight":0}'
  else
    n=$(cat "$calls_file"); n=$((n + 1)); echo "$n" >"$calls_file"
    printf '{"received":0,"allPhaseMessages":%s,"errors":0}\\n' "$((n < 4 ? n : 4))"
  fi
}
settle_and_capture source target /dev/null allPhaseMessages
[[ $(cat "$calls_file") -ge 5 ]]
'''
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(["bash", "-c", script, "_", str(COMMON),
                                     str(Path(directory) / "calls")], capture_output=True, text=True)
        self.assertEqual(0, result.returncode, result.stderr)

    def test_kotlin_runner_accepts_supported_patterns_and_preserves_auxiliary_defaults(self):
        runner = COMMON.parent / "java" / "run_local_kotlin.sh"
        invocation = runner.read_text().split("bench_init kotlin", 1)[1].split('cd "${HERE}"', 1)[0]
        script = 'source "$1"; bench_init kotlin' + invocation + '\nIFS=,; printf "%s|%s" "${patterns[*]}" "${payloads[*]}"'
        base = {key: value for key, value in os.environ.items()
                if key not in ("PATTERNS", "PAYLOAD_SIZES", "IMPLEMENTATIONS", "QUICK_MEASURE")}
        for values, expected in [({}, "request-serial|1024"),
                                 ({"PATTERNS": "request-serial"}, "request-serial|1024"),
                                 ({"PATTERNS": "send-saturation", "PAYLOAD_SIZES": "1024,4096"},
                                  "send-saturation|1024,4096")]:
            result = subprocess.run(["bash", "-c", script, "_", str(COMMON)],
                                    env=base | values, capture_output=True, text=True)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(expected, result.stdout)
        result = subprocess.run(["bash", "-c", script, "_", str(COMMON)],
                                env=base | {"PATTERNS": "bogus-pattern"}, capture_output=True)
        self.assertNotEqual(0, result.returncode)

    def run_each_runner_init(self, values):
        """Runs each runner's own bench_init line; yields (runner, warmup|payloads result)."""
        runners = [*COMMON.parent.glob("*/run_local.sh"),
                   COMMON.parent / "java" / "run_local_kotlin.sh"]
        self.assertEqual(6, len(runners))
        base = {key: value for key, value in os.environ.items()
                if key not in ("PATTERNS", "PAYLOAD_SIZES", "IMPLEMENTATIONS", "QUICK_MEASURE",
                               "WARMUP_SECONDS", "DURATION_SECONDS", "RUNS")}
        for runner in sorted(runners):
            lines = iter(runner.read_text().splitlines())
            invocation = next(line for line in lines if line.startswith("bench_init "))
            while invocation.endswith("\\"):
                invocation += "\n" + next(lines)
            script = ('source "$1"; ' + invocation +
                      '\nIFS=,; printf "%s|%s" "$WARMUP_SECONDS" "${payloads[*]}"')
            yield runner, subprocess.run(
                ["bash", "-c", script, "_", str(COMMON)],
                env=base | values, capture_output=True, text=True,
            )

    def test_all_runners_default_to_quick_profile(self):
        for runner, result in self.run_each_runner_init({"QUICK_MEASURE": "1"}):
            with self.subTest(runner=runner):
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout, "3|64,1024,65536")

    def test_all_runners_accept_every_spec_payload_in_both_modes(self):
        # README §11 PAYLOAD_SIZES: one allowed set, 64/1024/4096/65536, in either mode.
        for mode in ("0", "1"):
            for runner, result in self.run_each_runner_init(
                    {"QUICK_MEASURE": mode, "WARMUP_SECONDS": "3", "PAYLOAD_SIZES": "64,1024,4096,65536"}):
                with self.subTest(runner=runner, quick_measure=mode):
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(result.stdout, "3|64,1024,4096,65536")

    def test_quick_profile_controls_and_raw_marker(self):
        script = '''
set -e
source "$1"
unset DURATION_SECONDS WARMUP_SECONDS RUNS PAYLOAD_SIZES IMPLEMENTATIONS PATTERNS
QUICK_MEASURE=1
bench_init c grpc-c request-serial
[[ "$WARMUP_SECONDS/$DURATION_SECONDS/$RUNS" == 3/5/1 ]]
IFS=,
[[ "${payloads[*]}" == 64,1024,65536 ]]
sleep() { printf '%s\n' "$1"; }
bench_begin_cell
bench_begin_cell
bench_record_quick_cell "$2"
'''
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "results.json"
            path.write_text(json.dumps({
                "metadata": {"warmupSeconds": 3},
                "cells": [{"payload_size": 65536}],
            }), encoding="utf-8")
            result = subprocess.run(
                ["bash", "-c", script, "_", str(COMMON), str(path)],
                capture_output=True, text=True, check=True,
            )
            self.assertEqual(result.stdout, "3\n")
            result = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(result["metadata"], {
                "warmupSeconds": 3, "measurementMode": "quick", "repetitions": 1,
            })
            self.assertEqual(result["cells"][0]["payload_size"], 65536)

    def test_game_json_cell_uses_existing_payload_range(self):
        script = '''
source "$1"
bench_skip_cell zlink-cpp-json request-serial 64 &&
bench_skip_cell zlink-framework-java-json request-serial 65536 &&
! bench_skip_cell zlink-cpp-json request-serial 1024 &&
! bench_skip_cell zlink-cpp-json request-serial 4096 &&
! bench_skip_cell zlink-cpp request-serial 64
'''
        subprocess.run(["bash", "-c", script, "_", str(COMMON)], check=True)

    def test_common_warmup_is_thirty_seconds(self):
        result = subprocess.run(["bash", "-c", 'source "$1"; unset QUICK_MEASURE WARMUP_SECONDS; bench_init c grpc-c request-serial; printf "%s" "$WARMUP_SECONDS"',
                                 "_", str(COMMON)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "30")

    def check_port(self, port):
        return subprocess.run(["bash", "-c", 'source "$1"; check_ports_free "$2" "$2"',
                               "_", str(COMMON), str(port)], capture_output=True).returncode

    def test_bind_probe_accepts_free_port_and_rejects_listener(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
            listener.listen()
            self.assertNotEqual(0, self.check_port(port))
        self.assertEqual(0, self.check_port(port))

    def test_bind_probe_rejects_listener_on_another_loopback_address(self):
        # gRPC listeners bind all interfaces; a 127.0.0.1-only probe misses this listener.
        with socket.socket() as listener:
            listener.bind(("127.0.0.2", 0))
            listener.listen()
            self.assertNotEqual(0, self.check_port(listener.getsockname()[1]))

    def test_bind_probe_rejects_time_wait_without_reuse(self):
        # The active closer leaves TIME_WAIT without SO_REUSEADDR. A later
        # SO_REUSEADDR listener still cannot bind that local port.
        with socket.socket() as listener, socket.socket() as client:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            client.connect(listener.getsockname())
            connection, _ = listener.accept()
            port = client.getsockname()[1]
            client.shutdown(socket.SHUT_WR)
            connection.recv(1)
            connection.close()
            client.recv(1)
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            with self.assertRaises(OSError):
                probe.bind(("127.0.0.1", port))
        self.assertNotEqual(0, self.check_port(port))

    def test_node_cell_without_submitted_still_checks_target_count(self):
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory) / "results.json"
            cell = {"implementation": "grpc-node", "pattern": "request-serial",
                    "completed": 3, "errors": 0, "abandoned": 0,
                    "target_stats": {"received": 3, "errors": 0}}
            result.write_text(json.dumps({"cells": [cell]}), encoding="utf-8")
            command = ["bash", "-c", 'source "$1"; verify_request_counts "$2"',
                       "_", str(COMMON), str(result)]
            self.assertEqual(0, subprocess.run(command, capture_output=True).returncode)
            cell["target_stats"]["received"] = 2
            result.write_text(json.dumps({"cells": [cell]}), encoding="utf-8")
            self.assertNotEqual(0, subprocess.run(command, capture_output=True).returncode)

    def test_merge_preserves_active_boundary_and_accounts_for_rejections(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = root / "results.json"
            target = root / "target.json"
            result.write_text(json.dumps({"cells": [{
                "pattern": "send-saturation", "submitted": 13, "completed": 13,
                "errors": 0, "abandoned": 0, "server_received_at_close": 7,
                "source_drain_ms": 4,
            }]}), encoding="utf-8")
            target.write_text(json.dumps({"received": 11, "errors": 0, "rejected": 2}),
                              encoding="utf-8")
            subprocess.run(["bash", "-c", 'source "$1"; merge_target_stats "$2" "$3" 6 false; '
                            'verify_request_counts "$2"', "_", str(COMMON), str(result), str(target)],
                           check=True, capture_output=True, text=True)
            cell = json.loads(result.read_text(encoding="utf-8"))["cells"][0]
            self.assertEqual(7, cell["server_received_at_close"])
            self.assertEqual(11, cell["target_stats"]["received"])
            self.assertEqual(10, cell["drain_ms"])

    def test_java_send_boundary_is_independent_of_settled_target_count(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = root / "results.json"
            target = root / "target.json"
            result.write_text(json.dumps({"cells": [{
                "implementation": "zlink-java", "pattern": "send-saturation",
                "submitted": 11, "completed": 11, "errors": 0, "abandoned": 0,
                "server_received_at_close": 7,
            }]}), encoding="utf-8")
            target.write_text(json.dumps({"received": 11, "errors": 0}), encoding="utf-8")
            subprocess.run(["bash", "-c", 'source "$1"; merge_target_stats "$2" "$3" 1 false; '
                            'verify_request_counts "$2"', "_", str(COMMON), str(result), str(target)],
                           check=True, capture_output=True, text=True)
            cell = json.loads(result.read_text(encoding="utf-8"))["cells"][0]
            self.assertEqual(7, cell["server_received_at_close"])
            self.assertEqual(11, cell["target_stats"]["received"])

    def test_settle_bound_records_snapshot_and_continues(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "target.json"
            script = '''
source "$1"
curl() {
  if [[ "$*" == *source*/bench/stats* ]]; then
    printf '%s\\n' '{"completed":0,"currentInFlight":0}'
  else
    printf '%s\\n' '{"received":1,"errors":0}'
  fi
}
settle_and_capture source target "$2" received 0
[[ "$SETTLE_BOUND_HIT" == true && -s "$2" ]]
'''
            subprocess.run(["bash", "-c", script, "_", str(COMMON), str(target)],
                           check=True, capture_output=True, text=True)
            self.assertEqual(1, json.loads(target.read_text(encoding="utf-8"))["received"])

    def test_bound_excludes_only_hit_cell_and_measures_the_next_cell(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = root / "results.json"
            target = root / "target.json"
            next_result = root / "next-results.json"
            result.write_text(json.dumps({"cells": [{
                "implementation": "grpc-java", "pattern": "send-saturation",
                "submitted": 1, "completed": 1, "errors": 0, "abandoned": 0,
                "server_received_at_close": 1,
            }]}), encoding="utf-8")
            script = '''
source "$1"
DURATION_SECONDS=1
active_result_path="$2"
active_count=0
trigger_phase() {
  if [[ "$6" == active ]]; then
    active_count=$((active_count + 1))
    printf '%s\\n' '{"cells":[{"implementation":"grpc-java","pattern":"send-saturation","submitted":1,"completed":1,"errors":0,"abandoned":0,"server_received_at_close":1}]}' >"$active_result_path"
  fi
  return 0
}
wait_for_idle() { return 0; }
curl() { printf '%s\\n' '{"currentInFlight":0}'; }
calls=0
settle_and_capture() {
  calls=$((calls + 1))
  SETTLE_MS=1
  if ((calls == 2)); then SETTLE_BOUND_HIT=true; else SETTLE_BOUND_HIT=false; fi
  if [[ "$3" != /dev/null ]]; then
    printf '%s\\n' '{"received":1,"errors":0}' >"$3"
  fi
}
bench_run_cell trigger source target run first grpc-java send-saturation 1024 1000 "$2" "$3"
active_result_path="$4"
bench_run_cell trigger source target run second grpc-java send-saturation 1024 1000 "$4" "$3"
[[ "$active_count" == 2 ]]
'''
            subprocess.run(["bash", "-c", script, "_", str(COMMON), str(result),
                            str(target), str(next_result)], check=True, capture_output=True, text=True)
            first = json.loads(result.read_text(encoding="utf-8"))["cells"][0]
            second = json.loads(next_result.read_text(encoding="utf-8"))["cells"][0]
            self.assertTrue(first["drain_bound_hit"])
            self.assertFalse(second["drain_bound_hit"])
            self.assertNotIn("contaminated", second)
            self.assertEqual(1, second["target_stats"]["received"])

    def test_warmup_terminal_bound_records_abandoned_without_active(self):
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory) / "results.json"
            script = '''
source "$1"
trigger_phase() { [[ "$6" == warmup ]]; }
wait_for_idle() { return 0; }
curl() { printf '%s\\n' '{"currentInFlight":7}'; }
settle_and_capture() { return 1; }
bench_run_cell trigger source target run cell grpc-java request-backpressure 1024 2000 "$2" /dev/null
'''
            subprocess.run(["bash", "-c", script, "_", str(COMMON), str(result)],
                           check=True, capture_output=True, text=True)
            cell = json.loads(result.read_text(encoding="utf-8"))["cells"][0]
            self.assertTrue(cell["contaminated"])
            self.assertEqual(cell["warmup_abandoned"], 7)
            self.assertEqual(cell["throughput_per_second"], 0)
            self.assertEqual(cell["bandwidth_mb_s"], 0)

    def test_warmup_bound_excludes_current_cell(self):
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory) / "results.json"
            script = '''
source "$1"
trigger_phase() { [[ "$6" == warmup ]]; }
wait_for_idle() { return 0; }
curl() { printf '%s\\n' '{"currentInFlight":0}'; }
settle_and_capture() { SETTLE_BOUND_HIT=true; SETTLE_MS=1; }
bench_run_cell trigger source target run cell grpc-java request-serial 1024 1000 "$2" /dev/null
'''
            subprocess.run(["bash", "-c", script, "_", str(COMMON), str(result)],
                           check=True, capture_output=True, text=True)
            cell = json.loads(result.read_text(encoding="utf-8"))["cells"][0]
            self.assertTrue(cell["contaminated"])
            self.assertNotIn("drain_bound_hit", cell)


if __name__ == "__main__":
    unittest.main()
