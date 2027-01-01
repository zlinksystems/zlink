#!/usr/bin/env python3
"""Focused coordinator contract tests: CLI consumers, identity and histogram aggregation."""
import contextlib
import errno
import hashlib
import io
import json
import os
from pathlib import Path
import signal
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "runner"))

from launchers import declared_framework_version, launcher
from results import (BOUNDS, MAX_U64, _validate_null_reasons, aggregate, attach_binding_comparison,
                     export_latency, histogram_merge, read_binding_result, u64, write_json)
from roles import plan_roles
from runner import (
    OwnedProcesses,
    agreed_core_version,
    agreed_framework_version,
    build,
    cell_run,
    comparison,
    options,
    publish_listener_endpoints,
    role_executables,
    run_exit_code,
)
from scenarios import (BY_NAME, ROLE_KINDS, SCENARIOS, STREAM_COMPARISON_WARMUP_SECONDS, expand, owner_files,
                       values)
from store import RunStore


class DiagnosticEnvironmentTests(unittest.TestCase):
    def test_cpp_request_construction_is_accounted_after_begin(self):
        root = Path(__file__).resolve().parents[2] / "languages" / "cpp" / "perf"
        sites = (
            ("actor_caller_server/actor_no_bind_request_echo_scenario.hpp", "actors.request ("),
            ("channel_server/s2s_channel_to_spot_request_echo_scenario.hpp", "route.request_to_spot ("),
            ("channel_server/channel_echo_only_scenario.hpp", "route.request_to_channel ("),
        )
        for relative, call in sites:
            with self.subTest(relative=relative):
                source = (root / relative).read_text()
                method = source[source.index("std::optional<request_iteration_t> request (int stream)"):]
                begin = method.index("begin_operation (started")
                creation = method.index(call, begin)
                self.assertLess(method.index("try {", begin), creation)
                self.assertLess(creation, method.index("catch (...) {", creation))
                self.assertIn("complete_operation (started, std::current_exception ())", method)

    def test_cpp_diagnostic_enables_the_framework_mesh_trace(self):
        with tempfile.TemporaryDirectory() as folder:
            cell = Path(folder)
            (cell / "logs").mkdir()
            (cell / "tmp").mkdir()
            owned = OwnedProcesses(cell, None)
            with patch("runner.subprocess.Popen") as start, patch("runner.write_json"):
                try:
                    owned.start("server", ["server"], diagnostics="cpp")
                    self.assertEqual(start.call_args.kwargs["env"]["ZLINK_CPP_MESH_TRACE"], "1")
                    owned.start("server-normal", ["server"])
                    self.assertIsNone(start.call_args.kwargs["env"])
                    owned.start("server-node", ["server"], diagnostics="node")
                    self.assertIsNone(start.call_args.kwargs["env"])
                finally:
                    for log in owned.logs:
                        log.close()


class OwnedProcessCleanupTests(unittest.TestCase):
    @unittest.skipUnless(os.name == "posix", "The crash and SIGTERM cases require POSIX signals")
    def test_cleanup_exit_codes_control_cell_validity(self):
        config = {"language": "dotnet", "runId": "r", "cellId": "c", "configHash": "h",
                  "scenario": "session-echo-only", "workload": {"payloadSize": 1}, "topology": None}
        metrics = {"messages.sent": "1", "messages.completed": "1", "messages.failed": "0",
                   "messages.timeout": "0", "messages.cancelled": "0", "messages.inflightAtEnd": "0",
                   "errors.byKind": {}, "errors.harness": {}, "errors.language": {},
                   "throughput.messagesPerSec": 1.0, "throughput.megabytesPerSec": 0.0}
        for direction in ("request", "send", "reply", "event"):
            metrics["applicationMessages." + direction] = "0"
            metrics["applicationPayloadBytes." + direction] = "0"

        crash = ("import os, resource, signal; resource.setrlimit(resource.RLIMIT_CORE, (0, 0)); "
                 "os.kill(os.getpid(), signal.SIGSEGV)")
        normal = "import pathlib, sys, time; pathlib.Path(sys.argv[1]).touch(); time.sleep(30)"
        ignore_term = ("import pathlib, signal, sys, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                       "pathlib.Path(sys.argv[1]).touch(); time.sleep(300)")
        terminated_143 = ("import pathlib, signal, sys, time; "
                          "signal.signal(signal.SIGTERM, lambda *_: sys.exit(128 + signal.SIGTERM)); "
                          "pathlib.Path(sys.argv[1]).touch(); time.sleep(30)")
        cases = (
            ("crash", crash, "invalid", "already-exited"),
            ("ignore-term", ignore_term, "invalid", "wait-ready"),
            ("term-exit", normal, "valid", "wait-ready"),
            ("term-exit-143", terminated_143, "valid", "wait-ready"),
            ("exit-zero", "pass", "valid", "already-exited"),
        )
        for name, script, expected_status, start_state in cases:
            with self.subTest(process=name), tempfile.TemporaryDirectory() as directory:
                cell = Path(directory)
                (cell / "logs").mkdir()
                (cell / "tmp").mkdir()
                owner = OwnedProcesses(cell, None)
                if start_state == "wait-ready":
                    ready = cell / "tmp" / "ready"
                    process = owner.start(name, [sys.executable, "-c", script, str(ready)])
                    deadline = time.monotonic() + 5
                    while not ready.exists() and time.monotonic() < deadline:
                        if process.poll() is not None:
                            self.fail("SIGTERM-ignore process exited before registering its handler")
                        time.sleep(0.01)
                    self.assertTrue(ready.exists(), "SIGTERM-ignore process did not become ready")
                else:
                    process = owner.start(name, [sys.executable, "-c", script])
                    if start_state == "already-exited":
                        process.wait(timeout=5)

                cleanup_issues = owner.cleanup()
                issues = list(cleanup_issues or [])
                original = {"schemaVersion": 2, **{key: config[key] for key in ("runId", "cellId", "configHash")},
                            "role": "session", "roleInstance": 0, "resetSeq": "1", "phase": "complete",
                            "window": {"startTicks": "0", "endTicks": "1000000000", "measuredSeconds": 1.0},
                            "metrics": metrics, "histograms": {"latencyMs": histogram({0: 1})},
                            "nullReasons": {}, "provenance": {"pid": 1}, "clock": {}}
                write_json(cell / "server-session-0.json", original)
                result = aggregate(cell, config, [], ["server-session-0.json"], issues, ["server-session-0.json"])
                self.assertEqual(result["status"], expected_status)
                self.assertEqual(run_exit_code([result], SimpleNamespace(removal=None)),
                                 0 if expected_status == "valid" else 1)

                cleanup = json.loads((cell / "cleanup.json").read_text())
                entry = cleanup["ownedProcesses"][0]
                self.assertIn("exitCode", entry)
                self.assertIn("terminated", entry)
                self.assertTrue(entry["terminated"])
                if name in ("crash", "ignore-term"):
                    self.assertEqual([issue["code"] for issue in issues], ["OwnedProcessFailure"])
                    self.assertIn(name, issues[0]["message"])
                    self.assertEqual(entry["killed"], name == "ignore-term")
                    self.assertEqual(entry["terminationRequested"], name == "ignore-term")
                    self.assertEqual(entry["exitCode"], -signal.SIGSEGV if name == "crash" else -signal.SIGKILL)
                    hang = cell / "logs" / (name + "-hang.txt")
                    self.assertEqual(hang.exists(), name == "ignore-term")
                    if hang.exists():
                        self.assertRegex(hang.read_text(), r"state=\w userTicks=\d+ systemTicks=\d+ wait=")
                        self.assertIn("native stacks", hang.read_text())
                elif name in ("term-exit", "term-exit-143"):
                    expected_exit = -signal.SIGTERM if name == "term-exit" else 128 + signal.SIGTERM
                    self.assertEqual(entry["exitCode"], expected_exit)
                    self.assertTrue(entry["terminationRequested"])
                    self.assertFalse(entry["killed"])
                    self.assertFalse(issues)
                else:
                    self.assertEqual(entry["exitCode"], 0)
                    self.assertFalse(entry["terminationRequested"])
                    self.assertFalse(entry["killed"])
                    self.assertFalse(issues)


    def test_cleanup_kills_a_hung_process_even_when_it_cannot_be_recorded(self):
        script = ("import pathlib, signal, sys, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                  "pathlib.Path(sys.argv[1]).touch(); time.sleep(300)")
        with tempfile.TemporaryDirectory() as directory:
            cell = Path(directory)
            (cell / "logs").mkdir()
            (cell / "tmp").mkdir()
            owner = OwnedProcesses(cell, None)
            ready = cell / "tmp" / "ready"
            process = owner.start("hung", [sys.executable, "-c", script, str(ready)])
            deadline = time.monotonic() + 10
            while not ready.exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            with patch("hang.record", side_effect=OSError("disk full")), contextlib.redirect_stderr(io.StringIO()):
                issues = owner.cleanup()
            self.assertEqual(process.returncode, -signal.SIGKILL)
            self.assertEqual([issue["code"] for issue in issues], ["OwnedProcessFailure"])
            self.assertTrue((cell / "cleanup.json").exists())

    @unittest.skipUnless(os.name == "posix", "The stop order is observed through SIGTERM handlers")
    def test_cleanup_stops_the_requesting_process_while_its_target_still_runs(self):
        # The target starts first. A request left in flight at the window end needs its reply.
        target = ("import pathlib, signal, sys, time; ready, stopped = map(pathlib.Path, sys.argv[1:]); "
                  "signal.signal(signal.SIGTERM, lambda *_: (stopped.touch(), sys.exit(0))); "
                  "ready.touch(); time.sleep(30)")
        source = """import pathlib, signal, sys, time
ready, stopped = map(pathlib.Path, sys.argv[1:])
def stop(*_):
    until = time.monotonic() + 1
    while time.monotonic() < until:
        if stopped.exists():
            sys.exit(9)
        time.sleep(0.01)
    sys.exit(0)
signal.signal(signal.SIGTERM, stop)
ready.touch()
time.sleep(30)
"""
        with tempfile.TemporaryDirectory() as directory:
            cell = Path(directory)
            (cell / "logs").mkdir()
            (cell / "tmp").mkdir()
            owner = OwnedProcesses(cell, None)
            stopped = cell / "tmp" / "target-stopped"
            for name, script in (("target", target), ("source", source)):
                ready = cell / "tmp" / f"{name}-ready"
                process = owner.start(name, [sys.executable, "-c", script, str(ready), str(stopped)])
                deadline = time.monotonic() + 5
                while not ready.exists() and time.monotonic() < deadline:
                    self.assertIsNone(process.poll(), f"{name} exited before registering its handler")
                    time.sleep(0.01)
                self.assertTrue(ready.exists(), f"{name} did not become ready")

            self.assertFalse(owner.cleanup())
            self.assertTrue(stopped.exists())
            entries = json.loads((cell / "cleanup.json").read_text())["ownedProcesses"]
            self.assertEqual([(entry["name"], entry["exitCode"], entry["killed"]) for entry in entries],
                             [("target", 0, False), ("source", 0, False)])


class ListenerOwnershipTests(unittest.TestCase):
    def test_roles_only_request_os_binding_and_have_no_runner_reservation(self):
        args = options(["single", "--scenario", "pubsub-fanout-echo", "--subscriber-count", "2", *COMMON])
        cell = expand(args, False)[0]
        common = {"runId": "r", "cellId": "c", "configHash": "a" * 64, "language": "cpp",
                  "workload": {}, "worker": None, "store": None,
                  "diagnostics": lambda name: None, "provenance": {}}
        roles = plan_roles(cell, {"logical_streams": 4}, common, "tcp")
        for role in roles:
            self.assertEqual(role.config["metricsUrl"], "http://127.0.0.1:0")
            self.assertEqual(role.config["applicationTriggerUrl"], "http://127.0.0.1:0/app/perf/start")
            self.assertTrue(all(endpoint.endswith(":0") for endpoint in role.config["transportEndpoints"].values()))
            self.assertIsNone(role.manifest["metrics"]["baseUrl"])
            self.assertIsNone(role.manifest["applicationTriggerUrl"])
        owned = OwnedProcesses(Path("/unused"), None)
        self.assertFalse(hasattr(owned, "reserve"))
        self.assertFalse(hasattr(owned, "release"))
        self.assertFalse(hasattr(owned, "reservations"))

    def test_http_manifest_uses_only_the_atomic_startup_report(self):
        from runner import publish_http_endpoints
        role = {"role": "session", "roleInstance": 0, "metrics": {"baseUrl": None},
                "applicationTriggerUrl": None}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "startup.json"
            self.assertFalse(publish_http_endpoints(role, path))
            self.assertIsNone(role["metrics"]["baseUrl"])
            report = {"role": "session", "roleInstance": 0, "metricsUrl": "http://127.0.0.1:41001",
                      "applicationTriggerUrl": "http://127.0.0.1:41002/app/perf/start"}
            path.write_text(json.dumps(report))
            self.assertTrue(publish_http_endpoints(role, path))
            self.assertEqual(role["metrics"]["baseUrl"], report["metricsUrl"])
            self.assertEqual(role["applicationTriggerUrl"], report["applicationTriggerUrl"])
            report["metricsUrl"] = "http://127.0.0.1:0"
            path.write_text(json.dumps(report))
            with self.assertRaises(RuntimeError):
                publish_http_endpoints(role, path)
            path.write_text("[]")
            with self.assertRaises(RuntimeError):
                publish_http_endpoints(role, path)

    def test_readiness_never_calls_http_before_the_startup_report(self):
        from runner import wait_ready
        with tempfile.TemporaryDirectory() as directory:
            cell = Path(directory)
            (cell / "tmp").mkdir()
            role = {"role": "session", "roleInstance": 0, "metrics": {"baseUrl": None},
                    "applicationTriggerUrl": None}
            owned = OwnedProcesses(cell, None)
            workload = {"setupTimeoutMs": 1000, "adminTimeoutMs": 500}
            with patch("runner.get_json") as get, patch("runner.time.monotonic", side_effect=[0, 1]):
                with self.assertRaises(TimeoutError):
                    wait_ready(owned, [role], False, cell, "infrastructure", launcher("node"), workload)
                get.assert_not_called()
            (cell / "tmp/server-session-0-startup.json").write_text(json.dumps({
                "role": "session", "roleInstance": 0, "metricsUrl": "http://127.0.0.1:41001",
                "applicationTriggerUrl": "http://127.0.0.1:41002/app/perf/start"}))
            with patch("runner.get_json", return_value={"infrastructureReady": True}) as get:
                wait_ready(owned, [role], False, cell, "infrastructure", launcher("node"), workload)
                self.assertEqual(get.call_args.args[0], "http://127.0.0.1:41001/perf/ready")


COMMON = ["--language", "dotnet", "--perf-dir", "/tmp/perf"]


OVERFLOW_NS = int((BOUNDS[-1] + 1000) * 1e6)


def histogram(samples, overflow=0):
    counts = ["0"] * len(BOUNDS)
    for bucket, count in samples.items():
        counts[bucket] = str(count)
    return {"unit": "ms", "ticksUnit": "ns", "bounds": BOUNDS.copy(), "counts": counts,
            "overflow": str(overflow), "count": str(sum(samples.values()) + overflow),
            "sumNs": str(sum(int(BOUNDS[b] * 1e6) * n for b, n in samples.items()) + overflow * OVERFLOW_NS),
            "maxNs": str(OVERFLOW_NS) if overflow else str(int(BOUNDS[max(samples)] * 1e6)) if samples else None,
            "percentileMethod": "nearest-rank-bucket-upper-bound-capped-by-max"}


class HarnessTests(unittest.TestCase):
    def test_binding_comparison_requires_matching_conditions_and_records_both_rates(self):
        binding = {"transport": "DEALER-ROUTER", "language": "node", "mode": "request", "payloadSize": 1024,
                   "concurrency": 8, "warmupSeconds": 2.0, "durationSeconds": 5.0,
                   "completionBoundary": "typed-echo", "unit": "operations/s", "operationsPerSecond": 1000.0,
                   "metrics": {"load.inflight.mean": 8.0},
                   "sourceSendHwmBytes": 65536, "targetSendHwmBytes": 65536,
                   "sourceAppliedHwmBytes": 1048576, "targetAppliedHwmBytes": 1048576,
                   "provenance": {"command": "binding benchmark", **{
                       role: {"sourceFile": f"{role}.json", "artifactSha256": "a" * 64,
                              "loadedCoreSha256": "b" * 64, "loadedBindingSha256": "c" * 64}
                       for role in ("source", "target")}}}
        workload = {"payloadSize": 1024, "logicalStreams": 8, "warmupSeconds": 2.0, "durationSeconds": 5.0}
        with tempfile.TemporaryDirectory() as folder:
            cell = Path(folder)
            path = cell / "binding.json"
            path.write_text(json.dumps(binding))
            imported = read_binding_result(path, "node", "request", workload)
            processes = [{"sourceFile": "server-channel-0.json", "provenance": {"loadedCoreSha256": "b" * 64}}]
            result = attach_binding_comparison({"status": "valid", "baselineEligible": True,
                                                "servers": ["server-channel-0.json"],
                                                "processes": processes,
                                                "metrics": {"throughput.kops": 0.96, "load.inflight.mean": 8.0}},
                                               imported)
            self.assertAlmostEqual(result["bindingComparison"]["ratio"], 0.96)
            self.assertTrue(result["bindingComparison"]["meets95Percent"])
            diagnostic = attach_binding_comparison({"status": "valid", "baselineEligible": False,
                                                    "servers": ["server-channel-0.json"],
                                                    "processes": processes,
                                                    "metrics": {"throughput.kops": 0.96, "load.inflight.mean": 8.0}},
                                                   imported)
            self.assertIsNone(diagnostic["bindingComparison"]["meets95Percent"])
            for key, bad in (("language", "cpp"), ("mode", "send"), ("payloadSize", 4096),
                             ("concurrency", 7), ("warmupSeconds", 1.0), ("durationSeconds", 4.0),
                             ("completionBoundary", "send-admission"), ("operationsPerSecond", 0),
                             ("provenance", {})):
                with self.subTest(key=key):
                    changed = binding | {key: bad}
                    path.write_text(json.dumps(changed))
                    with self.assertRaises(ValueError):
                        read_binding_result(path, "node", "request", workload)

    def test_binding_comparison_is_written_once_with_the_aggregate(self):
        config = {"language": "node", "runId": "r", "cellId": "c", "configHash": "h",
                  "scenario": "stream-clientserver-comparison", "workload": {"payloadSize": 1024},
                  "topology": "clientserver"}
        binding = {"observation": {"transport": "DEALER-ROUTER", "language": "node", "mode": "send",
                                   "payloadSize": 1024, "concurrency": 8, "warmupSeconds": 2,
                                   "durationSeconds": 5, "completionBoundary": "send-admission",
                                   "unit": "operations/s", "operationsPerSecond": 1000,
                                   "metrics": {"load.inflight.mean": 8.0},
                                   "sourceSendHwmBytes": 65536, "targetSendHwmBytes": 65536,
                                   "sourceAppliedHwmBytes": 1048576, "targetAppliedHwmBytes": 1048576,
                                   "provenance": {"command": "binding benchmark", "sourceFile": "binding.log",
                                                  "artifactSha256": "a" * 64, **{
                                                      role: {"sourceFile": f"{role}.json", "artifactSha256": "a" * 64,
                                                             "loadedCoreSha256": "c" * 64, "loadedBindingSha256": "d" * 64}
                                                      for role in ("source", "target")}}}, "inputSha256": "b" * 64}

        def run(root, imported):
            metrics = {"messages.sent": "1", "messages.completed": "1", "messages.failed": "0",
                       "messages.timeout": "0", "messages.cancelled": "0", "messages.inflightAtEnd": "0",
                       "errors.byKind": {}, "errors.harness": {}, "errors.language": {},
                       "throughput.messagesPerSec": 0.2, "throughput.megabytesPerSec": 0.2 * 1024 / 1048576}
            inflight = {"load.inflight.max": "8", "load.inflight.mean": 7.6}
            metrics.update(inflight)
            for direction in ("request", "send", "reply", "event"):
                metrics["applicationMessages." + direction] = "1" if direction == "send" else "0"
                metrics["applicationPayloadBytes." + direction] = "1024" if direction == "send" else "0"
            original = {"schemaVersion": 2, "runId": "r", "cellId": "c", "configHash": "h",
                        "role": "channel", "roleInstance": 0, "resetSeq": "1", "phase": "complete",
                        "window": {"startTicks": "0", "endTicks": "5000000000", "measuredSeconds": 5},
                        "metrics": metrics, "histograms": {"latencyMs": histogram({0: 1})},
                        "nullReasons": {}, "provenance": {"pid": 100}, "clock": {}}
            write_json(root / "server-channel-0.json", original)
            with patch("results.write_json", wraps=write_json) as writes:
                result = aggregate(root, config, [], ["server-channel-0.json"], [],
                                   ["server-channel-0.json"], binding=imported,
                                   loaded_core_hashes={"server-channel-0": ["c" * 64]})
            self.assertEqual([call.args[0].name for call in writes.call_args_list],
                             ["result.json", "summary.json"])
            written = json.loads((root / "result.json").read_text())
            self.assertEqual(written["bindingComparison"], result["bindingComparison"])
            for key, value in inflight.items():
                self.assertEqual(written["metrics"][key], value)
            self.assertEqual(json.loads((root / "summary.json").read_text())["bindingComparison"],
                             result["bindingComparison"])
            self.assertEqual((root / "summary.txt").read_text().count("bindingRatio="), 1)
            self.assertEqual(result["status"], "valid")
            self.assertIsNotNone(result["bindingComparison"]["ratio"])

        with tempfile.TemporaryDirectory() as directory:
            run(Path(directory), binding)
        with tempfile.TemporaryDirectory() as directory:
            invalid = {**binding, "observation": {**binding["observation"], "operationsPerSecond": float("nan")}}
            with self.assertRaisesRegex(ValueError, "Out of range float"):
                run(Path(directory), invalid)
            self.assertFalse((Path(directory) / "summary.json").exists())

    def test_stream_clientserver_pilot_cells_and_rejections(self):
        for language in ("cpp", "node", "dotnet", "java", "kotlin"):
            for mode in ("request", "send"):
                args = options(["single", "--scenario", "stream-clientserver-comparison", "--mode", mode,
                                "--language", language, "--perf-dir", "/tmp/perf", "--payload-size", "1024",
                                "--logical-streams", "8", "--warmup-seconds", str(STREAM_COMPARISON_WARMUP_SECONDS),
                                "--duration-seconds", "5",
                                "--binding-result", "/tmp/binding.json"])
                cell = expand(args, False)[0]
                self.assertEqual((cell.mode, cell.topology, cell.payload), (mode, "clientserver", 1024))
                self.assertEqual([role.kind for role in cell.scenario.roles], ["channel", "channel"])
                common = {"runId": "r", "cellId": "c", "configHash": "a" * 64, "language": language,
                          "workload": {}, "worker": None, "store": None,
                          "diagnostics": lambda name: None, "provenance": {}}
                planned = plan_roles(cell, {"logical_streams": 8}, common, "tcp")
                self.assertEqual(planned[0].config["transportEndpoints"], {"clientserver": "tcp://127.0.0.1:0"})
                self.assertEqual(planned[1].config["transportEndpoints"], {})
                self.assertEqual(planned[1].peer_target, planned[0].name)
        valid = ["single", "--scenario", "stream-clientserver-comparison", "--perf-dir", "/tmp/perf",
                 "--language", "node", "--mode", "request", "--warmup-seconds", str(STREAM_COMPARISON_WARMUP_SECONDS),
                 "--duration-seconds", "5", "--binding-result", "/tmp/binding.json"]
        for extra in (["--mode", "publish"], ["--language", "ruby"],
                      ["--payload-size", "256"], ["--warmup-seconds", "1"],
                      ["--duration-seconds", "4"], ["--channel-topology", "routemesh"]):
            with self.subTest(extra=extra), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                options([*valid, *extra])
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            options(valid[:-2])  # missing binding result

    def test_phase_deadline_configuration(self):
        args = options(["single", "--scenario", "spot-worker-offload-echo", "--warmup-seconds", "2",
                        "--duration-seconds", "3", *COMMON])
        env = {key: None for key in ("cpuModel", "effectiveProcessorCount", "cpuQuota", "cpuset", "cpuAffinity", "memoryLimit", "runtimeOptions")}
        env["serializer"] = {"name": "typed JSON"}
        comparable, _ = comparison(args, expand(args, False)[0], env)
        workload = comparable["workload"]
        self.assertEqual(workload["drainTimeoutMs"], 30000)
        self.assertEqual(workload["socketSendTimeoutMs"], 35000)
        for removed in ("requestTimeoutMs", "correlationExpiryMs", "driverTimeoutMs"):
            self.assertNotIn(removed, workload)
        self.assertNotIn("workerTimeoutMs", comparable["worker"])

    def test_store_readiness_and_language_specific_cell_configuration(self):
        namespaces = []
        def docker_result(*command, **_kwargs):
            if command[0] == "inspect":
                return "true"
            if command[0] == "run":
                self.assertEqual(command[-1], "redis:7-alpine")
                return "b" * 64
            if command[-1] == "ping":
                return "PONG"
            if command[0] == "cp":
                namespaces.append(json.loads(Path(command[1]).read_text())["namespace"])
            if command[0] == "create":
                return f"{len(namespaces) + 1:064x}"
            if command[0] == "port":
                return "127.0.0.1:54321"
            if command[0] == "image":
                return json.dumps({"Id": "image-id", "RepoDigests": ["image-digest"]})
            if command[0] == "logs":
                return '{"version":"test","listen":"0.0.0.0:2379"}'
            return ""

        with tempfile.TemporaryDirectory() as output, \
                patch("store.docker", side_effect=docker_result), \
                patch("store.time.sleep") as wait, \
                patch("socket.socket") as socket_factory:
            connection = socket_factory.return_value.__enter__.return_value
            connection.connect_ex.side_effect = [errno.ECONNREFUSED, 0]
            store = RunStore("store-readiness-contract", Path(output), "dotnet")
            info = store.config("a" * 64)
            self.assertEqual(namespaces, [info["namespace"]])
            self.assertEqual(info["endpoint"], "http://127.0.0.1:54321")
            self.assertEqual(info["provider"], "etcd")
            self.assertEqual(connection.connect_ex.call_count, 2)
            connection.settimeout.assert_called_with(5)
            wait.assert_called_once_with(0.5)

        with tempfile.TemporaryDirectory() as output, \
                patch("store.docker", side_effect=docker_result), \
                patch("store.time.sleep") as wait, \
                patch("socket.socket") as socket_factory:
            connection = socket_factory.return_value.__enter__.return_value
            connection.connect_ex.return_value = 0
            store = RunStore("store-ready-contract", Path(output), "dotnet")
            info = store.config("b" * 64)
            self.assertEqual(namespaces[-1], info["namespace"])
            self.assertEqual(store.release_cell("b" * 64), [])
            other = store.config("c" * 64)
            self.assertNotEqual(info["containerId"], other["containerId"])
            self.assertNotEqual(info["namespace"], other["namespace"])
            self.assertEqual(namespaces[-1], other["namespace"])
            self.assertEqual(info["endpoint"], "http://127.0.0.1:54321")
            self.assertEqual(info["provider"], "etcd")
            wait.assert_not_called()

        with tempfile.TemporaryDirectory() as output, \
                patch("store.docker", side_effect=docker_result), \
                patch("store.time.monotonic", side_effect=[0, 60]), \
                patch("store.time.sleep") as wait, \
                patch("socket.socket") as socket_factory:
            connection = socket_factory.return_value.__enter__.return_value
            connection.connect_ex.return_value = errno.ECONNREFUSED
            with self.assertRaisesRegex(RuntimeError, "did not become ready within 60s"):
                RunStore("store-unreachable-contract", Path(output), "dotnet").acquire("c" * 64)
            wait.assert_not_called()

        with tempfile.TemporaryDirectory() as output, \
                patch("store.docker", side_effect=docker_result), \
                patch("socket.socket") as socket_factory:
            socket_factory.return_value.__enter__.return_value.connect_ex.return_value = 0
            info = RunStore("store-cpp", Path(output), "cpp").config("d" * 64)
            self.assertEqual(info["provider"], "etcd")
            self.assertTrue(info["image"].startswith("ghcr.io/zlinksystems/zlink-location:"))
            self.assertEqual(info["endpoint"], "http://127.0.0.1:54321")

    def test_cli_rejects_missing_consumer_and_nonfinite_values(self):
        bad = [
            ["single"],
            ["single", "--scenario", "session-echo-only", "--logical-streams", "1"],
            ["single", "--scenario", "session-echo-only", "--channel-topology", "routemesh"],
            ["single", "--scenario", "channel-echo-only", "--connections", "1"],
            ["single", "--scenario", "actor-no-bind-request-echo", "--connect-concurrency", "0"],
            ["single", "--scenario", "channel-echo-only", "--client-count", "2"],
            ["single", "--scenario", "session-echo-only", "--spot-count", "1"],
            ["single", "--scenario", "session-echo-only", "--mode", "send-send"],
            ["single", "--scenario", "session-echo-only", "--codec", "protobuf"],
            ["single", "--scenario", "session-echo-only", "--duration-seconds", "nan"],
            ["single", "--scenario", "session-echo-only", "--inflight", "1"],
            ["single", "--scenario", "session-echo-only", "--client-index", "0"],
            ["matrix", "--payload-size", "1024"],
            ["matrix", "--payload-sizes", "1024,1024"],
            ["matrix", "--run-id", "../escape"],
        ]
        for argv in bad:
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                options(argv + COMMON)

    def test_actor_preparation_stays_within_one_object_server_activation_limit(self):
        # §5 and MeshNode §5.1: every scenario preparing Actors on one Object Server defaults to 128 at once,
        # every other scenario keeps 256, and an explicit value always wins.
        def concurrency(scenario, extra=()):
            return values(BY_NAME[scenario], options(["single", "--scenario", scenario, *extra, *COMMON]))["connect_concurrency"]

        for scenario in SCENARIOS:
            extra = ("--mode", "request", "--warmup-seconds", "48", "--duration-seconds", "5", "--defer-binding-comparison") if scenario.comparison else ()
            expected = 128 if scenario.uses(objects="actor") else 256
            with self.subTest(scenario=scenario.name):
                self.assertEqual(expected, concurrency(scenario.name, extra))
        self.assertEqual(4, concurrency("actor-no-bind-request-echo", ["--connect-concurrency", "4"]))
        self.assertEqual(4, concurrency("cs-remote-session-actor-echo", ["--connect-concurrency", "4"]))

    def test_options_are_judged_by_the_scenario_table_in_both_directions(self):
        # (scenario, option arguments): every consumed option is accepted, every option a scenario does not consume is rejected.
        accepted = [
            ("session-echo-only", ["--connections", "8", "--connect-concurrency", "2", "--client-count", "2", "--mode", "request"]),
            ("cs-local-session-actor-echo", ["--connections", "8", "--terminal", "ordinary"]),
            ("channel-echo-only", ["--logical-streams", "8", "--channel-topology", "clientserver", "--connect-concurrency", "2"]),
            ("s2s-channel-to-spot-request-echo", ["--spot-count", "4", "--logical-streams", "8"]),
            ("s2s-channel-to-spot-send-send-echo", ["--mode", "send-send", "--channel-topology", "routemesh"]),
            ("s2s-spot-to-channel-request-echo", ["--terminal", "yield", "--spot-count", "1"]),
            ("spot-worker-offload-echo", ["--worker-task-millis", "3", "--worker-pool-size", "2", "--terminal", "ordinary", "--mode", "worker-offload"]),
            ("pubsub-fanout-echo", ["--subscriber-count", "3", "--mode", "publish"]),
            ("actor-no-bind-request-echo", ["--logical-streams", "8", "--connect-concurrency", "4"]),
        ]
        for scenario, extra in accepted:
            with self.subTest(scenario=scenario, extra=extra):
                options(["single", "--scenario", scenario, *extra, *COMMON])
        rejected = [
            ("session-echo-only", ["--worker-task-millis", "5"]),
            ("cs-remote-session-actor-echo", ["--spot-count", "1"]),
            ("cs-remote-session-actor-echo", ["--terminal", "yield"]),
            ("s2s-channel-to-spot-request-echo", ["--connections", "1"]),
            ("s2s-channel-to-spot-request-echo", ["--subscriber-count", "2"]),
            ("s2s-channel-to-spot-request-echo", ["--channel-topology", "routemesh"]),  # no Channel role: topology is na
            ("s2s-channel-to-spot-send-send-echo", ["--channel-topology", "clientserver"]),
            ("s2s-spot-to-channel-request-echo", ["--mode", "send-send"]),
            ("spot-no-await-echo", ["--worker-pool-size", "2"]),
            ("spot-no-await-echo", ["--terminal", "yield"]),
            ("spot-worker-offload-echo", ["--mode", "request"]),
            ("actor-no-bind-request-echo", ["--spot-count", "1"]),
            ("actor-no-bind-request-echo", ["--client-count", "2"]),
            ("pubsub-fanout-echo", ["--spot-count", "1"]),
            ("pubsub-fanout-echo", ["--mode", "request"]),
            ("channel-echo-only", ["--subscriber-count", "1"]),
            ("session-echo-only", ["--workload-config", "/tmp/w.json"]),
            ("session-echo-only", ["--endpoint-config", "/tmp/e.json"]),
        ]
        for scenario, extra in rejected:
            with self.subTest(scenario=scenario, extra=extra), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                options(["single", "--scenario", scenario, *extra, *COMMON])
        # spot-local-echo is a comparison-table name (§11.3), not a scenario; matrix axes are not overridden by options.
        for argv in (["single", "--scenario", "spot-local-echo"], ["matrix", "--terminal", "yield"],
                     ["matrix", "--scenario", "s2s-spot-to-channel-request-echo", "--spot-count", "1"],
                     ["matrix", "--channel-topology", "routemesh"], ["matrix", "--client-count", "2"]):
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                options(argv + COMMON)

    def test_matrix_cells_match_the_specification_counts(self):
        args = options(["matrix", *COMMON])
        cells = expand(args, True)
        per_payload = {payload: [c for c in cells if c.payload == payload] for payload in (1024, 4096)}
        # §5: 9 single-cell scenarios, §10.5 ordinary/yield x SpotId 1/16, §10.8 ordinary/yield, §11 two topologies + session.
        self.assertEqual({p: len(c) for p, c in per_payload.items()}, {1024: 18, 4096: 18})
        for cells_of_payload in per_payload.values():
            count = lambda name: sum(c.scenario.name == name for c in cells_of_payload)
            self.assertEqual(count("s2s-spot-to-channel-request-echo"), 4)
            self.assertEqual(count("spot-worker-offload-echo"), 2)
            self.assertEqual(count("channel-echo-only"), 2)
            self.assertEqual({(c.terminal, c.spot_count) for c in cells_of_payload if c.scenario.name == "s2s-spot-to-channel-request-echo"},
                             {("ordinary", 1), ("ordinary", 16), ("yield", 1), ("yield", 16)})
            self.assertEqual({c.terminal for c in cells_of_payload if c.scenario.name == "spot-worker-offload-echo"}, {"ordinary", "yield"})
        self.assertEqual({c.scenario.name for c in cells}, {s.name for s in SCENARIOS if not s.comparison})
        self.assertEqual(len(SCENARIOS), 14)  # §10's 11 scenarios, §11's two baselines and the comparison pilot
        self.assertEqual(BY_NAME["spot-no-await-echo"].references, ("spot-local-echo",))

    def test_variant_and_config_hash_follow_the_identity_format(self):
        env = {key: None for key in ("cpuModel", "effectiveProcessorCount", "cpuQuota", "cpuset", "cpuAffinity", "memoryLimit", "runtimeOptions")}
        env["serializer"] = {"name": "typed JSON"}
        for argv in (["--scenario", "s2s-spot-to-channel-request-echo", "--terminal", "yield", "--spot-count", "1"],
                     ["--scenario", "pubsub-fanout-echo", "--subscriber-count", "3"],
                     ["--scenario", "channel-echo-only", "--channel-topology", "clientserver"],
                     ["--scenario", "session-echo-only"]):
            args = options(["single", *argv, *COMMON])
            cell = expand(args, False)[0]
            config_hash = hashlib.sha256(comparison(args, cell, env)[1].encode()).hexdigest()
            self.assertRegex(cell.variant(config_hash), r"^(request|send-send|no-await|worker-offload|publish)-(ordinary|yield)-(routemesh|clientserver|na)-s(\d+|na)-n(\d+|na)-[0-9a-f]{64}$")
            self.assertEqual(cell.cell_id(config_hash), f"{cell.scenario.name}/{cell.payload}/{cell.variant(config_hash)}")
        # Not applicable parts are `na`; the hash changes with a comparison input such as the subscriber count.
        a = options(["single", "--scenario", "pubsub-fanout-echo", "--subscriber-count", "3", *COMMON])
        b = options(["single", "--scenario", "pubsub-fanout-echo", "--subscriber-count", "4", *COMMON])
        self.assertNotEqual(comparison(a, expand(a, False)[0], env)[1], comparison(b, expand(b, False)[0], env)[1])
        self.assertIn("-na-sna-n3-", expand(a, False)[0].variant("x"))

    def test_only_send_send_object_client_sources_skip_the_remote_target_wait(self):
        common = {"runId": "r", "cellId": "c", "configHash": "a" * 64, "language": "dotnet",
                  "workload": {}, "worker": None, "store": None,
                  "diagnostics": lambda name: None, "provenance": {}}
        skipping = set()
        for scenario in SCENARIOS:
            if scenario.comparison:
                continue
            args = options(["single", "--scenario", scenario.name, *(["--subscriber-count", "3"] if scenario.uses(count="subscribers") else []), *COMMON])
            cell = expand(args, False)[0]
            for role in plan_roles(cell, {"spot_count": cell.spot_count, "connections": 4, "logical_streams": 4},
                                  common, launcher("dotnet").stream_scheme):
                if not role.config["awaitRemoteTargets"]:
                    skipping.add((scenario.name, role.config["role"]))
        # Bad direction: the receivers, the request sources and the server-side send/send source (10.6) still wait.
        self.assertEqual(skipping, {("s2s-channel-to-spot-send-send-echo", "channel"), ("actor-no-bind-send-send-echo", "actor-caller")})

    def test_every_role_kind_gets_config_and_manifest_from_the_tables(self):
        self.assertEqual(len(ROLE_KINDS), 8)
        seen = set()
        for scenario in SCENARIOS:
            if scenario.comparison:
                continue
            args = options(["single", "--scenario", scenario.name, *(["--subscriber-count", "3"] if scenario.uses(count="subscribers") else []), *COMMON])
            cell = expand(args, False)[0]
            common = {"runId": "r", "cellId": "c", "configHash": "a" * 64, "language": "dotnet",
                      "workload": {}, "worker": None, "store": None,
                      "diagnostics": lambda name: None, "provenance": {}}
            planned = plan_roles(cell, {"spot_count": cell.spot_count, "connections": 4, "logical_streams": 4},
                                 common, launcher("dotnet").stream_scheme)
            expected = sum(3 if role.count else 1 for role in scenario.roles)
            self.assertEqual(len(planned), expected)
            self.assertEqual(sum(role.source for role in planned), 0 if scenario.driver == "clients" else 1)
            for role in planned:
                seen.add(role.config["role"])
                self.assertEqual(role.config["language"], "dotnet")
                self.assertIsNone(role.manifest["metrics"]["baseUrl"])
                self.assertIsNone(role.manifest["streamEndpoint"])
                self.assertEqual(role.config["spotIds"] == [], not any(r.objects == "spot" and r.kind == role.config["role"] for r in scenario.roles))
            if scenario.name == "s2s-spot-to-channel-send-send-echo":
                role_by_kind = {role.config["role"]: role for role in planned}
                self.assertEqual(role_by_kind["channel"].config["spotIds"], role_by_kind["spot"].config["spotIds"])
                self.assertEqual(len(role_by_kind["channel"].config["spotIds"]), cell.spot_count)
        self.assertEqual(seen, set(ROLE_KINDS))
        self.assertEqual(set(role_executables(options(["matrix", *COMMON]))), {"Client", *ROLE_KINDS.values()})

    def test_language_and_perf_dir_are_required_and_unknown_language_is_rejected(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            options(["single", "--scenario", "session-echo-only"])
        with self.assertRaises(ValueError):
            launcher("cobol")
        self.assertEqual(launcher("dotnet").command(Path("/p"), "Client")[0], "dotnet")

    def test_launcher_owns_each_languages_stream_scheme_and_loaded_artifact_markers(self):
        expected_schemes = {"dotnet": "tcp", "java": "tcp", "kotlin": "tcp", "node": "ws", "cpp": "tcp"}
        for language, scheme in expected_schemes.items():
            with self.subTest(language=language):
                selected = launcher(language)
                self.assertEqual(selected.stream_scheme, scheme)
                self.assertTrue(selected.loaded_artifact_markers)
        self.assertIn(".node", launcher("node").loaded_artifact_markers)
        self.assertIn("libzlink.so", launcher("java").loaded_artifact_markers)
        self.assertIn(".jar", launcher("java").loaded_artifact_markers)
        self.assertIn("libzlink.so", launcher("kotlin").loaded_artifact_markers)
        self.assertIn(".jar", launcher("kotlin").loaded_artifact_markers)
        self.assertIn("libzlink_framework.so", launcher("cpp").loaded_artifact_markers)

    def test_framework_listener_uses_os_assigned_port_without_runner_rebind(self):
        args = options(["single", "--scenario", "session-echo-only", *COMMON])
        cell = expand(args, False)[0]
        common = {
            "runId": "r",
            "cellId": "c",
            "configHash": "a" * 64,
            "language": "dotnet",
            "workload": {},
            "worker": None,
            "store": None,
            "diagnostics": lambda name: None,
            "provenance": {},
        }
        role = plan_roles(
            cell,
            {"spot_count": cell.spot_count, "connections": 4, "logical_streams": 4},
            common,
            "tcp",
        )[0]

        self.assertEqual(role.config["transportEndpoints"]["stream"], "tcp://127.0.0.1:0")
        self.assertFalse(hasattr(role, "ports"))

    def test_role_manifest_uses_publicly_reported_bound_endpoint(self):
        role = {
            "role": "session",
            "roleInstance": 0,
            "transportEndpoints": {"stream": None},
            "streamEndpoint": None,
        }
        ready = {
            "evidence": [
                {
                    "kind": "boundTransportEndpoints",
                    "source": "public Framework listener status",
                    "observedValue": {"stream": "tcp://127.0.0.1:41005"},
                }
            ]
        }

        publish_listener_endpoints(role, ready)

        self.assertEqual(role["transportEndpoints"], {"stream": "tcp://127.0.0.1:41005"})
        self.assertEqual(role["streamEndpoint"], "tcp://127.0.0.1:41005")

    def test_planned_stream_endpoint_uses_the_launcher_scheme(self):
        args = options(["single", "--scenario", "session-echo-only", *COMMON])
        cell = expand(args, False)[0]
        common = {"runId": "r", "cellId": "c", "configHash": "a" * 64, "language": "dotnet",
                  "workload": {}, "worker": None, "store": None, "diagnostics": lambda name: None, "provenance": {}}
        expected = {"dotnet": "tcp", "java": "tcp", "kotlin": "tcp", "node": "ws", "cpp": "tcp"}
        for language, scheme in expected.items():
            common["language"] = language
            planned = plan_roles(cell, {"spot_count": cell.spot_count, "connections": 4, "logical_streams": 4},
                                 common, launcher(language).stream_scheme)
            stream_roles = [role for role in planned if role.config["transportEndpoints"].get("stream")]
            self.assertTrue(stream_roles)
            for role in stream_roles:
                self.assertEqual(role.config["language"], language)
                endpoint = role.config["transportEndpoints"]["stream"]
                self.assertTrue(endpoint.startswith(scheme + "://"))
                self.assertIsNone(role.manifest["streamEndpoint"])

    def test_cell_comparison_excludes_run_identity_but_keeps_workload(self):
        env = {key: None for key in ("cpuModel", "effectiveProcessorCount", "cpuQuota", "cpuset", "cpuAffinity", "memoryLimit", "runtimeOptions")}
        env["serializer"] = {"name": "typed JSON"}
        a = options(["single", "--scenario", "session-echo-only", "--run-id", "first", "--connections", "8", *COMMON])
        b = options(["single", "--scenario", "session-echo-only", "--run-id", "second", "--connections", "8", *COMMON])
        cell_a, cell_b = expand(a, False)[0], expand(b, False)[0]
        self.assertEqual(comparison(a, cell_a, env)[1], comparison(b, cell_b, env)[1])
        self.assertEqual(comparison(a, cell_a, env)[0]["packageSource"], "published")
        b.connections = 9
        self.assertNotEqual(comparison(a, cell_a, env)[1], comparison(b, cell_b, env)[1])

    def test_fanout_comparison_records_language_timeout_configuration(self):
        env = {key: None for key in ("cpuModel", "effectiveProcessorCount", "cpuQuota", "cpuset", "cpuAffinity", "memoryLimit", "runtimeOptions")}
        env["serializer"] = {"name": "typed JSON"}
        for language in ("node", "dotnet", "java", "cpp"):
            with self.subTest(language=language):
                args = options(["single", "--scenario", "pubsub-fanout-echo", "--language", language, "--perf-dir", "/tmp/perf"])
                comparable, exact = comparison(args, expand(args, False)[0], env)
                expected = None if language == "node" else comparable["workload"]["socketSendTimeoutMs"]
                self.assertEqual(comparable["publisherChannel"].get("sendTimeoutMs", "missing"), expected)
                self.assertEqual(json.loads(exact)["publisherChannel"]["sendTimeoutMs"], expected)

    def test_load_config_has_no_window_and_publisher_records_no_drop(self):
        env = {key: None for key in ("cpuModel", "effectiveProcessorCount", "cpuQuota", "cpuset", "cpuAffinity", "memoryLimit", "runtimeOptions")}
        env["serializer"] = {"name": "typed JSON"}
        args = options(["single", "--scenario", "pubsub-fanout-echo", *COMMON])
        cell = expand(args, False)[0]
        comparable = comparison(args, cell, env)[0]
        workload = comparable["workload"]
        self.assertNotIn("inflight", workload)
        self.assertEqual(comparable["publisherChannel"], {"noDrop": True, "sendTimeoutMs": workload["socketSendTimeoutMs"]})
        common = {"runId": "r", "cellId": "c", "configHash": "a" * 64, "language": "cpp",
                  "workload": workload, "worker": None, "store": None, "diagnostics": lambda name: None, "provenance": {}}
        roles = plan_roles(cell, {"subscriber_count": cell.subscriber_count, "logical_streams": 4},
                           common, "tcp")
        publisher = next(role.config for role in roles if role.config["role"] == "publisher")
        self.assertIs(publisher["provenance"]["fanout"]["noDrop"], True)

    def test_workload_owns_timeouts_and_worker_has_no_queue_limit(self):
        env = {key: None for key in ("cpuModel", "effectiveProcessorCount", "cpuQuota", "cpuset", "cpuAffinity", "memoryLimit", "runtimeOptions")}
        env["serializer"] = {"name": "typed JSON"}
        args = options(["single", "--scenario", "session-echo-only", *COMMON])
        self.assertEqual(args.package_source, "published")
        local_args = options(["single", "--scenario", "session-echo-only", "--package-source", "local", *COMMON])
        self.assertEqual(local_args.package_source, "local")
        workload = comparison(args, expand(args, False)[0], env)[0]["workload"]
        self.assertEqual(workload["setupTimeoutMs"], 30000)
        for scenario in SCENARIOS:
            extra = ("--mode", "request", "--warmup-seconds", "48", "--duration-seconds", "5", "--defer-binding-comparison") if scenario.comparison else ()
            s_args = options(["single", "--scenario", scenario.name, *extra, *COMMON])
            s_workload = comparison(s_args, expand(s_args, False)[0], env)[0]["workload"]
            expected_timeout = 90000 if scenario.uses(objects="actor") else 30000
            with self.subTest(scenario=scenario.name):
                self.assertEqual(s_workload["setupTimeoutMs"], expected_timeout)
        self.assertEqual(workload["adminTimeoutMs"], 5000)
        self.assertNotIn("settleTimeoutMs", workload)
        worker_args = options(["single", "--scenario", "spot-worker-offload-echo", *COMMON])
        worker = comparison(worker_args, expand(worker_args, False)[0], env)[0]["worker"]
        self.assertNotIn("maxQueueLength", worker)

    def test_merged_quantiles_are_weighted_by_integer_samples(self):
        merged = histogram_merge([histogram({0: 99}), histogram({13: 1})])
        metrics, reasons = {}, {}
        export_latency(merged, "latency", "latencyMs", metrics, reasons)
        self.assertEqual(metrics["latency.p99Ms"], .01)
        self.assertEqual(merged["count"], "100")
        self.assertEqual(merged["sumNs"], "1190000")
        self.assertEqual(metrics["latency.maxMs"], .2)

    def test_percentile_is_capped_at_the_observed_maximum(self):
        value = histogram({1: 1})
        value["maxNs"] = "11000"
        value["sumNs"] = "11000"
        metrics, reasons = {}, {}
        export_latency(histogram_merge([value]), "latency", "latencyMs", metrics, reasons)
        self.assertEqual(metrics["latency.p50Ms"], .011)
        self.assertLessEqual(metrics["latency.p50Ms"], metrics["latency.maxMs"])

    def test_large_nearest_rank_never_loses_integer_precision(self):
        value = histogram({0: (MAX_U64 * 99 + 99) // 100}, overflow=MAX_U64 - (MAX_U64 * 99 + 99) // 100)
        metrics, reasons = {}, {}
        export_latency(histogram_merge([value]), "latency", "latencyMs", metrics, reasons)
        self.assertEqual(metrics["latency.p99Ms"], .01)

    def test_overflow_percentile_is_null_and_mean_uses_exact_sum(self):
        value = histogram_merge([histogram({0: 1}, overflow=1)])
        metrics, reasons = {}, {}
        export_latency(value, "latency", "latencyMs", metrics, reasons)
        self.assertEqual(metrics["latency.p50Ms"], .01)
        self.assertIsNone(metrics["latency.p95Ms"])
        self.assertEqual(reasons["/metrics/latency.p95Ms"]["lowerBoundMs"], BOUNDS[-1])
        self.assertEqual(metrics["latency.meanMs"], (0.01 + OVERFLOW_NS / 1e6) / 2)

    def test_mismatched_histogram_and_counter_overflow_are_failures(self):
        value = histogram({0: 1})
        value["bounds"][0] = .2
        with self.assertRaisesRegex(ValueError, "SchemaMismatch"):
            histogram_merge([value])
        with self.assertRaisesRegex(ValueError, "overflow"):
            histogram_merge([histogram({0: MAX_U64}), histogram({0: 1})])
        for value in (1, "01", "+1", "-1", str(MAX_U64 + 1)):
            with self.subTest(value=value), self.assertRaises(ValueError):
                u64(value)

    def test_existing_result_file_is_never_overwritten(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "result.json"
            write_json(path, {"value": "first"})
            with self.assertRaises(FileExistsError):
                write_json(path, {"value": "second"})
            self.assertEqual(json.loads(path.read_text()), {"value": "first"})

    def test_failed_warmup_preserves_public_error_counts_without_measured_metrics(self):
        config = {"language": "dotnet", "runId": "r", "cellId": "c", "configHash": "h", "scenario": "channel-echo-only",
                  "workload": {"payloadSize": 4096}, "topology": "routemesh"}
        source = {"schemaVersion": 2, **{key: config[key] for key in ("runId", "cellId", "configHash")},
                  "resetSeq": "0", "phase": "complete", "metrics": {
                      "messages.sent": "32", "messages.completed": "16", "messages.timeout": "16",
                      "errors.byKind": {"DeadlineExceeded": "16"}, "errors.harness": {}, "errors.language": {}},
                  "histograms": {}, "nullReasons": {}}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_json(root / "server-channel-0.json", source)
            result = aggregate(root, config, [], ["server-channel-0.json"], [], ["server-channel-0.json"])
            self.assertEqual(result["status"], "failed")
            self.assertFalse(result["baselineEligible"])
            self.assertIsNone(result["metrics"]["messages.completed"])
            failure = next(issue for issue in result["reasons"] if issue["code"] == "PreMeasurementFailure")
            self.assertEqual(failure["resetSeq"], "0")
            self.assertEqual(failure["errorCounts"]["errors.byKind"], {"DeadlineExceeded": "16"})
            summary = json.loads((root / "summary.json").read_text())
            self.assertIn(failure, summary["reasons"])

    def test_cs_aggregation_sums_owner_rates_and_separates_receiver_messages(self):
        config = {"language": "dotnet", "runId": "r", "cellId": "c", "configHash": "h", "scenario": "session-echo-only",
                  "workload": {"payloadSize": 1024}, "topology": None}
        def original(role, instance, successes, seconds, request_count, reply_count, inflight=0, failed=0):
            metrics = {"messages." + key: str(value) for key, value in {
                "sent": successes + inflight + failed, "completed": successes, "failed": failed,
                "timeout": 0, "cancelled": 0, "inflightAtEnd": inflight}.items()}
            metrics.update({"connections.requested": "1", "connections.connected": "1", "connections.failed": "0",
                            "errors.byKind": {}, "errors.harness": {}, "errors.language": {},
                            "load.inflight.max": "2", "load.inflight.mean": 1.5,
                            "throughput.messagesPerSec": (request_count + reply_count) / seconds,
                            "throughput.megabytesPerSec": (request_count + reply_count) * 1024 / seconds / 1048576})
            for direction, count in (("request", request_count), ("reply", reply_count), ("send", 0), ("event", 0)):
                metrics["applicationMessages." + direction] = str(count)
                metrics["applicationPayloadBytes." + direction] = str(count * 1024)
            return {"schemaVersion": 2, **{key: config[key] for key in ("runId", "cellId", "configHash")},
                    "role": role, "roleInstance": instance, "resetSeq": "1", "phase": "complete",
                    "window": {"startTicks": "0", "endTicks": str(int(seconds * 1e9)), "measuredSeconds": seconds},
                    "metrics": metrics, "histograms": {"latencyMs": histogram({0: successes}) if successes else histogram({})},
                    "nullReasons": {}, "provenance": {"pid": instance + 100}, "clock": {}}
        for has_lower_bound in (True, False):
            with self.subTest(has_lower_bound=has_lower_bound), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                client_zero = original("client", 0, 10, 1, 10, 0)
                client_zero["metrics"]["sourceProbe"] = None
                source_reason = {"code": "PUBLIC_OBSERVATION_UNSUPPORTED",
                                 "reason": "Source metric observation is unsupported.",
                                 "owner": "test/source"}
                if has_lower_bound:
                    source_reason["lowerBoundMs"] = None
                client_zero["nullReasons"] = {"/metrics/sourceProbe": source_reason}
                write_json(root / "client-0.json", client_zero)
                write_json(root / "client-1.json", original("client", 1, 90, 9, 90, 0))
                write_json(root / "server-session-0.json", original("session", 2, 0, 10, 0, 100))
                result = aggregate(root, config, ["client-0.json", "client-1.json"], ["server-session-0.json"], [], ["client-0.json", "client-1.json"])
                self.assertEqual(result["status"], "valid" if has_lower_bound else "invalid")
                if has_lower_bound:
                    self.assertEqual(result["metrics"]["messages.completed"], "100")
                    self.assertEqual(result["metrics"]["throughput.kops"], .02)
                    self.assertEqual(result["metrics"]["throughput.messagesPerSec"], 30)
                    self.assertEqual(result["metrics"]["applicationMessages.request"], "100")
                    self.assertEqual(result["metrics"]["applicationMessages.reply"], "100")
                    self.assertEqual(result["histograms"]["latencyMs"]["count"], "100")
                    self.assertIsNone(result["metrics"]["load.inflight.max"])
                    self.assertIsNone(result["metrics"]["load.inflight.mean"])
                    self.assertEqual(result["nullReasons"]["/metrics/load.inflight.mean"]["code"], "MULTIPLE_OWNERS")
                    self.assertIsNone(result["measuredSeconds"])
                    self.assertEqual(result["nullReasons"]["/measuredSeconds"]["code"], "MULTIPLE_OWNERS")
                    self.assertEqual(result["nullReasons"]["/metrics/sourceProbe"]["owner"], "test/source")
                    self.assertIsNone(result["nullReasons"]["/metrics/sourceProbe"]["lowerBoundMs"])
                else:
                    mismatch = next(issue for issue in result["reasons"] if issue["code"] == "SchemaMismatch")
                    self.assertEqual(mismatch["sourceFile"], "client-0.json")
                    self.assertIn("lowerBoundMs", mismatch["message"])
                for output in (root / "result.json", root / "summary.json"):
                    saved = json.loads(output.read_text())
                    self.assertTrue(all("lowerBoundMs" in reason for reason in saved["nullReasons"].values()))

    def test_all_scenario_results_keep_source_inflight_metrics(self):
        for scenario in SCENARIOS:
            with self.subTest(scenario=scenario.name), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                config = {"language": "dotnet", "runId": "r", "cellId": "c", "configHash": "h",
                          "scenario": scenario.name, "workload": {"payloadSize": 1024},
                          "topology": None, "subscriberCount": 1}
                metrics = {"messages." + outcome: "0" for outcome in
                           ("failed", "timeout", "cancelled", "inflightAtEnd")}
                metrics.update({"messages.sent": "1", "messages.completed": "1",
                                "messages.publishedInWindow": "1"})
                inflight = {"load.inflight.max": "1", "load.inflight.mean": 0.25}
                metrics.update(inflight)
                metrics.update({"errors.byKind": {}, "errors.harness": {}, "errors.language": {},
                                "throughput.messagesPerSec": 0, "throughput.megabytesPerSec": 0,
                                "connections.requested": "1", "connections.connected": "1",
                                "connections.failed": "0"})
                for direction in ("request", "send", "reply", "event"):
                    metrics["applicationMessages." + direction] = "0"
                    metrics["applicationPayloadBytes." + direction] = "0"
                original = {"schemaVersion": 2, **{key: config[key] for key in ("runId", "cellId", "configHash")},
                            "roleInstance": 0, "resetSeq": "1", "phase": "complete",
                            "window": {"startTicks": "0", "endTicks": "1000000000", "measuredSeconds": 1},
                            "metrics": metrics, "histograms": {"latencyMs": histogram({0: 1})},
                            "nullReasons": {}, "provenance": {"pid": 1}, "clock": {}}
                clients, servers = [], []
                if scenario.aggregation == "fanout-sequences":
                    servers = ["server-publisher-0.json", "server-subscriber-0.json"]
                    write_json(root / servers[0], {**original, "role": "publisher"})
                    delivery_latency = ["fanout.deliveryLatency." + suffix for suffix in
                                        ("meanMs", "p50Ms", "p95Ms", "p99Ms", "maxMs")]
                    subscriber = {**original, "role": "subscriber",
                                  "metrics": {**metrics, "fanout.duplicateEvents": "0",
                                              **dict.fromkeys((*inflight, *delivery_latency))},
                                  "histograms": {"fanoutDeliveryLatencyMs": None},
                                  "nullReasons": {}}
                    for pointer in [*(f"/metrics/{key}" for key in (*inflight, *delivery_latency)),
                                    "/histograms/fanoutDeliveryLatencyMs"]:
                        subscriber["nullReasons"][pointer] = {
                            "code": "NOT_APPLICABLE", "reason": "Test fixture", "lowerBoundMs": None}
                    write_json(root / servers[1], subscriber)
                    epoch = {"runId": "r", "cellId": "c", "resetSeq": "1", "phase": "measured"}
                    ranges = [{"first": "1", "last": "1"}]
                    write_json(root / "publisher-sequences.json",
                               {**epoch, "attemptedRanges": ranges, "windowSuccessRanges": ranges})
                    write_json(root / "subscriber-0-sequences.json",
                               {**epoch, "subscriberId": 0, "windowRanges": ranges, "duplicateEvents": "0"})
                elif scenario.driver == "clients":
                    clients = ["client-0.json"]
                    write_json(root / clients[0], {**original, "role": "client"})
                else:
                    role = next(role for role in scenario.roles if role.source)
                    servers = [f"server-{role.kind}-{role.instance}.json"]
                    write_json(root / servers[0], {**original, "role": role.kind, "roleInstance": role.instance})
                owners = owner_files(scenario, clients, config["subscriberCount"])
                result = aggregate(root, config, clients, servers, [], owners, scenario.aggregation)
                self.assertEqual(result["status"], "valid", result["reasons"])
                written = json.loads((root / "result.json").read_text())
                for key, value in inflight.items():
                    self.assertEqual(written["metrics"][key], value)

    def test_inflight_at_end_reconciles_without_an_echo_failure(self):
        config = {"language": "dotnet", "runId": "r", "cellId": "c", "configHash": "h", "scenario": "session-echo-only",
                  "workload": {"payloadSize": 1024}, "topology": None}
        metrics = {"messages." + key: str(value) for key, value in {
            "sent": 5, "completed": 3, "failed": 0, "timeout": 0, "cancelled": 0, "inflightAtEnd": 2}.items()}
        metrics.update({"errors.byKind": {}, "errors.harness": {}, "errors.language": {},
                        "throughput.messagesPerSec": 3, "throughput.megabytesPerSec": 0,
                        "connections.requested": "1", "connections.connected": "1", "connections.failed": "0",
                        "load.inflight.max": "2", "load.inflight.mean": 1.5})
        for direction in ("request", "send", "reply", "event"):
            metrics["applicationMessages." + direction] = "0"
            metrics["applicationPayloadBytes." + direction] = "0"
        original = {"schemaVersion": 2, **{key: config[key] for key in ("runId", "cellId", "configHash")},
                    "role": "client", "roleInstance": 0, "resetSeq": "1", "phase": "complete",
                    "window": {"startTicks": "0", "endTicks": "2000000000", "measuredSeconds": 2.0},
                    "metrics": metrics, "histograms": {"latencyMs": histogram({0: 3})}, "nullReasons": {},
                    "provenance": {"pid": 100}, "clock": {}}
        server = {**original, "role": "session", "roleInstance": 0,
                  "metrics": {**metrics, "messages.sent": "0", "messages.completed": "0", "messages.inflightAtEnd": "0",
                              "throughput.messagesPerSec": 0}}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_json(root / "client-0.json", original)
            write_json(root / "server-session-0.json", server)
            config["packageSource"] = "local"
            result = aggregate(root, config, ["client-0.json"], ["server-session-0.json"], [], ["client-0.json"])
        self.assertEqual(result["status"], "valid")
        self.assertFalse(result["baselineEligible"])
        self.assertEqual(result["metrics"]["messages.sent"], "5")
        self.assertEqual(result["metrics"]["messages.completed"], "3")
        self.assertEqual(result["metrics"]["messages.inflightAtEnd"], "2")
        self.assertFalse(any(issue["code"] == "EchoOutcomeFailure" for issue in result["reasons"]))
        self.assertEqual(result["metrics"]["load.inflight.max"], "2")
        self.assertEqual(result["metrics"]["load.inflight.mean"], 1.5)


class CoreVersionAgreementTest(unittest.TestCase):
    def test_all_roles_report_the_same_version(self):
        self.assertEqual(agreed_core_version({"a.json": "1.10.0", "b.json": "1.10.0"}, None), "1.10.0")

    def test_a_role_with_a_different_version_fails(self):
        with self.assertRaises(RuntimeError):
            agreed_core_version({"a.json": "1.10.0", "b.json": "1.9.0"}, None)

    def test_an_unreported_version_fails(self):
        with self.assertRaises(RuntimeError):
            agreed_core_version({"a.json": "1.10.0", "b.json": None}, None)

    def test_a_later_cell_must_match_the_version_already_recorded(self):
        with self.assertRaises(RuntimeError):
            agreed_core_version({"a.json": "1.9.0"}, "1.10.0")


class NullReasonValidationTests(unittest.TestCase):
    def test_code_must_be_allowed_and_pointer_must_resolve_to_null(self):
        reason = {"code": "NOT_APPLICABLE", "reason": "Not used.", "owner": "test", "lowerBoundMs": None}
        valid = {"metrics": {"sample": None}, "nullReasons": {"/metrics/sample": reason}}
        _validate_null_reasons("client.json", valid)
        cases = (
            {"metrics": {"sample": None}, "nullReasons": {"/metrics/sample": {**reason, "code": "SETTLE_INCOMPLETE"}}},
            {"metrics": {"sample": None}, "nullReasons": {"/metrics/sample": {**reason, "code": ["NOT_APPLICABLE"]}}},
            {"metrics": {"sample": 1}, "nullReasons": {"/metrics/sample": reason}},
        )
        for original in cases:
            with self.subTest(original=original), self.assertRaisesRegex(ValueError, "SchemaMismatch"):
                _validate_null_reasons("client.json", original)


class FrameworkVersionAgreementTest(unittest.TestCase):
    def test_packages_json_declares_all_supported_framework_versions(self):
        packages = json.loads((Path(__file__).resolve().parents[1] / "schema/packages.json").read_text())
        self.assertEqual(set(packages), {"dotnet", "cpp", "java", "kotlin", "node"})
        # README §6.5: one Framework version per language; languages may release patches separately.
        for language in packages:
            with self.subTest(language=language):
                self.assertRegex(declared_framework_version(language), r"^\d+\.\d+\.\d+$")

    def test_observed_package_version_mismatch_fails(self):
        with self.assertRaises(RuntimeError):
            agreed_framework_version("0.25.0", declared_framework_version("dotnet"))

    def test_runner_passes_declared_version_to_the_build_environment(self):
        from types import SimpleNamespace

        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(output=Path(directory), language="dotnet", perf_dir=Path("/tmp/perf"),
                                   package_source="local")
            with patch("runner.subprocess.run", return_value=SimpleNamespace(returncode=0)) as run:
                build(args, ["Client"])
        self.assertEqual(run.call_args.kwargs["env"]["ZLINK_PERF_FRAMEWORK_VERSION"],
                         declared_framework_version("dotnet"))
        self.assertEqual(run.call_args.kwargs["env"]["ZLINK_PERF_PACKAGE_SOURCE"], "local")

    def test_jvm_launchers_build_through_the_java_perf_build_script(self):
        perf = Path("/repo/framework/languages/java/perf")
        for language, perf_dir in (("java", perf), ("kotlin", perf / "kotlin")):
            with self.subTest(language=language):
                command = launcher(language).build(perf_dir, "Client")
                self.assertEqual(command[4:6], ["bash", str(perf / "scripts/build_role.sh")])
                self.assertEqual(command[6], str(perf))

    def test_missing_or_unreported_framework_version_fails(self):
        for observed, declared in ((None, "0.26.0"), ("0.26.0", None)):
            with self.subTest(observed=observed, declared=declared), self.assertRaises(RuntimeError):
                agreed_framework_version(observed, declared)


class ClientControlTests(unittest.TestCase):
    def test_command_reply_skips_a_late_prepared_report(self):
        import io
        import os
        from types import SimpleNamespace
        from runner import ClientControl

        read_end, write_end = os.pipe()
        os.write(write_end, b'{"type": "prepared", "ok": true, "snapshot": {}}\n{"ok": true, "response": {"phase": "complete"}}\n')
        os.close(write_end)
        with tempfile.TemporaryDirectory() as directory, os.fdopen(read_end, "rb") as stdout:
            control = ClientControl(SimpleNamespace(stdout=stdout, stdin=io.BytesIO()), Path(directory) / "control.log")
            self.assertEqual(control.call("stats", None, 1), {"phase": "complete"})
            control.log.close()


class RoleResetTests(unittest.TestCase):
    def test_trigger_or_reset_repeats_while_the_role_reports_undrained_work(self):
        from runner import AdminConflict, post_until_accepted

        url = "http://127.0.0.1:1/perf/reset"
        workload = {"adminTimeoutMs": 1000}
        ack = {"ok": True, "runId": "run", "cellId": "cell", "resetSeq": "1"}
        with patch("runner.post_json", side_effect=[AdminConflict("Admin HTTP 409: not drained"), ack]) as post:
            self.assertEqual(post_until_accepted(url, {}, workload, time.monotonic() + 5), ack)
        self.assertEqual(post.call_count, 2)
        with patch("runner.post_json", side_effect=AdminConflict("Admin HTTP 409: not drained")), \
                self.assertRaises(AdminConflict):
            post_until_accepted(url, {}, workload, time.monotonic() - 1)


class RunExitCodeTests(unittest.TestCase):
    def test_location_server_removal_failure_makes_the_run_fail(self):
        from types import SimpleNamespace

        valid_results = [{"status": "valid"}]
        self.assertEqual(run_exit_code(valid_results, SimpleNamespace(removal={"removed": True})), 0)
        self.assertEqual(run_exit_code(valid_results, SimpleNamespace(removal={"removed": False, "error": "still running"})), 1)
        self.assertEqual(run_exit_code([{"status": "failed"}], SimpleNamespace(removal=None)), 1)


class FailedRoleCollectionTests(unittest.TestCase):
    def test_missing_base_url_preserves_original_failure(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            scenario = SimpleNamespace(store=False, aggregation="sum", comparison=False)
            cell = SimpleNamespace(scenario=scenario, subscriber_count=None,
                                   cell_id=lambda _: "failed-cell")
            args = SimpleNamespace(output=output, run_id="test", language="cpp",
                                   perf_dir=output, binding_input=None)
            role = SimpleNamespace(name="server-channel-1", role="channel", config_file="role.json",
                                   manifest={"role": "channel", "roleInstance": 1,
                                             "metrics": {"baseUrl": None}},
                                   config={"provenance": {}, "diagnostics": None},
                                   executable="unused", peer_target=None)
            comparable = {"workload": {"clientCount": 0, "adminTimeoutMs": 1000},
                          "worker": None, "diagnostics": "Off"}
            env = {"commit": "test", "serializer": "json"}
            with patch("runner.comparison", return_value=(comparable, "test")), \
                    patch("runner.values", return_value={}), \
                    patch("runner.owner_files", return_value=[]), \
                    patch("runner.plan_roles", return_value=[role]), \
                    patch("runner.launcher", return_value=SimpleNamespace(stream_scheme="tcp", command=lambda *_: [])), \
                    patch("runner.OwnedProcesses.start"), \
                    patch("runner.wait_ready", side_effect=RuntimeError("readiness failed")), \
                    patch("runner.get_json") as get_json, \
                    patch("runner.aggregate", return_value={"status": "failed"}):
                self.assertEqual(cell_run(args, cell, env, SimpleNamespace()), {"status": "failed"})
            get_json.assert_not_called()
            failures = json.loads((output / "failed-cell" / "failure.json").read_text())
            self.assertEqual(failures[0]["message"], "RuntimeError: readiness failed")


if __name__ == "__main__":
    unittest.main()
