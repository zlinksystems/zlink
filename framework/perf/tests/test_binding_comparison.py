# SPDX-License-Identifier: Elastic-2.0
"""Import and validate a same-language binding comparison observation."""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "framework/perf/runner"))
from results import BOUNDS, aggregate, attach_binding_comparison, read_binding_result, write_json
import runner
from scenarios import STREAM_COMPARISON_WARMUP_SECONDS as WARMUP_SECONDS

TOOLS = ROOT / "bindings/perf/comparison"
RUN_ID = "matched-run"
CELL_ID = "stream-clientserver-comparison/1024/send-echo-none-snone-nnone-" + "a" * 64
HWM_FIELDS = {
    "sourceSendHwmBytes": 65536,
    "targetSendHwmBytes": 131072,
    "sourceAppliedHwmBytes": 1048576,
    "targetAppliedHwmBytes": 2097152,
}
sys.path.insert(0, str(TOOLS))

spec = importlib.util.spec_from_file_location("binding_cell", TOOLS / "run_cell.py")
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)


class BindingComparisonTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.folder = Path(directory.name)
        self.binary = self.folder / "runner"
        self.core = self.folder / "libzlink.so.0"
        self.binary.write_bytes(b"binding executable")
        self.core.write_bytes(b"native Core")
        self.output = self.folder / "binding.json"
        self.sidecar = self.binary.with_suffix(".build.json")
        self.build = {"sourceCommit": "a" * 40, "sourceDirty": False,
                      "binarySha256": driver.sha256(self.binary),
                      "runtimeSha256": {str(p): driver.sha256(p) for p in (self.binary, self.core)}}
        self.sidecar.write_text(json.dumps(self.build))

    def args(self, mode="send", language="cpp", peer=None, missing=None, handling=None):
        return driver.parse_args([
            "--language", language, "--launcher", str(self.binary), "--peer-binary", str(peer or self.binary),
            "--binary", str(self.binary), "--build-provenance", str(self.sidecar),
            "--mode", mode, "--payload-size", "1024", "--concurrency", "2",
            "--warmup-seconds", str(WARMUP_SECONDS), "--duration-seconds", "5", "--output", str(self.output),
            *(["--run-id", RUN_ID] if missing != "runId" else []),
            *(["--cell-id", CELL_ID] if missing != "cellId" else []),
            *(["--target-handling", handling] if handling else []),
        ])

    def runtime(self):
        return driver.runtime_provenance(self.args(), self.build, {
            "loadedCoreFile": str(self.core), "loadedBindingFile": str(self.binary),
        })

    def test_missing_binding_identity_is_rejected(self):
        for key in ("runId", "cellId"):
            with self.subTest(key=key), self.assertRaises(SystemExit):
                self.args(missing=key)

    def test_framework_rejects_mismatched_identity_before_build(self):
        result = self.result()
        config = {"runId": RUN_ID, "cellId": CELL_ID, "workload": {
            "payloadSize": 1024, "logicalStreams": 2, "warmupSeconds": WARMUP_SECONDS, "durationSeconds": 5,
        }}
        output = self.folder / "framework"
        argv = [
            "single", "--language", "cpp", "--perf-dir", str(self.folder),
            "--scenario", "stream-clientserver-comparison", "--mode", "send",
            "--logical-streams", "2", "--payload-size", "1024",
            "--warmup-seconds", str(WARMUP_SECONDS), "--duration-seconds", "5",
            "--run-id", RUN_ID, "--binding-result", str(self.output),
            "--output", str(output),
        ]
        for key in ("runId", "cellId"):
            with self.subTest(key=key), patch.object(runner, "collect"), \
                    patch.object(runner, "preflight"), \
                    patch.object(runner, "build", side_effect=AssertionError("build started")) as build, \
                    patch.object(runner, "cell_configuration", return_value=config):
                self.output.write_text(json.dumps(
                    result | {"runId": RUN_ID, "cellId": CELL_ID} | {key: "different"}))
                with self.assertRaisesRegex(ValueError, key):
                    runner.main(argv)
                build.assert_not_called()
                self.assertFalse(output.exists())

    def test_deferred_attachment_matches_immediate_aggregation(self):
        observation = self.result()
        self.output.write_text(json.dumps(observation))
        binding = self.read(observation)
        hashes = {"server": [observation["provenance"]["source"]["loadedCoreSha256"]]}
        config = {"language": "cpp", "runId": RUN_ID, "cellId": CELL_ID, "configHash": "h",
                  "scenario": "stream-clientserver-comparison", "mode": "send",
                  "workload": {"payloadSize": 1024, "logicalStreams": 2, "warmupSeconds": WARMUP_SECONDS,
                               "durationSeconds": 5}, "topology": "clientserver"}
        metrics = {"messages.sent": "1", "messages.completed": "1", "messages.failed": "0",
                   "messages.timeout": "0", "messages.cancelled": "0", "messages.inflightAtEnd": "0",
                   "errors.byKind": {}, "errors.harness": {}, "errors.language": {},
                   "throughput.messagesPerSec": 0.2, "throughput.megabytesPerSec": 0.2 * 1024 / 1048576}
        for direction in ("request", "send", "reply", "event"):
            metrics["applicationMessages." + direction] = "1" if direction == "send" else "0"
            metrics["applicationPayloadBytes." + direction] = "1024" if direction == "send" else "0"
        original = {"schemaVersion": 2, "runId": RUN_ID, "cellId": CELL_ID, "configHash": "h",
                    "role": "channel", "roleInstance": 0, "resetSeq": "1", "phase": "complete",
                    "window": {"startTicks": "0", "endTicks": "5000000000", "measuredSeconds": 5},
                    "metrics": metrics, "histograms": {"latencyMs": {
                        "unit": "ms", "ticksUnit": "ns", "bounds": BOUNDS, "counts": ["1"] + ["0"] * (len(BOUNDS) - 1),
                        "overflow": "0", "count": "1", "sumNs": "0", "maxNs": "0",
                        "percentileMethod": "nearest-rank-bucket-upper-bound-capped-by-max"}},
                    "nullReasons": {}, "provenance": {"pid": 100}, "clock": {}}
        immediate = self.folder / "immediate"
        immediate.mkdir()
        write_json(immediate / "server.json", original)
        expected = aggregate(immediate, config, [], ["server.json"], [], ["server.json"], binding=binding,
                             loaded_core_hashes=hashes)
        self.assertEqual(expected["processes"][0]["provenance"]["loadedCoreSha256"], hashes["server"][0])
        root = self.folder / "framework"
        cell = root / CELL_ID
        cell.mkdir(parents=True)
        write_json(root / "index.json", {"cells": [{"resultFile": CELL_ID + "/result.json"}]})
        write_json(cell / "config.json", config)
        write_json(cell / "server.json", original)
        write_json(cell / "deferred-aggregation.json", {"clientFiles": [], "serverFiles": ["server.json"],
                   "issues": [], "owners": ["server.json"], "aggregation": "echo", "loadedCoreHashes": hashes})
        deferred = aggregate(cell, config, [], ["server.json"], [], ["server.json"], deferred=True)
        self.assertTrue(deferred["bindingComparisonDeferred"])
        self.assertNotIn("bindingComparison", deferred)
        for key in ("runId", "cellId"):
            with self.subTest(key=key):
                self.output.write_text(json.dumps(observation | {key: "different"}))
                before = (cell / "result.json").read_bytes()
                with self.assertRaisesRegex(ValueError, key):
                    runner.main(["--attach-binding-result", str(root), "--binding-result", str(self.output)])
                self.assertEqual((cell / "result.json").read_bytes(), before)
                self.assertFalse((cell / "result.deferred.json").exists())
        self.output.write_text(json.dumps(observation))
        self.assertEqual(runner.main(["--attach-binding-result", str(root), "--binding-result", str(self.output)]), 0)
        actual = json.loads((cell / "result.json").read_text())
        self.assertEqual(actual, expected)
        self.assertEqual(json.loads((cell / "result.deferred.json").read_text()), deferred)
        self.assertEqual(json.loads((cell / "summary.json").read_text())["bindingComparison"],
                         expected["bindingComparison"])

    def test_defer_option_is_comparison_only_and_exclusive(self):
        common = ["single", "--language", "cpp", "--perf-dir", str(self.folder),
                  "--scenario", "stream-clientserver-comparison", "--mode", "send",
                  "--logical-streams", "2", "--payload-size", "1024",
                  "--warmup-seconds", str(WARMUP_SECONDS), "--duration-seconds", "5"]
        self.assertTrue(runner.options(common + ["--defer-binding-comparison"]).defer_binding_comparison)
        for argv in (common, common + ["--defer-binding-comparison", "--binding-result", str(self.output)],
                     ["single", "--language", "cpp", "--perf-dir", str(self.folder),
                      "--scenario", "stream-clientserver-echo", "--defer-binding-comparison"]):
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                runner.options(argv)

    def test_prebuilt_runs_existing_outputs_and_records_it(self):
        config = {"runId": RUN_ID, "cellId": CELL_ID, "workload": {
            "payloadSize": 1024, "logicalStreams": 2, "warmupSeconds": WARMUP_SECONDS, "durationSeconds": 5,
        }}
        self.output.write_text(json.dumps(self.result()))
        for prebuilt in (False, True):
            output = self.folder / f"framework-{prebuilt}"
            argv = [
                "single", "--language", "cpp", "--perf-dir", str(self.folder),
                "--scenario", "stream-clientserver-comparison", "--mode", "send",
                "--logical-streams", "2", "--payload-size", "1024",
                "--warmup-seconds", str(WARMUP_SECONDS), "--duration-seconds", "5",
                "--run-id", RUN_ID, "--binding-result", str(self.output),
                "--package-source", "local", "--output", str(output),
            ] + ["--prebuilt"] * prebuilt

            def finished_cell(*_, **__):
                (output / CELL_ID).mkdir(parents=True)
                (output / CELL_ID / "summary.txt").write_text("done\n")
                return {"cellId": CELL_ID, "status": "valid"}

            with self.subTest(prebuilt=prebuilt), \
                    patch.object(runner, "collect", side_effect=lambda *_, **__: {}), \
                    patch.object(runner, "preflight"), \
                    patch.object(runner, "cell_configuration", return_value=config), \
                    patch.object(runner, "cell_run", side_effect=finished_cell) as cell_run, \
                    patch.object(runner, "build") as build, \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(runner.main(argv), 0)
                self.assertEqual(build.call_count, 0 if prebuilt else 1)
                cell_run.assert_called_once()
                self.assertIs(json.loads((output / "env.json").read_text())["prebuilt"], prebuilt)

    def test_prebuilt_rejects_published_packages(self):
        argv = [
            "single", "--language", "cpp", "--perf-dir", str(self.folder),
            "--scenario", "stream-clientserver-comparison", "--mode", "send",
            "--warmup-seconds", str(WARMUP_SECONDS), "--duration-seconds", "5",
            "--run-id", RUN_ID, "--binding-result", str(self.output), "--prebuilt",
        ]
        errors = io.StringIO()
        with contextlib.redirect_stderr(errors), self.assertRaises(SystemExit):
            runner.options(argv)
        self.assertIn("--prebuilt requires --package-source local", errors.getvalue())

    def launched(self, args):
        """The target command, then the source command."""
        source, target = Mock(), Mock()
        source.poll.return_value = target.poll.return_value = 0
        source.returncode = target.returncode = 0
        source.communicate.return_value = target.communicate.return_value = (b"{}", None)
        ready = {"endpoint": "tcp://127.0.0.1:9999"}
        with patch.object(driver.subprocess, "Popen", side_effect=[target, source]) as popen, \
                patch.object(driver, "ready_record", return_value=ready), \
                patch.object(driver, "runtime_provenance", return_value={"loadedBindingSha256": "same"}):
            artifacts = Path(tempfile.mkdtemp(dir=self.folder))
            driver.run(args, self.build, artifacts / "source.json", artifacts / "target.json")
        return [call.args[0] for call in popen.call_args_list]

    def test_binding_processes_receive_framework_identity(self):
        target, source = self.launched(self.args())
        self.assertEqual(target[3:5], [RUN_ID, CELL_ID])
        self.assertEqual(source[-3:-1], [RUN_ID, CELL_ID])

    def test_only_listed_sources_receive_the_handling(self):
        for language in driver.LANGUAGES:
            for handling in driver.TARGET_HANDLINGS if language in driver.SOURCE_HANDLING_LANGUAGES else (None,):
                with self.subTest(language=language, handling=handling):
                    _, source = self.launched(self.args("request", language=language, handling=handling))
                    last = [RUN_ID, CELL_ID] if handling is None else [RUN_ID, CELL_ID, handling]
                    self.assertEqual(source[-len(last):], last)

    def test_target_receives_the_requested_or_configured_handling(self):
        for mode in ("send", "request"):
            configured = json.loads(driver.TARGET_HANDLING_FILE.read_text())["dotnet"][mode]
            for requested, expected in ((None, configured), *((h, h) for h in driver.TARGET_HANDLINGS)):
                with self.subTest(mode=mode, requested=requested):
                    target, source = self.launched(self.args(mode, language="dotnet", handling=requested))
                    self.assertEqual(target[1:], [mode, "1024", RUN_ID, CELL_ID, expected])
                    self.assertEqual(source[-2:], [RUN_ID, CELL_ID])

    def test_language_without_configured_handling_gets_no_argument(self):
        listed = json.loads(driver.TARGET_HANDLING_FILE.read_text())
        for language in set(driver.LANGUAGES) - set(listed):
            with self.subTest(language=language):
                target, _ = self.launched(self.args(language=language))
                self.assertEqual(target[-4:], ["send", "1024", RUN_ID, CELL_ID])
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    self.args(language=language, handling="workers")

    def test_preview_uses_cell_configuration_and_creates_no_run(self):
        output = self.folder / "framework"
        argv = [
            "single", "--language", "cpp", "--perf-dir", str(self.folder),
            "--scenario", "stream-clientserver-comparison", "--mode", "send",
            "--logical-streams", "2", "--payload-size", "1024",
            "--warmup-seconds", str(WARMUP_SECONDS), "--duration-seconds", "5",
            "--run-id", RUN_ID, "--print-cell-identity", "--output", str(output),
        ]
        env = dict.fromkeys(("cpuModel", "effectiveProcessorCount", "cpuQuota", "cpuset",
                             "cpuAffinity", "memoryLimit", "runtimeOptions"))
        env["serializer"] = {"name": "typed JSON"}
        args = runner.options(argv)
        cell = runner.expand(args, False)[0]
        config = runner.cell_configuration(args, cell, env)
        stdout = io.StringIO()
        with (patch.object(runner, "collect", return_value=env),
              patch.object(runner, "build") as build,
              contextlib.redirect_stdout(stdout)):
            self.assertEqual(runner.main(argv), 0)
        self.assertEqual(json.loads(stdout.getvalue()), {"runId": RUN_ID, "cellId": config["cellId"]})
        self.assertEqual(config["cellId"], cell.cell_id(config["configHash"]))
        build.assert_not_called()
        self.assertFalse(output.exists())

    HANDLED = {
        "receive-thread": {"targetHandling": "receive-thread", "targetWorkers": 0, "targetQueueLimit": None},
        "workers": {"targetHandling": "workers", "targetWorkers": 4, "targetQueueLimit": 512},
    }

    def result(self, mode="send", language="cpp", handling=None, **changes):
        args = self.args(mode, language=language, handling=handling)
        source = self.folder / "source.json"
        target = self.folder / "target.json"
        observation = {
            "mode": mode, "payloadSize": 1024, "concurrency": 2,
            "warmupSeconds": WARMUP_SECONDS, "durationSeconds": 5, "measuredSeconds": 4.8,
            "completed": 24, "submitted": 25, "errors": 0,
            "sendHwmBytes": HWM_FIELDS["sourceSendHwmBytes"],
            "appliedHwmBytes": HWM_FIELDS["sourceAppliedHwmBytes"],
            "drainTimeoutMs": driver.drain_timeout_ms(), "peakInFlight": 2,
            "metrics": {"load.inflight.mean": 2.0},
            "completionBoundary": "typed-echo" if mode == "request" else "send-admission",
        }
        metrics = {"peerMeasurementSeconds": 5.01, "peerCpuCores": 1.1,
                   "peerFramesReceived": 24, "peerFramesTotal": 25, "peerBytesReceived": 24576,
                   "peerFramesPerSecond": 24 / 5.01, "peerBytesPerSecond": 24576 / 5.01,
                   "sendHwmBytes": HWM_FIELDS["targetSendHwmBytes"],
                   "appliedHwmBytes": HWM_FIELDS["targetAppliedHwmBytes"]}
        observation["sourceCpuSeconds"] = 6.0
        if args.target_handling is not None:
            metrics |= self.HANDLED[args.target_handling]
        if language in driver.SOURCE_HANDLING_LANGUAGES:
            observation["sourceWorkers"] = 4 if (args.target_handling, mode) == ("workers", "request") else 0
        source.write_text(json.dumps(observation | changes.get("source", {})))
        target.write_text(json.dumps(metrics | changes.get("target", {})))
        runtime = self.runtime()
        return driver.result_from_artifacts(args, ["comparison"], source, target, runtime, runtime)

    def read(self, result):
        self.output.write_text(json.dumps(result))
        return read_binding_result(self.output, "cpp", result["mode"], {
            "payloadSize": 1024, "logicalStreams": 2, "warmupSeconds": WARMUP_SECONDS, "durationSeconds": 5,
        })

    def test_measured_seconds_and_role_artifact_hashes(self):
        for mode in ("send", "request"):
            result = self.result(mode)
            imported = self.read(result)
            self.assertEqual((result["runId"], result["cellId"]), (RUN_ID, CELL_ID))
            self.assertEqual(imported["observation"]["operationsPerSecond"], 5)
            final = {"status": "valid", "baselineEligible": True, "metrics": {"throughput.kops": 1}}
            attach_binding_comparison(final, imported)
            for key, expected in HWM_FIELDS.items():
                self.assertEqual(result[key], expected)
                self.assertEqual(final["bindingComparison"]["binding"][key], expected)
            self.assertEqual(result["peerCpuCores"], 1.1)
            self.assertEqual(result["transport"], "DEALER-ROUTER")
            for role in ("source", "target"):
                provenance = result["provenance"][role]
                self.assertEqual(provenance["artifactSha256"], driver.sha256(Path(provenance["sourceFile"])))
                self.assertEqual(provenance["loadedBindingSha256"], driver.sha256(self.binary))
                self.assertEqual(provenance["loadedCoreSha256"], driver.sha256(self.core))

    def test_target_handling_and_cpu_per_operation_are_recorded(self):
        for handling, fields in self.HANDLED.items():
            with self.subTest(handling=handling):
                result = self.result(language="dotnet", handling=handling)
                self.assertEqual({key: result[key] for key in fields}, fields)
                self.assertAlmostEqual(result["cpuSecondsPerOperation"]["source"], 6.0 / 24)
                self.assertAlmostEqual(result["cpuSecondsPerOperation"]["target"], 1.1 * 5.01 / 24)
        unlisted = self.result(language="node")
        for key in self.HANDLED["workers"]:
            self.assertNotIn(key, unlisted)
        self.assertAlmostEqual(unlisted["cpuSecondsPerOperation"]["source"], 6.0 / 24)

    def test_wrong_target_handling_or_cpu_record_rejected(self):
        for handling, changes, error in (
            ("workers", {"target": self.HANDLED["receive-thread"]}, "targetHandling"),
            ("workers", {"target": {"targetWorkers": 0}}, "targetWorkers"),
            ("workers", {"target": {"targetQueueLimit": None}}, "targetQueueLimit"),
            ("receive-thread", {"target": {"targetWorkers": 1}}, "targetWorkers"),
            ("receive-thread", {"target": {"targetQueueLimit": 128}}, "targetQueueLimit"),
            ("workers", {"source": {"sourceCpuSeconds": None}}, "sourceCpuSeconds"),
            ("workers", {"source": {"sourceCpuSeconds": -1}}, "sourceCpuSeconds"),
            ("workers", {"target": {"peerFramesReceived": 0}}, "peerFramesReceived"),
        ):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, error):
                self.result(language="dotnet", handling=handling, **changes)
        # A missing limit must not read as the null of receive-thread.
        with patch.dict(self.HANDLED, {"receive-thread": {"targetHandling": "receive-thread", "targetWorkers": 0}}), \
                self.assertRaisesRegex(KeyError, "targetQueueLimit"):
            self.result(language="dotnet", handling="receive-thread")

    def test_source_workers_are_recorded_only_for_listed_sources(self):
        for handling, mode, workers in (("workers", "request", 4), ("workers", "send", 0),
                                        ("receive-thread", "request", 0), ("receive-thread", "send", 0)):
            with self.subTest(handling=handling, mode=mode):
                self.assertEqual(self.result(mode, handling=handling)["sourceWorkers"], workers)
                for wrong in (None, -1, True, 1.0, 0 if workers else 1):
                    with self.assertRaisesRegex(ValueError, "sourceWorkers"):
                        self.result(mode, handling=handling, source={"sourceWorkers": wrong})
        self.assertNotIn("sourceWorkers", self.result("request", language="dotnet"))

    def test_missing_hwm_fields_rejected(self):
        for key in HWM_FIELDS:
            with self.subTest(key=key):
                result = self.result()
                del result[key]
                with self.assertRaisesRegex(ValueError, key):
                    self.read(result)

    def test_mismatched_or_missing_provenance_rejected(self):
        for key in ("loadedBindingSha256", "loadedCoreSha256", "artifactSha256", "sourceFile"):
            with self.subTest(key=key):
                result = self.result()
                result["provenance"]["target"].pop(key)
                with self.assertRaisesRegex(ValueError, key):
                    self.read(result)
        result = self.result()
        result["provenance"]["target"]["loadedBindingSha256"] = "1" * 64
        with self.assertRaisesRegex(ValueError, "loadedBindingSha256 differ"):
            self.read(result)
        result = self.result()
        result["transport"] = "STREAM"
        with self.assertRaisesRegex(ValueError, "transport"):
            self.read(result)

    def test_invalid_count_window_or_boundary_rejected(self):
        for changes, error in (
            ({"target": {"peerFramesTotal": 24}}, "received count"),
            ({"target": {"peerFramesReceived": None}}, "peerFramesReceived"),
            ({"source": {"measuredSeconds": 0}}, "measured seconds"),
            ({"source": {"peakInFlight": 3}}, "peakInFlight"),
            ({"source": {"completionBoundary": "typed-echo"}}, "completionBoundary"),
            ({"source": {"sendHwmBytes": 0}}, "source artifact sendHwmBytes"),
            ({"target": {"sendHwmBytes": None}}, "target artifact sendHwmBytes"),
            ({"source": {"appliedHwmBytes": -1}}, "source artifact appliedHwmBytes"),
            ({"target": {"appliedHwmBytes": None}}, "target artifact appliedHwmBytes"),
        ):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, error):
                self.result(**changes)

    def test_cpp_request_peak_may_exceed_stream_count(self):
        self.result("request", source={"peakInFlight": 25})
        with self.assertRaisesRegex(ValueError, "peakInFlight"):
            self.result("request", source={"peakInFlight": 26})

    def test_all_languages_request_peak_may_exceed_stream_count(self):
        for language in ("cpp", "java", "kotlin", "dotnet", "node"):
            with self.subTest(language=language):
                self.result("request", language=language, source={"peakInFlight": 25})
                with self.assertRaisesRegex(ValueError, "peakInFlight"):
                    self.result("request", language=language, source={"peakInFlight": 26})
                with self.assertRaisesRegex(ValueError, "peakInFlight"):
                    self.result("send", language=language, source={"peakInFlight": 3})

    def _comparison_inputs(self, language="cpp", mode="request", concurrency=100,
                           binding_mean=100.0, framework_mean=100.0,
                           core_sha="a" * 64, target_core_sha=None,
                           framework_cores=None,
                           binding_gc=None, target_gc=None, framework_gc=None,
                           status="valid", baseline_eligible=True,
                           framework_kops=0.96, binding_ops=1000.0):
        source_prov = {
            "sourceFile": "source.json",
            "artifactSha256": "1" * 64,
            "loadedCoreSha256": core_sha,
            "loadedBindingSha256": "2" * 64,
        }
        if binding_gc is not None:
            source_prov["gc"] = binding_gc
        target_prov = {
            "sourceFile": "target.json",
            "artifactSha256": "3" * 64,
            "loadedCoreSha256": core_sha if target_core_sha is None else target_core_sha,
            "loadedBindingSha256": "2" * 64,
        }
        if target_gc is not None:
            target_prov["gc"] = target_gc
        observation = {
            "transport": "DEALER-ROUTER",
            "language": language,
            "mode": mode,
            "payloadSize": 1024,
            "concurrency": concurrency,
            "warmupSeconds": WARMUP_SECONDS,
            "durationSeconds": 5,
            "completionBoundary": "typed-echo" if mode == "request" else "send-admission",
            "unit": "operations/s",
            "operationsPerSecond": binding_ops,
            "metrics": {"load.inflight.mean": binding_mean},
            **HWM_FIELDS,
            "provenance": {"command": "comparison", "source": source_prov, "target": target_prov},
        }
        binding = {"observation": observation, "inputSha256": "4" * 64}
        metrics = {"throughput.kops": framework_kops}
        if framework_mean is not None:
            metrics["load.inflight.mean"] = framework_mean
        cores = (
            {"server-channel-1.json": core_sha, "server-channel-0.json": core_sha}
            if framework_cores is None
            else framework_cores
        )
        processes = []
        for role_file in ("server-channel-1.json", "server-channel-0.json"):
            provenance = {}
            if role_file in cores and cores[role_file] is not None:
                provenance["loadedCoreSha256"] = cores[role_file]
            if framework_gc is not None and framework_gc.get(role_file) is not None:
                provenance["gc"] = framework_gc[role_file]
            entry = {"sourceFile": role_file, "pid": 100}
            if provenance:
                entry["provenance"] = provenance
            processes.append(entry)
        result = {
            "language": language,
            "status": status,
            "baselineEligible": baseline_eligible,
            "reasons": [],
            "servers": ["server-channel-1.json", "server-channel-0.json"],
            "processes": processes,
            "metrics": metrics,
        }
        return result, binding

    def test_queue_saturation_boundaries(self):
        cases = (
            ("request", 100, 100.0, 100.0, True, True, True, None),
            ("request", 100, 99.99, 100.0, False, True, False, "QUEUE_NOT_SATURATED"),
            ("request", 100, 100.0, 99.99, True, False, False, "QUEUE_NOT_SATURATED"),
            ("send", 100, 95.0, 95.0, True, True, True, None),
            ("send", 100, 94.99, 95.0, False, True, False, "QUEUE_NOT_SATURATED"),
            ("send", 100, 95.0, 94.99, True, False, False, "QUEUE_NOT_SATURATED"),
        )
        for mode, concurrency, b_mean, f_mean, b_sat, f_sat, both_sat, null_reason in cases:
            with self.subTest(mode=mode, binding=b_mean, framework=f_mean):
                result, binding = self._comparison_inputs(
                    mode=mode, concurrency=concurrency, binding_mean=b_mean, framework_mean=f_mean)
                attach_binding_comparison(result, binding)
                comparison = result["bindingComparison"]
                if both_sat:
                    self.assertAlmostEqual(comparison["ratio"], 0.96)
                    self.assertTrue(comparison["meets95Percent"])
                else:
                    self.assertIsNone(comparison["ratio"])
                    self.assertIsNone(comparison["meets95Percent"])
                saturation = comparison["queueSaturation"]
                self.assertEqual(saturation["bindingMeanInflight"], b_mean)
                self.assertEqual(saturation["frameworkMeanInflight"], f_mean)
                self.assertIs(saturation["bindingSaturated"], b_sat)
                self.assertIs(saturation["frameworkSaturated"], f_sat)
                self.assertIs(saturation["saturated"], both_sat)
                self.assertEqual(comparison["ratioNullReason"], null_reason)

    def test_queue_saturation_one_sided_or_missing_preserves_rates(self):
        cases = (
            (100.0, 50.0, True, False, "QUEUE_NOT_SATURATED"),
            (50.0, 100.0, False, True, "QUEUE_NOT_SATURATED"),
            (50.0, 50.0, False, False, "QUEUE_NOT_SATURATED"),
            (100.0, None, True, None, "FRAMEWORK_INFLIGHT_MEAN_MISSING"),
        )
        for b_mean, f_mean, b_sat, f_sat, expected_reason in cases:
            with self.subTest(binding=b_mean, framework=f_mean):
                result, binding = self._comparison_inputs(
                    mode="request", concurrency=100, binding_mean=b_mean, framework_mean=f_mean)
                attach_binding_comparison(result, binding)
                comparison = result["bindingComparison"]
                self.assertEqual(result["status"], "valid")
                self.assertIsNone(comparison["ratio"])
                self.assertIsNone(comparison["meets95Percent"])
                self.assertEqual(comparison["binding"]["operationsPerSecond"], 1000.0)
                self.assertEqual(comparison["framework"]["operationsPerSecond"], 960.0)
                self.assertEqual(comparison["ratioNullReason"], expected_reason)
                self.assertIs(comparison["queueSaturation"]["bindingSaturated"], b_sat)
                self.assertIs(comparison["queueSaturation"]["frameworkSaturated"], f_sat)
                self.assertFalse(comparison["queueSaturation"]["saturated"])
        result, binding = self._comparison_inputs(baseline_eligible=False)
        attach_binding_comparison(result, binding)
        comparison = result["bindingComparison"]
        self.assertIsNone(comparison["ratio"])
        self.assertIsNone(comparison["meets95Percent"])
        self.assertEqual(comparison["binding"]["operationsPerSecond"], 1000.0)
        self.assertEqual(comparison["framework"]["operationsPerSecond"], 960.0)
        self.assertEqual(comparison["ratioNullReason"], "NOT_BASELINE_ELIGIBLE")

    def test_missing_framework_rate_names_its_reason(self):
        result, binding = self._comparison_inputs(framework_kops=None)
        attach_binding_comparison(result, binding)
        comparison = result["bindingComparison"]
        self.assertEqual(result["status"], "valid")
        self.assertIsNone(comparison["ratio"])
        self.assertEqual(comparison["ratioNullReason"], "FRAMEWORK_RATE_MISSING")

    def test_both_roles_keep_their_gc_mode(self):
        source_gc, target_gc = {"server": True}, {"server": False}
        provenance = self.result(source={"gc": source_gc}, target={"gc": target_gc})["provenance"]
        self.assertEqual(provenance["source"]["gc"], source_gc)
        self.assertEqual(provenance["target"]["gc"], target_gc)

    def test_binding_result_requires_inflight_mean(self):
        for bad_metrics in (None, {}, {"load.inflight.mean": -1}, {"load.inflight.mean": True}):
            with self.subTest(metrics=bad_metrics):
                result = self.result("request")
                if bad_metrics is None:
                    result.pop("metrics", None)
                else:
                    result["metrics"] = bad_metrics
                with self.assertRaisesRegex(ValueError, "load.inflight.mean"):
                    self.read(result)

    def test_core_hash_mismatch_or_missing_fails_cell(self):
        same = "a" * 64
        other = "b" * 64
        mismatch_cases = (
            (same, same, {"server-channel-1.json": same, "server-channel-0.json": other}, "CoreHashMismatch", other),
            (same, other, {"server-channel-1.json": same, "server-channel-0.json": same}, "CoreHashMismatch", other),
            (same, same, {"server-channel-1.json": [same, other], "server-channel-0.json": same}, "CoreHashMismatch", other),
            (same, same, {"server-channel-1.json": same}, "CoreHashMissing", "framework.server-channel-0=missing"),
            (same, same, {}, "CoreHashMissing", "missing"),
        )
        for src, tgt, fw_cores, code, needle in mismatch_cases:
            with self.subTest(code=code, fw_cores=fw_cores, tgt=tgt):
                result, binding = self._comparison_inputs(
                    core_sha=src, target_core_sha=tgt, framework_cores=fw_cores)
                attach_binding_comparison(result, binding)
                self.assertEqual(result["status"], "failed")
                self.assertFalse(result["baselineEligible"])
                self.assertIsNone(result["bindingComparison"]["ratio"])
                self.assertIsNone(result["bindingComparison"]["meets95Percent"])
                self.assertFalse(result["bindingComparison"]["coreVerification"]["matched"])
                issue = next(item for item in result["reasons"] if item["code"] == code)
                self.assertIn("binding.source=" + src, issue["message"])
                self.assertIn("binding.target=" + tgt, issue["message"])
                self.assertIn(needle, issue["message"])

        # Control-only client-0 may omit loadedCoreSha256; all server roles match.
        result, binding = self._comparison_inputs(
            core_sha=same,
            framework_cores={"server-channel-1.json": same, "server-channel-0.json": same},
        )
        result["processes"].append({"sourceFile": "client-0.json", "pid": 101})
        attach_binding_comparison(result, binding)
        self.assertEqual(result["status"], "valid")
        self.assertTrue(result["bindingComparison"]["coreVerification"]["matched"])
        self.assertAlmostEqual(result["bindingComparison"]["ratio"], 0.96)

    def test_dotnet_gc_mismatch_or_missing_fails_only_for_dotnet(self):
        server_gc = {"server": True, "concurrent": "1", "latencyMode": "Interactive"}
        workstation_gc = {"server": False, "concurrent": "1", "latencyMode": "Interactive"}
        other_latency = {"server": True, "concurrent": "1", "latencyMode": "Batch"}
        both_server = {"server-channel-1.json": server_gc, "server-channel-0.json": server_gc}

        failing_cases = (
            (workstation_gc, server_gc, both_server, "GcModeMismatch"),
            (server_gc, workstation_gc, both_server, "GcModeMismatch"),
            (other_latency, other_latency, both_server, "GcModeMismatch"),
            (None, server_gc, both_server, "GcModeMissing"),
            (server_gc, None, both_server, "GcModeMissing"),
            (server_gc, server_gc, {"server-channel-1.json": server_gc, "server-channel-0.json": None}, "GcModeMissing"),
            (server_gc, server_gc, {}, "GcModeMissing"),
        )
        for b_gc, t_gc, f_gc, code in failing_cases:
            with self.subTest(binding_gc=b_gc, target_gc=t_gc, framework_gc=f_gc):
                result, binding = self._comparison_inputs(
                    language="dotnet", binding_gc=b_gc, target_gc=t_gc, framework_gc=f_gc)
                attach_binding_comparison(result, binding)
                self.assertEqual(result["status"], "failed")
                self.assertFalse(result["baselineEligible"])
                self.assertIsNone(result["bindingComparison"]["ratio"])
                self.assertFalse(result["bindingComparison"]["gcComparison"]["matched"])
                issue = next(item for item in result["reasons"] if item["code"] == code)
                self.assertIn("binding.source=", issue["message"])
                self.assertIn("binding.target=", issue["message"])
                self.assertIn("framework.server-channel-0=", issue["message"])

        result, binding = self._comparison_inputs(
            language="dotnet", binding_gc=server_gc, target_gc=server_gc, framework_gc=both_server)
        attach_binding_comparison(result, binding)
        self.assertEqual(result["status"], "valid")
        self.assertTrue(result["bindingComparison"]["gcComparison"]["matched"])
        self.assertEqual(result["bindingComparison"]["gcComparison"]["binding"],
                         {"source": server_gc, "target": server_gc})
        self.assertEqual(result["bindingComparison"]["gcComparison"]["frameworkRoles"]["server-channel-0"], server_gc)
        self.assertAlmostEqual(result["bindingComparison"]["ratio"], 0.96)

        for language in ("cpp", "node", "java", "kotlin"):
            with self.subTest(language=language):
                result, binding = self._comparison_inputs(
                    language=language, binding_gc=workstation_gc, framework_gc={})
                attach_binding_comparison(result, binding)
                self.assertEqual(result["status"], "valid")
                self.assertNotIn("gcComparison", result["bindingComparison"])
                self.assertAlmostEqual(result["bindingComparison"]["ratio"], 0.96)

    def test_is_core_library_matches_core_soname(self):
        from runner import is_core_library
        self.assertTrue(is_core_library("/opt/zlink/libzlink.so"))
        self.assertTrue(is_core_library("/opt/zlink/libzlink.so.0"))
        self.assertFalse(is_core_library("/opt/zlink/libzlink_framework.so"))
        self.assertFalse(is_core_library("/opt/zlink/Systems.Zlink.dll"))

    def test_aggregate_sets_loaded_core_only_for_comparison_cells(self):
        bounds = json.loads((ROOT / "framework/perf/schema/histogram-bounds.json").read_text())
        config = {"language": "cpp", "runId": "r", "cellId": "c", "configHash": "h",
                  "scenario": "stream-clientserver-comparison", "workload": {"payloadSize": 1024},
                  "topology": "clientserver"}
        metrics = {"messages.sent": "1", "messages.completed": "1", "messages.failed": "0",
                   "messages.timeout": "0", "messages.cancelled": "0", "messages.inflightAtEnd": "0",
                   "errors.byKind": {}, "errors.harness": {}, "errors.language": {},
                   "throughput.messagesPerSec": 0.2, "throughput.megabytesPerSec": 0.001,
                   "load.inflight.max": "8", "load.inflight.mean": 8.0}
        for direction in ("request", "send", "reply", "event"):
            metrics["applicationMessages." + direction] = "0"
            metrics["applicationPayloadBytes." + direction] = "0"
        histogram = {"unit": "ms", "ticksUnit": "ns", "bounds": bounds, "counts": ["1"] + ["0"] * (len(bounds) - 1),
                     "overflow": "0", "count": "1", "sumNs": "1000", "maxNs": "1000",
                     "percentileMethod": "nearest-rank-bucket-upper-bound-capped-by-max"}
        original = {"schemaVersion": 2, "runId": "r", "cellId": "c", "configHash": "h",
                    "role": "channel", "roleInstance": 0, "resetSeq": "1", "phase": "complete",
                    "window": {"startTicks": "0", "endTicks": "5000000000", "measuredSeconds": 5},
                    "metrics": metrics, "histograms": {"latencyMs": histogram},
                    "nullReasons": {}, "provenance": {"pid": 100}, "clock": {}}
        plain_dir = self.folder / "plain"
        plain_dir.mkdir()
        (plain_dir / "server-channel-0.json").write_text(json.dumps(original))
        plain = aggregate(plain_dir, config, [], ["server-channel-0.json"], [], ["server-channel-0.json"],
                          loaded_core_hashes={"server-channel-0": ["a" * 64]})
        self.assertNotIn("provenance", plain["processes"][0])

        cmp_dir = self.folder / "comparison"
        cmp_dir.mkdir()
        (cmp_dir / "server-channel-0.json").write_text(json.dumps(original))
        result, binding = self._comparison_inputs(mode="request", concurrency=8, binding_mean=8.0, framework_mean=8.0)
        compared = aggregate(cmp_dir, config, [], ["server-channel-0.json"], [], ["server-channel-0.json"],
                             binding=binding, loaded_core_hashes={"server-channel-0": ["a" * 64]})
        self.assertEqual(compared["processes"][0]["provenance"]["loadedCoreSha256"], "a" * 64)

    def test_runtime_files_are_checked_against_build(self):
        self.assertEqual(driver.read_build_provenance(self.args()), self.build)
        self.binary.write_bytes(b"changed binding")
        with self.assertRaisesRegex(ValueError, "binary SHA"):
            driver.read_build_provenance(self.args())
        with self.assertRaisesRegex(ValueError, "loaded Binding SHA"):
            self.runtime()
        self.binary.write_bytes(b"binding executable")
        self.core.write_bytes(b"changed Core")
        with self.assertRaisesRegex(ValueError, "loaded Core SHA"):
            self.runtime()

    def test_mismatched_loaded_binding_never_releases_source(self):
        alternate = self.folder / "other" / self.binary.name
        alternate.parent.mkdir()
        alternate.write_bytes(b"other binding build")
        build = self.build
        build["runtimeSha256"][str(alternate)] = driver.sha256(alternate)
        source, target = Mock(), Mock()
        source.poll.return_value = target.poll.return_value = 0
        records = [
            {"endpoint": "tcp://127.0.0.1:9999", "loadedCoreFile": str(self.core),
             "loadedBindingFile": str(self.binary)},
            {"loadedCoreFile": str(self.core), "loadedBindingFile": str(alternate)},
        ]
        with patch.object(driver.subprocess, "Popen", side_effect=[target, source]), \
                patch.object(driver, "ready_record", side_effect=records):
            with self.assertRaisesRegex(ValueError, "loadedBindingSha256 differ"):
                driver.run(self.args(), build, self.folder / "source.json", self.folder / "target.json")
        source.communicate.assert_not_called()

    @unittest.skipUnless(os.name == "posix", "comparison driver uses POSIX subprocesses")
    def test_role_exit_preserves_failure_artifact_without_result(self):
        for language in driver.LANGUAGES:
            for failing_role in ("source", "target"):
                with self.subTest(language=language, role=failing_role):
                    self.check_role_exit(language, failing_role)

    def check_role_exit(self, language, failing_role):
        self.output = self.folder / f"{language}-{failing_role}.json"
        binding_name = {
            "cpp": self.binary.name, "dotnet": "Systems.Zlink.dll", "node": "zlink.node",
            "java": "zlink-java-perf.jar", "kotlin": "zlink-java-perf.jar",
        }[language]
        binding = self.folder / binding_name
        if binding != self.binary:
            binding.write_bytes(b"loaded binding fixture")
        ready = {"loadedCoreFile": str(self.core), "loadedBindingFile": str(binding)}
        target_ready = ready | {"endpoint": "tcp://127.0.0.1:9999"}
        peer = self.binary
        scripts = []
        launcher_check = ""
        if language == "node":
            peer = self.folder / "peer.js"
            peer.write_text("// target script passed to the launcher\n")
            client = ROOT / "bindings/node/perf/comparison/client.js"
            scripts = [peer, client]
            launcher_check = (
                "script = sys.argv.pop(1)\n"
                f"assert script == ({str(peer)!r} if len(sys.argv) < 8 else {str(client)!r})\n"
            )
        self.binary.write_text(
            "#!/usr/bin/env python3\n"
            "import sys\n"
            + launcher_check
            + "target = len(sys.argv) < 8\n"
            + f"assert (sys.argv[3:5] if target else sys.argv[8:10]) == {[RUN_ID, CELL_ID]!r}\n"
            + f"print({json.dumps(target_ready)!r} if target else {json.dumps(ready)!r}, flush=True)\n"
            "if not target:\n"
            "    assert sys.stdin.readline() == 'START\\n'\n"
            f"if target == {failing_role == 'target'}:\n"
            f"    print('intentional {failing_role} failure', file=sys.stderr)\n"
            "    sys.exit(7)\n"
        )
        self.binary.chmod(0o755)
        digest = driver.sha256(self.binary)
        self.sidecar.write_text(json.dumps(self.build | {
            "binarySha256": digest, "jarSha256": digest,
            "runtimeSha256": {str(path): driver.sha256(path)
                              for path in (self.binary, binding, self.core, *scripts)},
        }))
        with patch.object(driver, "parse_args", return_value=self.args(language=language, peer=peer)):
            with self.assertRaisesRegex(RuntimeError, f"{failing_role} exit=7"):
                driver.main()
        failure = json.loads(self.output.with_name(
            self.output.name + ".failed.artifact.json").read_text())
        self.assertIn(f"{failing_role} exit=7", failure["error"])
        self.assertIn(f"intentional {failing_role} failure", failure[f"{failing_role}Stderr"])
        self.assertFalse(self.output.exists())

    def test_existing_result_is_preserved(self):
        self.output.write_text("existing")
        args = self.args()
        with patch.object(driver, "parse_args", return_value=args):
            with self.assertRaises(FileExistsError):
                driver.main()
        self.assertEqual(self.output.read_text(), "existing")

    def test_dotnet_comparison_uses_the_channel_role_gc(self):
        # Microsoft.NET.Sdk.Web turns server GC on by default; the console comparison must ask for it.
        channel = ElementTree.parse(ROOT / "framework/languages/dotnet/perf/ZLink.Framework.Perf.ChannelServer"
                                    / "ZLink.Framework.Perf.ChannelServer.csproj").getroot()
        binding = ElementTree.parse(ROOT / "bindings/dotnet/perf/comparison/Zlink.BindingComparison.csproj").getroot()

        def server_gc(project):
            declared = project.findtext("PropertyGroup/ServerGarbageCollection")
            return project.get("Sdk") == "Microsoft.NET.Sdk.Web" if declared is None else declared.strip().lower() == "true"

        self.assertEqual(server_gc(channel), server_gc(binding))


if __name__ == "__main__":
    unittest.main()
