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

    def args(self, mode="send", language="cpp", peer=None, missing=None):
        return driver.parse_args([
            "--language", language, "--launcher", str(self.binary), "--peer-binary", str(peer or self.binary),
            "--binary", str(self.binary), "--build-provenance", str(self.sidecar),
            "--mode", mode, "--payload-size", "1024", "--concurrency", "2",
            "--warmup-seconds", "2", "--duration-seconds", "5", "--output", str(self.output),
            *(["--run-id", RUN_ID] if missing != "runId" else []),
            *(["--cell-id", CELL_ID] if missing != "cellId" else []),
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
            "payloadSize": 1024, "logicalStreams": 2, "warmupSeconds": 2, "durationSeconds": 5,
        }}
        output = self.folder / "framework"
        argv = [
            "single", "--language", "cpp", "--perf-dir", str(self.folder),
            "--scenario", "stream-clientserver-comparison", "--mode", "send",
            "--logical-streams", "2", "--payload-size", "1024",
            "--warmup-seconds", "2", "--duration-seconds", "5",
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
        config = {"language": "cpp", "runId": RUN_ID, "cellId": CELL_ID, "configHash": "h",
                  "scenario": "stream-clientserver-comparison", "mode": "send",
                  "workload": {"payloadSize": 1024, "logicalStreams": 2, "warmupSeconds": 2,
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
        expected = aggregate(immediate, config, [], ["server.json"], [], ["server.json"], binding=binding)
        root = self.folder / "framework"
        cell = root / CELL_ID
        cell.mkdir(parents=True)
        write_json(root / "index.json", {"cells": [{"resultFile": CELL_ID + "/result.json"}]})
        write_json(cell / "config.json", config)
        write_json(cell / "server.json", original)
        write_json(cell / "deferred-aggregation.json", {"clientFiles": [], "serverFiles": ["server.json"],
                   "issues": [], "owners": ["server.json"], "aggregation": "echo"})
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
                  "--warmup-seconds", "2", "--duration-seconds", "5"]
        self.assertTrue(runner.options(common + ["--defer-binding-comparison"]).defer_binding_comparison)
        for argv in (common, common + ["--defer-binding-comparison", "--binding-result", str(self.output)],
                     ["single", "--language", "cpp", "--perf-dir", str(self.folder),
                      "--scenario", "stream-clientserver-echo", "--defer-binding-comparison"]):
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                runner.options(argv)

    def test_binding_processes_receive_framework_identity(self):
        args = self.args()
        source, target = Mock(), Mock()
        source.poll.return_value = target.poll.return_value = 0
        source.returncode = target.returncode = 0
        source.communicate.return_value = target.communicate.return_value = (b"{}", None)
        ready = {"loadedCoreFile": str(self.core), "loadedBindingFile": str(self.binary)}
        with patch.object(driver.subprocess, "Popen", side_effect=[target, source]) as popen, \
                patch.object(driver, "ready_record", side_effect=[ready | {"endpoint": "tcp://127.0.0.1:9999"}, ready]):
            driver.run(args, self.build, self.folder / "source.json", self.folder / "target.json")
        for call in popen.call_args_list:
            self.assertEqual(call.args[0][-2:], [RUN_ID, CELL_ID])

    def test_preview_uses_cell_configuration_and_creates_no_run(self):
        output = self.folder / "framework"
        argv = [
            "single", "--language", "cpp", "--perf-dir", str(self.folder),
            "--scenario", "stream-clientserver-comparison", "--mode", "send",
            "--logical-streams", "2", "--payload-size", "1024",
            "--warmup-seconds", "2", "--duration-seconds", "5",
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

    def result(self, mode="send", **changes):
        source = self.folder / "source.json"
        target = self.folder / "target.json"
        observation = {
            "mode": mode, "payloadSize": 1024, "concurrency": 2,
            "warmupSeconds": 2, "durationSeconds": 5, "measuredSeconds": 4.8,
            "completed": 24, "submitted": 25, "errors": 0,
            "sendHwmBytes": HWM_FIELDS["sourceSendHwmBytes"],
            "appliedHwmBytes": HWM_FIELDS["sourceAppliedHwmBytes"],
            "drainTimeoutMs": driver.drain_timeout_ms(), "peakInFlight": 2,
            "completionBoundary": "typed-echo" if mode == "request" else "send-admission",
        }
        metrics = {"peerMeasurementSeconds": 5.01, "peerCpuCores": 1.1,
                   "peerFramesReceived": 24, "peerFramesTotal": 25, "peerBytesReceived": 24576,
                   "peerFramesPerSecond": 24 / 5.01, "peerBytesPerSecond": 24576 / 5.01,
                   "sendHwmBytes": HWM_FIELDS["targetSendHwmBytes"],
                   "appliedHwmBytes": HWM_FIELDS["targetAppliedHwmBytes"]}
        source.write_text(json.dumps(observation | changes.get("source", {})))
        target.write_text(json.dumps(metrics | changes.get("target", {})))
        runtime = self.runtime()
        return driver.result_from_artifacts(self.args(mode), ["comparison"], source, target, runtime, runtime)

    def read(self, result):
        self.output.write_text(json.dumps(result))
        return read_binding_result(self.output, "cpp", result["mode"], {
            "payloadSize": 1024, "logicalStreams": 2, "warmupSeconds": 2, "durationSeconds": 5,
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
                f"assert script == ({str(peer)!r} if len(sys.argv) == 5 else {str(client)!r})\n"
            )
        self.binary.write_text(
            "#!/usr/bin/env python3\n"
            "import sys\n"
            + launcher_check
            + "target = len(sys.argv) == 5\n"
            + f"assert sys.argv[-2:] == {[RUN_ID, CELL_ID]!r}\n"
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
