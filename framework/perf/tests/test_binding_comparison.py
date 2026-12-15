"""All binding languages share one runner and one validating STREAM peer."""
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "framework/perf/runner"))
from results import read_binding_result

TOOLS = ROOT / "bindings/perf/comparison"
sys.path.insert(0, str(TOOLS))

from provenance import sha256 as runtime_sha256

spec = importlib.util.spec_from_file_location("binding_cell", TOOLS / "run_cell.py")
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)


class BindingComparisonTests(unittest.TestCase):
    PEER_METRICS = {
        "peerMeasurementSeconds": 1.0, "peerCpuCores": 0.2,
        "peerFramesReceived": 10, "peerFramesTotal": 25, "peerBytesReceived": 10240,
        "peerFramesPerSecond": 10.0, "peerBytesPerSecond": 10240.0,
    }

    def args(self, language, mode, folder):
        base = Path(folder)
        binary = base / "client.bin"
        binary.write_bytes(b"binding executable")
        launcher = base / "launcher"
        launcher.write_bytes(b"launcher")
        peer = base / "peer"
        peer.write_bytes(b"native peer")
        peer_sidecar = peer.with_name(peer.name + ".build.json")
        peer_sidecar.write_text(json.dumps({
            "sourceCommit": "a" * 40, "sourceDirty": False,
            "binarySha256": driver.sha256(peer),
            "runtimeSha256": {str(peer): driver.sha256(peer)},
        }))
        native = base / "libzlink.so.0"
        native.write_bytes(b"embedded Core" if language in ("java", "kotlin") else b"native Core")
        runtime = {str(binary.resolve()): driver.sha256(binary)}
        if language not in ("java", "kotlin"):
            runtime[str(native)] = driver.sha256(native)
        if language == "dotnet":
            binding = base / "Systems.Zlink.dll"
            binding.write_bytes(b"managed binding")
            runtime[str(binding)] = driver.sha256(binding)
        if language == "node":
            binding = base / "dist" / "index.js"
            binding.parent.mkdir()
            binding.write_bytes(b"JavaScript binding")
            runtime[str(binding)] = driver.sha256(binding)
            helper = base / "dist-tools" / "perf" / "multi" / "perf_multi_stream_frame.js"
            helper.parent.mkdir(parents=True)
            helper.write_bytes(b"stream frame helper")
            runtime[str(helper)] = driver.sha256(helper)
        if language in ("java", "kotlin"):
            binding = base / "zlink-java-perf.jar"
            with zipfile.ZipFile(binding, "w") as archive:
                archive.writestr("native/linux-x64/libzlink.so.0", b"embedded Core")
            runtime[str(binding)] = driver.sha256(binding)
            member = str(binding) + "!native/linux-x64/libzlink.so.0"
            runtime[member] = runtime_sha256(member)
        build = {
            "sourceCommit": "a" * 40, "sourceDirty": False,
            "binarySha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            "binaryFile": str(binary), "runtimeSha256": runtime,
            "peerBinarySha256": driver.sha256(peer),
        }
        if language in ("java", "kotlin"):
            build["jarSha256"] = build.pop("binarySha256")
        if language == "node":
            build["clientScriptSha256"] = driver.sha256(
                ROOT / "bindings/node/perf/comparison/client.js")
        sidecar = base / "build.json"
        sidecar.write_text(json.dumps(build))
        args = driver.parse_args([
            "--language", language, "--launcher", str(launcher),
            "--peer-binary", str(peer),
            "--binary", str(binary), "--build-provenance", str(sidecar),
            "--mode", mode, "--payload-size", "1024", "--concurrency", "2",
            "--warmup-seconds", "2", "--duration-seconds", "5",
            "--output", str(base / "result.json")])
        return args, build

    def test_result_boundary_and_binary_sha_for_each_language(self):
        for language in driver.LANGUAGES:
            for mode in ("send", "request"):
                with self.subTest(language=language, mode=mode), tempfile.TemporaryDirectory() as folder:
                    args, build = self.args(language, mode, folder)
                    artifact = Path(folder) / "result.json.artifact.json"
                    metrics = {"load.inflight.max": "2", "load.inflight.mean": 1.75}
                    observation = {
                        "mode": mode, "payloadSize": 1024, "concurrency": 2,
                        "warmupSeconds": 2, "durationSeconds": 5,
                        "completed": 25, "errors": 0,
                        "submitted": 25, "drainTimeoutMs": driver.drain_timeout_ms(),
                        "loadedCoreFile": str(Path(folder) / "libzlink.so.0"),
                        "completionBoundary": "send-admission" if mode == "send" else "typed-echo",
                        "peakInFlight": 2, "loadedAddonFile": str(args.binary),
                        "sendHwmBytes": 65536,
                        "metrics": metrics,
                        **self.PEER_METRICS,
                    }
                    if language == "dotnet":
                        observation["gc"] = {
                            "server": True, "concurrent": True, "latencyMode": "Interactive",
                        }
                    artifact.write_text(json.dumps(observation))
                    verified = driver.read_build_provenance(args)
                    result = driver.result_from_artifact(
                        args, ["comparison"], artifact, verified)
                    args.output.write_text(json.dumps(result))
                    imported = read_binding_result(args.output, language, mode, {
                        "payloadSize": 1024, "logicalStreams": 2,
                        "warmupSeconds": 2, "durationSeconds": 5})
                    self.assertEqual(imported["observation"]["metrics"], metrics)
                    if language == "dotnet":
                        self.assertEqual(result["provenance"]["gc"], observation["gc"])
                    else:
                        self.assertNotIn("gc", result["provenance"])
                    wrong = dict(result)
                    wrong["completionBoundary"] = "typed-echo" if mode == "send" else "send-admission"
                    args.output.write_text(json.dumps(wrong))
                    with self.assertRaises(ValueError):
                        read_binding_result(args.output, language, mode, {
                            "payloadSize": 1024, "logicalStreams": 2,
                            "warmupSeconds": 2, "durationSeconds": 5})
                    observation["completionBoundary"] = "typed-echo" if mode == "send" else "send-admission"
                    artifact.write_text(json.dumps(observation))
                    with self.assertRaisesRegex(ValueError, "completionBoundary"):
                        driver.result_from_artifact(args, ["comparison"], artifact, verified)
                    build["jarSha256" if language in ("java", "kotlin") else "binarySha256"] = "0" * 64
                    args.build_provenance.write_text(json.dumps(build))
                    with self.assertRaisesRegex(ValueError, "binary SHA"):
                        driver.read_build_provenance(args)

    def test_required_artifact_fields_reject_missing_and_changed_values(self):
        for language in driver.LANGUAGES:
            for mode in ("send", "request"):
                with self.subTest(language=language, mode=mode), tempfile.TemporaryDirectory() as folder:
                    args, build = self.args(language, mode, folder)
                    artifact = Path(folder) / "artifact.json"
                    observation = {
                        "mode": mode, "payloadSize": 1024, "concurrency": 2,
                        "warmupSeconds": 2, "durationSeconds": 5, "completed": 25,
                        "submitted": 25, "drainTimeoutMs": driver.drain_timeout_ms(),
                        "loadedCoreFile": str(Path(folder) / "libzlink.so.0"),
                        "errors": 0,
                        "completionBoundary": "send-admission" if mode == "send" else "typed-echo",
                        "peakInFlight": 2, "sendHwmBytes": 65536,
                        "loadedAddonFile": str(args.binary), **self.PEER_METRICS,
                    }
                    for changed, message in (
                        ({"peakInFlight": 1}, "peakInFlight"),
                        ({"sendHwmBytes": 0}, "sendHwmBytes"),
                        ({"peerFramesReceived": None}, "peerFramesReceived"),
                        ({"peerCpuCores": driver.PEER_CPU_SATURATION_CORES}, "peer CPU saturated"),
                    ):
                        artifact.write_text(json.dumps({**observation, **changed}))
                        with self.assertRaisesRegex(ValueError, message):
                            driver.result_from_artifact(args, ["comparison"], artifact, build)
                    missing = dict(observation)
                    del missing["peakInFlight"]
                    artifact.write_text(json.dumps(missing))
                    with self.assertRaisesRegex(ValueError, "peakInFlight"):
                        driver.result_from_artifact(args, ["comparison"], artifact, build)
                    if language == "node":
                        artifact.write_text(json.dumps({**observation, "loadedAddonFile": "/wrong/zlink.node"}))
                        with self.assertRaisesRegex(ValueError, "loaded addon"):
                            driver.result_from_artifact(args, ["comparison"], artifact, build)
                    artifact.write_text(json.dumps(observation))
                    result = driver.result_from_artifact(args, ["comparison"], artifact, build)
                    self.assertNotIn("metrics", result)
                    self.assertEqual(result["sendHwmBytes"], 65536)
                    self.assertEqual(result["provenance"]["artifactSha256"], driver.sha256(artifact))
                    self.assertEqual(result["provenance"]["binarySha256"], driver.sha256(args.binary))
                    self.assertEqual(result["provenance"]["sourceCommit"], "a" * 40)
                    self.assertFalse(result["provenance"]["sourceDirty"])
                    dirty_build = {**build, "sourceDirty": True}
                    self.assertTrue(driver.result_from_artifact(
                        args, ["comparison"], artifact, dirty_build)["provenance"]["sourceDirty"])
                    self.assertEqual(result["provenance"]["runtimeSha256"], build["runtimeSha256"])

    def test_peer_nonzero_exit_preserves_failure_artifact_for_each_language(self):
        for language in driver.LANGUAGES:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as folder:
                args, _ = self.args(language, "send", folder)
                args.launcher.write_text(
                    "#!/usr/bin/env python3\n"
                    "import socket,sys\n"
                    "s=socket.socket();s.bind(('127.0.0.1',0));s.listen(1)\n"
                    "print('tcp://127.0.0.1:'+str(s.getsockname()[1]),flush=True)\n"
                    "print('\\\"completed\\\"')\n")
                args.launcher.chmod(0o755)
                args.peer_binary.write_text("#!/usr/bin/env python3\nimport sys\nsys.exit(2)\n")
                args.peer_binary.chmod(0o755)
                with self.assertRaisesRegex(RuntimeError, "peer exit=2"):
                    driver.run(args, Path(folder) / "peer.json")
                failure = args.output.with_name(args.output.name + ".failed.artifact.json")
                self.assertEqual(json.loads(failure.read_text())["peerExit"], 2)

    def test_saturated_peer_marks_cell_invalid_without_result(self):
        with tempfile.TemporaryDirectory() as folder:
            args, _ = self.args("cpp", "send", folder)
            observation = {
                "mode": "send", "payloadSize": 1024, "concurrency": 2,
                "warmupSeconds": 2, "durationSeconds": 5,
                "completed": 25, "errors": 0, "completionBoundary": "send-admission",
                "submitted": 25, "drainTimeoutMs": driver.drain_timeout_ms(),
                "loadedCoreFile": str(Path(folder) / "libzlink.so.0"),
                "sendHwmBytes": 65536, "peakInFlight": 2,
            }

            def saturated_run(_args, metrics_path):
                metrics_path.write_text(json.dumps({
                    **self.PEER_METRICS,
                    "peerCpuCores": driver.PEER_CPU_SATURATION_CORES,
                }))
                return json.dumps(observation), ["comparison"]

            with patch.object(driver, "run", side_effect=saturated_run):
                with self.assertRaisesRegex(ValueError, "peer CPU saturated"):
                    driver.main([
                        "--language", "cpp", "--launcher", str(args.launcher),
                        "--peer-binary", str(args.peer_binary),
                        "--binary", str(args.binary),
                        "--build-provenance", str(args.build_provenance),
                        "--mode", "send", "--payload-size", "1024", "--concurrency", "2",
                        "--warmup-seconds", "2", "--duration-seconds", "5",
                        "--output", str(args.output),
                    ])
            self.assertFalse(args.output.exists())
            artifact = args.output.with_name(args.output.name + ".artifact.json")
            self.assertEqual(json.loads(artifact.read_text())["peerCpuCores"],
                             driver.PEER_CPU_SATURATION_CORES)

    def test_existing_output_is_preserved(self):
        with tempfile.TemporaryDirectory() as folder:
            args, _ = self.args("cpp", "send", folder)
            args.output.write_text("existing")
            with self.assertRaises(FileExistsError):
                driver.main([
                    "--language", "cpp", "--launcher", str(args.launcher),
                    "--peer-binary", str(args.peer_binary),
                    "--binary", str(args.binary),
                    "--build-provenance", str(args.build_provenance),
                    "--mode", "send", "--payload-size", "1024", "--concurrency", "2",
                    "--warmup-seconds", "2", "--duration-seconds", "5",
                    "--output", str(args.output)])
            self.assertEqual(args.output.read_text(), "existing")

    def test_peer_and_runtime_sha_are_required_for_each_language(self):
        for language in driver.LANGUAGES:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as folder:
                args, build = self.args(language, "send", folder)
                required_key = next(key for key in build["runtimeSha256"]
                                    if key.endswith("libzlink.so.0")
                                    and (language not in ("java", "kotlin") or "!" in key))
                required_hash = build["runtimeSha256"].pop(required_key)
                args.build_provenance.write_text(json.dumps(build))
                with self.assertRaisesRegex(ValueError, "runtime SHA coverage"):
                    driver.read_build_provenance(args)
                build["runtimeSha256"][required_key] = required_hash
                build["runtimeSha256"][str(args.binary.resolve())] = "0" * 64
                args.build_provenance.write_text(json.dumps(build))
                with self.assertRaisesRegex(ValueError, "runtime SHA mismatch"):
                    driver.read_build_provenance(args)
                build["runtimeSha256"][str(args.binary.resolve())] = driver.sha256(args.binary)
                args.build_provenance.write_text(json.dumps(build))
                args.peer_binary.write_bytes(b"changed native peer")
                with self.assertRaisesRegex(ValueError, "peer binary SHA"):
                    driver.read_build_provenance(args)
                args.peer_binary.write_bytes(b"native peer")
                artifact = Path(folder) / "artifact.json"
                artifact.write_text(json.dumps({
                    "mode": "send", "payloadSize": 1024, "concurrency": 2,
                    "warmupSeconds": 2, "durationSeconds": 5, "completed": 25,
                    "submitted": 25, "drainTimeoutMs": driver.drain_timeout_ms(),
                    "loadedCoreFile": str(Path(folder) / "libzlink.so.0"),
                    "errors": 0, "completionBoundary": "send-admission",
                    "peakInFlight": 2, "loadedAddonFile": str(args.binary),
                    "sendHwmBytes": 65536, **self.PEER_METRICS,
                }))
                result = driver.result_from_artifact(args, ["comparison"], artifact, build)
                self.assertEqual(result["provenance"]["peerBinarySha256"],
                                 driver.sha256(args.peer_binary))

    def test_drain_argument_is_shared_by_all_clients(self):
        for language in driver.LANGUAGES:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as folder:
                args, _ = self.args(language, "send", folder)
                self.assertEqual(driver.client_workload(args),
                                 ["send", "1024", "2", "2", "5", str(driver.drain_timeout_ms())])

    def test_peer_submission_mismatch_and_drain_mismatch_are_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            args, build = self.args("cpp", "send", folder)
            artifact = Path(folder) / "artifact.json"
            observation = {
                "mode": "send", "payloadSize": 1024, "concurrency": 2,
                "warmupSeconds": 2, "durationSeconds": 5, "completed": 25,
                "submitted": 25, "drainTimeoutMs": driver.drain_timeout_ms(),
                "loadedCoreFile": str(Path(folder) / "libzlink.so.0"),
                "errors": 0, "completionBoundary": "send-admission",
                "peakInFlight": 2, "sendHwmBytes": 65536, **self.PEER_METRICS,
            }
            for change, message in (({"peerFramesTotal": 24}, "peer received count"),
                                    ({"drainTimeoutMs": 10000}, "drainTimeoutMs")):
                artifact.write_text(json.dumps({**observation, **change}))
                with self.assertRaisesRegex(ValueError, message):
                    driver.result_from_artifact(args, ["comparison"], artifact, build)

    def test_progress_wait_contract(self):
        source = lambda path: (ROOT / path).read_text()
        dotnet = source("bindings/dotnet/perf/comparison/Program.cs")
        self.assertIn("admission.IsCompleted", dotnet)
        kotlin = source("bindings/java/perf/comparison/kotlin/src/main/kotlin/systems/zlink/perf/comparison/KotlinComparison.kt")
        self.assertIn("progressCount != observedProgress", kotlin)
        self.assertGreater(kotlin.rindex("measureStart ="), kotlin.index("val jobs ="))
        node = source("bindings/node/perf/comparison/client.js")
        self.assertIn("poller.wait(events, 0) > 0", node)

    def test_loaded_core_must_match_hashed_runtime(self):
        for language in driver.LANGUAGES:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as folder:
                args, build = self.args(language, "send", folder)
                other_core = Path(folder) / "other-libzlink.so.0"
                other_core.write_bytes(b"wrong Core")
                artifact = Path(folder) / "artifact.json"
                artifact.write_text(json.dumps({
                    "mode": "send", "payloadSize": 1024, "concurrency": 2,
                    "warmupSeconds": 2, "durationSeconds": 5, "completed": 25,
                    "submitted": 25, "drainTimeoutMs": driver.drain_timeout_ms(),
                    "loadedCoreFile": str(other_core),
                    "loadedAddonFile": str(args.binary),
                    "errors": 0, "completionBoundary": "send-admission",
                    "peakInFlight": 2, "sendHwmBytes": 65536, **self.PEER_METRICS,
                }))
                with self.assertRaisesRegex(ValueError, "loaded Core SHA"):
                    driver.result_from_artifact(args, ["comparison"], artifact, build)


if __name__ == "__main__":
    unittest.main()
