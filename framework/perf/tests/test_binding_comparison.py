"""All binding languages share one runner and one validating STREAM peer."""
import hashlib
import importlib.util
import json
from pathlib import Path
import socket
import struct
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "framework/perf/runner"))
from results import read_binding_result

TOOLS = ROOT / "bindings/perf/comparison"
sys.path.insert(0, str(TOOLS))
import raw_peer

spec = importlib.util.spec_from_file_location("binding_cell", TOOLS / "run_cell.py")
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)


class BindingComparisonTests(unittest.TestCase):
    PEER_METRICS = {
        "peerMeasurementSeconds": 1.0, "peerCpuCores": 0.2,
        "peerFramesReceived": 10, "peerBytesReceived": 10240,
        "peerFramesPerSecond": 10.0, "peerBytesPerSecond": 10240.0,
    }

    def args(self, language, mode, folder):
        base = Path(folder)
        binary = base / "client.bin"
        binary.write_bytes(b"binding executable")
        launcher = base / "launcher"
        launcher.write_bytes(b"launcher")
        build = {
            "sourceCommit": "a" * 40, "sourceDirty": False,
            "binarySha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            "binaryFile": str(binary),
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
                    observation = {
                        "mode": mode, "payloadSize": 1024, "concurrency": 2,
                        "warmupSeconds": 2, "durationSeconds": 5,
                        "completed": 25, "errors": 0,
                        "completionBoundary": "send-admission" if mode == "send" else "typed-echo",
                        "peakInFlight": 2, "loadedAddonFile": str(args.binary),
                        "sendHwmBytes": 65536,
                        **self.PEER_METRICS,
                    }
                    artifact.write_text(json.dumps(observation))
                    verified = driver.read_build_provenance(args)
                    result = driver.result_from_artifact(
                        args, ["comparison"], artifact, verified)
                    args.output.write_text(json.dumps(result))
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

    def test_saturated_peer_marks_cell_invalid_without_result(self):
        with tempfile.TemporaryDirectory() as folder:
            args, _ = self.args("cpp", "send", folder)
            observation = {
                "mode": "send", "payloadSize": 1024, "concurrency": 2,
                "warmupSeconds": 2, "durationSeconds": 5,
                "completed": 25, "errors": 0, "completionBoundary": "send-admission",
                "sendHwmBytes": 65536,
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
                    "--binary", str(args.binary),
                    "--build-provenance", str(args.build_provenance),
                    "--mode", "send", "--payload-size", "1024", "--concurrency", "2",
                    "--warmup-seconds", "2", "--duration-seconds", "5",
                    "--output", str(args.output)])
            self.assertEqual(args.output.read_text(), "existing")

    def test_peer_rejects_corrupt_frame_in_each_language(self):
        for language in driver.LANGUAGES:
            with self.subTest(language=language), socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                listener.listen(1)

                def send_bad_frame():
                    with listener.accept()[0] as connection:
                        connection.recv(11)
                        connection.sendall(struct.pack("!HI", 1, 1) + b"x")

                sender = threading.Thread(target=send_bad_frame)
                sender.start()
                try:
                    with self.assertRaisesRegex(ValueError, "invalid STREAM frame"):
                        raw_peer.serve(language, "send", listener.getsockname()[1], 1024, 3)
                finally:
                    sender.join()

    def test_peer_accepts_each_client_identity_and_rejects_changed_payload(self):
        for language in driver.LANGUAGES:
            with self.subTest(language=language):
                payload = raw_peer.canonical(1024)
                body = {
                    "runId": {
                        "cpp": "binding-cpp", "dotnet": "binding-comparison",
                        "node": "binding-comparison", "java": "binding-java-123",
                        "kotlin": "binding-kotlin",
                    }[language],
                    "cellId": f"send-{len(payload) if language == 'cpp' else 1024}",
                    "resetSeq": "0" if language == "java" else "1",
                    "phase": "measure", "clientId": 2, "sequence": "3",
                    "correlationId": "2:3", "payload": payload,
                    "clockDomainId": "binding-cpp-steady",
                }
                self.assertEqual(raw_peer.validate(body, language, "send", 1024), body)
                with self.assertRaisesRegex(ValueError, "invalid canonical request"):
                    raw_peer.validate({**body, "payload": payload[:-1] + "A"},
                                      language, "send", 1024)


if __name__ == "__main__":
    unittest.main()
