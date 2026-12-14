"""The .NET and Node binding observations must satisfy the runner contract."""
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

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "framework/perf/runner"))
sys.path.insert(0, str(ROOT / "bindings/perf"))
from results import read_binding_result

DRIVER = ROOT / "bindings/perf/run_cell.py"
spec = importlib.util.spec_from_file_location("binding_cell", DRIVER)
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)
import comparison


class BindingComparisonTests(unittest.TestCase):
    def test_existing_output_is_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            binary = directory / "binary"
            binary.write_bytes(b"binary")
            sidecar = directory / "build.json"
            sidecar.write_text("{}")
            output = directory / "result.json"
            output.write_text("existing")
            with self.assertRaises(FileExistsError):
                driver.main(["--language", "dotnet", "--binary", str(binary),
                             "--build-provenance", str(sidecar),
                             "--mode", "send", "--payload-size", "1024",
                             "--concurrency", "2", "--warmup-seconds", "0",
                             "--duration-seconds", "1", "--output", str(output)])
            self.assertEqual(output.read_text(), "existing")

    def test_send_peer_rejects_corrupt_frame(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)

            def send_bad_frame():
                with listener.accept()[0] as peer:
                    peer.recv(11)  # READY frame
                    peer.sendall(struct.pack("!HI", 1, 1) + b"x")

            sender = threading.Thread(target=send_bad_frame)
            sender.start()
            try:
                with self.assertRaises(ValueError):
                    comparison.serve("send", f"tcp://127.0.0.1:{listener.getsockname()[1]}", 1024)
            finally:
                sender.join()

    def test_result_and_source_hash_match_runner_contract(self):
        for language in ("dotnet", "node"):
            for mode in ("send", "request"):
                with self.subTest(language=language, mode=mode), tempfile.TemporaryDirectory() as folder:
                    output = Path(folder) / "result.json"
                    artifact = Path(folder) / "result.json.artifact.json"
                    binary = Path(folder) / "comparison.bin"
                    binary.write_bytes(b"comparison binary")
                    sidecar = Path(folder) / "comparison.build.json"
                    build = {"sourceCommit": "a" * 40, "sourceDirty": True,
                             "binaryFile": str(binary),
                             "binarySha256": hashlib.sha256(binary.read_bytes()).hexdigest()}
                    if language == "node":
                        build["clientScriptSha256"] = hashlib.sha256(
                            (ROOT / "bindings/node/perf/comparison/client.js").read_bytes()).hexdigest()
                    sidecar.write_text(json.dumps(build))
                    args = driver.parse_args(["--language", language, "--mode", mode,
                                              "--binary", str(binary),
                                              "--build-provenance", str(sidecar),
                                              "--payload-size", "1024", "--concurrency", "2",
                                              "--warmup-seconds", "2", "--duration-seconds", "5",
                                              "--output", str(output)])
                    artifact.write_text(json.dumps({"mode": mode, "payloadSize": 1024,
                                                    "concurrency": 2, "peakInFlight": 2,
                                                    "warmupSeconds": 2, "durationSeconds": 5,
                                                    "completed": 25, "errors": 0,
                                                    "loadedAddonFile": str(binary),
                                                    "completionBoundary": "send-admission" if mode == "send" else "typed-echo"}))
                    result = driver.result_from_artifact(args, ["comparison"], artifact)
                    output.write_text(json.dumps(result))
                    loaded = read_binding_result(output, language, mode,
                                                 {"payloadSize": 1024, "logicalStreams": 2,
                                                  "warmupSeconds": 2, "durationSeconds": 5})
                    self.assertEqual(loaded["observation"]["operationsPerSecond"], 5)
                    self.assertEqual(result["provenance"]["artifactSha256"],
                                     hashlib.sha256(artifact.read_bytes()).hexdigest())
                    result["completionBoundary"] = "typed-echo" if mode == "send" else "send-admission"
                    output.write_text(json.dumps(result))
                    with self.assertRaises(ValueError):
                        read_binding_result(output, language, mode,
                                            {"payloadSize": 1024, "logicalStreams": 2,
                                             "warmupSeconds": 2, "durationSeconds": 5})
                    sidecar.write_text(json.dumps({**build, "binarySha256": "0" * 64}))
                    with self.assertRaises(ValueError):
                        driver.result_from_artifact(args, ["comparison"], artifact)


if __name__ == "__main__":
    unittest.main()
