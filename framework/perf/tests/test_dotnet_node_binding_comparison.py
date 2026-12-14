"""The .NET and Node artifacts must satisfy the runner cell contract."""

import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

from framework.perf.runner.results import read_binding_result


ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location(
    "binding_run_cell", ROOT / "bindings/perf/run_cell.py")
import sys
sys.path.insert(0, str(ROOT / "bindings/perf"))
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)


class BindingComparisonTests(unittest.TestCase):
    def test_existing_output_is_rejected_before_launch(self):
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            binary = directory / "binary"
            binary.write_bytes(b"binary")
            output = directory / "result.json"
            output.write_text("existing")
            with self.assertRaises(FileExistsError):
                driver.main([
                    "--language", "dotnet", "--binary", str(binary),
                    "--mode", "send", "--payload-size", "1024",
                    "--concurrency", "2", "--warmup-seconds", "0",
                    "--duration-seconds", "1", "--output", str(output)])
            self.assertEqual(output.read_text(), "existing")

    def test_result_boundary_and_artifact_hash(self):
        for language in ("dotnet", "node"):
            for mode in ("send", "request"):
                with self.subTest(language=language, mode=mode), tempfile.TemporaryDirectory() as folder:
                    directory = Path(folder)
                    binary = directory / "binary"
                    binary.write_bytes(b"comparison binary")
                    output = directory / "result.json"
                    artifact = directory / "result.json.artifact.json"
                    args = driver.parse_args([
                        "--language", language, "--binary", str(binary),
                        "--mode", mode, "--payload-size", "1024",
                        "--concurrency", "2", "--warmup-seconds", "0",
                        "--duration-seconds", "1", "--output", str(output)])
                    artifact.write_text(json.dumps({
                        "mode": mode, "payloadSize": 1024, "concurrency": 2,
                        "warmupSeconds": 0, "durationSeconds": 1,
                        "completed": 3, "errors": 0,
                        "completionBoundary": "send-admission" if mode == "send" else "typed-echo",
                    }))
                    result = driver.result_from_artifact(args, ["binary", mode], artifact)
                    output.write_text(json.dumps(result))
                    loaded = read_binding_result(output, language, mode, {
                        "payloadSize": 1024, "logicalStreams": 2,
                        "warmupSeconds": 0, "durationSeconds": 1})
                    self.assertEqual(loaded["observation"]["operationsPerSecond"], 3)
                    self.assertEqual(result["provenance"]["artifactSha256"],
                                     hashlib.sha256(artifact.read_bytes()).hexdigest())
                    self.assertEqual(result["provenance"]["binarySha256"],
                                     hashlib.sha256(binary.read_bytes()).hexdigest())
                    result["completionBoundary"] = "typed-echo" if mode == "send" else "send-admission"
                    output.write_text(json.dumps(result))
                    with self.assertRaises(ValueError):
                        read_binding_result(output, language, mode, {
                            "payloadSize": 1024, "logicalStreams": 2,
                            "warmupSeconds": 0, "durationSeconds": 1})


if __name__ == "__main__":
    unittest.main()
