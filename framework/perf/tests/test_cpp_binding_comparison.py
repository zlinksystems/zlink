"""The C++ comparison artifact must satisfy the runner's cell contract."""
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "framework/perf/runner"))
from results import read_binding_result

DRIVER = ROOT / "bindings/cpp/perf/comparison/run_cell.py"
spec = importlib.util.spec_from_file_location("cpp_binding_cell", DRIVER)
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)


class CppBindingComparisonTests(unittest.TestCase):
    def test_build_provenance_rejects_a_different_executable(self):
        with tempfile.TemporaryDirectory() as folder:
            binary = Path(folder) / "comparison"
            binary.write_bytes(b"new executable")
            binary.with_name(binary.name + ".build.json").write_text(
                json.dumps({"binarySha256": hashlib.sha256(b"old executable").hexdigest(),
                            "sourceCommit": "built-commit", "sourceDirty": False}))
            with self.assertRaisesRegex(ValueError, "does not match"):
                driver.read_build_provenance(binary)

    def test_result_and_source_hash_match_runner_contract(self):
        for mode in ("send", "request"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as folder:
                output = Path(folder) / "result.json"
                artifact = Path(folder) / "result.json.artifact.json"
                args = driver.parse_args(["--mode", mode, "--payload-size", "1024",
                                          "--concurrency", "2", "--warmup-seconds", "2",
                                          "--duration-seconds", "5", "--output", str(output),
                                          "--binary", str(DRIVER)])
                artifact.write_text(json.dumps({"mode": mode, "payloadSize": 1024,
                                                "concurrency": 2, "warmupSeconds": 2,
                                                "durationSeconds": 5, "completed": 25,
                                                "sendHwmBytes": 65536,
                                                "errors": 0, "completionBoundary":
                                                "send-admission" if mode == "send" else "typed-echo"}))
                result = driver.result_from_artifact(args, "comparison command", artifact,
                                                     {"binarySha256": "binary-digest",
                                                      "sourceCommit": "source-commit",
                                                      "sourceDirty": True})
                output.write_text(json.dumps(result))
                loaded = read_binding_result(output, "cpp", mode,
                                             {"payloadSize": 1024, "logicalStreams": 2,
                                              "warmupSeconds": 2, "durationSeconds": 5})
                self.assertEqual(loaded["observation"]["operationsPerSecond"], 5)
                self.assertEqual(result["provenance"]["artifactSha256"],
                                 hashlib.sha256(artifact.read_bytes()).hexdigest())
                self.assertEqual(result["provenance"]["binarySha256"], "binary-digest")
                self.assertEqual(result["provenance"]["sourceCommit"], "source-commit")
                self.assertTrue(result["provenance"]["sourceDirty"])
                self.assertEqual(result["sendHwmBytes"], 65536)
                result["completionBoundary"] = "typed-echo" if mode == "send" else "send-admission"
                output.write_text(json.dumps(result))
                with self.assertRaises(ValueError):
                    read_binding_result(output, "cpp", mode,
                                        {"payloadSize": 1024, "logicalStreams": 2,
                                         "warmupSeconds": 2, "durationSeconds": 5})


if __name__ == "__main__":
    unittest.main()
