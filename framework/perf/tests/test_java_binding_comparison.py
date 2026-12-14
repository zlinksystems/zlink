"""Java and Kotlin comparison artifacts must satisfy the runner cell contract."""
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

DRIVER = ROOT / "bindings/java/perf/comparison/run_cell.py"
spec = importlib.util.spec_from_file_location("java_binding_cell", DRIVER)
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)


class JavaBindingComparisonTests(unittest.TestCase):
    def test_language_mode_and_artifact_contract(self):
        for language in ("java", "kotlin"):
            for mode in ("send", "request"):
                with self.subTest(language=language, mode=mode), tempfile.TemporaryDirectory() as folder:
                    output = Path(folder) / "result.json"
                    artifact = Path(folder) / "result.json.artifact.json"
                    jar = Path(folder) / "comparison.jar"
                    jar.write_bytes(b"example jar")
                    args = driver.parse_args([
                        "--language", language, "--mode", mode, "--payload-size", "1024",
                        "--concurrency", "2", "--warmup-seconds", "2",
                        "--duration-seconds", "5", "--output", str(output),
                        "--launcher", str(DRIVER), "--jar", str(jar)])
                    artifact.write_text(json.dumps({
                        "mode": mode, "payloadSize": 1024, "concurrency": 2,
                        "warmupSeconds": 2, "durationSeconds": 5, "completed": 25,
                        "errors": 0, "completionBoundary":
                        "send-admission" if mode == "send" else "typed-echo"}))
                    result = driver.result_from_artifact(
                        args, ["comparison"], artifact, jar,
                        {"sourceCommit": "build-commit", "sourceDirty": False})
                    output.write_text(json.dumps(result))
                    loaded = read_binding_result(output, language, mode, {
                        "payloadSize": 1024, "logicalStreams": 2,
                        "warmupSeconds": 2, "durationSeconds": 5})
                    self.assertEqual(loaded["observation"]["operationsPerSecond"], 5)
                    self.assertEqual(result["provenance"]["artifactSha256"],
                                     hashlib.sha256(artifact.read_bytes()).hexdigest())
                    self.assertEqual(result["provenance"]["binarySha256"],
                                     hashlib.sha256(jar.read_bytes()).hexdigest())
                    self.assertEqual(result["provenance"]["sourceCommit"], "build-commit")
                    result["completionBoundary"] = (
                        "typed-echo" if mode == "send" else "send-admission")
                    output.write_text(json.dumps(result))
                    with self.assertRaises(ValueError):
                        read_binding_result(output, language, mode, {
                            "payloadSize": 1024, "logicalStreams": 2,
                            "warmupSeconds": 2, "durationSeconds": 5})


if __name__ == "__main__":
    unittest.main()
