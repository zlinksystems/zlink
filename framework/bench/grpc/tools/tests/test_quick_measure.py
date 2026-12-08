"""CLI contract for the §8.4 comparison of two adjacent layers."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


AGGREGATE = Path(__file__).resolve().parents[1] / "bench_aggregate.py"


class QuickMeasureTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def write_layer(
        self, layer, warmup=3, size=64, runs=1, throughput=100, marked=True,
        recorded_repetitions=None,
    ):
        if recorded_repetitions is None and (marked or runs == 3):
            recorded_repetitions = runs
        for run in range(runs):
            cell_dir = self.root / layer / f"run{run + 1}" / f"request-serial-{size}"
            cell_dir.mkdir(parents=True)
            (cell_dir / "results.json").write_text(json.dumps({
                "schema": "with-grpc-cell-v1",
                "metadata": {
                    "warmupSeconds": warmup,
                    **({"repetitions": recorded_repetitions}
                       if recorded_repetitions is not None else {}),
                    **({"measurementMode": "quick"} if marked else {}),
                },
                "cells": [{
                    "implementation": "zlink-framework-cpp",
                    "pattern": "request-serial",
                    "payload_size": size,
                    "throughput_per_second": throughput,
                    "bandwidth_mb_s": throughput * size / 1_000_000,
                }],
            }), encoding="utf-8")

    def compare(self, *args):
        return self.run_aggregate(
            "--quick-measure", self.root / "previous", self.root / "current", *args,
        )

    def run_aggregate(self, *args):
        return subprocess.run(
            [sys.executable, AGGREGATE, *args], text=True, capture_output=True,
        )

    def test_equal_conditions_publish_quick_layer_loss(self):
        self.write_layer("previous", marked=True)
        self.write_layer("current", throughput=75, marked=True)
        result = self.compare()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Quick measurement", result.stdout)
        self.assertIn("| request-serial | 64 | 3 | 1 | 100 | 75 | 0.750 | 25.00% |", result.stdout)
        self.assertNotIn("G5", result.stdout)
        self.assertNotIn("Judgement", result.stdout)

    def test_large_payload_in_json(self):
        self.write_layer("previous", size=65536, marked=True)
        self.write_layer("current", size=65536, throughput=85, marked=True)
        output = self.root / "quick.json"
        result = self.compare("--json-out", output)
        self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(data["measurement_mode"], "quick")
        comparison, = data["comparisons"]
        self.assertEqual(comparison["payload_size"], 65536)
        self.assertEqual(comparison["measurement_mode"], "quick")
        self.assertEqual(comparison["previous"]["repetitions"], 1)
        self.assertEqual(comparison["current"]["warmup_seconds"], 3)
        self.assertAlmostEqual(comparison["loss_percent"], 15)

    def test_three_run_full_measurement_uses_lowest_throughput(self):
        self.write_layer("previous", warmup=30, runs=3, throughput=100, marked=False)
        self.write_layer("current", warmup=30, runs=3, throughput=100, marked=False)
        for layer, values in (("previous", (100, 110, 90)), ("current", (80, 95, 85))):
            for run, throughput in enumerate(values, 1):
                path = self.root / layer / f"run{run}" / "request-serial-64" / "results.json"
                payload = json.loads(path.read_text(encoding="utf-8"))
                payload["cells"][0]["throughput_per_second"] = throughput
                payload["cells"][0]["bandwidth_mb_s"] = throughput * 64 / 1_000_000
                path.write_text(json.dumps(payload), encoding="utf-8")
        output = self.root / "full.json"
        result = self.compare("--json-out", output)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Full measurement (§8.2)", result.stdout)
        self.assertIn("| request-serial | 64 | 30 | 3 | 90 | 80 | 0.889 | 11.11% |", result.stdout)
        data = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(data["measurement_mode"], "full")
        comparison, = data["comparisons"]
        self.assertEqual(comparison["measurement_mode"], "full")

    def test_mixed_layer_measurements_are_compared_per_cell(self):
        for layer, quick_throughput, full_throughput in (
            ("previous", 100, 200), ("current", 75, 180),
        ):
            self.write_layer(layer, throughput=quick_throughput)
            self.write_layer(
                layer, size=1024, warmup=30, runs=3, throughput=full_throughput, marked=False,
            )
        output = self.root / "mixed.json"
        result = self.compare("--json-out", output)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Mixed measurements", result.stdout)
        self.assertIn("| Measurement mode |", result.stdout)
        self.assertIn("| request-serial | 64 | 3 | 1 | 100 | 75 | 0.750 | 25.00% | quick |", result.stdout)
        self.assertIn("| request-serial | 1024 | 30 | 3 | 200 | 180 | 0.900 | 10.00% | full |", result.stdout)
        data = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(data["measurement_mode"], "mixed")
        self.assertEqual(
            {row["payload_size"]: row["measurement_mode"] for row in data["comparisons"]},
            {64: "quick", 1024: "full"},
        )

    def test_different_measurement_modes_for_same_cell_are_rejected(self):
        self.write_layer("previous", warmup=30)
        self.write_layer("current", warmup=30, runs=3, marked=False)
        result = self.compare()
        self.assertEqual(result.returncode, 2)
        self.assertIn("request-serial@64: measurement type does not match between layers", result.stderr)

    def test_three_unmarked_runs_with_short_warmup_are_rejected(self):
        self.write_layer("previous", warmup=3, runs=3, marked=False)
        self.write_layer("current", warmup=30, runs=3, marked=False)
        result = self.compare()
        self.assertEqual(result.returncode, 2)
        self.assertIn("expected §8.4 quick (1 run) or §8.2 full (3 runs, 30s warmup)", result.stderr)

    def test_inconsistent_recorded_full_repetitions_are_rejected(self):
        self.write_layer("previous", warmup=30, runs=3, marked=False, recorded_repetitions=2)
        self.write_layer("current", warmup=30, runs=3, marked=False)
        result = self.compare()
        self.assertEqual(result.returncode, 2)
        self.assertIn("recorded repetitions do not match 3 runs", result.stderr)

    def test_two_unmarked_runs_are_rejected(self):
        self.write_layer("previous", warmup=30, runs=2, marked=False)
        self.write_layer("current", warmup=30, runs=3, marked=False)
        result = self.compare()
        self.assertEqual(result.returncode, 2)
        self.assertIn("expected §8.4 quick (1 run) or §8.2 full (3 runs, 30s warmup)", result.stderr)

    def test_unmarked_results_are_rejected(self):
        self.write_layer("previous", marked=False)
        self.write_layer("current", marked=False)
        result = self.compare()
        self.assertEqual(result.returncode, 2)
        self.assertIn("not marked as a quick measurement", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_unequal_warmup_is_rejected(self):
        self.write_layer("previous", warmup=3)
        self.write_layer("current", warmup=30)
        result = self.compare()
        self.assertEqual(result.returncode, 2)
        self.assertIn("warmup does not match", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_missing_warmup_is_rejected(self):
        self.write_layer("previous", warmup=None)
        self.write_layer("current", warmup=None)
        result = self.compare()
        self.assertEqual(result.returncode, 2)
        self.assertIn("one recorded warmup", result.stderr)

    def test_unequal_payload_is_rejected(self):
        self.write_layer("previous", size=64)
        self.write_layer("current", size=65536)
        result = self.compare()
        self.assertEqual(result.returncode, 2)
        self.assertIn("pattern/payload cells do not match", result.stderr)

    def test_two_repetitions_are_rejected(self):
        # §8.4 fixes repetitions at 1.
        self.write_layer("previous", runs=2)
        self.write_layer("current", runs=2)
        result = self.compare()
        self.assertEqual(result.returncode, 2)
        self.assertIn("quick measurement requires repetitions 1", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_marked_quick_data_requires_quick_mode(self):
        self.write_layer("current", warmup=30, runs=3, marked=True)
        result = self.run_aggregate("--runs-glob", self.root / "current" / "run*")
        self.assertEqual(result.returncode, 2)
        self.assertIn("quick measurements require --quick-measure", result.stderr)
        self.assertEqual(result.stdout, "")


if __name__ == "__main__":
    unittest.main()
