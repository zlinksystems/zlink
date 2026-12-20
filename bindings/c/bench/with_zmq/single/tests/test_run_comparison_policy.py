from contextlib import redirect_stdout
import importlib.util
import io
import pathlib
import sys
import unittest


MODULE_PATH = pathlib.Path(__file__).resolve().parents[1] / "run_comparison.py"
SPEC = importlib.util.spec_from_file_location("with_zmq_single_run_comparison", MODULE_PATH)
RC = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
sys.modules[SPEC.name] = RC
SPEC.loader.exec_module(RC)


class RunComparisonPolicyTests(unittest.TestCase):
    def test_completion_counts_cells_and_excludes_skip_and_unsupported(self):
        cases = [("PAIR", "libzmq", "tcp", 64, "skip"),
                 ("PAIR", "zlink", "tcp", 64, "unsupported")]
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertFalse(RC.print_completion(3, cases, 5))
        self.assertIn("- status: complete", output.getvalue())
        self.assertIn("- skip: 1", output.getvalue())
        self.assertIn("- unsupported: 1", output.getvalue())
        cases.extend([("PAIR", "libzmq", "ws", 64, reason)
                      for reason in ("missing_latency", "missing_bandwidth")])
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertTrue(RC.print_completion(4, cases, 5))
        self.assertIn("- fail: 1", output.getvalue())
        self.assertIn("- status: partial", output.getvalue())

    def test_failure_with_all_metric_lines_is_partial(self):
        cases = [("PAIR", "libzmq", "tcp", 64, "invalid:no_latency_samples")]
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertTrue(RC.print_completion(1, cases, len(RC.RESULT_METRICS)))
        self.assertIn("- status: partial", output.getvalue())

    def test_stream_pattern_removed(self):
        with self.assertRaises(ValueError):
            RC.parse_pattern_arg("STREAM")

    def test_service_patterns_removed(self):
        with self.assertRaises(ValueError):
            RC.parse_pattern_arg("GATEWAY")
        with self.assertRaises(ValueError):
            RC.parse_pattern_arg("SPOT")

    def test_default_transports_include_supported_ws(self):
        self.assertIn("tcp", RC.DEFAULT_TRANSPORTS)
        self.assertIn("inproc", RC.DEFAULT_TRANSPORTS)
        self.assertNotIn("tls", RC.DEFAULT_TRANSPORTS)
        self.assertEqual("ws" in RC.DEFAULT_TRANSPORTS, not RC.IS_WINDOWS)
        self.assertNotIn("wss", RC.DEFAULT_TRANSPORTS)

    def test_validate_transports_rejects_ws_family(self):
        with self.assertRaises(ValueError):
            RC.validate_transports(["tcp", "tls"])
        with self.assertRaises(ValueError):
            RC.validate_transports(["wss"])

    def test_results_dir_policy(self):
        root = "/tmp/bench-results"
        self.assertEqual(pathlib.Path(RC.single_result_dir(root)), pathlib.Path(root) / "single" / "report")

    def test_comparison_table_format(self):
        out = io.StringIO()
        with redirect_stdout(out):
            RC.print_transport_header("tcp")
            data = dict(zip(
                (f"tcp|64|{metric}" for metric in RC.RESULT_METRICS),
                (1000.0, 0.064, 0.01, 0.02, 0.03),
            ))
            RC.print_cell("PAIR", "tcp", 64, "libzmq", data)
        self.assertIn("    Testing tcp:", out.getvalue())
        self.assertIn("RESULT,libzmq,PAIR,tcp,64,latency,0.010000", out.getvalue())
        self.assertIn("    | 64B | 1.000 Kmsg/s | 0.064 MB/s | 0.010 ms | 0.020 ms | 0.030 ms | libzmq |",
                      out.getvalue())


if __name__ == "__main__":
    unittest.main()
