import contextlib
import importlib.util
import csv
import io
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


MODULE_PATH = pathlib.Path(__file__).resolve().parents[1] / "run_comparison.py"
SPEC = importlib.util.spec_from_file_location("single_run_comparison", MODULE_PATH)
RC = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
sys.modules[SPEC.name] = RC
SPEC.loader.exec_module(RC)


class EnvPatch:
    def __init__(self, updates=None, remove=None):
        self.updates = updates or {}
        self.remove = remove or []
        self._backup = {}

    def __enter__(self):
        keys = set(self.updates.keys()) | set(self.remove)
        for key in keys:
            self._backup[key] = os.environ.get(key)

        for key in self.remove:
            os.environ.pop(key, None)
        for key, value in self.updates.items():
            os.environ[key] = value
        return self

    def __exit__(self, exc_type, exc, tb):
        for key, value in self._backup.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


class RunComparisonPolicyTests(unittest.TestCase):
    def test_single_passes_csv_inputs_to_shared_renderer(self):
        metrics = (
            ("throughput", "1.000000"),
            ("bandwidth", "2"),
            ("latency", "3"),
            ("latency_p95", "4"),
            ("latency_p99", "5"),
        )
        success = RC.RunOutcome(
            status="success",
            results=tuple(("PAIR", "tcp", "64", metric, value) for metric, value in metrics),
            socket_options=(("sender", "0", "0", "1024"), ("receiver", "0", "0", "1024")),
        )
        failed = RC.RunOutcome(
            status="fail", reason="timeout, stalled receiver",
            socket_options=(("sender", "0", "0", "1024"),),
        )
        unsupported = RC.RunOutcome(
            status="unsupported", reason="unsupported transport",
            socket_options=(("receiver", "0", "0", "1024"),),
        )

        with tempfile.TemporaryDirectory() as directory:
            report = str(pathlib.Path(directory) / "report.txt")
            output = str(pathlib.Path(directory) / "copy.txt")
            cache = pathlib.Path(directory) / "CMakeCache.txt"
            package = pathlib.Path(directory) / "core-package"
            runtime = package / "lib" / "libzlink.so"
            cache.write_text(
                f"CMAKE_BUILD_TYPE:STRING=Debug\nZLINK_C_CORE_BUILD_DIR:PATH={package}\n"
                f"_core_lib:FILEPATH={runtime}\n",
                encoding="utf-8",
            )
            runtime.parent.mkdir(parents=True)
            runtime.touch()

            def check_renderer(command, **kwargs):
                self.assertEqual(command[1:3], [str(RC.PERF_REPORT_PATH), "render-single"])
                for option, value in (
                    ("--report", report), ("--output", output), ("--lang", "c"),
                    ("--patterns", "PAIR"), ("--transports", "tcp,tls,ws"),
                    ("--msg-sizes", "64"), ("--runs", "2"), ("--duration", "4"),
                    ("--sndtimeo-ms", "41"), ("--rcvtimeo-ms", "73"),
                    ("--pubsub-rcvtimeo-ms", "91"),
                    ("--timeout-seconds", "39"), ("--core-runtime", str(runtime.resolve())),
                    ("--warmup-ms", str(RC.SINGLE_WARMUP_MS)), ("--batch", "1024"),
                ):
                    self.assertEqual(command[command.index(option) + 1], value)
                self.assertIn("--allow-manual-socket-overrides", command)
                self.assertNotIn("--build-type", command)
                self.assertNotIn("--core-revision", command)
                self.assertNotIn("env", kwargs)

                def read_rows(option):
                    with open(command[command.index(option) + 1], newline="", encoding="utf-8") as stream:
                        return list(csv.reader(stream))

                self.assertEqual(read_rows("--metrics"), [
                    ["PAIR", "tcp", "64", run, metric, value]
                    for run in ("1", "2")
                    for metric, value in metrics
                ])
                self.assertEqual(read_rows("--cases"), [
                    ["PAIR", "tcp", "64", "success", ""],
                    ["PAIR", "tls", "64", "fail", "timeout, stalled receiver"],
                    ["PAIR", "ws", "64", "unsupported", "unsupported transport"],
                ])
                sockets = read_rows("--socket-options")
                self.assertEqual(
                    [(row[1], row[3], row[5]) for row in sockets],
                    [
                        ("tcp", run, role)
                        for run in ("1", "2")
                        for role in ("sender", "receiver")
                    ] + [("tls", "1", "sender"), ("tls", "2", "sender"), ("ws", "1", "receiver")],
                )
                for row in sockets:
                    self.assertEqual((row[0], row[2]), ("PAIR", "64"))
                    self.assertEqual(row[4], "SOCKET_OPTIONS")
                    self.assertEqual(row[6:], ["0", "0", "1024"])
                return subprocess.CompletedProcess(command, 1)

            with (
                EnvPatch({
                    "PERF_MSG_SIZES": "64",
                    "PERF_TRANSPORTS": "tcp,tls,ws",
                    "PERF_TRANSPORT_TRANSITION_MS": "0",
                    "PERF_SINGLE_SNDTIMEO_MS": "41",
                    "PERF_SINGLE_RCVTIMEO_MS": "73",
                    "PERF_SINGLE_PUBSUB_RCVTIMEO_MS": "91",
                    "PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES": "1",
                }, remove=["PERF_SINGLE_DURATION_SECONDS", "PERF_SINGLE_BATCH",
                           "PERF_SINGLE_TIMEOUT_SECONDS"]),
                patch.object(sys, "argv", ["run_comparison.py", "PAIR", "--runs", "2",
                                           "--duration", "4", "--batch", "1024",
                                           "--build-dir", directory,
                                           "--result-file", report, "--output", output]),
                patch.object(RC, "FAIL_FAST", False),
                patch.object(RC, "collect_missing_patterns", return_value=[]),
                patch.object(RC, "run_single_test", side_effect=lambda *args: {
                    "tcp": success, "tls": failed, "ws": unsupported,
                }[args[5]]) as run,
                patch.object(RC.subprocess, "run", side_effect=check_renderer) as launch,
                contextlib.redirect_stdout(io.StringIO()),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                self.assertEqual(RC.main(), 1)
            launch.assert_called_once()
            self.assertEqual([call.args[7] for call in run.call_args_list], [39] * 5)
        self.assertEqual({call.args[1] for call in run.call_args_list}, {str(runtime.parent.resolve())})

    def test_core_runtime_uses_linked_file(self):
        with tempfile.TemporaryDirectory() as directory:
            build = pathlib.Path(directory)
            runtime = build / "linked" / "zlink.dll"
            runtime.parent.mkdir()
            runtime.touch()
            (build / "CMakeCache.txt").write_text(
                f"_core_lib:FILEPATH={runtime}\n", encoding="utf-8"
            )
            self.assertEqual(RC.resolve_core_runtime(directory), str(runtime.resolve()))

    def test_single_forwards_unvalidated_results_to_renderer(self):
        socket_options = (
            "SOCKET_OPTIONS,sender,0,0,1024\n"
            "SOCKET_OPTIONS,receiver,0,0,1024\n"
        )
        base = [
            f"RESULT,current,PAIR,tcp,64,{metric},1"
            for metric in ("throughput", "bandwidth", "latency", "latency_p95", "latency_p99")
        ]
        for rows, expected_rc, failure in (
            ([base[0][:-1] + "abc", *base[1:]], 1, "invalid throughput value 'abc'"),
            ([*base, base[0]], 2, ""),
            ([*base, "RESULT,current,PAIR,tcp,64,speed,1"], 2, ""),
            (["RESULT,current,PAIR,tcp,256,throughput,1", *base[1:]], 2, ""),
        ):
            with (
                self.subTest(rows=rows),
                tempfile.TemporaryDirectory() as directory,
                EnvPatch({"PERF_MSG_SIZES": "64", "PERF_TRANSPORTS": "tcp"}),
                patch.object(RC, "collect_missing_patterns", return_value=[]),
                patch.object(RC, "run_command_with_metrics", return_value={
                    "stdout": "\n".join(rows), "stderr": socket_options, "returncode": 0,
                }),
            ):
                report = pathlib.Path(directory) / "report.txt"
                with patch.object(sys, "argv", [
                    "run_comparison.py", "PAIR", "--duration", "1", "--build-dir", directory,
                    "--result-file", str(report),
                ]):
                    self.assertEqual(RC.main(), expected_rc)
                if failure:
                    self.assertIn(failure, report.read_text(encoding="utf-8"))
                else:
                    self.assertFalse(report.exists())

    def test_duration_env_lower_bound_and_cli_precedence(self):
        for invalid in ("0", "-1"):
            with self.subTest(invalid=invalid), EnvPatch({"PERF_SINGLE_DURATION_SECONDS": invalid}):
                with (
                    patch.object(sys, "argv", ["run_comparison.py"]),
                    contextlib.redirect_stderr(io.StringIO()) as stderr,
                    self.assertRaises(SystemExit) as raised,
                ):
                    RC.main()
                self.assertEqual(raised.exception.code, 2)
                self.assertIn("PERF_SINGLE_DURATION_SECONDS", stderr.getvalue())
                with patch.object(sys, "argv", ["run_comparison.py", "--duration", "1"]):
                    self.assertEqual(RC.parse_args().duration, 1)

    def test_pubsub_rcvtimeo_defaults_to_configured_rcvtimeo(self):
        with (
            EnvPatch({"PERF_SINGLE_RCVTIMEO_MS": "317"}, remove=["PERF_SINGLE_PUBSUB_RCVTIMEO_MS"]),
            patch.object(sys, "argv", ["run_comparison.py"]),
        ):
            self.assertEqual(RC.parse_args().pubsub_rcvtimeo_ms, 317)

    def test_runner_policy_constants_match_benchmark(self):
        common = MODULE_PATH.parent / "common"
        for header, name, expected in (
            ("perf_single_one_way.hpp", "SINGLE_WARMUP_MS", RC.SINGLE_WARMUP_MS),
            ("perf_single_one_way.hpp", "SINGLE_DEFAULT_DURATION_SECONDS",
             RC.SINGLE_DEFAULT_DURATION_SECONDS),
            ("bench_common_runtime.hpp", "SINGLE_DEFAULT_SOCKET_TIMEOUT_MS",
             RC.SINGLE_DEFAULT_SOCKET_TIMEOUT_MS),
        ):
            with self.subTest(name=name):
                self.assertRegex((common / header).read_text(encoding="utf-8"),
                                 rf"\b{name}\s*=\s*{expected}\s*;")

    def test_socket_timeouts_require_positive_ints(self):
        for name in ("PERF_SINGLE_SNDTIMEO_MS", "PERF_SINGLE_RCVTIMEO_MS",
                     "PERF_SINGLE_PUBSUB_RCVTIMEO_MS"):
            for invalid in ("0", "-1", "invalid", str(RC.INT_MAX + 1)):
                with self.subTest(name=name, invalid=invalid):
                    with (
                        EnvPatch({name: invalid}),
                        patch.object(sys, "argv", ["run_comparison.py"]),
                        contextlib.redirect_stderr(io.StringIO()) as stderr,
                        self.assertRaises(SystemExit) as raised,
                    ):
                        RC.parse_args()
                    self.assertEqual(raised.exception.code, 2)
                    self.assertIn(name, stderr.getvalue())

    def test_windows_ipc_is_reported_as_skip_without_launching(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            EnvPatch({"PERF_TRANSPORTS": "ipc", "PERF_MSG_SIZES": "64,256"},
                     remove=["PERF_SINGLE_DURATION_SECONDS"]),
            patch.object(RC, "IS_WINDOWS", True),
            patch.object(RC, "run_single_test") as run,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            report = pathlib.Path(directory) / "report.txt"
            with patch.object(sys, "argv", ["run_comparison.py", "PAIR", "--build-dir", directory,
                                           "--result-file", str(report)]):
                self.assertEqual(RC.main(), 1)
            rendered = report.read_text(encoding="utf-8")
            self.assertIn("META,build,unknown\n", rendered)
            self.assertIn("- status: partial\n", rendered)
            self.assertIn("- reason: no measured case\n", rendered)
            for size in (64, 256):
                self.assertIn(f"| {size}B | SKIP | SKIP | SKIP | SKIP | SKIP |", rendered)
        run.assert_not_called()

    def test_default_message_sizes_follow_policy_matrix(self):
        self.assertEqual(
            RC.default_msg_sizes_for_pattern("PAIR"),
            [64, 256, 1024, 4096, 16384, 65536],
        )

    def test_default_transports_follow_policy_matrix(self):
        default_transports = ["tcp", "tls", "ws", "wss", "inproc"]
        for windows in (False, True):
            with (
                self.subTest(windows=windows),
                EnvPatch(remove=["PERF_TRANSPORTS"]),
                patch.object(RC, "IS_WINDOWS", windows),
            ):
                self.assertEqual(
                    RC.select_transports("PAIR"),
                    default_transports if windows else [*default_transports, "ipc"],
                )

    def test_socket_options_use_applied_values_from_both_sockets(self):
        self.assertEqual(
            RC.parse_socket_options(
                "debug text\nSOCKET_OPTIONS,sender,0,0,64\n"
                "SOCKET_OPTIONS,receiver,0,0,64\n"
            ),
            (("sender", "0", "0", "64"), ("receiver", "0", "0", "64")),
        )

    def test_batch_cli_overrides_environment(self):
        with EnvPatch({"PERF_SINGLE_BATCH": "19"}):
            with patch.object(sys, "argv", ["run_comparison.py"]):
                self.assertEqual(RC.parse_args().batch, 19)
            with patch.object(sys, "argv", ["run_comparison.py", "--batch", "7"]):
                self.assertEqual(RC.parse_args().batch, 7)
                self.assertEqual(os.environ["PERF_SINGLE_BATCH"], "7")
            for invalid in ("0", "+2", " 2"):
                with self.subTest(invalid=invalid):
                    with patch.object(sys, "argv", ["run_comparison.py", "--batch", invalid]):
                        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                            RC.parse_args()
            with patch.object(sys, "argv", ["run_comparison.py", "--batch", "1048577"]):
                self.assertEqual(RC.parse_args().batch, 1048577)
        with EnvPatch({"PERF_SINGLE_BATCH": "1048577"}):
            with patch.object(sys, "argv", ["run_comparison.py"]):
                self.assertEqual(RC.parse_args().batch, 1048577)

    def test_msg_sizes_reject_leading_sign_and_whitespace(self):
        for invalid in ("+64", " 64", "64, 256"):
            with self.subTest(invalid=invalid), EnvPatch({"PERF_MSG_SIZES": invalid}):
                with patch.object(sys, "argv", ["run_comparison.py"]):
                    with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                        RC.parse_args()

    def test_run_single_test_keeps_observed_socket_options(self):
        rows = (
            "SOCKET_OPTIONS,sender,1,0,1024",
            "SOCKET_OPTIONS,receiver,0,2,1024",
        )
        stdout = "RESULT,current,PAIR,tcp,64,throughput,1"
        with patch.object(RC, "run_command_with_metrics", return_value={
            "stdout": stdout, "stderr": "\n".join(rows), "returncode": 0,
        }):
            outcome = RC.run_single_test(
                "build", "lib", "perf_pair", "current", "PAIR", "tcp", 64, 3, False
            )
        self.assertEqual(outcome.status, "success")
        self.assertEqual(outcome.socket_options, (
            ("sender", "1", "0", "1024"), ("receiver", "0", "2", "1024"),
        ))

    def test_run_single_test_does_not_retry_timeout(self):
        old_run_command_with_metrics = RC.run_command_with_metrics
        old_get_env_for_lib = RC.get_env_for_lib
        old_build_bench_cmd = RC.build_bench_cmd
        old_env = os.environ.copy()
        calls = []

        try:
            def fake_run_command_with_metrics(cmd, env, timeout_sec):
                calls.append((tuple(cmd), timeout_sec))
                if len(calls) == 1:
                    return {
                        "returncode": -9,
                        "stdout": "",
                        "stderr": "timeout",
                        "timed_out": True,
                    }
                return {
                    "returncode": 0,
                    "stdout": "\n".join(
                        [
                            "RESULT,current,ROUTER_ROUTER,inproc,262144,throughput,1",
                            "RESULT,current,ROUTER_ROUTER,inproc,262144,bandwidth,2",
                            "RESULT,current,ROUTER_ROUTER,inproc,262144,latency,3",
                            "RESULT,current,ROUTER_ROUTER,inproc,262144,latency_p95,4",
                            "RESULT,current,ROUTER_ROUTER,inproc,262144,latency_p99,5",
                        ]
                    ),
                    "stderr": "",
                    "timed_out": False,
                }

            RC.run_command_with_metrics = fake_run_command_with_metrics
            RC.get_env_for_lib = lambda _path: {}
            RC.build_bench_cmd = lambda binary_path, args, pin_cpu: [binary_path] + list(args)

            outcome = RC.run_single_test(
                build_dir="/tmp/build",
                current_lib_dir="/tmp/lib",
                binary_name="perf_router_router",
                lib_name="current",
                pattern="ROUTER_ROUTER",
                transport="inproc",
                size=262144,
                timeout_sec=300,
                pin_cpu=False,
            )

            self.assertEqual(outcome.status, "fail")
            self.assertEqual(
                outcome.reason, "timeout; client_exit=-9; client_stderr=timeout"
            )
            self.assertEqual(len(calls), 1)
        finally:
            RC.run_command_with_metrics = old_run_command_with_metrics
            RC.get_env_for_lib = old_get_env_for_lib
            RC.build_bench_cmd = old_build_bench_cmd
            os.environ.clear()
            os.environ.update(old_env)

    def test_run_single_test_does_not_retry_non_zero_exit(self):
        old_run_command_with_metrics = RC.run_command_with_metrics
        old_get_env_for_lib = RC.get_env_for_lib
        old_build_bench_cmd = RC.build_bench_cmd
        old_env = os.environ.copy()
        calls = []

        try:
            def fake_run_command_with_metrics(cmd, env, timeout_sec):
                calls.append((tuple(cmd), timeout_sec))
                if len(calls) == 1:
                    return {
                        "returncode": 1,
                        "stdout": "",
                        "stderr": "runner flake",
                        "timed_out": False,
                    }
                return {
                    "returncode": 0,
                    "stdout": "\n".join(
                        [
                            "RESULT,current,PUBSUB,tcp,64,throughput,1",
                            "RESULT,current,PUBSUB,tcp,64,bandwidth,2",
                            "RESULT,current,PUBSUB,tcp,64,latency,3",
                            "RESULT,current,PUBSUB,tcp,64,latency_p95,4",
                            "RESULT,current,PUBSUB,tcp,64,latency_p99,5",
                        ]
                    ),
                    "stderr": "",
                    "timed_out": False,
                }

            RC.run_command_with_metrics = fake_run_command_with_metrics
            RC.get_env_for_lib = lambda _path: {}
            RC.build_bench_cmd = lambda binary_path, args, pin_cpu: [binary_path] + list(args)

            outcome = RC.run_single_test(
                build_dir="/tmp/build",
                current_lib_dir="/tmp/lib",
                binary_name="perf_pubsub",
                lib_name="current",
                pattern="PUBSUB",
                transport="tcp",
                size=64,
                timeout_sec=300,
                pin_cpu=False,
            )

            self.assertEqual(outcome.status, "fail")
            self.assertEqual(
                outcome.reason, "client_exit=1; client_stderr=runner flake"
            )
            self.assertEqual(len(calls), 1)
        finally:
            RC.run_command_with_metrics = old_run_command_with_metrics
            RC.get_env_for_lib = old_get_env_for_lib
            RC.build_bench_cmd = old_build_bench_cmd
            os.environ.clear()
            os.environ.update(old_env)

    def test_stream_patterns_removed_from_single_runner(self):
        with self.assertRaises(ValueError):
            RC.parse_pattern_arg("STREAM")

    def test_all_includes_reqrep_patterns(self):
        self.assertEqual(
            RC.parse_pattern_arg("ALL"),
            [
                "PAIR",
                "PUBSUB",
                "DEALER_DEALER",
                "DEALER_ROUTER",
                "DEALER_ROUTER_REQREP",
                "ROUTER_ROUTER",
                "ROUTER_ROUTER_REQREP",
            ],
        )
        for pattern in ("DEALER_ROUTER_REQREP", "ROUTER_ROUTER_REQREP"):
            self.assertEqual(RC.parse_pattern_arg(pattern), [pattern])
            self.assertIn(pattern, RC.PATTERN_TO_BINARY)

    def test_single_result_dir_uses_report_path(self):
        root = os.path.join(os.sep, "tmp", "perf-root")
        self.assertEqual(
            RC.single_result_dir(root),
            os.path.join(root, "single", "report"),
        )

    def test_result_filename_uses_current_mode_label(self):
        self.assertRegex(
            RC.build_result_filename("tag"),
            r"^perf_c_single_[a-z]+_\d{8}_\d{6}_tag\.txt$",
        )
        self.assertRegex(
            RC.build_result_filename(),
            r"^perf_c_single_[a-z]+_\d{8}_\d{6}\.txt$",
        )

    def test_recv_mode_uses_current_targets(self):
        self.assertEqual(RC.resolve_binary_name("PAIR"), "perf_pair")
        self.assertEqual(RC.resolve_binary_name("PUBSUB"), "perf_pubsub")

    def test_single_runner_executes_each_size_case_separately(self):
        self.assert_case_schedule(
            "tcp", "64,256", "23",
            [("tcp", 64), ("tcp", 256)],
            [],
        )

    def test_single_transport_cooldown_runs_only_between_transports(self):
        self.assert_case_schedule(
            "tcp,tls,ws", "64", "23",
            [("tcp", 64), ("tls", 64), ("ws", 64)],
            [0.023, 0.023],
        )

    def test_single_transport_cooldown_extends_before_inproc_after_websocket(self):
        self.assert_case_schedule(
            "wss,inproc", "64", "0",
            [("wss", 64), ("inproc", 64)],
            [30.0],
        )

    def assert_case_schedule(self, transports, sizes, transition_ms, expected_cases, expected_sleeps):
        with (
            tempfile.TemporaryDirectory() as directory,
            EnvPatch({
                "PERF_TRANSPORT_TRANSITION_MS": transition_ms,
                "PERF_MSG_SIZES": sizes,
                "PERF_TRANSPORTS": transports,
            }),
            patch.object(sys, "argv", ["run_comparison.py", "PAIR", "--results-dir", directory]),
            patch.object(RC, "collect_missing_patterns", return_value=[]),
            patch.object(RC, "run_single_test", return_value=RC.RunOutcome(status="success")) as run,
            patch.object(RC, "render_single_report", return_value=0),
            patch.object(RC.time, "sleep") as sleep,
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            self.assertEqual(RC.main(), 0)
        self.assertEqual([call.args[5:7] for call in run.call_args_list], expected_cases)
        self.assertEqual([call.args[0] for call in sleep.call_args_list], expected_sleeps)


if __name__ == "__main__":
    unittest.main()
