import contextlib
import importlib.util
import builtins
import io
import os
import pathlib
import sys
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
    def test_single_required_result_metrics_are_tier1_only(self):
        self.assertEqual(
            RC.REQUIRED_RESULT_METRICS,
            (
                "throughput",
                "bandwidth",
                "latency",
                RC.LATENCY_P95_METRIC,
                RC.LATENCY_P99_METRIC,
            ),
        )
        self.assertEqual(RC.REQUIRED_RESULT_METRIC_COUNT, 5)

    def test_single_collect_data_omits_legacy_queue_metrics(self):
        old_run_single_test = RC.run_single_test
        old_msg_sizes_for_pattern = RC.msg_sizes_for_pattern
        old_select_transports = RC.select_transports
        old_parse_args = RC.parse_args
        old_collect_missing_patterns = RC.collect_missing_patterns
        old_open = builtins.open
        old_makedirs = RC.os.makedirs
        old_stdout = RC.sys.stdout
        old_stderr = RC.sys.stderr
        old_build_result_filename = RC.build_result_filename
        old_single_result_dir = RC.single_result_dir
        old_print_effective_options = RC.print_effective_options
        old_env = os.environ.copy()

        class DummyFile:
            def write(self, _data):
                return 0

            def flush(self):
                return None

            def close(self):
                return None

        try:
            args = type(
                "Args",
                (),
                {
                    "pattern": "PAIR",
                    "runs": 1,
                    "duration": None,
                    "build_dir": "",
                    "pin_cpu": False,
                    "results_dir": "/tmp/ignored",
                    "results_tag": "",
                    "result_file": "",
                    "recv": "recv",
                },
            )()

            def fake_run_single_test(
                build_dir,
                current_lib_dir,
                binary_name,
                lib_name,
                pattern,
                transport,
                size,
                timeout_sec,
                pin_cpu,
            ):
                return RC.RunOutcome(
                    status="success",
                    throughput=1.0,
                    bandwidth=1.0,
                    latency=1.0,
                    latency_p95=1.0,
                    latency_p99=1.0,
                    socket_options=(("sender", "0", "0", "1024"), ("receiver", "0", "0", "1024")),
                )

            RC.run_single_test = fake_run_single_test
            RC.msg_sizes_for_pattern = lambda pattern: [64]
            RC.select_transports = lambda pattern: ["tcp"]
            RC.parse_args = lambda: args
            RC.collect_missing_patterns = lambda *args, **kwargs: []
            builtins.open = lambda *args, **kwargs: DummyFile()
            RC.os.makedirs = lambda *args, **kwargs: None
            RC.build_result_filename = lambda mode, tag="": "dummy.txt"
            RC.single_result_dir = lambda root: root
            RC.print_effective_options = lambda *args, **kwargs: None

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = RC.main()

            output = stdout.getvalue()
            self.assertEqual(rc, 0)
            self.assertIn("RESULT,current,PAIR,tcp,64,throughput,1.000", output)
            self.assertIn("RESULT,current,PAIR,tcp,64,latency,1.000000", output)
            self.assertIn("RESULT,current,PAIR,tcp,64,latency_p95,1.000000", output)
            self.assertIn("RESULT,current,PAIR,tcp,64,latency_p99,1.000000", output)
            self.assertIn("## Socket Options", output)
            self.assertIn("PAIR tcp 64B run#1 sender SNDHWM=0 RCVHWM=0 N=1024", output)
            self.assertIn("PAIR tcp 64B run#1 receiver SNDHWM=0 RCVHWM=0 N=1024", output)
            self.assertNotIn("Q.Snd.Max", output)
            self.assertNotIn("Q.Rcv.Max", output)
            self.assertNotIn("Q.Rcv.End", output)
        finally:
            RC.run_single_test = old_run_single_test
            RC.msg_sizes_for_pattern = old_msg_sizes_for_pattern
            RC.select_transports = old_select_transports
            RC.parse_args = old_parse_args
            RC.collect_missing_patterns = old_collect_missing_patterns
            builtins.open = old_open
            RC.os.makedirs = old_makedirs
            RC.sys.stdout = old_stdout
            RC.sys.stderr = old_stderr
            RC.build_result_filename = old_build_result_filename
            RC.single_result_dir = old_single_result_dir
            RC.print_effective_options = old_print_effective_options
            os.environ.clear()
            os.environ.update(old_env)

    def test_direction_and_throughput_unit_are_one_way(self):
        self.assertEqual(RC.pattern_direction_label("PAIR"), "one-way")
        self.assertTrue(RC.format_throughput("PAIR", 1234.0).endswith("Kmsg/s"))

    def test_default_message_sizes_follow_policy_matrix(self):
        self.assertEqual(
            RC.default_msg_sizes_for_pattern("PAIR"),
            [64, 256, 1024, 4096, 16384, 65536],
        )

    def test_default_transports_follow_policy_matrix(self):
        with EnvPatch(remove=["PERF_TRANSPORTS"]):
            pair_transports = RC.select_transports("PAIR")

        self.assertEqual(pair_transports[:5], ["tcp", "tls", "ws", "wss", "inproc"])
        if RC.IS_WINDOWS:
            self.assertNotIn("ipc", pair_transports)
        else:
            self.assertIn("ipc", pair_transports)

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
            for invalid in ("0", "1048577", "+2", " 2"):
                with self.subTest(invalid=invalid):
                    with patch.object(sys, "argv", ["run_comparison.py", "--batch", invalid]):
                        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                            RC.parse_args()
            with patch.object(sys, "argv", ["run_comparison.py", "--batch", "1048576"]):
                self.assertEqual(RC.parse_args().batch, 1048576)
        with EnvPatch({"PERF_SINGLE_BATCH": "1048577"}):
            with patch.object(sys, "argv", ["run_comparison.py"]):
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    RC.parse_args()

    def test_msg_sizes_reject_leading_sign_and_whitespace(self):
        for invalid in ("+64", " 64", "64, 256"):
            with self.subTest(invalid=invalid), EnvPatch({"PERF_MSG_SIZES": invalid}):
                with patch.object(sys, "argv", ["run_comparison.py"]):
                    with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                        RC.parse_args()

    def test_run_single_test_verifies_both_applied_hwms(self):
        zero_sender = "SOCKET_OPTIONS,sender,0,0,1024"
        zero_receiver = "SOCKET_OPTIONS,receiver,0,0,1024"
        nonzero_sender = "SOCKET_OPTIONS,sender,1,0,1024"
        nonzero_receiver = "SOCKET_OPTIONS,receiver,0,2,1024"
        cases = (
            ((zero_sender, zero_receiver), "0", "success", ""),
            ((nonzero_sender, zero_receiver), "0", "fail", "SNDHWM=0"),
            ((zero_sender, nonzero_receiver), "0", "fail", "RCVHWM=0"),
            ((nonzero_sender, nonzero_receiver), "1", "success", ""),
            ((zero_sender,), "0", "fail", "one SOCKET_OPTIONS row"),
            ((zero_sender, zero_sender), "0", "fail", "one SOCKET_OPTIONS row"),
        )
        stdout = "\n".join(
            f"RESULT,current,PAIR,tcp,64,{metric},1" for metric in RC.REQUIRED_RESULT_METRICS
        )
        for rows, override, status, reason in cases:
            with self.subTest(rows=rows, override=override):
                with EnvPatch({"PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES": override}):
                    with patch.object(RC, "run_command_with_metrics", return_value={
                        "stdout": stdout, "stderr": "\n".join(rows), "returncode": 0,
                    }):
                        outcome = RC.run_single_test(
                            "build", "lib", "perf_pair", "current", "PAIR", "tcp", 64, 3, False
                        )
                self.assertEqual(outcome.status, status)
                self.assertIn(reason, outcome.reason or "")
                self.assertEqual(len(outcome.socket_options), len(rows))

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

    def test_failure_case_log_keeps_case_and_stderr_lines(self):
        self.assertEqual(
            RC.failure_case_log_lines(
                "DEALER_ROUTER_REQREP",
                "tcp",
                64,
                2,
                "requester fatal\nshutdown failed\n",
            ),
            [
                "- DEALER_ROUTER_REQREP current tcp 64B run#2 stderr:",
                "    requester fatal",
                "    shutdown failed",
            ],
        )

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

    def test_single_throughput_unit_matches_pattern_direction(self):
        # PERF_SINGLE_TEST_POLICY.md § 6.1: one-way patterns report Kmsg/s and
        # request/reply patterns report Kops/s.
        for pattern in ("PAIR", "DEALER_ROUTER", "ROUTER_ROUTER"):
            self.assertEqual(RC.pattern_direction_label(pattern), "one-way")
            self.assertTrue(RC.format_throughput(pattern, 1234.0).endswith("Kmsg/s"))
        for pattern in ("DEALER_ROUTER_REQREP", "ROUTER_ROUTER_REQREP"):
            self.assertEqual(RC.pattern_direction_label(pattern), "request/reply")
            self.assertTrue(RC.format_throughput(pattern, 1234.0).endswith("Kops/s"))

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
        old_run_single_test = RC.run_single_test
        old_msg_sizes_for_pattern = RC.msg_sizes_for_pattern
        old_select_transports = RC.select_transports
        old_parse_args = RC.parse_args
        old_collect_missing_patterns = RC.collect_missing_patterns
        old_open = builtins.open
        old_makedirs = RC.os.makedirs
        old_stdout = RC.sys.stdout
        old_stderr = RC.sys.stderr
        old_build_result_filename = RC.build_result_filename
        old_single_result_dir = RC.single_result_dir
        old_print_effective_options = RC.print_effective_options
        calls = []

        class DummyFile:
            def write(self, _data):
                return 0

            def flush(self):
                return None

            def close(self):
                return None

        try:
            args = type(
                "Args",
                (),
                {
                    "pattern": "PAIR",
                    "runs": 1,
                    "duration": None,
                    "build_dir": "",
                    "pin_cpu": False,
                    "results_dir": "/tmp/ignored",
                    "results_tag": "",
                    "result_file": "",
                    "recv": "recv",
                },
            )()
            RC.run_single_test = lambda build_dir, current_lib_dir, binary_name, lib_name, pattern, transport, size, timeout_sec, pin_cpu: (
                calls.append((binary_name, pattern, transport, size))
                or RC.RunOutcome(
                    status="success",
                    throughput=1.0,
                    bandwidth=1.0,
                    latency=1.0,
                    latency_p95=1.0,
                    latency_p99=1.0,
                )
            )
            RC.msg_sizes_for_pattern = lambda pattern: [64, 256]
            RC.select_transports = lambda pattern: ["tcp"]
            RC.parse_args = lambda: args
            RC.collect_missing_patterns = lambda *args, **kwargs: []
            builtins.open = lambda *args, **kwargs: DummyFile()
            RC.os.makedirs = lambda *args, **kwargs: None
            RC.build_result_filename = lambda mode, tag="": "dummy.txt"
            RC.single_result_dir = lambda root: root
            RC.print_effective_options = lambda *args, **kwargs: None

            rc = RC.main()

            self.assertEqual(rc, 0)
            self.assertEqual(
                calls,
                [
                    ("perf_pair", "PAIR", "tcp", 64),
                    ("perf_pair", "PAIR", "tcp", 256),
                ],
            )
        finally:
            RC.run_single_test = old_run_single_test
            RC.msg_sizes_for_pattern = old_msg_sizes_for_pattern
            RC.select_transports = old_select_transports
            RC.parse_args = old_parse_args
            RC.collect_missing_patterns = old_collect_missing_patterns
            builtins.open = old_open
            RC.os.makedirs = old_makedirs
            RC.sys.stdout = old_stdout
            RC.sys.stderr = old_stderr
            RC.build_result_filename = old_build_result_filename
            RC.single_result_dir = old_single_result_dir
            RC.print_effective_options = old_print_effective_options

    def test_single_transport_cooldown_runs_only_between_transports(self):
        old_run_single_test = RC.run_single_test
        old_msg_sizes_for_pattern = RC.msg_sizes_for_pattern
        old_select_transports = RC.select_transports
        old_parse_args = RC.parse_args
        old_collect_missing_patterns = RC.collect_missing_patterns
        old_open = builtins.open
        old_makedirs = RC.os.makedirs
        old_stdout = RC.sys.stdout
        old_stderr = RC.sys.stderr
        old_build_result_filename = RC.build_result_filename
        old_single_result_dir = RC.single_result_dir
        old_print_effective_options = RC.print_effective_options
        old_sleep = RC.time.sleep
        old_env = os.environ.copy()
        calls = []
        sleeps = []

        class DummyFile:
            def write(self, _data):
                return 0

            def flush(self):
                return None

            def close(self):
                return None

        try:
            args = type(
                "Args",
                (),
                {
                    "pattern": "PAIR",
                    "runs": 1,
                    "duration": None,
                    "build_dir": "",
                    "pin_cpu": False,
                    "results_dir": "/tmp/ignored",
                    "results_tag": "",
                    "result_file": "",
                    "recv": "recv",
                },
            )()
            os.environ["PERF_TRANSPORT_TRANSITION_MS"] = "23"
            RC.run_single_test = lambda build_dir, current_lib_dir, binary_name, lib_name, pattern, transport, size, timeout_sec, pin_cpu: (
                calls.append((binary_name, pattern, transport, size))
                or RC.RunOutcome(
                    status="success",
                    throughput=1.0,
                    bandwidth=1.0,
                    latency=1.0,
                    latency_p95=1.0,
                    latency_p99=1.0,
                )
            )
            RC.msg_sizes_for_pattern = lambda pattern: [64]
            RC.select_transports = lambda pattern: ["tcp", "tls", "ws"]
            RC.parse_args = lambda: args
            RC.collect_missing_patterns = lambda *args, **kwargs: []
            builtins.open = lambda *args, **kwargs: DummyFile()
            RC.os.makedirs = lambda *args, **kwargs: None
            RC.build_result_filename = lambda mode, tag="": "dummy.txt"
            RC.single_result_dir = lambda root: root
            RC.print_effective_options = lambda *args, **kwargs: None
            RC.time.sleep = lambda seconds: sleeps.append(seconds)

            rc = RC.main()

            self.assertEqual(rc, 0)
            self.assertEqual(
                calls,
                [
                    ("perf_pair", "PAIR", "tcp", 64),
                    ("perf_pair", "PAIR", "tls", 64),
                    ("perf_pair", "PAIR", "ws", 64),
                ],
            )
            self.assertEqual(sleeps, [0.023, 0.023])
        finally:
            RC.run_single_test = old_run_single_test
            RC.msg_sizes_for_pattern = old_msg_sizes_for_pattern
            RC.select_transports = old_select_transports
            RC.parse_args = old_parse_args
            RC.collect_missing_patterns = old_collect_missing_patterns
            builtins.open = old_open
            RC.os.makedirs = old_makedirs
            RC.sys.stdout = old_stdout
            RC.sys.stderr = old_stderr
            RC.build_result_filename = old_build_result_filename
            RC.single_result_dir = old_single_result_dir
            RC.print_effective_options = old_print_effective_options
            RC.time.sleep = old_sleep
            os.environ.clear()
            os.environ.update(old_env)

    def test_single_transport_cooldown_extends_before_inproc_after_websocket(self):
        old_run_single_test = RC.run_single_test
        old_msg_sizes_for_pattern = RC.msg_sizes_for_pattern
        old_select_transports = RC.select_transports
        old_parse_args = RC.parse_args
        old_collect_missing_patterns = RC.collect_missing_patterns
        old_open = builtins.open
        old_makedirs = RC.os.makedirs
        old_stdout = RC.sys.stdout
        old_stderr = RC.sys.stderr
        old_build_result_filename = RC.build_result_filename
        old_single_result_dir = RC.single_result_dir
        old_print_effective_options = RC.print_effective_options
        old_sleep = RC.time.sleep
        old_env = os.environ.copy()
        sleeps = []

        class DummyFile:
            def write(self, _data):
                return 0

            def flush(self):
                return None

            def close(self):
                return None

        try:
            args = type(
                "Args",
                (),
                {
                    "pattern": "PAIR",
                    "runs": 1,
                    "duration": None,
                    "build_dir": "",
                    "pin_cpu": False,
                    "results_dir": "/tmp/ignored",
                    "results_tag": "",
                    "result_file": "",
                    "recv": "recv",
                },
            )()
            os.environ["PERF_TRANSPORT_TRANSITION_MS"] = "23"
            RC.run_single_test = lambda build_dir, current_lib_dir, binary_name, lib_name, pattern, transport, size, timeout_sec, pin_cpu: (
                RC.RunOutcome(
                    status="success",
                    throughput=1.0,
                    bandwidth=1.0,
                    latency=1.0,
                    latency_p95=1.0,
                    latency_p99=1.0,
                )
            )
            RC.msg_sizes_for_pattern = lambda pattern: [64]
            RC.select_transports = lambda pattern: ["wss", "inproc"]
            RC.parse_args = lambda: args
            RC.collect_missing_patterns = lambda *args, **kwargs: []
            builtins.open = lambda *args, **kwargs: DummyFile()
            RC.os.makedirs = lambda *args, **kwargs: None
            RC.build_result_filename = lambda mode, tag="": "dummy.txt"
            RC.single_result_dir = lambda root: root
            RC.print_effective_options = lambda *args, **kwargs: None
            RC.time.sleep = lambda seconds: sleeps.append(seconds)

            rc = RC.main()

            self.assertEqual(rc, 0)
            self.assertEqual(sleeps, [30.0])
        finally:
            RC.run_single_test = old_run_single_test
            RC.msg_sizes_for_pattern = old_msg_sizes_for_pattern
            RC.select_transports = old_select_transports
            RC.parse_args = old_parse_args
            RC.collect_missing_patterns = old_collect_missing_patterns
            builtins.open = old_open
            RC.os.makedirs = old_makedirs
            RC.sys.stdout = old_stdout
            RC.sys.stderr = old_stderr
            RC.build_result_filename = old_build_result_filename
            RC.single_result_dir = old_single_result_dir
            RC.print_effective_options = old_print_effective_options
            RC.time.sleep = old_sleep
            os.environ.clear()
            os.environ.update(old_env)


if __name__ == "__main__":
    unittest.main()
