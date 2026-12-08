import importlib.util
import os
import subprocess
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[1]
PERF_DIR = ROOT / "perf"
METRICS_PATH = PERF_DIR / "perf_metrics.py"
METRICS_SPEC = importlib.util.spec_from_file_location("python_perf_metrics", METRICS_PATH)
METRICS = importlib.util.module_from_spec(METRICS_SPEC)
assert METRICS_SPEC and METRICS_SPEC.loader
METRICS_SPEC.loader.exec_module(METRICS)


class PerfRunnerTests(unittest.TestCase):
    def test_reference_result_fields_do_not_enter_metric_rows(self):
        rows = METRICS.parse_result_lines(
            "\n".join(
                (
                    "RESULT,current,PUBSUB,tcp,256,throughput,1000",
                    "REFERENCE,current,PUBSUB,tcp,256,latency_ref_p50,1.2",
                    "REFERENCE,current,PUBSUB,tcp,256,latency_ref_p99,4.2",
                    "REFERENCE,current,PUBSUB,tcp,256,inflight_floor,8",
                    "REFERENCE,current,PUBSUB,tcp,256,inflight_floor_ms,0.8",
                    "REFERENCE,current,PUBSUB,tcp,256,sender_late,3",
                )
            )
        )
        self.assertEqual([row["metric"] for row in rows], ["throughput"])

    def test_single_runner_help(self):
        runner = (
            PERF_DIR / "single" / "run_benchmarks.py"
            if sys.platform == "win32"
            else PERF_DIR / "single" / "run_benchmarks.sh"
        )
        result = subprocess.run(
            [sys.executable, str(runner), "--help"]
            if sys.platform == "win32"
            else [str(runner), "--help"],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0)
        self.assertRegex(result.stdout, r"usage: run_benchmarks\.(sh|py)")
        self.assertIn("--msg-sizes", result.stdout)
        self.assertIn("--results-dir", result.stdout)

        self.assertIn("--batch", result.stdout)
        self.assertIn("--hwm", result.stdout)
        self.assertNotIn("--auto-hwm-profile", result.stdout)

    def test_single_runner_rejects_invalid_batch_and_unopted_socket_override(self):
        env = os.environ.copy()
        env.pop("PERF_SINGLE_BATCH", None)
        env.pop("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES", None)
        runner = PERF_DIR / "single" / "run_benchmarks.py"
        for options, expected_error in (
            (["--batch", "0"], "integer greater than zero"),
            (["--hwm", "12"], "manual socket options require"),
        ):
            with self.subTest(options=options):
                result = subprocess.run(
                    [sys.executable, str(runner), *options],
                    cwd=ROOT,
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(result.returncode, 2)
                self.assertIn(expected_error, result.stderr)


@pytest.fixture
def single_runner(monkeypatch):
    path = PERF_DIR / "single" / "run_benchmarks.py"
    spec = importlib.util.spec_from_file_location("python_single_perf_runner", path)
    assert spec and spec.loader
    runner = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, runner)
    spec.loader.exec_module(runner)

    monkeypatch.setattr(runner, "configure_runtime", lambda *_: SimpleNamespace(path="", sha256=""))
    monkeypatch.setattr(runner, "require_binding_runtime", lambda *_: None)
    monkeypatch.delenv("PERF_FAIL_FAST", raising=False)
    return runner


def test_single_runner_ws_inproc_cooldown(single_runner, monkeypatch):
    runner = single_runner
    events = []
    monkeypatch.setattr(runner, "time", SimpleNamespace(perf_counter=lambda: 0, sleep=events.append))

    def run_case(_env, _timeout, _pattern, transport, *_):
        events.append(transport)
        return runner.CaseResult("UNSUPPORTED")

    monkeypatch.setattr(runner, "_run_pattern", run_case)
    argv = ["--pattern", "PAIR", "--msg-sizes", "64", "--smoke", "--transports"]
    for transports, override, expected in (
        ("tcp,ws,inproc", None, ["tcp", 3, "ws", 30, "inproc"]),
        ("wss,inproc", "100", ["wss", 30, "inproc"]),
        ("wss,inproc", "45000", ["wss", 45, "inproc"]),
        ("wss,inproc", "0", ["wss", 30, "inproc"]),
        ("ws,tcp,inproc", "0", ["ws", "tcp", "inproc"]),
        ("ws,tcp,inproc", "100", ["ws", 0.1, "tcp", 0.1, "inproc"]),
    ):
        if override is None:
            monkeypatch.delenv("PERF_TRANSPORT_TRANSITION_MS", raising=False)
        else:
            monkeypatch.setenv("PERF_TRANSPORT_TRANSITION_MS", override)
        events.clear()
        assert runner.main([*argv, transports]) == 0
        assert events == expected


def test_single_runner_renders_metrics_and_keeps_socket_rows_from_failed_runs(
    single_runner, monkeypatch, tmp_path,
):
    runner = single_runner
    output = tmp_path / "report.txt"
    monkeypatch.setenv("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES", "1")
    monkeypatch.delenv("PERF_SINGLE_BATCH", raising=False)
    monkeypatch.delenv("PERF_SINGLE_RCVTIMEO_MS", raising=False)
    monkeypatch.delenv("PERF_SINGLE_TIMEOUT_SECONDS", raising=False)
    observed_runs = []
    real_run = subprocess.run

    def run_child(command, **kwargs):
        if Path(command[1]).name != "perf_pair.py":
            return real_run(command, **kwargs)
        size = int(command[command.index("--msg-size") + 1])
        observed_runs.append(size)
        socket_rows = "SOCKET_OPTIONS,sender,3,4,1024\nSOCKET_OPTIONS,receiver,3,4,1024\n"
        if observed_runs == [64, 256, 64, 256]:
            return subprocess.CompletedProcess(command, 2, "", socket_rows + "child failed, diagnostic\n")
        value = 10 * len(observed_runs)
        metrics = "".join(
            f"RESULT,current,PAIR,tcp,{size},{metric},{value}\n"
            for metric in ("throughput", "bandwidth", "latency", "latency_p95", "latency_p99")
        )
        return subprocess.CompletedProcess(command, 0, metrics, socket_rows)

    monkeypatch.setattr(runner.subprocess, "run", run_child)
    assert runner.main([
        "--pattern", "PAIR", "--transports", "tcp", "--msg-sizes", "64,256",
        "--runs", "2", "--duration", "1", "--smoke", "--output", str(output),
    ]) == 1
    assert observed_runs == [64, 256, 64, 256]
    report = output.read_text(encoding="utf-8")
    assert "- warmup_ms: 1000" in report
    assert "child failed, diagnostic" in report
    assert "- diagnostic: manual socket overrides allowed" in report
    assert "- status: partial" in report
    assert report.index("## Failures") < report.index("## Socket Options") < report.index("## Result Data")
    assert "RESULT,current,PAIR,tcp,64,throughput,20.000" in report
    assert "RESULT,current,PAIR,tcp,256," not in report
    for size in (64, 256):
        for run in (1, 2):
            for role in ("sender", "receiver"):
                assert f"| PAIR | tcp | {size} | {run} | {role} | 3 | 4 | 1024 |" in report
