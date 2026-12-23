#!/usr/bin/env python3
"""Tests for per-role cpuset parsing, taskset command wrapping, and /proc affinity checks."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[3]
RUNNER_DIR = ROOT / "framework/perf/runner"
COMPARISON_DIR = ROOT / "bindings/perf/comparison"
sys.path.insert(0, str(RUNNER_DIR))
sys.path.insert(1, str(COMPARISON_DIR))

import cpuset  # noqa: E402
import runner  # noqa: E402
import run_cell  # noqa: E402


def _write_fake_status(proc_root: Path, pid: int, allowed_list: str) -> None:
    status_dir = proc_root / str(pid)
    status_dir.mkdir(parents=True, exist_ok=True)
    (status_dir / "status").write_text(
        f"Name:\tfake\nPid:\t{pid}\nCpus_allowed_list:\t{allowed_list}\n",
        encoding="utf-8",
    )


class _FakeStdout:
    def __init__(self, line: bytes) -> None:
        self._line = line

    def fileno(self) -> int:
        return 0

    def readline(self) -> bytes:
        line, self._line = self._line, b""
        return line


class _FakePopen:
    def __init__(self, command, **kwargs) -> None:
        self.command = list(command)
        self.kwargs = kwargs
        self.pid = kwargs.get("_fake_pid", 12345)
        self.returncode = None

    def poll(self):
        return self.returncode

    def terminate(self):
        self.returncode = 0

    def kill(self):
        self.returncode = -9

    def wait(self, timeout=None):
        if self.returncode is None:
            self.returncode = 0
        return self.returncode

    def communicate(self, input=None, timeout=None):
        self.returncode = 0
        return b"{}", b""


class TestCpusetModule(unittest.TestCase):
    def test_parse_valid(self):
        self.assertEqual(
            cpuset.parse_role_cpusets("source=8,9;target=10,11;other=13,14"),
            {"source": "8-9", "target": "10-11", "other": "13-14"},
        )
        self.assertEqual(
            cpuset.parse_role_cpusets(" source = 8-9 ; target = 10, 12 "),
            {"source": "8-9", "target": "10,12"},
        )

    def test_parse_empty(self):
        self.assertEqual(cpuset.parse_role_cpusets(None), {})
        self.assertEqual(cpuset.parse_role_cpusets(""), {})
        self.assertEqual(cpuset.parse_role_cpusets("   "), {})

    def test_parse_invalid(self):
        for bad in (
            "source",
            "unknown=8,9",
            "source=abc",
            "source=9-8",
            "source=8,9;source=10,11",
            "source=",
            ";;;",
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    cpuset.parse_role_cpusets(bad)

    def test_configured_table_without_the_role_fails(self):
        # No silent fallback to another role's CPUs when the table is set but misses a role.
        with self.assertRaises(ValueError):
            cpuset.taskset_command(["/bin/echo"], "target", {"source": "8-9"})
        self.assertEqual(cpuset.taskset_command(["/bin/echo"], "target", {}), ["/bin/echo"])

    def test_taskset_command(self):
        mapping = {"source": "8-9", "target": "10-11", "other": "13-14"}
        self.assertEqual(
            cpuset.taskset_command(["/bin/echo", "hi"], "source", mapping),
            ["taskset", "-c", "8-9", "/bin/echo", "hi"],
        )
        self.assertEqual(
            cpuset.taskset_command(["/bin/echo", "hi"], "target", mapping),
            ["taskset", "-c", "10-11", "/bin/echo", "hi"],
        )
        self.assertEqual(
            cpuset.taskset_command(["/bin/echo", "hi"], "other", mapping),
            ["taskset", "-c", "13-14", "/bin/echo", "hi"],
        )
        self.assertEqual(
            cpuset.taskset_command(["/bin/echo", "hi"], "source", {}),
            ["/bin/echo", "hi"],
        )


class TestRunnerCpusetIntegration(unittest.TestCase):
    def test_framework_runner_attaches_taskset_and_records_affinity(self):
        with tempfile.TemporaryDirectory() as tmp:
            cell = Path(tmp) / "cell"
            (cell / "logs").mkdir(parents=True)
            (cell / "tmp").mkdir(parents=True)
            proc_root = Path(tmp) / "proc"
            _write_fake_status(proc_root, 4001, "8-9")
            _write_fake_status(proc_root, 4002, "10-11")
            _write_fake_status(proc_root, 4003, "13-14")
            pids = iter([4001, 4002, 4003])
            launched = []

            def fake_popen(cmd, **kwargs):
                proc = _FakePopen(cmd, _fake_pid=next(pids), **kwargs)
                launched.append(proc.command)
                return proc

            owned = runner.OwnedProcesses(cell, None)
            with (
                mock.patch.dict(os.environ, {"ZLINK_PERF_ROLE_CPUSETS": "source=8,9;target=10,11;other=13,14"}),
                mock.patch.object(runner.subprocess, "Popen", side_effect=fake_popen),
                mock.patch.object(cpuset, "PROC_ROOT", proc_root),
            ):
                owned.start("server-channel-0", ["/bin/srv"], cpuset_role="source")
                owned.start("server-channel-1", ["/bin/srv"], cpuset_role="target")
                owned.start("client-0", ["/bin/cli"], cpuset_role="other")
            for log in owned.logs:
                log.close()

            self.assertEqual(launched[0][:3], ["taskset", "-c", "8-9"])
            self.assertEqual(launched[1][:3], ["taskset", "-c", "10-11"])
            self.assertEqual(launched[2][:3], ["taskset", "-c", "13-14"])

            rec0 = json.loads((cell / "tmp/server-channel-0-process.json").read_text(encoding="utf-8"))
            self.assertEqual(rec0["cpusAllowedList"], "8-9")
            self.assertEqual(rec0["cpusetRole"], "source")
            self.assertEqual(rec0["expectedCpuset"], "8-9")

    def test_framework_runner_fails_on_affinity_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            cell = Path(tmp) / "cell"
            (cell / "logs").mkdir(parents=True)
            (cell / "tmp").mkdir(parents=True)
            proc_root = Path(tmp) / "proc"
            _write_fake_status(proc_root, 4010, "0-7")

            def fake_popen(cmd, **kwargs):
                return _FakePopen(cmd, _fake_pid=4010, **kwargs)

            owned = runner.OwnedProcesses(cell, None)
            with (
                mock.patch.dict(os.environ, {"ZLINK_PERF_ROLE_CPUSETS": "source=8,9;target=10,11;other=13,14"}),
                mock.patch.object(runner.subprocess, "Popen", side_effect=fake_popen),
                mock.patch.object(cpuset, "PROC_ROOT", proc_root),
            ):
                with self.assertRaises(RuntimeError) as ctx:
                    owned.start("server-channel-0", ["/bin/srv"], cpuset_role="source")
            for log in owned.logs:
                log.close()

            self.assertIn("Cpus_allowed_list", str(ctx.exception))
            rec = json.loads((cell / "tmp/server-channel-0-process.json").read_text(encoding="utf-8"))
            self.assertEqual(rec["cpusAllowedList"], "0-7")
            self.assertEqual(rec["expectedCpuset"], "8-9")

    def test_binding_run_cell_attaches_taskset_and_records_affinity(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            proc_root = root / "proc"
            _write_fake_status(proc_root, 5001, "10-11")
            _write_fake_status(proc_root, 5002, "8-9")
            launcher = root / "launcher"
            launcher.write_text("#!/bin/sh\n", encoding="utf-8")
            out = root / "binding.json"
            source_art = root / "binding.json.source.json"
            target_art = root / "binding.json.target.json"
            args = mock.MagicMock(
                language="cpp",
                launcher=launcher,
                peer_binary=launcher,
                mode="send",
                target_handling=None,
                payload_size=1024,
                concurrency=4,
                warmup_seconds=1,
                duration_seconds=1,
                run_id="run-1",
                cell_id="cell-1",
                output=out,
            )
            pids = iter([5001, 5002])
            launched = []

            def fake_popen(cmd, **kwargs):
                pid = next(pids)
                proc = _FakePopen(cmd, _fake_pid=pid, **kwargs)
                proc.stdout = _FakeStdout(json.dumps({"endpoint": "tcp://127.0.0.1:5555"}).encode() + b"\n")
                launched.append(proc.command)
                return proc

            with (
                mock.patch.dict(os.environ, {"ZLINK_PERF_ROLE_CPUSETS": "source=8,9;target=10,11;other=13,14"}),
                mock.patch.object(run_cell.subprocess, "Popen", side_effect=fake_popen),
                mock.patch.object(run_cell, "ready_record", return_value={"endpoint": "tcp://127.0.0.1:5555"}),
                mock.patch.object(run_cell, "runtime_provenance", return_value={"loadedBindingSha256": "x"}),
                mock.patch.object(run_cell, "drain_timeout_ms", return_value=5000),
                mock.patch.object(cpuset, "PROC_ROOT", proc_root),
            ):
                run_cell.run(args, {}, source_art, target_art)

            self.assertEqual(launched[0][:3], ["taskset", "-c", "10-11"])
            self.assertEqual(launched[1][:3], ["taskset", "-c", "8-9"])
            target_rec = json.loads((root / "binding.json.target-process.json").read_text(encoding="utf-8"))
            source_rec = json.loads((root / "binding.json.source-process.json").read_text(encoding="utf-8"))
            self.assertEqual(target_rec["cpusAllowedList"], "10-11")
            self.assertEqual(source_rec["cpusAllowedList"], "8-9")

    def test_binding_run_cell_fails_on_affinity_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            proc_root = root / "proc"
            _write_fake_status(proc_root, 5010, "0-3")
            launcher = root / "launcher"
            launcher.write_text("#!/bin/sh\n", encoding="utf-8")
            out = root / "binding.json"
            source_art = root / "binding.json.source.json"
            target_art = root / "binding.json.target.json"
            args = mock.MagicMock(
                language="cpp",
                launcher=launcher,
                peer_binary=launcher,
                mode="send",
                target_handling=None,
                payload_size=1024,
                concurrency=4,
                warmup_seconds=1,
                duration_seconds=1,
                run_id="run-1",
                cell_id="cell-1",
                output=out,
            )

            def fake_popen(cmd, **kwargs):
                return _FakePopen(cmd, _fake_pid=5010, **kwargs)

            with (
                mock.patch.dict(os.environ, {"ZLINK_PERF_ROLE_CPUSETS": "source=8,9;target=10,11;other=13,14"}),
                mock.patch.object(run_cell.subprocess, "Popen", side_effect=fake_popen),
                mock.patch.object(run_cell, "drain_timeout_ms", return_value=5000),
                mock.patch.object(run_cell.os, "killpg"),
                mock.patch.object(cpuset, "PROC_ROOT", proc_root),
            ):
                with self.assertRaises(RuntimeError) as ctx:
                    run_cell.run(args, {}, source_art, target_art)

            self.assertIn("Cpus_allowed_list", str(ctx.exception))
            self.assertTrue((root / "binding.json.failed.artifact.json").is_file())
            target_rec = json.loads((root / "binding.json.target-process.json").read_text(encoding="utf-8"))
            self.assertEqual(target_rec["cpusAllowedList"], "0-3")
            self.assertEqual(target_rec["expectedCpuset"], "10-11")


if __name__ == "__main__":
    unittest.main()
