import json
from pathlib import Path
import signal
import sys
import tempfile
import time
import unittest

TESTS_DIR = Path(__file__).resolve().parent
RUNNER_DIR = TESTS_DIR.parent / "runner"
if str(RUNNER_DIR) not in sys.path:
    sys.path.insert(0, str(RUNNER_DIR))

import runner
from results import BOUNDS, aggregate, write_json


def _histogram(samples: dict[int, int]) -> dict:
    counts = ["0"] * len(BOUNDS)
    for bucket, count in samples.items():
        counts[bucket] = str(count)
    return {
        "unit": "ms",
        "ticksUnit": "ns",
        "bounds": BOUNDS.copy(),
        "counts": counts,
        "overflow": "0",
        "count": str(sum(samples.values())),
        "sumNs": str(sum(int(BOUNDS[b] * 1e6) * n for b, n in samples.items())),
        "maxNs": str(int(BOUNDS[max(samples)] * 1e6)) if samples else None,
        "percentileMethod": "nearest-rank-bucket-upper-bound-capped-by-max",
    }


def _sample_config() -> dict:
    return {
        "language": "dotnet",
        "runId": "r-shutdown",
        "cellId": "c-shutdown",
        "configHash": "h-shutdown",
        "scenario": "session-echo-only",
        "workload": {"payloadSize": 1},
        "topology": None,
    }


def _write_server_original(cell: Path, config: dict, pid: int, filename: str = "server-session-0.json") -> None:
    metrics = {
        "messages.sent": "1",
        "messages.completed": "1",
        "messages.failed": "0",
        "messages.timeout": "0",
        "messages.cancelled": "0",
        "messages.inflightAtEnd": "0",
        "errors.byKind": {},
        "errors.harness": {},
        "errors.language": {},
        "throughput.messagesPerSec": 1.0,
        "throughput.megabytesPerSec": 0.0,
    }
    for direction in ("request", "send", "reply", "event"):
        metrics["applicationMessages." + direction] = "0"
        metrics["applicationPayloadBytes." + direction] = "0"
    original = {
        "schemaVersion": 2,
        **{key: config[key] for key in ("runId", "cellId", "configHash")},
        "role": "session",
        "roleInstance": 0,
        "resetSeq": "1",
        "phase": "complete",
        "window": {"startTicks": "0", "endTicks": "1000000000", "measuredSeconds": 1.0},
        "metrics": metrics,
        "histograms": {"latencyMs": _histogram({0: 1})},
        "nullReasons": {},
        "provenance": {"pid": pid},
        "clock": {},
    }
    write_json(cell / filename, original)


class ShutdownDeadlineTests(unittest.TestCase):
    def test_default_shutdown_timeout_derives_from_spec_deadline(self):
        self.assertEqual(runner.SPEC_DEFAULT_SHUTDOWN_DEADLINE_SECONDS, 30.0)
        self.assertGreater(runner.SHUTDOWN_CLEANUP_MARGIN_SECONDS, 0.0)
        self.assertEqual(
            runner.PROCESS_SHUTDOWN_TIMEOUT_SECONDS,
            runner.SPEC_DEFAULT_SHUTDOWN_DEADLINE_SECONDS + runner.SHUTDOWN_CLEANUP_MARGIN_SECONDS,
        )
        with tempfile.TemporaryDirectory() as directory:
            owner = runner.OwnedProcesses(Path(directory), None)
            self.assertEqual(owner.shutdown_timeout_seconds, runner.PROCESS_SHUTDOWN_TIMEOUT_SECONDS)

    @unittest.skipUnless(sys.platform != "win32", "SIGTERM handler timing test requires POSIX signals")
    def test_cleanup_records_shutdown_duration_in_cleanup_result_and_summary(self):
        script = (
            "import pathlib, signal, sys, time\n"
            "ready = pathlib.Path(sys.argv[1])\n"
            "def on_term(*_):\n"
            "    time.sleep(0.15)\n"
            "    sys.exit(0)\n"
            "signal.signal(signal.SIGTERM, on_term)\n"
            "ready.touch()\n"
            "time.sleep(30)\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            cell = Path(directory)
            (cell / "logs").mkdir()
            (cell / "tmp").mkdir()
            owner = runner.OwnedProcesses(cell, None, shutdown_timeout_seconds=5.0)
            ready = cell / "tmp" / "ready"
            process = owner.start("server-session-0", [sys.executable, "-c", script, str(ready)])
            deadline = time.monotonic() + 5
            while not ready.exists() and time.monotonic() < deadline:
                self.assertIsNone(process.poll(), "process exited before becoming ready")
                time.sleep(0.01)
            self.assertTrue(ready.exists())

            issues = owner.cleanup()
            self.assertFalse(issues)
            config = _sample_config()
            _write_server_original(cell, config, process.pid)
            result = aggregate(cell, config, [], ["server-session-0.json"], issues, ["server-session-0.json"])
            self.assertEqual(result["status"], "valid")

            cleanup = json.loads((cell / "cleanup.json").read_text(encoding="utf-8"))
            self.assertEqual(cleanup["shutdownTimeoutSeconds"], 5.0)
            entry = cleanup["ownedProcesses"][0]
            self.assertFalse(entry["killed"])
            self.assertIsInstance(entry["shutdownDurationMs"], (int, float))
            self.assertGreaterEqual(entry["shutdownDurationMs"], 100.0)
            self.assertLess(entry["shutdownDurationMs"], 5000.0)

            self.assertEqual(result["processes"][0]["shutdownDurationMs"], entry["shutdownDurationMs"])
            summary = json.loads((cell / "summary.json").read_text(encoding="utf-8"))
            self.assertEqual(summary["processes"][0]["shutdownDurationMs"], entry["shutdownDurationMs"])

    @unittest.skipUnless(sys.platform != "win32", "SIGTERM ignore timeout test requires POSIX signals")
    def test_cleanup_kills_records_hang_and_marks_invalid_after_shutdown_deadline(self):
        script = (
            "import pathlib, signal, sys, time\n"
            "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
            "pathlib.Path(sys.argv[1]).touch()\n"
            "time.sleep(60)\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            cell = Path(directory)
            (cell / "logs").mkdir()
            (cell / "tmp").mkdir()
            owner = runner.OwnedProcesses(cell, None, shutdown_timeout_seconds=0.3)
            ready = cell / "tmp" / "ready"
            process = owner.start("server-session-0", [sys.executable, "-c", script, str(ready)])
            deadline = time.monotonic() + 5
            while not ready.exists() and time.monotonic() < deadline:
                self.assertIsNone(process.poll(), "process exited before becoming ready")
                time.sleep(0.01)
            self.assertTrue(ready.exists())

            issues = owner.cleanup()
            self.assertEqual([issue["code"] for issue in issues], ["OwnedProcessFailure"])
            config = _sample_config()
            _write_server_original(cell, config, process.pid)
            result = aggregate(cell, config, [], ["server-session-0.json"], issues, ["server-session-0.json"])
            self.assertEqual(result["status"], "invalid")

            hang_log = cell / "logs" / "server-session-0-hang.txt"
            self.assertTrue(hang_log.exists())
            cleanup = json.loads((cell / "cleanup.json").read_text(encoding="utf-8"))
            self.assertEqual(cleanup["shutdownTimeoutSeconds"], 0.3)
            entry = cleanup["ownedProcesses"][0]
            self.assertTrue(entry["killed"])
            self.assertEqual(entry["exitCode"], -signal.SIGKILL)
            self.assertIsInstance(entry["shutdownDurationMs"], (int, float))
            self.assertGreaterEqual(entry["shutdownDurationMs"], 250.0)
            self.assertEqual(result["processes"][0]["shutdownDurationMs"], entry["shutdownDurationMs"])
            summary = json.loads((cell / "summary.json").read_text(encoding="utf-8"))
            self.assertEqual(summary["processes"][0]["shutdownDurationMs"], entry["shutdownDurationMs"])

    def test_node_server_application_has_no_forced_exit_timer(self):
        source = (
            TESTS_DIR.parents[1]
            / "languages"
            / "node"
            / "perf"
            / "server-support"
            / "server-application.ts"
        ).read_text(encoding="utf-8")
        self.assertNotIn("setTimeout(() => process.exit(", source)
        self.assertIn("app.close()", source)


if __name__ == "__main__":
    unittest.main()
