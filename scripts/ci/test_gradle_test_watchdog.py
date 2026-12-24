"""Checks that the watchdog ends stuck test processes, and only those."""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

WATCHDOG = Path(__file__).resolve().parent / "gradle-test-watchdog.sh"
QUIET = 2


def event(kind, test):
    return f"2026-01-01T00:00:00Z\t{kind}\t[id:{test}]\t{test}()\t\n"


@unittest.skipIf(os.name == "nt", "ends a POSIX process")
class GradleTestWatchdogTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.events = self.root / "module/build/test-events/test"
        self.events.mkdir(parents=True)
        # Stands for a test process: the command below waits for it, as Gradle does.
        self.process = subprocess.Popen(["sleep", "60"])
        self.addCleanup(self.process.wait)
        self.addCleanup(self.process.kill)
        self.log = self.events / f"{self.process.pid}.log"
        self.tool("jstack", 'echo "THREAD DUMP of $2"')
        self.tool("jps", f'echo "1 org.gradle.launcher.GradleMain"; [ ! -e {self.root}/no-process ] && '
                         f"grep -q '^State:.[^ZX]' /proc/{self.process.pid}/status && "
                         f'echo "{self.process.pid} worker.org.gradle.process.internal.worker.GradleWorkerMain"')

    def tool(self, name, body):
        path = self.root / "bin" / name
        path.parent.mkdir(exist_ok=True)
        path.write_text(f"#!/bin/sh\n{body}\n")
        path.chmod(0o755)

    def run_watchdog(self, command):
        return subprocess.run(["bash", str(WATCHDOG), str(QUIET), str(self.root / "dumps"), "bash", "-c", command],
                              cwd=self.root, capture_output=True, text=True, timeout=50,
                              env=dict(os.environ, PATH=f"{self.root / 'bin'}{os.pathsep}{os.environ['PATH']}"))

    def assert_left_alone(self, result):
        self.assertIsNone(self.process.poll())
        self.assertNotIn("STUCK", result.stdout)
        self.assertFalse((self.root / "dumps").exists())

    def assert_ended(self):
        # A zombie still answers "kill -0", so the command looks at the state of the process.
        # Any other state is a live process: one that has just started is running, not sleeping.
        result = self.run_watchdog(f"while grep -q '^State:.[^ZX]' /proc/{self.process.pid}/status; do sleep 0.1; done; exit 3")
        self.assertEqual(3, result.returncode)
        self.assertEqual(-9, self.process.wait(5))
        dump = (self.root / f"dumps/{self.process.pid}.txt").read_text()
        self.assertIn(dump, result.stdout)
        self.assertIn(f"THREAD DUMP of {self.process.pid}", dump)
        return dump

    def test_a_process_stuck_in_a_test_is_dumped_and_ended(self):
        self.log.write_text(event("STARTED", "done") + event("ENDED", "done") + event("STARTED", "stuck"))
        dump = self.assert_ended()
        self.assertIn("stuck()", dump)
        self.assertNotIn("done()", dump)

    def test_a_process_stuck_outside_its_tests_is_ended(self):
        self.assert_ended()

    def test_a_process_that_logs_events_is_left_alone(self):
        self.log.write_text(event("STARTED", "class"))
        line = event("STARTED", "next").strip()
        self.assert_left_alone(self.run_watchdog(f"for i in $(seq {QUIET + 3}); do echo '{line}' >> '{self.log}'; sleep 1; done"))

    def test_a_process_that_just_started_is_left_alone(self):
        (self.root / "no-process").touch()
        self.assert_left_alone(self.run_watchdog(f"sleep {QUIET + 2}; rm no-process; sleep 1"))

    def test_the_status_of_the_command_is_returned(self):
        self.assertEqual(0, self.run_watchdog("exit 0").returncode)
        self.assertEqual(7, self.run_watchdog("exit 7").returncode)


if __name__ == "__main__":
    unittest.main()
