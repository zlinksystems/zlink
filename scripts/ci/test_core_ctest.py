#!/usr/bin/env python3
"""core-ctest.py against a small stand-in for ctest."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("core-ctest.py")
spec = importlib.util.spec_from_file_location("core_ctest", SCRIPT)
core_ctest = importlib.util.module_from_spec(spec)
spec.loader.exec_module(core_ctest)

# Knows -L, -R, -E and --show-only=json-v1. calls.txt gets the arguments of every run.
FAKE_CTEST = '''
import json, re, sys
from pathlib import Path
folder, arguments = Path(__file__).parent, sys.argv[1:]
value = lambda name: arguments[arguments.index(name) + 1] if name in arguments else None
tests = json.loads((folder / "tests.json").read_text())
if value("-L"):
    tests = {name: test for name, test in tests.items() if test["label"] == value("-L")}
print("Internal ctest changing into directory: build")
if "--show-only=json-v1" in arguments:
    print(json.dumps({"tests": [{"name": name} for name in tests]}))
    sys.exit()
with (folder / "calls.txt").open("a") as calls:
    calls.write(json.dumps(arguments) + "\\n")
tests = {name: test for name, test in tests.items()
         if re.search(value("-R") or "", name) and not (value("-E") and re.search(value("-E"), name))}
failed = [name for name, test in tests.items() if not test["passes"]]
started = [name for name, test in tests.items() if not test.get("disabled")]
print(f"{100 if not failed else 50}% tests passed, {len(failed)} tests failed out of {len(started)}")
for name, test in tests.items():
    if test.get("disabled"):
        print(f"\\t  1 - {name} (Disabled)")
    if test.get("skipped"):
        print(f"\\t  1 - {name} (Skipped)")
sys.exit(8 if failed else 0)
'''
EXCLUSIONS = '''# comment
windows test_broken #1 fails broken reason
windows test_flaky  #2 flaky flaky reason
macos   test_elsewhere #3 flaky another platform
'''
ARGUMENTS = ["--test-dir", "build", "-C", "Release", "--parallel", "4", "--timeout", "120", "--no-tests=error"]


class CoreCtestTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        (self.folder / "ctest.py").write_text(FAKE_CTEST)
        (self.folder / "exclusions.txt").write_text(EXCLUSIONS)
        self.tests = {name: {"passes": True, "label": "parallel-safe"} for name in ("test_a", "test_a_flaky", "test_flaky")}
        self.tests["test_broken"] = {"passes": False, "label": "serial"}

    def run_script(self, *arguments):
        (self.folder / "tests.json").write_text(json.dumps(self.tests))
        code = ("import runpy, sys; module = runpy.run_path(sys.argv[1]); "
                "module['CTEST'][:] = [sys.executable, sys.argv[2]]; sys.exit(module['main'](sys.argv[3:]))")
        result = subprocess.run(
            [sys.executable, "-c", code, str(SCRIPT), str(self.folder / "ctest.py"),
             "--os", "windows", "--exclusions", str(self.folder / "exclusions.txt"), *arguments],
            capture_output=True, text=True)
        calls = self.folder / "calls.txt"
        lines = calls.read_text().splitlines() if calls.exists() else []
        return result.returncode, result.stdout + result.stderr, [json.loads(line) for line in lines]

    def test_named_tests_are_left_out_and_reported(self):
        code, output, calls = self.run_script(*ARGUMENTS)
        self.assertEqual(0, code, output)
        self.assertEqual([[*ARGUMENTS, "-R", "^test_broken$"],
                          [*ARGUMENTS, "-E", "^(test_broken|test_flaky)$"]], calls)
        self.assertIn("Core tests on windows: 2 ran, 0 skipped, 2 left out", output)
        self.assertIn("test_broken (#1, fails): broken reason", output)
        self.assertIn("test_flaky (#2, flaky): flaky reason", output)

    def test_ordinary_failure_keeps_the_ctest_exit_code(self):
        self.tests["test_a"]["passes"] = False
        self.assertEqual(8, self.run_script(*ARGUMENTS)[0])

    def test_missing_name_fails_before_any_test_runs(self):
        del self.tests["test_flaky"]
        code, output, calls = self.run_script(*ARGUMENTS)
        self.assertEqual((1, []), (code, calls))
        self.assertRegex(output, "do not exist on windows: test_flaky\\.")

    def test_passing_test_of_kind_fails_is_an_error(self):
        self.tests["test_broken"]["passes"] = True
        code, output, calls = self.run_script(*ARGUMENTS)
        self.assertEqual((1, 2), (code, len(calls)))
        self.assertRegex(output, "test_broken passes now. Delete its line .* or change it to flaky")

    def test_skipped_test_of_kind_fails_is_an_error(self):
        self.tests["test_broken"].update(passes=True, skipped=True)
        code, output, _ = self.run_script(*ARGUMENTS)
        self.assertEqual(1, code)
        self.assertIn("test_broken did not run", output)
        self.assertNotIn("passes now", output)

    def test_skipped_tests_are_counted_and_named(self):
        self.tests["test_a"]["skipped"] = True
        code, output, _ = self.run_script(*ARGUMENTS)
        self.assertEqual(0, code, output)
        self.assertIn("Core tests on windows: 1 ran, 1 skipped, 2 left out", output)
        self.assertIn("skipped: test_a (Skipped)", output)

    def test_run_that_only_skips_is_an_error(self):
        for name in ("test_a", "test_a_flaky"):
            self.tests[name]["skipped"] = True
        code, output, _ = self.run_script(*ARGUMENTS)
        self.assertEqual(1, code)
        self.assertIn("no test ran", output)

    def test_dot_in_a_name_stands_for_itself(self):
        (self.folder / "exclusions.txt").write_text("windows test.case #1 fails reason\n")
        self.tests = {"test.case": {"passes": False, "label": "serial"}, "test_case": {"passes": True, "label": "serial"}}
        code, output, calls = self.run_script(*ARGUMENTS)
        self.assertEqual(0, code, output)
        self.assertEqual([["-R", "^test\\.case$"], ["-E", "^(test\\.case)$"]], [call[-2:] for call in calls])
        self.assertIn("1 ran, 0 skipped, 1 left out", output)

    def test_changed_label_leaves_no_test_out(self):
        self.tests["test_a"]["label"] = "contract"
        code, output, _ = self.run_script(*ARGUMENTS)
        self.assertEqual(0, code, output)
        self.assertIn("2 ran, 0 skipped, 2 left out of 4 registered", output)

    def test_label_filter_that_leaves_a_test_out_is_an_error(self):
        self.tests["test_broken"]["label"] = "parallel-safe"
        self.assertEqual(0, self.run_script(*ARGUMENTS, "-L", "parallel-safe")[0])
        self.tests["test_a"]["label"] = "contract"
        code, output, _ = self.run_script(*ARGUMENTS, "-L", "parallel-safe")
        self.assertEqual(1, code)
        self.assertIn("ERROR: 1 of 4 registered tests did not start: test_a. ", output)

    def test_disabled_test_is_an_error(self):
        self.tests["test_a"]["disabled"] = True
        code, output, _ = self.run_script(*ARGUMENTS)
        self.assertEqual(1, code)
        self.assertIn("skipped: test_a (Disabled)", output)
        self.assertIn("ERROR: 1 of 4 registered tests did not start: test_a (Disabled). ", output)

    def test_name_filters_of_the_caller_are_refused(self):
        self.assertEqual((2, []), self.run_script(*ARGUMENTS, "-E", "test_a")[::2])

    def test_malformed_line_is_refused(self):
        (self.folder / "exclusions.txt").write_text("windows test_a #1 sometimes reason\n")
        code, output, _ = self.run_script(*ARGUMENTS)
        self.assertEqual(1, code)
        self.assertIn("exclusions.txt:1: expected", output)

    def test_repository_list_is_well_formed(self):
        self.assertTrue(core_ctest.read_exclusions(core_ctest.EXCLUSIONS))


if __name__ == "__main__":
    unittest.main()
