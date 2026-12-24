"""Checks that the CI groups of the Framework Java tests together run every test once."""

import json
import os
import re
import shutil
import subprocess
import tempfile
import unittest
from collections import Counter
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = "scripts/ci/framework-java-test.sh"
RESULTS = REPO / "scripts/ci/framework-java-test-results.ps1"
WORKFLOW = REPO / ".github/workflows/framework-java.yml"
PLATFORMS = ("linux-x64", "win-x64")
CORE_TEST = ":zlink-framework-core:test"


def script(*arguments):
    # shutil.which: on Windows a bare "bash" starts WSL.
    completed = subprocess.run([shutil.which("bash"), SCRIPT, *arguments], cwd=REPO, check=True,
                               capture_output=True, text=True)
    return completed.stdout.splitlines()


def tasks(platform, group):
    lines = [line.split() for line in script("--tasks", platform, group)]
    assert {name for name, _ in lines} == {group}
    return [task for _, task in lines]


def plan(platform, group):
    return dict(line.split("=", 1) for line in script("--plan", platform, group))


def workflow_groups():
    """Returns the groups of a run on one machine and {platform: groups} of a split run."""
    workflow = WORKFLOW.read_text("utf-8")
    lists = re.search(r"^ +group: \$\{\{ fromJSON\(.*'(\[.*?\])' \|\| '(\[.*?\])'\)", workflow, re.M)
    exclude = re.search(r"^( +)exclude:.*\n((?:\1 +.*\n)+)", workflow, re.M)[2]
    excluded = re.findall(r"^ +- target:\n +name: (\S+)\n +group: (\S+)$", exclude, re.M)
    if len(excluded) != exclude.count("- "):
        raise ValueError(f"cannot read every excluded group:\n{exclude}")
    return json.loads(lists[1]), {platform: [group for group in json.loads(lists[2]) if (platform, group) not in excluded]
                                  for platform in PLATFORMS}


class LayoutTest(unittest.TestCase):
    def setUp(self):
        self.single, self.groups = workflow_groups()

    def test_groups_run_every_task_once_and_every_core_shard_once(self):
        for platform in PLATFORMS:
            with self.subTest(platform):
                groups = self.groups[platform]
                everything = tasks(platform, "all")
                self.assertEqual(len(everything), len(set(everything)))
                ran = Counter(task for group in groups for task in tasks(platform, group))
                shards = sorted(plan(platform, group)["shard"] for group in groups)
                self.assertEqual([f"{i}/{len(groups)}" for i in range(len(groups))], shards)
                self.assertEqual(len(groups), ran.pop(CORE_TEST))
                self.assertEqual(Counter(task for task in everything if task != CORE_TEST), ran)
                self.assertEqual([line for group in groups for line in script("--tasks", platform, group)],
                                 script("--tasks", platform))

    def test_each_other_step_runs_in_one_group(self):
        for platform in PLATFORMS:
            with self.subTest(platform):
                plans = [plan(platform, group) for group in self.groups[platform]]
                steps = ["checks", "samples", "save-cache"] + (["contracts"] if platform == "linux-x64" else [])
                for step in steps:
                    self.assertEqual(1, sum(entry[step] == "true" for entry in plans), step)

    def test_services_follow_the_tasks_that_need_them(self):
        needs = {"node": {":zlink-stream-connector:test"},
                 "postgres": {":zlink-framework-locations-postgresql:test", ":zlink-framework-kotlin:contractTest"}}
        for group in self.groups["linux-x64"] + self.single:
            group_tasks = set(tasks("linux-x64", group))
            entry = plan("linux-x64", group)
            for service, users in needs.items():
                self.assertEqual(bool(group_tasks & users), entry[service] == "true", (group, service))

    def test_the_unsplit_run_has_no_shard_and_every_step(self):
        self.assertEqual(["all"], self.single)
        entry = plan("linux-x64", "all")
        self.assertEqual("", entry.pop("shard"))
        self.assertEqual({"true"}, set(entry.values()))


@unittest.skipUnless(shutil.which("pwsh"), "needs PowerShell 7")
class MergeTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def result(self, group, name, skipped=0):
        folder = (self.root / "in" / f"framework-java-results-win-x64-{group}" / "framework/languages/java"
                  / "zlink-framework-core/build/test-results/test")
        folder.mkdir(parents=True, exist_ok=True)
        # Gradle shortens long file names, so the class is only in the XML.
        (folder / f"__TEST-{len(list(folder.iterdir()))}.xml").write_text(
            f'<testsuite name="{name}" tests="2" skipped="{skipped}" failures="0" errors="0" '
            f'timestamp="2026-12-23T04:00:00.000Z" time="1.5"><testcase name="t" classname="{name}"/></testsuite>')

    def merge(self, minimum=1):
        environment = {key: value for key, value in os.environ.items() if key != "GITHUB_STEP_SUMMARY"}
        # -Command: -File passes a list as one string.
        command = (f"& '{RESULTS}' -Mode merge -InputPath '{self.root / 'in'}' -OutputPath '{self.root / 'out'}' "
                   f"-Platform win-x64 -MinimumTests {minimum} -ExpectedTasks 'a {CORE_TEST}', 'b {CORE_TEST}'")
        return subprocess.run(["pwsh", "-NoProfile", "-Command", command],
                              capture_output=True, text=True, encoding="utf-8", env=environment)

    def test_complete_results_are_added_up_over_the_groups(self):
        self.result("a", "example.FirstTest", skipped=1)
        self.result("b", "example.SecondTest")
        completed = self.merge(minimum=4)
        self.assertEqual(0, completed.returncode, completed.stdout + completed.stderr)
        summary = json.loads((self.root / "out/summary.json").read_text("utf-8"))
        self.assertEqual((4, 1), (summary["tests"], summary["skipped"]))
        self.assertEqual(["a", "b"], [group["group"] for group in summary["groups"]])

    def problems(self, minimum=1):
        self.assertNotEqual(0, self.merge(minimum).returncode)
        return (self.root / "out/results.txt").read_text("utf-8").split("problems:")[1]

    def test_a_group_without_results_and_too_few_tests_fail(self):
        self.result("a", "example.FirstTest")
        problems = self.problems(minimum=100)
        self.assertIn("zlink-framework-core:test has no results from group b", problems)
        self.assertIn("executed 2 tests; expected at least 100", problems)

    def test_a_class_with_results_from_two_groups_fails(self):
        self.result("a", "example.FirstTest")
        self.result("b", "example.FirstTest")
        self.assertIn("example.FirstTest has results from more than one machine: a, b", self.problems())


if __name__ == "__main__":
    unittest.main()
