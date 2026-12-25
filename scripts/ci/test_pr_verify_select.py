"""Checks which jobs PR Verify runs for a change, and that each job lists the scripts it calls.

It follows shell scripts, actions and workflows. What a Python or PowerShell script, a build or a test
reads is not followed: JOBS has to name it.
"""

import os
import posixpath
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import pr_verify_select as selection

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts/ci/pr_verify_select.py"
WORKFLOW = ".github/workflows/pr-verify.yml"
WINDOWS_CONTRACT = "bindings/tools/verify-windows-x64-contract.ps1"
TRACKED = set(subprocess.run(["git", "ls-files", "-z"], cwd=REPO, check=True, capture_output=True,
                             encoding="utf-8").stdout.split("\0")[:-1])
NOT_CALLED = {
    # local_core_runtime.sh calls this only for ZLINK_CORE_SOURCE=release; the jobs use the Core they build.
    "scripts/local-package/core/fetch-release.sh",
    # framework-node-install.sh names this only in the message for a missing package.
    "scripts/local-package/build-wsl.sh",
    # The license check names this file as an exception; the scripts job runs that check on every change.
    "framework/languages/cpp/cmake/typed-json-allocations.cmake",
}
# http-client/build-wsl.sh packs these when it is called for .NET; this job calls it for Node.
NOT_CALLED_BY = {"framework-node-build": {
    "framework/languages/dotnet/src/Systems.Zlink.Stream.Connector/Systems.Zlink.Stream.Connector.csproj",
    "framework/languages/dotnet/src/Zlink.Framework.Contracts/Zlink.Framework.Contracts.csproj",
    "framework/languages/dotnet/src/Zlink.HttpClient/Zlink.HttpClient.csproj",
}}
CORE = {"core", "core-static", "core-bindings"}


def read(path):
    return (REPO / path).read_text("utf-8")


def workflow_jobs():
    parts = re.split(r"^  ([\w-]+):\n", read(WORKFLOW).split("\njobs:\n")[1], flags=re.M)
    return dict(zip(parts[1::2], parts[2::2]))


def named_files(text, directory):
    """Returns the tracked files that a workflow or a shell script in `directory` names."""
    text = re.sub(r"^\s*#.*", "", text, flags=re.M)
    found = {path if path in TRACKED else f"{path}/action.yml"
             for path in re.findall(r"uses: \./(\S+)", text)}
    # A path starts at the repository, at a working directory, or at a variable that holds the
    # directory of the script or one above it.
    starts = ["", *re.findall(r"working-directory: (\S+)", text)]
    while directory:
        starts.insert(0, directory)
        directory = posixpath.dirname(directory)
    text = re.sub(r"\$\{\{.*?\}\}|\$\{[^}]*\}|\$\w+", "", text).replace("\\", "/")
    for word in re.findall(r"[\w./-]+", text):
        paths = (posixpath.normpath(posixpath.join(start, word.lstrip("/"))) for start in starts)
        found.update([path for path in paths if path in TRACKED][:1])
    return found


def called_files(job_text):
    """Returns {file: the file that names it} for a job, following shell scripts, actions and workflows."""
    called = {}
    waiting = [(WORKFLOW, job_text, "")]
    while waiting:
        caller, text, directory = waiting.pop()
        for path in named_files(text, directory) - NOT_CALLED - called.keys():
            called[path] = caller
            if path.endswith((".sh", ".yml")):
                waiting.append((path, read(path), "" if path.startswith(".github/") else posixpath.dirname(path)))
    return called


class ListTest(unittest.TestCase):
    def assert_listed(self, job, files):
        self.assertTrue(files)
        missing = [f"{path} (named in {caller})" for path, caller in sorted(files.items())
                   if not selection.first_match(job, [path])]
        self.assertEqual([], missing, f"add these to JOBS[{job!r}] in pr_verify_select.py")

    def test_the_workflow_selects_exactly_the_listed_jobs(self):
        jobs = workflow_jobs()
        selected = {job: re.search(r"^    if: needs\.changes\.outputs\.(\w+) == 'true'$", text, re.M)
                    for job, text in jobs.items() if re.search(r"^    if: needs", text, re.M)}
        outputs = {job: job.replace("-", "_") for job in selection.JOBS}
        self.assertEqual(outputs, {job: match and match[1] for job, match in selected.items()})
        for output in outputs.values():
            self.assertIn(f"      {output}: ${{{{ steps.select.outputs.{output} }}}}\n", jobs["changes"])

    def test_each_job_lists_the_scripts_and_actions_it_calls(self):
        jobs = workflow_jobs()
        for job in selection.JOBS:
            with self.subTest(job):
                files = called_files(jobs[job])
                for path in NOT_CALLED_BY.get(job, ()):
                    del files[path]
                self.assert_listed(job, files)

    def test_the_windows_job_lists_what_its_script_reads(self):
        names = re.findall(r'"([\w.-]+/[\w./-]+)"', read(WINDOWS_CONTRACT))
        files = {path for path in TRACKED for name in names
                 if path == name or path.startswith(f"{name}/") and path.endswith((".ps1", "/run_sample.sh"))}
        self.assert_listed("windows-x64-contract", dict.fromkeys(files, WINDOWS_CONTRACT))

    def test_every_pattern_matches_a_file(self):
        for job in selection.JOBS:
            for pattern in selection.patterns(job):
                with self.subTest(job, pattern=pattern.pattern):
                    self.assertTrue(any(map(pattern.match, TRACKED)))


class SelectTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.repo = Path(folder.name) / "repo"
        self.repo.mkdir()
        self.git("init", "--quiet")
        self.commit("core/src/old.cpp", "doc/old.md")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")

    def git(self, *arguments):
        subprocess.run(["git", "-c", "user.name=test", "-c", "user.email=test@example.invalid",
                        "-c", "commit.gpgsign=false", *arguments], cwd=self.repo, check=True, capture_output=True)

    def commit(self, *paths):
        for path in paths:
            file = self.repo / path
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text(path, encoding="utf-8")
        self.git("add", "--all")
        self.git("commit", "--quiet", "--allow-empty", "--message", "change")

    def run_script(self, *arguments, ref="refs/heads/topic"):
        """Returns the selected jobs and the summary."""
        output, summary = self.repo.parent / "output", self.repo.parent / "summary"
        for file in (output, summary):
            file.write_text("", encoding="utf-8")
        subprocess.run([sys.executable, SCRIPT, "--base", "main", "--ref", ref, *arguments], cwd=self.repo,
                       check=True, capture_output=True,
                       env={**os.environ, "PYTHONIOENCODING": "utf-8", "GITHUB_OUTPUT": str(output),
                            "GITHUB_STEP_SUMMARY": str(summary)})
        values = dict(line.split("=") for line in output.read_text("utf-8").splitlines())
        self.assertEqual({job.replace("-", "_") for job in selection.JOBS}, values.keys())
        self.assertLessEqual(set(values.values()), {"true", "false"})
        return {job for job in selection.JOBS if values[job.replace("-", "_")] == "true"}, summary.read_text("utf-8")

    def assert_everything(self, reason, *arguments, **options):
        jobs, summary = self.run_script(*arguments, **options)
        self.assertEqual(set(selection.JOBS), jobs)
        self.assertEqual(len(selection.JOBS), summary.count(f"| yes | {reason} |"))

    def test_a_change_selects_the_jobs_that_use_it(self):
        java = "framework/languages/java/zlink-framework-core/src/test/java/ATest.java"
        inventory = "framework/doc/contract-inventory/terminators.json"
        node = "framework/languages/node/packages/framework/src/new.ts"
        dotnet = "framework/languages/dotnet/src/Zlink.Framework/New.cs"
        for path, expected in {
            java: {"framework-java", "framework-format"},
            "core/src/new.cpp": CORE | {"framework-java"},
            "bindings/cpp/src/new.cpp": {"core-bindings"},
            "core/tests/한글.cpp": {"core"},
            "doc/new.md": set(),
            inventory: {"framework-java"},
            node: {"framework-node-build", "framework-format"},
            dotnet: {"framework-dotnet-build", "framework-format"},
            "bindings/node/src/new.ts": {"framework-node-build"},
            "bindings/dotnet/src/Zlink/New.cs": {"framework-dotnet-build"},
            WORKFLOW: set(selection.JOBS),
        }.items():
            with self.subTest(path):
                self.git("checkout", "--quiet", "--detach", "origin/main")
                self.commit(path)
                self.assertEqual(expected, self.run_script()[0])

    def test_a_rename_counts_under_both_names(self):
        for old, new in (("core/src/old.cpp", "doc/moved.md"), ("doc/old.md", "core/src/moved.cpp")):
            with self.subTest(old):
                self.git("checkout", "--quiet", "--detach", "origin/main")
                (self.repo / old).rename(self.repo / new)
                self.commit()
                self.assertEqual(CORE | {"framework-java"}, self.run_script()[0])

    def test_the_summary_gives_the_reason_for_each_job(self):
        self.commit("doc/new.md", "core/tests/new.cpp")
        summary = self.run_script()[1]
        self.assertIn("| core | yes | uses `core/tests/new.cpp` |", summary)
        for job in selection.JOBS.keys() - {"core"}:
            self.assertIn(f"| {job} | no | none of the 2 changed files is used by this job |", summary)

    def test_every_job_runs_when_there_is_nothing_to_select_by(self):
        self.assert_everything("no file changed since `main`")
        self.commit("doc/new.md")
        self.assert_everything("the input `full` is set", "--full", "true")
        self.assert_everything("the run is on main", ref="refs/heads/main")
        self.assertEqual(set(), self.run_script("--full", "false")[0])
        self.git("checkout", "--quiet", "--orphan", "unrelated")
        self.commit()
        self.assert_everything("no merge base with `main`")
        self.git("update-ref", "-d", "refs/remotes/origin/main")
        self.assert_everything("no merge base with `main`")

    def test_schedule_skips_only_jobs_covered_by_other_daily_workflows(self):
        self.commit("doc/new.md")
        jobs, summary = self.run_script("--event", "schedule", ref="refs/heads/main")
        skipped = {"core", "framework-java", "framework-node-build"}
        expected = set(selection.JOBS) - skipped
        self.assertEqual(expected, jobs)
        self.assertIn("framework-dotnet-build", jobs)
        for job in skipped:
            self.assertIn(f"| {job} | no | {selection.SCHEDULED_ELSEWHERE[job]} |", summary)
        for job in expected:
            self.assertIn(f"| {job} | yes | the daily scheduled run on main |", summary)
        self.assert_everything("the input `full` is set", "--full", "true", "--event", "schedule",
                               ref="refs/heads/main")


if __name__ == "__main__":
    unittest.main()
