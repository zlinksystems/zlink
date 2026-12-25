"""Checks that a release with a missing step is reported as failed, one test per rule."""

import importlib.util
import json
import os
import re
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("release-result.py")
WORKFLOWS = Path(__file__).resolve().parents[2] / ".github" / "workflows"


def load(script):
    spec = importlib.util.spec_from_file_location(script.stem.replace("-", "_"), script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


release = load(SCRIPT)
native = load(Path(__file__).with_name("framework-node-native-check.py"))

NODE_BUILD = ["build-node-native", "test-node", "build-node", "check-node-native", "examples-node"]
NODE = [*NODE_BUILD, "publish-node", "wait-tutorial-node", "tutorial-node", "mirror-node"]
DOTNET_BUILD = ["test-dotnet", "build-framework-dotnet-windows-binding", "build-framework-dotnet",
                "examples-dotnet"]
BINDING_BUILD = ["resolve-dotnet-binding", "prepare-dotnet-native", "build-dotnet-binding", "check-dotnet-binding"]
BINDING = [*BINDING_BUILD, "publish-dotnet-binding"]
CPP_BUILD = ["test-cpp", "source-scan-cpp", "source-cpp", "prebuilt-cpp"]
CPP_ALL_PLATFORMS = ["examples-cpp", "packages-cpp"]
CPP_TAG = ["wait-tutorial-cpp", "tutorial-cpp", "mirror-cpp"]


def problems(workflow, succeeded, target, publishing=True, tag_push=True, cpp_single_platform=False, **other):
    """Judges a run in which `succeeded` ran, `other` had the given result and the rest was skipped."""
    needs = {job: {"result": "skipped"} for job in release.JOBS[workflow]}
    needs.update({job: {"result": "success"} for job in succeeded})
    needs.update({job.replace("_", "-"): {"result": result} for job, result in other.items()})
    rows, general = release.judge(workflow, needs, target, publishing, tag_push, cpp_single_platform)
    return general + [problem for *_, problem in rows if problem]


class RulesTest(unittest.TestCase):
    def test_a_failed_or_cancelled_job_fails_the_release_even_outside_the_target(self):
        run = ["resolve", "check-mirror-access", *NODE, "release-unity"]
        self.assertEqual(["build-java: failure"],
                         problems("framework-release", run, "node", build_java="failure"))
        self.assertEqual(["mirror-node: cancelled"],
                         problems("framework-release", run, "node", mirror_node="cancelled"))

    def test_a_skipped_job_of_the_target_fails_a_publishing_run(self):
        run = ["resolve", "check-mirror-access", *NODE[:-1], "release-unity"]
        self.assertEqual(["mirror-node: skipped, but this release needs it (node, publishing runs)"],
                         problems("framework-release", run, "node"))

    def test_jobs_of_other_targets_may_be_skipped(self):
        run = ["resolve", "check-mirror-access", *NODE, "release-unity"]
        self.assertEqual([], problems("framework-release", run, "node"))

    def test_all_selects_every_target(self):
        self.assertEqual([], problems("framework-release", release.JOBS["framework-release"], "all"))
        run = release.JOBS["framework-release"].keys() - {"mirror-kotlin"}
        self.assertEqual(["mirror-kotlin: skipped, but this release needs it (java, publishing runs)"],
                         problems("framework-release", run, "all"))

    def test_a_run_that_does_not_publish_may_skip_only_what_follows_a_publication(self):
        run = ["resolve", *NODE_BUILD]
        self.assertEqual([], problems("framework-release", run, "node", publishing=False, tag_push=False))
        run.remove("build-node")
        self.assertEqual(["build-node: skipped, but this release needs it (node, every run)"],
                         problems("framework-release", run, "node", publishing=False, tag_push=False))

    def test_each_language_is_published_only_by_a_publishing_run(self):
        for language in release.targets("framework-release"):
            with self.subTest(language):
                jobs = {job for job, (owner, when) in release.JOBS["framework-release"].items()
                        if owner in (release.ANY, language) and when != release.TAG_PUSH}
                build = {job for job in jobs
                         if release.JOBS["framework-release"][job][1] != release.PUBLISHING_RUN}
                self.assertEqual([], problems("framework-release", build, language,
                                              publishing=False, tag_push=False))
                self.assertEqual(
                    [f"publish-{language}: skipped, but this release needs it ({language}, publishing runs)"],
                    problems("framework-release", jobs - {f"publish-{language}"}, language, tag_push=False))

    def test_tag_only_jobs_are_needed_only_on_a_tag_push(self):
        run = ["resolve", "check-mirror-access", *CPP_BUILD, *CPP_ALL_PLATFORMS, "publish-cpp"]
        self.assertEqual([], problems("framework-release", run, "cpp", tag_push=False))
        self.assertEqual([f"{job}: skipped, but this release needs it (cpp, tag pushes)" for job in CPP_TAG],
                         problems("framework-release", run, "cpp"))

    def test_the_tests_and_examples_are_needed_even_without_a_publication(self):
        for workflow, target, build in (("framework-release", "cpp", ["resolve", *CPP_BUILD, *CPP_ALL_PLATFORMS]),
                                        ("framework-release", "node", ["resolve", *NODE_BUILD]),
                                        ("release-dotnet", "framework", DOTNET_BUILD)):
            for job in (job for job in build if job.startswith(("test-", "examples-", "packages-"))):
                with self.subTest(job):
                    run = [other for other in build if other != job]
                    found = problems(workflow, run, target, publishing=False, tag_push=False)
                    self.assertEqual(1, len(found))
                    self.assertTrue(found[0].startswith(f"{job}: skipped, but this release needs it"))
                    self.assertEqual([f"{job}: failure"], problems(
                        workflow, run, target, publishing=False, tag_push=False, **{job: "failure"}))

    def test_only_what_needs_every_platform_may_be_skipped_when_one_cpp_platform_is_built(self):
        run = ["resolve", *CPP_BUILD]
        self.assertEqual([], problems("framework-release", run, "cpp", publishing=False, tag_push=False,
                                      cpp_single_platform=True))
        self.assertEqual(["test-cpp: skipped, but this release needs it (cpp, every run)"],
                         problems("framework-release", run[:1] + run[2:], "cpp", publishing=False,
                                  tag_push=False, cpp_single_platform=True))

    def test_the_dotnet_binding_and_framework_releases_need_their_own_jobs(self):
        framework = release.JOBS["release-dotnet"].keys() - set(BINDING)
        self.assertEqual([], problems("release-dotnet", BINDING, "binding"))
        self.assertEqual([], problems("release-dotnet", framework, "framework"))
        self.assertEqual(
            ["check-mirror-access: skipped, but this release needs it (framework, publishing runs)"],
            problems("release-dotnet", framework - {"check-mirror-access"}, "framework"))

    def test_the_dotnet_binding_is_published_only_by_a_publishing_run(self):
        self.assertEqual([], problems("release-dotnet", BINDING_BUILD, "binding", publishing=False, tag_push=False))
        self.assertEqual(
            ["publish-dotnet-binding: skipped, but this release needs it (binding, publishing runs)"],
            problems("release-dotnet", BINDING_BUILD, "binding"))
        for job in BINDING_BUILD:
            with self.subTest(job):
                run = [other for other in BINDING_BUILD if other != job]
                self.assertEqual([f"{job}: skipped, but this release needs it (binding, every run)"],
                                 problems("release-dotnet", run, "binding", publishing=False, tag_push=False))

    def test_the_dotnet_framework_is_published_only_by_a_publishing_run(self):
        self.assertEqual([], problems("release-dotnet", DOTNET_BUILD, "framework",
                                      publishing=False, tag_push=False))
        run = release.JOBS["release-dotnet"].keys() - {"publish-framework-dotnet"}
        self.assertEqual(
            ["publish-framework-dotnet: skipped, but this release needs it (framework, publishing runs)"],
            problems("release-dotnet", run, "framework"))

    def test_an_unknown_target_fails(self):
        self.assertEqual(["release target is 'unknown'; the jobs it needs cannot be told"],
                         problems("framework-release", ["resolve"], "", publishing=False, tag_push=False))

    def test_a_job_the_table_or_the_result_job_does_not_know_fails(self):
        needs = {job: {"result": "success"} for job in release.JOBS["release-dotnet"]}
        needs["new-job"] = needs.pop("mirror-dotnet")
        self.assertEqual(["mirror-dotnet is missing from the needs of the result job",
                          "new-job is missing from this script's table"],
                         release.judge("release-dotnet", needs, "framework", True, True)[1])


class CommandTest(unittest.TestCase):
    def run_script(self, succeeded):
        needs = {job: {"result": "success" if job in succeeded else "skipped", "outputs": {}}
                 for job in release.JOBS["release-dotnet"]}
        with tempfile.TemporaryDirectory() as folder:
            summary = Path(folder) / "summary.md"
            env = dict(os.environ, NEEDS=json.dumps(needs), TARGET="binding", PUBLISHING="true",
                       GITHUB_EVENT_NAME="push", GITHUB_STEP_SUMMARY=str(summary))
            result = subprocess.run([sys.executable, SCRIPT, "release-dotnet"], env=env, text=True,
                                    stdout=subprocess.PIPE, check=False)
            return result.returncode, result.stdout, summary.read_text(encoding="utf-8")

    def test_exit_code_error_lines_and_summary(self):
        code, output, summary = self.run_script(BINDING)
        self.assertEqual((0, False), (code, "::error::" in output))
        self.assertIn("| publish-dotnet-binding | success | yes | ok |", summary)

        code, output, summary = self.run_script(BINDING_BUILD)
        self.assertEqual(1, code)
        self.assertIn("::error::publish-dotnet-binding: skipped, but this release needs it (binding, publishing runs)\n",
                      output)
        self.assertIn("| publish-dotnet-binding | skipped | yes | **problem** |", summary)


class WorkflowTest(unittest.TestCase):
    def job_bodies(self, workflow):
        text = (WORKFLOWS / f"{workflow}.yml").read_text(encoding="utf-8")
        jobs = re.split(r"^  ([\w-]+):\n", text.split("\njobs:\n", 1)[1], flags=re.M)
        return dict(zip(jobs[1::2], jobs[2::2]))

    def test_a_publication_waits_for_the_build_the_tests_the_examples_and_the_mirror_check(self):
        for workflow, publish, gates in (
                ("framework-release", "publish-cpp",
                 ["check-mirror-access", "test-cpp", "source-cpp", "prebuilt-cpp", "examples-cpp"]),
                ("framework-release", "publish-node",
                 ["check-mirror-access", "test-node", "build-node", "check-node-native",
                  "examples-node"]),
                ("framework-release", "publish-java",
                 ["check-mirror-access", "test-java", "build-java", "check-java-native", "examples-java"]),
                ("release-dotnet", "publish-framework-dotnet", ["check-mirror-access", *DOTNET_BUILD]),
                # The binding has no examples repository to write to.
                ("release-dotnet", "publish-dotnet-binding", BINDING_BUILD)):
            with self.subTest(publish):
                body = self.job_bodies(workflow)[publish]
                needs = re.search(r"^    needs: \[(.+)\]$", body, re.M).group(1).split(", ")
                self.assertLessEqual(set(gates), set(needs))
                # A status function would replace the implicit success() that reads those needs.
                condition = re.search(r"^    if:(.*(?:\n      .*)*)", body, re.M).group(1)
                self.assertNotRegex(condition, r"(always|failure|cancelled|success)\(")

    def test_the_dotnet_tests_run_in_every_run_that_builds_the_framework(self):
        # The daily build is also judged as a framework release, so skipped tests would fail it every day.
        bodies = self.job_bodies("release-dotnet")
        tests, binding, build = (re.search(r"^    if: (.+)$", bodies[job], re.M).group(1) for job in
                                 ("test-dotnet", "build-framework-dotnet-windows-binding", "build-framework-dotnet"))
        self.assertEqual(build, tests)
        # A binding job that a publishing run skips would skip the publication too.
        self.assertEqual(build, binding)

    def test_the_sample_readmes_run_every_sample_on_both_platforms(self):
        # The examples jobs run what these blocks list, so a missing line is a sample that never ran.
        languages = WORKFLOWS.parents[1] / "framework" / "languages"
        for language in ("cpp", "java", "dotnet", "node"):
            samples = {path.parent.relative_to(languages / language / "samples").as_posix()
                       for path in (languages / language / "samples").glob("**/run_sample.sh")}
            for readme in ("README.ko.md", "README.md"):
                text = (languages / language / "samples" / readme).read_text(encoding="utf-8")
                for script in ("sh", "ps1"):
                    with self.subTest(language=language, readme=readme, script=script):
                        listed = re.findall(rf"^(?:pwsh .+ )?\.[/\\](.+)[/\\]run_sample\.{script}$", text, re.M)
                        self.assertEqual(samples, {name.replace("\\", "/") for name in listed})

    def test_the_table_and_the_result_job_name_every_job_of_each_workflow(self):
        for workflow, table in release.JOBS.items():
            with self.subTest(workflow):
                bodies = self.job_bodies(workflow)
                result_job = bodies.pop("release-result")
                self.assertEqual(sorted(table), sorted(bodies))
                needs = re.search(r"^    needs:\n((?:      - [\w-]+\n)+)", result_job, re.M).group(1)
                self.assertEqual(sorted(table), sorted(re.findall(r"- ([\w-]+)", needs)))

    def test_a_run_that_publishes_uses_the_published_binding(self):
        steps = {
            "framework-release": {
                "Wait for the binding package on npm": True,
                "Prepare the Core release runtime for the binding of this commit": False,
                "Build the Node binding of this commit": False,
                "Pin the workspace to the Node binding of this commit": False,
                "Prepare the Core runtime for the Windows Node binding": False,
                "Build the Windows Node binding of this commit": False,
                "Upload the Windows Node binding of this commit": False,
                "Download the Windows Node binding of this commit": False,
                "Add the Node binding of this commit to the examples packages": False,
                "Materialize the published Java binding": True,
                "Build the Java binding of this commit": False,
                "Add the Java binding of this commit to the packages": False,
            },
            "release-dotnet": {
                "Download the published .NET binding": True,
                "Build the .NET binding of this commit": False,
                "Check out the Windows .NET binding sources": False,
                "Set up .NET for the Windows binding": False,
                "Set up Python for the Windows .NET package script": False,
                "Pack the Windows .NET binding of this commit": False,
                "Upload the Windows .NET binding of this commit": False,
                "Download the Windows .NET binding of this commit": False,
                "Add the .NET binding of this commit to the examples packages": False,
            },
        }
        for workflow, expected in steps.items():
            text = (WORKFLOWS / f"{workflow}.yml").read_text(encoding="utf-8")
            for name, published in expected.items():
                with self.subTest(workflow=workflow, step=name):
                    step = re.search(rf"^      - name: {re.escape(name)}\n(.*?)(?=^      - |^  \S|\Z)",
                                     text, re.M | re.S).group(1)
                    condition = re.search(r"^        if: (.+)$", step, re.M).group(1)
                    value = {"framework-release": "needs.resolve.outputs.publish_registry",
                             "release-dotnet": "env.PUBLISH_REGISTRY"}[workflow]
                    # The steps of one platform in a job of every platform name it first.
                    self.assertEqual(condition.removeprefix("runner.os == 'Windows' && "),
                                     f"{value} {'==' if published else '!='} 'true'")

    def test_only_the_job_that_publishes_the_location_server_may_write_packages(self):
        bodies = self.job_bodies("location-server-release")
        self.assertEqual(["publish"], [job for job, body in bodies.items() if "packages: write" in body])
        self.assertIn("    if: inputs.publish_registry\n    needs: [resolve, test]\n", bodies["publish"])

    def test_a_given_ref_decides_which_examples_run(self):
        # The daily build calls this workflow with a commit, and the event is then "schedule" too.
        text = (WORKFLOWS / "examples-smoke.yml").read_text(encoding="utf-8")
        conditions = re.findall(r"^ +if (.*EVENT_NAME.*); then$", text, re.M)
        self.assertEqual(conditions, ['[ -z "${INPUT_REF}" ] && [ "${EVENT_NAME}" = "schedule" ]',
                                      '[ -z "${ref}" ] && [ "${EVENT_NAME}" != "schedule" ]'])

    def test_daily_schedule_batches_only_windows_cpp_tests_and_releases_stay_unbatched(self):
        test_cpp = self.job_bodies("framework-release")["test-cpp"]
        self.assertIn("windows_batch_kb: ${{ github.event_name == 'schedule' && 256 || 0 }}", test_cpp)


class NodeNativeFilesTest(unittest.TestCase):
    def test_the_package_holds_the_files_of_every_platform_exactly_once(self):
        files = sorted(native.expected())
        self.assertEqual(8, len(files))
        self.assertEqual([], native.problems([*files, "package.json", "native/connect-token/connect_token.c"]))
        for file in files:
            with self.subTest(file):
                self.assertEqual([f"{file}: found 0, expected 1"],
                                 native.problems(name for name in files if name != file))
                self.assertEqual([f"{file}: found 2, expected 1"], native.problems([*files, file]))
        self.assertEqual(["native/lib/zlink_connect_token.node: found 1, expected 0"],
                         native.problems([*files, "native/lib/zlink_connect_token.node"]))

    def test_a_folder_and_a_tarball_are_read_alike(self):
        with tempfile.TemporaryDirectory() as folder:
            package = Path(folder) / "package"
            for file in native.expected():
                (package / file).parent.mkdir(parents=True, exist_ok=True)
                (package / file).write_bytes(b"x")
            tarball = Path(folder) / "package.tgz"
            with tarfile.open(tarball, "w:gz") as archive:
                archive.add(package, "package")
            for source in (package, tarball):
                self.assertEqual(sorted(native.expected()), sorted(native.listed(source)))


if __name__ == "__main__":
    unittest.main()
