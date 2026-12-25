#!/usr/bin/env python3
"""Selects the pr-verify.yml jobs that use a file changed since the base branch.

JOBS is the only place that says which files a job uses. test_pr_verify_select.py fails when a job
calls a script or an action that is not in its list; what a build or a test reads has to be added here.
"""

import argparse
import functools
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
FORMAT_SCRIPT = REPO / "scripts/format/format.sh"
MAIN_REF = "refs/heads/main"

# job -> regular expressions, matched from the start of a repository path.
JOBS = {
    "core": (
        r"(VERSION|LICENSE)$",
        r"core/",
        # The bindings copy these Core headers.
        r"bindings/(c|cpp|go|rust)/include/",
        r"\.github/actions/main-cache/",
    ),
    # This job and the next build Core without its tests and documents.
    "core-static": (
        r"(VERSION|LICENSE)$",
        r"core/(?!(doc|tests)/)",
        r"\.github/actions/main-cache/",
    ),
    "core-bindings": (
        r"(VERSION|LICENSE)$",
        r"core/(?!(doc|tests)/)",
        # The Python TLS test reads the certificates; the C++ perf tests import bindings/perf.
        r"core/tests/certs/",
        r"bindings/(c|cpp|perf|python|tools)/",
        r"scripts/local-package/native/",
        r"\.github/actions/main-cache/",
    ),
    "framework-java": (
        # core/CMakeLists.txt reads both; the job builds Core without its tests and documents.
        r"(VERSION|LICENSE)$",
        r"core/(?!(doc|tests)/)",
        # The Java binding build copies bindings/common/errno and includes the bindings/kotlin samples.
        r"bindings/(common|java|kotlin)/",
        r"framework/languages/java/",
        r"framework/(runtime|test/fixtures)/",
        r"framework/wire\.lock$",
        # Documents and inventories that the unit and contract tests read.
        r"framework/doc/contract-inventory/",
        r"framework/doc/framework/(java|spec|common/spec/server/languages/kotlin/interfaces)/",
        r"framework/doc/framework/common/spec/server/00-foundation/06-framework-api\.ko\.md$",
        r"framework/doc/framework/common/spec/server/01-execution/01-submit-and-completion\.ko\.md$",
        r"framework/doc/framework/common/spec/server/03-spot-actor/03-mesh-node\.ko\.md$",
        r"framework/doc/framework/common/spec/server/languages/java/(02-handler-interfaces\.ko\.md$|interfaces/)",
        r"framework/doc/framework/common/spec/http-client/languages/(java/java|kotlin/kotlin)-http-client\.ko\.md$",
        r"framework/doc/framework/common/spec/stream-connector/languages/java/03-stream-connector\.ko\.md$",
        r"scripts/ci/gradle/",
        r"scripts/ci/gradle-test-watchdog\.sh$",
        r"scripts/wire/fetch-wire\.sh$",
        r"\.github/actions/main-cache/",
    ),
    # The two build jobs use the binding sources and no Core library.
    "framework-node-build": (
        r"bindings/node/",
        r"framework/languages/node/",
        # `npm run build` compares this package with the browser bundle.
        r"framework/languages/unity/com\.zlink\.stream-connector\.webgl/",
        r"framework/runtime/",
        r"framework/wire\.lock$",
        r"scripts/ci/framework-node-(pack-binding|http-client|pin-binding|install)\.sh$",
        r"scripts/local-package/http-client/",
        r"scripts/wire/fetch-wire\.sh$",
    ),
    "framework-dotnet-build": (
        r"bindings/(common|dotnet)/",
        r"framework/languages/dotnet/",
        # Files that the test projects copy, and the license of the HTTP client package.
        r"framework/languages/node/test/contract/fixtures/actor-saved-work-(cpp|dotnet)\.hex$",
        r"framework/languages/cpp/http-client/LICENSE$",
        r"framework/runtime/",
        r"framework/wire\.lock$",
        r"scripts/ci/framework-dotnet-solution\.sh$",
        r"scripts/wire/fetch-wire\.sh$",
    ),
    # format.sh adds the roots it formats.
    "framework-format": (
        # Formatter settings outside those roots.
        r"framework/languages/(.*/)?\.(clang-format|csharpier\w+|prettier\w+)$",
        r"framework/languages/dotnet/\.config/dotnet-tools\.json$",
        r"framework/languages/node/package(-lock)?\.json$",
        r"framework/wire\.lock$",
        r"scripts/ci/apt-drop-microsoft-source\.sh$",
        r"scripts/ci/select_linux_runner\.py$",
        # The scripts job checks the licenses of every change.
        r"scripts/dev/check-spdx-licenses\.sh$",
        r"scripts/wire/fetch-wire\.sh$",
        r"\.github/workflows/framework-format\.yml$",
    ),
    # Every path is named in verify-windows-x64-contract.ps1.
    "windows-x64-contract": (
        r"bindings/(cpp|dotnet|java|node)/VERSION$",
        r"bindings/cpp/CMakeLists\.txt$",
        r"bindings/dotnet/src/Zlink/Zlink\.csproj$",
        r"bindings/java/build\.gradle$",
        r"bindings/java/src/main/java/systems/zlink/runtime/nativeapi/LibraryLoader\.java$",
        r"bindings/node/package\.json$",
        r"bindings/node/src/zlink/runtime/native/native_load_paths\.ts$",
        r"bindings/tools/verify-windows-x64-contract\.ps1$",
        r"core/builds/windows/.*\.ps1$",
        r"framework/languages/(cpp|dotnet|java|node)/build-windows\.ps1$",
        r"framework/languages/(cpp|dotnet|java|node)/samples/(.*\.ps1|(.*/)?run_sample\.sh)$",
        r"scripts/(local-package/.*|gate/rebuild-dev)\.ps1$",
    ),
}
# The workflow defines every job.
EVERY_JOB = (r"\.github/workflows/pr-verify\.yml$",)

# Jobs already run in full by other daily (03:00 KST) scheduled workflows on main.
# `framework-dotnet-build` stays enabled because it compiles all four Debug/Release x
# net8.0/net10.0 source-binding combinations, while `test-dotnet` only builds two.
SCHEDULED_ELSEWHERE = {
    "core": "covered by build.yml `build-linux`",
    "framework-java": "covered by framework-release.yml `test-java` (full)",
    "framework-node-build": "covered by framework-release.yml `test-node` (full)",
}


def git(*arguments):
    return subprocess.run(["git", *arguments], check=True, capture_output=True, encoding="utf-8").stdout


@functools.cache
def patterns(job):
    found = [*EVERY_JOB, *JOBS[job]]
    if job == "framework-format":
        # shutil.which: on Windows a bare "bash" starts WSL.
        found.append(subprocess.run([shutil.which("bash"), FORMAT_SCRIPT.as_posix(), "--print-roots-regex"],
                                    check=True, capture_output=True, encoding="utf-8").stdout.strip())
    return [re.compile(pattern) for pattern in found]


def first_match(job, paths):
    """Returns the first path that the job uses, or None."""
    expressions = patterns(job)
    return next((path for path in paths if any(e.match(path) for e in expressions)), None)


def select(base, ref, full, event=""):
    """Returns {job: (runs, reason)}."""
    def everything(reason):
        return {job: (True, reason) for job in JOBS}

    if full:
        return everything("the input `full` is set")
    if event == "schedule":
        return {
            job: (False, reason) if (reason := SCHEDULED_ELSEWHERE.get(job))
            else (True, "the daily scheduled run on main")
            for job in JOBS
        }
    if ref == MAIN_REF:
        return everything("the run is on main")
    try:
        merge_base = git("merge-base", f"origin/{base}", "HEAD").strip()
    except subprocess.CalledProcessError:
        return everything(f"no merge base with `{base}`")
    # Without rename detection a renamed file is listed under its old and its new name, and git does
    # not need file contents, which the checkout leaves out.
    changed = git("diff", "--name-only", "--no-renames", "-z", merge_base, "HEAD").split("\0")[:-1]
    if not changed:
        return everything(f"no file changed since `{base}`")
    print("Changed files:", *changed, sep="\n")

    selected = {}
    for job in JOBS:
        path = first_match(job, changed)
        selected[job] = (True, f"uses `{path}`") if path else (
            False, f"none of the {len(changed)} changed files is used by this job")
    return selected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True, help="branch to compare with")
    parser.add_argument("--ref", required=True, help="GITHUB_REF of the run")
    parser.add_argument("--full", default="", help="'true' runs every job")
    parser.add_argument("--event", default="", help="GITHUB_EVENT_NAME of the run")
    arguments = parser.parse_args()

    selected = select(arguments.base, arguments.ref, arguments.full == "true", arguments.event)
    summary = ["## Selected checks", "", "| Job | Runs | Reason |", "|---|---|---|"]
    summary += [f"| {job} | {'yes' if runs else 'no'} | {reason} |" for job, (runs, reason) in selected.items()]
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as stream:
        for job, (runs, _) in selected.items():
            stream.write(f"{job.replace('-', '_')}={str(runs).lower()}\n")
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as stream:
        stream.write("\n".join(summary) + "\n")
    print("\n".join(summary))


if __name__ == "__main__":
    sys.exit(main())
