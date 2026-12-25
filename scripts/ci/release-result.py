#!/usr/bin/env python3
"""Fails a release when a job it had to run did not succeed.

GitHub shows a skipped job as neither failed nor missing, so a release that stopped after publishing
can look finished. The table below is the only place that says which jobs a release must run; it has
to agree with the `if` of each job.
"""

import json
import os
import sys

# When a job has to run, once its target is selected.
EVERY_RUN = "every run"
ALL_PLATFORMS_RUN = "runs that build every C++ platform"
PUBLISHING_RUN = "publishing runs"  # What only publishes, guards a publication or follows one.
TAG_PUSH = "tag pushes"  # What works on the GitHub Release of the pushed tag.

ANY = "any target"

# workflow -> job -> (target, when)
JOBS = {
    "framework-release": {
        "resolve": (ANY, EVERY_RUN),
        "check-mirror-access": (ANY, PUBLISHING_RUN),
        "build-node-native": ("node", EVERY_RUN),
        "test-node": ("node", EVERY_RUN),
        "build-node": ("node", EVERY_RUN),
        "check-node-native": ("node", EVERY_RUN),
        "examples-node": ("node", EVERY_RUN),
        "publish-node": ("node", PUBLISHING_RUN),
        "wait-tutorial-node": ("node", PUBLISHING_RUN),
        "tutorial-node": ("node", PUBLISHING_RUN),
        "mirror-node": ("node", PUBLISHING_RUN),
        "release-unity": ("node", TAG_PUSH),
        "test-java": ("java", EVERY_RUN),
        "build-java-udp-issuer": ("java", EVERY_RUN),
        "build-java": ("java", EVERY_RUN),
        "check-java-native": ("java", EVERY_RUN),
        "examples-java": ("java", EVERY_RUN),
        "publish-java": ("java", PUBLISHING_RUN),
        "wait-tutorial-java": ("java", PUBLISHING_RUN),
        "tutorial-java": ("java", PUBLISHING_RUN),
        "mirror-java": ("java", PUBLISHING_RUN),
        "mirror-kotlin": ("java", PUBLISHING_RUN),
        "test-cpp": ("cpp", EVERY_RUN),
        "source-scan-cpp": ("cpp", EVERY_RUN),
        "source-cpp": ("cpp", EVERY_RUN),
        "prebuilt-cpp": ("cpp", EVERY_RUN),
        "examples-cpp": ("cpp", ALL_PLATFORMS_RUN),
        "packages-cpp": ("cpp", ALL_PLATFORMS_RUN),
        "publish-cpp": ("cpp", PUBLISHING_RUN),
        "wait-tutorial-cpp": ("cpp", TAG_PUSH),
        "tutorial-cpp": ("cpp", TAG_PUSH),
        "mirror-cpp": ("cpp", TAG_PUSH),
    },
    "release-dotnet": {
        "resolve-dotnet-binding": ("binding", EVERY_RUN),
        "prepare-dotnet-native": ("binding", EVERY_RUN),
        "build-dotnet-binding": ("binding", EVERY_RUN),
        "check-dotnet-binding": ("binding", EVERY_RUN),
        "publish-dotnet-binding": ("binding", PUBLISHING_RUN),
        "check-mirror-access": ("framework", PUBLISHING_RUN),
        "test-dotnet": ("framework", EVERY_RUN),
        "build-framework-dotnet-windows-binding": ("framework", EVERY_RUN),
        "build-framework-dotnet": ("framework", EVERY_RUN),
        "examples-dotnet": ("framework", EVERY_RUN),
        "publish-framework-dotnet": ("framework", PUBLISHING_RUN),
        "release-network-sync-unity": ("framework", TAG_PUSH),
        "wait-tutorial-dotnet": ("framework", PUBLISHING_RUN),
        "tutorial-dotnet": ("framework", PUBLISHING_RUN),
        "mirror-dotnet": ("framework", PUBLISHING_RUN),
    },
}


def targets(workflow):
    return {target for target, _ in JOBS[workflow].values()} - {ANY}


def judge(workflow, needs, target, publishing, tag_push, cpp_single_platform=False):
    """Returns ([(job, result, must run, problem or None)], [problem without a job])."""
    problems = []
    if target != "all" and target not in targets(workflow):
        problems.append(f"release target is {target or 'unknown'!r}; the jobs it needs cannot be told")
    for job in sorted(needs.keys() ^ JOBS[workflow].keys()):
        where = "this script's table" if job in needs else "the needs of the result job"
        problems.append(f"{job} is missing from {where}")

    active = {EVERY_RUN: True, ALL_PLATFORMS_RUN: not cpp_single_platform,
              PUBLISHING_RUN: publishing, TAG_PUSH: tag_push}
    rows = []
    for job, (owner, when) in JOBS[workflow].items():
        if job not in needs:
            continue
        result = needs[job]["result"]
        must_run = (owner == ANY or target in (owner, "all")) and active[when]
        problem = None
        if result not in ("success", "skipped"):
            problem = f"{job}: {result}"
        elif result == "skipped" and must_run:
            problem = f"{job}: skipped, but this release needs it ({owner}, {when})"
        rows.append((job, result, must_run, problem))
    return rows, problems


def main():
    workflow = sys.argv[1]
    target = os.environ["TARGET"]
    publishing = os.environ["PUBLISHING"] == "true"
    tag_push = os.environ["GITHUB_EVENT_NAME"] == "push"
    cpp_single_platform = os.environ.get("CPP_SINGLE_PLATFORM") == "true"
    rows, problems = judge(workflow, json.loads(os.environ["NEEDS"]), target, publishing, tag_push,
                           cpp_single_platform)

    problems += [problem for *_, problem in rows if problem]
    for problem in problems:
        print(f"::error::{problem}")
    summary = [
        f"### {workflow}: {'FAILED' if problems else 'complete'}",
        f"target `{target}`, publishing `{publishing}`, tag push `{tag_push}`",
        "",
        "| Job | Result | Had to run | Verdict |",
        "|---|---|---|---|",
        *(f"| {job} | {result} | {'yes' if must_run else 'no'} | {'**problem**' if problem else 'ok'} |"
          for job, result, must_run, problem in rows),
    ]
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as stream:
        stream.write("\n".join(summary) + "\n")
    print("\n".join(summary))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
