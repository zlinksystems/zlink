#!/usr/bin/env python3
"""Runs the Core tests with ctest, without the tests that core/tests/ci-exclusions.txt names.

  core-ctest.py [--os linux|macos|windows] [--exclusions FILE] <ctest arguments>

The ctest arguments go to ctest as they are, for example --test-dir, -C, -L, --parallel, --timeout.
Fails when ctest fails, when a named test does not exist, and when a test of kind "fails" passes.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import NamedTuple

EXCLUSIONS = Path(__file__).resolve().parents[2] / "core/tests/ci-exclusions.txt"
CTEST = ["ctest"]
SYSTEMS = {"linux": "linux", "darwin": "macos", "win32": "windows"}
# ctest takes only the last -R and -E, so a caller's own would replace the ones set here.
OWN_OPTIONS = ("-R", "--tests-regex", "-E", "--exclude-regex")
SUMMARY = re.compile(rb"\d+% tests passed.* out of (\d+)")


class Exclusion(NamedTuple):
    system: str
    test: str
    issue: str
    kind: str
    reason: str


def read_exclusions(path: Path) -> list[Exclusion]:
    entries: list[Exclusion] = []
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        fields = line.split(maxsplit=4)
        entry = Exclusion(*fields) if len(fields) == 5 else None
        if (entry is None or entry.system not in SYSTEMS.values() or entry.kind not in ("fails", "flaky")
                or not re.fullmatch(r"\w+", entry.test) or not re.fullmatch(r"#\d+", entry.issue)):
            sys.exit(f"ERROR: {path}:{number}: expected <os> <test> #<issue> fails|flaky <reason>")
        if any(entry[:2] == other[:2] for other in entries):
            sys.exit(f"ERROR: {path}:{number}: {entry.test} is named twice for {entry.system}")
        entries.append(entry)
    return entries


def list_tests(arguments: list[str]) -> set[str]:
    result = subprocess.run([*CTEST, *arguments, "--show-only=json-v1"], stdout=subprocess.PIPE)
    if result.returncode != 0:
        sys.exit(result.returncode)
    # With --test-dir, ctest prints the directory before the JSON.
    text = result.stdout.decode("utf-8", errors="replace")
    return {test["name"] for test in json.loads(text[text.index("{"):])["tests"]}


def run_tests(arguments: list[str]) -> tuple[int, int]:
    """Passes the output on as it comes. Returns the exit code and how many tests ran."""
    count = 0
    with subprocess.Popen([*CTEST, *arguments], stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as process:
        for line in process.stdout:
            sys.stdout.buffer.write(line)
            sys.stdout.buffer.flush()
            summary = SUMMARY.search(line)
            if summary:
                count = int(summary[1])
    return process.returncode, count


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(allow_abbrev=False, usage=__doc__)
    parser.add_argument("--os", choices=sorted(SYSTEMS.values()), default=SYSTEMS.get(sys.platform))
    parser.add_argument("--exclusions", type=Path, default=EXCLUSIONS)
    options, arguments = parser.parse_known_args(argv)
    if any(argument.split("=")[0] in OWN_OPTIONS for argument in arguments):
        parser.error(f"{', '.join(OWN_OPTIONS)} are set here; name the test in {options.exclusions}")
    excluded = [entry for entry in read_exclusions(options.exclusions) if entry.system == options.os]

    # Existence is checked without the caller's label filter.
    build = argparse.ArgumentParser(allow_abbrev=False, add_help=False)
    build.add_argument("--test-dir")
    build.add_argument("-C", "--build-config")
    place = build.parse_known_args(arguments)[0]
    known = list_tests([*(["--test-dir", place.test_dir] if place.test_dir else []),
                        *(["-C", place.build_config] if place.build_config else [])])
    missing = [entry.test for entry in excluded if entry.test not in known]
    if missing:
        print(f"ERROR: {options.exclusions} names tests that do not exist on {options.os}: "
              f"{', '.join(missing)}. Correct or delete the lines.", flush=True)
        return 1

    selected = list_tests(arguments)
    excluded = [entry for entry in excluded if entry.test in selected]

    # First, so that ctest's result files are those of the main run.
    passing = []
    for entry in excluded:
        if entry.kind == "fails":
            print(f"\n=== {entry.test} on its own, expected to fail ({entry.issue})", flush=True)
            if run_tests([*arguments, "-R", f"^{entry.test}$"])[0] == 0:
                passing.append(entry)

    print(f"\n=== Core tests on {options.os}", flush=True)
    names = "|".join(entry.test for entry in excluded)
    code, count = run_tests([*arguments, *(["-E", f"^({names})$"] if names else [])])

    print(f"\n{count} tests ran on {options.os}, {len(excluded)} left out")
    for entry in excluded:
        print(f"  {entry.test} ({entry.issue}, {entry.kind}): {entry.reason}")
    for entry in passing:
        print(f"ERROR: {entry.test} passes now. Delete its line from {options.exclusions} ({entry.issue}).")
    sys.stdout.flush()
    return code or (1 if passing else 0)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
