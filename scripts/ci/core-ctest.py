#!/usr/bin/env python3
"""Runs the Core tests with ctest, without the tests that core/tests/ci-exclusions.txt names.

  core-ctest.py [--os linux|macos|windows] [--exclusions FILE] <ctest arguments>

The ctest arguments go to ctest as they are, for example --test-dir, -C, --parallel, --timeout.
Fails when ctest fails, when a registered test that the file does not name was not started, when a
named test does not exist, and when a test of kind "fails" passes or does not run.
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
# From the lists after the summary. ctest counts a skipped test as passed and leaves out a disabled one.
NOT_RUN = re.compile(r"\s+\d+ - (\S+) \((Skipped|Disabled|Not Run)\)")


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
                or not re.fullmatch(r"[\w.]+", entry.test) or not re.fullmatch(r"#\d+", entry.issue)):
            sys.exit(f"ERROR: {path}:{number}: expected <os> <test> #<issue> fails|flaky <reason>")
        if any(entry[:2] == other[:2] for other in entries):
            sys.exit(f"ERROR: {path}:{number}: {entry.test} is named twice for {entry.system}")
        entries.append(entry)
    return entries


def list_tests(arguments: list[str]) -> list[str]:
    result = subprocess.run([*CTEST, *arguments, "--show-only=json-v1"], stdout=subprocess.PIPE)
    if result.returncode != 0:
        sys.exit(result.returncode)
    # With --test-dir, ctest prints the directory before the JSON.
    text = result.stdout.decode("utf-8", errors="replace")
    return [test["name"] for test in json.loads(text[text.index("{"):])["tests"]]


def run_tests(arguments: list[str]) -> tuple[int, int, list[str]]:
    """Passes the output on as it comes. Returns the exit code, how many tests ran and which did not."""
    ran, skipped = 0, []
    with subprocess.Popen([*CTEST, *arguments], stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as process:
        for line in process.stdout:
            sys.stdout.buffer.write(line)
            sys.stdout.buffer.flush()
            summary = SUMMARY.search(line)
            if summary:
                ran, skipped = int(summary[1]), []
            name = NOT_RUN.match(line.decode("utf-8", errors="replace"))
            if name:
                skipped.append(f"{name[1]} ({name[2]})")
                ran -= name[2] != "Disabled"
    return process.returncode, ran, skipped


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(allow_abbrev=False, usage=__doc__)
    parser.add_argument("--os", choices=sorted(SYSTEMS.values()), default=SYSTEMS.get(sys.platform))
    parser.add_argument("--exclusions", type=Path, default=EXCLUSIONS)
    options, arguments = parser.parse_known_args(argv)
    if any(argument.split("=")[0] in OWN_OPTIONS for argument in arguments):
        parser.error(f"{', '.join(OWN_OPTIONS)} are set here; name the test in {options.exclusions}")
    excluded = [entry for entry in read_exclusions(options.exclusions) if entry.system == options.os]

    # Without the caller's other arguments, because a label filter among them would hide tests.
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

    # First, so that ctest's result files are those of the main run.
    errors = []
    for entry in excluded:
        if entry.kind == "fails":
            print(f"\n=== {entry.test} on its own, expected to fail ({entry.issue})", flush=True)
            code, ran, _ = run_tests([*arguments, "-R", f"^{re.escape(entry.test)}$"])
            if ran == 0:
                errors.append(f"{entry.test} did not run, so nothing shows whether it still fails ({entry.issue}).")
            elif code == 0:
                errors.append(f"{entry.test} passes now. Delete its line from {options.exclusions}, "
                              f"or change it to flaky if it only passes now and then ({entry.issue}).")

    print(f"\n=== Core tests on {options.os}", flush=True)
    names = "|".join(re.escape(entry.test) for entry in excluded)
    code, ran, skipped = run_tests([*arguments, *(["-E", f"^({names})$"] if names else [])])

    if ran <= 0:
        errors.append("no test ran.")
    left_out = {entry.test for entry in excluded}
    expected = [test for test in known if test not in left_out]
    disabled = [name for name in skipped if name.endswith("(Disabled)")]
    not_started = len(expected) - ran - (len(skipped) - len(disabled))
    if not_started:
        selected = list_tests(arguments)
        names = [test for test in expected if test not in selected] + disabled
        errors.append(f"{not_started} of {len(known)} registered tests did not start: {', '.join(names)}. "
                      f"A test is left out only by a line in {options.exclusions}.")

    print(f"\nCore tests on {options.os}: {ran} ran, {len(skipped)} skipped, {len(excluded)} left out "
          f"of {len(known)} registered")
    for name in skipped:
        print(f"  skipped: {name}")
    for entry in excluded:
        print(f"  left out: {entry.test} ({entry.issue}, {entry.kind}): {entry.reason}")
    for error in errors:
        print(f"ERROR: {error}")
    sys.stdout.flush()
    return code or (1 if errors else 0)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
