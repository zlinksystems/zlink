#!/usr/bin/env python3
"""Validate the test report for one Redis inventory matrix invocation."""

import json
import re
import sys
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path


def results(language, path):
    if language == "node":
        tap = path.read_text()
        cases = re.findall(r"^(ok|not ok) (\d+) - (.+)$", tap, re.MULTILINE)
        if cases:
            plan = re.findall(r"^1\.\.(\d+)$", tap, re.MULTILINE)
            if plan != [str(len(cases))] or [int(n) for _, n, _ in cases] != list(
                range(1, len(cases) + 1)
            ):
                raise ValueError("incomplete TAP plan or test numbering")
        for outcome, _, title in cases:
            title, _, directive = title.partition(" # ")
            name = title.removeprefix("Redis inventory matrix: ")
            if directive:
                yield name, "skipped" if directive.upper().startswith(("SKIP", "TODO")) else "failed"
            else:
                yield name, "passed" if outcome == "ok" else "failed"
        return

    report = ET.parse(path).getroot()
    if language == "dotnet":
        for case in report.iterfind("./{*}Results/{*}UnitTestResult"):
            title = case.attrib["testName"]
            match = re.fullmatch(r'.*\.SharedInventory\(name: "([^"]+)"\)', title)
            name = match[1] if match else title
            outcome = case.attrib["outcome"]
            yield name, {"Passed": "passed", "NotExecuted": "skipped"}.get(outcome, "failed")
        return

    for case in report.iter("testcase"):
        name = case.attrib["name"]
        if language == "cpp":
            name = name.removeprefix("shared_inventory/").replace("_", "-")
        if case.find("failure") is not None or case.find("error") is not None:
            yield name, "failed"
        elif case.find("skipped") is not None or case.get("status") == "notrun":
            yield name, "skipped"
        else:
            yield name, "passed"


def main():
    mode, language, path, golden_path = sys.argv[1:]
    golden = json.loads(Path(golden_path).read_text())
    # Empty inventory has no stored participants or pages and is covered by the codec tests.
    accepted = {item["name"] for item in golden["cases"] if item["name"] != "empty-0"}
    accepted.add(golden["directJoin"]["name"])
    rejected = {item["name"] for item in golden["rejected"]}
    expected = rejected if mode == "mutate" else accepted | rejected

    try:
        cases = list(results(language, Path(path)))
    except (OSError, ET.ParseError, ValueError, KeyError) as error:
        print(f"{path}: {error}", file=sys.stderr)
        return 1
    counts = Counter(outcome for _, outcome in cases)
    names = Counter(name for name, _ in cases)
    print(
        len(cases),
        len(expected),
        counts["skipped"],
        counts["failed"],
        sum(name in accepted and outcome == "passed" for name, outcome in cases),
        sum(name in rejected and outcome == "passed" for name, outcome in cases),
    )
    missing = expected - names.keys()
    unexpected = names.keys() - expected
    duplicates = {name for name, count in names.items() if count > 1}
    if missing or unexpected or duplicates:
        print(
            f"{path}: missing={sorted(missing)}, unexpected={sorted(unexpected)}, "
            f"duplicates={sorted(duplicates)}",
            file=sys.stderr,
        )
    return int(bool(missing or unexpected or duplicates or counts["skipped"] or counts["failed"]))


if __name__ == "__main__":
    sys.exit(main())
