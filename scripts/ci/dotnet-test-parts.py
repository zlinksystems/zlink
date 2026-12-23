#!/usr/bin/env python3
"""Splits one .NET test project over processes and proves that every test ran exactly once.

dotnet-test.sh discovers the tests, runs the parts at the same time and calls this script:

  plan <folder> <parts> <base filter>  read listed.txt, write filter-1 .. filter-<parts> and
                                       filter-alone
  verify <folder> <parts>              compare listed.txt with the trx files of all parts

A test class belongs to the part its name hashes to, so a new class needs no entry here.
"""

from __future__ import annotations

import hashlib
import sys
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path

# These assert an upper bound on real time, which a busy machine can miss. They run by
# themselves after the parallel parts. Nothing else belongs here: a test that fails next
# to other processes for another reason has a defect to find.
UNIT = "Zlink.Framework.UnitTests"
ALONE = {
    f"{UNIT}.ClientServerChannelRuntimeTests.ClientRequestExpiresAtRequestDeadlineBeforeLateServerStarts": "ends within 1 s",
    f"{UNIT}.Runtime.EntrySpotActorDispatchTests.ReadyUserSpot_ExpiredOwnerIsUnavailableAndAuthorityRemains": "decides within 1 s",
    f"{UNIT}.DrainCoordinatorTests.Serving_Weight_Store_Failure_Consumes_First_Terminal_After_Admission_Seal": "drains within 2 s",
    f"{UNIT}.DrainCoordinatorTests.Marker_Store_Failure_Consumes_First_Terminal_After_Admission_Seal": "drains within 2 s",
    f"{UNIT}.DrainCoordinatorTests.Shutdown_Publication_Failure_Consumes_First_Terminal": "stops within one polling interval",
    f"{UNIT}.DrainCoordinatorTests.Shutdown_Success_Consumes_First_Terminals_Without_Polling": "stops within one polling interval",
    f"{UNIT}.DrainCoordinatorTests.Shutdown_Owner_Cleanup_Failure_Consumes_First_Terminal": "stops within one polling interval",
    f"{UNIT}.AutoConnectReconcilerTests.Hung_AutoConnect_Read_Enters_FailStatic_At_The_Lease_Renew_Bound": "ends within 1 s",
    f"{UNIT}.CompletionDispatcherIsolationTests.OneSecondBlockedCallerDoesNotDelayAnotherCaller": "replies within 1 s",
    f"{UNIT}.Runtime.ActorHandoffDrainTests.RejectedJoin_ShutdownDoesNotWaitForReplyCache": "shuts down within 2 s",
    f"{UNIT}.ClientServerShutdownReplyTimeoutTests.ClientServer_shutdown_after_client_disconnect_completes_within_deadline": "stops within 2.2 s",
    f"{UNIT}.SingleDealerClientTests.BackpressuredRequest_ExpiresAtOriginalAbsoluteDeadlineEvenWhenAdmittedLate": "400 ms deadline ends within 600 ms",
}


def method(display_name: str) -> str:
    """`Namespace.Class.Method` of a display name; theories add `(arguments)`."""
    return display_name.split("(", 1)[0].strip()


def read_listed(folder: Path) -> list[str]:
    """Display names printed by `dotnet test --list-tests`, one per line after its heading."""
    lines = (folder / "listed.txt").read_text(encoding="utf-8", errors="replace").splitlines()
    listed = [line.strip() for line in lines if line.startswith("    ") and line.strip()]
    # Dropping such a line here would drop the test from the plan and from the check alike.
    if unreadable := [name for name in listed if "." not in method(name)]:
        raise ValueError(f"no Namespace.Class.Method in the test list: {unreadable[:5]}")
    return listed


def part_of(class_name: str, parts: int) -> int:
    return int(hashlib.sha256(class_name.encode()).hexdigest(), 16) % parts + 1


def make_filters(listed: list[str], parts: int, base: str) -> dict[str, str]:
    methods = {method(name) for name in listed}
    classes = sorted({name.rpartition(".")[0] for name in methods})
    if unknown := sorted(ALONE.keys() - methods):
        raise ValueError(f"listed to run alone but not discovered, renamed? {', '.join(unknown)}")
    not_alone = "".join(f"&FullyQualifiedName!={name}" for name in sorted(ALONE))
    filters = {}
    for part in range(1, parts + 1):
        own = "|".join(f"FullyQualifiedName~{name}." for name in classes if part_of(name, parts) == part)
        # dotnet test runs everything when it gets no filter, so never write an empty one.
        if not own:
            raise ValueError(f"no test class for part {part}")
        filters[str(part)] = f"({base})&({own}){not_alone}"
    filters["alone"] = f"({base})&({'|'.join(f'FullyQualifiedName={name}' for name in sorted(ALONE))})"
    return filters


def read_results(trx: Path) -> list[str]:
    namespace = "{http://microsoft.com/schemas/VisualStudio/TeamTest/2010}"
    return [result.get("testName") for result in ET.parse(trx).getroot().iter(f"{namespace}UnitTestResult")]


def check(listed: list[str], ran: dict[str, list[str]]) -> list[str]:
    errors = []
    expected = Counter(map(method, listed))
    counts = {part: Counter(map(method, names)) for part, names in ran.items()}
    without_arguments = set(listed)
    if not expected:
        errors.append("no tests were discovered")
    for name in sorted(expected.keys() | {name for count in counts.values() for name in count}):
        owners = [part for part, count in counts.items() if count[name]]
        total = sum(count[name] for count in counts.values())
        if not owners:
            errors.append(f"{name} did not run")
        elif len(owners) > 1:
            errors.append(f"{name} ran in parts {', '.join(owners)}")
        # A theory whose data cannot be serialized is discovered as one test without
        # arguments and reports one result per row.
        elif total != expected[name] and not (expected[name] == 1 and name in without_arguments):
            errors.append(f"{name}: {expected[name]} discovered, {total} ran")
    return errors


def main(argv: list[str]) -> int:
    command, folder, parts = argv[0], Path(argv[1]), int(argv[2])
    listed = read_listed(folder)
    if command == "plan":
        for part, expression in make_filters(listed, parts, argv[3]).items():
            # No newline: Git Bash would keep the carriage return.
            (folder / f"filter-{part}").write_text(expression, encoding="utf-8", newline="")
        return 0
    names = [*(str(part) for part in range(1, parts + 1)), "alone"]
    ran = {name: read_results(folder / f"part-{name}" / "test.trx") for name in names}
    errors = check(listed, ran)
    sizes = " + ".join(f"{len(results)}{' alone' if name == 'alone' else ''}" for name, results in ran.items())
    print(f"Discovered {len(listed)} tests, ran {sizes} = {sum(map(len, ran.values()))}")
    for error in errors[:50]:
        print(f"::error::{error}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
