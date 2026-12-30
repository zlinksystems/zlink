# SPDX-License-Identifier: MPL-2.0
"""Count individual test cases from GoogleTest, VSTest, Gradle and Node reports."""

import os
import sys
from collections import Counter
from pathlib import Path
from xml.etree import ElementTree


def cases(path):
    root = ElementTree.parse(path)
    for item in root.iter():
        tag = item.tag.rsplit("}", 1)[-1]
        if tag == "UnitTestResult":
            outcome = {"Passed": "passed", "NotExecuted": "skipped"}.get(
                item.get("outcome"), "failed"
            )
            yield item.attrib["testName"], outcome
        elif tag == "testcase":
            name = ".".join(filter(None, (item.get("classname"), item.attrib["name"])))
            if item.find("failure") is not None or item.find("error") is not None:
                yield name, "failed"
            elif (
                item.find("skipped") is not None
                or item.get("status") in ("notrun", "disabled")
                or item.get("result") == "skipped"
            ):
                yield name, "skipped"
            else:
                yield name, "passed"


def summarize(language, directory, status, live=False):
    counts = Counter()
    skipped = []
    # A mocked client test can pass even if the integration fixture skipped.
    required = {
        "cpp": ("EtcdLive.", "Etcd/"),
        "dotnet": ("EtcdIntegrationTests.", "AuthorityIsolationContracts.Etcd"),
        "java": ("ZLinkEtcdLiveTest.", "ZLinkAuthorityIsolationProviderTest.etcd"),
        "node": (
            "etcd spi.",
            "1 MiB request: etcd provider",
            "etcd counter condition ",
            "through the etcd Location Store",
        ),
    }
    missing = set(required[language])
    if live:
        live_groups = {
            "cpp": (
                "EtcdLive.KeysOnly", "EtcdLive.Conditions",
                "Etcd/LocationContention", "Etcd/LocationStoreCounters",
            ),
            "dotnet": (
                "Authenticated_mutual_tls", "Real_cluster_supports",
                "EtcdCreationContentionContracts.", "EtcdConnectionRecoveryTests.",
            ),
            "java": (
                "authenticatedMutualTlsPreservesRevisionAndKeysOnlyOmitsValues",
                "wrongPasswordIsStoreFailure", "untrustedCaIsStoreFailure",
                "wrongHostnameIsStoreFailure", "missingClientIdentityIsStoreFailure",
                "concurrent128AddWritesNearLimitAcceptExactLimit",
                "realEtcdConditionsExpirationMaximumBatchAndSnapshotPage",
            ),
            "node": (
                "etcd live mTLS", "three processes write about once a second",
                "etcd.provider-clock-independent", "etcd.manager-wall-clock-jumps",
                "rejects wrong password", "rejects missing credentials", "rejects wrong CA",
                "rejects wrong hostname", "rejects missing client identity",
            ),
        }
        missing.update(live_groups[language])
    for report in sorted(directory.glob("*.*")):
        if report.suffix not in (".trx", ".xml"):
            continue
        try:
            results = list(cases(report))
        except (ElementTree.ParseError, KeyError, OSError) as error:
            print(f"Cannot read {report}: {error}", file=sys.stderr)
            status = 1
            continue
        for name, outcome in results:
            counts[outcome] += 1
            if outcome == "passed":
                missing.difference_update([group for group in missing if group in name])
            if outcome == "skipped":
                skipped.append(name)
    summary = (
        f"### {language}\n\n"
        f"Passed: {counts['passed']} | Failed: {counts['failed']} | "
        f"Skipped: {counts['skipped']} | Run failed: {bool(status)}\n"
    )
    for name in skipped:
        summary += f"- Skipped: `{name}`\n"
    for group in sorted(missing):
        summary += f"\nNo passing live test matching `{group}`.\n"
        status = 1
    print(summary)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as output:
            output.write(summary + "\n")
    return bool(status or (live and skipped) or counts["failed"] or not counts["passed"])


if __name__ == "__main__":
    sys.exit(summarize(sys.argv[1], Path(sys.argv[2]), int(sys.argv[3] != "success"), "--live" in sys.argv[4:]))
