"""Compare the installed C++ header surface with the repository's §16 inventory."""

import json
from pathlib import Path
import re
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[6]
MANIFEST = ROOT / "framework/doc/contract-inventory/terminators.json"
SPEC = (
    ROOT / "framework/doc/framework/common/spec/server/01-execution"
    / "01-submit-and-completion"
)
INCLUDE = ROOT / "framework/languages/cpp/framework/include"
FILTER = {
    "namespacePrefix": "zlink::framework",
    "nameSuffix": "_call_t",
    "excludedNamespaceSegments": ["detail"],
}
EMPTY_TYPES = {
    "zlink::framework::actor_join_call_t",
    "zlink::framework::spot_relocation_ready_call_t",
}
TERMINATORS = {"async": "async", "blocking": "submit", "yield": "yield"}
SPEC_COLUMNS = {
    "ko": {
        "language": "언어",
        "async": "일반 비동기 완료",
        "blocking": "동기 blocking",
        "yield": "Spot turn 반납",
        "interface": "언어별 interface owner",
    },
    "en": {
        "language": "Language",
        "async": "General async completion",
        "blocking": "Synchronous blocking",
        "yield": "Returning the Spot turn",
        "interface": "per-language interface owner",
    },
}


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError(f"duplicate JSON key in {pairs}")
    return result


def require(condition, message):
    if not condition:
        raise ValueError(message)


def spec_names(path, lang):
    section = re.split(r"^## ", path.read_text(encoding="utf-8"), flags=re.M)
    section = [part for part in section if part.startswith("16. ")]
    require(len(section) == 1, f"{path}: expected one §16 section")
    table = re.findall(r"^\|([^\n]*)\|[ \t]*$", section[0], re.M)
    require(table, f"{path}: missing §16 table")
    header, *rows = ([cell.strip() for cell in row.split("|")] for row in table)
    titles = SPEC_COLUMNS[lang]
    require(sorted(header) == sorted(titles.values()), f"{path}: invalid §16 table header")
    columns = {kind: header.index(title) for kind, title in titles.items()}
    require(all(len(row) == len(header) for row in rows), f"{path}: invalid §16 table row width")
    rows = [row for row in rows if row[columns["language"]] == "C++"]
    require(len(rows) == 1, f"{path}: expected one C++ row in §16")
    names = {}
    for kind in TERMINATORS:
        match = re.fullmatch(r"`([A-Za-z_]\w*)\([^)]*\)`", rows[0][columns[kind]])
        require(match, f"{path}: invalid C++ {kind} cell in §16")
        names[kind] = match[1]
    return names


def matches_filter(name):
    return (
        name.startswith(FILTER["namespacePrefix"] + "::")
        and name.endswith(FILTER["nameSuffix"])
        and set(name.split("::")).isdisjoint(FILTER["excludedNamespaceSegments"])
    )


def check(scanner, clang, *includes):
    cpp = json.loads(MANIFEST.read_text(), object_pairs_hook=unique_object)["languages"]["C++"]
    require(cpp["callTypeFilter"] == FILTER, f"C++ callTypeFilter must equal {FILTER}")
    require(cpp["terminators"] == TERMINATORS, f"C++ terminators must equal {TERMINATORS}")
    for lang in ("ko", "en"):
        path = SPEC.with_suffix(f".{lang}.md")
        require(spec_names(path, lang) == cpp["terminators"], f"{path}: C++ §16 names differ from manifest")

    registered = {}
    for row in cpp["callTypes"]:
        name, methods = row["type"], row["terminators"]
        require(name not in registered, f"duplicate manifest call type {name}")
        require(matches_filter(name), f"manifest call type outside filter {name}")
        require(
            isinstance(methods, list)
            and len(methods) == len(set(methods))
            and set(methods) <= set(TERMINATORS.values()),
            f"{name}: invalid manifest terminators {methods}",
        )
        if name in EMPTY_TYPES:
            require(row.get("otherMethods") == ["defer"], f"{name}: expected otherMethods [defer]")
        else:
            require("otherMethods" not in row, f"{name}: unexpected otherMethods")
        registered[name] = row
    require(
        {name for name, row in registered.items() if not row["terminators"]} == EMPTY_TYPES,
        f"manifest empty-terminator types must equal {sorted(EMPTY_TYPES)}",
    )

    scan = json.loads(subprocess.check_output([scanner, str(INCLUDE), clang, *includes]))
    actual = set()
    failures = []
    observed_empty = set()
    for visible, row in scan["surface"].items():
        methods = set(row["methods"]) & set(TERMINATORS.values())
        name = row["name"]
        if not row["named"] or not matches_filter(name):
            if methods:
                failures.append(f"outside filter: {visible} exposes {sorted(methods)} ({row['source']})")
            continue
        actual.add(name)
        if not methods:
            observed_empty.add(name)
        if name in EMPTY_TYPES and "defer" not in row["methods"]:
            failures.append(f"{visible}: public defer missing ({row['source']})")
        if name not in registered:
            failures.append(f"header only: {visible} ({row['source']})")
            continue
        expected = registered[name]
        if visible == name:
            path, line = row["source"].rsplit(":", 1)
            path = Path(path).relative_to(ROOT)
            match = re.fullmatch(r"(.+):([1-9][0-9]*)", expected["source"])
            if not match or str(path) != match[1]:
                failures.append(f"{name}: manifest source {expected['source']} differs from {path}:{line}")
            elif line != match[2]:
                print(f"NOTE {name}: manifest line {match[2]}, declaration line {line}")
        if methods != set(expected["terminators"]):
            failures.append(f"{visible}: header {sorted(methods)}, manifest {expected['terminators']}")
    require(actual, "no public call types found")
    for name in sorted(registered.keys() - actual):
        failures.append(f"manifest only: {name} ({registered[name]['source']})")
    if observed_empty != EMPTY_TYPES:
        failures.append(f"header empty-terminator types {sorted(observed_empty)} differ from {sorted(EMPTY_TYPES)}")
    require(not failures, "\nFAIL ".join(failures))
    print(f"PASS {scan['headers']} installed headers, {len(actual)} call types, {len(observed_empty)} defer-only types, §16 ko/en")


if __name__ == "__main__":
    try:
        check(*sys.argv[1:])
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        print(f"FAIL {error}", file=sys.stderr)
        sys.exit(1)
