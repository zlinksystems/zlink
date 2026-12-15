"""Compare the installed C++ header surface with the repository's §16 inventory."""

from collections import Counter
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
CPP = ROOT / "framework/languages/cpp"
FRAMEWORK_ROOTS = ["common/include", "framework/include"]
EXCLUDED_PACKAGES = [{
    "name": "connector/engines/unreal/Source/ZLinkStreamConnector/Public",
    "reason": "The Unreal public headers require the Unreal Engine SDK.",
}]
FILTER = {
    "namespacePrefix": "zlink::framework",
    "nameSuffix": "_call_t",
    "excludedNamespaceSegments": ["detail"],
}
EMPTY_TYPES = {
    "zlink::framework::actor_join_call_t",
    "zlink::framework::spot_relocation_ready_call_t",
}
PACKAGE_FILTERS = {
    "extensions": {
        "includeRoots": [
            "extensions/framework-codec-messagepack/include",
            "extensions/framework-codec-protobuf/include",
            "extensions/framework-locations-etcd/include",
            "extensions/framework-locations-postgresql/include",
            "extensions/framework-locations-redis/include",
        ],
        "namespacePrefixes": [
            "zlink::framework::etcd", "zlink::framework::postgresql",
            "zlink::framework::redis",
            "zlink::framework_codecs", "zlink::stream_connector::codecs",
        ],
        "nameSuffix": "_call_t",
        "excludedNamespaceSegments": ["detail"],
    },
    "httpClient": {
        "includeRoots": ["http-client/include"],
        "namespacePrefixes": ["zlink::http_client"],
        "nameSuffix": "request_builder_t",
        "excludedNamespaceSegments": ["detail"],
    },
    "streamConnector": {
        "includeRoots": [
            "connector/core/include", "connector/e2e-client/include",
            "connector/throwing-adapter/include",
        ],
        "namespacePrefixes": [
            "zlink::stream_connector", "zlink::stream_connector_throwing",
            "zlink::stream_e2e_client",
        ],
        "nameSuffix": "_call_t",
        "excludedNamespaceSegments": ["detail"],
    },
}
LIFECYCLE = {
    "zlink::stream_e2e_client::coroutine_connector_t::lifecycle_call_t": {"async", "submit"},
}
COROUTINE_HOOKS = [
    {
        "name": "zlink::framework::request_task_t::promise_type::await_transform",
        "signature": signature,
        "header": (
            "framework/languages/cpp/framework/include/zlink/framework/contracts/"
            "dispatch/request_task.hpp"
        ),
    }
    for signature in ("auto (detail::request_admission_source_t)", "decltype(auto) (T &&)")
]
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


def matches_filter(name, filter_rule):
    prefixes = filter_rule.get("namespacePrefixes") or [filter_rule["namespacePrefix"]]
    return (
        any(name.startswith(prefix + "::") for prefix in prefixes)
        and name.endswith(filter_rule["nameSuffix"])
        and set(name.split("::")).isdisjoint(filter_rule["excludedNamespaceSegments"])
    )


def read_methods(row, field):
    values = row[field] if field == "terminators" else row.get(field, [])
    require(
        isinstance(values, list)
        and all(isinstance(value, str) and value for value in values)
        and len(values) == len(set(values)),
        f"{row['type']}: invalid {field} {values}",
    )
    return set(values)


def installed_header_roots():
    roots = set()
    for cmake in (CPP / "CMakeLists.txt", CPP / "connector/CMakeLists.txt"):
        source = re.sub(r"(?m)^\s*#.*$", "", cmake.read_text(encoding="utf-8"))
        for rule in re.findall(r"(?mi)^\s*install\s*\(\s*DIRECTORY\s+([^)]*)\)", source):
            args = [quoted or bare for quoted, bare in re.findall(r'"([^"]*)"|([^\s"]+)', rule)]
            destination = args.index("DESTINATION")
            dest = args[destination + 1]
            if not (dest == "include" or dest.startswith(("include/", "${CMAKE_INSTALL_INCLUDEDIR}"))):
                continue
            for source_dir in args[:destination]:
                if source_dir in (
                    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX}/include/",
                    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/include/",
                ):
                    # Core and binding dependencies have separate release packages.
                    continue
                path = source_dir.replace("${ZLINK_FRAMEWORK_CPP_DIR}/", str(CPP) + "/")
                require("$" not in path, f"{cmake}: unresolved installed header root {source_dir}")
                roots.add(str((cmake.parent / path).resolve().relative_to(CPP)))
    return roots


def check(scanner, clang, *includes):
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    require("overloadCounts에는 regular 또는 callback 한 종류가 2개 이상일 때만" in manifest["description"],
            "manifest description must state the overloadCounts omission rule")
    cpp = manifest["languages"]["C++"]
    require(cpp["terminators"] == TERMINATORS, f"C++ terminators must equal {TERMINATORS}")
    for lang in ("ko", "en"):
        path = SPEC.with_suffix(f".{lang}.md")
        require(spec_names(path, lang) == cpp["terminators"], f"{path}: C++ §16 names differ from manifest")

    # Scan the CMake install roots together so aliases and return types can cross components.
    # The common headers are installed by both Framework and StreamConnector.
    roots = list(FRAMEWORK_ROOTS)
    inventories = {}
    for package, rule in PACKAGE_FILTERS.items():
        inventories[package] = manifest["packages"][package]["languages"]["C++"]
        roots.extend(rule["includeRoots"])
    require(cpp["includeRoots"] == FRAMEWORK_ROOTS, "C++ framework include roots differ from the fixed scan")
    require(cpp["excludedPackages"] == EXCLUDED_PACKAGES, "C++ excluded header roots differ from fixed exclusions")
    fixed = set(roots) | {item["name"] for item in EXCLUDED_PACKAGES}
    installed = installed_header_roots()
    require(fixed == installed,
            f"C++ installed header roots differ from the fixed scan: installed only {sorted(installed - fixed)}, "
            f"fixed only {sorted(fixed - installed)}")
    inventories["framework"] = cpp
    filters = {**PACKAGE_FILTERS, "framework": FILTER}
    empty = {"framework": EMPTY_TYPES, "streamConnector": set(LIFECYCLE)}

    def package_of(name):
        return next((key for key, rule in filters.items() if matches_filter(name, rule)), None)

    registered = {}
    section_names = set(TERMINATORS.values())
    for package, inventory in inventories.items():
        require(inventory["callTypeFilter"] == filters[package], f"{package}: incorrect C++ callTypeFilter")
        rows = inventory["callTypes"]
        require(isinstance(rows, list), f"{package}: C++ callTypes must be an array")
        empty_rows = set()
        for row in rows:
            name = row["type"]
            require(name not in registered, f"duplicate manifest call type {name}")
            require(package_of(name) == package, f"{package}: manifest call type outside filter {name}")
            terminators = read_methods(row, "terminators")
            callbacks = read_methods(row, "callbackTerminators")
            other = read_methods(row, "otherMethods")
            require(terminators | callbacks <= section_names, f"{name}: invalid §16 terminators")
            require(other & section_names == LIFECYCLE.get(name, set()), f"{name}: unexpected §16 name in otherMethods")
            require(terminators.isdisjoint(other), f"{name}: terminators overlap otherMethods")
            if package == "framework":
                require(other == ({"defer"} if name in EMPTY_TYPES else set()), f"{name}: unexpected otherMethods")
                require(not callbacks, f"{name}: unexpected callbackTerminators")
            if not terminators:
                empty_rows.add(name)
            registered[name] = row
        require(
            empty_rows == empty.get(package, set()),
            f"{package}: manifest empty-terminator types {sorted(empty_rows)} differ from {sorted(empty.get(package, set()))}",
        )

    require(cpp["unresolvedReturnExceptions"] == COROUTINE_HOOKS, "incorrect C++ unresolvedReturnExceptions")
    callback_exceptions = cpp.get("callbackExceptions", [])
    require(len(callback_exceptions) == 2 and all(
        entry.get("reason") and entry.get("signature") and entry.get("header")
        and entry.get("name", "").endswith("::async")
        for entry in callback_exceptions
    ), "C++ callbackExceptions must record each exact async signature and reason")
    scan = json.loads(subprocess.check_output([scanner, clang, *(CPP / root for root in roots), "--", *includes]))
    scanned_surface = {row["name"]: row for row in scan["surface"].values()}
    for exception in callback_exceptions:
        owner, method = exception["name"].rsplit("::", 1)
        require(method == "async" and owner in scanned_surface
                and method in scanned_surface[owner]["callbacks"],
                f"manifest callback exception is not an observed callback: {exception['name']}")
    unresolved = []
    failures = []
    for row in scan["unresolvedReturns"]:
        path, _ = row["source"].rsplit(":", 1)
        hook = {"name": row["name"], "signature": row["signature"], "header": str(Path(path).relative_to(ROOT))}
        unresolved.append(hook)
        if hook in COROUTINE_HOOKS:
            print(f"NOTE {hook['name']}: undeduced coroutine hook {hook['signature']} ({row['source']})")
        else:
            failures.append(f"{hook['name']}: cannot resolve returned type {hook['signature']} ({row['source']})")
    require(
        sorted(unresolved, key=lambda row: tuple(sorted(row.items())))
        == sorted(COROUTINE_HOOKS, key=lambda row: tuple(sorted(row.items()))),
        "\nFAIL ".join(failures or ["C++ unresolved coroutine hooks differ from the fixed exceptions"]),
    )

    counts = dict.fromkeys(inventories, 0)
    actual = set()
    for visible, row in scan["surface"].items():
        methods = set(row["methods"]) & section_names
        name = row["name"]
        package = package_of(name) if row["named"] else None
        if package is None:
            if methods:
                failures.append(f"outside filter: {visible} exposes {sorted(methods)} ({row['source']})")
            continue
        if name not in actual:
            counts[package] += 1
            actual.add(name)
        if name not in registered:
            failures.append(f"header only: {visible} ({row['source']})")
            continue
        expected = registered[name]
        if visible == name:
            path, line = row["source"].rsplit(":", 1)
            path = Path(path).relative_to(ROOT)
            package_roots = filters[package].get("includeRoots", FRAMEWORK_ROOTS)
            if not any((ROOT / path).is_relative_to(CPP / root) for root in package_roots):
                failures.append(f"{name}: {path} is outside the {package} installed header roots")
            match = re.fullmatch(r"(.+):([1-9][0-9]*)", expected["source"])
            if not match or str(path) != match[1]:
                failures.append(f"{name}: manifest source {expected['source']} differs from {path}:{line}")
            elif line != match[2]:
                print(f"NOTE {name}: manifest line {match[2]}, declaration line {line}")
        if package == "framework":
            observed = {
                "terminators": set(row["completion"]) & section_names,
                "otherMethods": set(row["methods"]) & {"defer"},
                "callbackTerminators": set(row["callbacks"]),
            }
        else:
            completions = set(row["completion"])
            observed = {
                "terminators": (completions & section_names) - LIFECYCLE.get(name, set()),
                "otherMethods": (completions - section_names) | (completions & LIFECYCLE.get(name, set())),
                "callbackTerminators": set(row["callbacks"]),
            }
        regular = Counter(row["completion"])
        callback = Counter(row["callbacks"])
        overloads = {
            method: {"regular": regular[method], "callback": callback[method]}
            for method in sorted(section_names)
            if regular[method] > 1 or callback[method] > 1
        }
        recorded = expected.get("overloadCounts", {})
        for method in sorted(overloads.keys() | recorded.keys()):
            if overloads.get(method) != recorded.get(method):
                failures.append(f"{visible}.{method}: overload counts public "
                                f"{json.dumps(overloads.get(method))}, manifest {json.dumps(recorded.get(method))}")
        for field, observed_names in observed.items():
            if observed_names != read_methods(expected, field):
                failures.append(f"{visible}: {field} header {sorted(observed_names)}, manifest {expected.get(field, [])}")
    for name in sorted(registered.keys() - actual):
        failures.append(f"manifest only: {name} ({registered[name]['source']})")
    require(not failures, "\nFAIL ".join(failures))
    require(all(counts[key] for key in counts if key != "extensions"), "C++ package call inventory is empty")
    totals = ", ".join(f"{name} {count}" for name, count in counts.items())
    print(f"PASS {scan['headers']} installed headers, call types ({totals}), §16 ko/en")


if __name__ == "__main__":
    try:
        check(*sys.argv[1:])
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        print(f"FAIL {error}", file=sys.stderr)
        sys.exit(1)
