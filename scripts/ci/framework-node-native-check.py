#!/usr/bin/env python3
"""Fails unless the Node framework package holds the native files of every platform, each exactly once.

Usage: framework-node-native-check.py <package folder or packed .tgz>
The platforms and their issuer files come from framework-udp-issuer-platforms.json, which also gives
framework-release.yml its build and check jobs.
"""

import collections
import json
import sys
import tarfile
from pathlib import Path

TABLE = Path(__file__).with_name("framework-udp-issuer-platforms.json")
SOURCES = "native/connect-token/"


def expected():
    return {f"native/{entry['folder']}/{file}"
            for entry in json.loads(TABLE.read_text(encoding="utf-8"))["include"]
            for file in ("zlink_connect_token.node", entry["issuer"])}


def listed(package):
    if package.is_dir():
        return [path.relative_to(package).as_posix() for path in package.glob("native/**/*") if path.is_file()]
    with tarfile.open(package) as archive:
        return [member.name.removeprefix("package/") for member in archive if not member.isdir()]


def problems(names):
    wanted = expected()
    found = collections.Counter(
        name for name in names if name.startswith("native/") and not name.startswith(SOURCES))
    return [f"{name}: found {found[name]}, expected {int(name in wanted)}"
            for name in sorted(wanted | found.keys()) if found[name] != int(name in wanted)]


def main():
    package = Path(sys.argv[1])
    wrong = problems(listed(package))
    for problem in wrong:
        print(f"::error::{package.name}: {problem}")
    if not wrong:
        print("\n".join([f"{package.name} holds:", *sorted(expected())]))
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
