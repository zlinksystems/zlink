#!/usr/bin/env python3
"""Put the license texts of everything a prebuilt Framework archive holds into share/licenses.

Usage: collect-licenses.py <conan-graph.json> <prefix>

The shared libraries of the archive contain the third-party packages of the Conan graph and the
sources vendored for Core and UDP. Each gets a folder with the license files it ships, copied as
they are. A vendored source without such a file carries the text in the first comment of its
header. A package without any license text stops the build.
"""

import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

CPP_DIR = Path(__file__).resolve().parents[1]
REPOSITORY = CPP_DIR.parents[2]

OWN = {
    "zlink-framework": "framework/LICENSE",
    "zlink": "LICENSE",
    "zlink-http-client": "framework/languages/cpp/http-client/LICENSE",
}
VENDORED = {
    "boost": "core/external/boost/LICENSE_1_0.txt",
    "moodycamel": "core/external/moodycamel/LICENSE",
    "sha1": "core/external/sha1/license.txt",
    "wepoll": "core/external/wepoll/license.txt",
    "yojimbo": "core/udp/external/yojimbo/LICENCE",
}
VENDORED_HEADERS = {
    "netcode": "core/udp/external/yojimbo/netcode/netcode.h",
    "reliable": "core/udp/external/yojimbo/reliable/reliable.h",
    "serialize": "core/udp/external/yojimbo/serialize/serialize.h",
    "libsodium": "core/udp/external/yojimbo/sodium/sodium.h",
    "tlsf": "core/udp/external/yojimbo/tlsf/tlsf.h",
}


def fail(message):
    print(f"collect-licenses: {message}", file=sys.stderr)
    sys.exit(1)


def packages(graph_file):
    """(name, reference) of the packages whose binaries the build used, not its tools."""
    nodes = json.loads(Path(graph_file).read_text(encoding="utf-8"))["graph"]["nodes"].values()
    for node in nodes:
        if node["context"] != "host" or node["recipe"] == "Consumer" or node["binary"] == "Skip":
            continue
        if not node["prev"]:
            fail(f'{node["ref"]} has no built package')
        yield node["ref"].partition("/")[0], f'{node["ref"]}:{node["package_id"]}#{node["prev"]}'


def header_notice(header):
    text = header.read_text(encoding="utf-8")
    comment = next((match.group(0) for match in re.finditer(r"/\*.*?\*/", text, re.DOTALL)
                    if re.search(r"redistribution|permission", match.group(0), re.IGNORECASE)), None)
    if comment is None:
        fail(f"{header} has no license comment")
    return comment + "\n"


def main():
    if len(sys.argv) != 3:
        fail("usage: collect-licenses.py <conan-graph.json> <prefix>")
    licenses = Path(sys.argv[2]) / "share" / "licenses"
    for name, source in {**OWN, **VENDORED}.items():
        (licenses / name).mkdir(parents=True, exist_ok=True)
        shutil.copyfile(REPOSITORY / source, licenses / name / "LICENSE")
    for name, source in VENDORED_HEADERS.items():
        (licenses / name).mkdir(parents=True, exist_ok=True)
        (licenses / name / "LICENSE").write_text(
            header_notice(REPOSITORY / source), encoding="utf-8", newline="\n")
    for name, reference in packages(sys.argv[1]):
        folder = subprocess.run(["conan", "cache", "path", reference], check=True,
                                stdout=subprocess.PIPE, text=True).stdout.strip()
        source = Path(folder) / "licenses"
        if not source.is_dir() or not any(source.iterdir()):
            fail(f"{reference} has no license files")
        shutil.copytree(source, licenses / name, dirs_exist_ok=True)
    print(f"licenses: {', '.join(sorted(folder.name for folder in licenses.iterdir()))}")


if __name__ == "__main__":
    main()
