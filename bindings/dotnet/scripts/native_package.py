#!/usr/bin/env python3
"""Prepares and checks the native files of the Zlink NuGet package.

Zlink.csproj owns the list of platforms and files (its ZLinkNativeFile items). The release workflow gets
its runners from `matrix`, one platform's files from `stage`, and `check` compares the finished package
with the list and with the checksums of the Core release.
"""

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import NamedTuple
from xml.etree import ElementTree

REPOSITORY = Path(__file__).resolve().parents[3]
PROJECT = REPOSITORY / "bindings/dotnet/src/Zlink/Zlink.csproj"
RUNNERS = REPOSITORY / "framework/languages/cpp/packaging/prebuilt-platforms.json"
VERSION = REPOSITORY / "VERSION"


class Platform(NamedTuple):
    rid: str
    core: str
    files: tuple


def core_version():
    return re.search(r"^LIBZLINK_VERSION=(.+)$", VERSION.read_text(encoding="utf-8"), re.M).group(1)


def platforms(version):
    return [Platform(item.get("Rid"), item.get("CorePlatform"),
                     tuple(item.get("Include").replace("$(ZLinkCoreVersion)", version).split(";")))
            for item in ElementTree.parse(PROJECT).iter("ZLinkNativeFile")]


def is_issuer(file):
    return "udp_issuer" in file


def matrix():
    """Returns the GitHub Actions matrix, with the runners that build the C++ packages."""
    runners = {entry["platform"]: entry["runner"]
               for entry in json.loads(RUNNERS.read_text(encoding="utf-8"))["include"]}
    return {"include": [{"rid": platform.rid, "platform": platform.core, "runner": runners[platform.core]}
                        for platform in platforms(core_version())]}


def linux_requirements(library):
    """Returns the shared libraries and the newest glibc version that an ELF library needs."""
    def readelf(option):
        return subprocess.run(["readelf", "--wide", option, str(library)], check=True, text=True,
                              stdout=subprocess.PIPE).stdout

    needed = set(re.findall(r"\(NEEDED\).*\[(.+)\]", readelf("--dynamic")))
    versions = re.findall(r"\bGLIBC_([0-9.]+)", readelf("--version-info"))
    return needed, max(tuple(map(int, version.split("."))) for version in versions)


def check_linux_issuer(core, issuer):
    core_needed, core_glibc = linux_requirements(core)
    needed, glibc = linux_requirements(issuer)
    print(f"{issuer.name} needs {', '.join(sorted(needed))}; glibc {'.'.join(map(str, glibc))}"
          f" (Core: {'.'.join(map(str, core_glibc))})")
    # The dynamic loader itself (ld-linux-aarch64.so.1) is always there.
    extra = {name for name in needed - core_needed if not name.startswith("ld-linux")}
    if extra:
        raise SystemExit(f"{issuer.name} needs libraries that Core does not: {', '.join(sorted(extra))}")
    if glibc > core_glibc:
        raise SystemExit(f"{issuer.name} needs a newer glibc than Core")


def stage(rid, core_prefix, issuer_prefix, output):
    """Copies the files of one platform to <output>/<rid>, from two install prefixes."""
    platform = next(platform for platform in platforms(core_version()) if platform.rid == rid)
    folder = "bin" if rid.startswith("win-") else "lib"
    target = output / rid
    target.mkdir(parents=True)
    for file in platform.files:
        shutil.copyfile((issuer_prefix if is_issuer(file) else core_prefix) / folder / file, target / file)
        print(f"{rid}/{file}: {(target / file).stat().st_size} bytes")
    # Zlink.csproj refuses a DLL that it does not list, so it has to see all of them.
    for file in (core_prefix / folder).glob("*.dll"):
        shutil.copyfile(file, target / file.name)
    if rid.startswith("linux-"):
        check_linux_issuer(target / "libzlink.so", target / "libzlink_udp_issuer.so")


def check(package, version, checksums, local=None):
    """Returns the problems of the package; `checksums` is the text of checksums.txt of the Core release.

    `local` names the platforms of a package that a local build made: it has only those, without the issuer.
    """
    released = {path: digest for digest, path in re.findall(r"^([0-9a-f]{64})  \./(.+)$", checksums, re.M)}
    problems = []
    with zipfile.ZipFile(package) as archive:
        entries = {name: archive.getinfo(name) for name in archive.namelist() if name.startswith("runtimes/")}
        for platform in platforms(version):
            if local and platform.rid not in local:
                continue
            compressed = size = 0
            for file in platform.files:
                if local and is_issuer(file):
                    continue
                info = entries.pop(name := f"runtimes/{platform.rid}/native/{file}", None)
                if info is None or info.file_size == 0:
                    problems.append(f"{name} is missing or empty")
                    continue
                compressed += info.compress_size
                size += info.file_size
                if is_issuer(file):
                    continue
                # checksums.txt has no symbolic links, such as libzlink.so.0.
                source = re.sub(r"\.so\..+$", ".so", file)
                folder = "bin" if file.endswith(".dll") else "lib"
                digest = released.get(f"libzlink-{platform.core}/{folder}/{source}")
                if hashlib.sha256(archive.read(info)).hexdigest() != digest:
                    problems.append(f"{name} differs from the file of the Core release")
            print(f"{platform.rid}: {size} bytes, {compressed} compressed")
    problems += [f"{name} is not in the list of Zlink.csproj" for name in entries]
    return problems


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("matrix")
    command = commands.add_parser("stage")
    command.add_argument("rid")
    command.add_argument("core_prefix", type=Path)
    command.add_argument("issuer_prefix", type=Path)
    command.add_argument("output", type=Path)
    command = commands.add_parser("check")
    command.add_argument("package", type=Path)
    command.add_argument("checksums", type=Path)
    command.add_argument("--local", nargs="+", metavar="RID", choices=[p.rid for p in platforms(core_version())],
                         help="the package of a local build: only these platforms, without the UDP issuer")
    options = parser.parse_args()

    if options.command == "matrix":
        print(json.dumps(matrix(), separators=(",", ":")))
    elif options.command == "stage":
        stage(options.rid, options.core_prefix, options.issuer_prefix, options.output)
    else:
        problems = check(options.package, core_version(), options.checksums.read_text(encoding="utf-8"),
                         options.local)
        for problem in problems:
            print(f"::error::{problem}")
        return 1 if problems else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
