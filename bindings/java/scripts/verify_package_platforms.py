#!/usr/bin/env python3
"""Fails unless the zlink JAR carries Core for every release platform and for no other.

Usage: verify_package_platforms.py <zlink jar>
"""

import json
import sys
import zipfile
from pathlib import Path

PLATFORMS = Path(__file__).resolve().parents[3] / "framework/languages/cpp/packaging/prebuilt-platforms.json"
# Release name -> the names that LibraryLoader.java uses. Only Linux needs no other file beside Core.
SYSTEMS = {
    "linux": ("linux", "libzlink.so", False),
    "macos": ("darwin", "libzlink.dylib", True),
    "windows": ("windows", "zlink.dll", True),
}
ARCHITECTURES = {"x64": "x86_64", "arm64": "aarch64"}


def check(jar, platforms):
    problems = []
    with zipfile.ZipFile(jar) as archive:
        files = {info.filename: info for info in archive.infolist()
                 if info.filename.startswith("native/") and not info.is_dir()}
        folders = set()
        for platform in platforms:
            system, architecture = platform.split("-")
            name, library, has_dependencies = SYSTEMS[system]
            folder = f"native/{name}-{ARCHITECTURES[architecture]}/"
            folders.add(folder)
            required = [library]
            if has_dependencies:
                index = folder + "dependencies.list"
                listed = archive.read(index).decode().split() if index in files else []
                if not listed:
                    problems.append(f"{platform}: {index} is missing or empty")
                required += listed
            problems += [f"{platform}: {folder}{file} is missing or empty" for file in required
                         if folder + file not in files or files[folder + file].file_size == 0]
            carried = [info for path, info in files.items() if path.startswith(folder)]
            print(f"{platform}: {folder} {len(carried)} files, {sum(i.file_size for i in carried)} bytes,"
                  f" {sum(i.compress_size for i in carried)} compressed")
        problems += [f"{path} belongs to no release platform" for path in files
                     if not path.startswith(tuple(folders))]
    return problems


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    platforms = [entry["platform"] for entry in json.loads(PLATFORMS.read_text(encoding="utf-8"))["include"]]
    problems = check(sys.argv[1], platforms)
    for problem in problems:
        print(f"::error::{problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
