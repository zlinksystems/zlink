#!/usr/bin/env python3
"""Tests native_package.py on packages that this file writes. Needs only the standard library."""

import contextlib
import hashlib
import io
import tempfile
import unittest
import zipfile
from pathlib import Path

import native_package

VERSION = "9.8.7"
PLATFORMS = native_package.platforms(VERSION)


def contents():
    """Returns the files of a complete package; copies of one Core library have the same bytes."""
    return {f"runtimes/{platform.rid}/native/{file}": f"{platform.rid} {file.split('.so.')[0].removesuffix('.so')}".encode()
            for platform in PLATFORMS for file in platform.files}


def checksums():
    """Returns the checksums.txt of the Core release; like the real one it has no symbolic links and no issuer."""
    lines = []
    for platform in PLATFORMS:
        folder = "bin" if platform.rid.startswith("win-") else "lib"
        for file in platform.files:
            if ".so." not in file and "issuer" not in file:
                digest = hashlib.sha256(contents()[f"runtimes/{platform.rid}/native/{file}"]).hexdigest()
                lines.append(f"{digest}  ./libzlink-{platform.core}/{folder}/{file}\n")
    return "".join(lines)


def problems(files, local=None):
    with tempfile.TemporaryDirectory() as folder, contextlib.redirect_stdout(io.StringIO()):
        package = Path(folder) / "Zlink.nupkg"
        with zipfile.ZipFile(package, "w") as archive:
            archive.writestr("lib/net8.0/Systems.Zlink.dll", b"managed")
            for name, data in files.items():
                archive.writestr(name, data)
        return native_package.check(package, VERSION, checksums(), local)


class CheckTest(unittest.TestCase):
    def test_a_complete_package_passes(self):
        self.assertEqual([], problems(contents()))

    def test_a_package_without_one_platform_fails(self):
        for platform in PLATFORMS:
            with self.subTest(platform.rid):
                folder = f"runtimes/{platform.rid}/native/"
                files = {name: data for name, data in contents().items() if not name.startswith(folder)}
                self.assertEqual([f"{folder}{file} is missing or empty" for file in platform.files], problems(files))

    def test_a_package_without_one_file_or_with_an_empty_one_fails(self):
        for name in contents():
            with self.subTest(name):
                files = contents()
                del files[name]
                self.assertEqual([f"{name} is missing or empty"], problems(files))
                self.assertEqual([f"{name} is missing or empty"], problems({**files, name: b""}))

    def test_a_changed_core_file_fails(self):
        for name in contents():
            if "issuer" not in name:
                with self.subTest(name):
                    self.assertEqual([f"{name} differs from the file of the Core release"],
                                     problems({**contents(), name: b"changed"}))

    def test_a_file_outside_the_list_fails(self):
        name = "runtimes/linux-x64/native/libother.so"
        self.assertEqual([f"{name} is not in the list of Zlink.csproj"], problems({**contents(), name: b"other"}))

    def test_a_local_package_has_its_platforms_without_the_issuer(self):
        files = {name: data for name, data in contents().items()
                 if "issuer" not in name and ("/linux-x64/" in name or "/win-x64/" in name)}
        self.assertEqual([], problems(files, ["linux-x64", "win-x64"]))
        client = "runtimes/win-x64/native/zlink_udp_client.dll"
        del files[client]
        self.assertEqual([f"{client} is missing or empty"], problems(files, ["linux-x64", "win-x64"]))


class ListTest(unittest.TestCase):
    def test_every_platform_has_core_the_udp_client_and_the_udp_issuer(self):
        self.assertEqual({"linux-x64", "linux-arm64", "osx-arm64", "win-x64"}, {platform.rid for platform in PLATFORMS})
        for platform in PLATFORMS:
            with self.subTest(platform.rid):
                extension = {"linux": "so", "osx": "dylib", "win": "dll"}[platform.rid.split("-")[0]]
                prefix = "" if extension == "dll" else "lib"
                self.assertLessEqual({f"{prefix}{name}.{extension}" for name in
                                      ("zlink", "zlink_udp_client", "zlink_udp_issuer")}, set(platform.files))

    def test_every_platform_has_a_runner(self):
        self.assertEqual([platform.rid for platform in PLATFORMS],
                         [entry["rid"] for entry in native_package.matrix()["include"] if entry["runner"]])


if __name__ == "__main__":
    unittest.main()
