"""Tests of write-recipes.py against small archives of the shape package-prebuilt.sh makes."""

import ast
import contextlib
import hashlib
import importlib.util
import io
import json
import os
import pathlib
import re
import subprocess
import sys
import tarfile
import tempfile
import types
import unittest
from unittest import mock

MODULE_PATH = pathlib.Path(__file__).with_name("write-recipes.py")
SPEC = importlib.util.spec_from_file_location("write_recipes", MODULE_PATH)
module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(module)

# platform -> what vcpkg says of the target, and Conan's os and arch.
PLATFORMS = {
    "linux-x64": ("LINUX", "x64", "Linux", "x86_64"),
    "linux-arm64": ("LINUX", "arm64", "Linux", "armv8"),
    "macos-arm64": ("OSX", "arm64", "Macos", "armv8"),
    "windows-x64": ("WINDOWS", "x64", "Windows", "x86_64"),
}
PACKAGES = ("zlink-framework", "zlink-stream-connector")
VERSION = re.search(r"^ZLINK_FRAMEWORK_VERSION=(\S+)$",
                    MODULE_PATH.parents[1].joinpath("VERSION").read_text(encoding="utf-8"), re.MULTILINE).group(1)
# What a port calls of vcpkg, enough to run it with `cmake -P`.
VCPKG_STUBS = """
function(vcpkg_check_linkage)
endfunction()
function(vcpkg_install_copyright)
endfunction()
function(vcpkg_download_distfile variable)
    cmake_parse_arguments(PARSE_ARGV 1 arg "" "FILENAME;SHA512" "URLS")
    message(STATUS "download ${arg_URLS}")
    set(${variable} "${TEST_ARCHIVE}" PARENT_SCOPE)
endfunction()
"""
CONNECTOR_CONFIG = "lib/cmake/zlink_stream_connector_cpp/zlink_stream_connector_cppConfig.cmake"
FRAMEWORK_CONFIG = "lib/cmake/zlink_framework_cpp/zlink_framework_cppConfig.cmake"


def archive_files():
    return {
        "include/zlink.h": "",
        "include/zlink/framework.hpp": "#include <zlink/json.hpp>\n#include <zlink/stream_connector.hpp>\n",
        "include/zlink/json.hpp": "",
        "include/zlink/stream_connector.hpp":
            '#include <zlink/json.hpp>\n#include "stream_connector/options.hpp"\n#include <vector>\n',
        "include/zlink/stream_connector/options.hpp": "#include <zlink/detail/messagepack_profile.hpp>\n",
        "include/zlink/detail/messagepack_profile.hpp": "#include <zlink/detail/protobuf_message.hpp>\n",
        "include/zlink/detail/protobuf_message.hpp": "",
        CONNECTOR_CONFIG: "find_dependency(Threads)\nfind_dependency(nlohmann_json)\n# find_dependency(lz4)\n",
        "lib/cmake/zlink_stream_connector_cpp/Findlz4.cmake": "find_package(lz4 CONFIG QUIET)\n",
        "lib/cmake/zlink_stream_connector_cpp/zlink_stream_connector_cppTargets-release.cmake":
            'IMPORTED_LOCATION_RELEASE "${_IMPORT_PREFIX}/lib/libzlink_stream_connector.so.1"\n',
        FRAMEWORK_CONFIG: "find_dependency(zlink 9.9.9 EXACT CONFIG)\nfind_dependency(nlohmann_json CONFIG)\n",
        "lib/libzlink_framework.so.1": "framework",
        "lib/libzlink_stream_connector.so.1": "connector",
        "lib/libssl.a": "openssl",
        "bin/zlink.dll": "core",
        "share/licenses/zlink-framework/LICENSE": "Elastic",
        "share/licenses/zlink/LICENSE": "MPL",
        "share/licenses/zlink-http-client/LICENSE": "Apache",
        "share/licenses/zlink_stream_connector_cpp/LICENSE": "Apache",
        "share/licenses/openssl/LICENSE.txt": "third party",
        "cmake/full_deploy/host/nlohmann_json/3.11.3/include/nlohmann/json.hpp": "",
        "cmake/full_deploy/host/protobuf/6.33.5/Release/x86_64/lib/libprotobuf.a": "",
        "cmake/full_deploy/host/boost/1.85.0/include/boost/asio.hpp": "",
    }


class WriteRecipesTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = pathlib.Path(temporary.name)
        self.archives = self.root / "archives"
        self.output = self.root / "output"
        self.archives.mkdir()

    def pack(self, platform, files, version=VERSION, links=(), root=None, beside=()):
        path = self.archives / f"zlink-framework-cpp-{version}-{platform}.tar.gz"
        root = root or path.name.removesuffix(".tar.gz")
        with tarfile.open(path, "w:gz") as archive:
            for name, text in files.items():
                member = tarfile.TarInfo(f"{root}/{name}")
                content = text.encode()
                member.size = len(content)
                archive.addfile(member, io.BytesIO(content))
            for name, target in links:
                member = tarfile.TarInfo(f"{root}/{name}")
                member.type, member.linkname = tarfile.SYMTYPE, target
                archive.addfile(member)
            for name in beside:
                archive.addfile(tarfile.TarInfo(name))
        return path

    def pack_all(self, change=lambda platform, files: None, **options):
        paths = {}
        for platform in PLATFORMS:
            files = archive_files()
            change(platform, files)
            paths[platform] = self.pack(platform, files, **options)
        return paths

    def run_script(self, *arguments):
        errors = io.StringIO()
        command = ["write-recipes.py", str(self.archives), str(self.output), *arguments]
        with mock.patch.object(sys, "argv", command), \
                contextlib.redirect_stderr(errors), contextlib.redirect_stdout(io.StringIO()):
            try:
                module.main()
            except SystemExit:
                return errors.getvalue()
        return None

    def manifest(self, package):
        return json.loads((self.output / "vcpkg" / package / "vcpkg.json").read_text(encoding="utf-8"))

    def recipe(self, package):
        return (self.output / "conan" / package / "conanfile.py").read_text(encoding="utf-8")

    def run_port(self, package, platform, archive):
        """Runs the vcpkg port for the platform and returns the address it downloads."""
        system, architecture, _, _ = PLATFORMS[platform]
        work = pathlib.Path(tempfile.mkdtemp(dir=self.root))
        script = work / "run.cmake"
        script.write_text(VCPKG_STUBS + f"""
set(VCPKG_TARGET_IS_{system} ON)
set(VCPKG_TARGET_ARCHITECTURE {architecture})
set(PORT {package})
set(TEST_ARCHIVE "{archive.as_posix()}")
set(CURRENT_BUILDTREES_DIR "{work.as_posix()}/buildtrees")
set(CURRENT_PACKAGES_DIR "{work.as_posix()}/packages")
include("{self.output.as_posix()}/vcpkg/{package}/portfile.cmake")
""", encoding="utf-8")
        result = subprocess.run(["cmake", "-P", str(script)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        for header in ("messagepack_profile.hpp", "protobuf_message.hpp"):
            installed = work / "packages" / "include" / "zlink" / "detail" / header
            self.assertEqual(installed.is_file(), package == "zlink-stream-connector", str(installed))
        return re.search(r"^-- download (.*)$", result.stdout, re.MULTILINE).group(1)

    def run_recipe(self, package, platform, archive):
        """Runs build() of the Conan recipe and returns the address it downloads and the extracted files."""
        urls = []

        def download(conanfile, url, filename, sha256):
            urls.append(url)
            self.assertEqual(sha256, hashlib.sha256(archive.read_bytes()).hexdigest())
            pathlib.Path(filename).write_bytes(archive.read_bytes())

        stubs = {name: types.ModuleType(name) for name in ("conan", "conan.errors", "conan.tools", "conan.tools.files")}
        stubs["conan"].ConanFile = object
        stubs["conan.errors"].ConanInvalidConfiguration = ValueError
        stubs["conan.tools.files"].copy = None
        stubs["conan.tools.files"].download = download
        _, _, system, architecture = PLATFORMS[platform]
        build = pathlib.Path(tempfile.mkdtemp(dir=self.root))
        previous = os.getcwd()
        os.chdir(build)
        try:
            with mock.patch.dict(sys.modules, stubs):
                names = {}
                exec(compile(self.recipe(package), package, "exec"), names)
                conanfile = names["ZlinkPackage"]()
                conanfile.settings = types.SimpleNamespace(os=system, arch=architecture)
                conanfile.build()
        finally:
            os.chdir(previous)
        self.assertEqual(len(urls), 1)
        return urls[0], build / "files"

    def test_recipes_carry_the_version_and_hashes_of_the_archives(self):
        paths = self.pack_all(lambda platform, files: files.update({"lib/libzlink_extra.so": platform}))
        self.assertIsNone(self.run_script())
        for package in PACKAGES:
            self.assertEqual(self.manifest(package)["version"], VERSION)
            port = (self.output / "vcpkg" / package / "portfile.cmake").read_text(encoding="utf-8")
            recipe = self.recipe(package)
            ast.parse(recipe)
            for platform, path in paths.items():
                content = path.read_bytes()
                self.assertRegex(port, rf"PLATFORM {platform}\)\s+set\(ARCHIVE_SHA512 "
                                       + hashlib.sha512(content).hexdigest())
                self.assertIn(f'("{platform}", "{hashlib.sha256(content).hexdigest()}")', recipe)
            for text in (port, recipe):
                self.assertNotRegex(text, r"@[A-Z]")
        self.assertIn(f"zlink-framework/{VERSION}\n", (self.output / "conanfile.txt").read_text(encoding="utf-8"))

    def test_public_dependencies_are_read_from_the_archive(self):
        self.pack_all()
        self.assertIsNone(self.run_script())
        self.assertEqual(self.manifest("zlink-stream-connector")["dependencies"], ["nlohmann-json"])
        self.assertEqual(self.manifest("zlink-framework")["dependencies"],
                         ["zlink-stream-connector", "nlohmann-json"])
        self.assertIn('"nlohmann_json/3.11.3".split()', self.recipe("zlink-framework"))

        self.pack_all(lambda platform, files: files.update({
            FRAMEWORK_CONFIG: files[FRAMEWORK_CONFIG]
            + "find_package(protobuf CONFIG QUIET)\nfind_dependency(Protobuf MODULE)\n"}))
        self.assertIsNone(self.run_script())
        self.assertEqual(self.manifest("zlink-framework")["dependencies"],
                         ["zlink-stream-connector", "nlohmann-json", "protobuf"])
        self.assertIn('"nlohmann_json/3.11.3 protobuf/6.33.5".split()', self.recipe("zlink-framework"))

    def test_refuses_a_dependency_it_does_not_know(self):
        self.pack_all(lambda platform, files: files.update({CONNECTOR_CONFIG: "find_dependency(fmt CONFIG)\n"}))
        self.assertIn("fmt", self.run_script())

    def test_refuses_a_connector_that_needs_a_framework_file(self):
        self.pack_all(lambda platform, files: files.update({
            "include/zlink/stream_connector/options.hpp": "#include <zlink/framework.hpp>\n"}))
        self.assertIn("include/zlink/framework.hpp, which is not in zlink-stream-connector", self.run_script())

    def test_refuses_a_library_the_archive_does_not_hold(self):
        self.pack_all(lambda platform, files: files.pop("lib/libzlink_stream_connector.so.1"))
        self.assertIn("libzlink_stream_connector.so.1", self.run_script())

    def test_refuses_an_archive_without_our_licenses(self):
        self.pack_all(lambda platform, files: files.pop("share/licenses/zlink-framework/LICENSE"))
        self.assertIn("share/licenses/zlink-framework/LICENSE", self.run_script())

    def test_refuses_platforms_that_differ(self):
        self.pack_all(lambda platform, files: files.update(
            {FRAMEWORK_CONFIG: "find_dependency(OpenSSL)\n"} if platform == "windows-x64" else {}))
        self.assertIn("different packages on different platforms", self.run_script())

    def test_refuses_a_missing_platform(self):
        self.pack_all()["macos-arm64"].unlink()
        self.assertIn(f"-{VERSION}-macos-arm64.tar.gz", self.run_script())

    def test_refuses_archives_of_another_version(self):
        # One digit more: the declared version is the start of this one.
        other = f"{VERSION}1"
        paths = self.pack_all(version=other)
        self.assertIn(f"found zlink-framework-cpp-{other}-linux-x64.tar.gz", self.run_script() or "accepted")
        for path in paths.values():
            path.unlink()
        self.pack_all()["macos-arm64"].unlink()
        self.pack("macos-arm64", archive_files(), version=other)
        self.assertIn(f"found zlink-framework-cpp-{other}-macos-arm64.tar.gz", self.run_script() or "accepted")

    def test_refuses_an_archive_with_another_top_folder(self):
        self.pack_all()
        other = f"zlink-framework-cpp-{VERSION}1-linux-arm64"
        self.pack("linux-arm64", archive_files(), root=other)
        self.assertIn(f"found {other}", self.run_script() or "accepted")
        self.pack("linux-arm64", archive_files(), beside=["other/file"])
        self.assertIn("found other, zlink-framework-cpp-", self.run_script() or "accepted")

    def test_both_recipes_download_the_files_of_the_release(self):
        paths = self.pack_all()
        own, shared = f"framework-cpp/v{VERSION}", f"framework/v{VERSION}"
        for arguments, tag in (([], own), ([own], own), ([shared], shared)):
            self.assertIsNone(self.run_script(*arguments))
            for platform, archive in paths.items():
                address = ("https://github.com/zlinksystems/zlink/releases/download/"
                           f"{tag}/zlink-framework-cpp-{VERSION}-{platform}.tar.gz")
                for package in PACKAGES:
                    with self.subTest(arguments=arguments, package=package, platform=platform):
                        self.assertEqual(self.run_port(package, platform, archive), address)
                        self.assertEqual(self.run_recipe(package, platform, archive)[0], address)

    def test_refuses_a_tag_that_does_not_release_this_version(self):
        self.pack_all()
        for tag in (f"framework/v{VERSION}1", f"framework-cpp/v{VERSION}1", f"framework-java/v{VERSION}", ""):
            with self.subTest(tag=tag):
                self.assertIn(f"'{tag}' is no release tag", self.run_script(tag) or "accepted")

    def test_conan_recipe_extracts_only_its_files(self):
        links = [] if os.name == "nt" else [("lib/libzlink_stream_connector.so", "libzlink_stream_connector.so.1")]
        paths = self.pack_all(links=links)
        self.assertIsNone(self.run_script())
        extracted = {}
        for package in PACKAGES:
            _, files = self.run_recipe(package, "linux-x64", paths["linux-x64"])
            extracted[package] = {path.relative_to(files).as_posix() for path in files.rglob("*") if not path.is_dir()}
            for link, target in links:
                self.assertEqual(os.readlink(files / link), target)
        expected = {name for name in archive_files()
                    if name.startswith(("include/zlink", "lib/cmake/", "lib/libzlink", "bin/", "share/licenses/"))}
        expected |= {link for link, _ in links}
        self.assertEqual(extracted["zlink-framework"], expected)
        self.assertEqual(extracted["zlink-stream-connector"],
                         {name for name in expected if "stream_connector" in name
                          or name.endswith(("/json.hpp", "/messagepack_profile.hpp", "/protobuf_message.hpp"))
                          or name.startswith("share/licenses/")})


if __name__ == "__main__":
    unittest.main()
