"""Tests of write-recipes.py against small archives of the shape package-prebuilt.sh makes."""

import ast
import contextlib
import hashlib
import importlib.util
import io
import json
import os
import pathlib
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

PLATFORMS = ("linux-x64", "linux-arm64", "macos-arm64", "windows-x64")
VERSION = "1.2.3"
CONNECTOR_CONFIG = "lib/cmake/zlink_stream_connector_cpp/zlink_stream_connector_cppConfig.cmake"
FRAMEWORK_CONFIG = "lib/cmake/zlink_framework_cpp/zlink_framework_cppConfig.cmake"


def archive_files():
    return {
        "include/zlink.h": "",
        "include/zlink/framework.hpp": "#include <zlink/json.hpp>\n#include <zlink/stream_connector.hpp>\n",
        "include/zlink/json.hpp": "",
        "include/zlink/stream_connector.hpp":
            '#include <zlink/json.hpp>\n#include "stream_connector/options.hpp"\n#include <vector>\n',
        "include/zlink/stream_connector/options.hpp": "",
        CONNECTOR_CONFIG: "find_dependency(Threads)\nfind_dependency(nlohmann_json)\n# find_dependency(lz4)\n",
        "lib/cmake/zlink_stream_connector_cpp/Findlz4.cmake": "find_package(lz4 CONFIG QUIET)\n",
        "lib/cmake/zlink_stream_connector_cpp/zlink_stream_connector_cppTargets-release.cmake":
            'IMPORTED_LOCATION_RELEASE "${_IMPORT_PREFIX}/lib/libzlink_stream_connector.so.1"\n',
        FRAMEWORK_CONFIG: "find_dependency(zlink 9.9.9 EXACT CONFIG)\nfind_dependency(nlohmann_json CONFIG)\n",
        "lib/libzlink_framework.so.1": "framework",
        "lib/libzlink_stream_connector.so.1": "connector",
        "lib/libssl.a": "openssl",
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

    def pack(self, platform, files, version=VERSION, links=()):
        root = f"zlink-framework-cpp-{version}-{platform}"
        path = self.archives / f"{root}.tar.gz"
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
        return path

    def pack_all(self, change=lambda platform, files: None, **options):
        paths = {}
        for platform in PLATFORMS:
            files = archive_files()
            change(platform, files)
            paths[platform] = self.pack(platform, files, **options)
        return paths

    def run_script(self):
        errors = io.StringIO()
        with mock.patch.object(sys, "argv", ["write-recipes.py", str(self.archives), str(self.output)]), \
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

    def test_recipes_carry_the_version_and_hashes_of_the_archives(self):
        paths = self.pack_all(lambda platform, files: files.update({"lib/libzlink_extra.so": platform}))
        self.assertIsNone(self.run_script())
        for package in ("zlink-framework", "zlink-stream-connector"):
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

    def test_refuses_a_missing_platform_and_mixed_versions(self):
        paths = self.pack_all()
        paths["macos-arm64"].unlink()
        self.assertIn("macos-arm64", self.run_script())
        self.pack("macos-arm64", archive_files(), version="1.2.4")
        self.assertIn("different versions: 1.2.3, 1.2.4", self.run_script())

    def test_conan_recipe_extracts_only_its_files(self):
        links = [] if os.name == "nt" else [("lib/libzlink_stream_connector.so", "libzlink_stream_connector.so.1")]
        paths = self.pack_all(links=links)
        self.assertIsNone(self.run_script())

        def download(conanfile, url, filename, sha256):
            source = paths["linux-x64"]
            self.assertTrue(url.endswith(f"/framework-cpp/v{VERSION}/{source.name}"))
            self.assertEqual(sha256, hashlib.sha256(source.read_bytes()).hexdigest())
            pathlib.Path(filename).write_bytes(source.read_bytes())

        stubs = {name: types.ModuleType(name) for name in ("conan", "conan.errors", "conan.tools", "conan.tools.files")}
        stubs["conan"].ConanFile = object
        stubs["conan.errors"].ConanInvalidConfiguration = ValueError
        stubs["conan.tools.files"].copy = None
        stubs["conan.tools.files"].download = download
        extracted = {}
        for package in ("zlink-stream-connector", "zlink-framework"):
            build = self.root / f"build-{package}"
            build.mkdir()
            previous = os.getcwd()
            os.chdir(build)
            try:
                with mock.patch.dict(sys.modules, stubs):
                    names = {}
                    exec(compile(self.recipe(package), package, "exec"), names)
                    conanfile = names["ZlinkPackage"]()
                    conanfile.settings = types.SimpleNamespace(os="Linux", arch="x86_64")
                    conanfile.build()
            finally:
                os.chdir(previous)
            files = build / "files"
            extracted[package] = {path.relative_to(files).as_posix() for path in files.rglob("*") if not path.is_dir()}
            for link, target in links:
                self.assertEqual(os.readlink(files / link), target)
        expected = {name for name in archive_files()
                    if name.startswith(("include/zlink", "lib/cmake/", "lib/libzlink", "share/licenses/"))}
        expected |= {link for link, _ in links}
        self.assertEqual(extracted["zlink-framework"], expected)
        self.assertEqual(extracted["zlink-stream-connector"],
                         {name for name in expected if "stream_connector" in name
                          or name.endswith("/json.hpp") or name.startswith("share/licenses/")})


if __name__ == "__main__":
    unittest.main()
