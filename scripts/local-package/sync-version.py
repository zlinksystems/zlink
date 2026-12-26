#!/usr/bin/env python3
"""Synchronize Core, binding package, and Framework package versions."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import sys
import tarfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Callable


REPO_ROOT = Path(__file__).resolve().parents[2]
SEMVER = r"[0-9]+\.[0-9]+\.[0-9]+"


class SyncError(RuntimeError):
    pass


def repository_version() -> tuple[str, str, str, str, str]:
    values: dict[str, str] = {}
    for line in (REPO_ROOT / "VERSION").read_text(encoding="utf-8").splitlines():
        if "=" not in line:
            raise SyncError(f"VERSION contains an invalid line: {line!r}")
        key, value = line.split("=", 1)
        if key in values:
            raise SyncError(f"VERSION contains duplicate field {key}")
        values[key] = value
    expected = {
        "LIBZLINK_VERSION_MAJOR",
        "LIBZLINK_VERSION_MINOR",
        "LIBZLINK_VERSION_PATCH",
        "LIBZLINK_VERSION",
        # The linker SONAME major. It is deliberately independent of the package
        # version: Core 1.0.0 still ships libzlink.so.0 because the C ABI has not
        # broken. Nothing may derive the SONAME from the package version.
        "LIBZLINK_ABI_SOVERSION",
    }
    if set(values) != expected:
        raise SyncError("VERSION must contain exactly the five LIBZLINK fields")
    major = values["LIBZLINK_VERSION_MAJOR"]
    minor = values["LIBZLINK_VERSION_MINOR"]
    patch = values["LIBZLINK_VERSION_PATCH"]
    if not all(re.fullmatch(r"0|[1-9][0-9]*", part) for part in (major, minor, patch)):
        raise SyncError("VERSION components must be canonical non-negative integers")
    version = values["LIBZLINK_VERSION"]
    if version != f"{major}.{minor}.{patch}":
        raise SyncError("LIBZLINK_VERSION does not match its major/minor/patch fields")
    abi_soversion = values["LIBZLINK_ABI_SOVERSION"]
    if not re.fullmatch(r"0|[1-9][0-9]*", abi_soversion):
        raise SyncError("LIBZLINK_ABI_SOVERSION must be a canonical non-negative integer")
    return major, minor, patch, version, abi_soversion


def package_version(relative: str, key: str) -> str:
    """Read one package-owned semantic version file."""
    path = REPO_ROOT / relative
    lines = path.read_text(encoding="utf-8").splitlines()
    if len(lines) != 1 or not lines[0].startswith(f"{key}="):
        raise SyncError(f"{relative} must contain exactly {key}=X.Y.Z")
    actual_key, version = lines[0].split("=", 1)
    if actual_key != key or not re.fullmatch(SEMVER, version):
        raise SyncError(f"{relative} must contain exactly {key}=X.Y.Z")
    return version


BINDING_LANGUAGES = ("cpp", "dotnet", "go", "java", "node", "python", "rust")
FRAMEWORK_LANGUAGES = ("cpp", "dotnet", "java", "node")


def binding_versions() -> dict[str, str]:
    return {
        language: package_version(
            f"bindings/{language}/VERSION", "ZLINK_BINDING_VERSION"
        )
        for language in BINDING_LANGUAGES
    }


def framework_versions() -> dict[str, str]:
    return {
        language: package_version(
            f"framework/languages/{language}/VERSION", "ZLINK_FRAMEWORK_VERSION"
        )
        for language in FRAMEWORK_LANGUAGES
    }


def location_server_version() -> str:
    return package_version(
        "framework/location-server/VERSION", "ZLINK_LOCATION_SERVER_VERSION"
    )


def file_sha256(relative: str) -> str:
    return hashlib.sha256((REPO_ROOT / relative).read_bytes()).hexdigest()


class Synchronizer:
    def __init__(self, write: bool) -> None:
        self.write = write
        self.changed: list[Path] = []

    def transform(self, relative: str, transform: Callable[[str], str]) -> None:
        path = REPO_ROOT / relative
        source = path.read_text(encoding="utf-8")
        result = transform(source)
        if result == source:
            return
        if path not in self.changed:
            self.changed.append(path)
        if self.write:
            # Path.write_text accepts newline= only from Python 3.10.
            with open(path, "w", encoding="utf-8", newline="\n") as handle:
                handle.write(result)

    def regex(
        self,
        relative: str,
        pattern: str,
        replacement: str | Callable[[re.Match[str]], str],
        expected: int,
        flags: int = 0,
    ) -> None:
        def apply(source: str) -> str:
            result, count = re.subn(pattern, replacement, source, flags=flags)
            if count != expected:
                raise SyncError(
                    f"{relative}: expected {expected} managed version field(s), found {count}"
                )
            return result

        self.transform(relative, apply)


def is_managed_node_package(location: str) -> bool:
    return location.startswith("node_modules/@zlink-systems/") or (
        "/node_modules/@zlink-systems/" in location
    )


def check_node_lock(relative: str) -> None:
    """Validate available manifests and required graph edges without registry access."""
    path = REPO_ROOT / relative
    packages = json.loads(path.read_text(encoding="utf-8"))["packages"]
    for location, entry in packages.items():
        if entry.get("link"):
            continue
        package_dir = path.parent / location
        manifest = None
        source_package = "node_modules/" not in location
        managed_package = is_managed_node_package(location)
        if source_package or managed_package:
            candidate = package_dir / "package.json"
            if candidate.is_file():
                installed = json.loads(candidate.read_text(encoding="utf-8"))
                name = location.rsplit("node_modules/", 1)[-1]
                if source_package or (
                    installed.get("name") == name
                    and installed.get("version") == entry.get("version")
                ):
                    manifest = installed
            resolved = entry.get("resolved", "")
            if managed_package and resolved.startswith("file:"):
                archive = path.parent / resolved[5:]
                if archive.is_file():
                    try:
                        with tarfile.open(archive, "r:gz") as handle:
                            member = handle.extractfile("package/package.json")
                            if member is None:
                                raise SyncError(f"{relative}: {archive} has no package.json")
                            manifest = json.load(member)
                    except (tarfile.TarError, KeyError) as error:
                        raise SyncError(f"{relative}: cannot read {archive}: {error}") from error
                    if (
                        manifest.get("name") != location.rsplit("node_modules/", 1)[-1]
                        or manifest.get("version") != entry.get("version")
                    ):
                        raise SyncError(f"{relative}: {location} name/version differs from {archive}")
            if manifest is not None:
                fields = ("dependencies", "optionalDependencies")
                if source_package:
                    fields += ("devDependencies",)
                for field in fields:
                    if entry.get(field, {}) != manifest.get(field, {}):
                        raise SyncError(
                            f"{relative}: {location or 'root'} {field} differ from package.json; "
                            "regenerate the lockfile with npm after materializing local packages"
                        )

        if entry.get("optional") or not (source_package or managed_package):
            continue
        required = dict(entry.get("dependencies", {}))
        if source_package:
            required.update(entry.get("devDependencies", {}))
        for name in entry.get("optionalDependencies", {}):
            required.pop(name, None)
        for name in required:
            parent = PurePosixPath(location)
            while True:
                candidate = (parent / "node_modules" / name).as_posix()
                if parent.name != "node_modules" and candidate in packages:
                    break
                if parent == PurePosixPath("."):
                    raise SyncError(
                        f"{relative}: {location or 'root'} dependency {name} has no lock entry"
                    )
                parent = parent.parent


def synchronize_node_lock(
    sync: Synchronizer, relative: str, regenerate: bool = True
) -> None:
    """Let npm own dependency metadata; preserve the lock if npm cannot refresh it."""
    path = REPO_ROOT / relative
    if sync.write and regenerate:
        original = path.read_bytes()
        lock = json.loads(original)
        packages = lock["packages"]
        # Synthetic new version/resolved fields otherwise make npm trust old dependencies.
        lock["packages"] = {
            location: entry for location, entry in packages.items()
            if entry.get("link") or not is_managed_node_package(location)
        }
        try:
            path.write_text(json.dumps(lock, indent=2) + "\n", encoding="utf-8")
            npm = shutil.which("npm")
            if npm is None:
                raise SyncError(f"{relative}: npm is required to regenerate the lockfile")
            result = subprocess.run(
                [npm, "install", "--package-lock-only", "--ignore-scripts", "--no-audit", "--no-fund"],
                cwd=path.parent, text=True, capture_output=True,
            )
            if result.returncode:
                details = "\n".join((result.stdout + result.stderr).splitlines()[-20:])
                raise SyncError(f"{relative}: npm lockfile regeneration failed:\n{details}")
            check_node_lock(relative)
        except (OSError, SyncError):
            path.write_bytes(original)
            raise
        if path.read_bytes() != original and path not in sync.changed:
            sync.changed.append(path)
    else:
        check_node_lock(relative)


@dataclass(frozen=True)
class FrameworkField:
    """One explicitly owned Framework version field."""

    relative: str
    owner: str
    field: str
    pattern: str
    expected: int = 1
    required: bool = True


def replace_version_group(match: re.Match[str], version: str) -> str:
    start, end = match.span("version")
    whole_start = match.start()
    return (
        match.group(0)[: start - whole_start]
        + version
        + match.group(0)[end - whole_start :]
    )


def node_package_version_pattern(package_name: str) -> str:
    return (
        rf'("name"\s*:\s*"{re.escape(package_name)}",\s*\n\s*'
        rf'"version"\s*:\s*")(?P<version>{SEMVER})(")'
    )


FRAMEWORK_NODE_INTERNAL_NAME = (
    r"@zlink-systems/(?:framework(?:-codec-(?:msgpack|protobuf)|-locations-(?:etcd|redis|postgresql))?|"
    r"http-client|nestjs|stream-connector|stream-wire)"
)


def node_internal_dependency_pattern() -> str:
    return (
        rf'("{FRAMEWORK_NODE_INTERNAL_NAME}"\s*:\s*"(?:file:[^"]*-)?'
        rf')(?P<version>{SEMVER})(?=(?:\.tgz)?")'
    )


# This registry is the complete ownership list for language-owned Framework versions. The
# patterns identify fields within each listed file; synchronization never scans
# directories to discover additional targets.
FRAMEWORK_SCALAR_FIELDS = (
    # The network-sync Unity package is validated against the .NET release lane
    # by release-dotnet.yml and must be synchronized from that same VERSION.
    FrameworkField(
        "plugins/network-sync/connector/unity/com.zlink.network-sync/package.json",
        "dotnet",
        "Unity network-sync UPM package",
        rf'("version"\s*:\s*")(?P<version>{SEMVER})(")',
    ),
    # Godot's stream connector pin follows the .NET Framework release lane.
    FrameworkField(
        "framework/languages/engines/Godot/csharp/EngineLobby.csproj",
        "dotnet",
        "Godot Engine Lobby Zlink.Stream.Connector",
        rf'(<PackageReference Include="Zlink\.Stream\.Connector" Version=")(?P<version>{SEMVER})("\s*/>)',
    ),
    FrameworkField(
        "framework/languages/engines/Godot/csharp/Validation/EngineLobbyValidation.csproj",
        "dotnet",
        "Godot validation Zlink.Stream.Connector",
        rf'(<PackageReference Include="Zlink\.Stream\.Connector" Version=")(?P<version>{SEMVER})("\s*/>)',
    ),
    # The Godot C++ sample downloads the C++ Framework release assets.
    FrameworkField(
        "framework/languages/engines/Godot/cpp/README.ko.md",
        "cpp",
        "Godot C++ README (ko) framework-cpp release",
        rf"(zlink-framework-cpp-|framework-cpp/v|framework-cpp%2Fv|framework v|\[v)(?P<version>{SEMVER})()",
        expected=12,
    ),
    FrameworkField(
        "framework/languages/engines/Godot/cpp/README.md",
        "cpp",
        "Godot C++ README framework-cpp release",
        rf"(zlink-framework-cpp-|framework-cpp/v|framework-cpp%2Fv|framework v|\[v)(?P<version>{SEMVER})()",
        expected=12,
    ),
    # Cocos Creator's connector dependency follows the Node Framework release lane.
    FrameworkField(
        "framework/languages/engines/CocosCreator/package.json",
        "node",
        "Cocos Creator @zlink-systems/stream-connector",
        rf'("@zlink-systems/stream-connector"\s*:\s*")(?P<version>{SEMVER})(")',
    ),
    FrameworkField(
        "framework/languages/cpp/CMakeLists.txt",
        "cpp",
        "project version",
        rf"(project\(zlink_framework_cpp VERSION )(?P<version>{SEMVER})( LANGUAGES C CXX\))",
    ),
    FrameworkField(
        "framework/languages/java/zlink-http-client/src/main/java/systems/zlink/httpclient/internal/HttpClientVersion.java",
        "java",
        "HttpClientVersion.VERSION (drives zlink-http-client and zlink-http-client-kotlin Gradle versions)",
        rf'(public static final String VERSION = ")(?P<version>{SEMVER})(";)',
    ),
    FrameworkField(
        "framework/languages/dotnet/props/ZLink.FrameworkReference.props",
        "dotnet",
        "PropertyGroup/ZLinkSampleFrameworkVersion default",
        rf"(<ZLinkSampleFrameworkVersion Condition=\"'\$\(ZLinkSampleFrameworkVersion\)' == '' and '\$\(ZLinkSampleRepositoryDetected\)' != 'true'\">)(?P<version>{SEMVER})(</ZLinkSampleFrameworkVersion>)",
    ),
    FrameworkField(
        "framework/languages/java/samples/gradle/zlink-sample-dependencies.settings.gradle.kts",
        "java",
        "zlink.frameworkVersion default",
        rf'(providers\.provider \{{ ")(?P<version>{SEMVER})(" \}})',
    ),
    FrameworkField(
        "framework/languages/dotnet/quickstart/Directory.Packages.props",
        "dotnet",
        "Zlink.Framework quickstart PackageVersion fields",
        rf'(<PackageVersion Include="Zlink\.Framework(?:\.AspNetCore)?" Version=")(?P<version>{SEMVER})(" />)',
        2,
    ),
    FrameworkField(
        "framework/languages/java/quickstart/gradle/libs.versions.toml",
        "java",
        "quickstart versions.zlinkFramework",
        rf'(?m)^(zlinkFramework = ")(?P<version>{SEMVER})(")$',
    ),
    # Item #465's Java tutorial is developed independently of this tooling
    # branch. Manage it as soon as that directory is present after integration.
    FrameworkField(
        "framework/languages/java/tutorial/gradle/libs.versions.toml",
        "java",
        "tutorial versions.zlinkFramework",
        rf'(?m)^(zlinkFramework = ")(?P<version>{SEMVER})(")$',
        required=False,
    ),
    FrameworkField(
        "framework/languages/dotnet/tutorial/Directory.Packages.props",
        "dotnet",
        "tutorial PackageVersion Zlink.Framework",
        rf'(<PackageVersion Include="Zlink\.Framework" Version=")(?P<version>{SEMVER})(" />)',
        required=False,
    ),
    FrameworkField(
        "framework/languages/dotnet/tutorial/Directory.Packages.props",
        "dotnet",
        "tutorial PackageVersion Zlink.Framework.AspNetCore",
        rf'(<PackageVersion Include="Zlink\.Framework\.AspNetCore" Version=")(?P<version>{SEMVER})(" />)',
        required=False,
    ),
    FrameworkField(
        "framework/languages/dotnet/tutorial/Directory.Packages.props",
        "dotnet",
        "tutorial PackageVersion Zlink.Framework.Locations.Redis",
        rf'(<PackageVersion Include="Zlink\.Framework\.Locations\.Redis" Version=")(?P<version>{SEMVER})(" />)',
        required=False,
    ),
    FrameworkField(
        "framework/languages/dotnet/tutorial/Directory.Packages.props",
        "dotnet",
        "tutorial PackageVersion Zlink.Stream.Connector",
        rf'(<PackageVersion Include="Zlink\.Stream\.Connector" Version=")(?P<version>{SEMVER})(" />)',
        required=False,
    ),
    FrameworkField(
        "framework/languages/dotnet/tutorial/Directory.Packages.props",
        "dotnet",
        "tutorial PackageVersion Zlink.HttpClient",
        rf'(<PackageVersion Include="Zlink\.HttpClient" Version=")(?P<version>{SEMVER})(" />)',
        required=False,
    ),
    FrameworkField(
        "framework/languages/node/tutorial/package.json",
        "node",
        "tutorial @zlink-systems/nestjs",
        rf'("@zlink-systems/nestjs": "\^?)(?P<version>{SEMVER})(")',
        required=False,
    ),
    FrameworkField(
        "framework/languages/node/tutorial/package.json",
        "node",
        "tutorial @zlink-systems/framework",
        rf'("@zlink-systems/framework": "\^?)(?P<version>{SEMVER})(")',
        required=False,
    ),
    FrameworkField(
        "framework/languages/node/tutorial/package.json",
        "node",
        "tutorial @zlink-systems/framework-locations-redis",
        rf'("@zlink-systems/framework-locations-redis": "\^?)(?P<version>{SEMVER})(")',
        required=False,
    ),
    FrameworkField(
        "framework/languages/node/tutorial/StreamClient/package.json",
        "node",
        "tutorial StreamClient @zlink-systems/stream-connector",
        rf'("@zlink-systems/stream-connector": "\^?)(?P<version>{SEMVER})(")',
        required=False,
    ),
    FrameworkField(
        "framework/languages/node/tutorial/StreamClient/package.json",
        "node",
        "tutorial StreamClient @zlink-systems/framework-codec-protobuf",
        rf'("@zlink-systems/framework-codec-protobuf": "\^?)(?P<version>{SEMVER})(")',
        required=False,
    ),
    FrameworkField(
        "framework/languages/node/tutorial/HttpClient/package.json",
        "node",
        "tutorial HttpClient @zlink-systems/http-client",
        rf'("@zlink-systems/http-client": "\^?)(?P<version>{SEMVER})(")',
        required=False,
    ),
    FrameworkField(
        "framework/languages/node/quickstart/package.json",
        "node",
        "quickstart framework and nestjs dependencies",
        rf'("@zlink-systems/(?:framework|nestjs)"\s*:\s*")(?P<version>{SEMVER})(")',
        2,
    ),
    FrameworkField(
        "framework/languages/cpp/vcpkg.json",
        "cpp",
        "version-string",
        rf'("version-string"\s*:\s*")(?P<version>{SEMVER})(")',
    ),
    FrameworkField(
        "framework/languages/cpp/packaging/conan/conandata.yml",
        "cpp",
        "release key and asset URL",
        rf"(?P<version>{SEMVER})",
        3,
    ),
    FrameworkField(
        "framework/languages/cpp/packaging/conan/conanfile.py",
        "cpp",
        "recipe version",
        rf'(    version = ")(?P<version>{SEMVER})(")',
    ),
    FrameworkField(
        "vcpkg/ports/zlink-framework/vcpkg.json",
        "cpp",
        "overlay port version",
        rf'("version"\s*:\s*")(?P<version>{SEMVER})(")',
    ),
    # The examples repositories (zlink-cpp-examples, #831) fetch the framework source archive
    # of this version from the GitHub Release; it must equal the framework-cpp tag they mirror.
    FrameworkField(
        "framework/languages/cpp/tutorial/bootstrap.cmake",
        "cpp",
        "ZLINK_FRAMEWORK_CPP_VERSION (framework prebuilt the tutorial downloads)",
        rf'(set\(ZLINK_FRAMEWORK_CPP_VERSION ")(?P<version>{SEMVER})("\))',
    ),
    FrameworkField(
        "framework/languages/cpp/samples/bootstrap.cmake",
        "cpp",
        "ZLINK_FRAMEWORK_CPP_VERSION (framework prebuilt the samples download)",
        rf'(set\(ZLINK_FRAMEWORK_CPP_VERSION ")(?P<version>{SEMVER})("\))',
    ),
    FrameworkField(
        "framework/languages/cpp/quickstart/bootstrap.cmake",
        "cpp",
        "ZLINK_FRAMEWORK_CPP_VERSION (framework prebuilt the quickstart downloads)",
        rf'(set\(ZLINK_FRAMEWORK_CPP_VERSION ")(?P<version>{SEMVER})("\))',
    ),
    # Engine samples (#935) consume the released .NET packages and the Unity WebGL package of
    # the framework-node tag; they are mirrored to the engine examples repositories.
    FrameworkField(
        "framework/languages/engines/Server/Directory.Packages.props",
        "dotnet",
        "engine server Zlink.Framework.AspNetCore, Locations.Redis and Stream.Connector",
        rf'(<PackageVersion Include="Zlink\.(?:Framework\.AspNetCore|Framework\.Locations\.Redis|Stream\.Connector)" Version=")(?P<version>{SEMVER})(" />)',
        3,
    ),
    FrameworkField(
        "framework/languages/engines/Unity/Assets/packages.config",
        "dotnet",
        "Unity NuGet Zlink.Stream.Connector",
        rf'(<package id="Zlink\.Stream\.Connector" version=")(?P<version>{SEMVER})(" />)',
    ),
    FrameworkField(
        "framework/languages/engines/Unity/Packages/manifest.json",
        "node",
        "Unity WebGL package framework-node tag",
        rf'(com\.zlink\.stream-connector\.webgl#framework-node/v)(?P<version>{SEMVER})(")',
    ),
    FrameworkField(
        "framework/languages/engines/Unity/README.md",
        "node",
        "Unity README framework-node tag",
        rf'(`framework-node/v)(?P<version>{SEMVER})(`)',
    ),
    FrameworkField(
        "framework/languages/engines/Unity/README.md",
        "dotnet",
        "Unity README Zlink.Stream.Connector version",
        rf'(`Zlink\.Stream\.Connector` `)(?P<version>{SEMVER})(`)',
    ),
    FrameworkField(
        "framework/languages/engines/Unity/README.ko.md",
        "node",
        "Unity README (ko) framework-node tag",
        rf'(`framework-node/v)(?P<version>{SEMVER})(`)',
    ),
    FrameworkField(
        "framework/languages/engines/Unity/README.ko.md",
        "dotnet",
        "Unity README (ko) Zlink.Stream.Connector version",
        rf'(`Zlink\.Stream\.Connector` `)(?P<version>{SEMVER})(`)',
    ),
    FrameworkField(
        "framework/doc/framework/install.ko.md",
        "java",
        "guide Java/Kotlin Maven coordinates",
        rf'(systems\.zlink:zlink-[a-z-]+:)(?P<version>{SEMVER})',
        4,
    ),
    FrameworkField(
        "framework/doc/framework/install.ko.md",
        "node",
        "guide Unity WebGL framework-node tag",
        rf'(com\.zlink\.stream-connector\.webgl#framework-node/v)(?P<version>{SEMVER})',
    ),
    FrameworkField(
        "framework/doc/framework/install.en.md",
        "java",
        "guide Java/Kotlin Maven coordinates",
        rf'(systems\.zlink:zlink-[a-z-]+:)(?P<version>{SEMVER})',
        4,
    ),
    FrameworkField(
        "framework/doc/framework/install.en.md",
        "node",
        "guide Unity WebGL framework-node tag",
        rf'(com\.zlink\.stream-connector\.webgl#framework-node/v)(?P<version>{SEMVER})',
    ),
    FrameworkField(
        "framework/doc/framework/common/guide/stream-connector/02-getting-started.ko.md",
        "java",
        "guide Java/Kotlin Maven coordinates",
        rf'(systems\.zlink:zlink-[a-z-]+:)(?P<version>{SEMVER})',
        3,
    ),
    FrameworkField(
        "framework/doc/framework/common/guide/stream-connector/02-getting-started.en.md",
        "java",
        "guide Java/Kotlin Maven coordinates",
        rf'(systems\.zlink:zlink-[a-z-]+:)(?P<version>{SEMVER})',
        3,
    ),
    FrameworkField(
        "framework/doc/framework/java/guide/stream-connector/02-getting-started.ko.md",
        "java",
        "guide Java/Kotlin Maven coordinates",
        rf'(systems\.zlink:zlink-[a-z-]+:)(?P<version>{SEMVER})',
        1,
    ),
    FrameworkField(
        "framework/doc/framework/java/guide/stream-connector/02-getting-started.en.md",
        "java",
        "guide Java/Kotlin Maven coordinates",
        rf'(systems\.zlink:zlink-[a-z-]+:)(?P<version>{SEMVER})',
        1,
    ),
    FrameworkField(
        "framework/doc/framework/kotlin/guide/stream-connector/02-getting-started.ko.md",
        "java",
        "guide Java/Kotlin Maven coordinates",
        rf'(systems\.zlink:zlink-[a-z-]+:)(?P<version>{SEMVER})',
        2,
    ),
    FrameworkField(
        "framework/doc/framework/kotlin/guide/stream-connector/02-getting-started.en.md",
        "java",
        "guide Java/Kotlin Maven coordinates",
        rf'(systems\.zlink:zlink-[a-z-]+:)(?P<version>{SEMVER})',
        2,
    ),
    FrameworkField(
        "framework/doc/framework/node/guide/stream-connector/09-unity-webgl.ko.md",
        "node",
        "guide Unity WebGL framework-node tag",
        rf'(com\.zlink\.stream-connector\.webgl#framework-node/v)(?P<version>{SEMVER})',
    ),
    FrameworkField(
        "framework/doc/framework/node/guide/stream-connector/09-unity-webgl.en.md",
        "node",
        "guide Unity WebGL framework-node tag",
        rf'(com\.zlink\.stream-connector\.webgl#framework-node/v)(?P<version>{SEMVER})',
    ),
    FrameworkField(
        "framework/perf/schema/packages.json",
        "dotnet",
        "perf measured dotnet package",
        rf'("dotnet"\s*:\s*")(?P<version>{SEMVER})(")',
    ),
    FrameworkField(
        "framework/perf/schema/packages.json",
        "cpp",
        "perf measured cpp package",
        rf'("cpp"\s*:\s*")(?P<version>{SEMVER})(")',
    ),
    FrameworkField(
        "framework/perf/schema/packages.json",
        "java",
        "perf measured java package",
        rf'("java"\s*:\s*")(?P<version>{SEMVER})(")',
    ),
    FrameworkField(
        "framework/perf/schema/packages.json",
        "java",
        "perf measured kotlin package",
        rf'("kotlin"\s*:\s*")(?P<version>{SEMVER})(")',
    ),
    FrameworkField(
        "framework/perf/schema/packages.json",
        "node",
        "perf measured node package",
        rf'("node"\s*:\s*")(?P<version>{SEMVER})(")',
    ),
    FrameworkField(
        "framework/languages/node/perf/package.json",
        "node",
        "Node perf published Framework package pins",
        (
            rf'("@zlink-systems/(?:framework|framework-locations-redis|'
            rf'nestjs|stream-connector)"\s*:\s*")(?P<version>{SEMVER})(")'
        ),
        expected=4,
    ),
)


# path, package name, internal Framework dependency field count
FRAMEWORK_NODE_PACKAGE_REGISTRY = (
    ("framework/languages/node/package.json", "@zlink-systems/node-framework-workspace", 1),
    ("framework/languages/node/packages/framework/package.json", "@zlink-systems/framework", 1),
    ("framework/languages/node/packages/framework-codec-msgpack/package.json", "@zlink-systems/framework-codec-msgpack", 3),
    ("framework/languages/node/packages/framework-codec-protobuf/package.json", "@zlink-systems/framework-codec-protobuf", 2),
    ("framework/languages/node/packages/framework-locations-redis/package.json", "@zlink-systems/framework-locations-redis", 1),
    ("framework/languages/node/packages/framework-locations-postgresql/package.json", "@zlink-systems/framework-locations-postgresql", 1),
    ("framework/languages/node/packages/framework-locations-etcd/package.json", "@zlink-systems/framework-locations-etcd", 1),
    ("framework/languages/node/packages/http-client/package.json", "@zlink-systems/http-client", 2),
    ("framework/languages/node/packages/nestjs/package.json", "@zlink-systems/nestjs", 2),
    ("framework/languages/node/packages/stream-connector/package.json", "@zlink-systems/stream-connector", 1),
    ("framework/languages/node/packages/stream-wire/package.json", "@zlink-systems/stream-wire", 0),
    # The Unity WebGL UPM adapter embeds the stream-connector browser bundle, so it
    # releases with the Node framework version and carries no dependency pin.
    (
        "framework/languages/unity/com.zlink.stream-connector.webgl/package.json",
        "com.zlink.stream-connector.webgl",
        0,
    ),
)


# Sample package versions are sample metadata; only these internal dependency
# fields are owned by the corresponding Framework language VERSION file.
FRAMEWORK_NODE_SAMPLE_REGISTRY = (
    ("framework/languages/node/samples/Bingo.Ts/package.json", 6),
    ("framework/languages/node/samples/DeliveryDispatch.Ts/package.json", 4),
    ("framework/languages/node/samples/GameQuest.Ts/package.json", 4),
    ("framework/languages/node/samples/ShoppingMall.Ts/package.json", 5),
    ("framework/languages/node/samples/SupportChat.Ts/package.json", 4),
    ("framework/languages/node/samples/TicTacToe.Ts/package.json", 4),
    ("framework/languages/node/samples/ZoneWorld/package.json", 4),
)


# package-lock.json mirrors the root/workspace package versions and internal pins.
FRAMEWORK_NODE_LOCK_PACKAGE_REGISTRY = (
    ("@zlink-systems/node-framework-workspace", 2),
    ("@zlink-systems/framework", 1),
    ("@zlink-systems/framework-codec-msgpack", 1),
    ("@zlink-systems/framework-codec-protobuf", 1),
    ("@zlink-systems/framework-locations-redis", 1),
    ("@zlink-systems/framework-locations-postgresql", 1),
    ("@zlink-systems/framework-locations-etcd", 1),
    ("@zlink-systems/nestjs", 1),
    ("@zlink-systems/stream-connector", 1),
    ("@zlink-systems/stream-wire", 1),
)


FRAMEWORK_CPP_SAMPLE_VCPKG_REGISTRY = (
    "framework/languages/cpp/samples/Bingo/vcpkg.json",
    "framework/languages/cpp/samples/DeliveryDispatch/vcpkg.json",
    "framework/languages/cpp/samples/GameQuest/vcpkg.json",
    "framework/languages/cpp/samples/ShoppingMall/vcpkg.json",
    "framework/languages/cpp/samples/SupportChat/vcpkg.json",
    "framework/languages/cpp/samples/TicTacToe/vcpkg.json",
    "framework/languages/cpp/samples/ZoneWorld/vcpkg.json",
)


FRAMEWORK_CPP_SAMPLE_CONAN_REGISTRY = (
    "framework/languages/cpp/samples/Bingo/conanfile.txt",
    "framework/languages/cpp/samples/DeliveryDispatch/conanfile.txt",
    "framework/languages/cpp/samples/GameQuest/conanfile.txt",
    "framework/languages/cpp/samples/ShoppingMall/conanfile.txt",
    "framework/languages/cpp/samples/SupportChat/conanfile.txt",
    "framework/languages/cpp/samples/TicTacToe/conanfile.txt",
    "framework/languages/cpp/samples/ZoneWorld/conanfile.txt",
)


def update_framework_node_dependency(source: str, version: str, expected: int) -> str:
    pattern = re.compile(r'("@zlink-systems/zlink"\s*:\s*")([^"]+)(")')

    def replacement(match: re.Match[str]) -> str:
        value = match.group(2)
        if value.startswith("file:"):
            value = re.sub(
                rf"zlink-systems-zlink-{SEMVER}\.tgz$",
                f"zlink-systems-zlink-{version}.tgz",
                value,
            )
        else:
            value = version
        return f"{match.group(1)}{value}{match.group(3)}"

    result, count = pattern.subn(replacement, source)
    if count != expected:
        raise SyncError(
            f"Framework Node manifest expected {expected} binding dependency pin(s), found {count}"
        )
    return result


def update_framework_node_lock(source: str, version: str) -> str:
    source = update_framework_node_dependency(source, version, 3)
    marker = '    "node_modules/@zlink-systems/zlink": {'
    start = source.find(marker)
    if start < 0:
        raise SyncError("Framework Node lockfile has no installed binding entry")
    end = source.find('\n    },\n    "node_modules/', start)
    if end < 0:
        raise SyncError("Framework Node lockfile binding entry is not structurally bounded")
    end += len("\n    },")
    block = source[start:end]
    original_block = block
    block, version_count = re.subn(
        rf'("version"\s*:\s*"){SEMVER}(")',
        rf"\g<1>{version}\2",
        block,
        count=1,
    )
    # The lockfile entry is either the local-package pin
    # (file:...zlink-systems-zlink-<ver>.tgz) or, after the binding is published,
    # the registry tarball (https://registry.npmjs.org/@zlink-systems/zlink/-/zlink-<ver>.tgz).
    block, resolved_count = re.subn(
        rf'("resolved"\s*:\s*"(?:file:[^"]*zlink-systems-zlink-|https://registry\.npmjs\.org/@zlink-systems/zlink/-/zlink-)){SEMVER}(\.tgz")',
        rf"\g<1>{version}\2",
        block,
        count=1,
    )
    if version_count != 1 or resolved_count != 1:
        raise SyncError("Framework Node lockfile binding entry lacks version/resolved fields")
    if block != original_block:
        block = re.sub(r'^\s*"integrity"\s*:\s*"[^"]+",\n', "", block, flags=re.MULTILINE)
    return source[:start] + block + source[end:]


# All published consumer locks are checked against their manifests. Only locks
# with managed root pins are rewritten; npm owns installed package metadata.
FRAMEWORK_RELEASE_NODE_LOCKS = (
    ("framework/languages/node/perf/package-lock.json", False),
    ("framework/languages/node/tutorial/package-lock.json", False),
    ("framework/languages/node/tutorial/StreamClient/package-lock.json", True),
    ("framework/languages/node/tutorial/HttpClient/package-lock.json", False),
    ("framework/languages/node/quickstart/package-lock.json", True),
)
NODE_REGISTRY_CONSUMER_LOCKS = tuple(
    relative for relative, managed_root in FRAMEWORK_RELEASE_NODE_LOCKS if managed_root
)


def check_framework_release_node_locks(enabled: bool) -> None:
    """Optionally require release consumer locks to match package declarations."""
    if not enabled:
        return
    for lock_relative, _ in FRAMEWORK_RELEASE_NODE_LOCKS:
        package_relative = lock_relative.removesuffix("package-lock.json") + "package.json"
        try:
            manifest = json.loads((REPO_ROOT / package_relative).read_text(encoding="utf-8"))
            lock = json.loads((REPO_ROOT / lock_relative).read_text(encoding="utf-8"))
            lock_root = lock["packages"][""]
        except (OSError, UnicodeError, json.JSONDecodeError, KeyError, TypeError) as exc:
            raise SyncError(f"{lock_relative}: cannot read package manifest/lock root: {exc}") from exc

        for field in ("dependencies", "devDependencies", "optionalDependencies"):
            expected = {
                name: version for name, version in manifest.get(field, {}).items()
                if name.startswith("@zlink-systems/")
            }
            actual = {
                name: version for name, version in lock_root.get(field, {}).items()
                if name.startswith("@zlink-systems/")
            }
            if actual != expected:
                raise SyncError(
                    f"{lock_relative}: root {field} @zlink-systems dependencies differ from "
                    f"{package_relative} (package.json={expected}, lock={actual})"
                )


def update_node_registry_consumer_lock(source: str, version: str) -> str:
    lock = json.loads(source)
    root = lock["packages"][""]
    for field in ("dependencies", "devDependencies", "optionalDependencies"):
        for name in root.get(field, {}):
            if re.fullmatch(FRAMEWORK_NODE_INTERNAL_NAME, name):
                root[field][name] = version
    return json.dumps(lock, indent=2) + "\n"


def synchronize_framework(
    sync: Synchronizer, versions: dict[str, str], local_packages: bool = False
) -> None:
    for field in FRAMEWORK_SCALAR_FIELDS:
        if not field.required and not (REPO_ROOT / field.relative).is_file():
            continue
        version = versions[field.owner]
        sync.regex(
            field.relative,
            field.pattern,
            lambda match, version=version: replace_version_group(match, version),
            field.expected,
        )

    version = versions["node"]
    internal_dependency_pattern = node_internal_dependency_pattern()
    for relative, package_name, expected_dependencies in FRAMEWORK_NODE_PACKAGE_REGISTRY:
        sync.regex(
            relative,
            node_package_version_pattern(package_name),
            lambda match, version=version: replace_version_group(match, version),
            1,
        )
        sync.regex(
            relative,
            internal_dependency_pattern,
            lambda match, version=version: replace_version_group(match, version),
            expected_dependencies,
        )

    for relative, expected_dependencies in FRAMEWORK_NODE_SAMPLE_REGISTRY:
        sync.regex(
            relative,
            internal_dependency_pattern,
            lambda match, version=version: replace_version_group(match, version),
            expected_dependencies,
        )

    node_lock = "framework/languages/node/package-lock.json"
    for package_name, expected in FRAMEWORK_NODE_LOCK_PACKAGE_REGISTRY:
        sync.regex(
            node_lock,
            node_package_version_pattern(package_name),
            lambda match, version=version: replace_version_group(match, version),
            expected,
        )
    sync.regex(
        node_lock,
        rf'("node_modules/@zlink-systems/http-client"\s*:\s*{{\s*"version"\s*:\s*")(?P<version>{SEMVER})(")',
        lambda match, version=version: replace_version_group(match, version),
        1,
    )
    for relative in NODE_REGISTRY_CONSUMER_LOCKS:
        sync.transform(
            relative,
            lambda source: update_node_registry_consumer_lock(source, version),
        )
    sync.regex(
        node_lock,
        internal_dependency_pattern,
        lambda match, version=version: replace_version_group(match, version),
        15,
    )
    sync.regex(
        node_lock,
        rf'("resolved"\s*:\s*"file:[^"]*zlink-systems-http-client-)(?P<version>{SEMVER})(\.tgz")',
        lambda match, version=version: replace_version_group(match, version),
        1,
    )

    version = versions["cpp"]
    for relative in FRAMEWORK_CPP_SAMPLE_VCPKG_REGISTRY:
        sync.regex(
            relative,
            rf'("version-string"\s*:\s*")(?P<version>{SEMVER})(")',
            lambda match, version=version: replace_version_group(match, version),
            1,
        )
    for relative in FRAMEWORK_CPP_SAMPLE_CONAN_REGISTRY:
        sync.regex(
            relative,
            rf"(?m)^(zlink-framework/)(?P<version>{SEMVER})$",
            lambda match, version=version: replace_version_group(match, version),
            1,
        )
    for relative in NODE_REGISTRY_CONSUMER_LOCKS:
        synchronize_node_lock(sync, relative, regenerate=not local_packages)


# Genre templates use only published packages (framework/templates/TEMPLATE-AUTHORING.ko.md),
# so their pins are independent of framework/languages/<lang>/VERSION. Each language's
# templates/TEMPLATE_VERSIONS owns them, and values flow only from that file into the
# templates. The Java file owns both the Java and the Kotlin templates.
TEMPLATE_FRAMEWORK_KEY = "ZLINK_TEMPLATE_FRAMEWORK_VERSION"
TEMPLATE_BINDING_KEY = "ZLINK_TEMPLATE_BINDING_VERSION"
TEMPLATE_DOTNET_NETWORK_SYNC_KEYS = {
    "ZLINK_TEMPLATE_NETWORK_SYNC_VERSION": "network_sync",
    "ZLINK_TEMPLATE_NETWORK_SYNC_BINDING_VERSION": "network_sync_binding",
}
# The Location server image is released separately. docker-compose.yml of each Java, Kotlin and
# Node template is the only file that names it, so documents mention no image version.
TEMPLATE_LOCATION_SERVER_KEYS = {
    "ZLINK_TEMPLATE_LOCATION_SERVER_VERSION": "location_server",
}
TEMPLATE_EXTRA_KEYS = {
    "dotnet": TEMPLATE_DOTNET_NETWORK_SYNC_KEYS,
    "java": TEMPLATE_LOCATION_SERVER_KEYS,
    "node": TEMPLATE_LOCATION_SERVER_KEYS,
}
# C++ templates take the binding from the Framework prebuilt, so they pin no binding.
TEMPLATE_BINDING_LANGUAGES = ("dotnet", "java", "node")


def template_versions_path(language: str) -> str:
    return f"framework/languages/{language}/templates/TEMPLATE_VERSIONS"


CONNECTOR_EXAMPLES = "framework/templates/connector-examples"
CONNECTOR_EXAMPLE_VERSIONS = f"{CONNECTOR_EXAMPLES}/TEMPLATE_VERSIONS"


def read_template_versions(
    relative: str, pins_binding: bool, extra_keys: dict[str, str] | None = None,
) -> dict[str, str]:
    keys = {TEMPLATE_FRAMEWORK_KEY: "framework"}
    if pins_binding:
        keys[TEMPLATE_BINDING_KEY] = "binding"
    keys.update(extra_keys or {})
    layout = ", ".join(f"{key}=X.Y.Z" for key in keys)
    values: dict[str, str] = {}
    for line in (REPO_ROOT / relative).read_text(encoding="utf-8").splitlines():
        key, separator, value = line.partition("=")
        if (
            not separator
            or key not in keys
            or keys[key] in values
            or not re.fullmatch(SEMVER, value)
        ):
            raise SyncError(f"{relative} must contain exactly {layout}")
        values[keys[key]] = value
    if len(values) != len(keys):
        raise SyncError(f"{relative} must contain exactly {layout}")
    return values


def template_versions() -> dict[str, dict[str, str]]:
    """Read the language-owned genre template pins."""
    return {
        language: read_template_versions(
            template_versions_path(language),
            language in TEMPLATE_BINDING_LANGUAGES,
            TEMPLATE_EXTRA_KEYS.get(language),
        )
        for language in FRAMEWORK_LANGUAGES
    }


@dataclass(frozen=True)
class TemplateField:
    """One pinned version field in a template's package configuration."""

    relative: str
    kind: str
    pattern: str
    expected: int = 1


TEMPLATE_CONFIG_FIELDS = {
    "cpp": (
        TemplateField(
            "bootstrap.cmake",
            "framework",
            rf'(set\(ZLINK_FRAMEWORK_CPP_VERSION ")(?P<version>{SEMVER})("\))',
        ),
    ),
    "dotnet": (
        TemplateField(
            "Directory.Packages.props",
            "framework",
            rf'(<PackageVersion Include="Zlink\.[A-Za-z.]+" Version=")(?P<version>{SEMVER})(")',
            4,
        ),
        TemplateField(
            "Directory.Packages.props",
            "binding",
            rf'(<PackageVersion Include="Zlink" Version=")(?P<version>{SEMVER})(")',
        ),
    ),
    "java": (
        TemplateField(
            "build.gradle.kts",
            "framework",
            rf'(extra\["frameworkVersion"\] = ")(?P<version>{SEMVER})(")',
        ),
        TemplateField(
            "build.gradle.kts",
            "binding",
            rf'(extra\["bindingVersion"\] = ")(?P<version>{SEMVER})(")',
        ),
        TemplateField(
            "docker-compose.yml",
            "location_server",
            rf'(ghcr\.io/zlinksystems/zlink-location:)(?P<version>{SEMVER})',
        ),
    ),
    "node": (
        TemplateField(
            "package.json",
            "framework",
            node_internal_dependency_pattern(),
            4,
        ),
        TemplateField(
            "package.json",
            "binding",
            rf'("@zlink-systems/zlink"\s*:\s*")(?P<version>{SEMVER})(")',
        ),
        TemplateField(
            "docker-compose.yml",
            "location_server",
            rf'(ghcr\.io/zlinksystems/zlink-location:)(?P<version>{SEMVER})',
        ),
    ),
}

# The opt-in Network Sync packages use separately owned published template pins.
TEMPLATE_DOTNET_FRAMEWORK_PINS = {
    "framework/languages/dotnet/templates/fps-entry-lobby": (
        TemplateField(
            "Directory.Packages.props",
            "network_sync",
            rf"(<NetworkSyncPackageVersion>)(?P<version>{SEMVER})(</NetworkSyncPackageVersion>)",
        ),
        TemplateField(
            "Directory.Packages.props",
            "network_sync_binding",
            rf"(<NetworkSyncBindingVersion>)(?P<version>{SEMVER})(</NetworkSyncBindingVersion>)",
        ),
    ),
}


# These .NET templates receive the binding transitively from Zlink.Framework and
# pin no Zlink package.
TEMPLATE_TRANSITIVE_BINDING = (
    "framework/languages/dotnet/templates/board-tables",
    "framework/languages/dotnet/templates/mmo-seamless",
    "framework/languages/dotnet/templates/starter",
)

# Node templates whose lock root declarations follow TEMPLATE_VERSIONS.
TEMPLATE_NODE_LOCKS = (
    "framework/languages/node/templates/board-tables",
    "framework/languages/node/templates/fps-entry-lobby",
    "framework/languages/node/templates/fps-http-lobby",
    "framework/languages/node/templates/match-entry-lobby",
    "framework/languages/node/templates/match-http-lobby",
    "framework/languages/node/templates/mmo-megaserver",
    "framework/languages/node/templates/mmo-seamless",
    "framework/languages/node/templates/mmo-world-channels",
    "framework/languages/node/templates/morpg-channel-town",
    "framework/languages/node/templates/morpg-fields-instances",
    "framework/languages/node/templates/morpg-lobby-instances",
    "framework/languages/node/templates/starter",
)

TEMPLATE_ROOTS = {
    "cpp": ("framework/languages/cpp/templates",),
    "dotnet": ("framework/languages/dotnet/templates",),
    "java": (
        "framework/languages/java/templates/java",
        "framework/languages/java/templates/kotlin",
    ),
    "node": ("framework/languages/node/templates",),
}

TEMPLATE_DOCUMENTS = ("README.md", "AGENTS.md")

# The complete template registry. Each value lists the (Framework, binding) version
# mentions expected in README.md and AGENTS.md of that template's my-game.
TEMPLATE_DOCUMENT_MENTIONS = {
    "framework/languages/cpp/templates/board-tables": ((3, 0), (0, 0)),
    "framework/languages/cpp/templates/fps-entry-lobby": ((3, 0), (2, 0)),
    "framework/languages/cpp/templates/fps-http-lobby": ((2, 0), (2, 0)),
    "framework/languages/cpp/templates/match-entry-lobby": ((3, 0), (0, 0)),
    "framework/languages/cpp/templates/match-http-lobby": ((3, 0), (0, 0)),
    "framework/languages/cpp/templates/mmo-megaserver": ((3, 0), (0, 0)),
    "framework/languages/cpp/templates/mmo-seamless": ((3, 0), (0, 0)),
    "framework/languages/cpp/templates/mmo-world-channels": ((3, 0), (0, 0)),
    "framework/languages/cpp/templates/morpg-channel-town": ((3, 0), (0, 0)),
    "framework/languages/cpp/templates/morpg-fields-instances": ((3, 0), (0, 0)),
    "framework/languages/cpp/templates/morpg-lobby-instances": ((3, 0), (0, 0)),
    "framework/languages/cpp/templates/starter": ((3, 0), (0, 0)),
    "framework/languages/dotnet/templates/board-tables": ((2, 0), (2, 0)),
    "framework/languages/dotnet/templates/fps-entry-lobby": ((2, 0), (1, 0)),
    "framework/languages/dotnet/templates/fps-http-lobby": ((2, 0), (1, 0)),
    "framework/languages/dotnet/templates/match-entry-lobby": ((2, 0), (2, 0)),
    "framework/languages/dotnet/templates/match-http-lobby": ((2, 1), (2, 0)),
    "framework/languages/dotnet/templates/mmo-megaserver": ((1, 0), (2, 0)),
    "framework/languages/dotnet/templates/mmo-seamless": ((2, 0), (2, 0)),
    "framework/languages/dotnet/templates/mmo-world-channels": ((2, 1), (2, 0)),
    "framework/languages/dotnet/templates/morpg-channel-town": ((2, 1), (2, 0)),
    "framework/languages/dotnet/templates/morpg-fields-instances": ((2, 1), (2, 0)),
    "framework/languages/dotnet/templates/morpg-lobby-instances": ((2, 1), (2, 0)),
    "framework/languages/dotnet/templates/starter": ((1, 0), (0, 0)),
    "framework/languages/java/templates/java/board-tables": ((2, 1), (1, 1)),
    "framework/languages/java/templates/java/fps-entry-lobby": ((1, 1), (1, 0)),
    "framework/languages/java/templates/java/fps-http-lobby": ((1, 1), (1, 0)),
    "framework/languages/java/templates/java/match-entry-lobby": ((2, 1), (1, 1)),
    "framework/languages/java/templates/java/match-http-lobby": ((2, 1), (1, 1)),
    "framework/languages/java/templates/java/mmo-megaserver": ((2, 1), (1, 1)),
    "framework/languages/java/templates/java/mmo-seamless": ((2, 0), (1, 1)),
    "framework/languages/java/templates/java/mmo-world-channels": ((2, 1), (1, 1)),
    "framework/languages/java/templates/java/morpg-channel-town": ((2, 1), (1, 1)),
    "framework/languages/java/templates/java/morpg-fields-instances": ((3, 0), (1, 1)),
    "framework/languages/java/templates/java/morpg-lobby-instances": ((2, 1), (1, 1)),
    "framework/languages/java/templates/java/starter": ((2, 1), (0, 0)),
    "framework/languages/java/templates/kotlin/board-tables": ((0, 0), (2, 1)),
    "framework/languages/java/templates/kotlin/fps-entry-lobby": ((0, 0), (0, 0)),
    "framework/languages/java/templates/kotlin/fps-http-lobby": ((0, 0), (0, 0)),
    "framework/languages/java/templates/kotlin/match-entry-lobby": ((1, 0), (2, 1)),
    "framework/languages/java/templates/kotlin/match-http-lobby": ((1, 0), (2, 1)),
    "framework/languages/java/templates/kotlin/mmo-megaserver": ((1, 0), (2, 1)),
    "framework/languages/java/templates/kotlin/mmo-seamless": ((1, 0), (2, 1)),
    "framework/languages/java/templates/kotlin/mmo-world-channels": ((1, 0), (2, 1)),
    "framework/languages/java/templates/kotlin/morpg-channel-town": ((1, 0), (2, 1)),
    "framework/languages/java/templates/kotlin/morpg-fields-instances": ((3, 0), (3, 1)),
    "framework/languages/java/templates/kotlin/morpg-lobby-instances": ((1, 0), (2, 1)),
    "framework/languages/java/templates/kotlin/starter": ((2, 1), (0, 0)),
    "framework/languages/node/templates/board-tables": ((2, 2), (2, 0)),
    "framework/languages/node/templates/fps-entry-lobby": ((2, 0), (1, 0)),
    "framework/languages/node/templates/fps-http-lobby": ((2, 0), (1, 0)),
    "framework/languages/node/templates/match-entry-lobby": ((2, 0), (2, 0)),
    "framework/languages/node/templates/match-http-lobby": ((2, 0), (2, 0)),
    "framework/languages/node/templates/mmo-megaserver": ((2, 0), (2, 0)),
    "framework/languages/node/templates/mmo-seamless": ((2, 0), (2, 0)),
    "framework/languages/node/templates/mmo-world-channels": ((2, 0), (2, 0)),
    "framework/languages/node/templates/morpg-channel-town": ((2, 0), (2, 0)),
    "framework/languages/node/templates/morpg-fields-instances": ((2, 1), (2, 0)),
    "framework/languages/node/templates/morpg-lobby-instances": ((2, 1), (2, 0)),
    "framework/languages/node/templates/starter": ((1, 0), (0, 0)),
}

# Korean template READMEs that contain package pins. Counts follow the same
# (Framework, binding) convention as TEMPLATE_DOCUMENT_MENTIONS.
TEMPLATE_KO_README_MENTIONS = {
    **{
        f"framework/languages/cpp/templates/{name}": (1, 0)
        for name in (
            "fps-entry-lobby", "fps-http-lobby", "match-entry-lobby",
            "match-http-lobby", "mmo-megaserver", "mmo-seamless", "mmo-world-channels",
            "morpg-channel-town", "morpg-fields-instances", "morpg-lobby-instances", "starter",
        )
    },
    **{
        f"framework/languages/dotnet/templates/{name}": (1, 1) if name == "starter" else (2, 1)
        for name in (
            "fps-entry-lobby", "fps-http-lobby", "match-entry-lobby", "match-http-lobby",
            "mmo-megaserver", "mmo-seamless", "mmo-world-channels", "morpg-channel-town",
            "morpg-fields-instances", "morpg-lobby-instances", "starter",
        )
    },
}


def template_directories(language: str) -> list[str]:
    """Registered template directories of one language; unregistered ones are an error."""
    registered: list[str] = []
    for root in TEMPLATE_ROOTS[language]:
        present = {
            path.parent.relative_to(REPO_ROOT).as_posix()
            for path in (REPO_ROOT / root).glob("*/my-game")
        }
        listed = {
            template
            for template in TEMPLATE_DOCUMENT_MENTIONS
            if template.startswith(f"{root}/")
        }
        if present != listed:
            raise SyncError(
                f"{root}: templates {sorted(present ^ listed)} are not both present and "
                "registered in TEMPLATE_DOCUMENT_MENTIONS"
            )
        registered.extend(sorted(listed))
    return registered


# A document mention of a milestone ("planned for", "scheduled for", "fixed in") or a
# past validation run names a release, not the pinned package version.
def template_document_pattern(values: set[str]) -> str:
    alternatives = "|".join(re.escape(value) for value in sorted(values))
    return (
        r"(?<![0-9.])(?<!planned for )(?<!scheduled for )(?<!fixed in )"
        rf"(?P<version>{alternatives})(?!\.?[0-9])(?! validation)"
    )


def update_template_node_lock(source: str, pins: dict[str, str]) -> str:
    lock = json.loads(update_node_registry_consumer_lock(source, pins["framework"]))
    lock["packages"][""]["dependencies"]["@zlink-systems/zlink"] = pins["binding"]
    return json.dumps(lock, indent=2) + "\n"


def synchronize_templates(sync: Synchronizer, pins: dict[str, dict[str, str]]) -> None:
    for language, fields in TEMPLATE_CONFIG_FIELDS.items():
        templates = template_directories(language)
        # Documents name the version that the configuration pinned before this run.
        previous: dict[str, set[str]] = {"framework": set(), "binding": set()}
        for template in templates:
            for field in fields:
                if field.kind not in previous:
                    continue
                source = (REPO_ROOT / template / "my-game" / field.relative).read_text(
                    encoding="utf-8"
                )
                previous[field.kind].update(
                    match.group("version") for match in re.finditer(field.pattern, source)
                )
        if previous["framework"] & previous["binding"]:
            raise SyncError(
                f"{language} templates pin the same version as Framework and binding: "
                f"{sorted(previous['framework'] & previous['binding'])}"
            )
        kinds = {version: kind for kind, versions in previous.items() for version in versions}

        for template in templates:
            game = f"{template}/my-game"
            for field in fields:
                version = pins[language][field.kind]
                sync.regex(
                    f"{game}/{field.relative}",
                    field.pattern,
                    lambda match, version=version: replace_version_group(match, version),
                    0
                    if field.kind == "binding" and template in TEMPLATE_TRANSITIVE_BINDING
                    else field.expected,
                )
            lock = f"{game}/package-lock.json"
            if template in TEMPLATE_NODE_LOCKS:
                sync.transform(
                    lock,
                    lambda source: update_template_node_lock(source, pins[language]),
                )
            elif (REPO_ROOT / lock).exists():
                raise SyncError(f"{lock} is not registered in TEMPLATE_NODE_LOCKS")
            for document, expected in zip(
                TEMPLATE_DOCUMENTS, TEMPLATE_DOCUMENT_MENTIONS[template]
            ):
                sync.transform(
                    f"{game}/{document}",
                    lambda source, relative=f"{game}/{document}", expected=expected: (
                        update_template_document(
                            source, relative, kinds, pins[language], expected
                        )
                    ),
                )
            if template in TEMPLATE_KO_README_MENTIONS:
                document = f"{game}/README.ko.md"
                sync.transform(
                    document,
                    lambda source, relative=document, expected=TEMPLATE_KO_README_MENTIONS[template]: (
                        update_template_document(source, relative, kinds, pins[language], expected)
                    ),
                )


def update_template_document(
    source: str,
    relative: str,
    kinds: dict[str, str],
    pins: dict[str, str],
    expected: tuple[int, int],
) -> str:
    found = {"framework": 0, "binding": 0}

    def replace(match: re.Match[str]) -> str:
        kind = kinds[match.group("version")]
        found[kind] += 1
        return pins[kind]

    result = source
    if kinds:
        result = re.sub(template_document_pattern(set(kinds)), replace, source)
    if (found["framework"], found["binding"]) != expected:
        raise SyncError(
            f"{relative}: expected {expected[0]} Framework and {expected[1]} binding "
            f"version mention(s), found {found['framework']} and {found['binding']}"
        )
    return result


CONNECTOR_EXAMPLE_FIELDS = (
    TemplateField("server/package.json", "framework", node_internal_dependency_pattern(), 2),
    TemplateField("server/package.json", "binding", TEMPLATE_CONFIG_FIELDS["node"][1].pattern),
    TemplateField("client/typescript/package.json", "framework", node_internal_dependency_pattern()),
    TemplateField(
        "client/csharp/ConnectorExample.csproj",
        "framework",
        rf'(<PackageReference Include="Zlink\.Stream\.Connector" Version=")(?P<version>{SEMVER})(")',
    ),
    TemplateField(
        "client/java/build.gradle.kts",
        "framework",
        rf'("systems\.zlink:zlink-stream-connector:)(?P<version>{SEMVER})(")',
    ),
)
CONNECTOR_EXAMPLE_LOCKS = ("server/package-lock.json", "client/typescript/package-lock.json")


def synchronize_connector_examples(sync: Synchronizer, pins: dict[str, str], local_packages: bool) -> None:
    for field in CONNECTOR_EXAMPLE_FIELDS:
        version = pins[field.kind]
        sync.regex(
            f"{CONNECTOR_EXAMPLES}/{field.relative}",
            field.pattern,
            lambda match, version=version: replace_version_group(match, version),
            field.expected,
        )

    for lock in CONNECTOR_EXAMPLE_LOCKS:
        relative = f"{CONNECTOR_EXAMPLES}/{lock}"
        update = update_template_node_lock if lock.startswith("server/") else (
            lambda source, pins: update_node_registry_consumer_lock(source, pins["framework"])
        )
        sync.transform(relative, lambda source: update(source, pins))
        synchronize_node_lock(sync, relative, regenerate=not local_packages)


def synchronize_location_server(sync: Synchronizer, version: str) -> None:
    """Every sample and template starts the server image of this version."""
    for path in sorted(REPO_ROOT.glob("framework/languages/*/location-server-image.txt")):
        sync.regex(
            path.relative_to(REPO_ROOT).as_posix(),
            rf"\A(?P<prefix>ghcr\.io/zlinksystems/zlink-location:){SEMVER}\n\Z",
            rf"\g<prefix>{version}\n",
            1,
        )
    for path in sorted(REPO_ROOT.glob("framework/languages/*/templates/TEMPLATE_VERSIONS")):
        sync.transform(
            path.relative_to(REPO_ROOT).as_posix(),
            lambda source: re.sub(
                r"^(ZLINK_TEMPLATE_LOCATION_SERVER_VERSION=).*$",
                rf"\g<1>{version}",
                source,
                flags=re.M,
            ),
        )


def synchronize_template_versions(
    write: bool, local_packages: bool = False,
) -> tuple[dict[str, dict[str, str]], list[Path]]:
    templates = template_versions()
    sync = Synchronizer(write)
    synchronize_templates(sync, templates)
    if "dotnet" in templates:
        for template, fields in TEMPLATE_DOTNET_FRAMEWORK_PINS.items():
            for field in fields:
                sync.regex(
                    f"{template}/my-game/{field.relative}",
                    field.pattern,
                    lambda match, version=templates["dotnet"][field.kind]: replace_version_group(match, version),
                    field.expected,
                )
    for template in TEMPLATE_NODE_LOCKS:
        synchronize_node_lock(
            sync, f"{template}/my-game/package-lock.json", regenerate=not local_packages
        )
    templates["connector-examples"] = read_template_versions(CONNECTOR_EXAMPLE_VERSIONS, True)
    synchronize_connector_examples(sync, templates["connector-examples"], local_packages)
    return templates, sync.changed


def synchronize(
    write: bool, local_packages: bool = False, check_node_locks: bool = False,
) -> tuple[
    str,
    dict[str, str],
    dict[str, str],
    dict[str, dict[str, str]],
    list[Path],
    list[Path],
    list[Path],
]:
    major, minor, patch, core_version, _abi_soversion = repository_version()
    bindings = binding_versions()
    frameworks = framework_versions()
    version_path = f"{major}_{minor}_{patch}"
    sync = Synchronizer(write)

    sync.regex(
        "core/CMakeLists.txt",
        rf"project\(zlink VERSION {SEMVER} LANGUAGES C CXX\)",
        f"project(zlink VERSION {core_version} LANGUAGES C CXX)",
        1,
    )
    # The Debian changelog keeps one stanza per release; only the newest
    # (first) stanza is managed, older stanzas stay as history.
    sync.regex(
        "core/packaging/debian/changelog",
        rf"\Azlink \({SEMVER}-0\.1\)",
        f"zlink ({core_version}-0.1)",
        1,
    )
    sync.regex(
        "core/packaging/debian/changelog",
        rf"\A(zlink \([^)]*\)[^\n]*\n\n  \* Package the zlink ){SEMVER}( public ABI\.)",
        rf"\g<1>{core_version}\2",
        1,
    )
    sync.regex(
        "core/packaging/debian/zlink.dsc",
        rf"(?m)^Version: {SEMVER}-0\.1$",
        f"Version: {core_version}-0.1",
        1,
    )
    sync.regex(
        "core/packaging/redhat/zlink.spec",
        rf"(?m)^Version:\s+{SEMVER}$",
        f"Version:       {core_version}",
        1,
    )
    sync.regex(
        "core/packaging/nuget/package.config",
        rf'(version\s*=\s*"){SEMVER}(")',
        rf"\g<1>{core_version}\2",
        1,
    )
    sync.regex(
        "core/packaging/nuget/package.config",
        r'(pathversion=")[0-9]+_[0-9]+_[0-9]+(")',
        rf"\g<1>{version_path}\2",
        1,
    )
    sync.regex(
        "core/packaging/nuget/package.nuspec",
        rf"(<version>){SEMVER}(</version>)",
        rf"\g<1>{core_version}\2",
        1,
    )
    sync.regex(
        "core/packaging/nuget/package.nuspec",
        r"[0-9]+_[0-9]+_[0-9]+",
        version_path,
        24,
    )
    sync.regex(
        "core/packaging/nuget/package.targets",
        r"[0-9]+_[0-9]+_[0-9]+",
        version_path,
        20,
    )
    for relative in (
        "core/include/zlink.h",
        "core/include/zlink/common.h",
        "bindings/c/include/zlink.h",
        "bindings/c/include/zlink/common.h",
        "bindings/cpp/include/zlink.h",
        "bindings/cpp/include/zlink/common.h",
        "bindings/go/include/zlink.h",
        "bindings/go/include/zlink/common.h",
        "bindings/rust/include/zlink.h",
        "bindings/rust/include/zlink/common.h",
    ):
        for name, value in (("MAJOR", major), ("MINOR", minor), ("PATCH", patch)):
            sync.regex(
                relative,
                rf"(?m)^#define ZLINK_VERSION_{name} [0-9]+$",
                f"#define ZLINK_VERSION_{name} {value}",
                1,
            )

    binding_version = bindings["cpp"]
    sync.regex(
        "bindings/cpp/CMakeLists.txt",
        rf"project\(zlink_cpp VERSION {SEMVER} LANGUAGES CXX\)",
        f"project(zlink_cpp VERSION {binding_version} LANGUAGES CXX)",
        1,
    )
    sync.regex(
        "bindings/cpp/CMakeLists.txt",
        rf'(set\(ZLINK_CPP_CORE_VERSION "){SEMVER}(" CACHE STRING)',
        rf"\g<1>{core_version}\2",
        1,
    )
    sync.regex(
        "bindings/cpp/CMakeLists.txt",
        rf"Path to an installed Zlink {SEMVER} Core release prefix",
        f"Path to an installed Zlink {core_version} Core release prefix",
        1,
    )
    sync.regex(
        "bindings/cpp/CMakeLists.txt",
        rf"Expected an installed Core {SEMVER} package",
        f"Expected an installed Core {core_version} package",
        1,
    )
    sync.regex(
        "bindings/cpp/packaging/conan/conanfile.py",
        rf'(    version = "){SEMVER}(")',
        rf"\g<1>{binding_version}\2",
        1,
    )
    # Release archive URLs, version keys and checksums are updated together
    # by release-check.sh --write after the release assets are published.
    sync.regex(
        "vcpkg/ports/zlink-cpp/usage",
        rf"(find_package\(zlink_cpp ){SEMVER}( CONFIG REQUIRED\))",
        rf"\g<1>{binding_version}\2",
        1,
    )
    cpp_version_test = "bindings/cpp/tests/contract/test_cpp_contract_common_header_version.cpp"
    for name, value in (("MAJOR", major), ("MINOR", minor), ("PATCH", patch)):
        sync.regex(
            cpp_version_test,
            rf"(ZLINK_VERSION_{name} == )[0-9]+",
            rf"\g<1>{value}",
            1,
        )
    sync.regex(
        cpp_version_test,
        r"ZLINK_MAKE_VERSION\([0-9]+, [0-9]+, [0-9]+\)",
        f"ZLINK_MAKE_VERSION({major}, {minor}, {patch})",
        1,
    )
    for c_version_test in (
        "bindings/c/tests/test_c_common_header_version.c",
        "bindings/c/tests/test_c_contract_surface.c",
    ):
        for name, value in (("MAJOR", major), ("MINOR", minor), ("PATCH", patch)):
            sync.regex(
                c_version_test,
                rf"(ZLINK_VERSION_{name} == )[0-9]+",
                rf"\g<1>{value}",
                1,
            )
        sync.regex(
            c_version_test,
            r"ZLINK_MAKE_VERSION \([0-9]+, [0-9]+, [0-9]+\)",
            f"ZLINK_MAKE_VERSION ({major}, {minor}, {patch})",
            1,
        )
    binding_version = bindings["dotnet"]
    sync.regex(
        "bindings/dotnet/src/Zlink/Runtime/Native/NativeLibraryLoader.cs",
        rf"(?<![0-9.]){SEMVER}(?![0-9.])",
        core_version,
        2,
    )

    binding_version = bindings["java"]
    java = "bindings/java/build.gradle"
    java_rules = (
        (rf"(?m)^version = '{SEMVER}'$", f"version = '{binding_version}'"),
        (rf"(systems\.zlink\.core\.version', String\),\s*)'{SEMVER}'", rf"\1'{core_version}'"),
        (rf"Core {SEMVER} install prefix", f"Core {core_version} install prefix"),
        (rf"metadata\.version != '{SEMVER}'", f"metadata.version != '{core_version}'"),
        (rf"Core package must report version {SEMVER}", f"Core package must report version {core_version}"),
        (rf"approved\.version != '{SEMVER}'", f"approved.version != '{core_version}'"),
        (rf"'zlink\.core\.version': '{SEMVER}'", f"'zlink.core.version': '{core_version}'"),
    )
    for pattern, replacement in java_rules:
        sync.regex(java, pattern, replacement, 1)
    for language in ("ko", "en"):
        # guide C++ release archives
        guide = f"bindings/doc/guide/cpp/index.{language}.md"
        sync.regex(guide, rf"(releases/download/core/v){SEMVER}", rf"\g<1>{core_version}", 1)
        sync.regex(
            guide,
            rf"(releases/download/cpp/v|zlink-cpp-){SEMVER}",
            rf"\g<1>{bindings['cpp']}",
            4,
        )
        # guide Java/Kotlin Maven coordinates
        guide = f"bindings/doc/guide/java/index.{language}.md"
        sync.regex(guide, rf"(systems\.zlink:zlink:){SEMVER}", rf"\g<1>{binding_version}", 1)
        sync.regex(
            guide,
            rf"(<artifactId>zlink</artifactId>\s*<version>){SEMVER}(</version>)",
            rf"\g<1>{binding_version}\2",
            1,
        )

    binding_version = bindings["node"]
    sync.regex(
        "bindings/node/package.json",
        rf'("name"\s*:\s*"@zlink-systems/zlink",\s*\n\s*"version"\s*:\s*"){SEMVER}(")',
        rf"\g<1>{binding_version}\2",
        1,
    )
    sync.regex(
        "bindings/node/package-lock.json",
        rf'("name"\s*:\s*"@zlink-systems/zlink",\s*\n\s*"version"\s*:\s*"){SEMVER}(")',
        rf"\g<1>{binding_version}\2",
        2,
    )
    for relative in ("bindings/node/scripts/resolve_core.js", "bindings/node/scripts/verify_prebuilds.js"):
        expected = 2 if relative.endswith("resolve_core.js") else 1
        sync.regex(relative, rf"(?<![0-9.]){SEMVER}(?![0-9.])", core_version, expected)

    sync.regex(
        "bindings/go/internal/native/raw_contract_test.go",
        rf'(allowlist\.CoreVersion != "){SEMVER}("\s*)',
        rf"\g<1>{core_version}\2",
        1,
    )
    sync.regex(
        "bindings/go/tests/raw-core11-allowlist.json",
        rf'("coreVersion"\s*:\s*"){SEMVER}("\s*,)',
        rf"\g<1>{core_version}\2",
        1,
    )
    for header_path, source_path in (
        ("include/zlink.h", "core/include/zlink.h"),
        ("include/zlink/common.h", "core/include/zlink/common.h"),
    ):
        sync.regex(
            "bindings/go/tests/raw-core11-allowlist.json",
            rf'("path"\s*:\s*"{re.escape(header_path)}"\s*,\s*\n\s*"sha256"\s*:\s*")[0-9a-f]{{64}}("\s*)',
            rf"\g<1>{file_sha256(source_path)}\2",
            1,
        )
    binding_version = bindings["python"]
    sync.regex(
        "bindings/python/pyproject.toml",
        rf'(?m)^version = "{SEMVER}"$',
        f'version = "{binding_version}"',
        1,
    )
    for relative in ("bindings/python/setup.py", "bindings/python/src/zlink/_native/_native_loader.py"):
        sync.regex(relative, rf"(?<![0-9.]){SEMVER}(?![0-9.])", core_version, 1)
    binding_version = bindings["rust"]
    sync.regex(
        "bindings/rust/Cargo.toml",
        rf'(\[package\]\nname = "zlink"\nversion = "){SEMVER}(")',
        rf"\g<1>{binding_version}\2",
        1,
    )
    sync.regex(
        "bindings/rust/Cargo.lock",
        rf'(\[\[package\]\]\nname = "zlink"\nversion = "){SEMVER}(")',
        rf"\g<1>{binding_version}\2",
        1,
    )
    for relative in (
        "bindings/rust/perf/single/Cargo.lock",
        "bindings/rust/perf/multi/Cargo.lock",
    ):
        sync.regex(
            relative,
            rf'(\[\[package\]\]\nname = "zlink"\nversion = "){SEMVER}(")',
            rf"\g<1>{binding_version}\2",
            1,
        )
    sync.regex(
        "bindings/java/tests/run_tests.sh",
        rf"Core {SEMVER} install prefix",
        f"Core {core_version} install prefix",
        1,
    )

    binding_version = bindings["dotnet"]
    sync.regex(
        "scripts/local-package/dotnet/fixtures/public-consumer/PublicConsumer.csproj",
        rf'(<PackageReference Include="Zlink" Version="){SEMVER}(" />)',
        rf"\g<1>{binding_version}\2",
        1,
    )
    binding_version = bindings["node"]
    sync.regex(
        "scripts/local-package/node/fixtures/public-consumer/package.json",
        rf'("@zlink-systems/zlink"\s*:\s*"){SEMVER}(")',
        rf"\g<1>{binding_version}\2",
        1,
    )

    binding_version = bindings["cpp"]
    sync.regex(
        "framework/languages/cpp/CMakeLists.txt",
        rf'(set\(ZLINK_FRAMEWORK_CPP_ZLINK_CPP_VERSION "){SEMVER}(" CACHE STRING)',
        rf"\g<1>{binding_version}\2",
        1,
    )
    sync.regex(
        "framework/languages/cpp/packaging/conan/conanfile.py",
        rf'("zlink-cpp/){SEMVER}(")',
        rf"\g<1>{binding_version}\2",
        1,
    )
    sync.regex(
        "vcpkg/ports/zlink-framework/portfile.cmake",
        rf"(-DZLINK_FRAMEWORK_CPP_ZLINK_CPP_VERSION=){SEMVER}",
        rf"\g<1>{binding_version}",
        1,
    )
    sync.regex(
        "framework/languages/cpp/CMakeLists.txt",
        rf'(set\(ZLINK_FRAMEWORK_CPP_ZLINK_CORE_VERSION "){SEMVER}(" CACHE STRING)',
        rf"\g<1>{core_version}\2",
        1,
    )
    sync.regex(
        "vcpkg/ports/zlink-framework/portfile.cmake",
        rf"(-DZLINK_FRAMEWORK_CPP_ZLINK_CORE_VERSION=){SEMVER}",
        rf"\g<1>{core_version}",
        1,
    )
    binding_version = bindings["dotnet"]
    for relative in (
        "framework/languages/dotnet/contract/packages/Zlink.Framework.package.txt",
        "framework/languages/dotnet/contract/packages/Zlink.Framework.AspNetCore.package.txt",
        # PACKAGE_TARGET_FRAMEWORK가 net10.0이면 verify_packaged_contract.sh가 이 폴더와 비교한다.
        "framework/languages/dotnet/contract/packages/net10.0/Zlink.Framework.package.txt",
        "framework/languages/dotnet/contract/packages/net10.0/Zlink.Framework.AspNetCore.package.txt",
    ):
        sync.regex(
            relative,
            rf"(id=Zlink version=){SEMVER}",
            rf"\g<1>{binding_version}",
            1,
        )
    # 샘플은 binding 버전을 스스로 정하지 않는다. Zlink.Framework의 nuspec이 정하고
    # 전이 의존으로 들어온다(#374). 그래서 여기서 맞출 필드가 없다.
    binding_version = bindings["java"]
    sync.regex(
        "framework/languages/java/gradle/libs.versions.toml",
        rf'(?m)^zlinkBindings = "{SEMVER}"$',
        f'zlinkBindings = "{binding_version}"',
        1,
    )
    sync.regex(
        "framework/languages/java/samples/gradle/zlink-sample-dependencies.settings.gradle.kts",
        rf'(val bindingsVersion = providers\.gradleProperty\("zlink\.bindingsVersion"\)\s*\.orElse\("){SEMVER}("\))',
        rf"\g<1>{binding_version}\2",
        1,
    )
    binding_version = bindings["node"]
    for relative, expected in (
        ("framework/languages/node/package.json", 1),
        ("framework/languages/node/packages/framework/package.json", 1),
        ("framework/languages/node/packages/framework-locations-redis/package.json", 1),
    ):
        sync.transform(
            relative,
            lambda source, expected=expected: update_framework_node_dependency(
                source, binding_version, expected
            ),
        )
    sync.transform(
        "framework/languages/node/package-lock.json",
        lambda source: update_framework_node_lock(source, binding_version),
    )
    sync.regex(
        "framework/languages/node/test/contract/fixtures/node-public-contract.json",
        rf'("bindingVersion"\s*:\s*"){SEMVER}(")',
        rf"\g<1>{binding_version}\2",
        1,
    )
    framework_sync = Synchronizer(write)
    synchronize_framework(framework_sync, frameworks, local_packages)
    # Before the templates, which take the version from their TEMPLATE_VERSIONS.
    synchronize_location_server(framework_sync, location_server_version())
    templates, template_changed = synchronize_template_versions(write, local_packages)
    node_lock = "framework/languages/node/package-lock.json"
    node_lock_path = REPO_ROOT / node_lock
    packages = json.loads(node_lock_path.read_text(encoding="utf-8"))["packages"]
    archives = [
        node_lock_path.parent / entry["resolved"][5:]
        for entry in packages.values() if entry.get("resolved", "").startswith("file:")
    ]
    materialized = all(archive.is_file() for archive in archives)
    if write and not materialized:
        print(
            f"{node_lock}: deferred npm regeneration until local tarballs exist; "
            "run --write --local-packages after creating them",
            file=sys.stderr,
        )
    synchronize_node_lock(framework_sync, node_lock, regenerate=materialized)
    check_node_lock("bindings/node/package-lock.json")
    check_framework_release_node_locks(check_node_locks)
    return (
        core_version,
        bindings,
        frameworks,
        templates,
        sync.changed,
        framework_sync.changed,
        template_changed,
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true", help="rewrite managed values")
    mode.add_argument("--check", action="store_true", help="fail if managed values differ")
    parser.add_argument(
        "--local-packages", action="store_true",
        help="defer registry consumer locks while building unpublished local packages",
    )
    parser.add_argument(
        "--check-node-locks", action="store_true",
        help="check published Framework Node consumer locks against package.json",
    )
    args = parser.parse_args()
    if args.local_packages and not args.write:
        parser.error("--local-packages requires --write")
    try:
        (
            core_version,
            bindings,
            frameworks,
            templates,
            changed,
            framework_changed,
            template_changed,
        ) = synchronize(args.write, args.local_packages, args.check_node_locks)
    except (OSError, SyncError) as error:
        print(f"version sync failed: {error}", file=sys.stderr)
        return 1
    if args.check and (changed or framework_changed or template_changed):
        if changed:
            print(
                "Core/binding versions must be synchronized "
                f"(Core={core_version}, bindings={bindings}):",
                file=sys.stderr,
            )
            for path in changed:
                print(f"  {path.relative_to(REPO_ROOT)}", file=sys.stderr)
        if framework_changed:
            print(
                "Framework versions must be synchronized "
                f"(Framework={frameworks}, Location server={location_server_version()}):",
                file=sys.stderr,
            )
            for path in framework_changed:
                print(f"  {path.relative_to(REPO_ROOT)}", file=sys.stderr)
        if template_changed:
            print(
                f"Template versions must be synchronized (templates={templates}):",
                file=sys.stderr,
            )
            for path in template_changed:
                print(f"  {path.relative_to(REPO_ROOT)}", file=sys.stderr)
        return 1
    action = "synchronized" if args.write else "verified"
    print(
        f"Core {core_version}; binding packages {bindings} {action} "
        f"({len(changed)} changed file(s))"
    )
    print(
        f"Framework packages {frameworks} {action} "
        f"({len(framework_changed)} changed file(s))"
    )
    print(
        f"Template versions {templates} {action} "
        f"({len(template_changed)} changed file(s))"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
