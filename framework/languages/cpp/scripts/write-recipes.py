#!/usr/bin/env python3
"""Write the vcpkg ports and Conan recipes that install the prebuilt Framework archives.

Usage: write-recipes.py <archive-dir> <output-dir> [<release-tag>]

<archive-dir> holds zlink-framework-cpp-<version>-<platform>.tar.gz for every platform of
packaging/prebuilt-platforms.json, as package-prebuilt.sh makes them. <version> is the one in
VERSION; archives of another version are refused. <release-tag> is the tag of the GitHub Release
that gets the archives, framework-cpp/v<version> if it is left out. <output-dir> receives

  vcpkg/<package>/   an overlay port each
  conan/<package>/   a recipe each
  conanfile.txt      what an application of the quickstart's shape requires

Hashes and the packages an application has to provide come from the archives, so nothing in the
repository but VERSION has to follow a release. The archives cannot be rebuilt to the same
bytes, which is why the release writes the recipes and no commit holds them.
"""

import hashlib
import json
import posixpath
import re
import sys
import tarfile
from pathlib import Path

CPP_DIR = Path(__file__).resolve().parents[1]
TEMPLATES = CPP_DIR / "packaging" / "recipes"
# The tags whose Release framework-release.yml puts the archives on, without their version.
RELEASE_TAGS = ("framework-cpp/v", "framework/v")

# Paths inside the archive, as regular expressions both CMake and Python read.
CONNECTOR_FILES = (
    "include/zlink/(stream_|json|detail/json_profile/|framework/codecs/json_stream_)"
    "|include/zlink/detail/(messagepack_profile|protobuf_message)[.]hpp$"
    "|lib/cmake/zlink_stream_connector_cpp/"
    "|(lib|bin)/(lib)?zlink_stream_connector[.]"
)
# Core loads OpenSSL from beside itself on macOS and Windows.
FRAMEWORK_FILES = (
    "include/zlink|lib/cmake/zlink|(lib|bin)/(lib)?zlink"
    "|lib/lib(ssl|crypto)[.]3[.]dylib|bin/lib(ssl|crypto)-3-x64[.]dll"
)
# vcpkg installs every port into one tree: a file has one owner there.
OPENSSL_PORT_FILES = "bin/lib(ssl|crypto)"

# "own_licenses" are folders of the archive's share/licenses; the other folders there hold the
# licenses of what the libraries contain, and every package takes them all along.
PACKAGES = {
    "zlink-stream-connector": {
        "description": "ZLink C++ stream connector for clients outside the mesh",
        "license": "Apache-2.0",
        "own_licenses": ["zlink_stream_connector_cpp"],
        "files": CONNECTOR_FILES,
        "other_ports": OPENSSL_PORT_FILES,
        "ports": [],
    },
    "zlink-framework": {
        "description": "ZLink C++ server framework with Core, the C++ binding and the HTTP client",
        "license": "Elastic-2.0 AND MPL-2.0 AND Apache-2.0",
        "own_licenses": ["zlink-framework", "zlink", "zlink-http-client"],
        "files": FRAMEWORK_FILES,
        "other_ports": f"{CONNECTOR_FILES}|{OPENSSL_PORT_FILES}",
        "ports": ["zlink-stream-connector"],
    },
}

# find_package() name in the archive's configs -> (vcpkg port, Conan package).
PUBLIC_DEPENDENCIES = {
    "OpenSSL": ("openssl", "openssl"),
    "nlohmann_json": ("nlohmann-json", "nlohmann_json"),
    "opentelemetry-cpp": ("opentelemetry-cpp", "opentelemetry-cpp"),
    "protobuf": ("protobuf", "protobuf"),
    "Protobuf": ("protobuf", "protobuf"),
}
OWN_OR_SYSTEM = re.compile(r"zlink|Threads$")
FIND_PACKAGE = re.compile(r"^\s*find_(?:dependency|package)\s*\(\s*([\w+-]+)", re.MULTILINE)
LIBRARY = re.compile(r'\$\{_IMPORT_PREFIX\}/((?:lib|bin)/[^"]+)"')
INCLUDE = re.compile(r'^\s*#\s*include\s*(?:<(zlink[^>]*)>|"([^"]+)")', re.MULTILINE)
CONAN_VERSION = re.compile(r"cmake/full_deploy/host/([^/]+)/([^/]+)/")


def fail(message):
    print(f"write-recipes: {message}", file=sys.stderr)
    sys.exit(1)


def read_archive(path, root):
    """The paths in the archive below its one directory, and the text of our CMake files and headers."""
    roots, names, texts = set(), set(), {}
    with tarfile.open(path) as archive:
        for member in archive:
            top, _, name = member.name.partition("/")
            roots.add(top)
            if member.isdir() or not name:
                continue
            names.add(name)
            if member.isfile() and re.match(r"include/zlink|lib/cmake/zlink", name):
                texts[name] = archive.extractfile(member).read().decode("utf-8", "replace")
    # The vcpkg port looks for the files below this folder.
    if roots != {root}:
        fail(f"{path.name} has to hold the one folder {root}, found {', '.join(sorted(roots)) or 'nothing'}")
    return names, texts


def package_dependencies(platform, name, files, texts):
    """Checks that the package is complete and returns the find_package() names it needs."""
    needed = set()
    if not any(file.startswith("lib/cmake/") for file in files):
        fail(f"{platform}: {name} has no CMake config")
    for file in sorted(files & texts.keys()):
        text = texts[file]
        if file.startswith("lib/cmake/"):
            # Find*.cmake serves the static build only; the configs say what is needed.
            if file.endswith("Config.cmake"):
                needed.update(FIND_PACKAGE.findall(text))
            for library in LIBRARY.findall(text):
                if library not in files:
                    fail(f"{platform}: {file} names {library}, which is not in {name}")
            continue
        for absolute, relative in INCLUDE.findall(text):
            header = f"include/{absolute}" if absolute else posixpath.normpath(
                posixpath.join(posixpath.dirname(file), relative))
            if header in texts and header not in files:
                fail(f"{platform}: {file} includes {header}, which is not in {name}")
    return needed


def third_party(needed):
    names = {name for name in needed if not OWN_OR_SYSTEM.match(name)}
    unknown = sorted(names - PUBLIC_DEPENDENCIES.keys())
    if unknown:
        fail(f"the archive needs {', '.join(unknown)}; add it to PUBLIC_DEPENDENCIES")
    return sorted({PUBLIC_DEPENDENCIES[name] for name in names})


def render(template, values):
    text = (TEMPLATES / template).read_text(encoding="utf-8")
    return re.sub(r"@([A-Z][A-Z0-9_]*)@", lambda match: values[match.group(1)], text)


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")


def main():
    if len(sys.argv) not in (3, 4):
        fail("usage: write-recipes.py <archive-dir> <output-dir> [<release-tag>]")
    archives, output = Path(sys.argv[1]), Path(sys.argv[2])
    manifest = json.loads((CPP_DIR / "packaging" / "prebuilt-platforms.json").read_text(encoding="utf-8"))
    platforms = [entry["platform"] for entry in manifest["include"]]
    version = re.search(r"^ZLINK_FRAMEWORK_VERSION=(\S+)$",
                        (CPP_DIR / "VERSION").read_text(encoding="utf-8"), re.MULTILINE).group(1)

    tags = [prefix + version for prefix in RELEASE_TAGS]
    tag = sys.argv[3] if len(sys.argv) == 4 else tags[0]
    if tag not in tags:
        fail(f"'{tag}' is no release tag of version {version}, expected {' or '.join(tags)}")

    values, needs, conan_versions = {"VERSION": version, "RELEASE_TAG": tag}, {}, {}
    for platform in platforms:
        root = f"zlink-framework-cpp-{version}-{platform}"
        archive = archives / f"{root}.tar.gz"
        found = sorted(path.name for path in archives.glob(f"zlink-framework-cpp-*-{platform}.tar.gz"))
        if found != [archive.name]:
            fail(f"expected {archive.name} alone for {platform} in {archives}, found {', '.join(found) or 'nothing'}")
        content = archive.read_bytes()
        key = platform.upper().replace("-", "_")
        values[f"SHA512_{key}"] = hashlib.sha512(content).hexdigest()
        values[f"SHA256_{key}"] = hashlib.sha256(content).hexdigest()
        names, texts = read_archive(archive, root)
        for name in names:
            deployed = CONAN_VERSION.match(name)
            if deployed:
                conan_versions.setdefault(deployed.group(1), set()).add(deployed.group(2))
        for name, package in PACKAGES.items():
            for folder in package["own_licenses"]:
                if f"share/licenses/{folder}/LICENSE" not in names:
                    fail(f"{platform}: the archive has no share/licenses/{folder}/LICENSE")
            files = {file for file in names if re.match(package["files"], file)}
            needs.setdefault(name, []).append(
                third_party(package_dependencies(platform, name, files, texts)))

    for name, package in PACKAGES.items():
        if any(need != needs[name][0] for need in needs[name]):
            fail(f"{name} needs different packages on different platforms: {needs[name]}")
        requires = []
        for _, conan_name in needs[name][0]:
            found = conan_versions.get(conan_name, set())
            if len(found) != 1:
                fail(f"the archives hold {len(found)} versions of {conan_name}: {sorted(found)}")
            requires.append(f"{conan_name}/{min(found)}")
        package_values = {
            **values,
            "NAME": name,
            "DESCRIPTION": package["description"],
            "LICENSE": package["license"],
            "OWN_LICENSES": " ".join(package["own_licenses"]),
            "FILES": package["files"],
            "OTHER_PORTS": package["other_ports"],
            "CONAN_REQUIRES": " ".join(requires),
        }
        port, recipe = output / "vcpkg" / name, output / "conan" / name
        write(port / "portfile.cmake", render("portfile.cmake.in", package_values))
        write(port / "vcpkg.json", json.dumps({
            "name": name,
            "version": version,
            "description": package["description"],
            "homepage": "https://github.com/zlinksystems/zlink",
            "license": package["license"],
            "supports": "(linux & (x64 | arm64)) | (osx & arm64) | (windows & x64 & !uwp & !mingw & !staticcrt)",
            "dependencies": package["ports"] + [port_name for port_name, _ in needs[name][0]],
        }, indent=2) + "\n")
        write(recipe / "conanfile.py", render("conanfile.py.in", package_values))
        print(f"{name} {version}: {', '.join(requires)}")
    write(output / "conanfile.txt",
          f"[requires]\nzlink-framework/{version}\n\n[generators]\nCMakeDeps\nCMakeToolchain\n")


if __name__ == "__main__":
    main()
