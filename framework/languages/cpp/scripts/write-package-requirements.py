#!/usr/bin/env python3
"""Write the header with which a prebuilt Framework archive refuses an unsuitable toolchain.

Usage: write-package-requirements.py <platform> <prefix>

The shared libraries of an archive need a C++ runtime and a C library that match the ones of the
application. This reads what they need from the libraries themselves. The header is the only place
that compares it with the application's toolchain. The compiler does it, because a multi-config
generator chooses the configuration after CMake has run. zlink/json.hpp includes the header, and
every main header includes zlink/json.hpp. An installation built from source has no such header.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

# The connector is in every package, alone or with the server Framework, and so is its folder.
HEADER = "include/zlink/stream_connector/detail/package_requirements.hpp"

# https://gcc.gnu.org/onlinedocs/libstdc++/manual/abi.html: the GCC release that added GLIBCXX_3.4.x
GLIBCXX_GCC = {29: 11, 30: 12, 31: 13, 32: 13, 33: 14, 34: 15}


def inspect(tool: list[str], libraries: list[Path], pattern: str) -> set[str]:
    if not libraries:
        raise SystemExit("the archive has no shared library")
    found: set[str] = set()
    for library in libraries:
        output = subprocess.run([*tool, str(library)], check=True, capture_output=True,
                                encoding="utf-8", errors="replace", env={**os.environ, "LC_ALL": "C"}).stdout
        needs = re.findall(pattern, output, re.MULTILINE)
        if not needs:
            raise SystemExit(f"{tool[0]} shows no requirement of {library.name}")
        found.update(needs)
    return found


def newest(versions: set[str], name: str) -> tuple[int, ...]:
    if not versions:
        raise SystemExit(f"the libraries name no {name} version")
    return max(tuple(int(part) for part in version.split(".")) for version in versions)


def refuse(condition: str, message: str) -> str:
    return f'#if {condition}\n#error "The prebuilt ZLink libraries {message}"\n#endif\n'


def tell(condition: str, message: str) -> str:
    """For an application that can work: the compiler shows the message and goes on."""
    return f'#if {condition}\n#pragma message("The prebuilt ZLink libraries {message}")\n#endif\n'


def linux(prefix: Path) -> str:
    libraries = [path for path in (prefix / "lib").glob("*.so*") if not path.is_symlink()]
    needs = inspect(["readelf", "-W", "-V"], libraries, r"Name: ((?:GLIBC|GLIBCXX)_[\d.]+)\s")
    glibc = newest({need[6:] for need in needs if need.startswith("GLIBC_")}, "glibc")
    glibcxx = newest({need[8:] for need in needs if need.startswith("GLIBCXX_")}, "libstdc++")
    if glibcxx[:2] != (3, 4) or glibcxx[2] not in GLIBCXX_GCC:
        raise SystemExit(f"add the GCC release of GLIBCXX_{'.'.join(map(str, glibcxx))} to {__file__}")
    gcc = GLIBCXX_GCC[glibcxx[2]]
    symbols = f"GLIBCXX_{'.'.join(map(str, glibcxx))}"
    # An older GCC of a new distribution links the new libstdc++.so of that distribution, and the
    # application works. The compiler cannot see which one it will be, so this only tells.
    return "#include <cstddef>\n\n" + refuse(
        f"!defined(__GLIBC__) || __GLIBC__ * 1000 + __GLIBC_MINOR__ < {glibc[0] * 1000 + glibc[1]}",
        f"need glibc {glibc[0]}.{glibc[1]} or later. "
        "Use a newer Linux distribution, or build ZLink from source.") + refuse(
        "!defined(_GLIBCXX_RELEASE)",
        f"need the libstdc++ of GCC {gcc} or later, and this application uses another C++ library. "
        "Clang uses libstdc++ without -stdlib=libc++.") + tell(
        f"defined(_GLIBCXX_RELEASE) && _GLIBCXX_RELEASE < {gcc}",
        f"need the libstdc++.so of GCC {gcc} or later. "
        f"If the link reports {symbols}, use GCC {gcc} or later.")


def macos(prefix: Path) -> str:
    libraries = [path for path in (prefix / "lib").glob("*.dylib") if not path.is_symlink()]
    target = newest(inspect(["otool", "-l"], libraries, r"^\s*minos ([\d.]+)"), "macOS")
    version = ".".join(map(str, target))
    major, minor, patch = (*target, 0, 0)[:3]
    # An application for an older version can still link, and work on a new enough macOS, so this
    # only tells.
    return tell(
        f"__ENVIRONMENT_MAC_OS_X_VERSION_MIN_REQUIRED__ < {major * 10000 + minor * 100 + patch}",
        f"need macOS {version} or later, and this application is built for an older version. "
        f"It can run only on macOS {version} or later. Set CMAKE_OSX_DEPLOYMENT_TARGET to {version}, "
        "or build ZLink from source.")


def windows(prefix: Path) -> str:
    libraries = list((prefix / "bin").glob("zlink*.dll"))
    runtimes = {name.lower() for name in inspect(
        ["dumpbin", "/NOLOGO", "/DEPENDENTS"], libraries, r"^\s+((?i:msvcp|vcruntime)\S+\.dll)\s*$")}
    if "msvcp140.dll" not in runtimes or any(name.endswith("d.dll") for name in runtimes):
        raise SystemExit(f"the DLLs must use the MSVC runtime of /MD, found: {sorted(runtimes)}")
    advice = ("Build the application as Release or RelWithDebInfo, or set "
              "CMAKE_MSVC_RUNTIME_LIBRARY to MultiThreadedDLL (/MD).")
    # The iterator debug level changes the layout of std::string and the containers. The linker compares
    # it only between objects and static libraries, not with a DLL. <string> sets the default level.
    # An application with the static Release runtime builds and can work, so that check only tells.
    return "#include <string>\n\n" + refuse(
        "defined(_MSC_VER) && defined(_DEBUG)",
        "use the MSVC Release runtime (/MD), and this application uses the MSVC Debug runtime "
        f"(/MDd or /MTd). {advice}") + refuse(
        "defined(_MSC_VER) && !defined(_DEBUG) && defined(_ITERATOR_DEBUG_LEVEL) && _ITERATOR_DEBUG_LEVEL != 0",
        "use _ITERATOR_DEBUG_LEVEL 0, and this application sets another level. "
        "Remove its _ITERATOR_DEBUG_LEVEL and _SECURE_SCL definitions.") + tell(
        "defined(_MSC_VER) && !defined(_DEBUG) && !defined(_DLL)",
        "use the MSVC runtime DLL (/MD), and this application uses the static MSVC runtime (/MT). "
        "Set CMAKE_MSVC_RUNTIME_LIBRARY to MultiThreadedDLL (/MD).")


def main() -> int:
    if len(sys.argv) != 3:
        print(__doc__, file=sys.stderr)
        return 2
    platform, prefix = sys.argv[1], Path(sys.argv[2])
    system = platform.partition("-")[0]
    checks = {"linux": linux, "macos": macos, "windows": windows}[system](prefix)
    # json.hpp includes the header, so both have the same license.
    license_line = (prefix / "include/zlink/json.hpp").read_text(encoding="utf-8").partition("\n")[0]
    if "SPDX-License-Identifier" not in license_line:
        raise SystemExit("json.hpp does not start with its license")
    header = prefix / HEADER
    header.parent.mkdir(parents=True, exist_ok=True)
    header.write_text(
        f"{license_line}\n"
        f"// What the libraries of the {platform} archive need. "
        "Written by write-package-requirements.py.\n"
        f"#pragma once\n\n{checks}", encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
