# SPDX-License-Identifier: MPL-2.0

from __future__ import annotations

import os
import platform
import re
import sys
from pathlib import Path
from setuptools import Extension, setup


PACKAGE_ROOT = Path(__file__).resolve().parent
SUPPORTED_PLATFORM = None


def _supported_platform() -> str:
    machine = platform.machine().lower()
    if sys.platform.startswith("linux") and machine in {"x86_64", "amd64"}:
        return "linux-x86_64"
    if sys.platform == "win32" and machine in {"x86_64", "amd64"}:
        return "windows-x86_64"
    raise RuntimeError(
        "zlink Python Core 1.28.0 supports Linux x86_64 and Windows x86_64"
    )


TARGET_PLATFORM = _supported_platform()
SUPPORTED_PLATFORM = TARGET_PLATFORM


def _core_layout() -> tuple[Path, Path]:
    if os.environ.get("ZLINK_CORE_SOURCE", "release") == "local":
        include_value = os.environ.get("ZLINK_CORE_INCLUDE_DIR")
        library_value = os.environ.get("ZLINK_CORE_LIB_DIR")
        if not include_value or not library_value:
            raise RuntimeError(
                "ZLINK_CORE_SOURCE=local requires ZLINK_CORE_INCLUDE_DIR and "
                "ZLINK_CORE_LIB_DIR; source bindings/tools/local_core_runtime.sh first"
            )
        include_dir = Path(include_value).expanduser().resolve()
        library_dir = Path(library_value).expanduser().resolve()
        if not (include_dir / "zlink.h").is_file():
            raise RuntimeError(f"Core headers are missing from {include_dir}")
        if not any(
            candidate.name.startswith(("libzlink", "zlink"))
            for candidate in library_dir.glob("*")
        ):
            raise RuntimeError(f"Core library is missing from {library_dir}")
        return include_dir, library_dir

    value = os.environ.get("ZLINK_CORE_PREFIX") or os.environ.get(
        "ZLINK_CORE_PACKAGE_PREFIX"
    )
    if not value:
        raise RuntimeError(
            "ZLINK_CORE_PREFIX is required; build against an explicit Core "
            "installation prefix rather than the repository build directory"
        )
    prefix = Path(value).expanduser().resolve()
    include_dir = prefix / "include"
    library_dir = prefix / ("bin" if sys.platform == "win32" else "lib")
    if not (include_dir / "zlink.h").is_file():
        raise RuntimeError(f"Core headers are missing from {include_dir}")
    if not any(
        candidate.name.startswith(("libzlink", "zlink"))
        for candidate in library_dir.glob("*")
    ):
        raise RuntimeError(f"Core library is missing from {library_dir}")
    return include_dir, library_dir


CORE_INCLUDE, CORE_LIBRARY = _core_layout()


def _runtime_library_dirs() -> list[str]:
    # The extension is installed under zlink/_native and packaged libzlink
    # lives under zlink/native/<platform>. Keep runtime lookup package-relative
    # so built wheels do not embed source-tree paths.
    _supported_platform()
    if sys.platform == "win32":
        return []
    return [f"$ORIGIN/../native/{SUPPORTED_PLATFORM}"]


def _compile_args() -> list[str]:
    if sys.platform == "win32":
        return ["/O2"]
    return ["-O3", "-pthread"]


def _native_extension(name: str, source: str) -> Extension:
    return Extension(
        name,
        [source],
        depends=["src/zlink/_native/hotpath.h"],
        include_dirs=[str(CORE_INCLUDE)],
        library_dirs=[str(CORE_LIBRARY)],
        libraries=["zlink"],
        runtime_library_dirs=_runtime_library_dirs(),
        extra_compile_args=_compile_args(),
        extra_link_args=[] if sys.platform == "win32" else ["-pthread"],
    )


def _core_version() -> tuple[int, int, int]:
    header = (CORE_INCLUDE / "zlink.h").read_text(encoding="utf-8")
    values = []
    for name in ("MAJOR", "MINOR", "PATCH"):
        match = re.search(rf"^#define ZLINK_VERSION_{name} (\d+)$", header, re.MULTILINE)
        if match is None:
            raise RuntimeError(f"Core header is missing ZLINK_VERSION_{name}")
        values.append(int(match.group(1)))
    return tuple(values)


def _native_package_data() -> dict[str, list[str]]:
    platform_dir = TARGET_PLATFORM
    payload_dir = PACKAGE_ROOT / "src" / "zlink" / "native" / platform_dir
    major, minor, patch = _core_version()
    abi_major = 0
    version = f"{major}.{minor}.{patch}"
    if sys.platform == "win32":
        package_names = ("zlink.dll",)
        expected_names = set(package_names)
    else:
        package_names = ("libzlink.so", f"libzlink.so.{abi_major}")
        expected_names = {*package_names, f"libzlink.so.{version}"}
    missing = sorted(
        name for name in expected_names if not (payload_dir / name).is_file()
    )
    if missing:
        raise RuntimeError(
            "Core runtime payload is missing from "
            f"{payload_dir}: {', '.join(missing)}"
        )
    payload_names = {
        path.name
        for path in payload_dir.iterdir()
        if path.is_file() or path.is_symlink()
    }
    unexpected = sorted(
        name for name in payload_names if name.startswith("libzlink") and name not in expected_names
    )
    if unexpected:
        raise RuntimeError(
            "Unsupported or stale Core payload remains in "
            f"{payload_dir}: {', '.join(unexpected)}"
        )
    return {
        "zlink": [
            "py.typed",
            *(f"native/{platform_dir}/{name}" for name in package_names),
        ]
    }


setup(
    include_package_data=False,
    package_data=_native_package_data(),
    ext_modules=[
        _native_extension(
            "zlink._native._zlink_native",
            "src/zlink/_native/_zlink_native.c",
        ),
    ]
)
