# SPDX-License-Identifier: MPL-2.0

"""Verify _zlink_native and ctypes bind the same Core library instance."""

import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import zlink

from zlink._native import _native_loader, ffi


def test_bind_loaded_rejects_mismatched_core_library():
    fake_extension = SimpleNamespace(
        core_library_path=lambda: None,
        core_errno_address=lambda: 0x1000,
        bind_completion_io=lambda _ctypes, _recv, _close: (object(), object()),
    )
    fake_loaded = SimpleNamespace(
        zlink_errno=object(),
        zlink_completion_recv=object(),
        zlink_completion_close=object(),
    )
    wrapper = object.__new__(ffi._Lib)
    with (
        patch.object(ffi, "_native_extension", fake_extension),
        patch.object(ffi._Lib, "_bind", lambda self: None),
        patch.object(ffi.ctypes, "cast", return_value=SimpleNamespace(value=0x2000)),
    ):
        with pytest.raises(OSError, match="does not match"):
            wrapper._bind_loaded(fake_loaded)
    assert not hasattr(fake_loaded, "_direct_completion_io")


def test_bind_loaded_records_matching_direct_completion_io():
    marker = (object(), object())
    fake_extension = SimpleNamespace(
        core_library_path=lambda: None,
        core_errno_address=lambda: 0x1000,
        bind_completion_io=lambda _ctypes, _recv, _close: marker,
    )
    fake_loaded = SimpleNamespace(
        zlink_errno=object(),
        zlink_completion_recv=marker[0],
        zlink_completion_close=marker[1],
    )
    wrapper = object.__new__(ffi._Lib)
    with (
        patch.object(ffi, "_native_extension", fake_extension),
        patch.object(ffi._Lib, "_bind", lambda self: None),
        patch.object(ffi.ctypes, "cast", return_value=SimpleNamespace(value=0x1000)),
    ):
        wrapper._bind_loaded(fake_loaded)
    assert fake_loaded._direct_completion_io is marker


def test_load_native_library_prefers_extension_core_path(tmp_path, monkeypatch):
    preferred = tmp_path / "preferred.so"
    bundled = tmp_path / "bundled.so"
    explicit = tmp_path / "explicit.so"
    for path in (preferred, bundled, explicit):
        path.write_bytes(b"")

    loaded_paths = []

    def fake_cdll(path, use_errno=True):
        assert use_errno is True
        loaded_paths.append(Path(path).resolve())
        return SimpleNamespace(path=path)

    monkeypatch.delenv("ZLINK_LIBRARY_PATH", raising=False)
    with (
        patch.object(_native_loader, "_find_bundled_library", return_value=str(bundled)),
        patch.object(_native_loader, "_find_prefix_library", return_value=None),
        patch.object(_native_loader.ctypes, "CDLL", side_effect=fake_cdll),
        patch.object(_native_loader, "_register_windows_dll_directories", lambda: None),
    ):
        _native_loader.load_native_library(preferred_path=str(preferred))
    assert loaded_paths == [preferred.resolve()]

    loaded_paths.clear()
    monkeypatch.setenv("ZLINK_LIBRARY_PATH", str(explicit))
    with (
        patch.object(_native_loader, "_find_bundled_library", return_value=str(bundled)),
        patch.object(_native_loader, "_find_prefix_library", return_value=None),
        patch.object(_native_loader.ctypes, "CDLL", side_effect=fake_cdll),
    ):
        _native_loader.load_native_library(preferred_path=str(preferred))
    assert loaded_paths == [explicit.resolve()]


def test_same_core_library_allows_repeated_context_lifecycle():
    if ffi._native_extension is None:
        pytest.skip("requires the native extension")
    core_path = ffi._native_extension.core_library_path()
    if not core_path or not Path(core_path).is_file():
        pytest.skip("requires a resolvable Core library path")

    script = (
        "import zlink\n"
        "from zlink._native.ffi import lib\n"
        "native = lib()\n"
        "assert getattr(native, '_direct_completion_io', None) is not None\n"
        "for _ in range(2):\n"
        "    with zlink.create_context() as ctx:\n"
        "        assert ctx is not None\n"
    )
    env = dict(
        os.environ,
        ZLINK_LIBRARY_PATH=core_path,
        PYTHONPATH=str(Path(zlink.__file__).parents[1]),
    )
    subprocess.run([sys.executable, "-c", script], env=env, check=True, timeout=15)
