# SPDX-License-Identifier: MPL-2.0

import ctypes
import importlib.util
from unittest.mock import patch

from zlink._native import atomic, ffi


def test_atomic_word_without_extension_or_platform_exports():
    spec = importlib.util.spec_from_file_location("zlink._native._fallback", atomic.__file__)
    module = importlib.util.module_from_spec(spec)
    with (
        patch.object(ffi, "_native_extension", None),
        patch.object(ctypes, "CDLL", side_effect=AssertionError("external CAS library")),
        patch.object(ctypes, "windll", None, create=True),
    ):
        spec.loader.exec_module(module)
    word = module.AtomicWord()
    assert word.load() == 0
    assert word.cas(0, 2**64 - 1)
    assert not word.cas(0, 1)
    assert word.load() == 2**64 - 1
    assert word.cas(2**64 - 1, 0)
    first, second = object(), object()
    snapshot = module.Snapshot(first)
    assert snapshot.replace(first, second)
    assert not snapshot.replace(first, object())
    assert snapshot.read() is second
