# SPDX-License-Identifier: MPL-2.0
"""Atomic publication for the two supported x86-64 platforms."""

import ctypes
import sys
import time

from .ffi import _native_extension

if _native_extension is not None:
    AtomicWord = _native_extension.AtomicWord
else:
    # Extension-free installations use the platform's 64-bit CAS.
    _u64 = ctypes.c_uint64
    if sys.platform == "win32":
        _compare = ctypes.windll.kernel32.InterlockedCompareExchange64
        _compare.argtypes = [ctypes.POINTER(_u64), _u64, _u64]
        _compare.restype = _u64

        def _load(word):
            return _compare(word, 0, 0)

        def _cas(word, old, new):
            return _compare(word, new, old) == old

    else:
        _atomic = ctypes.CDLL("libatomic.so.1")
        _compare = _atomic.__atomic_compare_exchange_8
        _compare.argtypes = [
            ctypes.POINTER(_u64),
            ctypes.POINTER(_u64),
            _u64,
            ctypes.c_bool,
            ctypes.c_int,
            ctypes.c_int,
        ]
        _compare.restype = ctypes.c_bool
        _read = _atomic.__atomic_load_8
        _read.argtypes = [ctypes.POINTER(_u64), ctypes.c_int]
        _read.restype = _u64

        def _load(word):
            return _read(word, 5)  # __ATOMIC_SEQ_CST

        def _cas(word, old, new):
            return _compare(word, _u64(old), new, False, 5, 5)

    class AtomicWord:
        __slots__ = ("_word",)

        def __new__(cls, *args, **kwargs):
            instance = super().__new__(cls)
            instance._word = _u64()
            return instance

        def load(self):
            return _load(self._word)

        def cas(self, old, new):
            return _cas(self._word, old, new)


class Snapshot:
    """CAS a fresh immutable snapshot. Readers keep their own strong reference.

    The map pins candidates before publication. A reader racing retirement
    retries if the previous key has already gone. Each update uses a new
    object, and the caller keeps the expected object alive through CAS.
    """

    def __init__(self, initial):
        self._key = AtomicWord()
        self._live = {id(initial): initial}
        self._key.cas(0, id(initial))

    def read(self):
        while True:
            key = self._key.load()
            current = self._live.get(key)
            # An address can be recycled between load and lookup. Confirm
            # publication with the strong reference already held.
            if current is not None and self._key.cas(key, key):
                return current

    def replace(self, old, new):
        self._live[id(new)] = new
        changed = self._key.cas(id(old), id(new))
        del self._live[id(old if changed else new)]
        return changed


def yield_during_close():
    time.sleep(0)
