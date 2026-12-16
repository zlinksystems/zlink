# SPDX-License-Identifier: MPL-2.0
"""Atomic publication for the two supported x86-64 platforms."""

import time

from .ffi import _native_extension

if _native_extension is not None:
    AtomicWord = _native_extension.AtomicWord
else:

    class AtomicWord:
        """Each value has one successor, chosen by CPython dict.setdefault.

        The cached pointer is only a hint. Even if a slower thread moves it
        back, following the links always reaches the latest published value.
        Fresh nodes distinguish repeated values without a generation counter.
        """

        __slots__ = ("_word",)

        def __new__(cls, *args, **kwargs):
            instance = super().__new__(cls)
            instance._word = (0, {})
            return instance

        def _current(self):
            node = self._word
            while (successor := node[1].get(0)) is not None:
                node = successor
            return node

        def load(self):
            return self._current()[0]

        def cas(self, old, new):
            while True:
                value, link = self._current()
                if value != old:
                    return False
                if old == new:
                    return True
                candidate = (new, {})
                self._word = winner = link.setdefault(0, candidate)
                if winner is candidate:
                    return True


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


def yield_during_close(delay=0):
    time.sleep(delay)
