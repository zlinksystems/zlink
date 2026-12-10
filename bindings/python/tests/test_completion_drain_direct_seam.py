# SPDX-License-Identifier: MPL-2.0

"""Native completion drain: errno of a failed recv and the direct-call decision (#5748)."""

import contextlib
import ctypes
import errno

import pytest
import zlink
from zlink._native.ffi import ZLINK_COMPLETION_REQUEST, ZlinkCompletion
from zlink._runtime.messaging import routed_async
from zlink._runtime.messaging.routed_async import lib
from zlink.contracts.errors.errors import RecvError

pytestmark = pytest.mark.skipif(
    routed_async._native_extension is None, reason="native extension required"
)


class _NullSocket:
    """A socket whose handle is NULL: Core rejects the recv with EFAULT."""

    _handle = None


@contextlib.contextmanager
def _owner_with_null_socket():
    with zlink.create_context() as context, zlink.create_dealer_socket(context) as dealer:
        dealer.request()
        owner = dealer._completion_owner
        saved = owner._socket
        owner._socket = _NullSocket()
        try:
            yield owner
        finally:
            owner._socket = saved


@contextlib.contextmanager
def _patched(name, replacement):
    native = lib()
    original = getattr(native, name)
    setattr(native, name, replacement)
    try:
        yield original
    finally:
        setattr(native, name, original)


def _drain_error(owner):
    with pytest.raises(RecvError) as raised:
        owner.drain()
    return raised.value._internal_errno


@pytest.mark.parametrize("stale", [0, 12345])
def test_direct_recv_failure_carries_the_core_errno_not_the_ctypes_one(stale):
    with _owner_with_null_socket() as owner:
        ctypes.set_errno(stale)
        assert _drain_error(owner) == errno.EFAULT


def test_ctypes_path_recv_failure_carries_the_same_errno():
    native = lib()
    original = native.zlink_completion_recv

    def seam(*args):
        return original(*args)

    with _owner_with_null_socket() as owner, _patched("zlink_completion_recv", seam):
        ctypes.set_errno(12345)
        assert _drain_error(owner) == errno.EFAULT


def test_ctypes_wrapped_python_callable_takes_the_ctypes_path():
    native = lib()
    original = native.zlink_completion_recv
    calls = []

    def seam(handle, pointer, flags):
        calls.append(handle)
        return original(handle, pointer, flags)

    prototype = ctypes.CFUNCTYPE(original.restype, *original.argtypes)
    wrapped = prototype(seam)
    with zlink.create_context() as context, zlink.create_dealer_socket(context) as dealer:
        dealer.request()
        owner = dealer._completion_owner
        with _patched("zlink_completion_recv", wrapped):
            owner.drain()
        assert calls, "a CFUNCTYPE-wrapped patch must be called by the drain"
        calls.clear()
        owner.drain()
        assert not calls


def test_drain_closes_record_if_capture_lookup_fails():
    class BrokenCapture(routed_async._RequestEntry):
        @property
        def capture(self):
            raise RuntimeError("capture lookup failed")

    closed = []

    def receive(_handle, pointer, _flags):
        record = ctypes.cast(pointer, ctypes.POINTER(ZlinkCompletion)).contents
        record.kind = ZLINK_COMPLETION_REQUEST
        record.user_context = entry.context
        record.completion_id = 71
        return int(zlink.RecvResult.OK)

    def close(pointer):
        record = ctypes.cast(pointer, ctypes.POINTER(ZlinkCompletion)).contents
        closed.append(record.completion_id)

    entry = BrokenCapture(None, 1000)
    with _owner_with_null_socket() as owner:
        owner._register(entry)
        try:
            with (
                _patched("zlink_completion_recv", receive),
                _patched("zlink_completion_close", close),
                pytest.raises(RuntimeError, match="capture lookup failed"),
            ):
                owner.drain()
            assert closed == [71]
        finally:
            owner._unregister(entry)


def test_live_drains_reuse_the_bound_symbols_after_a_receive_patch(monkeypatch):
    casts = []
    original_cast = ctypes.cast

    def cast(*args):
        casts.append(args[0])
        return original_cast(*args)

    with _owner_with_null_socket() as owner:
        native = lib()
        receive = native.zlink_completion_recv
        calls = []

        def seam(*args):
            calls.append(args[0])
            return receive(*args)

        monkeypatch.setattr(ctypes, "cast", cast)
        assert _drain_error(owner) == errno.EFAULT
        with _patched("zlink_completion_recv", seam):
            assert _drain_error(owner) == errno.EFAULT
        assert calls == [None]
        assert _drain_error(owner) == errno.EFAULT
        assert casts == []
