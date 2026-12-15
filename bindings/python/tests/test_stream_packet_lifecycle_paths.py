# SPDX-License-Identifier: MPL-2.0

"""StreamPacket's receive lifecycle behaves the same on both paths (#25).

With the native extension the runtime installs native _begin_receive,
_finish_receive, _reset_unlocked and close; ctypes-only installs keep the
Python bodies in contracts/messaging/stream_packet.py. Every test here runs
against both: "python" patches the Python bodies (from a fresh copy of the
module) onto the class for the duration of the test.
"""

import errno
import importlib.util
import os
import socket
import struct
import sys
import threading

import pytest
import zlink
from zlink.contracts.messaging import stream_packet as stream_packet_module
from zlink._runtime.sockets import socket_base_impl

LIFECYCLE = ("_reset_unlocked", "_begin_receive", "_finish_receive", "close")


def _python_bodies():
    spec = importlib.util.spec_from_file_location(
        "zlink.contracts.messaging._stream_packet_python_bodies",
        stream_packet_module.__file__,
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return {name: module.StreamPacket.__dict__[name] for name in LIFECYCLE}


@pytest.fixture(params=["native", "python"])
def path(request, monkeypatch):
    installed = {name: zlink.StreamPacket.__dict__[name] for name in LIFECYCLE}
    if request.param == "native":
        if socket_base_impl._native_extension is None:
            pytest.skip("native extension required")
        assert all(type(method).__name__ == "method_descriptor" for method in installed.values())
    else:
        for name, body in _python_bodies().items():
            monkeypatch.setattr(zlink.StreamPacket, name, body)
    return request.param


def _stream_with_peer():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        address = probe.getsockname()
    context = zlink.create_context()
    stream = zlink.create_stream_socket(context)
    stream.stream_options.recv_mode = zlink.StreamRecvMode.PACKET
    stream.options.receive_timeout_ms = 1000
    stream.bind(f"tcp://{address[0]}:{address[1]}")
    peer = socket.socket()
    peer.connect(address)
    return context, stream, peer


class _Part:
    def __init__(self, error=None):
        self.closed = 0
        self.error = error

    def close(self):
        self.closed += 1
        if self.error is not None:
            raise self.error


def test_receive_close_and_reuse(path):
    context, stream, peer = _stream_with_peer()
    try:
        with zlink.StreamPacket() as packet:
            peer.sendall(struct.pack("!HI", 1, 3) + b"h123" + struct.pack("!HI", 1, 2) + b"g45")
            assert stream.recv_packet_into(packet)
            first_header, first_body = packet.header, packet.body
            assert (first_header.to_bytes(), first_body.to_bytes()) == (b"h", b"123")
            assert packet.routing_id is not None and not packet.is_empty

            assert stream.recv_packet_into(packet)
            assert first_header.is_empty() and first_body.is_empty()
            assert (packet.header.to_bytes(), packet.body.to_bytes()) == (b"g", b"45")

            header, body = packet.header, packet.body
            packet.close()
            assert packet.is_empty and header.is_empty() and body.is_empty()
            packet.close()
            assert packet.is_empty
            assert not stream.recv_packet_into(packet, flags=zlink.RecvFlags.DONT_WAIT)
            assert packet.is_empty
    finally:
        peer.close()
        stream.close()
        context.close()


def test_second_receive_while_one_is_active_is_busy(path):
    packet = zlink.StreamPacket()
    packet._begin_receive()
    with pytest.raises(zlink.RecvError) as raised:
        packet._begin_receive()
    assert raised.value.result is zlink.RecvResult.INVALID_STATE
    assert raised.value.internal_errno == errno.EBUSY
    part = _Part()
    packet._finish_receive("rid", part, None)
    assert (packet.routing_id, packet.header, packet.body) == ("rid", part, None)
    assert packet._receive_lock.acquire(blocking=False)
    packet._receive_lock.release()


def test_finish_receive_takes_keywords_and_defaults(path):
    packet = zlink.StreamPacket()
    packet._begin_receive()
    packet._finish_receive(header="h", routing_id="r")
    assert (packet.routing_id, packet.header, packet.body) == ("r", "h", None)
    with pytest.raises(TypeError):
        packet._finish_receive(1, 2, 3, 4)


def test_reset_closes_header_then_body_after_clearing_fields(path):
    order = []
    packet = zlink.StreamPacket()

    class Recording(_Part):
        def __init__(self, name):
            super().__init__()
            self.name = name

        def close(self):
            order.append((self.name, packet.routing_id, packet.header, packet.body))

    packet._begin_receive()
    packet._finish_receive("rid", Recording("header"), Recording("body"))
    packet.close()
    assert order == [("header", None, None, None), ("body", None, None, None)]


def test_close_error_propagates_and_releases_the_lock(path):
    packet = zlink.StreamPacket()
    packet._begin_receive()
    failing, body = _Part(ValueError("header close failed")), _Part()
    packet._finish_receive("rid", failing, body)
    with pytest.raises(ValueError, match="header close failed"):
        packet.close()
    assert packet.is_empty
    assert failing.closed == 1 and body.closed == 0
    assert packet._receive_lock.acquire(blocking=False)
    packet._receive_lock.release()


def test_begin_receive_releases_the_lock_when_reset_fails(path):
    packet = zlink.StreamPacket()
    packet._begin_receive()
    packet._finish_receive("rid", _Part(RuntimeError("stale part")), None)
    with pytest.raises(RuntimeError, match="stale part"):
        packet._begin_receive()
    assert packet._receive_lock.acquire(blocking=False)
    packet._receive_lock.release()


class _LockFailingRelease:
    """A lock whose release fails, to compare the exception both paths raise."""

    def __init__(self):
        self.held = False

    def acquire(self, blocking=True, timeout=-1):
        if self.held:
            return False
        self.held = True
        return True

    def release(self):
        raise RuntimeError("release failed")

    def __enter__(self):
        return self.acquire()

    def __exit__(self, exc_type, exc, tb):
        self.release()


def test_close_release_failure_chains_the_part_error(path):
    packet = zlink.StreamPacket()
    packet._receive_lock = _LockFailingRelease()
    packet.header = _Part(ValueError("header close failed"))
    with pytest.raises(RuntimeError, match="release failed") as raised:
        packet.close()
    assert isinstance(raised.value.__context__, ValueError)
    assert str(raised.value.__context__) == "header close failed"
    assert packet.is_empty


def test_begin_receive_release_failure_chains_the_reset_error(path):
    packet = zlink.StreamPacket()
    packet._receive_lock = _LockFailingRelease()
    packet.body = _Part(KeyError("stale body"))
    with pytest.raises(RuntimeError, match="release failed") as raised:
        packet._begin_receive()
    assert isinstance(raised.value.__context__, KeyError)
    assert packet.is_empty


def test_concurrent_close_waits_for_the_active_receive(path):
    packet = zlink.StreamPacket()
    packet._begin_receive()
    closed = threading.Event()
    worker = threading.Thread(target=lambda: (packet.close(), closed.set()))
    worker.start()
    assert not closed.wait(0.1)
    part = _Part()
    packet._finish_receive("rid", part, None)
    worker.join(5)
    assert closed.is_set() and part.closed == 1 and packet.is_empty


def test_native_lifecycle_runs_no_python_frames(path):
    if path != "native":
        pytest.skip("frame check is for the native path")
    calls = []

    def profile(frame, event, arg):
        if event == "call" and os.path.basename(frame.f_code.co_filename) == "stream_packet.py":
            calls.append(frame.f_code.co_name)

    packet = zlink.StreamPacket()
    sys.setprofile(profile)
    try:
        packet._begin_receive()
        packet._finish_receive("rid", None, None)
        packet.close()
    finally:
        sys.setprofile(None)
    assert calls == []
