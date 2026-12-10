# SPDX-License-Identifier: MPL-2.0

from concurrent.futures import ThreadPoolExecutor
import errno
import socket
import struct
import threading

import pytest
import zlink
from zlink._runtime.sockets import socket_base_impl


def test_concurrent_recv_into_same_packet_is_invalid_state(monkeypatch):
    entered_native = threading.Event()
    release_native = threading.Event()

    def receive_without_data(handle, flags):
        entered_native.set()
        assert release_native.wait(timeout=5)
        return None

    with (
        zlink.create_context() as context,
        zlink.create_stream_socket(context) as first,
        zlink.create_stream_socket(context) as second,
        zlink.StreamPacket() as packet,
        ThreadPoolExecutor(max_workers=1) as executor,
    ):
        monkeypatch.setattr(socket_base_impl, "_recv_stream_packet", receive_without_data)
        active = executor.submit(first.recv_packet_into, packet)
        try:
            assert entered_native.wait(timeout=5)
            with pytest.raises(zlink.RecvError) as raised:
                second.recv_packet_into(packet, flags=zlink.RecvFlags.DONT_WAIT)
            assert raised.value.result is zlink.RecvResult.INVALID_STATE
            assert raised.value.internal_errno == errno.EBUSY
        finally:
            release_native.set()
        assert active.result(timeout=5) is False
        assert packet.is_empty
        assert second.recv_packet_into(packet, flags=zlink.RecvFlags.DONT_WAIT) is False


@pytest.mark.parametrize("fallback", [False, True])
def test_reused_stream_packet_releases_old_parts_and_owns_empty_parts(monkeypatch, fallback):
    if fallback:
        monkeypatch.setattr(
            socket_base_impl, "_recv_stream_packet",
            socket_base_impl._recv_stream_packet_ctypes,
        )
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        address = probe.getsockname()

    with (
        zlink.create_context() as context,
        zlink.create_stream_socket(context) as stream,
        zlink.StreamPacket() as packet,
        socket.socket() as peer,
    ):
        stream.stream_options.recv_mode = zlink.StreamRecvMode.PACKET
        stream.options.receive_timeout_ms = 1000
        stream.bind(f"tcp://{address[0]}:{address[1]}")
        peer.connect(address)
        peer.sendall(struct.pack("!HI", 1, 3) + b"h123" + struct.pack("!HI", 0, 0))

        assert stream.recv_packet_into(packet)
        saved_route = packet.routing_id
        old_header, old_body = packet.header, packet.body
        assert old_header.to_bytes() == b"h"
        assert old_body.to_bytes() == b"123"

        assert stream.recv_packet_into(packet)
        assert packet.routing_id == saved_route
        assert old_header.is_empty() and old_body.is_empty()
        assert packet.header is not old_header and packet.body is not old_body
        assert packet.header.is_empty() and packet.body.is_empty()
        assert not packet.is_empty

        assert not stream.recv_packet_into(packet, flags=zlink.RecvFlags.DONT_WAIT)
        assert packet.is_empty
