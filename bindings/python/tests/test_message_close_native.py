# SPDX-License-Identifier: MPL-2.0

"""With the native extension, Message.close runs without a Python frame (#25).

Receive paths close every part they hand out (StreamPacket reset, Received
cleanup); the Python body stays for ctypes-only installs.
"""

import os
import socket
import struct
import sys

import pytest
import zlink
from zlink._runtime.messaging import message_materializer

pytestmark = pytest.mark.skipif(
    message_materializer._native_extension is None, reason="native extension required"
)


def _python_close_frames(action):
    calls = []

    def profile(frame, event, arg):
        if (
            event == "call"
            and frame.f_code.co_name == "close"
            and os.path.basename(frame.f_code.co_filename) == "message_materializer.py"
        ):
            calls.append(frame.f_code.co_firstlineno)

    sys.setprofile(profile)
    try:
        action()
    finally:
        sys.setprofile(None)
    return calls


def test_message_close_runs_without_a_python_frame():
    message = zlink.Message.from_(b"payload")
    assert _python_close_frames(message.close) == []
    assert message._valid is False
    assert message._keepalive is None
    # A second close is a no-op, as before.
    message.close()


def test_stream_packet_close_closes_parts_without_python_message_frames():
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
        peer.sendall(struct.pack("!HI", 1, 3) + b"h123")
        assert stream.recv_packet_into(packet)
        header, body = packet.header, packet.body
        assert header.to_bytes() == b"h" and body.to_bytes() == b"123"
        assert _python_close_frames(packet.close) == []
        assert packet.is_empty
        assert header.is_empty() and body.is_empty()
