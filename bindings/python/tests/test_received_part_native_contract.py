# SPDX-License-Identifier: MPL-2.0

import pytest
import zlink
from zlink._runtime.messaging.message_materializer import ReceivedMessage


PAYLOAD = b"native-part-payload"


@pytest.fixture
def part():
    with (
        zlink.create_context() as context,
        zlink.create_pair_socket(context) as sender,
        zlink.create_pair_socket(context) as receiver,
        zlink.create_received() as received,
    ):
        sender.options.linger_ms = receiver.options.linger_ms = 0
        sender.options.send_timeout_ms = 1000
        receiver.options.receive_timeout_ms = 1000
        endpoint = f"inproc://received-part-native-{id(context)}"
        sender.bind(endpoint)
        receiver.connect(endpoint)
        sender.send().message(PAYLOAD).submit_sync()
        assert receiver.recv_into(received)
        yield received.first_part()


def test_part_is_received_message_with_payload_length(part):
    assert isinstance(part, ReceivedMessage)
    assert len(part) == len(PAYLOAD)


def test_read_into_returns_count_and_copies_from_offset(part):
    full = bytearray(len(PAYLOAD))
    assert part.read_into(full) == len(PAYLOAD)
    assert full == PAYLOAD
    target = bytearray(b"!" * 8)
    assert part.read_into(target, 3) == 8
    assert target == PAYLOAD[3:11]
    tail = bytearray(b"!" * 40)
    copied = len(PAYLOAD) - 5
    assert part.read_into(tail, 5) == copied
    assert tail[:copied] == PAYLOAD[5:]
    assert tail[copied:] == b"!" * (40 - copied)
    assert part.read_into(tail, len(PAYLOAD)) == 0


@pytest.mark.parametrize("offset", [-1, len(PAYLOAD) + 1])
def test_read_into_rejects_offset_out_of_range(part, offset):
    target = bytearray(b"." * 4)
    with pytest.raises(ValueError):
        part.read_into(target, offset)
    assert target == b"." * 4


def test_read_into_rejects_read_only_buffer(part):
    with pytest.raises(TypeError):
        part.read_into(b"xxxx")


def test_closed_part_raises_runtime_error(part):
    part.close()
    with pytest.raises(RuntimeError):
        len(part)
    with pytest.raises(RuntimeError):
        part.read_into(bytearray(4))


def test_non_native_owner_is_rejected_without_native_access(part):
    native_owner = part._owner
    part._owner = object()
    try:
        with pytest.raises(TypeError):
            len(part)
        with pytest.raises(TypeError):
            part.read_into(bytearray(4))
    finally:
        part._owner = native_owner
