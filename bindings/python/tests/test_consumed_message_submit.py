# SPDX-License-Identifier: MPL-2.0

import pytest
import zlink


def test_consumed_message_cannot_be_submitted_again():
    with (
        zlink.create_context() as context,
        zlink.create_pair_socket(context) as sender,
        zlink.create_pair_socket(context) as receiver,
        zlink.create_received() as received,
        zlink.Message.from_(b"payload") as message,
    ):
        sender.options.linger_ms = receiver.options.linger_ms = 0
        receiver.options.receive_timeout_ms = 1000
        sender.bind("inproc://consumed-message")
        receiver.connect("inproc://consumed-message")

        sender.send().message(message).submit_sync()
        with pytest.raises(zlink.ConfigError) as raised:
            sender.send().message(message).submit_sync()

        assert raised.value.result is zlink.ConfigResult.INVALID_HANDLE
        assert message.size() == 0
        assert bytes(message.data) == b""
        assert receiver.recv_into(received)
        assert received.to_bytes_list() == [b"payload"]
        assert not receiver.recv_into(received, flags=zlink.RecvFlags.DONT_WAIT)


def test_builder_appends_to_messages_and_sync_submits_more_than_inline_capacity():
    # 10 parts exceed SUBMIT_INLINE_PARTS (8, _native/hotpath.h), so the heap array path runs.
    with (
        zlink.create_context() as context,
        zlink.create_pair_socket(context) as sender,
        zlink.create_pair_socket(context) as receiver,
        zlink.create_received() as received,
    ):
        sender.options.linger_ms = receiver.options.linger_ms = 0
        sender.options.receive_timeout_ms = receiver.options.receive_timeout_ms = 1000
        sender.bind("inproc://sync-builder-multipart")
        receiver.connect("inproc://sync-builder-multipart")

        payload = bytearray(b"before")
        op = sender.send().messages(payload, b"").messages()
        payload[:] = b"after"
        op.message(memoryview(b"view")).messages(*([b"tail"] * 7)).submit_sync()
        with pytest.raises(zlink.SubmitError) as already_submitted:
            op.message(b"unexpected")
        assert already_submitted.value.result is zlink.SubmitResult.INVALID_STATE

        assert receiver.recv_into(received)
        expected = [b"after", b"", b"view", *([b"tail"] * 7)]
        assert received.to_bytes_list() == expected

        receiver.send().messages(*received.parts).submit_sync()
        assert received.to_bytes_list() == expected
        assert sender.recv_into(received)
        assert received.to_bytes_list() == expected


def test_failed_late_materialization_releases_clones_without_consuming_messages():
    with (
        zlink.create_context() as context,
        zlink.create_pair_socket(context) as sender,
        zlink.create_pair_socket(context) as receiver,
        zlink.create_received() as received,
        zlink.Message.from_(b"large" * 1024) as message,
    ):
        sender.options.linger_ms = receiver.options.linger_ms = 0
        receiver.options.receive_timeout_ms = 1000
        sender.bind("inproc://sync-materialization-failure")
        receiver.connect("inproc://sync-materialization-failure")

        ref_count = message.ref_count()
        with pytest.raises(TypeError, match="data must support the buffer protocol"):
            sender.send().messages(message, b"valid", object()).submit_sync()
        assert message.ref_count() == ref_count
        assert message.to_bytes() == b"large" * 1024
        assert not receiver.recv_into(received, flags=zlink.RecvFlags.DONT_WAIT)

        sender.send().messages(message, b"valid").submit_sync()
        assert message.size() == 0
        assert receiver.recv_into(received)
        assert received.to_bytes_list() == [b"large" * 1024, b"valid"]


def test_rejected_sync_send_keeps_caller_message():
    with (
        zlink.create_context() as context,
        zlink.create_pair_socket(context) as sender,
        zlink.Message.from_(b"keep" * 256) as message,
    ):
        sender.options.linger_ms = 0
        sender.options.send_timeout_ms = 20
        sender.bind("inproc://sync-rejected-without-peer")

        ref_count = message.ref_count()
        with pytest.raises(zlink.SubmitError) as rejected:
            sender.send().messages(message, b"tail").submit_sync()
        assert rejected.value.result is zlink.SubmitResult.BACKPRESSURED
        assert message.ref_count() == ref_count
        assert message.to_bytes() == b"keep" * 256
