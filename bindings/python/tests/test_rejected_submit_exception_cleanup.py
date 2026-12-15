# SPDX-License-Identifier: MPL-2.0

import asyncio
import errno

import pytest
import zlink


@pytest.mark.parametrize("operation", ["send", "request"])
@pytest.mark.parametrize("failure_site", ["projection", "publication"])
def test_rejected_submit_exception_releases_registration(monkeypatch, operation, failure_site):
    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as socket,
            zlink.create_poller() as poller,
            zlink.Message.from_(b"payload" * 64) as message,
        ):
            poller.add_socket(socket, zlink.PollEventFlag.POLLCOMPLETION, 1)
            owner = socket._completion_owner
            failure = RuntimeError("injected submit projection failure")
            entries = []
            published = []
            message_refs = message.ref_count()
            completion_id = 42 if failure_site == "publication" else 0

            def record(submission):
                entries.append(submission)
                return int(zlink.SubmitResult.BACKPRESSURED), errno.EAGAIN, completion_id

            def reject_initial(_target, _parts, _flags, context):
                return record(context)

            def reject(_target, parts, _flags, entry, _timeout_ms=None):
                owner._close_unsubmitted(parts)
                return record(entry)

            if failure_site == "projection":
                def fail_projection(*args):
                    raise failure

                name = ("_finish_initial_send" if operation == "send"
                        else "_finish_rejected_submit_locked")
                monkeypatch.setattr(owner, name, fail_projection)
            else:
                publish = owner._publish_writable_locked

                def fail_after_publication(entry, token):
                    publish(entry, token)
                    assert owner._entries_by_id[token] is entry
                    published.append(entry)
                    raise failure

                monkeypatch.setattr(owner, "_publish_writable_locked", fail_after_publication)

            monkeypatch.setattr(owner, "_submit_initial_send", reject_initial)
            monkeypatch.setattr(owner, "_submit_parts", reject)
            builder = getattr(socket, operation)().message(
                message if operation == "send" else b"payload"
            )
            if operation == "request":
                builder.timeout(1)
            with pytest.raises(RuntimeError) as raised:
                builder.submit()

            assert raised.value is failure
            first, = entries
            context = first if operation == "send" else first.context
            assert context not in owner._entries
            assert context not in owner._early_writable
            assert completion_id not in owner._entries_by_id
            if operation == "request":
                assert first.payload is None
            elif failure_site == "publication":
                entry, = published
                assert entry.payload is None
            else:
                assert message.ref_count() == message_refs
                assert message.to_bytes() == b"payload" * 64

    asyncio.run(exercise())
