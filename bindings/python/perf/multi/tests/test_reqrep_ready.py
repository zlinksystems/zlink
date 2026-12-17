import asyncio
import errno
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import zlink
import perf_multi_reqrep_client as client

from perf_multi_reqrep_server import submit_reqrep_reply


def test_reply_waits_for_writable_on_eagain_only():
    request = Mock()
    submit = request.reply.return_value.messages.return_value.submit
    submit.side_effect = [
        zlink.SubmitError(zlink.SubmitResult.BACKPRESSURED, errno.EAGAIN),
        None,
        zlink.SubmitError(zlink.SubmitResult.BACKPRESSURED, errno.ETIMEDOUT),
    ]
    parts = (b"request", b"")
    assert submit_reqrep_reply(request, parts) is None
    assert submit.call_count == 1
    assert submit_reqrep_reply(request, parts)
    with pytest.raises(zlink.SubmitError):
        submit_reqrep_reply(request, parts)


def test_request_sequence_advances_on_admission(monkeypatch):
    class PhaseObserved(Exception):
        pass

    sock = Mock()
    poller = Mock()
    pending_at_poll = []
    stamped = []

    async def exercise():
        loop = asyncio.get_running_loop()
        admission = loop.create_future()
        reply = loop.create_future()

        def submit(*args, **kwargs):
            if len(stamped) == 2:
                raise PhaseObserved
            return SimpleNamespace(result=zlink.SubmitResult.BACKPRESSURED,
                                   admitted=admission, reply=reply)

        def wait(events, timeout):
            # Inspect the sequence before the binding signals admission.
            import sys
            pending_at_poll.append(sys._getframe(1).f_locals["seqs"][0])
            if len(pending_at_poll) == 1:
                return 0
            admission.set_result(None)
            return 1

        def stamp(payload, *, phase, run_id, seq):
            stamped.append(seq)
            return payload

        monkeypatch.setattr(client, "parse_client_args", lambda *a, **k:
                            SimpleNamespace(clients=1, msg_size=64, duration=10, transport="tcp",
                                            endpoint="tcp://test"))
        monkeypatch.setattr(client, "time", SimpleNamespace(monotonic=lambda: 1.0,
                                                            monotonic_ns=lambda: 10**9))
        monkeypatch.setattr(client, "perf_client_context", lambda: nullcontext(Mock()))
        monkeypatch.setattr(zlink, "create_dealer_socket", lambda ctx: sock)
        monkeypatch.setattr(zlink, "create_poll_events", lambda capacity:
                            SimpleNamespace(slot=lambda index: 0))
        monkeypatch.setattr(zlink, "create_poller", lambda: nullcontext(poller))
        monkeypatch.setattr(client, "configure_multi_tls_client", Mock())
        monkeypatch.setattr(client, "apply_multi_socket_options", Mock())
        monkeypatch.setattr(client, "wait_monitor_event", Mock())
        sock.monitor_open.return_value = nullcontext(Mock())
        poller.wait = wait
        monkeypatch.setattr(client, "submit_managed_request", submit)
        monkeypatch.setattr(client, "stamp_payload", stamp)

        with pytest.raises(PhaseObserved):
            await client.run_reqrep_client([], pattern="DEALER_ROUTER_REQREP", routed_request=False)

    asyncio.run(exercise())
    assert pending_at_poll == [1, 1]
    assert stamped == [1, 2]
