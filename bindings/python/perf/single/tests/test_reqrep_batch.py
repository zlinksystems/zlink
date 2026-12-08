# SPDX-License-Identifier: MPL-2.0

import asyncio
from collections import deque
from pathlib import Path
from types import SimpleNamespace

import pytest

import zlink


@pytest.fixture
def reqrep(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    import perf_single_reqrep

    return perf_single_reqrep


class Request:
    def __init__(self, submit):
        self.submit = submit

    def messages(self, *parts):
        self.parts = parts
        return self

    def timeout(self, seconds):
        assert seconds == 0.2
        return self


def test_reqrep_submits_then_replies_then_harvests(reqrep, monkeypatch):
    trace = []
    requests = deque()
    completions = deque()
    times = iter((100, 101))
    monkeypatch.setattr(reqrep, "time", SimpleNamespace(monotonic_ns=times.__next__))

    async def run():
        class Received:
            def __iter__(self):
                return iter(self.parts)

            def reply(self):
                def submit():
                    payload, tail = op.parts
                    assert tail == b""
                    trace.append(("reply", payload))
                    completions.append((self.reply_future, payload))

                op = Request(submit)
                return op

        def request():
            def submit():
                payload, tail = op.parts
                assert tail == b""
                trace.append(("request", payload))
                future = asyncio.get_running_loop().create_future()
                requests.append((op.parts, future))
                return zlink.RequestSubmission(zlink.SubmitResult.OK, None, future)

            op = Request(submit)
            return op

        def recv(received, *, flags=0):
            received.parts, received.reply_future = requests.popleft()
            trace.append(("recv", int(flags)))
            return True

        def wait(events, timeout_ms):
            assert timeout_ms == 200
            trace.append(("poll",))
            for future, payload in completions:
                part = SimpleNamespace(
                    data=payload, close=lambda data=payload: trace.append(("close", data))
                )
                future.set_result((part,))
            completions.clear()
            return 1

        def record(parts, completed_ns):
            trace.append(("completion", parts[0].data, completed_ns))

        reqrep._exchange(
            request, recv, Received(), SimpleNamespace(wait=wait), object(), 200,
            (b"a", b"b"), record,
        )

    asyncio.run(run())
    assert trace == [
        ("request", b"a"), ("request", b"b"),
        ("recv", 0), ("reply", b"a"),
        ("recv", int(zlink.RecvFlags.DONT_WAIT)), ("reply", b"b"),
        ("poll",),
        ("completion", b"a", 100), ("close", b"a"),
        ("completion", b"b", 101), ("close", b"b"),
    ]


def test_reqrep_stops_at_first_backpressured_submission(reqrep):
    async def run():
        future = asyncio.get_running_loop().create_future()

        def request():
            return Request(
                lambda: zlink.RequestSubmission(zlink.SubmitResult.BACKPRESSURED, None, future)
            )

        def payloads():
            yield b"a"
            pytest.fail("submitted a second request after rejection")

        def recv(*_args):
            pytest.fail("received requests after rejection")

        def wait(*_args):
            pytest.fail("polled completions after rejection")

        with pytest.raises(RuntimeError, match="BACKPRESSURED"):
            reqrep._exchange(
                request, recv, object(), SimpleNamespace(wait=wait), object(), 200, payloads()
            )
        assert future.cancelled()

    asyncio.run(run())
