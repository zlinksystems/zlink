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


@pytest.mark.parametrize("deadline_ns,second_tail_empty,expected_samples", [
    (102, True, [10, 11]), (101, True, [10]), (102, False, [10]),
])
@pytest.mark.parametrize("reverse", [False, True])
def test_reqrep_submits_then_replies_then_harvests(
    reqrep, monkeypatch, deadline_ns, second_tail_empty, expected_samples, reverse,
):
    from perf_metrics import stamp_payload

    monkeypatch.setattr(reqrep, "measurement_parts", lambda payload: (payload, b""))
    payloads = tuple(bytes(stamp_payload(
        bytearray(64), phase=1, run_id=7, seq=seq, sent_ts_ns=90,
    )) for seq in (1, 2))
    labels = dict(zip(payloads, (b"a", b"b")))
    trace = []
    requests = deque()
    completions = deque()
    times = iter((98, 99, 99, 100, 101))

    def now_ns():
        timestamp = next(times)
        trace.append(("clock", timestamp))
        return timestamp

    monkeypatch.setattr(reqrep, "time", SimpleNamespace(monotonic_ns=now_ns))
    samples = []
    measurement = SimpleNamespace(
        payload=bytearray(64), run_id=7, start_ns=90, args=SimpleNamespace(msg_size=64, batch=2),
        sampler=SimpleNamespace(add=samples.append),
    )

    def stamp(payload, phase, run_id, seq, msg_size):
        assert msg_size == len(payload)
        stamp_payload(payload, phase, run_id=run_id, seq=seq, sent_ts_ns=90)

    monkeypatch.setattr(reqrep, "stamp_single_payload", stamp)

    async def run():
        class Received:
            routing_id = b"SENDER"
            reply_token = object()

            def reply(self):
                def submit():
                    payload, tail = op.parts
                    assert tail == b""
                    trace.append(("reply", labels[payload]))
                    completions.append((self.reply_future, payload))

                op = Request(submit)
                return op

        def request():
            def submit():
                payload, tail = op.parts
                payload = bytes(payload)
                assert tail == b""
                trace.append(("request", labels[payload]))
                future = asyncio.get_running_loop().create_future()
                requests.append(((payload, tail), future))
                return zlink.RequestSubmission(zlink.SubmitResult.OK, None, future)

            op = Request(submit)
            return op

        def recv(received, *, flags=0):
            trace.append(("recv", int(flags)))
            if flags == zlink.RecvFlags.DONT_WAIT:
                return False
            received.parts, received.reply_future = requests.popleft()
            return True

        def wait(events, timeout_ms):
            assert timeout_ms == -1
            trace.append(("poll",))
            if reverse:
                completions.reverse()
            for future, payload in completions:
                part = SimpleNamespace(
                    data=payload, close=lambda label=labels[payload]: trace.append(("close", label))
                )
                tail_empty = labels[payload] == b"a" or second_tail_empty
                tail = SimpleNamespace(
                    data=b"" if tail_empty else b"x",
                    close=lambda: trace.append(("close tail",)),
                )
                future.set_result((part, tail))
            completions.clear()
            return 1

        await reqrep._exchange(
            request, recv, SimpleNamespace(receive_timeout_ms=-1),
            Received(), SimpleNamespace(wait=wait), object(),
            measurement=measurement, phase=1, first_sequence=1, deadline_ns=deadline_ns,
            finish_timeout_ms=17,
        )

    asyncio.run(run())
    first, second = (b"b", b"a") if reverse else (b"a", b"b")
    assert trace == [
        ("request", b"a"), ("request", b"b"),
        ("clock", 98), ("recv", 0), ("reply", b"a"),
        ("recv", int(zlink.RecvFlags.DONT_WAIT)), ("clock", 99), ("recv", 0), ("reply", b"b"),
        ("clock", 99),
        ("poll",),
        ("clock", 100), ("close", first), ("close tail",),
        ("clock", 101), ("close", second), ("close tail",),
    ]
    assert samples == ([11] if reverse and not second_tail_empty else expected_samples)


@pytest.mark.parametrize("phase,recv_timeout,poll_timeouts", [
    (0, -1, [-1]), (1, 10, [0, 5, 0, 3, 0]),
])
@pytest.mark.parametrize("send_crosses_deadline", [False, True])
def test_reqrep_after_deadline_bounds_replier_and_completion_only_in_active(
    reqrep, monkeypatch, phase, recv_timeout, poll_timeouts, send_crosses_deadline,
):
    deadline_ns = 1_000_000
    now_ns = deadline_ns - 1
    monkeypatch.setattr(reqrep.time, "monotonic_ns", lambda: now_ns)
    futures = []
    recv_trace = []
    poll_trace = []
    options = SimpleNamespace(receive_timeout_ms=-1)
    measurement = SimpleNamespace(
        payload=bytearray(64), run_id=7, start_ns=90, args=SimpleNamespace(msg_size=64, batch=2),
        sampler=SimpleNamespace(add=lambda _: pytest.fail("sampled a late completion")),
    )

    async def run():
        def request():
            def submit():
                nonlocal now_ns
                if send_crosses_deadline:
                    now_ns = deadline_ns + 3_000_000
                future = asyncio.get_running_loop().create_future()
                futures.append(future)
                return zlink.RequestSubmission(zlink.SubmitResult.OK, None, future)

            return Request(submit)

        def recv(storage, *, flags):
            nonlocal now_ns
            recv_trace.append((flags, options.receive_timeout_ms))
            if flags == zlink.RecvFlags.DONT_WAIT:
                return False
            now_ns = deadline_ns + (7 if now_ns < deadline_ns + 7_000_000 else 12) * 1_000_000
            return True

        def wait(events, timeout_ms):
            nonlocal now_ns
            poll_trace.append(timeout_ms)
            if timeout_ms == -1:
                for future in futures:
                    future.set_result(())
                return 1
            elapsed_ms = 2 if timeout_ms == 5 else timeout_ms
            now_ns += elapsed_ms * 1_000_000
            return 0

        async def exchange():
            storage = SimpleNamespace(routing_id=b"SENDER", reply_token=object(), parts=(), reply=lambda: Request(lambda: None))
            await reqrep._exchange(
                request, recv, options, storage, SimpleNamespace(wait=wait), object(),
                measurement=measurement, phase=phase, first_sequence=1, deadline_ns=deadline_ns,
                finish_timeout_ms=17,
            )

        if phase:
            with pytest.raises(TimeoutError):
                await exchange()
        else:
            await exchange()

    asyncio.run(run())
    block, drain = zlink.RecvFlags.NONE, zlink.RecvFlags.DONT_WAIT
    first_timeout = 14 if phase and send_crosses_deadline else -1
    expected_receive = [(block, first_timeout), (drain, -1), (block, recv_timeout)]
    if phase and send_crosses_deadline:
        expected_receive.insert(0, (drain, -1))
    assert recv_trace == expected_receive
    assert poll_trace == poll_timeouts
    assert options.receive_timeout_ms == -1
    assert all(future.cancelled() == bool(phase) for future in futures)


def test_reqrep_drains_queued_requests_and_completions_when_budget_exhausted(reqrep, monkeypatch):
    deadline_ns = 1_000_000
    finish_timeout_ms = 17
    options = SimpleNamespace(receive_timeout_ms=-1)
    trace = []
    completions = deque()
    measurement = SimpleNamespace(
        payload=bytearray(64), run_id=7, start_ns=90, args=SimpleNamespace(msg_size=64, batch=2),
        sampler=SimpleNamespace(add=lambda _: pytest.fail("sampled a late completion")),
    )
    monkeypatch.setattr(
        reqrep.time, "monotonic_ns", lambda: deadline_ns + finish_timeout_ms * 1_000_000,
    )

    async def run():
        def request():
            def submit():
                future = asyncio.get_running_loop().create_future()
                completions.append(future)
                return zlink.RequestSubmission(zlink.SubmitResult.OK, None, future)

            return Request(submit)

        def recv(storage, *, flags):
            assert flags == zlink.RecvFlags.DONT_WAIT
            assert options.receive_timeout_ms == -1
            trace.append("recv")
            return True

        def wait(events, timeout_ms):
            assert timeout_ms == 0
            trace.append("poll")
            completions.popleft().set_result(())
            return 1

        storage = SimpleNamespace(
            routing_id=b"SENDER", reply_token=object(), parts=(), reply=lambda: Request(lambda: trace.append("reply")),
        )
        await reqrep._exchange(
            request, recv, options, storage, SimpleNamespace(wait=wait), object(),
            measurement=measurement, phase=1, first_sequence=1, deadline_ns=deadline_ns,
            finish_timeout_ms=finish_timeout_ms,
        )

    asyncio.run(run())
    assert trace == ["recv", "reply", "recv", "reply", "poll", "poll"]


def test_reqrep_stops_at_first_backpressured_submission(reqrep, monkeypatch):
    async def run():
        future = asyncio.get_running_loop().create_future()

        def request():
            return Request(
                lambda: zlink.RequestSubmission(zlink.SubmitResult.BACKPRESSURED, None, future)
            )

        requests = []

        def stamp(*args):
            requests.append(args)
            assert len(requests) == 1

        def recv(*_args):
            pytest.fail("received requests after rejection")

        def wait(*_args):
            pytest.fail("polled completions after rejection")

        monkeypatch.setattr(reqrep, "stamp_single_payload", stamp)
        measurement = SimpleNamespace(
            payload=bytearray(64), run_id=7, start_ns=90, args=SimpleNamespace(msg_size=64, batch=2),
            sampler=SimpleNamespace(add=lambda _: None),
        )
        with pytest.raises(RuntimeError, match="BACKPRESSURED"):
            await reqrep._exchange(
                request, recv, SimpleNamespace(receive_timeout_ms=-1),
                object(), SimpleNamespace(wait=wait), object(),
                measurement=measurement, finish_timeout_ms=17,
            )
        assert future.cancelled()

    asyncio.run(run())
