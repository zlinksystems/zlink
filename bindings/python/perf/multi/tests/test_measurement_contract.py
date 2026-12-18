import asyncio
from types import SimpleNamespace

import pytest
import zlink

import perf_multi_common as common
from perf_multi_measurement import PHASE_LATENCY, Schedule, metric_header, record_receive


def test_pending_sends_do_not_advance_schedule():
    turn = common.MultiSendTurnCoordinator(None, None, 2)
    turn._schedule = Schedule(0, 100, 1)
    pending = SimpleNamespace(result=zlink.SubmitResult.BACKPRESSURED, admitted=object())
    turn._submit_round(float("inf"), lambda slot: pending)
    assert turn._schedule.accepted == 0
    assert turn._schedule.next() == 0


@pytest.mark.parametrize("paced", [False, True])
def test_pending_send_waits_for_completion_signal(monkeypatch, paced):
    clock = SimpleNamespace(monotonic=lambda: 1.0)
    monkeypatch.setattr(common, "time", clock)
    turn = common.MultiSendTurnCoordinator(None, None, 1)
    waits = []

    async def run():
        terminal = asyncio.get_running_loop().create_future()

        def poll(_, events, timeout):
            waits.append(timeout)
            if not terminal.done():
                terminal.set_result(None)
                clock.monotonic = lambda: 2.0
            return 1

        monkeypatch.setattr(common, "safe_poll", poll)
        pending = zlink.SendSubmission(zlink.SubmitResult.BACKPRESSURED, terminal)
        await turn.run(
            2.0, lambda slot: pending, drain_timeout_ms=1000,
            schedule=Schedule(1.0, 100, 1) if paced else None,
        )

    asyncio.run(run())
    assert waits[0] == 50


def test_latency_uses_send_window():
    sampler = common.LatencySampler()
    for sent in (99, 100, 199, 200):
        data = common.stamp_payload(
            common.new_payload(64), PHASE_LATENCY, run_id=1, sent_ts_ns=sent
        )
        record_receive(metric_header(data, 64, 1), 250, 200, sampler, 2, sample_start=100)
    assert sampler.count == 2


def test_reqrep_drain_uses_send_budget(monkeypatch):
    monkeypatch.setenv("PERF_MULTI_SEND_DRAIN_TIMEOUT_MS", "6000")
    assert common.resolve_multi_reqrep_drain_timeout_ms() == 6000


def test_echo_missing_reply_fails(monkeypatch):
    monkeypatch.setattr(common, "safe_poll", lambda *_: 0)
    turn = common.MultiSendTurnCoordinator(None, None, 1)
    with pytest.raises(TimeoutError):
        asyncio.run(turn.run(0, None, drain_timeout_ms=0, outstanding=lambda: True))
