import asyncio
from types import SimpleNamespace

import pytest
import zlink

import perf_multi_common as common
from perf_multi_measurement import PHASE_LATENCY, Schedule, record_receive


def test_pending_sends_do_not_advance_schedule():
    turn = common.MultiSendTurnCoordinator(None, None, 2)
    turn._schedule = Schedule(0, 100, 1)
    pending = SimpleNamespace(result=zlink.SubmitResult.BACKPRESSURED, admitted=object())
    assert turn._submit_round(float("inf"), lambda slot: pending) == 0
    assert turn._schedule.next() == 0


def test_latency_uses_send_window():
    sampler = common.LatencySampler()
    for sent in (99, 100, 199, 200):
        data = common.stamp_payload(
            common.new_payload(64), PHASE_LATENCY, run_id=1, sent_ts_ns=sent
        )
        record_receive(data, 64, 1, 250, 200, sampler, 2, sample_start=100)
    assert sampler.count == 2


def test_reqrep_drain_uses_send_budget(monkeypatch):
    monkeypatch.setenv("PERF_MULTI_SEND_DRAIN_TIMEOUT_MS", "6000")
    assert common.resolve_multi_reqrep_drain_timeout_ms() == 6000


def test_echo_missing_reply_fails(monkeypatch):
    monkeypatch.setattr(common, "safe_poll", lambda *_: 0)
    turn = common.MultiSendTurnCoordinator(None, None, 1)
    with pytest.raises(TimeoutError):
        asyncio.run(turn.run(0, None, drain_timeout_ms=0, outstanding=lambda: True))
