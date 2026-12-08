# SPDX-License-Identifier: MPL-2.0

from pathlib import Path
import pytest


@pytest.fixture
def hotpath(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "perf" / "single"))
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "perf"))
    import perf_common
    import perf_metrics

    return perf_common, perf_metrics


@pytest.mark.parametrize("size", [29, 64, 1024])
@pytest.mark.parametrize("phase", [0, 1])
@pytest.mark.parametrize("seq,run_id,sent_ts_ns", [(1, 7, 123456), (99, 0xFFFFFFFF, 987654321)])
def test_single_stamp_matches_public_stamp(
    hotpath, monkeypatch, size, phase, seq, run_id, sent_ts_ns,
):
    common, metrics = hotpath
    monkeypatch.setattr(metrics.time, "monotonic_ns", lambda: sent_ts_ns)
    expected = bytearray(size)
    actual = bytearray(size)
    metrics.stamp_payload(expected, phase=phase, run_id=run_id, seq=seq, sent_ts_ns=sent_ts_ns)
    assert common.stamp_single_payload(actual, phase, run_id, seq, size) is actual
    assert actual == expected


def test_single_stamp_uses_fresh_monotonic_timestamp(hotpath, monkeypatch):
    common, metrics = hotpath
    values = iter((200, 201, 202))
    monkeypatch.setattr(metrics.time, "monotonic_ns", lambda: next(values))
    payload = bytearray(64)
    for sequence, expected in [(8, 200), (9, 201)]:
        common.stamp_single_payload(payload, 1, 7, sequence, len(payload))
        assert metrics.decode_header(payload)["sent_ts_ns"] == expected
    metrics.stamp_payload(payload, phase=1, run_id=7, seq=10)
    assert metrics.decode_header(payload)["sent_ts_ns"] == 202


@pytest.mark.parametrize("cap", [0, 7, 100])
def test_latency_sampler_state_matches_reference(hotpath, cap):
    _, metrics = hotpath

    class ReferenceSampler:
        def __init__(self, cap):
            self.count = 0
            self.sum_ns = 0.0
            self.samples = []
            self._sample_cap = cap
            self._seen = 0
            self._rng = 0xA341316C

        def add(self, latency_ns):
            sample = max(0.0, float(latency_ns))
            self.count += 1
            self.sum_ns += sample
            self._seen += 1
            if self._sample_cap == 0:
                return
            if len(self.samples) < self._sample_cap:
                self.samples.append(sample)
                return
            self._rng = (self._rng * 1664525 + 1013904223) & 0xFFFFFFFF
            slot = self._rng % self._seen
            if slot < self._sample_cap:
                self.samples[slot] = sample

    actual = metrics.LatencySampler(cap)
    expected = ReferenceSampler(cap)
    for value in [0, -0.0, 1, -2, float("nan"), 100, *range(8, 40)]:
        actual.add(value)
        expected.add(value)
        assert actual.count == actual._seen == expected.count == expected._seen
        assert (actual.sum_ns, actual.samples, actual._rng) == (
            expected.sum_ns, expected.samples, expected._rng
        )
