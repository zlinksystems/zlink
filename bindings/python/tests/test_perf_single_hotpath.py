# SPDX-License-Identifier: MPL-2.0

from pathlib import Path
import struct
from types import SimpleNamespace
import pytest


@pytest.fixture
def hotpath(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "perf" / "single"))
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "perf"))
    import perf_common
    import perf_metrics

    return perf_common, perf_metrics


@pytest.mark.parametrize("size", [29, 64, 1024])
@pytest.mark.parametrize("seq,run_id,sent_ts_ns", [(1, 7, 123456), (99, 0xFFFFFFFF, 987654321)])
def test_single_stamp_matches_public_stamp(hotpath, monkeypatch, size, seq, run_id, sent_ts_ns):
    common, metrics = hotpath
    monkeypatch.setattr(metrics.time, "monotonic_ns", lambda: sent_ts_ns)
    monkeypatch.setattr(common, "benchmark_run_id", lambda: run_id)
    expected = bytearray(size)
    measurement = common.SingleMeasurement(SimpleNamespace(msg_size=size))
    metrics.stamp_payload(
        expected, phase=1, run_id=run_id, seq=seq, sent_ts_ns=sent_ts_ns
    )
    assert measurement.stamp(1, seq) == expected


def test_single_stamp_uses_fresh_monotonic_timestamp(hotpath, monkeypatch):
    common, metrics = hotpath
    values = iter((200, 201))
    monkeypatch.setattr(metrics.time, "monotonic_ns", lambda: next(values))
    measurement = common.SingleMeasurement(SimpleNamespace(msg_size=64))
    assert metrics.decode_header(measurement.stamp(1, 8))["sent_ts_ns"] == 200
    assert metrics.decode_header(measurement.stamp(1, 9))["sent_ts_ns"] == 201


def test_latency_sampler_state_matches_reference(hotpath):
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

    actual = metrics.LatencySampler(7)
    expected = ReferenceSampler(7)
    for value in [0, 1, -2, 100, *range(8, 40)]:
        actual.add(value)
        expected.add(value)
    assert (actual.count, actual.sum_ns, actual.samples, actual._seen, actual._rng) == (
        expected.count, expected.sum_ns, expected.samples, expected._seen, expected._rng
    )


@pytest.mark.parametrize("field,value", [
    ("magic", 0), ("phase", 2), ("msg_size", 63), ("run_id", 9)
])
def test_batch_measurement_rejects_invalid_headers(hotpath, monkeypatch, field, value):
    common, metrics = hotpath
    monkeypatch.setattr(common, "_MEASUREMENT_PART_COUNT", 1)
    measurement = common.SingleMeasurement(SimpleNamespace(msg_size=64))
    payload = metrics.stamp_payload(
        measurement.payload, phase=1, run_id=measurement.run_id, seq=1, sent_ts_ns=100
    )
    offsets = {"magic": 0, "run_id": 4, "phase": 8, "msg_size": 9}
    formats = {"magic": "<I", "run_id": "<I", "phase": "<B", "msg_size": "<I"}
    struct.pack_into(formats[field], payload, offsets[field], value)

    assert not measurement.record((bytes(payload),), 101, 102)
    assert measurement.sampler.count == 0
    assert measurement.sampler.samples == []


@pytest.mark.parametrize("shape", ["missing_tail", "nonempty_tail", "extra_part", "no_parts"])
def test_batch_measurement_discards_invalid_shape_and_counts_next_frame(hotpath, monkeypatch, shape):
    common, metrics = hotpath
    monkeypatch.setattr(common, "_MEASUREMENT_PART_COUNT", 2)
    monkeypatch.setattr(common, "benchmark_run_id", lambda: 7)
    measurement = common.SingleMeasurement(SimpleNamespace(msg_size=64))
    payload = bytes(metrics.stamp_payload(
        measurement.payload, phase=1, run_id=7, seq=1, sent_ts_ns=100
    ))
    invalid_parts = {
        "missing_tail": (payload,),
        "nonempty_tail": (payload, b"tail"),
        "extra_part": (payload, b"", b""),
        "no_parts": (),
    }

    assert not measurement.record(invalid_parts[shape], 101, 103)
    assert measurement.sampler.count == 0
    assert measurement.sampler.samples == []
    assert measurement.record((payload, b""), 102, 103)
    assert measurement.sampler.count == 1
    assert measurement.sampler.samples == [2]
