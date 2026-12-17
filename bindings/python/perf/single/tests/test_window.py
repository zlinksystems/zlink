from pathlib import Path
from types import SimpleNamespace

import pytest


@pytest.fixture(autouse=True)
def single_path(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))


def test_finish_wait_rounds_down():
    from perf_common import remaining_batch_finish_ms

    assert remaining_batch_finish_ms(3, 100, 101) == 2
    with pytest.raises(TimeoutError):
        remaining_batch_finish_ms(1, 100, 101)


@pytest.mark.parametrize("sent", [0, 89, 90, 100, 101])
def test_sample_requires_valid_submission_and_completion(sent):
    from perf_common import record_sample
    from perf_metrics import stamp_payload

    samples = []
    measurement = SimpleNamespace(
        start_ns=90, run_id=1, args=SimpleNamespace(msg_size=64),
        sampler=SimpleNamespace(add=samples.append),
    )
    data = stamp_payload(bytearray(64), phase=1, run_id=1, sent_ts_ns=sent)
    part = SimpleNamespace(data=data)
    record_sample(measurement, (part,), 1, 100, 101)
    record_sample(measurement, (part,), 1, 101, 101)
    assert samples == ([100 - sent] if 90 <= sent <= 100 else [])
