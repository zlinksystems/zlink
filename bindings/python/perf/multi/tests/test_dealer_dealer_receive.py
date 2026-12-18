import io
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import perf_metrics as metrics
import perf_multi_common as common
import perf_multi_dealer_dealer_server as server
from perf_multi_measurement import PHASE_ACTIVE, PHASE_LATENCY


@pytest.mark.parametrize("part_count", [1, 2])
def test_measurement_receive_work(monkeypatch, capsys, part_count):
    count = 3
    calls = dict(unpack=0)
    unpack = metrics._HEADER_UNPACK_FROM

    def count_unpack(*args):
        calls["unpack"] += 1
        return unpack(*args)

    class Part:
        def __init__(self, payload):
            self.payload = payload

        def __len__(self):
            return len(self.payload)

        @property
        def data(self):
            return memoryview(self.payload)

    storage = MagicMock()
    now = 1_000_000_000
    frames = []
    for phase, observed in [(PHASE_ACTIVE, 1_100_000_000), (PHASE_LATENCY, 1_800_000_000)]:
        payload = metrics.stamp_payload(
            metrics.new_payload(64), phase, run_id=1, sent_ts_ns=observed - 1,
        )
        parts = [Part(payload)] + [Part(b"")] * (part_count - 1)
        frames.extend([(observed, parts)] * count)
        frames.append((observed, [Part(common.STOP_TOKEN)]))
    frames = iter(frames)

    def receive(*_, **__):
        nonlocal now
        now, storage.parts = next(frames)
        return True

    monkeypatch.setattr(metrics, "_HEADER_UNPACK_FROM", count_unpack)
    monkeypatch.setattr(common, "_MEASUREMENT_PART_COUNT", part_count)
    monkeypatch.setattr(server.sys, "stdin", io.StringIO("START,64\n"))
    monkeypatch.setattr(server, "time", SimpleNamespace(
        monotonic=lambda: now / 1e9, monotonic_ns=lambda: now,
    ))
    monkeypatch.setattr(server, "benchmark_run_id", lambda: 1)
    monkeypatch.setattr(server, "perf_server_context", MagicMock())
    monkeypatch.setattr(server, "zlink", MagicMock())
    server.zlink.create_received.return_value = storage
    dealer = server.zlink.create_dealer_socket.return_value.__enter__.return_value
    dealer.recv_into.side_effect = receive
    monkeypatch.setattr(server, "safe_poll", lambda *_: 1)
    for name in ("configure_multi_tls_server", "apply_multi_socket_options",
                 "print_multi_auto_hwm_detail"):
        monkeypatch.setattr(server, name, lambda *_: None)

    server.main(["--msg-size", "64", "--clients", "1", "--duration", "1"])

    lines = capsys.readouterr().out.splitlines()
    assert f"PHASE_DRAINED,64,{count}" in lines
    assert f"PHASE_COMPLETE,64,{count}" in lines
    assert storage.__exit__.call_count == 2 * (count + 1)
    assert calls["unpack"] == 2 * count
