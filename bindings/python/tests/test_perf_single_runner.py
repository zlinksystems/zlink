# SPDX-License-Identifier: MPL-2.0

from pathlib import Path
from types import SimpleNamespace

import pytest

import zlink


@pytest.fixture
def perf_common(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "perf" / "single"))
    import perf_common

    return perf_common


class Part:
    def __init__(self, data):
        self.data = data
        self.reads = 0

    def __len__(self):
        return len(self.data)

    def read_into(self, buffer):
        self.reads += 1
        count = min(len(buffer), len(self.data))
        buffer[:count] = self.data[:count]
        return count


@pytest.mark.parametrize("part_count", [1, 2])
def test_one_way_reads_only_valid_sized_headers(perf_common, monkeypatch, part_count):
    monkeypatch.setattr(perf_common, "_MEASUREMENT_PART_COUNT", part_count)
    measurement = perf_common.SingleMeasurement(SimpleNamespace(msg_size=64))
    payload = perf_common.stamp_payload(
        measurement.payload, phase=1, run_id=measurement.run_id, seq=1, sent_ts_ns=100
    )
    header, short, tail = Part(payload), Part(b"s"), Part(b"")
    suffix = (tail,) if part_count == 2 else ()

    assert not measurement.record((short, *suffix), 101, 102)
    assert measurement.record((header, *suffix), 101, 102)
    assert (short.reads, header.reads, tail.reads) == (0, 1, 0)
    assert measurement.sampler.samples == [1]


def test_batch_finishes_past_deadline_without_counting_late_messages(perf_common, monkeypatch):
    args = SimpleNamespace(msg_size=64, batch=3, duration=1e-8, transport="tcp")
    monkeypatch.setattr(perf_common, "_MEASUREMENT_PART_COUNT", 2)
    monkeypatch.setattr(perf_common, "WARMUP_NS", 10)
    now = 0
    monkeypatch.setattr(perf_common.time, "monotonic_ns", lambda: now)
    results = []
    monkeypatch.setattr(perf_common, "print_result_lines", lambda *args: results.append(args))

    submitted = []
    arrivals = iter((8, 9, 10, 19, 20, 21))
    calls = []
    failed_drain = False

    def submit(parts):
        calls.append("send")
        submitted.append(tuple(bytes(part) for part in parts))

    def recv_into(storage, *, flags):
        nonlocal now, failed_drain
        calls.append(flags)
        assert submitted
        if len(submitted) == 2 and flags == zlink.RecvFlags.DONT_WAIT and not failed_drain:
            failed_drain = True
            return False
        storage.parts = tuple(Part(part) for part in submitted.pop(0))
        now = next(arrivals)
        return True

    perf_common.run_one_way("PAIR", args, submit, recv_into, SimpleNamespace(parts=()))

    block, drain = zlink.RecvFlags.NONE, zlink.RecvFlags.DONT_WAIT
    assert calls == [
        "send", "send", "send", block, drain, block, drain,
        "send", "send", "send", block, drain, drain,
    ]
    assert not submitted
    assert len(results) == 1
    assert results[0][:3] == ("PAIR", "tcp", 64)
    assert results[0][3]["throughput"] == 1 / args.duration
    assert results[0][3]["latency"] == 9 / 1_000_000


@pytest.mark.parametrize(
    "size,batch", [(29, 1024), (4096, 1024), (16384, 256), (65536, 64), (4_194_305, 1)]
)
def test_default_batch_policy(perf_common, monkeypatch, size, batch):
    monkeypatch.delenv("PERF_SINGLE_BATCH", raising=False)
    args = perf_common.parse_single_args(["--msg-size", str(size)], pattern="PAIR")
    assert args.batch == batch


def test_batch_cli_overrides_environment(perf_common, monkeypatch):
    monkeypatch.setenv("PERF_SINGLE_BATCH", "7")
    assert perf_common.parse_single_args([], pattern="PAIR").batch == 7
    assert perf_common.parse_single_args(["--batch", "2"], pattern="PAIR").batch == 2
    with pytest.raises(SystemExit):
        perf_common.parse_single_args(["--batch", "0"], pattern="PAIR")


@pytest.mark.parametrize("size,batch", [
    (64, 1024), (256, 1024), (1024, 1024), (4096, 466), (16384, 7), (65536, 1),
])
def test_reqrep_default_batch_policy(perf_common, monkeypatch, size, batch):
    monkeypatch.delenv("PERF_SINGLE_BATCH", raising=False)
    args = perf_common.parse_single_args(
        ["--msg-size", str(size)], pattern="DEALER_ROUTER_REQREP", reqrep=True,
    )
    assert args.batch == batch


def test_reqrep_batch_override_and_unknown_size(perf_common, monkeypatch):
    monkeypatch.setenv("PERF_SINGLE_BATCH", "7")
    args = ["--msg-size", "4096"]
    mode = {"pattern": "ROUTER_ROUTER_REQREP", "reqrep": True}
    assert perf_common.parse_single_args(args, **mode).batch == 7
    assert perf_common.parse_single_args([*args, "--batch", "2"], **mode).batch == 2
    with pytest.raises(SystemExit, match="2"):
        perf_common.parse_single_args(["--msg-size", "2048", "--batch", "2"], **mode)


@pytest.mark.parametrize("value", ["0", "-1"])
def test_child_rejects_nonpositive_io_threads(perf_common, monkeypatch, value):
    monkeypatch.setenv("PERF_IO_THREADS", value)
    with pytest.raises(ValueError, match="PERF_IO_THREADS must be greater than zero"):
        perf_common.perf_context()


@pytest.mark.parametrize("pubsub,name", [
    (False, "PERF_SINGLE_RCVTIMEO_MS"), (True, "PERF_SINGLE_PUBSUB_RCVTIMEO_MS"),
])
@pytest.mark.parametrize("value", ["0", "-1", "2147483648"])
def test_rejects_invalid_receive_timeout(perf_common, monkeypatch, pubsub, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ValueError, match=name):
        perf_common.resolve_single_recv_timeout_ms(pubsub=pubsub)


@pytest.mark.parametrize("pattern", ["PAIR", "DEALER_ROUTER_REQREP"])
def test_measurement_requires_valid_active_messages(perf_common, monkeypatch, pattern):
    args = SimpleNamespace(msg_size=64, batch=1, duration=1e-8, transport="tcp")
    monkeypatch.setattr(perf_common.time, "monotonic_ns", iter((0, 0, 10, 10, 10, 20)).__next__)
    monkeypatch.setattr(perf_common, "WARMUP_NS", 10)
    phases = []
    measurement = perf_common.SingleMeasurement(args)

    def batch(phase, _sequence, deadline_ns):
        phases.append(phase)
        assert not measurement.record((), deadline_ns - 1, deadline_ns)

    with pytest.raises(RuntimeError, match=f"{pattern} benchmark did not receive any active message"):
        measurement.run(pattern, batch)
    assert phases == [0, 1]


@pytest.mark.parametrize("readback,manual,should_fail", [
    ((0, 0), False, False),
    ((2, 3), False, True),
    ((2, 3), True, False),
])
def test_connect_pair_sets_both_hwms_before_bind_and_connect(
    perf_common, monkeypatch, capsys, readback, manual, should_fail,
):
    from contextlib import nullcontext
    from unittest.mock import Mock

    monkeypatch.setenv("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES", "1" if manual else "0")
    monkeypatch.setenv("PERF_SINGLE_SNDHWM", "2")
    monkeypatch.setenv("PERF_SINGLE_RCVHWM", "3")
    for name in ("PERF_SINGLE_SNDBUF", "PERF_SINGLE_RCVBUF", "PERF_SINGLE_RCVTIMEO_MS"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(perf_common, "configure_tls_server", Mock())
    monkeypatch.setattr(perf_common, "configure_tls_client", Mock())
    monkeypatch.setattr(perf_common, "_wait_connection_ready", Mock())
    monkeypatch.setattr(perf_common, "transport_endpoint", Mock(return_value="tcp://endpoint"))

    binder = Mock(options=SimpleNamespace(), monitor_open=Mock(return_value=nullcontext()))
    connector = Mock(options=SimpleNamespace(), monitor_open=Mock(return_value=nullcontext()))
    expected = (2, 3) if manual else (0, 0)
    calls = []

    def check_setup(endpoint):
        assert endpoint == "tcp://endpoint"
        for sock in (binder, connector):
            assert (sock.options.send_high_water_mark, sock.options.receive_high_water_mark) == expected

    def bind(endpoint):
        check_setup(endpoint)
        calls.append("bind")

    def connect(endpoint):
        check_setup(endpoint)
        calls.append("connect")
        for sock in (binder, connector):
            sock.options.send_high_water_mark, sock.options.receive_high_water_mark = readback

    binder.bind.side_effect = bind
    connector.connect.side_effect = connect
    args = SimpleNamespace(transport="tcp", batch=466)
    if should_fail:
        with pytest.raises(RuntimeError, match=r"expected single socket HWM \(0, 0\)"):
            perf_common.connect_pair(binder, connector, args, "test")
        assert capsys.readouterr().err == ""
    else:
        perf_common.connect_pair(binder, connector, args, "test")
        assert capsys.readouterr().err == f"SOCKET_OPTIONS,{readback[0]},{readback[1]},466\n"
    assert calls == ["bind", "connect"]
