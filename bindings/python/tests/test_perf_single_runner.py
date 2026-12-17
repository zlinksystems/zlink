# SPDX-License-Identifier: MPL-2.0

import struct
from pathlib import Path
from types import SimpleNamespace

import pytest

import zlink


@pytest.fixture
def perf_common(monkeypatch):
    perf_dir = Path(__file__).resolve().parents[1] / "perf"
    monkeypatch.syspath_prepend(str(perf_dir))
    monkeypatch.syspath_prepend(str(perf_dir / "single"))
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


@pytest.fixture
def active_batch(perf_common, monkeypatch):
    def run(frames, part_count):
        monkeypatch.setattr(perf_common, "_MEASUREMENT_PART_COUNT", part_count)
        monkeypatch.setattr(perf_common, "benchmark_run_id", lambda: 7)
        monkeypatch.setattr(perf_common.time, "monotonic_ns", lambda: 102)
        args = SimpleNamespace(msg_size=64, batch=len(frames), finish_timeout_ms=17)
        frames = iter(frames)
        recorded = []

        def snapshot():
            recorded.append((sampler.count, list(sampler.samples)))

        def recv_into(storage, *, flags):
            snapshot()
            storage.parts = next(frames)
            return True

        def run_batch(measurement, pattern, batch):
            nonlocal sampler
            sampler = measurement.sampler
            batch(1, 1, 103)
            snapshot()

        sampler = None
        monkeypatch.setattr(perf_common.SingleMeasurement, "run", run_batch)
        perf_common.run_one_way(
            "PAIR", args, lambda parts: None, recv_into, SimpleNamespace(), SimpleNamespace(),
        )
        return recorded

    return run


@pytest.fixture
def active_payload(perf_common):
    from perf_metrics import stamp_payload

    return stamp_payload(bytearray(64), phase=1, run_id=7, seq=1, sent_ts_ns=100)


@pytest.mark.parametrize("part_count", [1, 2])
def test_one_way_reads_only_valid_sized_headers(
    perf_common,
    monkeypatch,
    active_batch,
    active_payload,
    part_count,
):
    header = Part(active_payload)
    short, long, tail = Part(b"s"), Part(active_payload + b"x"), Part(b"")
    suffix = (tail,) if part_count == 2 else ()
    unpack_from = perf_common._HEADER_UNPACK_FROM
    header_reads = []

    def read_header(data, offset):
        header_reads.append((data, offset))
        return unpack_from(data, offset)

    monkeypatch.setattr(perf_common, "_HEADER_UNPACK_FROM", read_header)
    assert active_batch(
        ((short, *suffix), (long, *suffix), (header, *suffix)),
        part_count,
    ) == [
        (0, []),
        (0, []),
        (0, []),
        (1, [2]),
    ]
    assert len(header_reads) == 1
    data, offset = header_reads[0]
    assert data is active_payload
    assert offset == 0
    assert (short.reads, long.reads, header.reads, tail.reads) == (0, 0, 0, 0)


def test_one_way_counts_valid_headers_with_repeated_sequence(active_batch, active_payload):
    payload = Part(active_payload)
    assert active_batch(((payload,), (payload,)), 1) == [(0, []), (1, [2]), (2, [2, 2])]


@pytest.mark.parametrize("field_format,offset,value", [
    ("<I", 0, 0), ("<B", 8, 2), ("<I", 9, 63), ("<I", 4, 9),
])
def test_batch_measurement_rejects_invalid_headers(
    active_batch, active_payload, field_format, offset, value,
):
    struct.pack_into(field_format, active_payload, offset, value)

    assert active_batch(((Part(active_payload),),), 1) == [(0, []), (0, [])]


@pytest.mark.parametrize(
    "shape", ["missing_tail", "nonempty_tail", "extra_part", "no_parts", "old_stop_token"],
)
def test_batch_measurement_discards_invalid_shape_and_counts_next_frame(active_batch, active_payload, shape):
    from perf_stop_token import STOP_TOKEN

    payload, tail = Part(active_payload), Part(b"")
    invalid_parts = {
        "missing_tail": (payload,),
        "nonempty_tail": (payload, Part(b"tail")),
        "extra_part": (payload, tail, tail),
        "no_parts": (),
        "old_stop_token": (Part(STOP_TOKEN),),
    }

    assert active_batch((invalid_parts[shape], (payload, tail)), 2) == [
        (0, []), (0, []), (1, [2]),
    ]


def test_batch_finishes_past_deadline_without_counting_late_messages(perf_common, monkeypatch):
    monkeypatch.setenv("PERF_SINGLE_RCVTIMEO_MS", "17")
    args = perf_common.parse_single_args(
        ["--msg-size", "64", "--batch", "4", "--duration", "0.001"], pattern="PAIR",
    )
    monkeypatch.setattr(perf_common, "_MEASUREMENT_PART_COUNT", 2)
    monkeypatch.setattr(perf_common, "SINGLE_WARMUP_MS", 1)
    now = 0
    monkeypatch.setattr(perf_common.time, "monotonic_ns", lambda: now * 100_000)
    results = []
    monkeypatch.setattr(perf_common, "print_result_lines", lambda *args: results.append(args))

    submitted = []
    arrivals = iter((7, 8, 9, 10, 19, 20, 71, 82))
    calls = []
    options = SimpleNamespace(receive_timeout_ms=-1)

    def submit(parts):
        calls.append("send")
        submitted.append(tuple(bytes(part) for part in parts))

    def recv_into(storage, *, flags):
        nonlocal now
        calls.append((flags, options.receive_timeout_ms))
        assert submitted
        if now in (19, 20, 71) and flags == zlink.RecvFlags.DONT_WAIT:
            return False
        storage.parts = tuple(Part(part) for part in submitted.pop(0))
        now = next(arrivals)
        return True

    perf_common.run_one_way("PAIR", args, submit, recv_into, SimpleNamespace(), options)

    block, drain = zlink.RecvFlags.NONE, zlink.RecvFlags.DONT_WAIT
    # perf_single_one_way.hpp:26–43 rounds 11.9 ms down to a socket timeout of 11 ms.
    assert calls == [
        "send", "send", "send", "send", (block, -1), (drain, -1), (drain, -1), (drain, -1),
        "send", "send", "send", "send", (block, -1), (drain, -1), (block, -1),
        (drain, -1), (block, 17), (drain, -1), (block, 11),
    ]
    assert not submitted
    assert options.receive_timeout_ms == -1
    assert len(results) == 1
    assert results[0][:3] == ("PAIR", "tcp", 64)
    assert results[0][3]["throughput"] == 1 / args.duration
    assert results[0][3]["latency"] == 0.9


@pytest.mark.parametrize("pattern,timeout_ms", [("PAIR", 17), ("PUBSUB", 29)])
@pytest.mark.parametrize("remaining_ms,queued", [(3, False), (0, False), (0, True)])
def test_first_receive_after_deadline_has_batch_timeout(
    perf_common, monkeypatch, pattern, timeout_ms, remaining_ms, queued,
):
    monkeypatch.setenv("PERF_SINGLE_RCVTIMEO_MS", "17")
    monkeypatch.setenv("PERF_SINGLE_PUBSUB_RCVTIMEO_MS", "29")
    args = perf_common.parse_single_args(["--msg-size", "64", "--batch", "1"], pattern=pattern)
    deadline_ns = 100
    now_ns = deadline_ns - 1
    monkeypatch.setattr(perf_common.time, "monotonic_ns", lambda: now_ns)
    monkeypatch.setattr(
        perf_common.SingleMeasurement, "run",
        lambda _measurement, _pattern, batch: batch(1, 1, deadline_ns),
    )
    options = SimpleNamespace(receive_timeout_ms=-1)
    calls = []

    def submit(parts):
        nonlocal now_ns
        now_ns = deadline_ns + (timeout_ms - remaining_ms) * 1_000_000

    def recv_into(storage, *, flags):
        calls.append((flags, options.receive_timeout_ms))
        if flags == zlink.RecvFlags.DONT_WAIT:
            return queued
        raise TimeoutError("receiver stalled")

    def run():
        perf_common.run_one_way(pattern, args, submit, recv_into, SimpleNamespace(), options)

    if queued:
        run()
    else:
        expected_error = "receiver stalled" if remaining_ms else "batch finish"
        with pytest.raises(TimeoutError, match=expected_error):
            run()
    expected_calls = [(zlink.RecvFlags.DONT_WAIT, -1)]
    if remaining_ms:
        expected_calls.append((zlink.RecvFlags.NONE, remaining_ms))
    assert calls == expected_calls
    assert options.receive_timeout_ms == -1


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
    assert perf_common.parse_single_args(["--batch", "2048"], pattern="PAIR").batch == 2048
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
    assert perf_common.parse_single_args([*args, "--batch", "2048"], **mode).batch == 2048
    with pytest.raises(SystemExit, match="2"):
        perf_common.parse_single_args(["--msg-size", "2048", "--batch", "2"], **mode)


@pytest.mark.parametrize("value", ["0", "-1"])
def test_child_rejects_nonpositive_io_threads(perf_common, monkeypatch, value):
    monkeypatch.setenv("PERF_IO_THREADS", value)
    with pytest.raises(ValueError, match="PERF_IO_THREADS must be greater than zero"):
        perf_common.perf_context()


@pytest.mark.parametrize("pattern,name", [
    ("PAIR", "PERF_SINGLE_SNDTIMEO_MS"),
    ("PAIR", "PERF_SINGLE_RCVTIMEO_MS"),
    ("PUBSUB", "PERF_SINGLE_PUBSUB_RCVTIMEO_MS"),
])
@pytest.mark.parametrize("value", ["0", "-1", "2147483648", "invalid"])
def test_child_rejects_invalid_socket_timeout(perf_common, monkeypatch, capsys, pattern, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(SystemExit, match="2"):
        perf_common.parse_single_args([], pattern=pattern)
    assert name in capsys.readouterr().err


def test_pubsub_inherits_receive_timeout_when_unset(perf_common, monkeypatch):
    monkeypatch.setenv("PERF_SINGLE_SNDTIMEO_MS", "1")
    monkeypatch.setenv("PERF_SINGLE_RCVTIMEO_MS", "1")
    monkeypatch.delenv("PERF_SINGLE_PUBSUB_RCVTIMEO_MS", raising=False)
    args = perf_common.parse_single_args([], pattern="PUBSUB")
    assert args.send_timeout_ms == args.finish_timeout_ms == 1


@pytest.mark.parametrize("pattern", ["PAIR", "DEALER_ROUTER_REQREP"])
def test_measurement_requires_valid_active_messages(perf_common, monkeypatch, pattern):
    args = SimpleNamespace(msg_size=64, batch=1, duration=0.001, transport="tcp")
    ticks = iter(value * 1_000_000 for value in (0, 0, 1, 1, 1, 2))
    monkeypatch.setattr(perf_common.time, "monotonic_ns", ticks.__next__)
    monkeypatch.setattr(perf_common, "SINGLE_WARMUP_MS", 1)
    phases = []
    measurement = perf_common.SingleMeasurement(args)

    def batch(phase, _sequence, _deadline_ns):
        phases.append(phase)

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
            assert sock.options.receive_timeout_ms == -1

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
    args = SimpleNamespace(transport="tcp", batch=466, send_timeout_ms=17)
    expected_rows = "".join(
        f"SOCKET_OPTIONS,{role},{readback[0]},{readback[1]},466\n"
        for role in ("sender", "receiver")
    )
    if should_fail:
        with pytest.raises(RuntimeError, match=r"expected single socket HWM \(0, 0\)"):
            perf_common.connect_pair(binder, connector, args, "test")
    else:
        perf_common.connect_pair(binder, connector, args, "test")
    assert capsys.readouterr().err == expected_rows
    assert calls == ["bind", "connect"]
