import io
import queue
from contextlib import nullcontext
from types import SimpleNamespace

import perf_multi_pubsub_client as client
from perf_metrics import HEADER_SIZE, new_payload, stamp_payload
from perf_multi_measurement import PHASE_ACTIVE, PHASE_LATENCY, PHASE_WARMUP


def test_pubsub_reports_received_latency_when_subscriber_falls_behind(monkeypatch, capsys):
    now = 1_000_000_000
    commands = queue.SimpleQueue()
    frames = queue.SimpleQueue()
    snapshots = []
    reads = []
    # 10 active receives give a target of 8/s. Only one paced sample arrives,
    # after the sample window closes. The settling frame is excluded.
    for _ in range(10):
        frames.put((PHASE_ACTIVE, 1_100_000_000, 1_200_000_000))
    frames.put((PHASE_ACTIVE, 0, 2_000_000_000))
    frames.put((PHASE_WARMUP, 2_499_999_999, 3_600_000_000))
    frames.put((PHASE_LATENCY, 2_500_000_000, 3_600_000_000))
    frames.put((PHASE_LATENCY, 0, 3_600_000_000))

    class Socket:
        def monitor_open(self, *_):
            return nullcontext()

        def set_subscription(self, *_):
            pass

        def connect(self, *_):
            pass

        def close(self):
            pass

    class Poller:
        def add_socket(self, *_):
            pass

    class Message(SimpleNamespace):
        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

    class Part:
        def __init__(self, payload):
            self.payload = payload

        def __len__(self):
            return len(self.payload)

        @property
        def data(self):
            snapshots.append(len(self))
            return self.payload

        def read_into(self, buffer):
            reads.append(len(buffer))
            buffer[:] = self.payload[:len(buffer)]
            return len(buffer)

    def receive(*_, **__):
        nonlocal now
        if frames.empty():
            return None
        phase, sent, now = frames.get_nowait()
        if sent == 0:
            commands.put((f"PHASE_DONE,64,{phase}", now / 1e9))
        payload = stamp_payload(new_payload(64), phase, run_id=1, sent_ts_ns=sent)
        return Message(
            topic=client.TOPIC, routing_id=None, parts=[Part(payload)],
            marker=sent == 0,
        )

    monkeypatch.setenv("PERF_MULTI_LATENCY_DURATION_SECONDS", "1")
    monkeypatch.setattr(client.sys, "stdin", io.StringIO("START,64\n"))
    monkeypatch.setattr(client.time, "monotonic_ns", lambda: now)
    monkeypatch.setattr(client.time, "monotonic", lambda: now / 1e9)
    monkeypatch.setattr(client, "parse_client_args", lambda *_a, **_kw: SimpleNamespace(
        clients=1, msg_size=64, endpoint="tcp://fake", transport="tcp", duration=1,
    ))
    monkeypatch.setattr(client, "benchmark_run_id", lambda: 1)
    monkeypatch.setattr(client, "perf_client_context", lambda: nullcontext(
        SimpleNamespace(recalculate_auto_hwm=lambda: None)
    ))
    monkeypatch.setattr(client, "zlink", SimpleNamespace(
        create_sub_socket=lambda _: Socket(),
        create_topic_message=object,
        create_poller=lambda: nullcontext(Poller()),
        create_poll_events=lambda _: SimpleNamespace(slot=lambda _: 0, revents=lambda _: 1),
        MonitorEventMask=SimpleNamespace(CONNECTION_READY=1),
        PollEventFlag=SimpleNamespace(POLLIN=1),
    ))
    for name in ("apply_multi_socket_options", "configure_multi_tls_client",
                 "wait_monitor_event", "print_multi_auto_hwm_detail"):
        monkeypatch.setattr(client, name, lambda *_a, **_kw: None)
    monkeypatch.setattr(client, "phase_commands", lambda: commands)
    monkeypatch.setattr(client, "measurement_part_count", lambda: 1)
    monkeypatch.setattr(client, "received_has_stop_token", lambda message: message.marker)
    monkeypatch.setattr(client, "safe_poll", lambda *_: 1)

    # Deliver at most through the current phase's marker on each poll.
    def recv(*args, **kwargs):
        if not commands.empty():
            return None
        return receive(*args, **kwargs)

    monkeypatch.setattr(client, "recv_nonblocking", recv)
    client.main(["fake"])
    lines = capsys.readouterr().out.splitlines()
    assert "PHASE_COMPLETE,64,1" in lines
    for metric in ("latency", "latency_p95", "latency_p99"):
        assert f"RESULT,current,PUBSUB,tcp,64,{metric},1100.000000" in lines
    assert snapshots == []
    assert reads == [HEADER_SIZE] * 12


def test_empty_multi_latency_preserves_active_metrics():
    from perf_multi_common import LatencySampler, result_metrics

    sampler = LatencySampler()
    metrics = result_metrics(count=10, msg_size=64, elapsed_s=1, latency_sampler=sampler)
    assert metrics["throughput"] == 10
    assert metrics["bandwidth"] == 0.00064
    for metric in ("latency", "latency_p95", "latency_p99"):
        assert metrics[metric] == "invalid:no_latency_samples"
    timeout = result_metrics(
        count=10, msg_size=64, elapsed_s=1, latency_sampler=sampler, paced_drained=False
    )
    assert timeout["latency"] == "invalid:paced_drain_timeout"
    sampler.add(0)
    measured = result_metrics(count=10, msg_size=64, elapsed_s=1, latency_sampler=sampler)
    assert measured["latency"] == 0


def test_pubsub_retry_keeps_first_stamp_across_settling_boundary(monkeypatch):
    import errno
    from unittest.mock import MagicMock

    import perf_multi_pubsub_server as server
    from perf_multi_measurement import metric_header

    class Backpressure(Exception):
        internal_errno = errno.EAGAIN

    now = 1_000_000_000
    commands = queue.SimpleQueue()
    attempts = []
    publisher = MagicMock()

    def publish(*parts):
        nonlocal now
        header = metric_header(parts[0], 64, 1)
        submission = MagicMock()
        if header[0] == PHASE_ACTIVE:
            now += 1_000_000_000
        else:
            attempts.append(header)
            if len(attempts) == 1:
                submission.flags.return_value.submit.side_effect = Backpressure()
            else:
                now += 1_500_000_000
        return submission

    def writable(*_):
        nonlocal now
        now += 600_000_000
        return 1

    def stop(*_):
        if attempts:
            commands.put(("PHASE_COMPLETE,64,0", now / 1e9))

    publisher.publish.return_value.messages.side_effect = publish
    monkeypatch.setattr(server, "zlink", SimpleNamespace(
        create_pub_socket=lambda _: nullcontext(publisher),
        create_poller=lambda: nullcontext(MagicMock()),
        create_poll_events=lambda _: object(),
        PollEventFlag=SimpleNamespace(POLLOUT=1),
        SendFlags=SimpleNamespace(DONT_WAIT=1),
        SubmitError=Backpressure,
    ))
    monkeypatch.setattr(server, "parse_server_args", lambda _: SimpleNamespace(
        msg_size=64, duration=1, transport="tcp",
    ))
    monkeypatch.setenv("PERF_MULTI_LATENCY_DURATION_SECONDS", "1")
    monkeypatch.setattr(server, "time", SimpleNamespace(
        monotonic=lambda: now / 1e9, monotonic_ns=lambda: now,
    ))
    monkeypatch.setattr(server.sys, "stdin", io.StringIO("START,64\n"))
    monkeypatch.setattr(server, "perf_server_context", lambda: nullcontext(MagicMock()))
    monkeypatch.setattr(server, "benchmark_run_id", lambda: 1)
    monkeypatch.setattr(server, "benchmark_endpoint", lambda *_: "tcp://fake")
    monkeypatch.setattr(server, "read_phase_count", lambda *_: 10)
    monkeypatch.setattr(server, "phase_commands", lambda: commands)
    monkeypatch.setattr(server, "safe_poll", writable)
    monkeypatch.setattr(server, "send_phase_stop", stop)
    for name in ("configure_multi_tls_server", "apply_multi_socket_options", "print_multi_auto_hwm_detail"):
        monkeypatch.setattr(server, name, lambda *_: None)
    server.main(["fake"])
    assert len(attempts) == 2
    assert attempts[0][0] == PHASE_WARMUP
    assert attempts[1] == attempts[0]
