from types import SimpleNamespace

import run_benchmarks as runner


def test_clients_and_stream_threads(monkeypatch):
    monkeypatch.setenv("PERF_MULTI_DEFAULT_STREAM_CLIENTS", "7")
    monkeypatch.setenv("PERF_MULTI_DEFAULT_CLIENTS", "8")
    monkeypatch.setenv("PERF_MULTI_STREAM_SERVER_IO_THREADS", "3")
    monkeypatch.setenv("PERF_IO_THREADS", "2")
    for pattern in ("STREAM", "PUBSUB"):
        assert runner._clients_for_pattern(pattern, None) == "100"
    args = SimpleNamespace(server_io_threads=None, client_io_threads=None, io_threads=None)
    assert runner._effective_role_io_threads(args, "server", "STREAM").split()[0] == "3"
    assert runner._effective_role_io_threads(args, "server", "PUBSUB").split()[0] == "2"


def test_raw_completion_is_independent_of_shutdown():
    assert runner._stream_completion_wait_ms({}) == "500"
    assert runner._stream_completion_wait_ms({"PERF_MULTI_STREAM_COMPLETION_WAIT_MS": "81"}) == "81"
