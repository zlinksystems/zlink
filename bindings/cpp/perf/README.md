# C++ Binding Perf

C++ binding perf runners verify the hot path exposed by `bindings/cpp/include/zlink`.
They are benchmark and regression surfaces, not alternate public API contracts.

## Entry Points

- Single: `bindings/cpp/perf/run_benchmarks.sh`
- Multi: `bindings/cpp/perf/run_benchmarks_multi.sh`

Each entry point owns its suite directly:

- `run_benchmarks.sh` -> single runner
- `run_benchmarks_multi.sh` -> multi runner

The C++ perf runner is self-contained under `bindings/cpp/perf/` while
preserving the policy-compliant CLI exposed from the C++ perf directory.

Policy references:

- `doc/perf/PERF_POLICY.md`
- `doc/perf/PERF_SINGLE_TEST_POLICY.md`
- `doc/perf/PERF_MULTI_TEST_POLICY.md`

## Policy

- benchmark code must use the canonical C++ binding surface, not raw C helpers
  or transport-specific escape hatches
- non-blocking send paths must rely on the core-provided explicit send result
  contract rather than binding-layer `errno` heuristics
- benchmark helpers must not hide blocking send failures, silently retry, or add
  sleep-based synchronization
- any suspected `core` defect first needs a repository regression under
  `core/tests/`; perf code is a verification surface, not the place to mask the bug
- convenience paths are allowed only when they preserve the same payload shape
  and do not introduce hidden copies or allocations on the canonical hot path

## Single execution

The runner launches one process per pattern, transport, size, and run. A
single application thread owns both sockets and applies `SNDHWM=0` and
`RCVHWM=0` before bind and connect. Both sockets wait for `CONNECTION_READY`.
PUBSUB then waits for the subscription to settle.

The thread submits N messages and receives N messages. For request/reply it
submits N requests, receives and replies to all N on the replier, then
progresses N requester completions using the public completion poller. The
same loop runs during the warmup and the active window. An
in-progress batch finishes after the deadline. Throughput and latency include
only valid messages received or completed during the active window. Submit
backpressure fails the case immediately.

- `--duration N` / `PERF_SINGLE_DURATION_SECONDS` sets the active window in
  seconds (default 5).
- `--batch N` / `PERF_SINGLE_BATCH` overrides the batch size. See
  [the single test policy §1.1.3](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#113-묶음-크기와-측정-창)
  for warmup, batch defaults, and supported REQREP payload sizes.
- `PERF_SINGLE_SNDTIMEO_MS` and `PERF_SINGLE_RCVTIMEO_MS` must be at least 1 ms.
  Zero is a usage error under [the single test policy §7.2](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#72-hwmtimeout).
  RCVTIMEO bounds all receives after the active deadline, including the first
  receive of an in-progress batch and pending REQREP completions. Active
  receives wait without RCVTIMEO. PUBSUB may override RCVTIMEO with
  `PERF_SINGLE_PUBSUB_RCVTIMEO_MS`.
  The runner bounds each case with `PERF_SINGLE_TIMEOUT_SECONDS`.
  Requests use the [Core default request timeout](../../../core/doc/spec/core/socket/README.en.md#request-and-reply).
  Transport cooldown follows [the single test policy §7.1](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#71-phasetimeout).
- `--hwm` defaults to 0. `--hwm`, `--send-hwm`, `--recv-hwm`, `--buf`,
  `--sndbuf` and `--rcvbuf` are debug options gated by
  `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1`. The shared report records
  applied HWM values and the batch size for each socket. Use `--output PATH`
  to save a second copy.
- The measurement uses two application parts (payload with a 29-byte metric
  header and an empty tail). `--part-count 1` selects the single-part diagnostic.
- The default `PERF_IO_THREADS` is 1. An explicit value or `--io-threads` is a
  diagnostic override.

## Quick Start

Single patterns:

- `PAIR`
- `PUBSUB`
- `DEALER_DEALER`
- `DEALER_ROUTER`
- `DEALER_ROUTER_REQREP`
- `ROUTER_ROUTER`
- `ROUTER_ROUTER_REQREP`

Multi patterns:

- `DEALER_DEALER`
- `DEALER_ROUTER_SENDSEND` (`DEALER_ROUTER` alias)
- `DEALER_ROUTER_REQREP`
- `ROUTER_ROUTER_SENDSEND` (`ROUTER_ROUTER` alias)
- `ROUTER_ROUTER_REQREP`
- `PUBSUB`
- `STREAM`

```bash
# single smoke
bindings/cpp/perf/run_benchmarks.sh \
  --pattern ALL --transports tcp,inproc --msg-sizes 64,65536 --duration 1 --runs 1

# multi smoke
bindings/cpp/perf/run_benchmarks_multi.sh \
  --pattern ALL --msg-sizes 64 --reuse-build
```

## Result Paths

- `bindings/cpp/perf/results/single/report/`
- `bindings/cpp/perf/results/multi/report/`

Report files are generated automatically under `results/{single|multi}/report/`.
`--results-dir` changes the root directory and `--results-tag` appends a suffix
to the report filename.

## TLS Certs

TLS transport uses:

- `bindings/cpp/tests/certs/gen/server.crt`
- `bindings/cpp/tests/certs/gen/server.key`
- `bindings/cpp/tests/certs/gen/ca.crt`
