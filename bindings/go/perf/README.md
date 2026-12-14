# Go performance benchmarks

The `bindings/go/perf` module uses the local Go binding through `replace`.
From the repository root, build and test both suites with the following commands.

```sh
go -C bindings/go/perf build ./...
go -C bindings/go/perf test ./...
```

The single and multi suites have separate runners and use the same public
pattern names. Run the multi suite with `run_benchmarks_multi.sh` and the
single suite with `run_benchmarks.sh`.

## Single

Each pattern, transport, message size, and run starts a fresh benchmark
process. One goroutine locks to its OS thread and owns both sockets. Both
sockets use `SNDHWM=0` and `RCVHWM=0` before bind or connect. A rejected
submission fails the case.

After both connection-ready events and the PUBSUB settle where applicable,
the benchmark warms up using the same batches as in the active window.
A batch sends N messages and receives N messages. For request-reply, it
submits N requests, receives and replies to them on the replier, then
processes N requester completions on that same thread. The benchmark finishes
the last batch and counts only valid messages received or requests completed
before the active deadline. Latency includes time spent waiting within a batch.

`--duration N` overrides `PERF_SINGLE_DURATION_SECONDS` (default 5 seconds).
Set `PERF_GO_CGO_PHASES=1` to print `runtime.NumCgoCall` deltas for setup, warmup, active, drain, and teardown; this diagnostic is off by default.
`--batch N` overrides `PERF_SINGLE_BATCH`. See the
[single test policy §1.1.3](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#113-묶음-크기와-측정-창)
for warmup, the one-way and REQREP defaults, and supported REQREP sizes.

The default application message is two parts, the payload with a 29-byte
header and an empty tail. `--part-count 1` selects a direct-send diagnostic.
Messages with an invalid part count, nonempty tail, payload length, or header
are excluded from the measurements. A case with no valid active messages fails.

`--hwm` defaults to zero. With `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1`,
`--hwm` or `PERF_SINGLE_HWM` sets the debug fallback. `--send-hwm` and
`--recv-hwm` (or `PERF_SINGLE_SNDHWM` and `PERF_SINGLE_RCVHWM`) override their
respective directions. The Go binding exposes no public OS socket buffer
setter. Enabled buffer diagnostics requesting a value other than the default
`-1` fail with an error. Reports include the applied HWM of both sockets and
the actual batch size in **Socket Options**. The shared single renderer reads
the binary's `SOCKET_OPTIONS` lines for the sender and receiver.

`PERF_SINGLE_SNDTIMEO_MS`, `PERF_SINGLE_RCVTIMEO_MS` and
`PERF_SINGLE_PUBSUB_RCVTIMEO_MS` accept positive integers in milliseconds.
A zero value is a usage error. See
[single test policy §7.2](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#72-hwmtimeout)
for the defaults. The first receive during warmup or active blocks
indefinitely. Within a batch, later receives try a nonblocking drain first and
block only when no message is ready. After the active deadline, every receive
tries the nonblocking drain first, even when the wait budget is exhausted.
Blocking receives can use only the time remaining until the deadline plus
RCVTIMEO.
REQREP uses the [Core request timeout default](../../../core/doc/spec/core/socket/README.en.md#request-and-reply).
The requester polls for queued completions even when the finish budget is
exhausted. On Windows, IPC is excluded from the default transport list.
Explicitly requested Windows IPC cases are recorded as skips. The shared
renderer requires at least one measured case for a complete report, including
smoke runs.
`PERF_SINGLE_PUBSUB_RCVTIMEO_MS` inherits the receive timeout and
`PERF_SINGLE_PUBSUB_READY_SETTLE_MS` defaults to 1,000 ms. The runner uses a
per-case timeout of `max(30, duration*6+15)` seconds, overridable with
`PERF_SINGLE_TIMEOUT_SECONDS`. The
[single test policy §7.1](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#71-phasetimeout)
defines `PERF_TRANSPORT_TRANSITION_MS` and the minimum wait for ws or wss
followed by inproc. The Core I/O thread default is one.
`--io-threads` and `PERF_IO_THREADS` select a diagnostic value.

```sh
bindings/go/perf/run_benchmarks.sh --pattern ALL --transports tcp,inproc \
  --msg-sizes 64,65536 --duration 1 --runs 1
```

## Multi

The multi runner accepts `--latency-duration N` or
`PERF_MULTI_LATENCY_DURATION_SECONDS` to set the latency window in positive
whole seconds. It defaults to the effective `--duration`. Set the monitor queue
high-water mark in bytes with `--monitor-hwm-bytes BYTES` or
`PERF_MULTI_MONITOR_HWM_BYTES` (default 4,096,000 bytes). Command-line values
override the environment.

Supported multi patterns:

- `DEALER_DEALER`
- `DEALER_ROUTER_SENDSEND` (`DEALER_ROUTER` input alias)
- `DEALER_ROUTER_REQREP`
- `ROUTER_ROUTER_SENDSEND` (`ROUTER_ROUTER` input alias)
- `ROUTER_ROUTER_REQREP`
- `PUBSUB`
- `STREAM`

`PERF_MULTI_*` environment variables and `perf_multi_*` artifact names retain
the multi prefix because they identify the suite rather than a pattern name.
