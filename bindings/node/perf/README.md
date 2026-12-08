# Node Perf

Node perf exposes in-repo single and multi runners for the aligned binding
surface. The authoritative policy contract remains:

- [`bindings/doc/spec/README.en.md`](../../doc/spec/README.en.md)
- [`doc/perf/PERF_POLICY.md`](../../../doc/perf/PERF_POLICY.md)
- [`doc/perf/PERF_SINGLE_TEST_POLICY.md`](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md)
- [`doc/perf/PERF_MULTI_TEST_POLICY.md`](../../../doc/perf/PERF_MULTI_TEST_POLICY.md)

Available entrypoints:

- `./perf/run_benchmarks.sh`
- `./perf/run_benchmarks_multi.sh`
- `./perf/single/run_benchmarks.sh`
- `./perf/multi/run_benchmarks.sh`

Current implemented scope:

- single patterns:
  - `PAIR`
  - `PUBSUB`
  - `DEALER_DEALER`
  - `DEALER_ROUTER`
  - `ROUTER_ROUTER`
  - `DEALER_ROUTER_REQREP`
  - `ROUTER_ROUTER_REQREP`
- multi patterns:
  - `DEALER_DEALER`
  - `DEALER_ROUTER_SENDSEND`
  - `DEALER_ROUTER_REQREP`
  - `ROUTER_ROUTER_SENDSEND`
  - `ROUTER_ROUTER_REQREP`
  - `PUBSUB`
  - `STREAM`

## Single

Each pattern, transport, message size, and repetition runs in its own Node
process. The main thread owns both sockets. After `CONNECTION_READY` and the
PUBSUB settle, it runs the same batch loop during warmup and the active window. Every batch submits N sends before receiving N messages. Request/reply
batches submit N requests, receive and reply to all N on the replier, then
complete all N replies on the requester. The active window defaults to five
seconds. The last batch finishes even when its remaining messages fall outside
the window. Only valid messages received or completed within the active window
contribute to the five RESULT metrics. Latency is a reference value.
Receives and requester completion waits that start during warmup or active
measurement wait indefinitely. `PERF_SINGLE_RCVTIMEO_MS` bounds receive waits
that start after the active deadline, including the first receive of an
in-progress batch and requester completion waits. These waits share a budget
that ends at the active deadline plus the receive timeout. After the deadline,
the receiver first tries a nonblocking receive, even with no wait budget left.
The requester also polls once without waiting before timing out at the budget
limit.
`PERF_SINGLE_PUBSUB_RCVTIMEO_MS` can override that budget for PUBSUB.
Send and receive timeout
overrides must be positive integers. Their defaults are defined in the
[single test policy (§7.2)](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#72-hwmtimeout).
Requests use the [Core request timeout default](../../../core/doc/spec/core/socket/README.en.md#request-and-reply).
`PERF_SINGLE_TIMEOUT_SECONDS` bounds the child process.

```bash
./perf/single/run_benchmarks.sh --pattern PAIR --transports tcp,inproc --msg-sizes 64,65536 --duration 1 --runs 1
```

Both sockets use `SNDHWM=0` and `RCVHWM=0` by default. A backpressured
submission fails the case. The single runner uses `python3` and the repository's
shared report renderer. `## Socket Options` records each socket's applied HWM
values and batch size for each case and repetition. Windows defaults omit IPC.
An explicit Windows IPC request is marked SKIP. The shared renderer fails a
run with no valid measured case.

The single test policy specifies the warmup, one-way and request/reply batch
sizes, supported request/reply message sizes, and transport cooldown.
[Batch size and measurement window (§1.1.3)](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#113-묶음-크기와-측정-창),
[Phase and timeout settings (§7.1)](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#71-phasetimeout).

- `--batch N` overrides the batch size for both pattern types and takes
  precedence over `PERF_SINGLE_BATCH`. `--duration N` takes precedence over
  `PERF_SINGLE_DURATION_SECONDS`.
- `--hwm`, `--send-hwm`, `--recv-hwm`, `--buf`, `--sndbuf`, and `--rcvbuf`
  are diagnostic options gated by `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1`.
  Node supports the HWM options. Nonnegative OS socket buffer overrides fail
  explicitly because the public Node binding has no socket buffer setters.
- `--part-count 1` selects the direct-send diagnostic. The default wire payload
  has two parts, with an empty second part.
- `--core-version VERSION` selects a Core release. The runner otherwise defaults
  to the workspace Core. Use `--reuse-build` to reuse the Node build artifacts.

## Multi
- `STREAM` uses the Node public API server with the shared core
  `perf_stream_client` client required by the multi-suite policy. The Node
  runner passes `--completion-wait-ms` to that client from
  `PERF_MULTI_STREAM_COMPLETION_WAIT_MS`, then `PERF_STREAM_COMPLETION_WAIT_MS`,
  and otherwise uses `2000` ms so in-flight replies after the active window are
  counted without the instability seen with longer waits.
- For `STREAM` over `ws` and `wss`, the Node runner caps the shared
  stream client fanout at `1000` by default. Override it with
  `PERF_MULTI_STREAM_NON_TCP_CLIENTS_MAX` or `PERF_STREAM_NON_TCP_CLIENTS_MAX`
  when a run intentionally needs higher non-TCP concurrency.
Result files are written under:

- `perf/results/single/report/`
- `perf/results/multi/report/`

The runners emit official-style `RESULT,current,...` lines and keep the pattern
hot path inside each benchmark file.
