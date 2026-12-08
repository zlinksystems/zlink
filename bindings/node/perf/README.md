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
PUBSUB settle, it runs the same batch loop for 1000 ms of warmup and the active
window. Every batch submits N sends before receiving N messages. Request/reply
batches submit N requests, receive and reply to all N on the replier, then
complete all N replies on the requester. The active window defaults to five
seconds. The last batch finishes even when its remaining messages fall outside
the window. Only valid messages received or completed within the active window
contribute to the five RESULT metrics. Latency is a reference value. Each
request completion is bounded by the requester's `RCVTIMEO`
(`PERF_SINGLE_RCVTIMEO_MS`, default 200 ms).

```bash
./perf/single/run_benchmarks.sh --pattern PAIR --transports tcp,inproc --msg-sizes 64,65536 --duration 1 --runs 1
```

Both sockets use `SNDHWM=0` and `RCVHWM=0` by default. A backpressured
submission fails the case. The report records both sockets' applied HWM
values and the actual batch size for each case in `## Socket Options`.

One-way patterns default to `N = min(1024, max(1, floor(4 MiB / message_size)))`.
Request/reply patterns support the message sizes in this table.

| Message size (B) | Default REQREP batch size |
|-----------------:|--------------------------:|
|               64 |                      1024 |
|              256 |                      1024 |
|             1024 |                      1024 |
|             4096 |                       466 |
|            16384 |                         7 |
|            65536 |                         1 |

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
- The shell launcher uses GNU `timeout` (`timeout` or `gtimeout`) to enforce
  the case deadline.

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
