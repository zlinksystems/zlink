# Java PERF

Policy-aligned perf suite for `bindings/java`.

This tree is the official Java binding performance surface. It must stay aligned
with:

- `bindings/README.md` perf policy
- `doc/perf/PERF_POLICY.md`
- `doc/perf/PERF_SINGLE_TEST_POLICY.md`
- `doc/perf/PERF_MULTI_TEST_POLICY.md`

The goal is to measure binding-layer cost with comparable messaging scenarios,
not to provide demo code or hide the hot path behind a complex harness.

## Policy Summary

- One-way patterns receive through the public recv APIs.
- `--recv` is not part of the supported wrapper surface.
- Unsupported recv-mode requests fail immediately. Silent skip or fallback is
  not allowed.
- `--runs` is supported on both suites and reports median metrics per
  pattern/transport/size configuration.
- Perf hot paths must keep the messaging loop visible in each pattern file.
- Perf runners must not turn slow fallback paths into the canonical measurement
  path.
- Reports are written under `perf/results/{single,multi}/report/` with
  `Effective Options`, markdown tables, `RESULT,...` lines, and `Completion`
  sections so the executed options are traceable from the saved artifact.

## Entrypoints

- `perf/run_benchmarks.sh` or `perf/single/run_benchmarks.sh`
- `perf/run_benchmarks_multi.sh` or `perf/multi/run_benchmarks.sh`

Each suite builds and runs the Java binding perf entrypoints directly. There is
no shared cross-binding runner, except for the policy-mandated `STREAM`
raw client from `bindings/c/perf/common/streamclient`.

## Layout

- `perf/common/` shared Java perf utility
- `perf/single/Zlink.BindingBench/` single-suite sources
- `perf/multi/Zlink.BindingBench.Multi/` multi-suite sources
- `perf/results/single/report/`
- `perf/results/multi/report/`

The runnable Gradle subprojects are:

- `:perf-single`
- `:perf-multi`

## Patterns

The single suite runs seven patterns.

- `PAIR`
- `PUBSUB`
- `DEALER_DEALER`
- `DEALER_ROUTER`
- `ROUTER_ROUTER`
- `DEALER_ROUTER_REQREP`
- `ROUTER_ROUTER_REQREP`

Multi suite pattern files:

- `DEALER_DEALER`
- `DEALER_ROUTER`, `DEALER_ROUTER_SENDSEND`, `DEALER_ROUTER_REQREP`
- `ROUTER_ROUTER`, `ROUTER_ROUTER_SENDSEND`, `ROUTER_ROUTER_REQREP`
- `PUBSUB`
- `STREAM`

Pattern sources show the public messaging operations. The shared single code
owns batch timing and aggregation.

## Verification

Normal verification should use the wrapper scripts because they enforce the
policy-supported modes and save the measured output in the documented format.

- Multi: recv-only receive path
- Multi STREAM uses the shared core stream client path required by policy.
- Both suites print the same report body to stdout and to the saved report file.
- Multi uses server/client context I/O threads `4` by default, matching the C
  multi policy. Override only with the documented `--io-threads`,
  `--server-io-threads`, or `--client-io-threads` options.
- Multi benchmark contexts set each size case as `autoHwmMessageUnitBytes` and then
  call context auto-HWM recalculation before active measurement. The value is
  the HWM planning unit, not a payload size limit.

## Single suite

The runner starts a fresh JVM for each pattern, transport, size, and run. One
application thread owns both sockets and progresses all messaging. Both
sockets use `SNDHWM=0` and `RCVHWM=0` before bind or connect. Backpressured
submissions fail the case.

After `CONNECTION_READY` and the PUBSUB settle period, the case uses the
warmup window in [the single test policy §1.1.3][single-batch-policy].
The same send-and-receive batch then repeats during the active
window. Each batch sends N messages, then receives N messages. For request/reply
the requester submits N requests, the replier receives and replies to N requests,
and the requester completes N replies on the same thread. The last batch
finishes even if the active deadline passes. Only valid messages received, or
valid replies completed, within the active window count toward throughput
and latency. Latency is a reference value.

| Setting | CLI or environment | Default |
|---|---|---|
| Batch size | `--batch N`, `PERF_SINGLE_BATCH` | [Single test policy §1.1.3][single-batch-policy] |
| Active duration | `--duration N`, `PERF_SINGLE_DURATION_SECONDS` | 5 seconds |
| Case timeout | `PERF_SINGLE_TIMEOUT_SECONDS` | `max(30, duration * 6 + 15)` seconds |
| Context I/O threads | `--io-threads N`, `PERF_IO_THREADS` | 1 |
| Application parts | `--part-count N`, `PERF_PART_COUNT` | 2, payload and empty tail |
| Send and receive timeouts | `--sndtimeo N`, `--rcvtimeo N`, `PERF_SINGLE_SNDTIMEO_MS`, `PERF_SINGLE_RCVTIMEO_MS` | 200 ms each |
| PUBSUB receive timeout | `PERF_SINGLE_PUBSUB_RCVTIMEO_MS` | `PERF_SINGLE_RCVTIMEO_MS` |
| PUBSUB no-drop publishing | `PERF_SINGLE_PUBSUB_XPUB_NODROP` | Enabled |
| PUBSUB settle | `PERF_SINGLE_PUBSUB_READY_SETTLE_MS` | 1,000 ms |
| Transport transition | `PERF_TRANSPORT_TRANSITION_MS` | [Single test policy §7.1][single-timeout-policy] |
| Latency sample cap | `PERF_SINGLE_LATENCY_SAMPLE_CAP` | 1,000,000 |

Both REQREP patterns accept only the payload sizes listed in
[the single test policy §1.1.3][single-batch-policy]. For supported sizes,
`--batch N` takes priority over `PERF_SINGLE_BATCH`. Explicit batch or I/O
thread settings and `--part-count 1` are diagnostic settings.

Send and receive timeouts must be at least 1 ms. The batch finish budget ends
at the active deadline plus the receive timeout. All remaining receives,
including request receives and reply completion in REQREP, share that budget.
Receives that start during the active window wait indefinitely.
The runner's case timeout bounds a stalled case.
Requests use [Core's default request timeout][core-request-timeout].
For PUBSUB, an explicit `--rcvtimeo N` takes priority over
`PERF_SINGLE_PUBSUB_RCVTIMEO_MS`, which takes priority over the general receive
timeout. The report displays the general and PUBSUB receive timeouts separately.
The `PERF_TRANSPORT_TRANSITION_MS` row in
[the single test policy §7.1][single-timeout-policy] sets the minimum wait
from `ws` or `wss` to `inproc`. Setting the variable to 0 disables the wait
for other transitions.

On Linux, Java's `--pin-cpu` selects the first CPU in the runner's current
affinity mask. The C runner uses `taskset -c 1`.

The HWM and OS buffer diagnostic options (`--hwm`, `--send-hwm`, `--recv-hwm`,
`--buf`, `--sndbuf`, `--rcvbuf`) require
`PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1`. A directional CLI setting takes
priority over its directional environment setting, then the common fallback.
The common HWM defaults to 0 and OS buffer overrides are unset by default.
The shared renderer writes sender and receiver HWM values and the resolved
batch size for each case and run in the report's `Socket Options` section.

[single-batch-policy]: ../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#113-묶음-크기와-측정-창
[single-timeout-policy]: ../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#71-phasetimeout
[core-request-timeout]: ../../../core/doc/spec/core/socket/README.en.md#request-and-reply

## Smoke

A single run must report at least one measured case. A plan that only skips
cases or encounters unsupported combinations saves its report and exits with an error.

```bash
./perf/run_benchmarks.sh --pattern ALL --transports tcp,inproc --msg-sizes 64,65536 --duration 1 --runs 1
./perf/run_benchmarks_multi.sh --pattern ALL --msg-sizes 64 --clients 4 --duration 1
```
