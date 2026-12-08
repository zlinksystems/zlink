# bindings/c/perf

This directory contains the standalone C benchmark runner and comparison tools.

## Core Runtime Rule

The Unix shell runners use the current workspace `core/build` runtime by
default. Pass `--core-version MAJOR.MINOR.PATCH` to download and verify that
released Core instead. The Windows PowerShell runners select the same local
mode with `ZLINK_CORE_SOURCE=local`; their default remains the verified release
package. A downloaded release prefix is cached by
`scripts/local-package/core/fetch-release.sh` or
`scripts/local-package/core/fetch-release.ps1`.

```bash
./scripts/local-package/core/fetch-release.sh --version 0.13.1
./bindings/c/perf/run_benchmarks_multi.sh --pattern ROUTER_ROUTER_REQREP
```

Before running benchmarks, the script prints the resolved `libzlink.so` path.
Local mode rebuilds `core/build` when required and rejects a runtime older than
`core/src` or `core/include`. Explicit release mode disables source mtime checks
because it verifies and uses the downloaded package instead. If `core/build` is
a symlink, the target is treated as externally owned: the runner verifies the
runtime but does not rebuild it through the link.

## CI Multi Smoke

Run `./bindings/c/perf/ci_multi_smoke.sh` for the bounded TCP multi-socket CI
matrix; it defaults to 8 clients, a 2-second active window, message sizes
`4096,65536`, and patterns `DEALER_DEALER,DEALER_ROUTER_SENDSEND,PUBSUB`, and
fails if any pattern/size throughput `RESULT` is missing or the 300-second
deadline expires. Override those values with `CCU`, `DUR`, `SIZES`, `PATTERNS`,
and `TIMEOUT` (or the corresponding `--ccu`, `--dur`, `--sizes`, `--patterns`,
and `--timeout` arguments), for example:

The multi runner accepts `DEALER_DEALER`, `DEALER_ROUTER_SENDSEND`,
`ROUTER_ROUTER_SENDSEND`, `DEALER_ROUTER_REQREP`, `ROUTER_ROUTER_REQREP`,
`PUBSUB`, and `STREAM`. `DEALER_ROUTER`, `ROUTER_ROUTER`, and `STREAMS` are
accepted aliases.

```bash
CCU=4 DUR=1 SIZES=4096 PATTERNS=DEALER_DEALER TIMEOUT=60 \
  ./bindings/c/perf/ci_multi_smoke.sh
```

## Cross-Binding Handshake Reference

`bindings/c/perf` is the canonical benchmark handshake for all binding-language
perf runners. When C, C++, .NET, Java, Rust, Go, Node, or Python perf results
are compared, their runner/process orchestration must match the C perf
handshake before the numbers are treated as comparable.

The multi reference surface is:

- runner and benchmark process stdin/stdout tokens (`READY`, `CLIENT_READY`,
  `CLIENT_DONE`, `START`, `PHASE_ACTIVE`, `STOP`, `RESULT`);
- raw socket connection gates based on the same C perf `CONNECTION_READY`
  meaning, plus the C perf `CLIENT_READY` / `START` start barrier for the
  one-way raw patterns that use it;
- active window, stop/drain, timeout, fail, skip, and unsupported semantics;
- RESULT line metric names and anchor points.

`PHASE_ACTIVE,<msg_size>` is a C runner compatibility token for some one-way
paths. Benchmark processes must not require it as an extra active gate; the
required active gate is the pattern-specific C handshake documented in
`doc/perf`. Only patterns that use the C runner `CLIENT_READY` / `START`
barrier may require `START,<msg_size>`.

If a binding cannot implement this handshake through its public API, add the
missing public binding API or mark that perf combination `UNSUPPORTED`. Do not
use private binding members, reflection, raw native handles, sleeps, or
language-specific warmup gates to make a result line comparable.

Handshake changes are made in this order: update `bindings/c/perf` first, update
`doc/perf/PERF_POLICY.md` and the suite policy, then port the same contract to
other binding perf runners.

## Single measurement

`run_benchmarks.sh` and `run_benchmarks.ps1` launch a new process for each
pattern, transport, size, and run. One application thread creates both sockets
and handles all sends, receives, and request completions. Both sockets must
report `CONNECTION_READY`. PUBSUB then waits for subscription propagation
using `PERF_SINGLE_PUBSUB_READY_SETTLE_MS` as defined by the
[single test policy §7.2](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#72-hwmtimeout).

The benchmark runs the same batch loop for warmup and the active
window (`--duration` or `PERF_SINGLE_DURATION_SECONDS`, default 5 seconds).
Each batch sends N messages before receiving N messages. REQREP submits N
requests, receives and replies to N requests, then pulls N completions on the
same thread. When the window closes, the process finishes the current batch.
Only valid measurement headers received or completed inside the active window
contribute to throughput and latency. Latency includes time spent waiting
within the batch.

[Single test policy §1.1.3](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#113-묶음-크기와-측정-창)
defines the warmup duration, one-way batch formula, and REQREP size table.
REQREP accepts only the sizes listed there, including when a batch override
is set. Use `--batch` (`-Batch` in PowerShell) or `PERF_SINGLE_BATCH` to
apply a positive diagnostic batch size.
The benchmark emits `SOCKET_OPTIONS,<sender|receiver>,<sndhwm>,<rcvhwm>,<N>`
on stderr for each socket. The runner adds the pattern, transport, message size,
and run number and passes the rows to the shared single report renderer. The
Socket Options section lists the actual SNDHWM, RCVHWM, and N. The benchmark applies
both HWMs as 0 (unlimited) before bind or connect and checks both sockets'
readbacks unless manual overrides are enabled. Any BACKPRESSURED submission
fails the case. Single defaults to one Core I/O thread. Use `--io-threads` or
`PERF_IO_THREADS` for diagnostics.

The measured wire message has two application parts, a payload with the
29-byte measurement header and an empty tail. Use `--part-count 1` only for
direct-send diagnostics. The
[single test policy §7.2](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#72-hwmtimeout)
defines the socket send and receive timeout defaults.
`PERF_SINGLE_SNDTIMEO_MS` and `PERF_SINGLE_RCVTIMEO_MS` accept positive integers.
Blocking receives, including REQREP request and completion waits, wait
indefinitely within the measurement window. After the deadline, every receive
tries `DONTWAIT` first, including when the finish budget has expired. When no
message is queued, any blocking wait uses the time remaining until
`deadline + RCVTIMEO`.
REQREP uses the
[Core default request timeout](../../../core/doc/spec/core/socket/README.en.md#request-and-reply).
`PERF_SINGLE_PUBSUB_RCVTIMEO_MS` overrides the SUB batch finish timeout.
`PERF_SINGLE_TIMEOUT_SECONDS` bounds the whole case. The
[single test policy §7.1](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#71-phasetimeout)
defines the case timeout and transport cooldown.

Enable `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` for debug HWM and OS
socket-buffer overrides. `--hwm` sets both defaults in bytes, and `--send-hwm`
and `--recv-hwm` take precedence for each direction. Their environment
equivalents are `PERF_SINGLE_HWM`, `PERF_SINGLE_SNDHWM` and
`PERF_SINGLE_RCVHWM`. Use `--buf`, `--sndbuf`, or `--rcvbuf` or set
`PERF_SINGLE_SNDBUF` and `PERF_SINGLE_RCVBUF` to control OS socket buffers.

## Multi socket sizing

Multi uses context auto-HWM with the `balanced` profile by default. Select a
profile with `--auto-hwm-profile`, `PERF_MULTI_CTX_AUTO_HWM_PROFILE`, or
`PERF_CTX_AUTO_HWM_PROFILE`. The auto-HWM detail table uses runtime snapshots
to report applied HWM and socket buffers. For debug overrides set
`PERF_MULTI_ALLOW_MANUAL_SOCKET_OVERRIDES=1` or
`PERF_ALLOW_MANUAL_SOCKET_OVERRIDES=1` and pass the corresponding
`PERF_MULTI_*` socket values. Manual HWM values are bytes. The runner accepts
`--buf` for both OS buffers and `--sndbuf` or `--rcvbuf` for each direction.

OOM must not be avoided by lowering the official workload's send rate, payload
size, client count, active duration, or concurrency. Each message-size phase
updates the context auto-HWM message unit and recalculates auto-HWM. Normal
burst control belongs to auto-HWM and public-API backpressure. If memory keeps
growing without `EAGAIN`, or phase/process teardown does not release queued
messages, treat that behavior as a Core bug and rerun the same workload after
the fix.

The fixed-size latency histogram used for p50, p95 and p99 protects measurement metadata only.
It does not change queue HWM, send timing, receive count, or mean-latency
aggregation.

## Core 10.x archive

Files already present under `baseline/` are a read-only Core 10.x archive.
Core 0.9.0 benchmark runs write only to `results/`; the runners neither update nor
select the archive as an active baseline.

## Auto-HWM Profile Sweep

In multi, use `--auto-hwm-profile` or `PERF_CTX_AUTO_HWM_PROFILE` with benchmark message
sizes to exercise the per-connection auto-HWM policy.
The recommended sweep axes are:

| Axis | Values |
|------|--------|
| profile | `low_latency`, `balanced`, `throughput` |
| message sizes | `64`, `1024`, `4096`, `65536` bytes |
| patterns | `DEALER_ROUTER_SENDSEND`, `DEALER_ROUTER_REQREP`, `ROUTER_ROUTER_SENDSEND`, `ROUTER_ROUTER_REQREP`, `PUBSUB`, `STREAM` |

Profile guidance for byte-budget Auto HWM:

| Profile | Use case |
|---------|----------|
| `compact` | smallest queue depth and 128 KiB socket-buffer floor for memory-sensitive runs |
| `low_latency` | lower per-connection queue depth for small latency-focused tests |
| `balanced` | default profile for ordinary service messages |
| `throughput` | larger per-connection queue depth for high throughput sweeps |

If calculated HWM values are too small for the target traffic shape, first
select a larger profile or configure the context-wide Auto HWM byte budget.

## Multi Measurement Phases

Every multi pattern and message size first runs the existing saturated active
window for `--duration` seconds. Only records received in this window contribute
to throughput and bandwidth. The sender separately counts its successful sends
inside the window; sends admitted during drain do not enter this count.

The benchmark then drains the messages already sent, using reply counts or
per-socket stop markers and the runner's phase acknowledgement. Drain has a
bounded timeout. PUBSUB retains its lossy contract, so a dropped message cannot
require an unbounded wait.

Latency comes from a second phase on the same sockets and clients. Its target
send rate is 80% of the messages received inside the saturated active window,
divided by that window's duration. This is the receive count used for RESULT
throughput. For PUBSUB, each subscriber receives the full fan-out, so the
smallest subscriber count sets the publisher rate. Independent sender schedules
share the total target in proportion to their successful in-window admissions.
One-way receivers include the count in `PHASE_DRAINED,size,received`; the runner
forwards `PHASE_PACED,size,received`. Missing or invalid counts fail the case. Send number `k` is due at `start + k / target_rate`, using
an absolute schedule so timing errors do not accumulate. Each pattern keeps its
existing socket traversal and backpressure policy while waiting for scheduled
sends. The first 0.5 seconds
are discarded, followed by `--latency-duration N` seconds of latency samples.
The default latency duration equals `--duration`. Saturated messages never enter
the latency sampler, and paced messages never enter throughput counters.
One-way patterns use the send-to-receive elapsed time; echo patterns retain
round-trip time divided by two. Message timestamps record the send attempt.

A diagnostic line outside `RESULT,` reports the saturated sender rate, the
80% target rate, successful paced sends, and sends more than 1 ms behind their
absolute schedule. `received_rate` is the saturated receive rate used for
calibration. `paced_received_rate` counts arrivals during the paced sample
window, after the 0.5-second settling interval, divided by the latency duration;
it excludes tail-drain arrivals. PUBSUB uses the smallest subscriber rate for
both calibration and paced reception, so both rates use publisher message units.
Settling messages that arrive inside the sample window count toward reception
but remain excluded from latency samples.
One-way receivers return this sample count in `PHASE_COMPLETE,size,received`
so the sender can print its complete diagnostic. `RESULT,` keys, units, and formatting are unchanged.

An ordinary `DONTWAIT` socket send makes one admission attempt. Immediate
admission returns completion ID zero and produces no completion. On
`BACKPRESSURED`/`EAGAIN`, Core returns a nonzero wait token but retains no
payload; the benchmark keeps one exact logical packet per socket, waits for
`POLLOUT`/`POLLCOMPLETION`, drains the completion queue to `NO_DATA`, matches a
`WRITABLE` record by token, context, and routed RID when present, and resubmits
the same packet. `ZLINK_OPT_PENDING_MAX_MSGS` and
`ZLINK_OPT_PENDING_MAX_BYTES` bound pending `REQUEST` records only and do not
govern these ordinary sends. PUB publish operations have no send completions;
PUBSUB uses the default lossy `NODROP=0` contract and reports receiver counts.
