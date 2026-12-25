# zlink Rust Binding API Reference

This reference is generated from the Rust source in `bindings/rust/src/`.

## Generate

```bash
cd bindings/rust
cargo doc --no-deps
```

Generated HTML entrypoint:

```text
bindings/rust/target/doc/zlink/index.html
```

## Scope

- Public API of the `zlink` crate
- Public socket and monitor types re-exported at the crate root
- Domain objects (`Message`, error types, enums)
- FFI internals (`zlink::ffi`) are private and excluded

This crate version targets the Core ABI matching `include/zlink.h` and the Linux x86_64 and Windows x86_64 runtimes. Other target triples fail during build until a matching native
runtime has passed the Core package provenance and clean-consumer checks.

On Windows, set `ZLINK_RUST_NATIVE_DIR` to an unpacked Core package (`bin/zlink.dll` and
`lib/zlink.lib`) or to one directory that holds both files, and put the directory of
`zlink.dll` on `PATH` before running a program.

Raw file descriptor polling (`Poller::add_fd`, `Poller::modify_fd`, `Poller::remove_fd`,
`PollEvent::fd`, `PollItem`, `poll`) is available on Unix only.

## Single-part receive

`Received::single_part_or_throw(self)` and `TopicMessage::single_part_or_throw(self)`
consume the envelope and transfer its only part as `Result<Message, RecvError>`.
An empty envelope or a multipart payload returns `RecvResult::InvalidState`.
Read any metadata you need before consuming the envelope.

## DONTWAIT SEND/REQUEST and WRITABLE

- A DONTWAIT SEND makes one admission attempt. Immediate admission succeeds
  with completion ID `0`; Core does not enqueue a SEND completion.
- HWM, missing credit, flow pause, or an existing-but-unready target returns
  `SubmitResult::Backpressured` with `EAGAIN` and a nonzero wait token. Core
  retains the token, user context, and target, but never the payload.
- Once the target can accept another attempt, Core enqueues
  a WRITABLE record and wakes pollers with `POLLOUT`. WRITABLE grants
  one retry; it is not notification that the original SEND succeeded.
- ROUTER and STREAM sends to a routing ID that has no route fail as
  `SubmitResult::NotConnected` without a wait token.

`SendOp::submit()` and `RequestOp::submit()` implement the managed asynchronous
form. They return a submission with the initial `result` snapshot and an
`admitted` stage; REQUEST also returns a separate `reply` stage. Under
backpressure the admission stage retains the exact multipart packet, pulls
completion records through NO_DATA after `POLLOUT`, matches the token, user
context, and routed target, then resubmits that packet. A repeated backpressure
result arms the new token and repeats the same state transition. After REQUEST
admission, its reply stage waits for the existing REQUEST reply or terminal
completion. Async SEND and REQUEST require a public `POLLCOMPLETION` owner
before submission. Without an owner, the binding returns
`SubmitResult::InvalidState` before calling Core.
The binding never creates a background completion thread.

Registering a socket with a public `Poller` for `POLLCOMPLETION` gives
completion-queue ownership to that poller. Keep calling `Poller::wait()` while
it drives async SEND admission or REQUEST reply stages. A blocking REQUEST
without a public owner drains its own completion on the calling thread.
Register a `SocketMonitor` with `Poller::add_monitor`; monitors accept only `POLLIN` and are drained with `recv_with_flags(RecvFlags::DONT_WAIT)` after readiness.
REQUEST admission can use the same WRITABLE path. A successful REQUEST FINAL
reserves a different nonzero completion ID and then completes with its reply or
terminal result through `POLLCOMPLETION`.

PUB/XPUB publish remains a
synchronous one-shot and produces neither SEND nor WRITABLE completions;
`SendFlags::DONT_WAIT` backpressure is returned as `SubmitError` with
`SubmitResult::Backpressured` and native `EAGAIN`.

`ZLINK_OPT_PENDING_MAX_MSGS` and `ZLINK_OPT_PENDING_MAX_BYTES` retain their ABI
values and set/get storage but are ignored. Core owns no pre-admission SEND or
REQUEST payload pool, and the typed Rust socket option surface does not expose
them as flow-control settings.

## Context Thread Safety

`Context` is `Send` and `Sync`. Applications may share it across threads, for
example with `std::sync::Arc`, and those threads may create sockets from the
same context. The context is terminated when the last owning `Context` value is
dropped. Keep an owning reference alive while another thread is creating or
using sockets.

## Monitor Contract Note

- `*_READY_CHANGED` monitor events are readiness edge/state notifications.
- Rust bindings must not interpret monitor `value` as an aggregate ready count.
- Monitor snapshots are for state/queue inspection, not ready-count gates.
- Perf or readiness verification in Rust bindings must follow the shared perf
  policy.
- raw sockets: `CONNECTION_READY` event counting
- SPOT: explicit benchmark barrier protocol; no separate service-event gate

## Single socket performance

Run one short matrix against a released Core from the repository root.

```bash
bindings/rust/perf/run_benchmarks.sh --core-version 1.28.0 \
  --pattern ALL --transports tcp,inproc --msg-sizes 64,65536 --duration 1 --runs 1
```

Each pattern, transport, size, and run starts a fresh benchmark process. One
application thread creates and operates both sockets. Both sockets set SNDHWM
and RCVHWM to 0 before bind or connect. The case fails on nonzero HWM readback
unless manual socket overrides are enabled. A refused submission fails the case.

After both sockets report `CONNECTION_READY`, PUBSUB waits for subscription
propagation. Every pattern then runs the same batches for a fixed 1,000 ms
warmup and an active window of 5 seconds by default. Each batch sends N
messages and drains N receives. Request/reply submits N_rr requests, handles
N_rr requests on the replier, then completes N_rr replies on the requester. The thread
finishes the current batch when the active window closes. Throughput and
reference latency use valid messages received or replies completed before the
deadline. Official payloads have two parts, the metric payload and an empty
tail. The runner excludes malformed messages from the metrics and fails the
case if the active window yields zero valid measurements.

`--batch N` overrides `PERF_SINGLE_BATCH` for both pattern types.
See [single perf policy §1.1.3](../../doc/perf/PERF_SINGLE_TEST_POLICY.md#113-묶음-크기와-측정-창)
for batch defaults and supported REQREP sizes.
See [§7.1](../../doc/perf/PERF_SINGLE_TEST_POLICY.md#71-phasetimeout) for
`PERF_TRANSPORT_TRANSITION_MS` and the WebSocket-to-inproc cooldown.

`--duration` overrides `PERF_SINGLE_DURATION_SECONDS`. The
`SOCKET_OPTIONS` line and the saved report record the HWM readback and the
effective N or N_rr for each case. Use `--part-count 1` for a direct-send
diagnostic.

Diagnostic HWM and buffer flags require
`PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1`. `--hwm` defaults to 0 and
provides the fallback for `--send-hwm` and `--recv-hwm`. Their environment
equivalents are `PERF_SINGLE_HWM`, `PERF_SINGLE_SNDHWM`, and
`PERF_SINGLE_RCVHWM`. Rust supports the OS buffer default (`-1`) for
`--buf`, `--sndbuf`, and `--rcvbuf`. `PERF_SINGLE_SNDTIMEO_MS` and
`PERF_SINGLE_RCVTIMEO_MS` accept positive milliseconds and use the defaults in
[single perf policy §7.2](../../doc/perf/PERF_SINGLE_TEST_POLICY.md#72-hwmtimeout).
Every receive that starts after the active deadline is bounded by the receive
timeout budget measured from the active deadline, including the first receive
of an in-flight batch. Receives during warmup and the active window wait
indefinitely, subject to the runner's case timeout. Request/reply uses the
[Core default request timeout](../../core/doc/spec/core/socket/README.en.md#request-and-reply).
PUBSUB defaults to a 1,000 ms settle (`PERF_SINGLE_PUBSUB_READY_SETTLE_MS`) and can override the
batch finish receive timeout with `PERF_SINGLE_PUBSUB_RCVTIMEO_MS`.
