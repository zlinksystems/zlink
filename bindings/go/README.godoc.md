# zlink Go Binding API Reference

The Go binding is implemented in the `zlink.systems/zlink` module under
`bindings/go`.
Documentation is generated directly from source comments and exported symbols.

## Generate

Local package documentation:

```bash
cd bindings/go
go doc ./...
```

Browsable HTML using pkgsite:

```bash
cd bindings/go
go install golang.org/x/pkgsite/cmd/pkgsite@latest
pkgsite -http=:6060
# Open http://localhost:6060
```

## Public Surface Summary

The exported Go package reflects the Core raw-socket contract of the binding version.

- multipart-only public send/receive APIs
- send and request builders expose one `Submit(context.Context)` terminal;
  context cancellation ends only the caller's wait
- send and request make one native DONTWAIT admission attempt; after
  back-pressure the binding retains the logical packet, remembers Core's
  nonzero wait token, and retries the same packet only after the matching
  `CompletionWritable` record
- ordinary send admission returns completion ID zero and emits no completion;
  `CompletionSend` remains ABI-only
- admitted requests retain their nonzero request completion ID and complete
  only with the subsequent reply or timeout; replies emit no completion
- publish uses its separate flag-bearing `PublishOp`
- non-blocking receive returns `(value, ok, error)`
- ROUTER request receive exposes an opaque owner-bound `ReplyToken`
- STREAM selects RAW or PACKET before bind/connect and uses raw receive or
  reusable pull-based `StreamPacket` output respectively
- monitor and timer delivery is pull-only
- context options are exposed via `Context.Options()` and `ContextOptions`
- typed domain objects are used for `Message`, `RoutingID`, `Received`,
  `TopicMessage`, `SubscriptionEvent`, and `MonitorEvent`

When managed send or request retries may be outstanding and a public poller
owns the socket's completion drain, register both `PollOut` and
`PollCompletion`. Keep calling `Wait` from another goroutine while a managed
send or request `Submit(ctx)` is outstanding; `Wait` pulls the completion queue
to no-data. When the drain dequeues one or more records, `Wait` reports
`PollCompletion` as completion progress. This includes a WRITABLE-only drain
that advances a managed retry. `PollOut` reports writable readiness.

`Publish(...).Flags(SendFlagsDontWait).Submit(ctx)` performs one attempt and
returns `(false, nil)` on back-pressure. PUB/XPUB has no wait-token completion.
The raw `ZLINK_OPT_PENDING_MAX_MSGS` and `ZLINK_OPT_PENDING_MAX_BYTES` values
remain ABI-stable but are ignored; the Go binding does not expose them as
options.

Canceling the context of `Admitted(ctx)` or `Reply(ctx)` ends only that wait
with the context error. The binding keeps the packet and keeps retrying it.
Call the method again with a new context to get the result; only the first
Reply that succeeds returns the reply parts. A waiting packet cannot be
withdrawn. The wait for admission ends when Core admits the packet, when a
retry fails with a final error, or when the socket or the ZLink context closes.

- `ConnectionAttemptsSnapshot()` on every raw socket except STREAM returns one row per
  outbound connection; register `PollConnect` on a Poller to learn when to read it,
  and a successful snapshot releases that readiness
- raw option bags and raw flags are not exposed publicly
- socket-specific capabilities are exposed only on concrete socket types
- monitor open APIs take typed masks and default to `ALL` when omitted
- all Core monitor mask and delivered event values have typed constants;
  use `MonitorEventMask` for opening and `MonitorEventType` for event values
- poller registrations borrow socket and timer handles; remove a source before
  closing it and serialize one poller's add/modify/remove/wait operations

## Poller

`Poller.AddMonitor(monitor *SocketMonitor, events PollEventFlag, slot uintptr) error`, `ModifyMonitor(monitor, events) error`, and `RemoveMonitor(monitor) error` alias the socket methods; monitors accept only `PollIn`, followed by `Recv(RecvFlagsDontWait)` until `RecvError.Result == RecvNoData`.

## Message Payload Lifetime

`Message.Data()` returns a zero-copy view over native message storage. The
returned slice is valid only while the `Message` remains open. Use
`Message.Bytes()` when payload data must outlive the message or cross a
goroutine boundary.

## Verification Entry Points

- `go test ./...`
- `./tests/run_tests.sh`
- `./samples/run_samples.sh`
- Benchmarks are a separate module, `zlink.systems/zlink/perf` (`go -C perf test ./...`), so the public module does not depend on the benchmark WebSocket client.

## Scope

- exported symbols in package `zlink`
- package-level documentation in `doc.go`
- source comments on exported types and methods
