---
title: "Go Binding Guide"
---

<!-- bindings-nav:start -->
[Guide list](../README.en.md) | [Previous: Python](../python/index.en.md) | [Next: Rust](../rust/index.en.md)
<!-- bindings-nav:end -->

# Go Binding Guide (`zlink.systems/zlink`)

> **Contract-owning document for this chapter** — the [Go bindings spec](../../spec/go/README.en.md)
> covers it. This chapter shows that contract as working sample code.

Explains how to use zlink in Go through working sample code.
The deep explanation of messaging concepts is owned by the
[core guide](../../../../core/doc/guide/01-overview.en.md);
this guide focuses on the Go API surface.

---

## Installation

> **Not published yet.** This binding is not on the Go module proxy yet; it ships after performance work.
> The commands below show how it will install. Do not run `go get zlink.systems/zlink` now: the module path does not resolve yet.

Ships as the **`zlink.systems/zlink`** module. The native core is bundled
per platform.

```bash
go get zlink.systems/zlink
```

- **Go 1.25** or later.
- No separate native install needed — per-RID `.so`/`.dll` files load
  automatically.

```go
import zlink "zlink.systems/zlink"
```

---

## 5-Minute Example — PING/ACK

A minimal example with a `Pair` socket where one side sends `PING` and the
other replies with `ACK`. The server binds, the client connects.

```go
// Server
ctx, _ := zlink.NewContext()
defer ctx.Close()

server, _ := ctx.PairSocket()
defer server.Close()

server.Bind("tcp://127.0.0.1:5555")

var received zlink.Received
if _, err := server.Recv(&received, zlink.RecvFlagsNone); err != nil { ... }
defer received.Close()

part, _ := received.SinglePartOrError()
fmt.Println(string(part.Data())) // PING

reply, _ := zlink.NewMessage([]byte("ACK"))
server.Send().Message(reply).Submit(nil)
```

```go
// Client
ctx, _ := zlink.NewContext()
defer ctx.Close()

client, _ := ctx.PairSocket()
defer client.Close()
client.Connect("tcp://127.0.0.1:5555")

ping, _ := zlink.NewMessage([]byte("PING"))
client.Send().Message(ping).Submit(nil)

var received zlink.Received
if _, err := client.Recv(&received, zlink.RecvFlagsNone); err != nil { ... }
defer received.Close()

part, _ := received.SinglePartOrError()
fmt.Println(string(part.Data())) // ACK
```

In real code always check the error. The example above uses `_` just to keep
the flow readable.

---

## Core Types

The 4 fundamental types every feature shares.

### 1. Context

The runtime entry point for a process. Usually you create one and build every
socket/service from it.

```go
ctx, err := zlink.NewContext()
if err != nil { ... }
defer ctx.Close() // closing the context shuts down every child socket
```

Use `Options()` to adjust the I/O thread count:

```go
opts := ctx.Options()
opts.SetIOThreads(4)
```

> It's recommended to close sockets explicitly **before** the context closes.
> Closing the context interrupts blocking operations on any socket still open.
> (see [thread safety](../../../../core/doc/guide/11-thread-safety.en.md))

### 2. Message

Owns a single payload frame. Sending transfers ownership, so `Close()` doesn't
need to be called separately. If the send fails, ownership is retained, so
retry or close it explicitly.

```go
// build a copy from a byte slice
msg, err := zlink.NewMessage([]byte("payload"))

// allocate a sized empty frame, fill it directly
msg, err := zlink.NewMessageWithSize(256)
copy(msg.Data(), myData)

// build a copy from a string
msg, err := zlink.NewMessageString("payload")

// discard without sending
defer msg.Close()
```

Use `Data()` to read a received payload. The returned slice is tied to the
message's lifetime, so copy it if you need to keep it:

```go
data := msg.Data()            // valid only while the message is alive
snapshot := msg.Bytes()       // an independent copy
text := msg.Text()            // UTF-8 string conversion
```

The terminal for HWM-managed sends is `Submit(ctx)`. It uses the completion-
backed DONTWAIT path without blocking the goroutine in Core; the Context bounds
the caller wait. Go send has no separate callback or synchronous terminal.

```go
sub, err := dealer.Send().Message(msg).Submit(ctx)
if err != nil {
    return err // submit failure without a wait token
}
if err := sub.Admitted(ctx); err != nil { // wait for local admission
    return err
}
```

Request also has one idiomatic terminal:
`request.Message(...).Timeout(...).Submit(ctx)` returns a `RequestSubmission`
holding the submit-time result. `Admitted(ctx)` waits for local admission and
`Reply(ctx)` returns the reply parts and error after the socket completion is
drained. Only these two calls wait, so to slow the next submit, wait on the
previous submission's `Admitted(ctx)`. The reply is not DATA received
separately. Send and request do not expose callback terminals.

Core keeps no payload before admission. When a submit returns `BACKPRESSURED` with a
wait token, the binding keeps the payload and resubmits the same operation after
WRITABLE, so do not add a caller retry queue or resubmit the same payload.
`ZLINK_OPT_PENDING_MAX_MSGS/BYTES` only store the value set for ABI compatibility
and limit no pending work. Completion means local admission, not peer delivery or
an application acknowledgement.

The binding sets no separate cap on the total state that asynchronous submissions
retain. Submissions in flight are bounded by Core's per-socket completion reservation;
when it is full, a new submission fails at once without waiting. Results that finished
in Core but are not yet taken (the `Submit` result object) and completions waiting for
slow follow-up work do not count against that bound and stay in memory until consumed
or dropped. If you need a memory bound, pace submissions by waiting for the previous
submission's admission (`Admitted(ctx)`). Contract: [Submit result
projection](../../spec/README.en.md#submit-result-projection).

Canceling the `context.Context` can stop a pre-submit call or the Go waiter. If
Core already accepted the payload, admission or request processing may continue
and the socket owner still drains the late completion. STREAM must call
`SetReceiveMode(StreamReceiveRaw)` or `SetReceiveMode(StreamReceivePacket)`
before bind/connect, then use `Recv` or `RecvPacket` respectively.

If a public poller owns `PollCompletion` for a socket, keep another goroutine
calling `Wait()` while an `Admitted(ctx)` or `Reply(ctx)` wait is outstanding.
`Wait()` drains native completions and settles or cleans Go state; waiting on
`Admitted(ctx)` or `Reply(ctx)` between waits on the same goroutine can stall
completion.

### 3. Received — the receive envelope

Holds a received message envelope. Carries a routing ID, part list, and an
optional reply context. Can be declared once and reused across multiple
receives. Parts are released by calling `Close()`.

```go
var received zlink.Received   // stack-declared, no heap allocation
_, err = socket.Recv(&received, zlink.RecvFlagsNone)
defer received.Close()        // releases the received parts

// single-part access
part, err := received.SinglePartOrError()
payload := part.Data()

// multipart access
for _, part := range received.Parts() {
    _ = part.Data()
}

// routing ID (present on ROUTER/SPOT receive)
rid := received.RoutingID() // *RoutingID, nil if absent
```

### 4. RoutingID

An immutable value of 1-255 bytes identifying a peer or spot. Build it directly
or pull it from a receive envelope.

```go
rid := zlink.NewRoutingID([]byte("server-01"))
rid := zlink.NewRoutingIDString("server-01")
rid := zlink.NewRoutingIDUint32(1)          // 4 bytes, big-endian
rid := zlink.NewRoutingIDUUIDBytes(uuid)    // 16-byte UUID
rid, err := zlink.NewRoutingIDFromHex("0102...")   // parsed from hex

fmt.Println(rid.String())  // human-readable form
```

---

## Ownership And Lifetime

The Go binding's ownership rules are simple.

| Situation | Rule |
|------|------|
| `Submit` succeeds | ownership of the added `*Message` transfers to the send stack. No `Close()` needed |
| `Submit` fails | ownership returns to the caller. `Close()` required |
| `Recv` succeeds | the caller owns the `Received`. `defer received.Close()` required |
| `Request.SubmitAsync` completes | ownership of the reply parts (`[]*Message`) comes to the caller. `Close()` each part |
| `Context.Close()` | interrupts every blocking operation under the context |

```go
// pattern: safe even on error
msg, _ := zlink.NewMessage([]byte("data"))
if err := socket.Send().Message(msg).Submit(context.Background()); err != nil {
    defer msg.Close() // only closed on send failure
}
// on send success msg is already consumed, no Close() needed
```

---

## Error Handling

The Go binding returns the standard `error` interface. If you need the result
code, check it with a type assertion.

```go
err := socket.Send().Message(msg).Submit(context.Background())
if err != nil {
    var submitErr *zlink.SubmitError
    if errors.As(err, &submitErr) {
        switch submitErr.Result {
        case zlink.SubmitBackpressured:
            // back-pressure — retry shortly
        case zlink.SubmitNotConnected:
            // no connected peer
        default:
            return err
        }
    }
    return err
}
```

Error types:

| Type | Description | Result field |
|------|------|-------------|
| `*SubmitError` | send/publish failure | `SubmitResult` |
| `*RequestError` | request failure | `RequestResult` |
| `*RecvError` | receive failure | `RecvResult` |
| `*BindError` | bind failure | `BindResult` |
| `*ConnectError` | connect failure | `ConnectResult` |
| `*ConfigError` | option-set failure | `ConfigResult` |
| `*CloseError` | close failure | `CloseResult` |
| `*HandlerError` | handler registration failure | `HandlerResult` |

No message on a non-blocking receive isn't an error:

```go
ok, err := socket.Recv(&received, zlink.RecvFlagsDontWait)
if err != nil { /* a real error */ }
if !ok { /* no message */ }
```

---

## C API Mapping

| C API | Go API |
|-------|--------|
| `zlink_ctx_new()` | `zlink.NewContext()` |
| `zlink_ctx_term()` | `ctx.Close()` |
| `zlink_socket(ctx, type)` | `ctx.PairSocket()`, etc. |
| `zlink_close(socket)` | `socket.Close()` |
| `zlink_bind(socket, ep)` | `socket.Bind(ep)` |
| `zlink_connect(socket, ep)` | `socket.Connect(ep)` |
| `zlink_send(..., parts, count, ...)` / `zlink_send_rid(..., parts, count, ...)` | `socket.Send().Message(m).Flags(flag).Submit(ctx)` |
| `zlink_recv(..., parts_out, capacity, count_out, ...)` | `socket.Recv(&received, flags)` |
| `zlink_msg_data(msg)` | `msg.Data()` |
| `zlink_msg_size(msg)` | `msg.Size()` |
| `zlink_msg_close(msg)` | `msg.Close()` |
| `zlink_routing_id_t` | `zlink.RoutingID` |
| `zlink_socket_monitor_open(...)` | `zlink.OpenSocketMonitor(socket, ...)` |
| `zlink_poller_new()` | `zlink.NewPoller()` |
| `zlink_timer_new()` | `zlink.NewTimer()` |

---

## Native Library / Deployment

The Go binding embeds a per-platform `.so` (Linux) or `.dylib` (macOS). No
separate install — just `go get`.

Checking the native version in use:

```go
v := zlink.RuntimeVersion()
fmt.Printf("zlink %d.%d.%d\n", v.Major, v.Minor, v.Patch)
```

Checking whether a feature is supported:

```go
if zlink.Has("draft") {
    fmt.Println("draft API supported")
}
```

Threading: `Context` can be shared across goroutines, but sockets must be used
**from a single goroutine only**. (see [thread safety](../../../../core/doc/guide/11-thread-safety.en.md))
A default send without `DontWait` stops its calling goroutine while waiting for
HWM admission. Other goroutines continue to run, so this is safe in this
execution environment. Use `Flags(zlink.SendFlagsDontWait).Submit(ctx)` when
immediate back-pressure is required.

---

## Samples

Verified sample code lives under `bindings/go/samples/`.

| Sample | Description |
|------|------|
| `pair_recv_sample` | PAIR socket send/receive |
| `dealer_router_recv_sample` | DEALER/ROUTER send/receive |
| `request_reply_async_sample` | Async request/reply |
| `pubsub_recv_sample` | XPUB/SUB publish/subscribe |
| `stream_recv_sample` | STREAM raw TCP |
| `stream_packet_callback_sample` | STREAM PACKET pull (legacy directory name) |
| `monitor_recv_sample` | Monitor event receive |

> SPOT/Actor examples are covered by the framework samples, not the core
> binding. Go doesn't have a framework binding yet.

Running the samples:

```bash
cd bindings/go
go run ./samples/pair_recv_sample/...
# or run all at once
./samples/run_samples.sh
```

---

## See Also

- **Socket patterns**: [overview](../../../../core/doc/guide/03-0-socket-patterns.en.md) — [PAIR](../../../../core/doc/guide/03-1-pair.en.md) · [PUB/SUB](../../../../core/doc/guide/03-2-pubsub.en.md) · [DEALER](../../../../core/doc/guide/03-3-dealer.en.md) · [ROUTER](../../../../core/doc/guide/03-4-router.en.md) · [STREAM](../../../../core/doc/guide/03-5-stream.en.md) · [Proxy](../../../../core/doc/guide/03-6-proxy.en.md)
- **Operations**: [Socket options](../../../../core/doc/guide/12-socket-options.en.md) · [TLS](../../../../core/doc/guide/05-tls-security.en.md) · [Monitoring](../../../../core/doc/guide/06-monitoring.en.md) · [Thread safety](../../../../core/doc/guide/11-thread-safety.en.md) · [Message API](../../../../core/doc/guide/09-message-api.en.md) · [Routing ID](../../../../core/doc/guide/08-routing-id.en.md)
