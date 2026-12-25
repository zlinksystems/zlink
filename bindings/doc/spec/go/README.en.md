---
title: "Go Bindings Public Contract"
---

<!-- bindings-nav:start -->
[Spec index](../README.en.md) | [Previous: Python](../python/README.en.md) | [Next: Rust](../rust/README.en.md)
<!-- bindings-nav:end -->

# Go binding Core public contract

> **What this chapter defines** — the public type, ownership, and error
> contract the Go binding provides on top of the Core raw C API.

This document defines how Go exposes the socket capabilities in the common spec. The module root declares
the exact names and signatures of the public API.

| Section | Covers |
|---|---|
| [Module and public package](#module-and-public-package) | Import path, the internal boundary, the Core raw scope |
| [Public contract categories](#public-contract-categories) | A table of public concepts by category |
| [Context and resource lifetime](#context-and-resource-lifetime) | Ownership/release rules for Context/socket/monitor/poller/timer |
| [Byte HWM and Auto-HWM](#byte-hwm-and-auto-hwm) | Mapping between Go `uint64` and Core `uint64_t` byte HWM |
| [Message and ownership](#message-and-ownership) | Native storage, ownership per builder path |
| [Socket operation](#socket-operation) | Builder terminal signatures, per-socket operations |
| [Receive and eventing](#receive-and-eventing) | Caller-provided receive return values; monitor/poller/timer |
| [Receive flow state](#receive-flow-state) | The receive-flow state type, setter, and monitor surface |
| [Error contract](#error-contract) | The `ZlinkError` interface and concrete error types |
| [FFI and package boundary](#ffi-and-package-boundary) | The cgo include boundary, the module proxy layout |
| [What the public contract excludes](#what-the-public-contract-excludes) | The list of out-of-scope features |

## Module and public package

The Go module's import path is `zlink.systems/zlink`. A typical
consumer imports the `zlink` package at the module root.
`zlink.systems/zlink/contracts` defines enums, constants, results, errors,
and value structs that do not reference runtime resources; the root package
re-exports them. `internal/native` implements concrete handles and public types
containing native state, which the root package exposes. Whether the concrete
Context, socket, Poller, Timer, and SocketMonitor handles need separate contract
interfaces remains a later decision.

The internal fields of concrete handles exposed at the root, cgo declarations,
native structs, completion-drain state, and buffer marshalling are implementation
details of `internal/native`. This internal state and package are outside the
consumer contract.

- The package contract projects the Core raw C API.
- It includes Context, Message, raw sockets, monitor, poller, timer, and utility, but not Spot, Actor, MeshNode, or service operations.
- The Go module has no per-message codec registration API either.
- The default path for messages and byte payloads uses the typed API the binding provides.

## Public contract categories

| Category | Main public concepts |
|------|----------------|
| Core | `Context`, `ContextOptions`, version/capability, `RoutingID`, utility |
| Messaging | `Message`, `Received`, `TopicMessage`, `SubscriptionEvent`, multipart helpers |
| Sockets | Pair, PUB, SUB, DEALER, ROUTER, XPUB, XSUB, STREAM, typed options, and operation builders |
| Eventing | `SocketMonitor`, `MonitorEvent`, `MonitorStatus`, `Poller`, `PollEvent`, `Timer` |
| Errors | Per-function-family error types, results, and result codes |

Socket features belong to their concrete socket type. The same method is
not forced onto every socket, and a socket without the matching raw Core
capability does not get that method.

## Context and resource lifetime

- The Context `NewContext` creates is the owner of its sockets and context-wide options.
- Context `Close` follows the [common lifecycle rule](../async-execution-model.en.md#4-pollers-and-completion-drain).
- Context, socket, monitor, poller, timer, and utility resources are owned by the caller, who calls `Close` or the matching close method once done.
- Calling Close repeatedly on the same resource does not re-release an already-closed state.

A context option sets the I/O thread count and socket defaults. Public `uint64`
methods preserve Core's full byte range for the Auto-HWM memory limit and Core
budget. The profile is passed as
`AutoHwmProfile`. Context provides
`CoreHwmBudgetSnapshot() (CoreHwmBudgetSnapshot, error)` and
`ResetCoreHwmBudgetMetrics() error`.

`Context.Shutdown() error` requests context shutdown, and `Context.RecalculateAutoHwm() error` requests a
Core Auto-HWM recalculation. Package functions `RuntimeVersion() Version`,
`Has(capability string) (bool, error)`, and `Proxy(frontend, backend, capture SocketTarget) error` expose
the Core version, capability check, and proxy.

A socket or timer a poller has registered borrows that resource's handle.
The source must therefore be removed from the poller before it is
`Close`d, and the caller serializes add, modify, remove, and wait calls
against a single poller.

`(*Poller).AddMonitor(monitor *SocketMonitor, events PollEventFlag, slot uintptr) error`,
`(*Poller).ModifyMonitor(monitor *SocketMonitor, events PollEventFlag) error` and
`(*Poller).RemoveMonitor(monitor *SocketMonitor) error` register, modify and remove a socket monitor as a poller
source (common spec "Monitor sources in `Poller`"); the existing `AddSocket/ModifySocket/RemoveSocket`
(`SocketTarget`) also accept a monitor. The result of a monitor mask follows the common spec "Monitor sources in `Poller`".
Drain with `monitor.Recv(RecvFlagsDontWait)` after readiness; the poll event reports
the monitor through the same slot and source kind as a socket.

## Byte HWM and Auto-HWM

Core owns [HWM](../../../../core/doc/spec/core/glossary.en.md#hwm) (the queue byte threshold) calculation
and queue admission. The Go binding passes the full `uint64` range from
`SetSendHighWaterMark(uint64)` and `SetReceiveHighWaterMark(uint64)` to Core's
8-byte `uint64_t` option. Getters return Core's full range as `uint64`. `0` means
unlimited.

Pass the byte-valued context memory limit and Core budget, and the profile option, to Core.
Planning, manual overrides, and admission follow [Core HWM calculation and admission](../README.en.md#hwm-calculation-and-admission).

If an explicit input exceeds
a finite hard limit Core detected, the binding preserves the existing
configuration error corresponding to `EINVAL` and does not clamp the value.

Planned, applied, and deferred HWM and in-flight usage in `MonitorStatus` are `uint64` bytes.
Pending-message counts remain separate diagnostics; no slot, message-unit, size-cap, or
connection-bucket property is exposed.

## Message and ownership

`NewMessage` and `NewMessageWithSize` create native message storage owned
by Core. The input bytes to `NewMessage` are copied into native storage.
`Message.Data` returns a native payload view that is valid only while the
message stays open. When the lifetime needs to extend beyond the message,
`Message.Bytes` makes a snapshot.

`NewMessageString` copies the bytes of a Go string. `Message.Clone()` and `Copy()` return a new message
that can be closed independently. `CopyTo(destination)` and `TryCopyTo(destination)` copy into caller
storage. `Size()` and `IsEmpty()` report payload size and emptiness, `String()` and `Text()` return a Go
string, and `RefCount()` reports the storage reference count.

Routing ID constructors are `NewRoutingID`, `NewRoutingIDString`, `NewRoutingIDUint32`,
`NewRoutingIDUUIDBytes`, and `NewRoutingIDFromHex`. To receive a size or input error at creation, `TryNewRoutingID` and `TryNewRoutingIDFromHex` return a `*ConfigError` (`ConfigInvalidArgument`); `New*` drops the error and returns the empty value. `RoutingID.Uint32()` and `UUIDBytes()` extract 4-byte and 16-byte IDs as typed values and return `ok=false` for other shapes.

| Builder path | Ownership rule |
|---|---|
| Adding a `Message` | Preserves the caller's message if the operation fails before Core admission and consumes it when admission succeeds |
| `MoveMessage` | Transfers ownership explicitly when `Submit` is called — no guarantee the caller can reuse the original message after it returns |
| `Bytes` | Reads the caller's slice while `Submit` runs and does not retain it after `Submit` returns |

The Go wrapper owns the `Message` parts in a receive result. Parts
delivered via `Received`, `TopicMessage`, `SubscriptionEvent`, or a successful request result are
explicitly closed after use. When a `Recv` family
method takes caller-provided output, it clears that output object's
existing parts before filling in the new native parts and metadata.

The [common receive ownership contract](../README.en.md#receive-ownership) defines the boundary with receive accounting.

## Socket operation

Send, publish, request, and reply use multipart builders. A builder collects its payload and the
options allowed for that operation, then executes once at the terminal `Submit`. Submitting the same
builder twice completes the second submission with a state error.

Send and request `Submit(context.Context)` submit once with Core `DONTWAIT` and return a result object
immediately. Completion waiting is done by the object's `Admitted(ctx)`/`Reply(ctx)`, and `Admitted` is
nil immediately when `result == OK`. Reply checks the Context before call entry, and socket `SNDTIMEO`
owns the admission wait after the native call. Only
publish provides `Flags(SendFlags)`, on a separate `PublishOp`. The
[Pull completion public contract](#pull-completion-public-contract) contains the exact interface.

### Context and error classification

- A Context canceled or past its deadline before the call fails with `context.Canceled` or
  `context.DeadlineExceeded` without starting a native operation.
- **The `ctx` of `Admitted(ctx)` and `Reply(ctx)` ends only that wait.** It does not withdraw a message that waits
  for resubmission as `BACKPRESSURED` either; resubmission continues. Calling the same method again with a new `ctx`
  returns the result. Only the first `Reply(ctx)` that succeeds returns the reply parts.
- **Go has no action that withdraws a waiting message.** The wait for admission ends when Core admits the message,
  when a resubmission fails with a final error, such as when the target is gone, or when the socket or the ZLink context closes. The withdrawal on cancellation in
  [async execution model §6](../async-execution-model.en.md#6-caller-wait-cancellation) therefore does not apply to Go.
- Parts of multipart records submitted concurrently on the same socket do not interleave. When the public
  API preserves a caller message, binding staging restores it; the binding creates no retransmission queue.
- Only no-data from non-blocking receive is represented as `false, nil`; every other receive failure is
  an error.

### Per-socket operations

The [Socket Capability Matrix](../README.en.md#socket-capability-matrix) defines the common per-socket contract.

| Socket | Submission | Receive |
|---|---|---|
| PAIR | `Send` | `Recv` |
| DEALER | `Send`, `Request` | `Recv` |
| ROUTER | `SendTo`, `Request`, `Reply` | `Recv` |
| PUB | `Publish` | — |
| SUB | — | `Subscribe` |
| XPUB | `Publish` | `ReceiveSubscriptionEvent` |
| XSUB | — | `Subscribe` |
| STREAM | `SendTo` | `Recv`, `RecvPacket` |

Every raw socket opens and closes an endpoint with `Bind` and `Unbind`, and disconnects a peer by routing
ID with `DisconnectRID`. Sockets other than STREAM register outbound connections with `Connect` and remove
them with `Disconnect`.

Connection methods return `error`. `Bind` uses `*BindError` and the other connection methods use `*ConnectError`.

`SetTLSServer(certPath, keyPath string, requireClientCert bool) error` configures the certificate, key, and
client authentication requirement before bind.
`SetTLSClient(caCertPath, hostname string, trustSystem bool) error` configures the CA, server name, and use
of the system CA store before connect. Every raw socket exposes both methods. Core configuration
failures return `*ConfigError`.

`SubSocket` and `XSubSocket` provide `SetSubscription(filter string) error`,
`UnsetSubscription(filter string) error`, and `SubscriptionAt(index int) (Subscription, bool, error)`. The query
returns the filter and whether it is a pattern as `Subscription{Filter string; Pattern bool}`; the `bool` is `false` when the index has no entry. The query rule is [the common Subscription Query](../README.en.md#subscription-query).
`XPubSocket.ReceiveSubscriptionEvent(out *SubscriptionEvent, flags RecvFlags) (bool, error)` fills
caller-provided storage.

`CommonOptions() *CommonSocketOptions` is available on PAIR, DEALER, ROUTER, PUB, SUB, XPUB, XSUB, and STREAM.
For common options that Core does not support on STREAM, `*ConfigError` carries the Core result code and errno.
`PubOptions()` returns `PubSocketOptions` for PUB and XPUB. The other socket-specific options are methods
on the socket, including ROUTER `SetMandatory`, `SetHandover`, `SetProbe`, and `SetConnectRoutingID`,
DEALER `SetProbe`, STREAM `SetNotify` and `SetReceiveMode`, and SUB and XSUB `TopicsCount`.

Receive methods fill caller-provided storage from Core whole-message results and keep the native array and
capacity private.

### Socket readiness snapshots

`(*RouterSocket).RoutesSnapshot() ([]RouterRoute, error)` returns one row per routing ID for the routes
Core currently selects. `RouterRoute` exposes `RoutingID`, `RouteGeneration`. The route generation is a
nonzero opaque token. Compare it only for equality. `PollRoute` signals a change in a selected route.

A connection-attempt snapshot returns one row per outbound connect registration. The surface is
`ConnectionAttemptsSnapshot() ([]ConnectionAttempt, error)` on raw sockets other than STREAM, with Poller
readiness `PollConnect`. `ConnectionAttempt` contains `Endpoint`, `IntentID`, `Revision`, `LastFailureID`,
`State`, `LastFailure`. `ConnectionFailure` contains `Kind`, `Stage`, `NormalizedErrno`,
`DisconnectReason`. The closed enums `ConnectionAttemptState`, `ConnectionFailureKind`, and
`ConnectionFailureStage` preserve Core states, failure kinds, and stages.

`Endpoint` is a UTF-8 endpoint in a `string`. `LastFailure` is a
`ConnectionFailure` that retains the latest failure after recovery. `NormalizedErrno` (`int32`)
and `DisconnectReason` (`uint32`) are diagnostic values.

`IntentID` and `Revision` are nonzero opaque `uint64` tokens. `LastFailureID` has the same
type and is zero before the first failure. Compare tokens only for equality. Connection failures
appear in snapshot rows. Only query failures use `*ConfigError`. The binding does not infer
connection results from monitor history or timer polling.

A successful snapshot clears readiness for the changes it reflects. Use one observer per socket for each
snapshot type. The [common snapshot contract](../README.en.md#socket-readiness-snapshots) defines both
readiness signals.

## Receive and eventing

A caller-provided receive method returns `(bool, error)`. If `bool` is
`false`, it means there was no data to read under `RecvFlagsDontWait`, and
error is nil. If `bool` is `true`, the output has been filled with one or
more results. A real failure is `*RecvError`.

`Received` and `TopicMessage` preserve parts, routing ID, `ReplyToken`, topic, and multipart
framing. Go result-cleanup APIs follow [Message and ownership](#message-and-ownership).

A socket monitor is opened with a typed event mask and provides
`MonitorEvent` and `MonitorStatus`. Each Core monitor event mask and
delivered event value is provided as its matching typed constant.
`MonitorEventMask` is used to open a monitor, and `MonitorEventType` is
used to check a received `MonitorEvent.Event`.
`OpenSocketMonitor(socket, options...)` accepts `MonitorEventMask` and
`MonitorHwmBytes(uint64)` as `MonitorOpenOption` values. With no event mask it
selects all events, and multiple masks are ORed. `MonitorHwmBytes(0)` selects
the Core default; a positive value is passed unchanged as the exact byte HWM.
If the option is supplied more than once, the last value in call order wins.
A `MonitorStatus` exposes `SndPendingBytes` and `RcvPendingBytes` separately
from pending-message counts. `State()` and `Detail()` return `StateFlags` and `DetailFlags` (`uint32`) as typed `MonitorStateFlags` and `MonitorStatusDetailFlags` values; check bits with `Has(flag)`. The socket-level raw-int `SetRidDuplicatePolicy` and `RidDuplicatePolicy` are Deprecated in favour of the typed `CommonOptions()` methods. `CoreHwmBudgetSnapshot` projects ABI version/size,
configured/resolved memory limits, configured/effective budgets,
planned/applied/manual-reserved HWM, Core-queue/application/current/peak/
provisional accounted bytes, completion current/peak/pending and total-
messaging values, monitor/instance aggregates, application/completion queue
counts, `OutstandingApplicationLeaseCount`, `RetiredQueueCount`,
`DeferredOriginCreditBytes`, oversize/blocked/aggregate flags,
`BudgetGeneration`, and `MeasurementEpoch` as exact `uint64`/boolean values.
`ApplicationAccountedBytes` and those three owner-lifecycle fields are
ABI-reserved and always zero. Reset preserves current, pending, and queue-count
gauges, rebases both peaks to current, clears epoch counters, and increments
`MeasurementEpoch`. An ABI version/size mismatch is an unsupported error.
A poller reports the readiness of a socket, file descriptor, or timer source as a `PollEvent`. A timer
is used to receive an interval event either via a poller or directly. Public pull methods on monitor and
timer return events and fire counts.

`MonitorStatus` reflects Core ABI v4 under the
[common MonitorStatus contract](../README.en.md#monitorstatus). `ABIVersion` and `StructSize` are
diagnostic values for verifying the returned layout. The
[common MonitorEvent contract](../README.en.md#monitorevent) defines the meaning and native layout of the
`MonitorEvent` fields `Event`, `Value`, `RoutingID`, `LocalAddr`, `RemoteAddr`, `ConnectionID`,
`TransportLane`, `Flags`.

## Receive flow state

The `ReceiveFlowState` type provides `ReceiveFlowRunning` and `ReceiveFlowPaused`.
`SetReceiveFlowState(ReceiveFlowState) error` returns `nil` on success or a `*ConfigError`
carrying the native result and errno on failure. A nil or closed handle is rejected with
`ConfigInvalidHandle` before the native call.
State, result, and monitor projection follow the [common receive-flow contract](../README.en.md#receive-flow-projection).

## Error contract

Function-family errors preserve the 66 non-OK codes in the
[common error code table](../README.en.md#error-code-table).

Every per-function-family error implements `error` and satisfies the
following public interface.

```go
type ZlinkError interface {
    error
    Code() int
    InternalErrno() int
}
```

- The current concrete error types are `SubmitError`, `RequestError`, `RecvError`, `HandlerError`, `CloseError`, `BindError`, `ConnectError`, and `ConfigError`.
- `Code()` returns that function family's Core result code, and `InternalErrno()` returns the native failure cause. A REQUEST completion result of `RequestError` follows the `INTERNAL_ERROR` detail item in the [common spec](../README.en.md).
- `errors.Is` via `Unwrap()` is also supported.
- The `NativeErrno` field, and the `NativeErrno()` alias, are not part of the public contract.

- If a Context was already canceled or past its deadline before `Submit`, that standard error is
  returned. It is not converted into a per-function-family Core error.
- A reply or failure after native request admission is returned through the
  `([]*Message, error)` result of `RequestSubmission.Reply(context.Context)`.

## FFI and package boundary

The Go cgo bridge fixes its include path to `include/` inside the package.
A package consumer does not read the repository's `core/include` directly.
`bindings/go/tests/raw-core11-allowlist.json` fixes the header file set,
SHA-256, cgo raw symbols, and local native helpers in a machine-readable
form. `zlink/service/` and earlier service symbols are not in the
allowlist.

The module package uses the following file proxy layout. `<version>` is the release version
in [Core release metadata](../../../../VERSION).

```text
zlink.systems/zlink/@v/v<version>.info
zlink.systems/zlink/@v/v<version>.mod
zlink.systems/zlink/@v/v<version>.zip
```

The supported platform runtimes are included under the module's
`native/<platform>/`. A package consumer should use the runtime from the
module cache, without `replace` and without the repository's `core/build`.

## What the public contract excludes

- Spot, Actor, MeshNode, and service operations
- Core 10 compatibility aliases and service headers
- Private cgo types and native pointers
- A per-message codec registry, or a caller bypass to raw encode/decode
- `NativeErrno`

The verification entry points for GoDoc and the process sample are
recorded in `bindings/go/README.godoc.md`, `bindings/go/tests/run_tests.sh`,
and `bindings/go/samples/run_samples.sh`.

## Pull completion public contract

Go package information follows its [distribution metadata](../../../go/go.mod); the Core ABI version follows [Core release metadata](../../../../VERSION).

Go provides one `Submit(context.Context)` terminal. `Submit` does one native submission and returns a
result object (`SendSubmission`/`RequestSubmission`) immediately; waiting is done by the object's
`Result()`/`Admitted(ctx)`/`Reply(ctx)` methods. Each waiting method takes a `context.Context` for
cancellation, and a canceled `Reply(ctx)` returns `(nil, ctx.Err())`.

Native completion IDs, `user_context`, and raw drain are not public APIs.
Submission results follow the [common result projection](../README.en.md#submit-result-projection);
completion joins, lifetime, and progress conditions for `PollCompletion` follow the
[async execution model](../async-execution-model.en.md).

A ROUTER REQUEST receive creates a `ReplyToken` as a struct literal inside the package. Its zero value is
invalid, and equality compares both the owner pointer and opaque value. The zero value of `StreamPacket`
is an empty reusable output. Publish preserves its existing flags and synchronous submit result on a
`PublishOp` separate from send. A token provides no raw accessor, ordering, serialization, or `Close`.
Concurrent recv into the same output is invalid-state. Message pointers remain valid only until the next
recv entry or `Close()`. Before the first bind/connect, `SetReceiveMode` accepts only
`StreamReceiveRaw` and `StreamReceivePacket` and rejects `StreamReceiveUnspecified`.

### Public interface

```go
type SendOp interface {
    Message(*Message) SendSubmitOp
    MoveMessage(*Message) SendSubmitOp
    Bytes([]byte) SendSubmitOp
}

// Waiting is done by the result object's methods (Go idiom). Submit does one
// native submission and returns immediately.
type SendSubmission interface {
    Result() SubmitResult                 // OK | BACKPRESSURED, submit-time snapshot
    Admitted(ctx context.Context) error   // nil immediately when OK; blocks until resubmission admission when BACKPRESSURED
}

type RequestSubmission interface {
    Result() SubmitResult
    Admitted(ctx context.Context) error
    Reply(ctx context.Context) ([]*Message, error)   // waits for the reply, then returns the response or error
}

type SendSubmitOp interface {
    Message(*Message) SendSubmitOp
    MoveMessage(*Message) SendSubmitOp
    Bytes([]byte) SendSubmitOp
    Submit(context.Context) (SendSubmission, error)
}

type RequestOp interface {
    Message(*Message) RequestSubmitOp
    Bytes([]byte) RequestSubmitOp
}

type RequestSubmitOp interface {
    Message(*Message) RequestSubmitOp
    Bytes([]byte) RequestSubmitOp
    Timeout(time.Duration) RequestSubmitOp
    Submit(context.Context) (RequestSubmission, error)
}

type ReplyOp interface {
    Message(*Message) ReplySubmitOp
}

type ReplySubmitOp interface {
    Message(*Message) ReplySubmitOp
    Submit(context.Context) error
}

type PublishOp interface {
    Message(*Message) PublishSubmitOp
    MoveMessage(*Message) PublishSubmitOp
    Bytes([]byte) PublishSubmitOp
}

type PublishSubmitOp interface {
    Message(*Message) PublishSubmitOp
    MoveMessage(*Message) PublishSubmitOp
    Bytes([]byte) PublishSubmitOp
    Flags(SendFlags) PublishSubmitOp
    Submit(context.Context) (bool, error)
}

type ReplyToken struct {
    owner *replyTokenOwner
    value uint64
}

func (r *Received) ReplyToken() (ReplyToken, bool)
func (s *RouterSocket) Reply(
    rid RoutingID, token ReplyToken) ReplyOp

type StreamReceiveMode int32

const (
    StreamReceiveUnspecified StreamReceiveMode = iota
    StreamReceiveRaw
    StreamReceivePacket
)

type StreamPacket struct { /* unexported reusable state */ }

func (p *StreamPacket) Empty() bool
func (p *StreamPacket) RoutingID() RoutingID
func (p *StreamPacket) HasRoutingID() bool
func (p *StreamPacket) Header() *Message
func (p *StreamPacket) Body() *Message
func (p *StreamPacket) Close() error

func (s *StreamSocket) RecvPacket(
    out *StreamPacket, flags RecvFlags) (bool, error)
func (s *StreamSocket) ReceiveMode() (StreamReceiveMode, error)
func (s *StreamSocket) SetReceiveMode(StreamReceiveMode) error
```

The operation-start signatures are PAIR `Send() SendOp`, DEALER `Send() SendOp` and
`Request() RequestOp`, ROUTER `SendTo(RoutingID) SendOp`, `Request(RoutingID) RequestOp`, and
`Reply(RoutingID, ReplyToken) ReplyOp`, and STREAM `SendTo(RoutingID) SendOp`.
`Received.Send()` and `Received.Reply()` capture the source target and token. `PubSocket.Publish(topic)`
and `XPubSocket.Publish(topic)` return `PublishOp`. Calling `Received.Reply()` on a DATA envelope
returns a state error.

The public Go surface contains no send/request/reply `Flags`, `RequestSyncSubmitOp`, completion channel,
`RequestReplyCompletion`, `Received.RequestSeq`, STREAM/monitor/timer callback, pair/generation member,
`SocketMonitor.OnEvent`, or `Timer.OnFire`. `RoutedSendOp` and `RoutedSendSubmitOp` are not public types.

Monitor provides `Recv(RecvFlags) (*MonitorEvent, error)`, `Status()`, and `Close()`. Timer provides
`Start(intervalNs, repeatCount uint64)`, `Stop()`, `Recv() (uint64, bool, error)`, and `Close()`. Monitor
DONTWAIT no-data is distinguished by `NO_DATA` on `*RecvError`. The native-header mirror contains only
`ZLINK_OPT_PENDING_MAX_MSGS` and `ZLINK_OPT_PENDING_MAX_BYTES` as pending options. Monitor-event
`ConnectionID` is used only for diagnostics and correlation, not as a send/reply target or reconnect
fence. Pending native options add no public high-level option method.

## Implementation and contract-test verification requirements

Verify the following using only the public Go interface, return values, and poller events. Each item
maps to one contract test.

**Operations and completion**

- Send and request `Submit(context.Context)` return a result object immediately. A request's
  `Reply(context.Context)` waits for the response and returns `([]*Message, nil)` on success or
  `(nil, typed request error)` on a non-OK completion.
- Send flags not shared by Go and Python appear only on `PublishSubmitOp`, and publish submit retains its
  `(bool, error)` result.
- Common completion, cancellation, and poller observations follow the
  [execution-model verification requirements](../async-execution-model.en.md#7-implementation-and-contract-test-verification-requirements).

**ReplyToken and STREAM**

- `Received.ReplyToken()` returns a valid token and `true` for ROUTER REQUEST, and a zero token and
  `false` for DATA.
- A zero token and a token from another owner fail before reply-builder creation.
- A zero-value `StreamPacket` is empty. Its accessors remain empty after `RecvPacket()` no-data or error
  and after `Close()`, and the output can be reused.

**Pull eventing**

- Monitor and timer recv return events and fire counts without handlers and distinguish their respective
  no-data results.
