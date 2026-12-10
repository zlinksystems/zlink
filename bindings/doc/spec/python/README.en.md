---
title: "Python Bindings Public Contract"
---

<!-- bindings-nav:start -->
[Spec index](../README.en.md) | [Previous: Node.js](../node/README.en.md) | [Next: Go](../go/README.en.md)
<!-- bindings-nav:end -->

# Python binding Core public contract

> **What this chapter defines** — the public type, ownership, and error
> contract the `zlink` Python package provides on top of Core raw
> messaging.

- This document defines the Core raw messaging contract the `zlink` Python package provides.
- The Python surface follows the common Core raw binding contract.
- Python 3.9-and-later support and the package version follow the [distribution metadata](../../../python/pyproject.toml).
- Native packages support Linux x86_64 and Windows x86_64.

| Section | Covers |
|---|---|
| [Scope](#scope) | The list of public Python types that represent Core resources |
| [Package surface](#package-surface) | The boundary between the public factories and the private area |
| [Byte HWM and Auto-HWM](#byte-hwm-and-auto-hwm) | Mapping between Python `int` and Core `uint64_t` byte HWM |
| [Ownership and lifetime](#ownership-and-lifetime) | Ownership/release rules for native handles, messages, and Received |
| [Send/receive and no-data](#sendreceive-and-no-data) | How submit and no-data are represented, and how native failures are delivered |
| [Receive flow state](#receive-flow-state) | The receive-flow state type, setter, and monitor surface |
| [Error](#error) | The `ZlinkError` family and its result fields |
| [Python version and the type package](#python-version-and-the-type-package) | The supported Python version and the type-check target |
| [Related documents](#related-documents) | Links to the guide, the Core spec, and internals |

## Scope

The Python binding represents the following Core resources as Python
objects and Protocols.

| Area | Public concepts |
|---|---|
| Core | `Context`, `ContextOptions`, `Message`, `Received`, `RoutingId` |
| Socket | PAIR, DEALER, ROUTER, STREAM, PUB, SUB, XPUB, XSUB |
| Eventing | `MonitorSocket`, `MonitorEvent`, `MonitorStatus`, `Poller`, `PollEvents`, `Timer` |
| Utility | `AtomicCounter`, `Stopwatch`, `Thread`, `proxy`, `sleep` |
| Result | `SubmitResult`, `RequestResult`, `RecvResult`, `ConfigResult`, and their matching errors |

A socket preserves Core's raw endpoint and message-routing semantics
as-is. The Python binding does not expose Core's internal handles, FFI
symbols, or native structs as public types.

## Package surface

Users work with the factories and contract types at the `zlink` package
root. They do not import implementation modules directly, and `_native`
and `_runtime` are private areas. The package root has no separate domain
type or compatibility alias outside the Core raw contract.

The main factories are `create_context()`, `create_pair_socket()`,
`create_dealer_socket()`, `create_router_socket()`,
`create_stream_socket()`, `create_pub_socket()`, `create_sub_socket()`,
`create_xpub_socket()`, `create_xsub_socket()`, `create_poller()`, `create_poll_events()`,
`create_timer()`, and `create_received()`. Create a message with `allocate_message(size)` or
`Message.from_(value)`.

`Context.shutdown()` requests context shutdown, and `Context.recalculate_auto_hwm()` requests a Core
Auto-HWM recalculation. The package exposes `version()`, `has(capability)`, and `strerror(code)` for Core
version, capability, and error-text lookup.

## Per-socket capabilities

The [Socket Capability Matrix](../README.en.md#socket-capability-matrix) defines the common per-socket contract.

| Socket | Submission | Receive |
|---|---|---|
| PAIR | `send` | `recv_into` |
| DEALER | `send`, `request` | `recv_into` |
| ROUTER | `send(routing_id)`, `request`, `reply` | `recv_into` |
| PUB | `publish` | — |
| SUB | — | `subscribe_into` |
| XPUB | `publish` | `receive_subscription_event_into` |
| XSUB | — | `subscribe_into` |
| STREAM | `send(routing_id)` | `recv_into`, `recv_packet_into` |

Every raw socket opens and closes an endpoint with `bind` and `unbind`, and disconnects a peer by routing
ID with `disconnect_rid`. Sockets other than STREAM register outbound connections with `connect` and remove
them with `disconnect`.

`set_tls_server(cert: str, key: str, require_client_cert: bool = False)` configures the certificate, key,
and client authentication requirement before bind.
`set_tls_client(ca_cert: Optional[str], hostname: Optional[str], trust_system: bool = False)` configures
the CA, server name, and use of the system CA store before connect. Every raw socket exposes both methods.

Connection methods return `None` on success. A Core bind failure raises `BindError`, other connection failures
raise `ConnectError`, and TLS configuration failures raise `ConfigError`.

SUB and XSUB configure and remove filters with `set_subscription(topic)` and `unset_subscription(topic)`.
`subscription_at(index)` returns the filter and whether it is a pattern, or `None` if the index has no
entry. The query rule is [the common Subscription Query](../README.en.md#subscription-query). XPUB uses `receive_subscription_event_into(event: SubscriptionEvent, *, flags: int = 0) -> bool` to
fill storage created with `create_subscription_event()`.

Every socket exposes the `options` property. Use `router_options`, `dealer_options`, and `stream_options`
on their respective sockets, `pub_options` on PUB and XPUB, and `sub_options` on SUB and XSUB.

### Socket readiness snapshots

`RouterSocket.routes_snapshot() -> List[RouterRoute]` returns one row per routing ID for the routes Core
currently selects. `RouterRoute` exposes `routing_id`, `route_generation`. The route generation is a
nonzero opaque token. Compare it only for equality. `PollEventFlag.POLLROUTE` signals a change in a
selected route.

A connection-attempt snapshot returns one row per outbound connect registration. The surface is
`connection_attempts_snapshot() -> List[ConnectionAttempt]` on raw sockets other than STREAM, with Poller
readiness `PollEventFlag.POLLCONNECT`. `ConnectionAttempt` contains `endpoint`, `intent_id`, `revision`,
`last_failure_id`, `state`, `last_failure`. `ConnectionFailure` contains `kind`, `stage`,
`normalized_errno`, `disconnect_reason`. The closed enums `ConnectionAttemptState`,
`ConnectionFailureKind`, and `ConnectionFailureStage` preserve Core states, failure kinds, and stages.

`endpoint` is a UTF-8 endpoint in a `str`. `last_failure` is a
`ConnectionFailure` that retains the latest failure after recovery. `normalized_errno` (`int`)
and `disconnect_reason` (`int`) are diagnostic values.

`intent_id` and `revision` are nonzero opaque `int` tokens. `last_failure_id` has the same
type and is zero before the first failure. Compare tokens only for equality. Connection failures
appear in snapshot rows. Only query failures use `ConfigError`. The binding does not infer
connection results from monitor history or timer polling.

A successful snapshot clears readiness for the changes it reflects. Use one observer per socket for each
snapshot type. The [common snapshot contract](../README.en.md#socket-readiness-snapshots) defines both
readiness signals.

## Byte HWM and Auto-HWM

Core owns [HWM](../../../../core/doc/spec/core/glossary.en.md#hwm) (the queue byte threshold) calculation and queue admission. Python
`send_high_water_mark` and `receive_high_water_mark` are byte-valued `int`
properties and accept only the non-negative `uint64_t` range. The binding
passes each value to Core as an exact 8-byte option, and a getter returns
Core's 64-bit value as a Python `int`. `0` means unlimited.

The context passes byte-valued `core_hwm_memory_limit_bytes` and
`core_hwm_budget_bytes`, plus `core_hwm_profile`, unchanged to Core. Core applies
the profile ratio and distributes the result across physical directional
queues exactly once. Setting a directional HWM makes that direction a manual
override and excludes it from automatic HWM recalculation.
Context also provides `core_hwm_budget_snapshot()` and
`reset_core_hwm_budget_metrics()`. If an explicit input exceeds a finite hard limit Core
detected, the binding preserves the existing configuration error corresponding
to `EINVAL` and does not clamp the value.

Core decides backpressure when the accounted bytes retained by a pipe reach
the applied HWM. The Python binding does not recount messages and passes the
native result through the existing submit and error contract.
`monitor_open(events=..., monitor_hwm_bytes=...)` accepts a non-negative
`uint64_t`-range Python `int`. Zero selects the Core monitor default; a positive
value is forwarded unchanged, with no message-count alias or conversion. Planned,
applied, and deferred HWM and in-flight usage in `MonitorStatus` are byte-valued
Python `int` fields. Pending-message counts remain display diagnostics; no
slot, message-unit, size-cap, or connection-bucket property is exposed.
`snd_pending_bytes` and `rcv_pending_bytes` are separate byte values.

The Core budget snapshot projects ABI version/size, configured/resolved
memory limits, configured/effective budgets, planned/applied/manual-reserved
HWM, Core-queue/application/current/peak/provisional accounted bytes,
completion current/peak/pending and total-messaging values, monitor/instance
aggregates, application/completion queue counts,
`outstanding_application_lease_count`, `retired_queue_count`,
`deferred_origin_credit_bytes`, oversize/blocked/aggregate flags,
`budget_generation`, and `measurement_epoch` as Python `int`/boolean values.
`application_accounted_bytes` and those three owner-lifecycle fields are
ABI-reserved and always zero. Reset preserves current, pending, and queue-count
gauges, rebases both peaks to current, clears epoch counters, and increments
`measurement_epoch`. An ABI version/size mismatch is an unsupported error.

## Ownership and lifetime

- `Context` owns the native context and releases it via `close()` or context-manager exit.
- A socket, monitor, poller, or timer owns the native handle it creates. A call that uses the handle after a successful `close()` is not allowed.
- `Message.from_(value)` creates a native message independent of the caller's value. After a successful send submit, native ownership of the message part moves to the Core send path.
- `Message.copy()` returns a message that can be closed independently of the source.
- `Received` is a receive storage the caller creates. On a successful `recv_into(received)`, the parts and routing metadata are recorded into `Received`; native parts are released on `close()` or context-manager exit.
- For each part of `Received`, `data` returns a Python-owned snapshot `memoryview` and `to_bytes()`/`to_bytes_list()` return `bytes` copies. These values stay valid after `Received` is closed or reused for the next receive.
- `ReceivedMessage.read_into(buffer, offset=0) -> int` copies `min(len(buffer), size - offset)` bytes of the part payload, starting at `offset`, into the caller's writable `buffer` and returns that count. A non-writable or non-buffer-protocol object raises `TypeError`; `offset < 0` or `offset > size` raises `ValueError`. It allocates no new payload storage, and the C extension path creates no Python object either. The copied bytes live in the caller's buffer, so they have the same snapshot meaning as `to_bytes()` and are unaffected by a later `close()`. A call after the part is closed raises the same error as `to_bytes()`.


`Received` and `TopicMessage` preserve native parts, routing ID, reply token, topic, and
multipart framing, released through `close()`, context-manager exit, or storage reuse.
The [common receive ownership contract](../README.en.md#receive-ownership) defines the boundary with receive accounting.

## Send/receive and no-data

- Send/request builder completion boundaries follow the [async completion surface policy](../async-coroutine-policy.en.md);
  completion joins and cancellation follow the [async execution model](../async-execution-model.en.md).
- Reply and publish end with synchronous `submit()`. Only a separate `PublishOp` provides publish
  flags.
- The runtime submits every part collected by a builder to the Core whole-message API once as a native array and count.
  Receive uses a reusable native array, capacity, and count; when the array is too small, it grows
  to the required size and retries the same unconsumed record.
- Caller-provided receive with `RecvFlags.DONT_WAIT` returns `False` when no message is available.
- Direct-return control APIs such as timer and monitor return `None` when no value is pending.
- An actual native failure is delivered through its corresponding error type and is not hidden as
  no-data.

DEALER and ROUTER request/reply preserve Core routing metadata and `ReplyToken`.
`Received.routing_id` from ROUTER receive is a routing ID and is not converted into another identity
type. The single-part accessor is named `single_part_or_throw()`, matching the implementation and
contract tests.

### Explicit batches

The native Python binding provides the following synchronous methods on PAIR,
DEALER, ROUTER, and STREAM. Both use `DONT_WAIT` and preserve record order.

- `socket.recv_batch(max_records: int) -> RecvBatchResult` takes a positive
  limit. The result contains `records: list[Received]`, `result: RecvResult`,
  and `internal_errno: int`. `OK` means the limit was reached. `NO_DATA` and
  any other Core receive result mark the first unsuccessful receive. Each
  returned `Received` owns its parts and metadata. Close it as usual.
  The receive capacity is eight parts per record. If Core returns
  `BUFFER_TOO_SMALL`, `recv_into` can receive that record. On a STREAM in
  PACKET mode each record contains the header and body in that order.
- `socket.send_batch(records: Iterable) -> SendBatchResult` accepts an iterable
  of part sequences for PAIR and DEALER or `(routing_id, parts)` pairs for ROUTER
  and STREAM. A `Received` can also represent a record, using its parts and,
  for routed sends, its routing ID. STREAM sends take one wire part per record.
  A STREAM PACKET relay assembles its header and body into that wire part.
  The result contains `accepted_count: int`, `result: SubmitResult`,
  `unsubmitted: list`, and `internal_errno: int`. `OK` means every record was
  accepted. Otherwise `unsubmitted` holds the original records from the first
  unsuccessful send onward. Only the accepted prefix's `Message` parts are
  consumed. A `Message` may belong to only one record per batch. A validation
  or staging exception before submission leaves caller-owned parts open.
  Send batch performs ordinary sends without creating admission completions.

[Common batch ownership contract](../message-ownership.ko.md#submit-경계와-명시적-batch)

### Poller and monitor

`Poller` uses `add_socket`, `modify_socket`, and `remove_socket` for sockets, `add_fd`, `modify_fd`, and
`remove_fd` for file descriptors, and `add_timer` and `remove_timer` for timers. Use `add_monitor`,
`modify_monitor`, and `remove_monitor` for monitors. `wait(events, timeout_ms)` fills the `PollEvents`
created by `create_poll_events(capacity)`. `events.event(index)` returns a `PollEvent` with `source_kind`,
`slot`, `revents`, and `fd`.

`MonitorStatus` reflects Core ABI v4 under the
[common MonitorStatus contract](../README.en.md#monitorstatus). `abi_version` and `struct_size` are
diagnostic values for verifying the returned layout. The
[common MonitorEvent contract](../README.en.md#monitorevent) defines the meaning and native layout of the
`MonitorEvent` fields `event`, `value`, `routing_id`, `local_addr`, `remote_addr`, `connection_id`,
`transport_lane`, `flags`.

## Time units

Socket and context options take Core option values as integer milliseconds. A request `timeout` takes
seconds as a `float`, following Python convention. APIs whose names lack an `_ms` suffix are shown in **bold**.

| API | Unit | Type | Note |
|---|---|---|---|
| `CommonSocketOptions.linger_ms`, `send_timeout_ms`, `receive_timeout_ms`, `connect_timeout_ms` | milliseconds | `int` | Core option value as is (`-1` means infinite, per Core) |
| `CommonSocketOptions.reconnect_interval_ms`, `reconnect_interval_max_ms`, `submit_retry_timeout_ms` | milliseconds | `int` | Core option value as is |
| `DealerSocketOptions.request_timeout_ms`, `RouterSocketOptions.request_timeout_ms` | milliseconds | `int` | Core option value as is |
| **`ContextOptions.auto_hwm_recalc_debounce`** | milliseconds | `int` | Core `AUTO_HWM_RECALC_DEBOUNCE_MS` |
| **`RequestOp.timeout(timeout)`** | seconds | `float` | `None` or `0` uses the socket's `request_timeout_ms` (Core `timeout_ms == 0`). A value beyond Core's `uint32` millisecond range raises `ValueError` |
| `Poller.wait(events, timeout_ms)` | milliseconds | `int` | |
| `Timer.start(interval_ns, repeat_count)` | nanoseconds | `int` | |

## Receive flow state

`ReceiveFlowState` is an `IntEnum` with `RUNNING = 0` and `PAUSED = 1`.
`Socket.set_receive_flow_state(state)` returns `None` and raises `ConfigError` carrying
the failed native `ConfigResult` and errno.
State, result, and monitor projection follow the [common receive-flow contract](../README.en.md#receive-flow-projection).

## Error

Function-family errors preserve the 66 non-OK codes in the
[common error code table](../README.en.md#error-code-table). Each function family has a `*Result` enum for
these codes. `ErrorCode` enumerates Core-specific errno values.

A call that returns a Core result gives its matching Python error `result`,
`code`, and `internal_errno`. An input-format error can be checked before the
call, but a native operation failure is never turned into a plain
`ValueError`. `SubmitError`, `RequestError`, `RecvError`, `BindError`,
`ConnectError`, `ConfigError`, `CloseError`, and `HandlerError` are all in
the `ZlinkError` family.

## Python version and the type package

Public annotations use a form the Python 3.9 parser and runtime can
resolve. The package root includes `py.typed`. Public contract type
checking targets the Python 3.9 target `pyrightconfig.json` specifies, and
`src/zlink/contracts`.

## Related documents

- Usage follows the [Python guide](../../guide/python/index.en.md).
- The reference for Core functions and layout is the repository's `core/include/zlink.h` and the Core spec.
- Implementation detail and callback/native lifetime explanations belong to the internals documents, not this one.

## Pull completion public contract

Python package information follows its [distribution metadata](../../../python/pyproject.toml); the Core ABI version follows [Core release metadata](../../../../VERSION).

Python provides blocking `submit_sync()` and `submit()` returning a result object (`SendSubmission`/`RequestSubmission`: `result` and `admitted`, plus `reply` for a request).
The result accessors are read-only properties. Read the initial result through `submission.result`,
wait for admission with `await submission.admitted`, and wait for a request's response with `await submission.reply`.
Caller wait cancellation is expressed through awaitable cancellation.

Native completion IDs, `user_context`, and raw drain are not public APIs.
Submission results follow the [common result projection](../README.en.md#submit-result-projection);
completion joins, lifetime, and progress conditions for `PollEventFlag.POLLCOMPLETION` follow the
[async execution model](../async-execution-model.en.md).

`Poller.add_monitor(monitor: MonitorSocket, events: PollEventFlag, slot: int) -> None`,
`Poller.modify_monitor(monitor: MonitorSocket, events: PollEventFlag) -> None` and
`Poller.remove_monitor(monitor: MonitorSocket) -> None` register, modify and remove a socket monitor as a
poller source (common spec "Monitor sources in `Poller`"); the existing `add_socket/modify_socket/remove_socket`
also accept a monitor. The result of a monitor mask follows the common spec "Monitor sources in `Poller`".
Drain with `monitor.recv(RecvFlags.DONT_WAIT)` after readiness; the poll event
reports the monitor through the same slot and source kind as a socket.

Only module-private `_reply_token_from_native` creates a `ReplyToken`; public construction and
serialization are rejected. The factory fills private `_owner` and `_value` through
`object.__new__(ReplyToken)` and `object.__setattr__`. Equality and hashing use both owner identity and
the opaque value. `StreamPacket` is an empty reusable output. Publish preserves its existing flags and
synchronous submit semantics on a `PublishOp` separate from send. A token provides no raw property,
`int()` conversion, ordering, or `close()`. Concurrent recv into the same output is invalid-state.
Message references remain valid only until the next recv entry or `close()`. Before the first
bind/connect, the `recv_mode` setter accepts only `RAW` and `PACKET` and rejects `UNSPECIFIED`.

### Public interface

```python
class SendSubmission:
    @property
    def result(self) -> SubmitResult: ...        # OK | BACKPRESSURED, submit-time snapshot
    @property
    def admitted(self) -> Awaitable[None]: ...   # completed when result is OK

class RequestSubmission:
    @property
    def result(self) -> SubmitResult: ...
    @property
    def admitted(self) -> Awaitable[None]: ...
    @property
    def reply(self) -> Awaitable[list[Message]]: ...   # completes after successful admission

class SendOp(Protocol):
    def message(self, payload) -> "SendOp": ...
    def messages(self, *payloads) -> "SendOp": ...
    def submit(self) -> SendSubmission: ...
    def submit_sync(self) -> None: ...

class RequestOp(Protocol):
    def message(self, payload) -> "RequestOp": ...
    def messages(self, *payloads) -> "RequestOp": ...
    def timeout(self, timeout) -> "RequestOp": ...
    def submit(self) -> RequestSubmission: ...
    def submit_sync(self) -> list[Message]: ...

class ReplyOp(Protocol):
    def message(self, payload) -> "ReplyOp": ...
    def messages(self, *payloads) -> "ReplyOp": ...
    def submit(self) -> None: ...

class PublishOp(Protocol):
    def message(self, payload) -> "PublishOp": ...
    def messages(self, *payloads) -> "PublishOp": ...
    def flags(self, flags) -> "PublishOp": ...
    def submit(self) -> None: ...

@final
class ReplyToken:
    __slots__ = ("_owner", "_value")

    def __new__(cls) -> NoReturn:
        raise TypeError("ReplyToken is created by ROUTER request receive")

    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...
    def __repr__(self) -> str: return "ReplyToken()"
    def __copy__(self) -> "ReplyToken": return self
    def __deepcopy__(self, memo) -> "ReplyToken": return self
    def __reduce_ex__(self, protocol):
        raise TypeError("ReplyToken cannot be serialized")

class StreamRecvMode(IntEnum):
    UNSPECIFIED = 0
    RAW = 1
    PACKET = 2

class StreamSocketOptions(Protocol):
    @property
    def recv_mode(self) -> StreamRecvMode: ...

    @recv_mode.setter
    def recv_mode(self, mode: StreamRecvMode) -> None: ...

class StreamPacket:
    routing_id: Optional[RoutingId]
    header: Optional[Message]
    body: Optional[Message]

    def __init__(self) -> None: ...
    @property
    def is_empty(self) -> bool: ...
    def close(self) -> None: ...
    def __enter__(self) -> "StreamPacket": ...
    def __exit__(self, exc_type, exc, tb) -> None: ...

class Received:
    routing_id: Optional[RoutingId]
    reply_token: Optional[ReplyToken]

class StreamSocket:
    def send(self, routing_id: RoutingId) -> SendOp: ...
    def recv_into(
        self, received: Received, *, flags: int = 0
    ) -> bool: ...
    def recv_packet_into(
        self, out: StreamPacket, *, flags: RecvFlags = RecvFlags.NONE
    ) -> bool: ...
```

The operation-start signatures are PAIR `send() -> SendOp`, DEALER `send() -> SendOp` and
`request() -> RequestOp`, ROUTER `send(routing_id) -> SendOp`,
`request(routing_id) -> RequestOp`, and `reply(routing_id, token) -> ReplyOp`, and STREAM
`send(routing_id) -> SendOp`. A send factory captures the target in the builder. PUB and XPUB
`publish(topic)` return `PublishOp`. `Received.send()` returns a `SendOp` that captures the source
target, and `Received.reply()` returns a `ReplyOp` that captures the source RID and token.

The public Python surface contains no `RoutedSendOp`, `StreamSocket.send_async()` or `on_packet()`,
request callback argument, reply `_FlaggedFluentMessageOp` or flags, monitor `ignore_handler` or
`on_event`, timer `on_fire`, or pair/generation member.

Monitor provides `recv(*, flags=RecvFlags.NONE) -> Optional[MonitorEvent]`, `status()`, and `close()`.
Timer provides `start(interval_ns:int, repeat_count:int)`, `stop()`, `recv() -> Optional[int]`, and
`close()`. Monitor-event `connection_id` is used only for diagnostics and correlation, not as a
send/reply target or reconnect fence. The internal FFI enum mirror uses only
`ZLINK_OPT_PENDING_MAX_MSGS` and `ZLINK_OPT_PENDING_MAX_BYTES` and adds no public option property.

## Implementation and contract-test verification requirements

Verify the following using only public Python protocols, results, exceptions, and poller events. Each
item maps to one contract test.

**Operations and completion**

- Send/request expose only the flag-free awaitable and synchronous terminals in the Public interface
  section and retain request timeout.
- `publish(topic)` returns a separate `PublishOp` with publish flags and synchronous submit.
- Common completion, cancellation, and poller observations follow the
  [execution-model verification requirements](../async-execution-model.en.md#7-implementation-and-contract-test-verification-requirements).

**ReplyToken and STREAM**

- Public `ReplyToken()` and pickle serialization fail; `copy.copy()` and `copy.deepcopy()` return the
  same immutable valid token.
- Only tokens with the same owner and value are equal, and reply with a token from another owner fails
  before the native call.
- `recv_packet_into()` fills the output after success and leaves it empty on no-data or error. The output
  can be reused after `close()`.

**Received part copy**

- `ReceivedMessage.read_into()` raises `TypeError` for a read-only buffer and for an object without the
  buffer protocol.
- `offset < 0` and `offset > size` raise `ValueError`.
- The copy count is `min(len(buffer), size - offset)`: `len(buffer)` bytes from `offset` when
  `size - offset` is larger than `len(buffer)`, `size - offset` bytes when it is smaller, and 0 when
  `offset == size`.
- The copied contents stay intact after `Received.close()`, and a call on a closed part raises the same
  error as `to_bytes()`.
- Repeated calls do not increase the number of Python allocated blocks (C extension path).

**Pull eventing**

- Monitor and timer recv return no-data as `None` and expose events and fire counts without callbacks.
