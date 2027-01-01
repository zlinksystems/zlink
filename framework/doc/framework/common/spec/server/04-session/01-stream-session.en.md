---
title: "STREAM Server Session"
---

# STREAM Server Session

[Session topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Next: 02. Session And Actor Binding](02-session-actor-binding.en.md)

> Defines the public contract of the [STREAM session](../00-foundation/02-glossary.en.md#stream-session) —
> the execution unit that keeps packet framing and request correlation from the
> moment the server accepts one STREAM connection until it closes.

## 1. STREAM Session Overview

STREAM differs from conventional request-response communication. Connection
lifetime, peer identification, packet framing, and session lifecycle must be
considered before the payload of each individual request.

The framework treats STREAM as a header-based packet session and doesn't
hand the raw byte stream directly to the application. The framework decodes
the stream header, puts packet name and metadata into the dispatch context,
and delivers it to the session callback along with a payload that has not yet
been converted into a business object. The application only uses this session
callback; header framing, packet boundaries, and the payload conversion
surface are defined by this document and
[§6](#6-payload-conversion-and-the-codec-boundary).

The client-side contract of the
[Stream Connector](../00-foundation/02-glossary.en.md#stream-connector) — the client
library that connects to this STREAM model to exchange packets — is defined by the
[Common Spec](../../stream-connector/32-stream-connector.en.md), and the two documents
share the same wire contract. Per-language types and
signatures are fixed by the STREAM document in the
[per-language Server interface table of contents](../languages/README.en.md).

The following is outside the scope of this contract.

- **A recv loop the application runs directly.** The framework's internal
  `recv loop` manages receive order, cancellation, and backpressure, so the
  application doesn't drive a raw receive loop directly
  ([§4](#4-from-connection-accept-to-the-session-callback)).
- **Direct handling of raw chunks.** The application only sees payload in the
  packet units delivered by the session callback.
- **Custom header framing.** The header binary format is an internal protocol
  the framework and connector share — the application isn't given a setting
  to change this format.

## 2. Roles and Responsibilities

| Party | Responsibility |
|---|---|
| Application | Implements the session callback, uses the [packet name](../00-foundation/02-glossary.en.md#packet-name) to determine which packet to process, and uses the framework's common decoder surface. |
| Framework | After acquiring a managed queue permit, pulls one packet, decodes its header, runs the session callback, and manages registration, codec, and error boundaries. |
| Core | Handles actual STREAM transport send/receive, packet boundaries in `PACKET` mode, and the receive pipe HWM. |
| Connector (client side) | Implements the connection and reconnection behavior and the wire contract observed by the client. This document defines only the server side. |

- **Before the first bind in every language, the framework sets the Core STREAM socket to
  `PACKET` mode and receives application packets by pulling with
  `zlink_stream_recv_packet()`.** It does not register a Core STREAM packet callback or raw
  receive callback, and this rule is the same regardless of how a per-language binding
  expresses it. The pull path without a Core callback does not remove the Framework's public
  session lifecycle, packet, or error callbacks or change their call path. Those callbacks run
  behind the managed queue and serial execution gate.
- **The framework opens the address only after it is ready to receive connection events.** It opens that socket's
  monitor before the first bind, so it also receives the events of a connection made the moment the address opens. In
  the opposite order, a connection made in between is established but never gets a session.
- **It opens that monitor with the queue budget in [§9](#9-numbers-and-limits).** It does not leave the value to the Core
  default. The value is the same in every language and is not an application setting.
  [Core Monitoring §5](../../../../../../../core/doc/spec/core/06-monitoring.en.md#5-monitor-queue-byte-budget) defines what the budget
  means. It does not apply to the monitors of RouteMesh and ClientServer sockets.
- **The framework does not start a packet pull before it acquires a managed queue permit.**
  Draining Core packets without a permit would prevent the Core receive pipe HWM from acting as
  the backpressure boundary. This is an internal condition that the per-packet pull order in
  [§4](#4-from-connection-accept-to-the-session-callback) must satisfy.

The transport itself handles only header framing — it isn't responsible for
converting the payload into a business object. Session connect and disconnect
lifecycle callbacks are provided as a basic surface, and the error callback
delivers only a transport error attributed to that session, not an
application exception ([§7](#7-error-boundary)).

## 3. Registration and Startup Validation

A stream node is registered explicitly. Implicit registration based on
attributes or decorators isn't provided.

The following .NET excerpt shows how to register a bind endpoint, TLS, and
session type on one Stream node. This example illustrates common behavior and
doesn't require the same signature in other languages; the .NET
contract is defined by the
[.NET Configuration Interface](../languages/dotnet/interfaces/03-configuration-topology.en.md).

```csharp
// Obtained via AddStreamNode(name). name identifies this node inside the
// runtime and can't be registered twice.
public interface IZLinkStreamNodeBuilder
{
    // Required. The address the client connects to. Specify an endpoint
    // string or a single port.
    IZLinkStreamNodeBuilder Bind(string endpoint);
    IZLinkStreamNodeBuilder Bind(int port = 0);
    // Optional. Sets the host the socket opens on and the host advertised to
    // clients separately.
    // The meaning of the two values is defined by the Network Listener
    // Identity document (../02-channel-transport/04-network-listener-identity.en.md).
    IZLinkStreamNodeBuilder SetBindHost(string bindHost);
    IZLinkStreamNodeBuilder SetAdvertiseHost(string advertiseHost);
    // Optional. Cap on client-to-server complete message size (default 64 KiB). Value rule in §9.
    IZLinkStreamNodeBuilder MaxMessageSize(long bytes);
    // Optional. Core STREAM socket option. The items are defined by the per-language interface.
    IZLinkStreamSocketConfig ConfigureSocket();
    // Optional. Enabling TLS requires specifying the certificate/key paths together. Requiring a client certificate defaults to false (§3.1).
    IZLinkStreamNodeBuilder SetTlsServer(
        string certificatePath,
        string keyPath,
        bool requireClientCertificate = false);
    // Required. The session implementation that receives this node's packets. Only one session type per node.
    IZLinkStreamNodeBuilder AddSession<TSession>()
        where TSession : class, IZLinkSession;
}
```

```csharp
options
    .AddStreamNode("gateway")
    .Bind(7400)
    .SetBindHost("0.0.0.0")
    .SetAdvertiseHost("node-a.example.net")
    .MaxMessageSize(64 * 1024) // Cap on the complete STREAM message size received from client to server. Rule in §9.
    .SetTlsServer(
        "server.crt",
        "server.key",
        requireClientCertificate: true)
    .AddSession<GatewaySession>(); // Registers the single session type this node uses.
```

It must be clear at registration time that this node is a header-based packet
path.

### 3.1 TLS

A Stream node can use TLS. Enabling TLS requires specifying a certificate
path and key path together, and the same server TLS configuration specifies
whether a client certificate is required. The default is not to require
it; if set to require it, a connection that fails client-certificate
verification is rejected before a session is built. The client-side transport
choice is determined by the endpoint scheme
([Stream Connector §3](../../stream-connector/32-stream-connector.en.md)).

### 3.2 Startup Validation

The following fail as configuration errors before the host starts.

| Condition | Result |
|---|---|
| The stream node name is empty. | Fails startup as a configuration error. |
| The same stream node name was registered twice. | Node name is a runtime identifier, so this fails startup as a configuration error. |
| No bind endpoint. | Fails startup as a configuration error. |
| Two or more session types were registered on one node. | Fails startup as a configuration error. |
| The same session type was registered on two or more nodes in the same host. | The session type name is a key for finding its factory, so this fails startup as a configuration error. |
| TLS is enabled but the certificate path is empty. | Fails startup as a configuration error. |
| TLS is enabled but the key path is empty. | Fails startup as a configuration error. |
| A client certificate was required without configuring a TLS server. | Fails startup as a configuration error. |

## 4. From Connection Accept to the Session Callback

The framework internally owns the `recv loop` but doesn't expose a raw
receive loop as an application public surface. The application only uses the
session callback, and receive order, cancellation, backpressure, and header
framing are managed by the framework. Transport ingress in every framework
language follows this boundary.

```text
Core receive pipe (PACKET mode)
    -> Framework acquires a managed queue permit
    -> Framework pulls one packet
    -> header decode and managed queue entry
    -> session callback
```

- **The framework's internal `recv loop` acquires a managed queue permit before pulling one
  packet with `zlink_stream_recv_packet()`.** It decodes the pulled packet's header, puts the
  packet on the managed queue, and then runs the public session callback. Framework dispatch,
  DI, and logging can be applied consistently at this queue boundary.
- **The framework does not call `zlink_stream_recv_packet()` while it cannot acquire a
  permit.** Continuing to drain the next packet while unable to enqueue it would mean the Core
  receive pipe HWM no longer acts as the backpressure boundary. It neither discards a pulled
  packet because of backpressure nor redelivers the same packet to the callback (a packet with a
  slot that is not a current binding is governed by
  [Session–Actor Binding §5](02-session-actor-binding.en.md#5-bind-and-relay)). Because the permit is shared by the
  whole host, this pause applies to all supported sockets, not just that connection. Thresholds
  and state transitions are owned by
  [Application Job Queue And Backpressure §6](../01-execution/04-application-job-queue-and-backpressure.en.md#6-pressure-state-and-socket-control).

A Handler filter doesn't apply to STREAM session dispatch. The scope and
execution rules of filters on other dispatches are set by
[Framework API §8.1](../00-foundation/06-framework-api.en.md#10-handler-filter).

A session callback receives a dispatch context holding packet name, metadata,
request information and the packet's counterpart bound Actor, along with the
payload. The bound Actor is the packet's Actor slot resolved against the
current bindings; without a slot there is none. A packet with a slot that is
not a current binding is not delivered to the session callback
([Session–Actor Binding §5](02-session-actor-binding.en.md#5-bind-and-relay)).
The runtime preserves request header values inside the dispatch context, so
the application doesn't build a header object or pass it into a relay call
again. The
[routing ID](../00-foundation/02-glossary.en.md#routing-id) — the peer identity value
obtained from the `recv` result — is delivered to session dispatch without
information loss.

### 4.1 Transport Operation Teardown Boundary

When called from outside the Session, `Session.close()` returns once the transport close request
(`zlink_disconnect_rid` or the underlying stream close) has been submitted, without waiting for
a running packet handler to finish. To avoid deadlock, a packet handler that calls `close()` on
its own Session schedules closure and returns immediately. The framework completes transport
closure, callbacks, and resource cleanup asynchronously.

When physical stream close begins, the framework seals new packet admission and stops packet
pulls. [Core socket `zlink_close`](../../../../../../../core/doc/spec/core/socket/README.en.md#zlink_close)
owns completion of accepted native read/write operations and resource cleanup. The framework
observes Core's close result before cleaning up Session callbacks and managed resources.

<a id="close-linger"></a>
**Messages sent before the close.** When the server closes a connection that can still send, it gives the
client time to receive the messages that Core accepted before the close, whatever the close reason is.
[`session-closing`](../../stream-connector/32-stream-connector.en.md) is one of them, and the client needs
it to know the close reason. The framework leaves this wait to Core by setting the linger of the STREAM
socket to the following value. It doesn't wait or resend on its own.

| When | Linger of the STREAM socket |
|---|---|
| From socket creation, while the host runs | 1 second |
| A normal `Shutdown` closes the sessions and the listener | The shorter of the remaining [deadline](../00-foundation/02-glossary.en.md#drain-deadline) and the value above |
| The deadline has passed, the stop is forced, or startup failed | 0 |

- Closing one session while the host runs closes only that connection with
  [`zlink_disconnect_rid`](../../../../../../../core/doc/spec/core/socket/08-stream.en.md#9-peer-routing-id-and-connection-termination).
  This call takes no linger of its own, so the value is set when the socket is created.
- A normal `Shutdown` computes the time left until the same host deadline again for each socket, just
  before it closes that socket. It submits `session-closing` (`ServerDrain`) to each open session and then
  closes the connection. The order of the steps and the default deadline are owned by
  [Host relocation flow](../05-location-relocation/05-host-relocation-flow.en.md).
- A forced stop sets the linger to 0 before it closes the sessions. If a connection that was closed
  normally just before is still waiting for its peer, the stop can take up to 1 second longer.
- This time doesn't guarantee delivery. If the client doesn't receive within it, the remaining messages can
  be discarded and the client can see `TransportError`. On a connection that the peer already closed or
  whose transport was lost, `session-closing` doesn't arrive.
- The limit is 1 second so that a client that doesn't read can't hold the stop of the host for long.
- The default is the same in every language. .NET can set a value to use instead of 1 second with
  [`IZLinkStreamSocketConfig.Linger`](../languages/dotnet/interfaces/03-configuration-topology.en.md).
  That setting doesn't change the 0 in the third row.

## 5. Reply Correlation

The `Response` and `Error` a session builds return the original request's
request sequence as-is. The client only uses this sequence to find the
pending request.

- The `Response`/`Error` header doesn't carry a packet name. A reply doesn't
  select a handler, so that field isn't needed, and filling it with a
  different value per language only breaks diagnostics.
- The typed reply's decode type is the type the client specified at call
  time — not selected by name.
- `Error` also returns the same sequence.

The full rule is defined by the reply correlation contract in the
[Message Model](../00-foundation/05-message-model.en.md).

A STREAM request handler does not receive the client's request deadline. A handler that waits for another
object's reply sets the deadline of that wait itself.

## 6. Payload Conversion and the Codec Boundary

The framework's basic surface only provides session, session context,
stream, and message. Object conversion is handled by a separate codec
extension operating on the framework message, not the raw transport message,
and a specific codec implementation isn't directly mixed into raw transport
or the framework's basic runtime.

A session handler doesn't directly call a per-codec helper. Business code uses
the same decode surface regardless of whether the codec is JSON, Protobuf,
MessagePack, or custom.

The server framework, HTTP client host, and stream connector share the codec
number, content-type, and typed-payload-selection contract, but don't share a
registry instance. The server owns a per-server-root registry, the HTTP
client owns a per-host registry
([HTTP Client §5](../../http-client/12-http-client.en.md#5-codec)), and the
connector owns a per-connector-instance typed codec option
([Stream Connector §5.4](../../stream-connector/32-stream-connector.en.md#54-codec)).

## 7. Error Boundary

| Error | Where it goes |
|---|---|
| A transport error attributed to that session | Delivered to the session error callback. |
| Handshake failure | A failure before the session was built, so there's no target for a session callback. It is recorded only in runtime monitoring. |
| A socket/node-level error | Can't be attributed to a single specific session, so a session callback isn't run — it's recorded in runtime monitoring. |
| An application handler exception | Not a transport error, so the session error callback isn't run — the handler exception-handling path is used instead. |
| Session object creation failure (the registered session type's factory or DI ends with an exception) | Follows the "Session creation failure" rule below. There is no session, so the session error callback isn't run. |

**A session is created once per connection.** A [STREAM session](../00-foundation/02-glossary.en.md#stream-session) is one per connection. The framework decides session object creation (calling the registered session type's factory or DI) once, at that connection's session admission boundary. Even if connection setup and the first packet overlap, the factory runs once and the packet uses that result as is (the created session, or the creation failure below). The framework never builds a session object only to discard it, because the application's constructor side effects would run twice.

**A session is created only after the connection is confirmed.** The framework creates the session when it processes the Core `CONNECTION_READY` event that reports the connection as ready (the one with the [`CONNECTION_READY_EDGE`](../../../../../../../core/doc/spec/core/06-monitoring.en.md#32-value-and-flags) flag). A packet never causes a session to be created, so a late packet of an ended connection can't create the session again.

- A packet can be read before the event. The framework doesn't deliver that packet to a handler. It keeps the packet, with its permit, in one line per connection in the order read. Once the session is created, the packets in the line are delivered first in that order, and a packet read later doesn't overtake them. For a packet in the line, the [authentication admission decision](03-authentication-admission.en.md#12-decision) is made at this delivery, not right after its header is parsed. The line has no limit of its own. A waiting packet counts toward the limit of [Application Job Queue §3](../01-execution/04-application-job-queue-and-backpressure.en.md#3-ordinary-ingress-permit-order) like any other waiting job.
- If `CONNECTION_READY` hasn't arrived when the Stream node's heartbeat timeout has passed since the first packet entered the line, the framework ends the wait without creating a session. This time doesn't stop while the reader waits for a permit. When the framework decides that it has passed, it first processes, in order, the monitor events that have arrived by the time of that decision, and ends the wait only if the event isn't among them. If events keep arriving and this processing doesn't end, the framework decides from the events processed by the time another heartbeat timeout has passed since the decision began. A `CONNECTION_READY` that arrives after the wait has ended is ignored by means of the memory below, because the connection is already being closed. This way, time during which the host was stalled doesn't close a live connection.
- When the wait ends without a session, because of this time limit, the end of the connection (`DISCONNECTED`), or host shutdown, the framework discards the packets in the line and returns their permits. If the time limit ended it, the framework also closes the transport connection. There is no session, so no session callback runs. A wait ended by the time limit is recorded only in runtime monitoring, like the handshake failure in the table above.
- The framework remembers the routing ID of an ended connection to return the permits of its late packets early and to ignore the late event above. The number remembered may be limited. A connection has only one `CONNECTION_READY`, so the session isn't created twice even when that memory is gone. If a connection ended by the time limit has dropped out of that memory when its `CONNECTION_READY` arrives, the session is created once and ends like any other session with the `DISCONNECTED` of the close already started.

**Session creation failure.** When the framework can't build the session object for one connection (whether or not a packet is waiting), it does the following exactly once at that connection's session admission boundary.

- It records the original exception once in the existing runtime logger at `Error` level, regardless of debug settings.
- If packets are waiting in the line, it doesn't deliver the first one to a handler and ends that packet's message flow with `outcome=failed`, `reason=session_creation_failed` ([Message-flow tracing §3.1](../06-observability/03-message-flow-tracing.en.md#31-closed-values-shared-by-every-language)). A `Request` ends with an `Error` reply (`InternalFailure`) carrying the same sequence; that reply is submitted first, then the `session-closing` below, and then the transport close of [§4.1](#41-transport-operation-teardown-boundary) starts. The other packets in the line aren't delivered. The permit of every packet in the line, including the first, is returned once. An authentication request ended by the creation failure isn't added to the in-flight authentication count. With no waiting packet, there is no message, so no message-flow record is made.
- It closes that connection with the `session-closing` control packet's close reason `TransportError`, and the diagnostic text states that session creation failed. No new close reason is added — the meaning of `TransportError` covers this case, and the close reason is the closed set of [Stream Connector §6.2](../../stream-connector/32-stream-connector.en.md#62-close-reason), and the client treats this connection like a transport failure in which the server couldn't open a session. `ProtocolError` means a client violation and isn't used.
- If the connection has already ended, the framework submits neither the reply nor `session-closing`, and only records the exception and cleans up.
- A creation failure of one connection doesn't end the process or any other connection.

The session error callback is limited to surfacing a monitor-observable
transport error at the session level. When a connection that has a session ends with Core monitor's `DISCONNECTED`
event, the framework in all four languages runs the session error callback once with the
`TransportError` kind and then performs the existing connection-close handling. That error carries the
`zlink_disconnect_reason_t` value Core reported in the event's `value` in an optional field (named
`disconnectReason`, `DisconnectReason`, or `disconnect_reason()` in each exact interface). The field
exists only on errors produced by `DISCONNECTED`, and `UNKNOWN` (0) counts as present
([Core monitoring §3.2](../../../../../../../core/doc/spec/core/06-monitoring.en.md#32-value-and-flags)). A value in the public list of close
reasons is carried unchanged; the framework doesn't interpret it or turn it into another close reason. In all four
languages, a value that isn't in the list is carried as `UNKNOWN` (0), and the error callback and the connection-close
handling run exactly as they do for a value in the list.

A server STREAM session follows the heartbeat rule of [Stream Connector §6](../../stream-connector/32-stream-connector.en.md#6-connection-lifecycle). The heartbeat interval and timeout default to that section's defaults and can be changed in the Stream node configuration. On the server, the result of the no-inbound timeout is closing the session with `heartbeat_timeout`, not reconnecting.

While a session reader is waiting for a host application job permit before reading its next frame
([authentication admission §1.2](03-authentication-admission.en.md#12-decision),
[application job queue §3](../01-execution/04-application-job-queue-and-backpressure.en.md#3-ordinary-ingress-permit-order)), the session's no-inbound
deadline and idle deadline aren't evaluated, because the wait is caused by the host, not the peer. Once the permit is
granted, both deadlines are measured again from that moment. The server keeps sending heartbeat pings at the
interval during the wait. (#5583)

The reader that reads the session's frames confirms the expiry of the no-inbound deadline and the idle deadline. A timer only tells the reader that a deadline is due and doesn't close the session itself. The reader first reads the complete frames that have already arrived and applies them to the deadlines, and closes only the sessions whose deadline is still past. A session whose ping or packet hasn't been read yet because of host delay isn't closed as expired before the limit below is reached. A partially received frame doesn't renew a deadline. (#5637)

The expiry of a session whose deadline has passed is confirmed at the earlier of these two points.

- **When the socket is found empty:** a receive attempt that started after the deadline passed answers that there is no more complete frame to read. A receive attempt that started before the deadline passed isn't evidence. Stopping because the receive round reached its limit doesn't mean that the socket is empty either. A reader that is told a deadline is due makes this receive attempt without waiting for new input.
- **When the number of frames read reaches the limit:** without the socket becoming empty, the number of complete frames this Stream node has read since the deadline passed reaches 64 times the number of connections it had when the deadline became due. Frames of any session count. The limits of one receive round still follow [application job queue §4](../01-execution/04-application-job-queue-and-backpressure.en.md#4-reading-multiple-items-from-the-socket-implementation).

This limit exists so that a silent session ends even when input on other sessions never stops. Expiry can therefore be confirmed later than the deadline while the socket stays busy. The limit isn't a duration, so that a session isn't closed only because the reader had no chance to run. Core takes turns among the connections that have something to read, so a frame that has already arrived is normally read long before the limit. Even when many sessions wait for confirmation, a receive round doesn't check all of them again.
Each session's ping times are the time the connection was established plus multiples of the interval. The first ping is sent at connection time + interval. If execution is late and several ping times have passed, one ping is sent, and the next ping is sent at the next future time on the same multiples.

Application idle closing runs only when the Stream node idle timeout is set to a positive value. The default is 0, and 0 means no idle closing. When enabled, a session whose last application packet arrived more than the idle timeout ago is closed with `idle_timeout`. Heartbeat control frames don't count as application activity. If the no-inbound deadline and the idle deadline have both passed, the session closes with `heartbeat_timeout`.

The heartbeat interval and timeout must be positive, and the timeout must be greater than the interval. The idle timeout must be 0 or greater. A configuration that breaks these conditions is rejected as a configuration error before the host starts.

The termination reason when a session closes matches the closed set in
[Stream Connector §6.2](../../stream-connector/32-stream-connector.en.md#62-close-reason),
and the corresponding instrument is owned by
[runtime-metrics §6](../06-observability/02-runtime-metrics.en.md).

## 8. From Session to Actor

A session callback doesn't directly change [Spot](../00-foundation/02-glossary.en.md#spot)
state. It only submits an Actor dispatch or Spot call
([Stage Wrapper On Spot §3](../03-spot-actor/07-stage-wrapper-on-spot.en.md#3-preserving-the-spot-turn)).

Even if the Actor is on a different [MeshNode](../00-foundation/02-glossary.en.md#meshnode),
the physical STREAM socket and session object stay on the current session
[owner](../00-foundation/02-glossary.en.md#owner) node. The only things that cross a node
boundary are the four application-path record kinds in the following diagram
and the three relocation control record kinds (42, 43, 44) exchanged only
while the Actor is relocating. This diagram is a physical-layer diagram
showing only what stays on which node and what crosses the boundary — the
logical order of bind, relay, and replacement is defined by the diagram in
[Session And Actor Binding](02-session-actor-binding.en.md).

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Session owner node
    participant A as Actor owner node

    Note over S: physical STREAM socket and session object stay here
    C->>S: STREAM packet
    S->>A: [request] command 38 boundSessionBind · bind the Actor to this session
    A-->>S: [reply] bind terminal
    C->>S: STREAM packet
    S->>A: [send] command 24 actorSend · relay, attaching session sequence
    A->>S: [send] command 36 boundSessionSend · Actor->session push
    S-->>C: deliver push
    Note over A: when a duplicate bind from another session is accepted under binding §6,<br/>send command 51 boundSessionReplaced to the previous session owner node
    C-xS: connection ends
    S->>A: disconnect notification · the Actor turn cleans up that binding after the callback
```

While the Actor is relocating to another node, the relocation coordinator and
target runtime send commands 42, 43, 44 to the Session owner node. Their
order and the Session owner's responsibility are defined by
[Session And Actor Binding "8. The Session's Responsibility During Actor Relocation"](02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation).

The framework delivers only these records between MeshNodes and doesn't
expose the target Node RID,
[binding generation](../00-foundation/02-glossary.en.md#binding-generation) (the order in
which a binding was replaced within the same session owner process
lifecycle), the authority fence, or these commands' codec to the application.
When a session closes, the disconnect notification carries the identity of the current
binding, so a late-arriving close from a previous bind can't release a new
binding.

The contract for passing a packet received by a session to the Actor,
rebinding and replacement of the previous connection, and the Session's
responsibility during Actor relocation is defined by
[Session And Actor Binding](02-session-actor-binding.en.md). In particular,
the order in which the previous connection is cleaned up when a new session
binds the same Actor is defined by
[Session And Actor Binding "6. Rebind And Replacing The Previous Connection"](02-session-actor-binding.en.md#6-rebind-and-replacing-the-previous-connection),
and the responsibility the physical session carries while the Actor
relocates to another node is defined by
[Session And Actor Binding "8. The Session's Responsibility During Actor Relocation"](02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation).

## 9. Numbers and Limits

| Item | Value | Scope |
|---|---|---|
| [`MaxMessageSize`](../00-foundation/02-glossary.en.md#max-message-size) | Default `64 KiB` | The complete inbound message (the sum of header bytes and payload bytes, excluding the 6-byte prefix). Applies only to messages coming from client to server, not to messages sent from server to client. |
| Queue budget of the STREAM listener monitor (`monitor_hwm_bytes`) | `134,217,728` bytes (128 MiB) | The one monitor opened for each listener socket of a Stream node. It is a finite cap, not a preallocated size. |

A `MaxMessageSize` of `0` is delivered to Core as `-1`, meaning no separate Framework cap is used.
A positive value is a finite cap, and a negative value is a startup
configuration error.

A message above the cap isn't delivered to the session handler even
partially; the server records `EMSGSIZE` and closes the connection. No error
code is sent to a raw client, so the client observes only the connection
closing.

The host permit rule shared by STREAM packets and cross-node Session records
is owned by
[Application Job Queue And Backpressure "3. Ordinary Ingress Permit Order"](../01-execution/04-application-job-queue-and-backpressure.en.md#3-ordinary-ingress-permit-order).

## 10. Verification Requirements

The following items are confirmed using only the public surface — the session
registration builder, session callback and dispatch context, the send
result/connection termination a client observes, `Response`/`Error` headers,
and the inter-node wire records. Each item leads to one contract test.

**Connection and dispatch**

- A client that connects the moment the address opens and sends a request at once also gets a session and receives
  exactly one reply. When opening the monitor is delayed, the address opens only after it.
- When a Stream node starts, the call that opens the listener's monitor passes the queue budget in
  [§9](#9-numbers-and-limits). The public surface can't show this, so it is confirmed as a white-box invariant.
- A packet a client sends with no slot or with a slot that is a current
  binding reaches the session callback as a dispatch context holding packet
  name, metadata, payload and, when it has an Actor slot, that bound Actor.
- The public surface and execution of session lifecycle, packet, and error
  callbacks do not change on the STREAM packet-pull path, and packets with no
  slot or with a slot that is a current binding reach the public session callback.
- While the session callback can't consume the managed queue, a client that
  keeps sending stalls at the Core receive pipe HWM on the client side. Once
  the queue drains, packets delivered to the session callback reach it in order exactly once each —
  none are dropped because of backpressure or delivered twice. §2's `PACKET` mode rule and §4's managed
  queue rule are confirmed by this observation.
- The dispatch context's [routing ID](../00-foundation/02-glossary.en.md#routing-id) equals
  the peer identity value from the recv result.
- When the connector authenticates and sends a packet, authentication and
  packet dispatch complete on the session node.
- Terminating the stream fails a pending request, and messaging resumes
  after authenticating and binding on a new session.
- In a normal `Shutdown` with the default linger and 1 second or more left until the deadline, a client that stays connected and keeps
  reading receives the application message sent just before the close and then `session-closing`, and sees
  `ServerDrain` as the public close reason. This holds for TCP, TLS, WS, and WSS.
- On a host whose other work has ended, call `Shutdown` with a deadline that is long enough and measure until
  it returns. Both without clients and with 100 connected clients that neither read nor close, it ends as
  `Stopped`/`None`, and the two times differ by no more than 2 seconds.
- A test that controls the clock confirms the expiry rules of [§7](#7-error-boundary). It uses two connections, so the
  limit is 128 frames. In the first two items the socket never becomes empty.
  - After the deadline, the reader reads 65 frames of the other session and then, as the 66th, a heartbeat. The session
    that sent the heartbeat isn't closed as silent.
  - A session that sends nothing isn't closed while the reader has read up to 127 frames of the other session. It is
    closed with `heartbeat_timeout` when the 128th is read.
  - If a receive attempt that started after the deadline finds the socket empty, the session closes even before the
    limit.
  - Reading a heartbeat doesn't extend the idle deadline.

**Registration**

- Registering two session types on the same node fails startup as a
  configuration error. Each remaining condition in
  [§3.2](#32-startup-validation) also produces the same result.
- Sending a message above `MaxMessageSize` closes the connection without the
  session handler receiving any part of that message. `EMSGSIZE` is recorded
  on the server side, and the client observes only the termination.

**Response and error**

- A `Response`/`Error` header a session builds has no packet name, and the
  client matches by request sequence alone to complete normally.
- Handshake failure and socket-level errors don't run the session error
  callback and are only recorded in runtime monitoring.
- When the session factory throws, with and without a waiting packet alike, the original exception is recorded once at Error. If the connection is still open, the client observes the disconnect with close reason `TransportError`, and before that, if the first packet is a `Request`, it receives an `Error(InternalFailure)` reply. Other connections on the same host keep working.
- On a connection where connection setup and the first packet overlap (order forced by delay injection), the session factory runs exactly once and the first packet goes to that session's handler.
- Packets read before `CONNECTION_READY` are delivered in the order read once the session is created, and hold their
  permits until then. Packets of other connections continue to be processed while permits remain.
- A late packet of an ended connection returns its permit without running the session factory or a session callback, even
  when the framework no longer remembers that routing ID.
- When the heartbeat timeout passes or the host shuts down without `CONNECTION_READY`, neither the session factory nor a
  session callback runs, and every permit is returned. A `CONNECTION_READY` that has already arrived when the
  time limit is checked creates the session once.
- Even when monitor events of other connections keep arriving, the wait of a connection without CONNECTION_READY ends within the time above and its permit is returned.
- In the error callback of a session that ended with Core's `DISCONNECTED` event, the event's
  `zlink_disconnect_reason_t` value can be read. A value in the public list of close reasons equals the value Core
  reported, and a value that isn't in the list is `UNKNOWN` (0) in all four languages. In that case too, the error callback
  and the disconnect callback each run once and the session is cleaned up.

**The path to the Actor**

- Binding and relaying to an Actor on a different MeshNode keeps the
  physical STREAM socket on the session owner node, and only command
  38/24/36/51 records are exchanged between nodes. During Actor relocation,
  commands 42/43/44 are added to this, and no other record is exchanged.

---

[Session topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Next: 02. Session And Actor Binding](02-session-actor-binding.en.md)
