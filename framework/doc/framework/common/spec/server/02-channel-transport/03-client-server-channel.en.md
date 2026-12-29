---
title: "ClientServer Channel"
---

# ClientServer Channel

[Channel·Transport topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 02. Channel Messaging](02-channel-messaging.en.md) · [Next: 04. Network Listener Identity](04-network-listener-identity.en.md)

> A [ClientServer Channel](../00-foundation/02-glossary.en.md#clientserver-channel) is a one-directional service boundary where the Client
> starts a send or request and the Server runs a handler and replies to the
> request. This document defines role registration, endpoint discovery, weight-
> based target selection, and the drain and restart contract.

## 1. ClientServer Channel Overview

| Role | Business calls it can start | Handling a received message |
|---|---|---|
| `Client` | Selects one [Ready](../00-foundation/02-glossary.en.md#ready) server (finished initialization and discovery so it can receive application messages) and starts a send or request. | Doesn't receive a message sent first by the Server without a Client request. It receives only a reply matching a request the Client started, as that request's result. |
| `Server` | Can't start a new business send or request targeting a connected Client. | Runs the handler for a send or request the Client sent. A request handler replies using the received reply token. |

In other words, on a ClientServer Channel, the only thing a Server can send a
Client is the reply to a request the Client started first. If the Server needs
to send a notification or event first, it must call through a separately
registered RouteMesh, not a ClientServer connection.

A [ClientServer Channel](../00-foundation/02-glossary.en.md#clientserver-channel) isn't a
[RouteMesh](../00-foundation/02-glossary.en.md#routemesh) option. It doesn't provide the
following functionality.

- [Node direct](../00-foundation/02-glossary.en.md#node-direct) (where a caller targets one specific
  [MeshNode](../00-foundation/02-glossary.en.md#meshnode) — a runtime node that sends or receives
  messages within a RouteMesh — by giving both the MeshName and the target RID) between
  MeshNodes
- Spot and Actor messaging
- [Logical Multicast](../00-foundation/02-glossary.en.md#logical-multicast) (delivering one message to
  multiple Spots of the same Channel by ChannelName and topic)
- Connecting a different RouteMesh on its behalf or relaying messages

This restriction means ClientServer transport doesn't automatically substitute
for the functionality above. An application in the same process can register
ClientServer and RouteMesh separately under different
[ChannelName](../00-foundation/02-glossary.en.md#channelname) (the name that identifies the
Channel scope a message is sent to) values and start separate calls on the two send
paths. A ClientServer handler can also start a
new call, at the application's discretion, targeting a registered RouteMesh, a
different ClientServer Channel, a [Spot](../00-foundation/02-glossary.en.md#spot), or an
Actor. This call is a separate operation the application chose — it isn't
ClientServer automatically relaying the message.

The logical address a Channel caller specifies and the meaning of call
completion are defined by [Channel Messaging](02-channel-messaging.en.md).

This document's C# code is a reference showing how the common contract appears
in the .NET public API. It doesn't require the same signature in other
languages. The precise .NET signature is defined by
[.NET Topology Public Interface](../languages/dotnet/interfaces/03-configuration-topology.en.md)
and
[.NET Channel Messaging Public Interface](../languages/dotnet/interfaces/04-channel-messaging.en.md).

## 2. Client and Server Role Registration

One process can register `Client`, `Server`, or both roles on the same
ClientServer `ChannelName`. The registration key is `(ChannelName, Role)`, and
`Client` and `Server` are each registered at most once per role.

A ClientServer send or request can start only when the local process
registered the Client role for that `ChannelName`. Even if the ChannelName and
a Server role exist, absence of the Client role ends the call with a
`NotConfigured` framework error and never directly invokes a local handler.
Target selection and waiting results follow
[the Framework API channel selection result](../00-foundation/06-framework-api.en.md#channel-selection-result).

```csharp
public interface IZLinkFrameworkOptions
{
    // configures a Client and Server role for one ChannelName.
    IZLinkClientServerChannelRoleBuilder AddClientServerChannel(
        string channelName);
}

public interface IZLinkClientServerChannelRoleBuilder
{
    // chooses the role that starts business sends and requests.
    IZLinkClientServerChannelClientBuilder Client();

    // chooses the role that handles Client messages and replies to requests.
    IZLinkClientServerChannelServerBuilder Server();
}
```

The following code shows registering both roles for the same `ChannelName` in
the same process. Each role's configuration starts separately on the same
builder, and the two registrations merge into one ClientServer topology.

```csharp
var billing = options.AddClientServerChannel("billing");

var client = billing.Client(); // registers the role that starts billing calls, once.

var server = billing
    .Server()                   // also registers the Server role once in the same process.
    .Listen()
    .SetAdvertiseHost("billing-1")
    .SetWeight(100)
    .AddRequestHandler<ChargeHandler, Charge, ChargeResult>();
```

The Client's endpoint and the Server's listener/handler configuration are
explained in [§3](#3-how-to-find-a-server-endpoint-and-make-it-ready) and
[§4](#4-weight-and-target-selection).

A reply to a request the Server received isn't the Server starting a new
business call. It's a reverse-direction transport message completing the same
request the Client started.

Core links a request to its reply. Core discards a reply that no pending request
is waiting for. If the Server sends a message that isn't a reply, the Client
doesn't run an application handler and records a protocol error.

A Server for the same `ChannelName` can be registered in multiple processes.
Registering `Client` and `Server` once each for the same ClientServer
`ChannelName` in the same process is normal and merges into one topology. The
following duplications are startup configuration errors.

- Registering the `Client` role twice for the same ClientServer `ChannelName`
- Registering the `Server` role twice for the same ClientServer `ChannelName`
- Registering the same `ChannelName` on both RouteMesh and ClientServer at once

Several different ClientServer `ChannelName`s can be registered in the same
process. The already-defined `ChannelName` conflict rule between RouteMesh and
fanout doesn't change.

## 3. How to Find a Server Endpoint and Make It Ready

The Client obtains a Server endpoint from one or more of the following
sources.

| Discovery method | Endpoint source | [Location Store](../00-foundation/02-glossary.en.md#location-store) (a store that keeps each Spot's and descriptor's current state where multiple nodes can check it together) |
|---|---|---|
| Manual | The application registers it via `Connect(endpoint)`. | Not needed if only manual endpoints are used. |
| Automatic | Queries the ClientServer Server descriptor of the same [ChannelName](../00-foundation/02-glossary.en.md#channelname). | Location Store is required. |

If the manual and automatic sources point to the same endpoint, the framework
keeps one connection for it.

**The Client has one `DEALER` socket per ChannelName and connects it to the
`ROUTER` endpoint of every Server it finds.** Core's `DEALER` picks the Server,
waits for one that can be sent to, and skips one that is blocked. The framework
keeps no Server candidate list or selection order of its own, and never
addresses a message to a particular Server.

From endpoint discovery through target selection, three parties participate
in sequence: the Client, the discovery source (a manual setting or an automatic
descriptor), and the Server.

```mermaid
sequenceDiagram
    participant Client as Client role
    participant Discovery as Discovery source<br/>(manual setting or automatic descriptor)
    participant Server as Server role

    Client->>Discovery: query for endpoint (manual Connect or automatic query)
    Discovery-->>Client: endpoint
    Client->>Server: the channel's DEALER connects to the endpoint (only the Client starts a connection)
    Server-->>Client: connection complete and weight announced (Core)
    Note over Client: Core picks one connected Server with weight>0
    Client->>Server: send or request
```

In this flow, discovery only supplies the endpoints to connect to. A Server
becomes a [ready target](../00-foundation/02-glossary.en.md#ready-target) once Core has
completed the connection
([§3.2](#32-finding-the-server-descriptor-alone-does-not-make-it-ready)). The
weight rule that picks the one Server receiving a call is defined in
[§4](#4-weight-and-target-selection).

### 3.1 Only the Client Starts a Connection to the Server

In both manual and automatic discovery, the Client starts the connection to
the Server endpoint. The Server doesn't look up a Client endpoint or start an
outbound connection toward the Client.

In [automatic discovery](../00-foundation/02-glossary.en.md#automatic-discovery), the channel's
`DEALER` connects once to each endpoint named by a valid Server
[descriptor](../00-foundation/02-glossary.en.md#descriptor) of the same ChannelName. Connections
are told apart only by the normalized endpoint. There is one connection even when a manual
and an automatic source, or an old and a new descriptor, name the same endpoint. Core treats a
second connect to the same endpoint as a separate connection, so two connects would count one
Server as two candidates, and only one of the two connections, which share one RID, would be
selected for that RID. The Server does not process messages sent over the other one.

Normalization removes surrounding whitespace, lowercases the scheme and host, writes an IPv6 host
in brackets, writes the port in decimal without leading zeros, and removes trailing `/` from the
path. An IPv6 zone ID is kept as is, and for `ipc` only the scheme and whitespace change. Names
aren't resolved, so `localhost` and `127.0.0.1` are different endpoints.

The only exception is a Server registered in the same process. If that Server listens on a wildcard or
loopback address, and a manual endpoint has the same port as that listener and a loopback host
(`localhost`, `127.0.0.0/8`, `::1`), the manual endpoint is treated as that Server's endpoint. A numeric
address is treated this way only when it has the same address family (IPv4 or IPv6) as the listener. The
merged connection uses the address written in the manual endpoint, because the advertised address may not
be reachable from inside this host. Without this merge, one Server would get two connections, as
described above.

- **When a descriptor disappears, the connection to its endpoint is closed.** Requests sent
  over that connection end as described in [§7](#7-server-restart).
- **The connection of a descriptor marked draining is not closed,** because replies to
  requests already sent still have to arrive.
- **When a Client with the same RID connects again, the new connection takes over from the old
  one.** The Server does not reject the new connection, even if it has not cleaned up the old one
  yet. With both manual and automatic discovery, the Server's `ROUTER` uses Core's
  [`ZLINK_RID_DUPLICATE_HANDOVER`](../../../../../../../core/doc/spec/core/socket/README.en.md#routing-id-duplicate-policy).
  A request waiting for a reply on the old connection does not move to the new one; it ends as
  described in [§7](#7-server-restart).

So a ClientServer Channel is an asymmetric topology with a fixed connection
direction. Unlike RouteMesh, it doesn't decide which side starts the
connection by comparing the two [MeshNode](../00-foundation/02-glossary.en.md#meshnode)s'
RIDs.

```csharp
public interface IZLinkClientServerChannelClientBuilder
{
    // adds a manual endpoint. If omitted, automatic discovery can be used.
    IZLinkClientServerChannelClientBuilder Connect(string endpoint);
}

public interface IZLinkClientServerChannelServerBuilder
{
    // port 0 has automatic discovery publish the actual bound port.
    IZLinkClientServerChannelServerBuilder Listen(int port = 0);
    IZLinkClientServerChannelServerBuilder SetBindHost(string bindHost);
    IZLinkClientServerChannelServerBuilder SetAdvertiseHost(
        string advertiseHost);

    // 0 excludes it from new Client call selection.
    IZLinkClientServerChannelServerBuilder SetWeight(int weight);

    IZLinkClientServerChannelServerBuilder
        AddSendHandler<THandler, TMessage>(
            string? packetName = null)
        where THandler : class, IZLinkSendHandler<TMessage>;

    IZLinkClientServerChannelServerBuilder
        AddRequestHandler<THandler, TRequest, TReply>(
            string? packetName = null)
        where THandler : class, IZLinkRequestHandler<TRequest, TReply>;
}
```

The following example configures a manual Client and an automatic-discovery
Server in different processes.

```csharp
clientOptions
    .AddClientServerChannel("billing")
    .Client()
    .Connect("tcp://billing-1:7200"); // registers a manual server endpoint directly.

serverOptions
    .AddClientServerChannel("billing")
    .Server()
    .Listen()                        // binds on port 0, then publishes the actual port.
    .SetAdvertiseHost("billing-2")
    .SetWeight(100)                  // becomes a selection candidate for new billing calls.
    .AddRequestHandler<ChargeHandler, Charge, ChargeResult>(); // registers the request handler
```

### 3.2 Finding the Server Descriptor Alone Does Not Make It Ready

An automatic-discovery Server publishes a dedicated ClientServer
[ClientServer Server descriptor](../00-foundation/02-glossary.en.md#clientserver-server-descriptor)
and owner lease holding the following information. An
[owner](../00-foundation/02-glossary.en.md#owner) lease is information proving, by renewing
on a fixed schedule, that this Server still has the right to keep using the
ClientServer Server descriptor.

- ChannelName
- Server identity and lifecycle generation
- Endpoint
- Weight and drain state. Drain state represents a state where new-call
  selection is stopped while preparing for a safe shutdown or exclusion from
  targets, finishing only already-received calls.
- [Descriptor revision](../00-foundation/02-glossary.en.md#descriptor-revision) (an
  increasing number marking the version of mutable descriptor information,
  such as weight or drain state, within the same lifecycle)

The Client only uses a valid ClientServer Server descriptor for the same
ChannelName. It finds the endpoint from this information and connects.
[Transport liveness §5](05-transport-liveness.en.md#5-ready-and-failure-determination) defines ready, and
whether a new call can go to the Server also depends on its weight ([§4](#4-weight-and-target-selection)).

The Client and Server exchange no verification message after connecting. Any Server of
the same ChannelName may receive a business message, so the Client has no reason to
check the other side's identity or generation.

The ClientServer Server descriptor doesn't include the following information.

- MeshName or RouteMesh membership
- Spot or Actor location
- Information used to decide whether to accept a MeshNode peer connection

A MeshNode descriptor isn't used for ClientServer discovery, and a
ClientServer Server descriptor isn't used for a RouteMesh peer connection.

### 3.3 When the Location Store Is Needed

If only [manual endpoints](../00-foundation/02-glossary.en.md#manual-endpoint) are used, a
Location Store isn't needed. If automatic discovery is enabled but there's no
Location Store, startup fails before the Server listener binds.

A manual connection uses no descriptor. Core carries the Server's weight and drain over
the connection ([§4.2](#42-when-target-selection-information-changes-at-runtime)), so manual
and automatic Clients learn them in the same way.

<a id="wrong-channel"></a>
### 3.4 When a Message for Another Channel Arrives

A misconfigured endpoint can connect a Client to a Server of a different ChannelName. Core
connects to the address it was given and can't know whether that was intended. **The
framework of the receiving Server decides.** Every business message carries the ChannelName in
its [`ChannelHeader`](#53-application-record-contract), so when it differs from the Server's own
ChannelName, the Server doesn't run a handler and does the following.

- A request ends with a `ProtocolError` error reply.
- A one-way send is dropped. The sender's call may already have completed normally.
- **An error log is written for every message.** It contains this Server's ChannelName, the
  ChannelName in the message, and the sender's RID and address. The address comes from Core
  monitoring, so when it isn't known yet the log says so. Repeated messages from the same
  sender are neither reduced nor grouped. The field names are `server_channel`, `message_channel`,
  `sender_rid`, and `sender_address` in every language.
- The connection isn't closed for this reason, because the Client's Core would only connect again.

## 4. Weight and Target Selection

Server weight is a relative share that determines how often new sends and requests
are assigned among several selectable Servers. The range is `0..10000`, with a
default of `100`. A value outside the range is a configuration error during
startup configuration or a runtime change.

This [weight](../00-foundation/02-glossary.en.md#weight) doesn't mean the number of
concurrent requests a Server can handle or its physical performance. For
example, if Server A's weight is `100` and Server B's is `50`, with other
conditions equal, repeated target selection gives A twice B's assignment
share. It doesn't mean A is necessarily chosen for every individual
request.

**Core's `DEALER` makes the selection.** The Server sets its weight as `ZLINK_ROUTER_OPT_WEIGHT`
on its `ROUTER` socket, and Core carries the value to connected Clients. The range and default
are those of the Core option. A Server that has no room to write or has paused receiving is
skipped for that message, and another Server with room receives it. The selection procedure is
owned by [Core DEALER §3](../../../../../../../core/doc/spec/core/socket/06-dealer.en.md#3-outbound-peer-selection).

Drain is the process of first blocking selection for new sends and requests,
to safely shut down a Server or exclude it from service targets, then
finishing work the Server already received within a set time. Weight `0` and drain have different meanings.
Weight `0` is a setting that zeroes only the selection share while keeping the
Server running; drain is a termination procedure that cleans up existing work
and then closes the descriptor and listener.

Weight `0` does not turn the Server role or an existing connection into a Client role.

When no Server is connected, or every connected Server has weight `0`, a call waits until a Server
with weight above 0 appears. [Channel selection result](../00-foundation/06-framework-api.en.md#channel-selection-result)
defines what ends the wait.

### 4.1 A Server in the Same Process Is Also a Selection Candidate

If `Client` and `Server` for the same `ChannelName` are registered in the same
process, the channel's `DEALER` connects to the local Server's endpoint too, and the local
Server becomes a candidate like any remote Server.

```mermaid
flowchart LR
    C["Client role in the same process"]
    S1["Ready Server in the same process"]
    S2["Ready Server in a different process"]
    Pick["picks one, reflecting relative assignment share and safe-shutdown status"]

    C -->|starts a call| Pick
    Pick -->|selectable| S1
    Pick -->|selectable| S2
```

- **Even if the local Server is selected, its handler isn't called directly.**
  The actual transport message is delivered from the Client `DEALER` to the
  Server `ROUTER`. This is so that codec, HWM, timeout, cancellation, the
  identifying information linking request and reply, and the
  terminal-completion rule aren't bypassed.

Target selection and submit are one Core operation. The Client isn't told which Server
received the message; the receiving Server's observability data shows it.

- **Even if a connection closure, timeout, or cancellation occurs after
  submit, the same request isn't automatically resent to a different Server.**
  This is because the first Server may have already run the request, with
  only the reply not delivered.

### 4.2 When Target-Selection Information Changes at Runtime

A Server that changes its weight or starts draining while running changes the weight of
its own `ROUTER` socket; for drain the value is `0`. Core carries it to every connected
Client, and the Client's `DEALER` applies it from the next message. The connection and reply of
a request already sent don't change. The framework sends no separate message to announce this
change.

The Server records the same change in the ClientServer Server descriptor and increments the
[descriptor revision](../00-foundation/02-glossary.en.md#descriptor-revision). The descriptor's
weight shows operational state and isn't used for selection. The Client only applies a larger
revision within the same lifecycle generation.

Changing a local Server's weight at runtime specifies the target by
ChannelName. Server RID and endpoint are values distinguishing remote targets
in monitoring — the application doesn't specify them as the target for a local
weight change.

## 5. Send, Request, and Reply

Send submits a one-way message to one ready Server and doesn't create a reply
token.

Core's request/reply contract links a request to its reply. The framework doesn't check again
which request a reply belongs to. `correlation_id` in `ChannelHeader` is for finding a request and
its reply together in logs and observability, and isn't used to decide a result.

A request goes to the one ready Server Core picked. It completes with whichever of reply, error,
timeout, cancellation, or shutdown is confirmed first. For a request that goes out at once, Core's
request timeout alone measures the time. The expiry of a request that waited for a Server it could be
sent to is defined by
[Submit and completion §10.1](../01-execution/01-submit-and-completion.en.md#101-pending-entry-and-deadline-index).

If the Client DEALER doesn't receive earlier one-way DATA from the Server
ROUTER in Core, or keeps receive flow `PAUSED`, a reply later on the same
connection is also delayed. The ClientServer request timeout can therefore be
decided before the reply, and the late reply after timeout is discarded under
the existing first-terminal rule. A disconnect, allocation failure, or timeout
can terminate first, so the reply is not guaranteed to arrive eventually.

```mermaid
sequenceDiagram
    participant Caller
    participant Client as Client runtime
    participant Core as Core DEALER
    participant Server as Server picked by Core
    participant Handler as Request handler

    Caller->>Client: submit ChannelName and request
    Client->>Core: submit the request and remaining time
    Core->>Server: send to the Server chosen by weight and room to write
    Server->>Handler: deliver request and reply token
    Handler-->>Server: return reply payload
    Server-->>Core: send the reply
    Core-->>Client: completion of that request
    Client-->>Caller: return the request result once
```

### 5.1 Reply Token

The [reply token](../00-foundation/02-glossary.en.md#reply-token) a Server request handler
receives can only be used for the current request. Once the final reply is
made once, it can't be reused.

If [a reply route remains](02-channel-messaging.en.md#reply-route-remains) after any of the following failures, the request
completes with a structured error reply.

- No handler found
- Payload couldn't be interpreted
- Handler exception

If the same failure occurs on a one-way send, no reply is built. The message
isn't delivered to a handler — it's recorded in runtime observability
information.

### 5.2 When a Handler Calls Another Target

A ClientServer handler can send a request to a different RouteMesh,
ClientServer Channel, Spot, or Actor. This
[downstream request](../00-foundation/02-glossary.en.md#downstream-request) uses separate
request-reply correlation information from the original ClientServer request.

The original request only completes once, via the reply the ClientServer
handler returned. The downstream reply's correlation information doesn't
replace the original ClientServer request's value.

### 5.3 Application Record Contract

A ClientServer application record is one Core message part: kind `0x02`, head length, head, then payload
([wire protocol §2](06-wire-protocol.en.md#record-layout)). The head is the protobuf encoding of the `ChannelHeader` message
in `framework/runtime/wire/schema/channel-header-v1.proto`, and all bytes after the head are the business payload. Each runtime's header codec is generated from that
`.proto` by the official protobuf generator ([wire protocol §1](06-wire-protocol.en.md#1-schema-and-generation-boundary)).
The header's `metadata` field carries [application metadata](02-channel-messaging.en.md#9-metadata-and-observation)
as a list of `MetadataEntry` (key, value). No entries means empty metadata. A sender writes entries in ascending
UTF-8 byte order of the key, and a receiver accepts any order. Character, size-limit, error, and reply rules follow
channel messaging §9; the total size in that section is the sum, over all `metadata`
entries, of each entry's length when encoded as field 13, including the field tag and length prefix. The business payload carries no metadata.

<a id="envelope-header-grammar"></a>
**Header grammar.** A head that does not parse as a `ChannelHeader` is a protocol error, and an invalid
UTF-8 string field is part of that parse failure (each runtime's protobuf parser judges it), and
[channel messaging §8](02-channel-messaging.en.md#reply-route-remains) defines whether that request gets a reply.

<a id="envelope-header-structure"></a>
One place, Framework validation after decode, judges the value rules. Input that the protobuf runtime rejects at
parse time is handled as the same protocol error.

- String fields contain no NUL.
- `kind` equal to `CHANNEL_KIND_UNSPECIFIED` is a violation. Whether another field must carry a value is defined by each section, not by this grammar.
- An undefined value in an enum field is a violation.
- A key that appears twice in `metadata` is a violation.
- Undefined field numbers are skipped under protobuf rules.

Whether `flow_id` and `flow_origin` values are checked is defined by
[Request Correlation and Business Flow Identification §4](../06-observability/04-flow-correlation.en.md#4-when-a-flow-is-created),
and the table below applies when that section requires the check.

| Field | Number | Value |
|---|---|---|
| `kind` | 1 | `REQUEST`(1), `RESPONSE`(2), `COMMAND`(3), `PUBLISH`(4), `ERROR`(5) |
| `channel_name`, `message_name`, `content_type` | 2, 3, 4 | string |
| `correlation_id`, `deadline`, `error_code`, `error_message` | 5, 6, 7, 8 | optional string |
| `flow_id` | 9 | optional string |
| `flow_origin` | 10 | optional. `INBOUND`(1), `TIMER`(2), `APPLICATION`(3), `LIFECYCLE`(4) |
| `source`, `topic` | 11, 12 | optional string |
| `metadata` | 13 | list of `MetadataEntry` |

<a id="envelope-header-evolution"></a>
**Format-change rules.** The only change allowed within one service protocol version is adding an optional field
under a new field number. Reusing a field number, changing a type or meaning, adding or removing a required field or
changing whether a field is required, and adding an enum value all raise the service protocol version. ClientServer
has no step that exchanges a version, so raising it also assigns a new kind value to the application record
([wire protocol §2](06-wire-protocol.en.md#record-layout)). A receiver treats an unknown kind as a protocol error. A removed
field number is blocked with `reserved` and never reused.

This grammar doesn't change whether a field must be present or what its value means. The sections of this
document and of [channel messaging](02-channel-messaging.en.md) define that.

<a id="reply-wait"></a>
### 5.4 Replies Waiting for Room to Send

When a Client has not yet taken earlier replies, the Server's `ROUTER` may have no room to send to that Client. This
section defines where a reply waits in that case and when the wait ends. It applies equally to a reply that a handler
returned and to an error reply that the Framework created, including a rejection that the receiving thread sends without
handing the request to a handler. A RouteMesh reply travels on the
[Completion connection](../00-foundation/02-glossary.en.md#completion-connection), which has no limit, so it does not wait
and is outside this section.

**The call that submits a reply does not wait for room.** The Server sets `ZLINK_OPT_SNDTIMEO` of the `ROUTER` to `0`.
When there is no room, the reply goes to a Framework queue and the calling thread returns at once.

- **There is one queue per Client connection.** A new reply takes its place in that connection's order once it has been
  encoded. With no reply waiting ahead of it, it is submitted to Core right there; otherwise it is not submitted and goes
  to the end of the queue. Replies on different connections do not wait for each other. A connection is identified by the RID
  and the [route generation](../../../../../../../core/doc/spec/core/socket/07-router.en.md#101-observing-the-selected-route) with which the
  request was received. So a Client that reconnects with the same RID is a different connection.
- **Replies on one connection are submitted one at a time.** The next one is submitted only after the result of the
  previous submission is known and a reply without room has entered the queue. So a later reply never overtakes an
  earlier one, and no reply is submitted from two places at once.
- **The order goes no further than that.** No order is promised between a reply and any other message, or between replies
  on different connections. [Handler turn §2](../01-execution/02-handler-turn-and-execution-gate.en.md#execution-gate) defines
  the order in which handlers finish.
- **A waiting reply is not the handler's work.** The handler's turn ends when the handler has finished and its reply has
  been encoded and handed over. While the reply waits for room, it holds no execution gate, Actor claim, or permit. An
  encoding failure is still a failure inside the handler turn.
- **A waiting reply counts toward [job memory](../01-execution/04-application-job-queue-and-backpressure.en.md#job-memory).**
  So when many Clients do not take their replies, the host stops receiving new requests. It is added when the reply enters
  the queue and removed when the reply leaves. When a rule below replaces the reply, it is counted again at the size of the
  replacement. It does not count toward the number of jobs.
- **A reply enters the queue even at the limit.** When the reply of a handler that was already running goes over the limit, it
  is neither discarded nor held back. Only receiving new work stops.

**When a reply is submitted again.** While at least one reply waits, the thread (or loop, or lane) that receives on the
Server socket goes through the connections each time `ZLINK_POLLOUT` is raised or 5 ms pass, and submits from the front of
each queue. It stops at a connection without room and goes on to the next one. One round submits only
the replies that were waiting when it began, and those that arrive meanwhile are submitted in the next one. After a round, the
thread handles receiving and shutdown. So replies that keep arriving on one connection do not hold up other connections or
receiving. After a round in which nothing was sent, the
next round comes 5 ms later even when `ZLINK_POLLOUT` stays raised. The first reply that enters a queue wakes this thread.
While no reply waits, there is no timer for this interval.

Each time, the whole reply that was kept is submitted again with the original RID and reply token.

**Resubmission goes on while receiving is stopped.** While the receiving thread waits for a permit or for job memory,
`ZLINK_POLLOUT` and the 5 ms interval keep working and waiting replies are submitted. When the waiting replies are what fills
the limit, job memory falls only by sending them, so a host that stopped here as well could never free itself.

The interval is needed because `ZLINK_POLLOUT` is one signal per socket, and another submission on the same socket can clear
it ([Core ROUTER §10](../../../../../../../core/doc/spec/core/socket/07-router.en.md#10-results-and-readiness)).

**When a reply ends.** It ends once, with whichever of these happens first. This applies to the result of the first submission
as well. The time that one reply has waited for room does not end it by itself.

| What happened | Reply | Record |
|---|---|---|
| Core accepted it | Sent | The existing reply record |
| The connection that carried the request ended, which includes a submission that returns `NOT_FOUND` or `NOT_CONNECTED` | Discarded | `zlink.dispatch_error`, `reason=stale_target`, `action=drop` |
| The shutdown deadline passed, or the stop was forced ([§6](#6-drain)), which includes a submission that returns `TERMINATED` | Discarded | `zlink.dispatch_error`, `reason=shutdown`, `action=drop` |

**When a small error reply takes its place.** Simply discarding a reply on a live connection would leave its reply token in
Core, and once the tokens left behind reach
[the limit of the socket](../../../../../../../core/doc/spec/core/socket/README.en.md#request-and-reply), no new request can be received.
So in the cases below, an error reply takes the same place in the queue and the original payload is released at once. A
reply is replaced only once. This applies to the result of the first submission as well. The
replacement ends as the table above states. When Core refuses the replacement too, it keeps its place and is submitted again in
the next round.

| What happened | Replacement | Record |
|---|---|---|
| The request's deadline passed and 2 more seconds passed, also when the reply is not at the front | `DeadlineExceeded` | `zlink.dispatch_error`, `reason=backpressure`, `action=reply_error` |
| Core refused the reply because it exceeds the Client's maximum message size ([wire protocol §2](06-wire-protocol.en.md#decode-validation-and-size-limits)) | `Rejected` | `zlink.dispatch_error`, `reason=reply_path_missing`, `action=reply_error` |
| Core refused it with an error that is in neither table, such as a failure to get memory | `InternalFailure` | `zlink.dispatch_error`, `reason=reply_path_missing`, `action=reply_error` |

**The deadline is checked when a reply enters the queue and right before each resubmission, and for the others once per
round.** A reply that is being submitted is not replaced. The result of a submission always comes first, and the deadline is
looked at only when the result is missing room. So a reply whose 2 seconds have already passed is still submitted once, and
enters the queue as its replacement when there is no room. One that could not be submitted because another reply waits ahead of
it has its deadline checked as it enters: it enters as its replacement when the 2 seconds have already passed, and unchanged
otherwise.

For a reply whose deadline passed, `backpressure` means that it could not be submitted in time for lack of room. The
Client's request has usually ended by then, so this late reply is discarded there.

<a id="reply-wait-stall"></a>
**A connection on which nothing leaves for 60 seconds is disconnected.** A reply has left when Core
accepted it. The time is measured with a monotonic clock from when the first reply entered the empty queue, and it starts again
when one leaves and others remain. Nothing is measured while the queue is empty. More replies entering, or a reply being replaced
by a small one, does not restart it. When 60 seconds pass, the Server disconnects the connection and writes
`zlink.runtime.client_server.reply_wait_stalled` once at error level. The waiting replies end as replies whose connection ended. Replies to requests without a
deadline and the small replacements end by this rule too. So one Client that does not take its replies cannot hold job
memory or reply tokens without end. The Server does not disconnect when a new connection with the same RID is already in place,
because Core is already ending the old one. Core disconnects by RID, so a new connection that appears right after that check can
be disconnected. Core connects it again in that case too.

- **On the Server it ends at once.** The reply tokens of that connection end, and the job memory of the waiting replies is
  returned. The TCP connection and the replies that Core had already accepted can remain until the Client takes them or the
  operating system drops the connection, and the HWM of one connection limits them.
- **Core connects the Client again once the Client learns of the disconnect.** A Client that was hung learns of it after it
  runs again. Requests that waited for a reply on that connection end as
  `Unavailable` as [§7](#7-server-restart) states, and requests made after the reconnection are processed as usual.
- **A healthy Client can be disconnected too.** This happens when it takes its replies very slowly, or when the network is so
  slow that sending one reply takes more than 60 seconds. Core accepts the next reply only after enough of what it accepted before
  has left, so it can go 60 seconds without accepting one while bytes keep flowing.

**The request's deadline.** For every request, the Client writes into `ChannelHeader.deadline` the UTC time at which its
timeout ends. The Server uses this value only to replace a waiting reply. The value is an RFC 3339 time. Digits below the
second may be present or absent, and the receiver reads both `Z` and a numeric offset.

- The Server computes the remaining time once, when it receives the request, and measures it with a monotonic clock from
  then on.
- The 2 seconds allow for a difference between the clocks of the two hosts. When the clocks differ by more, a reply that
  the Client still waits for can be replaced.
- When `deadline` is absent, cannot be read, or has already passed on receipt, the request is treated as having no
  deadline. This keeps a host whose clock is far off from having every waiting reply replaced.

## 6. Drain

Server drain is a procedure that blocks new requests and finishes already-
received ones, processed in the following order.

1. Closes local ready status and sets the weight of the `ROUTER` socket to `0`
   ([§4.2](#42-when-target-selection-information-changes-at-runtime)). Both manual and automatic
   Clients send new calls to other Servers because of this change.
2. Publishes draining state and a larger revision to the ClientServer Server
   descriptor.
3. Continues processing already-accepted handlers and request replies up to the
   [deadline](../00-foundation/02-glossary.en.md#deadline).
4. Once every final result is confirmed, releases the ClientServer Server
   descriptor and [owner lease](../00-foundation/02-glossary.en.md#owner-lease) and closes
   the listener.
   A [reply waiting for room to send](#reply-wait) also counts as a result that is not
   confirmed yet and is submitted again until the remaining deadline. Once every
   accepted handler has finished and no reply waits, the listener closes without waiting for the
   deadline. When the deadline passes or the stop is forced, new submissions are blocked first, the
   result of a submission in progress is applied, and then the remaining replies are discarded.
   The reply of a handler that finishes later is discarded without entering the queue.
   A reply that was submitted but not yet sent is sent until the remaining
   deadline and discarded after it. The linger of the ClientServer Server's `ROUTER` listener socket is set to
   the remaining deadline just before closing, leaving this to Core; if no time
   remains, it is set to 0. A stop call without a deadline uses the default
   Shutdown deadline.

- **A request can be submitted right before weight `0` reaches the Client.** If the Server rejects this request, it doesn't wait indefinitely —
  it completes with a finite rejected result. This is so that, even in the
  race between the submit point and the confirmation point, the caller
  doesn't wait indefinitely for a result. The result is `Rejected` while the Server is draining, and
  `ShuttingDown` once the host has started to stop and closed the queue that accepts new work.

## 7. Server Restart

When the same Server identity restarts, it issues a lifecycle generation
different from the previous value.

- **This value's order isn't judged by numeric magnitude.** Even at the same
  endpoint, a previous generation's ClientServer Server descriptor isn't used.
  This is because the generation is a fence that only compares whether values
  are equal.

The Client aligns its connections by the endpoints in the descriptors.

- **If the Server restarted on a new endpoint,** the Client connects to the new endpoint. The
  connection to the previous one follows the rule below for a descriptor that has disappeared.
- **If it restarted on the same endpoint,** the Client does nothing. When the previous process ends,
  Core sees the disconnect and reconnects to the same endpoint.

<a id="descriptor-removed"></a>
**When a descriptor disappears, the Server's weight as reported by Core decides whether the
connection to that endpoint is closed.** The Client decides this again each time it aligns its
connections. While any valid descriptor records the same endpoint, the descriptor hasn't disappeared,
and "restarted on the same endpoint" above applies. [Location runtime §10](../05-location-relocation/01-location-runtime.en.md#10-when-a-store-response-isnt-received)
defines when a disappearance is confirmed during a Store failure and right after recovery.

- **If the weight is `0`, the connection isn't closed.** New calls already don't go to that Server,
  and the last replies that a stopping Server sends in the order of [§6](#6-drain) arrive over this
  connection. This applies when the Client received the weight `0` on that connection before making
  this decision. There is no upper limit on how long the connection is kept. The first time the Client aligns its connections after
  the connection has ended, it removes the endpoint's registration, and from then on it doesn't
  connect to that endpoint again.
- **If the weight isn't `0`, or Core hasn't reported it yet, the connection is closed right away.**
  Core could otherwise keep choosing that Server. A Server whose process is hung and whose owner
  lease alone has expired is such a case. The same applies when a weight that was `0` becomes
  positive again.
- The weight that was recorded in the descriptor isn't used for this decision. The Client doesn't
  count the remaining requests, and keeps no timer or state for this.

The weight isn't considered when the application removes the connection or the Client's host stops.

When a Server disconnects, or the Client closes the connection to its endpoint, only the requests
waiting for a reply over that connection end, as `Unavailable`. Requests sent to other Servers
aren't affected. Core discards a late reply to a request that has ended, and it isn't used as the
result of a different request started afterward.

## 8. Location Store Failure

If the Location Store becomes unavailable, the Client keeps the last
successfully obtained automatic connection candidates. During the failure, it
stops computing additions and removals of new ClientServer Server descriptors.

- **An already-ready connection and an already-accepted request aren't
  canceled merely due to a Store failure.** This is because discovery updates
  stopping and the validity of an already-verified transport connection are
  separate concerns.

A Server keeps accepting business messages while it can't reach the Store. It sets the weight of its
`ROUTER` socket to `0` only when the host's
[execution right](../05-location-relocation/01-location-runtime.en.md#5-execution-right-and-new-work-during-a-store-outage)
is temporarily closed, or when it confirms that the host lost its owner lease. It restores the
configured weight once the execution right opens again, or once it confirms that the descriptor of
the new lease is published. A request that had already left for this Server ends with `Rejected`, as
during drain, and a one-way send is dropped and recorded once. Once the Store
recovers, the target list is re-aligned based on the latest descriptor
revision and lifecycle generation.

## 9. Verification Requirements

Verify the following using only the role registration builder, the
send/request results and replies observed by Client and Server, ClientServer
Server descriptor queries and owner lease state, and the connection snapshot
provided by monitoring.

**Role and Registration**

- The Server has no public API to start a new business call targeting the
  Client.
- A message from the Server that isn't a reply isn't delivered to an
  application handler.
- `Client` and `Server` roles can each be registered once for the same
  ClientServer `ChannelName` in the same process.
- Duplicate registration of the same role for the same ClientServer
  `ChannelName`, and a `ChannelName` conflict with RouteMesh, are startup
  configuration errors.

**Endpoint Discovery and Target Selection**

- In both manual and automatic discovery, only the Client starts the
  connection to the Server.
- However many Servers there are, the Client uses one `DEALER` socket per ChannelName.
- When manual and automatic sources name the same endpoint there is one connection, and that Server's
  share doesn't grow.
- Apart from business messages and replies, no message made by the framework passes between Client and
  Server.
- When one Server has paused receiving or its queue is full, sends and requests go out at once if another
  Server has room.
- When every Server has weight `0`, a call waits, and goes out when one of them becomes positive.
- A Server that receives a message for another ChannelName doesn't run a handler. A request ends with
  `ProtocolError`, and for every message the error log holds both ChannelNames, the sender's RID, and the
  address if it is known. The connection is kept.
- RouteMesh's RID-comparison rule isn't used to decide the connection-start
  direction on a ClientServer Channel.
- Automatic discovery uses a ClientServer Server descriptor, and it isn't used
  interchangeably with a MeshNode descriptor.
- Server weight allows `0`, default `100`, and cap `10000`; `-1` and `10001`
  are rejected at startup configuration and runtime change.
- Messages divide among Servers in proportion to weight, and the framework contains no selection code for
  ClientServer.
- A selected local Server handler also runs through actual transport.
- Between a Server and a Client that set no size, a send, a request and a reply with a 17 MiB payload arrive with their
  content intact.

**Restart and Failure**

- No new call goes to a Server that has started draining, and replies to requests already sent arrive.
  Manual and automatic behave the same.
- After an automatic Client has received a stopping Server's weight `0`, it receives a reply even if it
  learns that the Server's descriptor has disappeared before the reply arrives
  ([§7](#descriptor-removed)).
- After that Server's connection has ended and the Client has aligned its connections once, no
  connection from that Client arrives even if a listener is opened again at the same address.
- With two ready Servers, when the owner lease of one whose weight isn't `0` expires and its
  descriptor disappears, its connection is closed right away and the other Server receives every new
  call.
- When the new descriptor of a Server restarted on the same endpoint replaces the previous one, the
  registration isn't removed and the new Server receives calls.
- When one Server disconnects, only the requests sent to it end as `Unavailable`.
- When a Client with the same RID reconnects before the Server has cleaned up the old connection, a request
  sent over the new connection gets its reply. Manual and automatic behave the same.
- A late reply from a previous generation doesn't complete a new request.
- Even if a handler calls a different send path, the original request only
  completes once.
- A Store failure doesn't immediately drop an already-ready connection.
- After Store recovery, the target list is re-aligned with the latest
  revision and generation.

**Request Completion and the Single FIFO**

- If a Server sends a request reply after one-way DATA and the Client stops
  receiving DATA or remains `PAUSED`, the configured timeout can end the
  request. A late reply that arrives after DATA drains doesn't create a second
  terminal.
- After the reply reaches the Core physical head and Core identifies it as a
  completion, it acquires no Application Job Queue permit, but it doesn't
  bypass earlier DATA, Core HWM, or `PAUSED`.

**Replies Waiting for Room to Send**

- With the Client and the Server in one process, many large replies requested together all complete, and no request fails
  for lack of capacity.
- While one Client does not take its replies and job memory is below the limit, requests and replies of other Clients
  complete as usual. The threads that run handlers are not blocked.
- When that Client starts taking replies again before the requests time out and before the 60-second rule applies, the waiting replies
  arrive once each, in the order in which they entered the queue.
- When that Client disconnects or the shutdown deadline passes, the waiting replies are discarded and their job memory is
  returned. Each discarded reply leaves one record.
- When 2 seconds pass after the request's deadline, the job memory of the payload is returned wherever the reply is in the
  queue, and one record is left. When the Client takes replies again before the 60-second rule applies, Core accepts the
  replacement error reply and the reply token of that request does not stay in Core.
- When replies stay in the queue of a Client that does not read and none leaves for 60 seconds, the Client is disconnected on
  both Linux and Windows, also when
  only replies to requests without a deadline wait. After that, job memory and reply tokens are returned and new requests
  of other Clients are processed. The disconnected Client connects again and completes new requests. When one
  reply leaves at 50 seconds and none after that, the disconnect comes at 110 seconds. When the queue empties and fills again
  later, the 60 seconds are measured from then. The test changes the clock and does not wait
  60 real seconds.
- When Core refuses a reply with an error such as a failure to get memory, a small error reply leaves in its place and no reply
  token stays. When Core refuses the replacement once too, it is submitted again.
- When replies keep arriving on one connection, waiting replies of other connections and the receiving of new requests are not
  held up.
- When a Client reconnects with the same RID, replies on the new connection leave at once even if replies of the old
  connection remain.
- When replies of several handlers and immediate rejections overlap, no reply is sent twice.
- The four languages read each other's `deadline`. A reply to a request without a `deadline`, or whose `deadline` had
  already passed on receipt, is not replaced because of a deadline. A change of the Server's clock after receipt does not change the
  remaining time.
- When two hosts are each other's Client and Server and both reach the job memory limit, the waiting replies still leave
  as long as both Clients keep taking replies, and both hosts receive requests again.
- When waiting replies alone bring job memory to the limit and the Client then starts taking replies again, all of them leave
  and the host receives new requests.
- The reply of a handler that finished after job memory reached the limit is not discarded and arrives.
- A normal shutdown submits waiting replies again until the shutdown deadline and closes without waiting for it once all
  accepted work has ended and no reply waits.
- When a forced stop overlaps with the submission of a reply, one reply never leaves both a sent record and a discarded record,
  and all job memory is returned.
- No resubmission timer runs while no reply waits (internal confirmation condition).

---

[Channel·Transport topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 02. Channel Messaging](02-channel-messaging.en.md) · [Next: 04. Network Listener Identity](04-network-listener-identity.en.md)
