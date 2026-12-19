---
title: "Channel Messaging"
---

# Channel Messaging

[Channel·Transport topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 01. RouteMesh Topology](01-channel-topology.en.md) · [Next: 03. ClientServer Channel](03-client-server-channel.en.md)

> Defines the common Channel messaging contract for Node direct, which sends to a
> specific [MeshNode](../00-foundation/02-glossary.en.md#meshnode), and ChannelName select-one, which
> selects one Server by [ChannelName](../00-foundation/02-glossary.en.md#channelname).

## 1. Node Direct and ChannelName Select-One Overview, Common API Example

The two methods differ in the target the application specifies and the scope the
framework selects from.

| Method | Value the application specifies | How the framework decides the actual target |
|---|---|---|
| [Node direct](../00-foundation/02-glossary.en.md#node-direct) | Specifies [MeshName](../00-foundation/02-glossary.en.md#meshname) — the name identifying one [RouteMesh](../00-foundation/02-glossary.en.md#routemesh) physical connection group, the scope in which several MeshNodes participate and exchange node and Channel messages — and the target node's RID. | Only uses a ready [MeshNode](../00-foundation/02-glossary.en.md#meshnode) on the RouteMesh of the same MeshName that exactly matches the specified RID and isn't Object Client. Doesn't switch to a different RID. |
| [ChannelName](../00-foundation/02-glossary.en.md#channelname) select-one | Specifies one `ChannelName`. | Finds the send path registered for ChannelName in the current process. On a [RouteMesh](../00-foundation/02-glossary.en.md#routemesh) path, selects one [ready](../00-foundation/02-glossary.en.md#ready) Server membership for that ChannelName; on a ClientServer path, selects one ready server. |

ChannelName isn't a socket or endpoint name. It's a logical address for finding one
RouteMesh or ClientServer send path registered in the current process.

Physical connection and [membership](../00-foundation/02-glossary.en.md#membership) are defined by
[Channel Topology](01-channel-topology.en.md); payload and metadata by
[Message Model](../00-foundation/05-message-model.en.md); completion and execution order by
[Async Execution Policy](../01-execution/01-submit-and-completion.en.md).

The C# code below is a reference showing how the common contract appears in the .NET
public API. It doesn't require the same signature in other languages. The precise .NET
signature is defined by
[.NET Channel Messaging Public Interface](../languages/dotnet/interfaces/04-channel-messaging.en.md).

```csharp
public interface IZLinkRouteClient
{
    // sends a message on the specified MeshName without changing the target RID.
    IZLinkSendCall SendToNode<TMessage>(
        string meshName,
        RoutingId targetNodeRid,
        TMessage message);

    IZLinkRequestCall RequestToNode<TRequest>(
        string meshName,
        RoutingId targetNodeRid,
        TRequest request);

    // selects one ready target from the send path registered under ChannelName.
    IZLinkSendCall SendToChannel<TMessage>(
        string channelName,
        TMessage message);

    IZLinkRequestCall RequestToChannel<TRequest>(
        string channelName,
        TRequest request);
}
```

How Node direct and ChannelName use different handler interfaces is explained in
[6. How To Find And Run A Handler](#6-how-to-find-and-run-a-handler-namespace-context-information).

The following code is an example using both targeting methods from the same client.

```csharp
await routeClient
    .SendToNode(
        "game-mesh",        // specifies the physical RouteMesh the RID belongs to.
        targetNodeRid,      // the framework doesn't switch to a different RID.
        nodeCommand)
    .Async(cancellationToken);

MatchReply reply = await routeClient
    .RequestToChannel(
        "match",            // specifies only the logical ChannelName, not an endpoint.
        request)
    .Async<MatchReply>(cancellationToken); // waits for the selected Server handler's reply.
```

## 2. How to Select a Target — Node Direct

Node direct keeps the caller-specified `MeshName` and target RID as-is. It only sends
a message to a MeshNode satisfying all of the following conditions.

- Participates in the RouteMesh of the same [MeshName](../00-foundation/02-glossary.en.md#meshname).
- Matches the specified target RID.
- Object role isn't `Client`.
- Is in a ready state, able to receive the message.

If the target RID isn't a member, or doesn't become ready by the time limit, it ends
with a target error or timeout. The framework doesn't automatically switch to a
different RID on the same MeshName.

Object Client can't register an application Node direct handler and isn't a Node
direct target. This restriction doesn't apply to a RouteMesh Channel Server
registered on the same MeshNode. The only pair that the Object role marks as not
needing a connection is one where both sides are Object Client and neither has
RouteMesh Channel Server membership. The full condition for creating an automatic
discovery intent is owned by
[Channel topology §8](01-channel-topology.en.md#8-routemesh-peer-connection-and-discovery-automatic-rid-comparison-manual-descriptor-based). A manual endpoint also checks the same
condition at handshake, closing the connection before ready and not reconnecting
under the same configuration generation. If a caller specifies an Object Client RID
as a Node direct target, it isn't switched to a different target — it ends with
`NotFound`.

## 3. How to Select a Target — ChannelName Select-One, Selection Order (Weighted Round-Robin)

[ChannelName select-one](../00-foundation/02-glossary.en.md#select-one) is a method of selecting one
Server, among several, to receive the current call. The framework performs the
following sequence as one operation.

A target preparing to terminate or move to a different host is excluded from new call
selection first, but can finish already-accepted work within a set time. This state —
blocking new work and cleaning up existing work — is called draining.

1. Finds one send path registered for ChannelName in the current process.
2. On a ClientServer path, submits straight to that channel's `DEALER` socket. Core picks
   the Server, and steps 3 to 5 below don't apply
   ([ClientServer §4](03-client-server-channel.en.md#4-weight-and-target-selection)).
3. On a RouteMesh path, only Server membership for the same ChannelName is used as
   candidates.
4. Excludes targets with weight 0 and [draining targets](../00-foundation/02-glossary.en.md#drain).
5. Picks one ready target with weight greater than 0, reflecting the
   [weight](../00-foundation/02-glossary.en.md#weight) ratio, and immediately submits the message.

The framework computes the sum of remaining positive weights, after applying
eligibility and drain conditions, using at least a 64-bit integer. It selects a
target by the relative ratio computed so this sum doesn't overflow. For example, if
two otherwise-equal candidates have weight `100` and `300`, the long-run selection
ratio is about `1:3`.

<a id="weighted-round-robin-selection-order"></a>
### Weighted Round-Robin Selection Order

This procedure applies to a RouteMesh path. RouteMesh carries several ChannelNames over one
`ROUTER` and sends to a named target RID, so Core can't pick per ChannelName. ClientServer has
a separate `DEALER` for each channel and uses
[the same procedure](../../../../../../../core/doc/spec/core/socket/06-dealer.en.md#3-outbound-peer-selection) in Core.

The framework keeps one accumulator per candidate and picks a target via the
following procedure. The accumulator starts at `0`.

1. Adds each candidate's own weight to its accumulator.
2. Picks the candidate with the largest accumulator. On a tie, picks the one earlier
   in **ascending candidate identifier order**. The identifier is
   [NodeRid](../00-foundation/02-glossary.en.md#meshnode). The identifier's byte sequence is compared as unsigned
   values from the beginning, and if one is a prefix of the other, the shorter one
   comes first. Using a different value pointing at the same target — like
   connection path or registration source — as the identifier causes the order to
   diverge between implementations.
3. Subtracts the sum of every candidate's weight from the picked candidate's
   accumulator.

The accumulator is kept by that ChannelName's send path. If the candidate list
changes, only the accumulators of candidates in the new list are kept — the rest are
discarded.

This procedure keeps the long-run ratio while **preventing consecutive selections
from piling onto one candidate.** With two candidates A and B at weight `100` and
`300`, four consecutive calls give `B, A, B, B` (assuming A's identifier comes
first) — not a pile-up like `A, B, B, B`. Candidates with equal weight are selected
alternately.

The same candidate list and accumulator state always produce the same order. The
application can rely on this reproducibility.

A ClientServer's local Server is a candidate on equal footing with a remote Server.
The channel's `DEALER` also connects to the local Server's endpoint, and Core doesn't
tell the two apart. The framework doesn't pick the local Server first, or exclude it
from candidates, just because it's in the same process.

Even if the local Server is selected, its handler isn't called directly. The actual
ClientServer record is sent from the Client `DEALER` to the Server `ROUTER`. A
local-transport bypass path that skips codec, HWM, timeout, correlation,
and reply handling isn't provided.

This local-candidate rule only applies to a ClientServer path. On a RouteMesh path,
the sending MeshNode itself isn't a candidate even if it registered the Server role
for the same ChannelName. This is because a RouteMesh candidate is the Server
membership [Channel Topology](01-channel-topology.en.md) §4 publishes to the
descriptor, and that set only represents membership that can be a remote target — a
MeshNode doesn't form a peer connection with itself. Selection sends to the chosen
target over the existing RouteMesh peer connection per the same document's
[physical connection diagram](01-channel-topology.en.md#physical-routemesh-diagram),
and Channel registration doesn't create a new socket. So calling RouteMesh
select-one on a MeshNode where only itself is that ChannelName's Server has no
candidates, and it fails with no target. To handle it in the same process, use a
ClientServer path.

<a id="clientserver-ready-wait"></a>
The two paths also handle the "no candidate yet" case differently. RouteMesh doesn't wait,
as above. If there's no ready target, ClientServer waits until a ready target appears. The same
holds when every connected Server has weight `0`. Core's
[wait token](../../../../../../../core/doc/spec/core/socket/README.en.md#whole-message-send-and-pending-admission) and the binding's
resubmission do the waiting, and the framework keeps no waiting list. A send's
wait termination is defined by [Submit and completion §7](../01-execution/01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout), and a request's by the remaining
request timeout ([Submit and completion §9](../01-execution/01-submit-and-completion.en.md#9-request-completion--the-completion-race-and-timeout-budget)).
The result of both paths follows [the Framework API channel selection result](../00-foundation/06-framework-api.en.md#channel-selection-result).
Framework startup doesn't wait for the local ClientServer connection to complete.

The two paths are handled differently because the meaning of "no candidate" differs.
On RouteMesh, no candidate means no peer has published Server membership for that
ChannelName, and waiting doesn't make one appear. On ClientServer, the local Server
already exists in the same process's configuration — only its connection hasn't
finished yet. Failing immediately in this window would give the application a
no-target result on a call right after startup, even though the configuration is
correct. The same applies to a remote Server.

```mermaid
sequenceDiagram
    participant Caller
    participant Index as Process Channel index
    participant Selector as Target selector
    participant Transport as Send route
    participant Target as Selected server

    Caller->>Index: submit ChannelName and message
    Index->>Index: check the registered send path
    alt RouteMesh path
        Index->>Selector: pass the ready Server candidates for the same ChannelName
        Selector->>Selector: exclude weight 0 and draining targets
        Selector->>Transport: submit the message to the selected target
    else ClientServer path
        Index->>Transport: submit the message to the channel's DEALER (Core picks)
    end
    Transport-->>Index: source-local queue acceptance complete
    Index-->>Caller: complete normally with no return data
    Transport->>Target: deliver the message
```

The diagram above shows target selection and the async submit path for a one-way send.
The completion boundary is defined by
[Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary).
The framework does not return the selected RID or server identity as an application result.

### The Candidate List and Selection Order Are Prepared in Advance Whenever State Changes

This section applies to the candidate list and selection order of a RouteMesh path.

- **The candidate list is rebuilt only when peer state changes; the call path only
  reads it.** If every call scanned all peers to check weight and drain conditions,
  a cost proportional to peer count would fall on every call, but peer state changes
  far less often than message frequency. When peer state changes, a new candidate
  list is built and swapped in, and no filtering or sorting is redone in between.

  **Internal check condition**: while peer state doesn't change, candidate filtering
  doesn't re-run on the call path.

- **The selection order is also precomputed at the moment the candidate list
  changes, and a call only moves a cursor.** Running the procedure above
  ([Weighted Round-Robin Selection Order](#weighted-round-robin-selection-order))
  in full on every call would put a cost proportional to candidate count N on every
  send. Since the procedure is deterministic, the interval between two occurrences
  of the same accumulator state is one period. Starting from the moment the
  candidate list changes, the procedure is run ahead of time, the accumulator states
  passed through are recorded, and once a previously-seen state recurs, everything
  up to that point is one cycle. Storing the once-through prefix and the repeating
  period separately means every later call only reads the stored array and advances
  the cursor, and the resulting order is exactly the same as running the procedure
  on every call.

  **Internal check conditions**:
  - `weight sum ÷ greatest common divisor` as a length must not be assumed to be
    the period only in the state where every accumulator is 0 — since a candidate
    change preserves the remaining candidates' accumulators, that state isn't
    guaranteed to be a point on a period that started at 0.
  - Waiting to return to the starting state is wrong — once the prefix is passed
    and the procedure enters the period, the starting state doesn't reappear.
  - The period search uses two upper bounds, on step count and on time. If a
    repeating state isn't found within the bounds, it falls back to running the
    procedure on every call. The search happens on the path where the candidate
    list changes, not on the send path.
  - The accumulator state and the cursor advance are ordered into a single
    sequence, because if a candidate swap and a selection happen at the same
    time, which state the pick is based on is undefined. If a single cursor is
    advanced by multiple threads, that synchronization cost stays on the send
    path, so a channel keeps only one selection path, or uses per-shard
    independent state. Per-shard independent state gives a different result
    order per shard, which fails to meet the reproducibility contract above, so
    a single path per channel is chosen instead.
  - Candidate array/sort/set construction isn't placed on the call path. The
    candidate list and the selection order are prepared together ahead of time,
    and a call only reads them.

### One Side Picks the Target on Each Path

**The framework doesn't rebuild what Core already does.** On both paths Core manages the connections.

| Path | Who picks the target | Why |
|---|---|---|
| RouteMesh | The framework picks a logical node and names its NodeRid. | A `ROUTER` only sends to a named RID and doesn't know ChannelNames. |
| ClientServer | Core's `DEALER` picks. | Each channel has one socket, and any Server may receive the message. |

On a path that uses a `DEALER`, no message is addressed to a particular Server, whether it is a
business message or a check message.

- **The framework doesn't manage the connection set belonging to one socket in
  Core's place.** If the Client's framework tells Core the candidate endpoints and each
  Server sets its own weight in Core, Core decides when to connect to each endpoint, when
  to reconnect after a connection drops, and which of the currently-existing
  connections to send a message over. If the framework crosses this boundary and
  tries to also pick the target, it takes on connection lifetime, reconnect
  backoff, and HWM and operation completion along with it. A structure that creates
  one socket per candidate so the framework picks isn't used either. Socket, fd, and
  monitor resources grow in proportion to candidate count, and when the picked Server
  is blocked the message can't move to another Server that has room.
- **Connection order can't be used to steer Core's choice.** Even if the candidate
  list is rotated so the computed winner comes first, the moment the receiving
  side puts that order into its own set, the order information is lost. Core
  doesn't promise connection order, so this approach can't enforce the selection
  result.

## 4. An Unregistered ChannelName

The same process can have MeshNodes and ClientServer clients for several
MeshNames. But if the called ChannelName isn't registered, a different MeshNode or
ClientServer client isn't searched and used instead.

This restriction only applies to the current ChannelName call's automatic
fallback. The application can start a separate call under a different registered
ChannelName, or start a new Node direct call specifying MeshName and target RID.
The framework doesn't switch the failed original call's target or send path to
this new call.

Registering the same ChannelName under two or more physical send paths also isn't
allowed. In this case host startup fails.

## 5. Why There Is No Automatic Resend After Selection

After the framework selects a target and submits the request, a connection closure
or timeout can occur. The resubmission boundary for the request in this case is defined by
[Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).

This is because the first target may have already run the request, with only the
reply not delivered. Resending to a different target could run the same work twice.

The application can explicitly start a new request after receiving a failure
result. The new request is a separate operation, not an automatic resend of the
previous request. The application must handle duplicate execution, considering that
the previous target may have already run the work.

- **If a call directly specifies a target, the framework doesn't pick a different
  target in its place.** A call like Node direct, where the caller directly
  specifies the target by `MeshName` and RID, differs from ChannelName select-one,
  which specifies only a name — select-one builds a candidate set and picks one
  every time ([§2](#2-how-to-select-a-target--node-direct)), but a call that
  directly specifies a target doesn't have the framework move to a different
  candidate even if the specified target isn't ready. "Doesn't switch the target"
  and "the call succeeds" are different guarantees — the rule of not switching the
  target doesn't reduce the failure probability when the specified target isn't
  ready, and such a call ends with a target error or timeout.

A one-way send's acceptance moment, and a request's final completion condition, are
defined by [Async Execution Policy](../01-execution/01-submit-and-completion.en.md).

## 6. How to Find and Run a Handler (Namespace, Context Information)

Node direct and ChannelName handlers register in different
[handler namespaces](../00-foundation/02-glossary.en.md#handler-namespace).

| Handler kind | Value distinguishing the handler | Queue it runs on |
|---|---|---|
| Node direct | Uses MeshName, message kind, and packet name together. | Runs on the Node application queue of the target MeshNode, which isn't Object Client. |
| ChannelName | Uses ChannelName, message kind, and packet name together. | Runs on the Channel application queue of the selected RouteMesh Server or ClientServer server. |

Registering a handler with the same [message kind](../00-foundation/02-glossary.en.md#message-kind)
and [packet name](../00-foundation/02-glossary.en.md#packet-name) twice in the same handler scope
fails startup. The same packet name can be used across different ChannelNames or
the Node direct scope.

The following .NET interface excerpt shows the two handler scopes are also
separated in the public API. `IZLinkRouteRequestHandler` handles a Node direct
request, and `IZLinkRequestHandler` handles a ChannelName request.

```csharp
public interface IZLinkRouteRequestHandler<in TRequest, TReply>
{
    ValueTask<TReply> HandleAsync(
        TRequest request,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken);
}

public interface IZLinkRequestHandler<in TRequest, TResponse>
{
    ValueTask<TResponse> HandleAsync(
        TRequest request,
        IZLinkMessageContext context,
        CancellationToken cancellationToken);
}
```

A handler is found by message kind and packet name. In the example below,
`AddRouteRequestHandler` registers in the Node direct handler scope, and
`AddRequestHandler` registers in the `"billing"` ChannelName's request handler
scope.

```csharp
var mesh = options.AddRouteMesh("service-mesh");

mesh.AddRouteRequestHandler<NodeBillingHandler, BillingRequest, BillingReply>(
    packetName: "billing.charge"); // registers the same packet name in the Node direct scope.

mesh.Channel("billing")
    .Server()
    .AddRequestHandler<BillingHandler, BillingRequest, BillingReply>(
        packetName: "billing.charge"); // registers the same name in the billing Channel scope.
```

For example, sending a `billing.charge` request via the `"billing"` ChannelName
runs `BillingHandler`. Sending the same packet name via Node direct runs
`NodeBillingHandler`, found in the separate Node direct scope.

The code above is a .NET expression showing the contract for readability. The
precise full signature is defined by
[.NET Channel Messaging Interface](../languages/dotnet/interfaces/04-channel-messaging.en.md) and
[.NET Configuration Interface](../languages/dotnet/interfaces/03-configuration-topology.en.md).

### Information Provided in the Handler Context

The Channel handler and filter context provide the following information.

- ChannelName
- Message kind and packet name
- Metadata
- Request correlation

Since ChannelName already uniquely determines the send path, a Channel handler
context doesn't require MeshName.

The Node direct handler context also provides the following physical route
information.

- MeshName
- Source node RID

Physical information the handler doesn't need for business processing — like
RouteMesh or ClientServer kind, endpoint, and selection result — is left in
monitoring.

### Spot and Actor Payloads Use a Separate Target API

Node direct, Spot direct — the direct call to a [Spot](../00-foundation/02-glossary.en.md#spot), a
logical instance with an address and state that remains reachable through the same global ID even
after the executing node changes — and Actor direct are different addressing methods, and their
handlers aren't mixed either.

A message sent via Node direct is processed by the specified MeshNode's Node direct
handler. The framework doesn't turn this message into a Spot or Actor message based
on the payload's type or content. To send a message to a
[Spot](../00-foundation/02-glossary.en.md#spot) or Actor, the application must use the dedicated
API that specifies a global [Spot ID](../00-foundation/02-glossary.en.md#spot-id) — the global
logical address that identifies a Spot — or ActorId from the start.

The framework preserves the request's reply route and correlation. An application
handler doesn't directly build a source endpoint or internal route frame.

## 7. The Boundary with Classic Fanout (Reserved Liveness Beacon Topic)

The delivery targets, completion, and the guarantees before and after a connection of
[Classic fanout](../00-foundation/02-glossary.en.md#classic-fanout) are defined by
[Interaction model §6](../00-foundation/04-interaction-model.en.md#6-classic-fanout). Classic
fanout doesn't share a target set with RouteMesh ChannelName select-one or Spot Logical
Multicast. This section defines only publisher configuration, the boundary of HWM admission
and `NoDrop`, the subscriber's topic registration, and the liveness beacon topic reservation.

**The channel's fanout builder alone sets publisher configuration.** The fanout builder
finalizes the send timeout and `NoDrop` before host startup, and they don't change at
runtime. Root or MeshNode settings don't supplement or override them. Setting them on a channel without the publisher role fails startup. The other publisher
socket settings are as follows.

- The Framework doesn't set the send HWM. The Core value applies as is.
- Linger is 0 on every publisher socket. Publish completes at admission, so shutdown doesn't
  wait for remaining sends. It's applied at creation and isn't changed to another value at
  shutdown.

A publisher created by automatic discovery and a manually connected publisher use the same
configuration. [Submit and completion §7](../01-execution/01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout)
defines the send timeout's value rules and completion result, and the language-specific
interfaces define the exact public types and member names.

Classic fanout's default behavior is loss-tolerant delivery. If a subscriber's receipt is
slow and the publisher's send queue reaches HWM, the message to that subscriber is dropped
and publish ends successfully. Delivery to the remaining subscribers isn't affected. The
publisher isn't stalled by one slow subscriber.

`NoDrop` changes only this HWM admission behavior. It doesn't apply to the subscriber
role or to an individual publish call. When it is `true`, if even one subscriber pipe
matching the topic isn't ready to accept a publish record, the publisher transport doesn't
submit that record to any matching pipe. It submits the complete record only when all
matching pipes can accept it. One slow subscriber can therefore delay completion of the
publish call. The setting defaults to `false` when omitted.

The waiting and completion contract for Publish and the rules for handling events before a
connection and during a disconnection follow
[Interaction model §6](../00-foundation/04-interaction-model.en.md#6-classic-fanout). An error
when the send timeout expires follows
[Framework error model §4](../00-foundation/07-framework-error-model.en.md#4-send-completion-and-failure).
Because `NoDrop` is a socket-level setting, it also applies to the liveness beacon sent on
the same PUB socket. [Transport liveness](05-transport-liveness.en.md) defines the result.

Turning `NoDrop` on doesn't change the delivery guarantees defined by
[Interaction model §6](../00-foundation/04-interaction-model.en.md#6-classic-fanout). It only
prevents HWM from admitting the event to some matching subscriber pipes but not others.

A Spot's [Logical Multicast](../00-foundation/02-glossary.en.md#logical-multicast) doesn't use a
PUB/SUB socket — it delivers to each participating node over the MeshNode
connection, so it isn't subject to this loss rule.

### Topics a Subscriber Receives

The subscriber role selects the records it receives with a set of topics registered at
startup. Each call to the builder's `Subscribe(topic)` adds one topic to this set.
Registering the same value twice is the same as registering it once. With no accepted
registration, the set is the same as one holding the empty topic. The set can't be changed after
startup. A rejected `Subscribe` call doesn't change the set. Registering a topic on a channel
without the subscriber role fails startup. The language-specific interfaces define the exact
public member name.

A record is delivered to a subscriber when its topic starts with any value in the set. A public
topic is a sequence of Unicode scalar values. An unpaired surrogate in a UTF-16 string and a byte
sequence that isn't valid UTF-8 are call-argument errors in publish and `Subscribe`. The
comparison is over the UTF-8 encoding of that sequence as is, with no normalization. The empty
topic matches every record. For example, a
subscriber that registered `order` receives `order`, `order.created`, and `orders`, but
not `payment`.

Only the records matching a subscriber's set are destined for that subscriber pipe, and the
same set determines the matching pipes used for `NoDrop` and HWM accounting. A subscription decides only whether a record is delivered. Handler selection
for a delivered event is defined by [Interaction model §6](../00-foundation/04-interaction-model.en.md#6-classic-fanout).

The framework always adds the liveness beacon topic below to the set the application
registered. So the beacon keeps arriving even when application topics are restricted, and
the connection-liveness judgement in [Transport liveness](05-transport-liveness.en.md) is the
same regardless of subscription settings.

### The Topic Reserved for the Framework's Connection-Liveness Check Cannot Be Used

On a Classic fanout connection, the framework checks whether a subscriber continues
to receive the publisher's signal within a fixed time limit. Checking whether a
connected peer's signal keeps arriving is called liveness checking.

The publisher periodically sends an internal signal so connection status can be
checked even with no application event. This signal is called a liveness beacon,
and uses the five bytes `01 5A 4C 46 31` as its topic.

The application can't use, in the public publish API or in `Subscribe`, a
[topic](../00-foundation/02-glossary.en.md#topic) that starts with this value. Because a
subscriber registers this value to receive the beacon, an application topic starting with
it would reach every subscriber regardless of subscription settings. Specifying such a
value causes a call-argument error at the call, without starting transport or changing the topic
set.

A topic that doesn't start with this value, as shown below, can be used.

```text
01 5A 4C 46 31       not usable: equals the beacon topic.
01 5A 4C 46 31 00    not usable: starts with the beacon topic.
01 5A 4C 46          usable: shorter, so it doesn't start with the beacon topic.
01 5A 4C 46 32       usable: last byte differs.
```

A subscriber doesn't treat this topic's signal as an application event. Since the
framework only uses it to check connection status, a registered fanout handler
isn't run, nor does the framework publish it to message-flow observation, which
records application message delivery flow. The byte format of this
[liveness beacon](../00-foundation/02-glossary.en.md#liveness-beacon) and the time criterion for
judging a connection lost are defined by
[Transport Liveness](05-transport-liveness.en.md).

A Spot's Channel-scoped [Logical Multicast](../00-foundation/02-glossary.en.md#logical-multicast)
and its publish completion contract are owned by
[Spot Messaging "4. Channel-Scoped Logical Multicast"](../03-spot-actor/02-spot-messaging.en.md#4-channel-scoped-logical-multicast).

### Classic Fanout's Interface and Usage Example

Classic fanout doesn't select one Server, like a ChannelName request does. It
delivers an event to subscribers connected to the publisher whose subscription to
that topic is ready. Each subscriber's registered typed fanout handler processes
the event.

In the following .NET interface excerpt, `Publish` returns a dedicated
`IZLinkFanoutPublishCall`. This call's `Async` waits for the local publisher
transport to accept the event — it doesn't wait for subscriber handler completion.
Normal completion has no public return value.

```csharp
public interface IZLinkFanoutClient
{
    IZLinkFanoutPublishCall Publish<TEvent>(
        string channelName,
        TEvent message);

    IZLinkFanoutPublishCall Publish<TEvent>(
        string channelName,
        string topic,
        TEvent message);
}

public interface IZLinkFanoutPublishCall
{
    ValueTask Async(
        CancellationToken cancellationToken = default);
}

public interface IZLinkFanoutHandler<in TEvent>
{
    ValueTask HandleAsync(
        TEvent message,
        ZLinkPublishMessageContext context,
        CancellationToken cancellationToken);
}
```

The following example shows building a `"system-events"` fanout channel and
processing a `SystemNotice` sent by the publisher in the subscriber's
`SystemNoticeHandler`.

```csharp
var fanout = options.AddFanoutChannel("system-events");

fanout.EnablePublisher(); // opens a PUB listener for this process to publish events.

fanout
    .EnableSubscriber()
    .Subscribe("system.notice") // receives only topics starting with this value; omit it to receive every topic.
    .AddHandler<SystemNoticeHandler, SystemNotice>(
        packetName: "system.notice"); // registers the typed handler to process received events.

await fanoutClient
    .Publish("system-events", new SystemNotice("maintenance starting"))
    .Async(cancellationToken); // waits for local send acceptance, not subscriber completion.
```

If the topic must be explicitly specified, use the
`Publish(channelName, topic, message)` overload. If omitted, the framework uses the
event's packet name as the topic. The interface above has no metadata setter. So
this document's Node direct/ChannelName application metadata contract doesn't apply
to Classic fanout publish.

The precise full signature is defined by
[.NET Channel Messaging Interface](../languages/dotnet/interfaces/04-channel-messaging.en.md) and
[.NET Configuration Interface](../languages/dotnet/interfaces/03-configuration-topology.en.md).

## 8. Failure and Termination

| Condition | Result |
|---|---|
| The Node direct target isn't a member of the same MeshName. | Ends with a target-not-found error. |
| The Node direct target's object role is `Client`. | Ends with `NotFound` since it's not an application target. Doesn't create a Client pair connection. |
| ChannelName isn't registered in the current process. | Ends with `NotFound` and isn't sent via a different send path. |
| ChannelName has no selectable target. | Follows [the Framework API channel selection result](../00-foundation/06-framework-api.en.md#channel-selection-result). |
| A known target's connection doesn't become ready by the time limit. | Ends with a route connection error or timeout. |
| No request handler was found, or the payload couldn't be interpreted. | Completes with an error reply [if a reply route remains](#reply-route-remains). |
| No one-way handler was found, or the payload couldn't be interpreted. | Doesn't deliver the message to a handler — records it in runtime observability information. |
| The host isn't accepting new submits. | Fails with that language's shutdown error. |

<a id="reply-route-remains"></a>A reply route remains when the received message is a request with a reply token,
the envelope header [parses as a `ChannelHeader`](03-client-server-channel.en.md#envelope-header-grammar), and
`correlation_id` is a string conforming to
[Request Correlation and Business Flow Identification §3](../06-observability/04-flow-correlation.en.md#3-format-and-ownership).
If another header field is invalid in that case, the request completes with an error reply. If this condition
is not met, no reply is built and the failure is recorded once in runtime observability information.

For a ChannelName call, the framework selects one Server on RouteMesh and Core selects it on ClientServer. A member in a
draining state — finishing existing work while stopping new-work acceptance — is
excluded from this selection candidate set, so it doesn't receive a new ChannelName
message.

Node direct behaves differently since the caller directly specifies the target
RID. Even if the specified node is draining, the framework doesn't switch to a
different RID. Whether this call succeeds is decided by the specified node's
connection and acceptance state.

ClientServer uses a separate client transport, so a message from a server that isn't a
reply is recorded as `ProtocolError` and isn't delivered to an application handler.

Each service runtime converts a transport-specific error into a common framework
result. A transport library's internal result isn't directly exposed on the
public call.

The full termination order is defined by
[Graceful Drain](../05-location-relocation/05-host-relocation-flow.en.md).

## 9. Metadata and Observation

### Application Metadata Travels Together with the Message

Application metadata is small key-value information sent separately from business
payload. Setting metadata on a Node direct or ChannelName send/request call
provides it to the selected target's handler context as an unchangeable
[metadata snapshot](../00-foundation/02-glossary.en.md#metadata-snapshot). This rule is the same
whether a RouteMesh or ClientServer send path is used.

As shown in the following .NET interface excerpt, send and request calls use a
common metadata-setting interface. You can set one pair directly, or pass an
already-built metadata bundle.

```csharp
public interface IZLinkMetadataCall<TSelf>
{
    TSelf Metadata(string key, string value);
    TSelf Metadata(ZLinkMessageMetadata metadata);
}

public interface IZLinkSendCall : IZLinkMetadataCall<IZLinkSendCall>
{
    ValueTask Async(
        CancellationToken cancellationToken = default);
}

public interface IZLinkRequestCall : IZLinkMetadataCall<IZLinkRequestCall>
{
    ValueTask<TReply> Async<TReply>(
        CancellationToken cancellationToken = default);
}
```

The following example shows sending tenant and locale together with a Channel
request, and how the selected Server's handler reads them. Node direct also uses
the same `Metadata(...)` call.

```csharp
var reply = await routeClient
    .RequestToChannel("billing", new BillingRequest(orderId))
    .Metadata("tenant-id", "tenant-42") // delivers tenant separately from the business payload.
    .Metadata("locale", "ko-KR")        // adds more metadata needed for the same call.
    .Async<BillingReply>(cancellationToken);

public sealed class BillingHandler
    : IZLinkRequestHandler<BillingRequest, BillingReply>
{
    public ValueTask<BillingReply> HandleAsync(
        BillingRequest request,
        IZLinkMessageContext context,
        CancellationToken cancellationToken)
    {
        var tenantId = context.Metadata.Find("tenant-id");
        // the selected Server reads the value from the unchangeable metadata snapshot.
        return HandleBillingAsync(tenantId, request, cancellationToken);
    }
}
```

Metadata's public contract is as follows.

| Item | Contract |
|---|---|
| Key and value | UTF-8 and contain no NUL. A key is not empty. |
| Total size | At most 1024 bytes, including encoded key, value, and structural overhead. [ClientServer §5.3](03-client-server-channel.en.md#53-application-record-contract) defines the encoding. |
| Setting the same key multiple times | The last value is sent. |
| Reading in a handler | Provided as an unchangeable snapshot; the application copies it to keep it after the handler turn ends. |
| Malformed metadata | Treated as a protocol error without running the handler. |
| Reply | Request metadata isn't auto-copied, and a regular reply has no metadata setter. |

Even if a handler starts a new request to a different node or Channel, the current
request's metadata isn't auto-copied. A value that needs to carry over must be
explicitly set by the application on the new call. Information the framework
auto-propagates, like trace correlation, is a separate framework field from
application metadata.

Metadata is logically delivered together with the message, but the frame layout
and encoding method inside the packet aren't part of the public contract. The
application doesn't directly build or interpret the metadata frame. Detailed
ownership and delivery rules are defined by
[Message Model](../00-foundation/05-message-model.en.md).

The precise .NET signature is defined by
[.NET Common Runtime Interface](../languages/dotnet/interfaces/01-common-runtime.en.md) and
[.NET Configuration Interface](../languages/dotnet/interfaces/03-configuration-topology.en.md).

### Observability Information

Observability information must distinguish the following values.

| Item | Meaning |
|---|---|
| ChannelName | Indicates which logical Channel call this is. |
| Send-path kind | Indicates whether RouteMesh or ClientServer path was used. |
| MeshName | Indicates the physical mesh, when a RouteMesh path was used. |
| Source and target RID, or [server identity](../00-foundation/02-glossary.en.md#server-identity) | Identifies the node the message actually moved to. On ClientServer, Core picks the Server, so the client's send record has no target, and the record of the Server that received the message holds the server identity. `flow_id` and `correlation_id` link the two records. |
| Selection result and send-path acceptance | Observes target selection and source-local queue admission, distinguished from each other. |
| Handler delivery result | Indicates the result of delivery to the target queue and handler. |
| Drain state | Indicates why a target was excluded from new selection. |

This physical identifier isn't added to the Channel handler context. Packet
payload, or a business identifier whose value space is too large, isn't used as a
metric label.

## 10. Verification Requirements

The following is verified using only the public surface (`SendToNode` ·
`RequestToNode` · `SendToChannel` · `RequestToChannel` calls, handler context, the
returned success/failure result, the public publish API). Each item leads to one
contract test.

**Target Selection**

- A Node direct message isn't delivered to a node other than the RID the caller
  specified.
- ChannelName only selects one send path registered in the current process.
- An unregistered ChannelName isn't automatically delivered via a different path.
- ChannelName select-one reflects weight, ready, and drain state together.
- RouteMesh's Node direct and ChannelName use the same MeshNode ROUTER.
- ClientServer Channel uses a separate client transport, and its selection is checked by
  [ClientServer §9](03-client-server-channel.en.md#9-verification-requirements).
- Targets and handler scopes of different MeshNames aren't mixed.
- On RouteMesh, candidates with equal weight are selected alternately across consecutive calls.
- With two candidates at weight `100` and `300`, four consecutive calls select in
  the order `B, A, B, B` (when the candidate with the smaller identifier is A).
- The same candidate list and the same selector state always produce the same
  order.
- The long-run selection ratio of two candidates at weight `100` and `300`
  converges to about `1:3`.

**Completion And Resend**

- After a request failure, it isn't automatically resent to a different Channel
  member.
- A reply completes the original request exactly once and isn't redelivered as a
  new application packet.

**Handler And Payload Boundary**

- Node direct payload doesn't go into a Spot callback or Actor handler.

**Fanout Subscription**

- A subscriber that never called `Subscribe` receives events of every topic.
- A subscriber that registered `order` receives `order.created` and doesn't receive `payment`.
- A subscriber that registered several different topics receives their union, and registering
  the same topic again doesn't change what it receives.
- A subscriber whose application topics are restricted keeps receiving the liveness beacon
  and stays ready.

**Fanout Liveness Boundary**

- Public publish and `Subscribe` reject a topic that starts with the liveness beacon topic.
- The liveness beacon isn't delivered to an application handler.
- Classic fanout's dedicated publish call doesn't provide an application metadata
  setter.

**Metadata**

- Metadata set on a Node direct or ChannelName call can be read as an unchangeable
  [snapshot](../00-foundation/02-glossary.en.md#snapshot) in the selected target's handler
  context.
- Setting the same metadata key multiple times applies the last value, and total
  size and malformed input are handled per the message model contract.
- Request metadata isn't auto-copied to a reply or to a request a handler newly
  starts.

---

[Channel·Transport topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 01. RouteMesh Topology](01-channel-topology.en.md) · [Next: 03. ClientServer Channel](03-client-server-channel.en.md)
