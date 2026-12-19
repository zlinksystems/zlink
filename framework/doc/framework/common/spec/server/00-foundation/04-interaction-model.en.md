---
title: "Interaction Model"
---

# Interaction Model

[Foundation topic index](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 03. Framework Overview](03-overview.en.md) · [Next: 05. Message Model](05-message-model.en.md)

> Defines how the target of a framework operation is selected, when the
> completion observed by the application occurs, and which owner performs the
> execution.

## 1. Common Model — Target Selection and Completion

The method of publishing one message to several remote nodes participating in the
same Channel and to a local [Spot](02-glossary.en.md#spot) is called
[Logical Multicast](02-glossary.en.md#logical-multicast). The value the Location Store records for which node
currently processes a global Spot or Actor is called
[authority](02-glossary.en.md#authority).

| Model | Target selection | Completion the caller observes |
|---|---|---|
| node direct send | The caller directly specifies one RID belonging to the same [MeshName](02-glossary.en.md#meshname) — a name identifying one [RouteMesh](02-glossary.en.md#routemesh) physical connection group. | Follows the one-way completion boundary in [Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary) |
| [node direct](02-glossary.en.md#node-direct) request | The caller directly specifies one RID belonging to the same MeshName. | Completes with one of reply, timeout, or route error. |
| channel send | The framework sends on the [RouteMesh](02-glossary.en.md#routemesh) — a scope in which multiple MeshNodes participate and exchange node and Channel messages — or ClientServer send path registered under [ChannelName](02-glossary.en.md#channelname) — a name identifying the Channel scope a message is sent to. The framework picks the one ready target on RouteMesh, and Core picks it on ClientServer. | Follows the one-way completion boundary in [Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary) |
| channel request | The framework sends on the [RouteMesh](02-glossary.en.md#routemesh) or ClientServer send path registered under `ChannelName`. The side that picks the one [ready target](02-glossary.en.md#ready-target) is the same as for channel send. | Completes with one of reply, timeout, or route error. |
| [Logical Multicast](02-glossary.en.md#logical-multicast) | The framework selects matching targets among `ChannelName`'s remote members and local Spots. | Completes with no return data once it starts the publish transaction. Doesn't wait for per-target submission or handler completion. |
| Spot message | The caller specifies a global [Spot ID](02-glossary.en.md#spot-id) — a globally unique logical address identifying a Spot — and the framework finds the [owner](02-glossary.en.md#owner) of the current [Ready](02-glossary.en.md#ready) — the state where a Spot can receive application messages — [authority](02-glossary.en.md#authority). | Follows the one-way completion boundary in [Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary); requests complete with the reply result |
| Actor message | The caller specifies a global Actor ID and the framework finds the current [Ready](02-glossary.en.md#ready) authority's owner. | Follows the one-way completion boundary in [Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary); requests complete with the reply result |
| Object create/get-or-create | The caller specifies a global ID and stable type, adding placement intent if needed. | Returns an `ActorRef`/`SpotRef` pointing at the created object, or a typed creation error. |
| classic fanout | The framework uses the set of ready subscribers with a matching topic subscription as the target. | Follows the one-way completion boundary in [Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary) |
| STREAM | The caller uses the connection identified by session RID. | Follows the one-way completion boundary in [Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary); requests complete with the reply result |

Picking one matching target in a Channel operation is called `select-one`.

The one-way completion boundary in this table is defined by
[Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary).
Message kinds are defined by [Message model §2](05-message-model.en.md#2-message-kinds-and-completion).

## 2. The Public Interface That Starts an Interaction

The following table shows where the application starts each interaction. `client`
is obtained via DI or the current handler context — the application doesn't
directly select a transport socket or endpoint.

| Interaction | Starting interface | Target the caller specifies |
|---|---|---|
| Node direct/Channel select-one | `IZLinkRouteClient` | Node direct: MeshName and target RID; Channel: ChannelName |
| Spot send/request | `IZLinkSpotClient` | Global Spot ID |
| Actor send/request | `IZLinkActorClient` | Global Actor ID |
| User Spot create/lookup | `IZLinkSpotManager` | Stable Spot type and, if needed, global Spot ID |
| Actor create/lookup | `IZLinkActorManager` | Global Actor ID and stable Actor type |
| Logical Multicast | `IZLinkSpotPublisherClient` | ChannelName and topic |
| Classic fanout | `IZLinkFanoutClient` | Fanout ChannelName and optional topic |
| STREAM send/reply | `IZLinkSessionClient` | The current [STREAM session](02-glossary.en.md#stream-session) — a server-side execution unit maintained from the time one STREAM client connection is accepted until it closes |

The code below is an explanatory declaration, abbreviated in .NET notation, to show
the shape of a common interaction. It doesn't require the same signature in other
languages — the precise per-language signature is owned by
[.NET Channel Messaging](../languages/dotnet/interfaces/04-channel-messaging.en.md),
[.NET Spot](../languages/dotnet/interfaces/05-spots.en.md),
[.NET Actor](../languages/dotnet/interfaces/06-actors.en.md), and
[.NET STREAM Session](../languages/dotnet/interfaces/07-stream-session.en.md).

```csharp
public interface IZLinkRouteClient
{
    // a direct operation where the caller specifies both Mesh and target node.
    IZLinkSendCall SendToNode<T>(string meshName, RoutingId targetNodeRid, T message);
    IZLinkRequestCall RequestToNode<T>(string meshName, RoutingId targetNodeRid, T request);

    // a select-one operation where the framework picks one ready target for ChannelName.
    IZLinkSendCall SendToChannel<T>(string channelName, T message);
    IZLinkRequestCall RequestToChannel<T>(string channelName, T request);
}

public interface IZLinkSpotClient
{
    // the framework finds the global Spot ID's current owner and sends.
    IZLinkSpotSendCall SendToSpot<T>(string spotId, T message);
    IZLinkSpotRequestCall RequestToSpot<T>(string spotId, T request);
}

public interface IZLinkActorClient
{
    // the framework finds the global Actor ID's current owner and sends.
    IZLinkActorSendCall SendToActor<T>(string actorId, T message);
    IZLinkActorRequestCall RequestToActor<T>(string actorId, T request);
}

public interface IZLinkSpotPublisherClient
{
    // publishes together to matching remote MeshNode and local Spot subscriptions.
    IZLinkPublishCall Publish<T>(string channelName, string topic, T message);
}

public interface IZLinkSpotManager
{
    // Create issues a new RID; GetOrCreate uses the RID the application specifies.
    IZLinkSpotCreateCall Create(string spotType);
    IZLinkSpotGetOrCreateCall GetOrCreate(string spotId, string spotType);
}

public interface IZLinkActorManager
{
    // the Actor create family always takes a global Actor ID and stable Actor type together.
    IZLinkActorCreateCall Create(string actorId, string actorType);
    IZLinkActorGetOrCreateCall GetOrCreate(string actorId, string actorType);
}

public interface IZLinkFanoutClient
{
    // builds a call to submit an event to the classic-fanout-only publisher transport.
    IZLinkFanoutPublishCall Publish<T>(string channelName, string topic, T message);
}

public interface IZLinkSessionClient
{
    // Send is a server-initiated packet; Reply is the current STREAM request's reply.
    IZLinkSessionSendCall Send<T>(T message);
    IZLinkSessionReplyCall Reply<T>(T message);
}
```

**A call object's option methods change that call object and return the same object.** This covers methods called before `Async()`, such as `Unreliable(channel)` and `Compress()`; the submission uses the changed option even when the return value is ignored. All four languages behave the same so that a call whose return value is dropped in one language does not silently go out on a different transfer (such as reliable send) (user decision 2026-12-15, #29). A call object is used for one submission and is not reused as a template for several. Submitting a call object that was already submitted sends nothing and fails (`ValidationFailed` on a client connector, the language's invalid-use error on the server). The first submission's result and its message ownership are unchanged (user decision 2026-12-15, #29).

A `Send...` call uses `Async()`; its one-way completion boundary is defined by
[Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary). A `Request...` call waits for a reply via `Async<TReply>()`.
Even in a language declaring `Yield<TReply>()`, this operation can only be used on
the shared turn of a `SpotWide` User Spot or Instance Spot.

## 3. Node Direct and Channel Select-One

Node direct uses the physical `MeshName` topology as-is, while channel
select-one layers a process-local logical address on top of it. We look at the
two layers separately.

```mermaid
flowchart LR
    App[Application] -->|specifies meshName + target RID| Src[Source MeshNode]
    Src -->|physical ROUTER connection, addresses directly by RID| Tgt[Target MeshNode]
```

```mermaid
flowchart LR
    App[Application] -->|specifies ChannelName only| Sel{decide process-local<br/>send path}
    Sel -->|RouteMesh| RM["one ready member<br/>with weight > 0"]
    Sel -->|ClientServer| CS["submit to the channel's DEALER<br/>Core picks one ready server"]
    RM --> Submit[submit right after selection]
```

The physical diagram shows that node direct uses the actual ROUTER connection of
the RID the caller specified, as is. The logical diagram shows that RouteMesh channel
select-one only rides that physical connection after picking one from the
process-local candidate pool. A RouteMesh channel call isn't fixed to any physical
connection until the logical diagram's selection finishes.

- **Node direct is used for infrastructure and explicit owner routing.** If the
  target RID isn't a current Mesh member, it ends with `NotFound`; if it's a
  member but the pipe isn't ready, it waits up to the send-readiness limit and
  then ends with `Unavailable`. The Node direct request resubmission boundary is defined by
  [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).
- **A global Spot/Actor message only uses a cached Ready route and a committed
  [Message Follow](02-glossary.en.md#message-follow) — the action of forwarding a
  message that arrives at the previous owner node, on behalf of the new owner,
  after relocation — route.** If it can't relay to the current owner within the
  Message Follow limit, it ends with `Unavailable`, and the source doesn't read
  the Store and resubmit the same operation to a different owner.
- Channel operation process-local send path, select-one choice, and submit order follow [Channel Messaging §3](../02-channel-transport/02-channel-messaging.en.md#3-how-to-select-a-target--channelname-select-one-selection-order-weighted-round-robin).
- ChannelName weight `0` selection follows [Channel Messaging §3](../02-channel-transport/02-channel-messaging.en.md#3-how-to-select-a-target--channelname-select-one-selection-order-weighted-round-robin).
  Logical Multicast remote targets follow [Spot Messaging](../03-spot-actor/02-spot-messaging.en.md).
- **The select-one target commitment and HWM retry boundary are defined by
  [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).**
  Direct calls do not use select-one.
- **Node direct keeps RID, Spot/Actor keeps global ID, and session keeps a
  binding token — physical peer lifecycle generation isn't exposed as public
  target identity.**
- **The same ChannelName can't be registered under multiple physical send
  paths.** So the caller doesn't specify MeshName or ClientServer kind.
  Registering ChannelName under different topologies in the same process fails
  host startup as a configuration error.
- **Node direct keeps using [MeshName](02-glossary.en.md#meshname)/RID.** A
  Logical Multicast caller only specifies ChannelName and topic — the
  process-local channel index decides the owner RouteMesh's MeshNode. The
  selected owner MeshName is only observed in internal routing and runtime
  monitoring.

## 4. Send and Request

`send` is a one-way operation with no reply, and `request` is an operation that
completes with a reply or an error. Both calls can target a non-node-local
destination, so the timeout/route-error branch splits between the caller and the
remote owner.

```mermaid
sequenceDiagram
    participant App as Application
    participant Src as Source outbound queue
    participant Tgt as Target owner

    App->>Src: RequestToXxx(...).Async<TReply>()
    alt source-local admission succeeds within request timeout
        Src->>Tgt: builds reply correlation and delivers the request
        alt reply arrives
            Src-->>App: completes with the typed reply
        else no response by request timeout, or route error
            Src-->>App: completes with the matching framework error
        end
    else admission fails by request timeout
        Src-->>App: completes with DeadlineExceeded (a later send remains possible)
    end
    Note over Src,Tgt: Submit and completion §5 defines request resubmission
```

- **`send` terminates with the async submit and the synchronous blocking terminator.** The one-way completion boundary and terminator kinds are
  defined by [Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary).
- **If the queue is temporarily full, a send waits until capacity recovers.** There is no time
  limit and no caller cancellation; wait termination is defined by
  [Submit and completion §7](../01-execution/01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout). A one-way error occurring after acceptance is reported
  through the standard logger/telemetry provider configured by the application
  and through monitoring. The framework provides no dedicated runtime error
  sink.
- **Global Spot/Actor send also uses the same terminators (the async submit and the synchronous blocking terminator).** The source
  resolves the current Ready authority. The completion boundary is defined by
  [Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary). A cache hit also keeps the same public meaning, so it
  has no other terminator or immediate-completion path depending on cache state, and doesn't require the caller to supply an owner node and generation.
- **A message call doesn't create a Missing object's creation intent by
  default.** Only when Instance intent is specified on a Spot-specific fluent
  call, and no Instance Spot is running, is a new Spot created and prepared to
  process the first message. This process is called
  [cold activation](02-glossary.en.md#cold-activation). The starting method
  still only takes a global [Spot ID](02-glossary.en.md#spot-id) — an optional
  [stable type](02-glossary.en.md#stable-type) and initial Mesh are cold
  activation options on the fluent call.
- **The one-way completion, failure, and resubmission boundaries are defined by
  [Submit and completion §§4–5](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary).**
- **`request` builds reply correlation on the selected send path and delivers
  the terminal result exactly once.** Request timeout limits send-stage admission and the reply
  wait together. The timeout budget is set by
  [Submit and completion §9](../01-execution/01-submit-and-completion.en.md#9-request-completion--the-completion-race-and-timeout-budget). The resubmission boundary after route error or timeout is defined by
  [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification). Each language's transport error is converted into one of this
  document's closed framework results — a transport-specific result isn't
  exposed on the public call.
- **A request started from a Spot preserves the original activation and
  generation in the completion record.** It doesn't re-dispatch the reply as a
  new application message. A request sent to a different RouteMesh or
  ClientServer Channel also follows the same single terminal-completion rule.
- **Messages successfully submitted by the same origin to the same destination
  pipe are FIFO.** A global order across different destinations, origins, or
  sessions isn't guaranteed.

The precise meaning of the common kinds returned by `Send` and `Request`, and of
timeout and cancellation, is defined by the
[Framework Error Model](07-framework-error-model.en.md).

## 5. Spot Logical Multicast

A Logical Multicast publish takes the target ChannelName,
[topic](02-glossary.en.md#topic), and typed payload. At publish time it
snapshots the remote [MeshNode](02-glossary.en.md#meshnode) and local Spot
matches.

- Submits a routed message once per remote MeshNode.
- The receiving MeshNode checks its local subscription for
  `(ChannelName, topic filter)`.
- Matching Spot queues on the same node share a reference to immutable payload
  storage.
- Doesn't relay to a different MeshNode or replay a past event.

```mermaid
sequenceDiagram
    participant App as Application
    participant Exec as I/O executor
    participant Rem as Remote MeshNode
    participant Loc as Local Spot queue (same node)

    App->>Exec: Publish(channelName, topic, message)
    alt worker slot secured
        Exec-->>App: completes normally (no return data) — transaction starts
        Note over Exec,Loc: the public call has already ended,<br/>per-target submission continues internally from here
        Exec->>Rem: submits a routed message once per MeshNode
        Rem->>Rem: checks local subscription for (ChannelName, topic filter)
        Exec->>Loc: submits independently to matching local Spot queue
    else cancellation or shutdown before commit
        Exec-->>App: cancellation or ShuttingDown (transaction didn't start)
    end
```

- **The framework service runtime submits the publish transaction to a bounded
  I/O executor.** It waits for a worker slot with no time limit; if cancellation or shutdown is
  decided first, the transaction doesn't start
  ([Submit and completion §6](../01-execution/01-submit-and-completion.en.md#6-logical-multicast-and-classic-fanout)). Once handoff
  succeeds and the transaction starts, the public terminal completes normally
  with no return data, and the runtime keeps submitting to each remote target
  and local Spot queue internally.
- **The transaction start is the commit point of the
  [snapshot](02-glossary.en.md#publish-target-snapshot) operation.** Cancellation or shutdown
  doesn't stop processing of remaining targets. An earlier-accepted remote
  target or local Spot queue isn't canceled because a later target failed.
- **It completes normally even if the snapshot has 0 targets.** Remote
  unreachability after the transaction starts, and waiting for room in a local
  Spot queue, don't roll back already-accepted targets or retry the whole
  publish. Per-target accept/failure results
  aren't returned as a public result or aggregated into publish-only
  monitoring values.
- **Publish's normal completion means the transaction started.** It doesn't
  guarantee submission to the fixed snapshot's targets, Spot handler
  execution, subscriber receipt, or local Spot queue acceptance on the
  receiving MeshNode after the remote ROUTER accepts it.

## 6. Classic Fanout

[Classic fanout](02-glossary.en.md#classic-fanout) is a publisher/subscriber
channel independent of MeshNode. It only delivers a new event to a subscriber whose current
connection is ready and whose registered topics match the publish topic. Topic registration
and matching are defined by
[Channel messaging §7](../02-channel-transport/02-channel-messaging.en.md#7-the-boundary-with-classic-fanout-reserved-liveness-beacon-topic). The publisher doesn't store an event before connection or during a
disconnection, and doesn't replay it after reconnecting.

- **The publisher call waits for local admission up to the publisher socket's send timeout.** Like other
  one-way calls, its terminators are the async terminator and the synchronous blocking terminator
  ([Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary)). Even with 0
  subscribers, it completes normally with no return value once the local
  publisher queue accepts the event. This completion doesn't mean subscriber
  receipt or handler completion.
- **Publish's common input is ChannelName, topic, and typed event.** A
  convenience call using the typed event's packet name as the topic also
  builds the same operation. Both calls use the same publisher transport,
  timeout, and async completion rules; subscriber dispatch selects the handler
  by [packet name](02-glossary.en.md#packet-name) and preserves topic in the
  handler context.
- **The publisher publishes ChannelName and the actual endpoint to a dedicated
  location descriptor.** An automatic subscriber connects to every live
  publisher for the same ChannelName and doesn't connect to a different
  ChannelName or a different [descriptor](02-glossary.en.md#descriptor) kind.
  A manual subscriber only connects to the specified endpoint.
- **The publisher binds its endpoint during host startup.** It doesn't wait for
  the first publish. If the bind fails, startup fails. So a subscriber can
  connect to a started publisher before its first publish.

Logical Multicast and classic fanout both offer a publish/subscribe usage
experience, but since their delivery targets and guarantees differ, they're
registered as separate features.

## 7. Spot and Actor

A Spot is a logical mailbox owned by a MeshNode. Messages sent to that Spot pile up in the
mailbox, and the framework takes them out one at a time and hands them to a handler.

### Three Kinds of Spot

Spots come in three kinds, split by how they are created. The split governs the execution
order and the Actor membership rules that follow, so it comes first. In familiar terms:

- **Entry Spot** — the place where Actors are born and destroyed. It is where a connecting
  player's Actor first sets foot, and where an Actor that has not joined any room yet stays.
  In a game this is the **lobby**; in a web service, the **entry session** right after login.
- **User Spot** — a place where several Actors gather and exchange messages. The application
  opens it when it needs one and closes it when it is done. In a game this is a **game room**;
  in a web service, a **single collaborative document** or chat room several participants have
  joined. Player Actors move here from the lobby and exchange messages inside the same room.
- **Instance Spot** — a place where no Actor lives. Use it when requests about one subject
  arrive from several places and must be lined up and handled one at a time. In a game this is
  ranking aggregation or a mailbox; in a web service, the place that handles the requests
  converging on a single order number without overlap.

The analogies are only aids. The contract is what the table and the sections below state.

| Kind | When to use it | Who creates it, and when | Do Actors belong to it? |
|---|---|---|---|
| Entry Spot | When you need a place to create and destroy Actors (lobby) | The framework creates it when the Object Server starts and issues the Spot ID. | Yes |
| User Spot | When several Actors must gather and exchange messages (game room) | The application creates it explicitly through the manager when needed. | Yes |
| Instance Spot | When requests on one subject must be handled in turn without overlap | No separate create call — it is prepared when the first message addressed to that Spot arrives. | No |

The exact creation API is owned by
[Entry Spot, User Spot, and Instance Spot](02-glossary.en.md#entry-user-instance-spot), and the
detailed comparison of the three kinds by
[Spot Model §3](../03-spot-actor/01-spot-model.en.md#3-similarities-and-differences).

### The Unit That Runs One Thing at a Time

An [execution gate](02-glossary.en.md#execution-gate) grants a callback authority to run now.
The [execution contract §2](../01-execution/02-handler-turn-and-execution-gate.en.md#execution-gate) owns sharing scope and turns by Spot kind;
[§3](../01-execution/02-handler-turn-and-execution-gate.en.md#yield-gate-and-claim) owns gate release and Actor claims during Yield.

A Node handler does not read a Spot’s mailbox on its behalf. A Spot’s work runs on the Spot’s turn.

### Creating a Missing Instance Spot by Message

A target Instance Spot that does not exist yet is created only when the
[Spot direct](02-glossary.en.md#spot-direct) call states
[Instance intent](02-glossary.en.md#instance-intent). Without it, nothing is created.

Even when several nodes try to create the same Spot at once, only one actually does. The order
is as follows.

1. The one node that won creation rights from the
   [Location Store](02-glossary.en.md#location-store) runs the
   [factory](02-glossary.en.md#factory).
2. That node confirms the first record in the [durable activation inbox](02-glossary.en.md#durable-activation-inbox).
3. It commits a location `Ready` carrying the recovery root and cursor needed for recovery.
4. The framework restores the first record to the head of the local queue, then opens the
   activation barrier.

A receiver that loses the first-message `Reserve` does not use the winner's result or
forward its admitted operation. It completes that operation under
[Spot address messaging §4.2](../03-spot-actor/06-spot-address-messaging.en.md#42-when-several-nodes-receive-the-first-message-at-once).

### `ActorRef` and `SpotRef` — A Snapshot of Where It Was

`ActorRef` and `SpotRef` are values that **capture where the object was when it was looked up**,
and they never change once created. They hold three things.

- the global ID
- [ObjectGeneration](02-glossary.en.md#objectgeneration) — the number that distinguishes an
  object re-created under the same ID from the earlier one
- the `MeshName` and `NodeRid` at lookup time

They do not hold endpoints, internal frames, or runtime resources.

After an Actor moves to another node, reading a bound session's `Ref`/`ref()` again returns a
**new value** holding the same ActorId and ObjectGeneration with the `MeshName` and `NodeRid` of
the node it moved to. A value already obtained stays as it is — so a value kept around and used
later can point at the old location.

To send an ordinary message, specify the global ID, not this value. The framework finds which
node currently holds the object at that moment.

### How a Message Sent to an Actor Travels

An Actor message resolves the node that currently holds the Actor from the global Actor ID, then
places the message directly in that Actor's mailbox. **It does not pass through the Spot's
message queue.**

The execution turn follows the first table in §7 — an Entry Spot's Actors and a `PerActor` User
Spot's Actors each have their own turn, while a `SpotWide` User Spot's member Actors share a turn
with the Spot.

When an Actor handler must read or change state the Spot owns, it submits a separate send or
request to the Spot. That work runs on the Spot's turn.

### What Keeps Going While a Handler Waits

Completion handling for Node, Spot, and Actor calls and for binding operations keeps going even
while an application handler is waiting on something. This handling happens in an execution area
separate from the handler.

## 8. STREAM Session

A STREAM session owns connection lifecycle and packet order.

- **The framework's internal recv loop puts a packet on a managed queue and
  then runs the session callback.** The same session's packets and lifecycle
  callbacks run serially — a global order across different sessions isn't
  guaranteed.
- **Once a Session and Actor are bound, session ingress submits complete
  messages to the Actor mailbox.** A message an Actor sends to the client uses
  the current binding's session FIFO. During an Actor move, a session barrier
  distinguishes old-epoch from new-epoch order.
- **The server package's bound session send, session Actor relay, and
  explicit STREAM send/reply also return the same async-only one-way
  admission result.** A separate stream connector package's send builder
  follows the connector package's contract. A STREAM reply's wait also follows
  [Submit and completion §7](../01-execution/01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout) and doesn't use the caller's request timeout.
- **If the reply sequence or one-shot token is invalid, or the same reply call
  is submitted twice, it ends as a local exceptional completion.** The first
  valid reply terminator atomically consumes the token before transport
  admission. Even if the terminator that consumed the token completes with a
  failure, the token isn't reused. If two calls built from the same token
  race, only one starts transport admission.

Connection acceptance, registration, and dispatch context for a STREAM session
are defined by
[STREAM Server Session](../04-session/01-stream-session.en.md); responsibilities
during Session/Actor bind, rebind, and relocation are defined by
[Session And Actor Binding](../04-session/02-session-actor-binding.en.md).

## 9. Representative Public Call Examples

The following code compares how the interactions from the previous sections
specify a target and which terminal method they end with. It doesn't require
the same signature in other languages — the precise signature is defined by each
language's per-language interface. `routes`, `spots`, `actors`, manager, and publisher
are public clients obtained via DI, and RID and ID are assumed already held by
the application. The business message types are illustrative examples.

### 9.1 Node Direct and Channel Select-One

```csharp
// Node direct: the application specifies a particular node RID in the "world" Mesh.
await routes
    .SendToNode("world", targetNodeRid, new ReloadConfig())
    .Async();

// Channel select-one: the framework picks one ready server in the "game" Channel.
MatchFound match = await routes
    .RequestToChannel("game", new FindMatch(playerId))
    .Timeout(TimeSpan.FromSeconds(2))    // limits send admission and the reply wait together.
    .Async<MatchFound>(cancellationToken);
```

The first call doesn't pick a different node if the specified RID fails. The
second call can pick a different eligible target under the same ChannelName only
until one target accepts the operation.

### 9.2 Spot/Actor Messages and Creation

```csharp
// Existing Spot: the framework finds the Spot ID's current Ready owner and sends the request.
RoomState room = await spots
    .RequestToSpot(roomId, new GetRoomState())
    .Timeout(TimeSpan.FromSeconds(1))
    .Async<RoomState>(cancellationToken);

// Missing Instance Spot: only prepares the Spot when explicit intent is given, and processes the same first request.
ShardState shard = await spots
    .RequestToSpot(shardRid, new LoadShard())
    .InstanceSpot("world-shard")         // starts cold activation only when this intent is present.
    .InMesh("world")                     // initial Mesh for the newly created Instance Spot.
    .Async<ShardState>(cancellationToken);

// A User Spot is either explicitly created via a manager call or joins an existing creation attempt.
ZLinkSpotCreateResult createdSpot = await spotManager
    .GetOrCreate(roomId, "room")
    .InMesh("world")
    .Async(cancellationToken);

// An Actor message goes directly into the Actor queue without going through the member Spot's message queue.
PlayerState player = await actors
    .RequestToActor("player-42", new GetPlayerState())
    .Async<PlayerState>(cancellationToken);

// Actor creation specifies the global Actor ID and stable Actor type together.
// The result distinguishes an existing-Actor lookup, new-creation approval, and application decline.
ZLinkActorCreateResult actorCreation = await actorManager
    .GetOrCreate("player-42", "player")
    .InMesh("world")
    .Async(cancellationToken);
```

A regular Spot/Actor message doesn't take a target node or endpoint. Even though
`SpotRef` and `ActorRef` have a NodeRid, it isn't used as a regular message's
address — the framework re-confirms the global ID's current authority.

### 9.3 Logical Multicast and Classic Fanout

```csharp
// Logical Multicast: publishes together to matching remote nodes and local Spot subscriptions.
await spotPublisher
    .Publish("world-events", "zone.7", new WeatherChanged("rain"))
    .Async(cancellationToken);

// Classic fanout: targets subscribers currently connected on an independent publisher transport with a matching topic subscription.
await fanout
    .Publish("telemetry", "server.health", new HealthSample(cpu, memory))
    .Async(cancellationToken);
```

Neither publish waits for handler completion. Per-target submission results
aren't returned as a public result or aggregated into publish-only monitoring.

### 9.4 STREAM Session

```csharp
// submits a server-initiated one-way packet to the current session FIFO.
await sessionClient
    .Send(new ServerNotice("maintenance"))
    .Async();

// only consumes the current request's reply capability, exactly once, from within a STREAM request handler.
await sessionClient
    .Reply(new LoginAccepted(playerId))
    .Async();

// bound Actor relay submits to the Actor mailbox using the current session binding.
await sessionActor
    .RelayAsync(
        ZLinkMessage.From(new ClientInput(sequence, command)));
```

`Reply(...)` isn't an API for sending an arbitrary server-initiated message. It
consumes the reply capability of the STREAM request the current handler received.
A regular server-initiated packet uses `Send(...)`.

## 10. Handler Failure

- **A request whose reply route can be restored completes with a structured
  error reply.** A message whose reply route can't be restored, and a
  one-way message, are dropped, leaving a structured log and metric matching
  the cause.
- **An application handler exception is also recorded as an error on the
  one-way path.** A logger or telemetry-provider failure doesn't change the
  original reply or drop result.

## 11. How Termination Affects Interaction

New-work admission is a lifecycle decision separate from handler execution order.
[Host relocation §14](../05-location-relocation/05-host-relocation-flow.en.md#14-the-race-between-shutdown-and-relocate)
owns the Shutdown host [admission seal](02-glossary.en.md#admission-seal) and the Relocate unit seal.
Feature-specific selection, placement, and existing-owner routing follow
[§15 of that document](../05-location-relocation/05-host-relocation-flow.en.md#15-admission-per-state).
This document therefore does not combine `Relocating` and `Draining` into one admission condition.

## 12. Verification Requirements

Using only the completion values returned by `Send`/`Request`/`Publish`/create
calls of the public client interfaces (`IZLinkRouteClient`, `IZLinkSpotClient`,
`IZLinkActorClient`, `IZLinkSpotManager`, `IZLinkActorManager`,
`IZLinkSpotPublisherClient`, `IZLinkFanoutClient`, `IZLinkSessionClient`),
verify the following. Each item maps to one test.

**Target selection**

- Node direct is sent only to the RID the caller specified, and doesn't
  automatically pick a different node even if that RID fails.
- Channel select-one picks one ready target at the moment of each call, and a
  member with weight 0 is excluded from new channel selection and from
  RouteMesh Logical Multicast remote targets.
- Registering the same ChannelName under different topologies
  (RouteMesh/ClientServer) fails host startup as a configuration error.
- A Spot/Actor message is delivered by resolving the current Ready authority
  from the global ID, and the NodeRid held in `SpotRef`/`ActorRef` isn't used
  as a regular message's address.

**Completion**

- Verify node direct, channel, Spot/Actor, and STREAM one-way completion against [Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary).
- A node direct request, channel request, Spot/Actor request, and STREAM
  request complete with one of reply, timeout, or route error.
- Object create/get-or-create returns an `ActorRef`/`SpotRef` pointing at the
  created object, or a typed creation error.
- Logical Multicast publish and classic fanout publish complete with no
  return data solely on the publish transaction starting (or local publisher
  queue acceptance), without waiting for per-target handler execution or
  receipt — they complete normally even with 0 subscribers.
- Messages successfully submitted by the same origin to the same destination
  pipe arrive in FIFO order.

**Failure**

- A one-way send never ends because of time. Verify wait termination against
  [Submit and completion §7](../01-execution/01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout).
- If a Classic fanout publish isn't admitted by the publisher send timeout, it ends with
  `DeadlineExceeded`.
- Verify request resubmission after route error or timeout against [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).
- If a reply is submitted twice with the same reply token, the second call
  ends as a local exceptional completion.
- A request whose reply route can be restored completes with a structured
  error reply; a message whose reply route can't be restored, and a one-way
  message, are dropped and remain only as a log/metric.
Public shutdown and relocation observations reference
[Host relocation verification requirements](../05-location-relocation/05-host-relocation-flow.en.md#17-implementation-and-contract-test-verification-requirements).

---

[Foundation topic index](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 03. Framework Overview](03-overview.en.md) · [Next: 05. Message Model](05-message-model.en.md)
