---
title: "Guide Home · C#/.NET"
---

# ZLink Framework .NET — User Guide

<!-- language-switch:start -->
View in another language — [C++](../../../cpp/guide/server/README.en.md) · **C#/.NET** · [Java](../../../java/guide/server/README.en.md) · [Kotlin](../../../kotlin/guide/server/README.en.md) · [Node/TypeScript](../../../node/guide/server/README.en.md)
{ .zlink-langswitch }
<!-- language-switch:end -->

A `.NET` application framework for building **server systems where real-time
messaging matters** out of several cooperating processes. It goes straight into
`ASP.NET Core`, so there is no separate runtime to move to.

A single on-premises node that uses Spots and Actors still requires a Location Store.
A single-node deployment can use the official Redis provider.
For automatic Location Store failover, use the production configuration of the official etcd provider.
There is no in-memory Location Store that an application can register (the .NET in-memory store is internal and for tests). Use Redis in development as well.
A PostgreSQL provider is planned for 0.36.1 ([#6837](https://github.com/zlink-systems/zlink/issues/6837)).
See the registration examples in [Store setup](25-location.en.md#store-setup) and [Single-process chat server](#single-process-chat).

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:mesh-register"
```

Register one handler and the framework takes care of message decoding, routing
and encoding.

---

## Systems It Is Built For

It is designed for systems where several server processes divide the roles
between them and state changes reach the client in real time.

| Domain | Core scenario |
|--------|--------------|
| **Real-time games** | Create a room -> player joins -> game state updates -> client push |
| **Customer support chat** | Open a conversation -> assign an agent -> relay messages -> push conversation state |
| **Order workflow** | Accept an order -> process each step -> change state -> notify the client |
| **Delivery and dispatch** | Request a dispatch -> assign and accept -> track state -> real-time push |

The shape they share is that server processes for each role talk in typed
messages, and the client receives state changes over a real-time connection.

A session node manages client sessions. A play node hosts Spots for roles such as zones,
dungeon instances, tables, and matches. An api node receives and handles requests like an
ordinary HTTP server. Examples include matchmaking and reading or writing Actor data in a database.
When a play node calls the api node over a ZLink [ClientServer Channel](../../../common/spec/server/02-channel-transport/03-client-server-channel.en.md), the play node acts as the Client and the api node as the Server.

<iframe class="zlink-diagram" src="/common/diagrams/guide-topology-en.html"
        title="Servers for each role talk in typed messages and the client receives over STREAM" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/guide-topology-en.html" target="_blank">↗ Open larger</a></p>

---

## Core Capabilities

### Channel messaging — typed request-reply between servers

A channel is a name given to a path between servers. One side sends a request to
the channel name and the other side handles it and replies. Serialization (JSON ·
MessagePack · Protobuf) is the framework's work.

The sending side.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Client/Program.cs:channel-request-call"
```

The receiving side.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Channel/GetPlayerProfileHandler.cs:channel-request-handler"
```

Besides request-reply there are the fanout (pub/sub) and route mesh (address
routing) patterns.
[Channel messaging →](20-channel-messaging.en.md)

---

### Spot — a unit of state without locks

A Spot binds **one region of state** and its participants into an execution unit:
a game room, a support conversation, a unit of order processing. Everything that
happens inside one Spot — participant packets, timers, joins and leaves — is
processed **serially**. State is reached without a lock, and two requests never
overlap in the same Spot even when the handling is asynchronous.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Spots/GameRoom.cs:spot-class"
```

It divides into an entry spot that assigns (one per node) and a room spot that
holds the state (one per unit). Periodic work is registered as a timer.
[Spot →](21-spot.en.md)

---

### STREAM and Actor — the client's real-time connection

A client's real-time two-way connection is a **STREAM**, and the server-side
object standing for one connection is an **Actor**. When a client connects, a
session creates the Actor, and the Actor joins a Spot to take part in handling
its state.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Sessions/GameSession.cs:session-actor-relay"
```

The client side of the connection is a separate product, the stream connector.
[STREAM →](23-stream.en.md) · [Binding a session to an Actor →](24-actor-session.en.md)

---

### Location — endpoints stay out of the code

When several servers of the same role are up, the address of the one to connect
to is not written in the code. A shared location store keeps the addresses, and
each server looks up the node an id is on right now.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:location-store"
```

[Location →](25-location.en.md)

---

### What `ASP.NET Core` provides

The DI container, configuration, HTTP endpoints and logging are `ASP.NET Core`'s own.
ZLink Framework registers its handlers and meshes on top of them, so REST
endpoints and real-time connections run in the same process.

---

## On-premises chat server

### Single-process chat server {#single-process-chat}

An on-premises chat server can run the session, play, and API roles in one ASP.NET Core host.
The STREAM session accepts connections, and the Object Server hosts conversation Spots and device Actors.
ASP.NET Core serves HTTP endpoints from the same host.
See [Concepts §10.7](03-concepts.en.md#107-role-split--start-small-stay-scalable) for scaling roles in separate processes.
The session, Spots, Actor, and factory in this registration are application types. `ConversationSpot` is the conversation Spot and `DeviceActor` is the device Actor.

```csharp
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddZLinkFramework(options =>
{
    options.AddLocationStore(new ZLinkRedisLocationStore(redis =>
    {
        redis.ConnectionString = "127.0.0.1:6379";
        redis.KeyPrefix = "chat";
    }));

    var objects = options.AddRouteMesh("chat")
        .Listen("tcp://127.0.0.1:7201")
        .Objects().Server();
    objects.AddEntrySpot<ChatEntrySpot>();
    objects.AddSpotFactory<ConversationSpot>(
        "conversation", factory => factory.DisableRelocation());
    objects.AddActorFactory<DeviceActor, DeviceActorFactory>(
        "device", factory => factory.DisableRelocation());

    options.AddStreamNode("chat-stream")
        .Bind("tcp://127.0.0.1:7301")
        .EnableActorDispatch()
        .AddSession<ChatSession>();
});

var app = builder.Build();
app.MapGet("/ready", (IZLinkFrameworkRuntime runtime) =>
    runtime.Status.IsReady ? Results.Ok() : Results.StatusCode(503));
app.Run();
```

### Message submission from ASP.NET Core services and jobs

Inject `IZLinkSpotClient` and `IZLinkActorClient` into an HTTP service or a `BackgroundService` in the same host.
Once the Framework is ready, create a new call by target ID on the HTTP request or job's execution context and await `Async()`.

```csharp
public sealed class ChatNotifications(IZLinkSpotClient spots, IZLinkActorClient actors)
{
    public ValueTask SendToConversationAsync<TMessage>(string spotId, TMessage message) =>
        spots.SendToSpot(spotId, message).InMesh("chat").Async();

    public ValueTask SendToDeviceAsync<TMessage>(string actorId, TMessage message) =>
        actors.SendToActor(actorId, message).Async();
}
```

When requests or jobs share the client, create a call builder for each submission.
Change mutable Spot or Actor state only in the turn that owns it.
Awaiting a send's `Async()` confirms admission. Use a request and reply when the caller needs a processing result.

### Chat message persistence and acknowledgment {#durable-chat-messages}

Send the acknowledgment (ack) that confirms a chat message was saved after its transaction commits.
Use the same message ID on retry. Enforce uniqueness in the application database and return the stored result for an already committed ID.

- **Commit within the turn.** The conversation Spot waits for the transaction that writes one message to commit, then replies.
  Waiting for a database response inside a Spot turn stops the Spot meanwhile ([Concepts](03-concepts.en.md) §10.1).
  For a SpotWide User Spot or Instance Spot, release the gate with `Yield` while waiting, re-check state after resuming, and then reply.
  Other messages for the same Spot can run during the yield.
- **Write outside the turn (write-behind).** The Spot passes an immutable copy of the data to an application writer and ends its turn.
  If the application replies on receipt, the reply indicates that the write is pending.
  The writer commits in conversation order. After commit it sends a separate notification confirming persistence.
  A pending in-memory write can be lost when the process exits, so let the client resubmit the same ID if it receives no completion notification.

Keep database waits out of active gameplay as described in §10.1 of [Concepts](03-concepts.en.md). Follow the rule against blocking in [§10.9](03-concepts.en.md#109-handlers-and-execution-order).

### Short-lived clients and multiple devices

If an agent CLI needs job state to outlast the connection, call `GetOrCreate(...).Async()` with a stable ID for the authenticated agent or job.
After a successful create or lookup, pass the result’s `ActorRef` to `BindOrGetAsync` to bind the current session.
Joining a conversation Spot is scheduled only from that Actor's handler with `Context.JoinSpot(...).Defer()` ([Interface catalog](13-interface-catalog.en.md)). A session callback or an HTTP request cannot join a Spot directly, so after creating the Actor, send it a message that asks it to join.
On reconnect, repeat the procedure with the same ID.
When the job ends, have the application's lifecycle owner call `DestroyAsync` with the corresponding `ActorRef`.

When a user connects from multiple devices at once, assign an Actor to each user and device ID pair and bind that device's session.
An Actor can bind to one session at a time, so committing a new binding invalidates the Actor's previous binding.
Store shared chat history by conversation ID.

### Chat history after reconnect {#chat-history-after-reconnect}

After reconnecting, the client asks the application for records after the last contiguous sequence number `seq` it applied for each conversation.
The application stores the sequence number in the same transaction as the message. It checks read permissions for the requested conversation after authentication and binding.
The client starts receiving live notifications first and buffers those arriving during history retrieval.
At the start of the query, the server selects the last sequence number in the contiguous committed range and returns records in order above the requested `seq` through that number.
The client merges records and notifications by conversation ID and sequence number, removes duplicates, queries for missing sequence numbers, and saves the last contiguous position it applied.
The application implements the history query. The [SupportChat sample](52-supportchat.en.md) demonstrates live relay.

## Table Of Contents

| Order | Document | Content |
|----|------|------|
| 1 | [Overview](01-overview.en.md) | A quick map of the core surface, layers, and topology |
| 2 | [Interactive Tour](02-tour.en.md) | Step through how each feature behaves, using a single MORPG |
| 3 | [Quickstart](../../quickstart.en.md) | Install, a minimal project where two processes call each other, first-run checks |
| 4 | [Core Concepts](03-concepts.en.md) | What a channel, a Spot, an Actor and a session each are |
| 5 | [Channel Messaging](20-channel-messaging.en.md) | The path that calls by name — registering and calling |
| 6 | [Spot](21-spot.en.md) | Creating and calling a shared place by id |
| 7 | [Actor](22-actor.en.md) | Creating and calling one entity by id |
| 8 | [STREAM](23-stream.en.md) | A client outside the mesh attaching over one connection |
| 9 | [Session and Actor](24-actor-session.en.md) | Binding one connection to one Actor |
| 10 | [Location](25-location.en.md) | Looking up the node something is on by id |
| 11 | [Monitoring](26-monitoring.en.md) | A placeholder in the feature guide — no body yet |
| 12 | [The Execution Model](32-execution-model.en.md) | Two queues, the serialization scope, the turn |
| 13 | [Backpressure](33-backpressure.en.md) | When arrival outruns processing, and the options that affect it |
| 14 | [Activation and Lifetime](34-activation-lifetime.en.md) | Creation time per kind, lifecycle callbacks, injection lifetime |
| 15 | [Actor Membership](35-actor-membership.en.md) | Moving between Spots, reservations and limits |
| 16 | [Timers and Workers](36-timer-worker.en.md) | Periodic execution, running outside the line, giving the turn back |
| 17 | [Relocation](37-relocation.en.md) | What survives a move, the adapter, the unit |
| 18 | [How Channels Work](30-channel-patterns.en.md) | Pattern differences, target selection, pub/sub, connection and discovery |
| 19 | [Handlers and Message Processing](31-handler-dispatch.en.md) | Registration variants, filters, codecs, handler kinds |
| 20 | [How STREAM Works](38-stream-boundary.en.md) | Startup checks, error ownership, reply tokens, execution mode |
| 21 | [How Session Binding Works](39-session-binding.en.md) | How many bindings, route refresh, disconnect, failures |
| 22 | [Operations and Lifecycle](12-operations.en.md) | Runtime metrics, relocate, drain, readiness wiring |
| 23 | [Login Bursts and Admission Limits](40-login-admission.en.md) | Choose authentication concurrency and wait caps from backend throughput |
| 24 | [Options](16-options.en.md) | The option list, the defaults and when to change them |
| 25 | [Picking a Sample](14-samples.en.md) | Choosing which sample to read first and how to run it |
| 26 | [Reading Along: Bingo](50-bingo.en.md) | Authentication, matching, rooms, timers, multicast and cleanup in code order |
| 27 | [Reading Along: TicTacToe](51-tictactoe.en.md) | Manual connection and registration, an Actor join onto another node |
| 28 | [Reading Along: SupportChat](52-supportchat.en.md) | Several Actors on one session, metadata relay, the idle timer |
| 29 | [Reading Along: DeliveryDispatch](53-deliverydispatch.en.md) | One-way sends, deadline records and reassignment, customer pushes |
| 30 | [Reading Along: ShoppingMall](54-shoppingmall.en.md) | The owner Instance Spot, replay, next step and expected version |
| 31 | [Reading Along: GameQuest](55-gamequest.en.md) | A per-player owner, best-effort pushes and reconciliation |
| 32 | [Reading Along: ZoneWorld](56-zoneworld.en.md) | Capacity placement, boundary joins and relocation, fanout and observation |
| 33 | [E2E Testing](15-e2e-testing.en.md) | Verifying the whole system with the client library |
| 34 | [Key Type Index](13-interface-catalog.en.md) | The contract interfaces indexed by their verification code |
| 35 | [Monitoring](26-monitoring.en.md) | Awaiting rewrite — status snapshots and diagnostics |

The file number identifies the same chapter regardless of language. This table owns the
reading order.

Chapters 01, 11, 13, and 16 are written separately for `.NET` because the install steps
and surface names differ per language.

## How To Read The Diagrams

Every diagram in this guide uses the same visual language — the color is the
concept.

<iframe class="zlink-diagram" src="/common/diagrams/guide-element-kinds-en.html"
        title="The five kinds that appear in the diagrams" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/guide-element-kinds-en.html" target="_blank">↗ Open larger</a></p>

Several chapters draw the same topology; what changes from chapter to chapter is
where it is magnified.

## Related Documents

- `.NET` documentation entry point: [ZLink Framework for .NET](../../README.en.md)
- Public contract: [.NET public contract](../../../common/spec/server/languages/dotnet/README.en.md)
- Language-neutral meaning: [Common spec](../../../common/README.en.md)
- Client library: [HTTP client](../http-client/README.en.md) · [Stream connector](../stream-connector/INDEX.en.md)
