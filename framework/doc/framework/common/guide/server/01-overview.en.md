# 1. Overview

!!! info "What you get from this chapter"

    You can distinguish the problems ZLink Framework solves from its main messaging surfaces.
    The code in this chapter comes from the [language-specific example repositories](https://github.com/zlink-systems/zlink-<language>-examples).

=== "C#/.NET"

    > This document is the entry point of the `.NET` guide. The guide explains the concepts and usage of
    > ZLink Framework directly so an `ASP.NET Core` developer can **read it and start writing
    > code right away.** The concepts alone are in
    > [Core concepts](03-concepts.en.md).

=== "C++"

    > This document is the entry point of the C++ guide. The guide explains the concepts and usage of
    > ZLink Framework directly so a C++ developer can **read it and start writing code right
    > away.** The concepts alone are in
    > [Core concepts](03-concepts.en.md).

=== "Java"

    > This document is the entry point of the Java guide. The guide explains the concepts and usage of
    > ZLink Framework directly so a Java developer can **read it and start writing code right
    > away.** The concepts alone are in
    > [Core concepts](03-concepts.en.md).

=== "Kotlin"

    > This document is the entry point of the Kotlin guide. The guide explains the concepts and usage of
    > ZLink Framework directly so a Kotlin developer can **read it and start writing code
    > right away.** The concepts alone are in
    > [Core concepts](03-concepts.en.md).

=== "Node/TypeScript"

    > This document is the entry point of the Node.js guide. The guide explains the concepts and usage of
    > ZLink Framework directly so a TypeScript developer can **read it and start writing code
    > right away.** The concepts alone are in
    > [Core concepts](03-concepts.en.md).

## 1. One-Line Definition

=== "C#/.NET"

    `ZLink Framework` is a **real-time messaging framework that integrates with the major
    framework you already use.** The way Spring MVC sits on Spring as its web layer, ZLink
    Framework sits on `ASP.NET Core` as a **real-time messaging layer.** It's not a switch to
    a separate runtime or a dedicated server — it drops directly into the DI, hosted service,
    configuration, and logging model you're already using.

=== "C++"

    `ZLink Framework` is a **real-time messaging framework.** In other languages it sits as a
    layer on `ASP.NET Core` or Spring Boot, but **C++ has no such standard application
    framework.** So the C++ framework also provides DI, configuration, and HTTP hosting, and
    composes the process itself. Instead of dropping into a model you already have, it gives
    you that model too.

=== "Java"

    `ZLink Framework` is a **real-time messaging framework that integrates with the major
    framework you already use.** The way Spring MVC sits on Spring as its web layer, ZLink
    Framework sits on `Spring Boot` as a **real-time messaging layer.** It's not a switch to
    a separate runtime or a dedicated server — it drops directly into the DI, hosted service,
    configuration, and logging model you're already using.

=== "Kotlin"

    `ZLink Framework` is a **real-time messaging framework that integrates with the major
    framework you already use.** The way Spring MVC sits on Spring as its web layer, ZLink
    Framework sits on `Spring Boot` as a **real-time messaging layer.** It's not a switch to
    a separate runtime or a dedicated server — it drops directly into the DI, hosted service,
    configuration, and logging model you're already using.

=== "Node/TypeScript"

    `ZLink Framework` is a **real-time messaging framework that integrates with the major
    framework you already use.** The way Spring MVC sits on Spring as its web layer, ZLink
    Framework sits on `NestJS` as a **real-time messaging layer.** It's not a switch to a
    separate runtime or a dedicated server — it drops directly into the DI, hosted service,
    configuration, and logging model you're already using.

This layer provides inter-server calls, pub/sub, and real-time state units. Inter-server
calls and pub/sub find their target purely by a logical `channel name`, with **no separate
gateway or dedicated load balancer.** The real-time state units are `SPOT` (room · stage ·
zone), an actor (a stateful object representing one connection/user), and `STREAM` (an
external client connection) — if these terms are unfamiliar, see the concept walkthrough in
[03-concepts](03-concepts.en.md) first. A developer writes a **handler, client, and filter**
with the same feel as using HTTP/gRPC, and the framework handles connection, location lookup,
routing, reconnect, and correlation.

> **ZLink is a framework used under the same contract across several languages.** The same
> layer sits identically on Spring (Java/Kotlin) and NestJS (Node) too, and because the call
> contract is a language-neutral wire protocol (ZMP) + codec + logical channel/packet,
> services implemented in different languages call each other over the same channel (e.g., a
> room server in C++, an API server in .NET/Java). This guide is `.NET`-based and treats the
> `.NET` implementation as the reference implementation.

## 2. Situations Where You Need It

### 2.1 Building a Real-Time Game Server

**What makes it hard.** Game servers have no standardized framework like the web's
`ASP.NET Core`/Spring. This isn't an accident — there's a reason.

- **The network topology each genre needs is different.** Any web service is shaped the same
  way — "client request → server response" — which is why a framework could standardize
  around it. Games aren't. A board game needs room-based matching and turn progression, an
  MORPG needs a split between room/stage servers and matching/lobby, an MMORPG needs a
  zone/field server mesh and large-scale broadcast, an FPS needs a low-latency tick loop for
  a small session. **Genre decides the topology, so there's no one fixed shape**, and every
  team re-builds its own topology on top of raw sockets.
- **State stays in memory.** The web can put state in a DB and scale out statelessly, but a
  game keeps room/participant state **in-memory** for fast processing and runs its logic
  across multiple threads. That's the moment locks, contention, deadlocks, and the
  synchronization question "which thread is touching this room" seep into business logic.
- **The connection itself is something to manage.** Users keep long-lived connections. You
  handle socket framing and session lifetime directly, have to reconnect a user to whichever
  server and room they were in, and have to keep connected users and in-progress game state
  alive during a deployment or scale-down.

So up to now there were two choices — build all of this yourself, or **move to a separate
runtime**, a game server engine, and relearn how you write logic, configure, deploy, and
operate, on the engine's terms.

**How it's actually been built.** Using the names common in the industry, these approaches
fall into roughly four patterns. Boxes like login/auth, gateway, and DB cache show up
repeatedly no matter which pattern you pick — but since there's no common framework backing
them, a team picks its genre's pattern and rebuilds that structure from the socket up.

<iframe class="zlink-diagram" src="/common/diagrams/01-arch-existing-en.html" title="Game backend patterns — existing approach" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-arch-existing-en.html" target="_blank">↗ View larger</a></p>

- **① Zone-sharding.** The world is split into geographic regions, one server (node) owns
  each region, and when a character crosses a boundary the simulation hands off to the
  adjacent region's server. This is the representative scaling approach for an MMORPG
  handling a large open world. Sharding (replicating the whole world and splitting players
  across copies) and instancing (spinning up several independent copies of the same region)
  are also common world-distribution approaches used together to handle a large number of
  concurrent players.
- **② Lobby + room.** Users are received in the lobby/matching stage and assigned to a room,
  which owns participant state until that match ends. A room is usually a logical unit, with
  several running together inside one process. Common in casual, mobile MO, and board games.
- **③ Session-based dedicated fleet.** Once matching tickets accumulate, the fleet assigns
  one dedicated server process for that match, and the client connects directly to that
  server. The process is returned once the match ends. Unlike ②, **one match = one process**
  is the base unit. The standard configuration for session-based games like competitive FPS
  and battle royale.
- **④ Stateful actor.** Entity state, like a player or guild, is kept as an actor in server
  memory, and the DB only serves as periodic storage. It reduces read-heavy load and removes
  the need for a separate caching layer, so it's commonly used for meta/social backends. The
  representative frameworks are Orleans and Akka. **One conceptual difference** — Akka's
  actor isn't one user, it's a general-purpose concurrency unit used anywhere, and ZLink
  splits this into Spot (an execution-isolation unit) and Actor (a domain entity). What's
  closer to Orleans's virtual actor/grain isn't ZLink's Actor — it's the **Instance Spot**
  this approach uses.

**What ZLink provides.** A feature answers each difficulty, one by one.

| Difficulty | ZLink feature | Details |
| --- | --- | --- |
| Building a genre's topology from raw sockets | **Declare topology by combining channels** — 1:N request/response, fan-out, a node-addressed route mesh, a room-scoped spot mesh, all composed in a few lines of registration; the location store keeps connections up automatically | [§3 Architecture](#33-layering-and-registration-points) · [05](20-channel-messaging.en.md)·[06](21-spot.en.md)·[10](25-location.en.md) |
| Locks/contention on in-memory state | **SPOT serial execution** — every message for one room enters its Spot queue and runs in order. Locks disappear from business logic | The code below · [06](21-spot.en.md) |
| Implementing socket framing/session lifetime directly | **STREAM** — the framework owns connection lifetime, framing, and packet codec (TCP/TLS/WS/WSS) | [09](23-stream.en.md) |
| Tracking a reconnected user's location | **Actor binding** — a new connection after reconnect picks up the same actor | [08](24-actor-session.en.md) |
| Users dropped during deployment | **Graceful drain** — blocks new admission, hands off actors, finishes in-progress work, then shuts down. 0 lines of app code | [12](12-operations.en.md) |

And the **four patterns above all become combinations on the same declarative model.**
There's no need to rebuild from the socket for each one.

A session node manages client sessions. A play node hosts Spots for roles such as zones,
dungeon instances, tables, and matches. An api node receives and handles requests like an
ordinary HTTP server. Examples include matchmaking and reading or writing Actor data in a database.
When a play node calls the api node over a ZLink [ClientServer Channel](../../../common/spec/server/02-channel-transport/03-client-server-channel.en.md), the play node acts as the Client and the api node as the Server.

An example real-time game server deployment is `client → L4 → session node ×N → play node ×N → api node ×N`.

- **① Zone partitioning.** Play nodes host zone Spots. When an Actor crosses a zone boundary,
  it relocates over RouteMesh. [ZoneWorld](56-zoneworld.en.md) demonstrates this flow.
- **② Lobby + room.** An Entry Spot on a play node handles entry. `GetOrCreate` obtains or
  creates a room Spot, and api nodes receive matchmaking requests. See [Bingo](50-bingo.en.md).
- **③ Matchmaker + dedicated.** The api node handles matchmaking requests, and the session
  node relays game messages to the prepared room Spot. In [TicTacToe](51-tictactoe.en.md),
  the same process acts as both the session node and the play node.
- **④ Actor service.** The api node requests by entity ID, activating an Instance Spot on a
  play node to process that state in order. See the [guild service example](#22-concurrent-access-to-one-entity).

The four patterns use the same deployment roles. In an HTTP Actor service,
clients can send requests directly to the api node.

<iframe class="zlink-diagram" src="/common/diagrams/01-arch-zlink-en.html" title="Game backend patterns — ZLink approach" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-arch-zlink-en.html" target="_blank">↗ View larger</a></p>

Green boxes identify play nodes that host Spots. This is where the diagram differs from
the "existing approaches" diagram above — each approach used to need its own infrastructure
(a dedicated fleet orchestrator, sticky routing, an actor cluster), but in ZLink, all four
are implemented with the same RouteMesh/Spot/Instance Spot combination. Switching approaches
means no new runtime to learn.

> A Twitch-scale FPS's **ultra-low-latency snapshot netcode** uses unreliable transport that
> tolerates loss. STREAM provides TCP, TLS, and WebSocket transports. Even for that kind of game, though,
> matching/lobby/meta/social are handled just fine today by these four approaches.

**How is this different from a game server engine or service?** Alternatives to building
everything yourself include engines and managed services. Comparing what each provides by
area makes ZLink's place clear.

| Area provided | Representative product | Form provided |
| --- | --- | --- |
| Connection/transport optimization — socket/session management, encryption/compression, TCP/UDP in parallel, splitting network I/O from logic threads | [ProudNet](https://docs.proudnet.com/proudnet.eng) | Dedicated server module + client SDK |
| Room/lobby/matching — creating/finding a room, lobby, match invites | [Photon](https://www.photonengine.com/)·[SmartFoxServer](https://docs2x.smartfoxserver.com/Overview/zones-room-architecture) | A room model on its own runtime |
| Hosting/fleet — dedicated server allocation, autoscaling, a matchmaking rules engine (FlexMatch) | [AWS GameLift](https://aws.amazon.com/gamelift/servers/)·Agones | A cloud-managed service |
| Social/meta features — friends, leaderboards, groups, chat | [Nakama](https://heroiclabs.com/nakama-gamelift/) | A backend server product |

ZLink provides **connections/sessions (STREAM), rooms/state units (SPOT), inter-server
messaging (channel), participant state (actor), and zero-downtime termination (host relocation)** among
these — but not as a dedicated runtime or managed service, as a **library layer on the major
framework you already use.**

- **Hosting/fleet isn't ZLink's job.** Whether K8s or GameLift, a ZLink server just runs on
  top of it — it doesn't compete with a hosting service, it composes with one.
- **Matchmaking rules and social features are app logic, not product features.** You write
  them directly with a channel handler and spot. There's less pre-built for you, but the
  ownership and freedom over the logic stay with the app.

Instead of rebuilding for each language, ZLink puts the hard runtime in a single **native
Core (C API)** and wraps it in per-language layers. Per-language **`bindings`** connect that
C API to each language's socket API, and on top a per-language **ZLink Framework** provides
surfaces like RouteMesh · SPOT · actor · STREAM. The reason for this thin 3-layer split is
**multi-language support** — implement the Core once and swap only the language surface, and
C++, .NET, the JVM, and Node share the same core. `bindings` and the Core are the framework's
internal implementation, not exposed on the public API, and application code doesn't change
even if they're replaced later — this backend boundary is explained separately by
[internals/backend-dependency-policy](../../../node/internals/backend-dependency-policy.en.md).

<iframe class="zlink-diagram" src="/common/diagrams/overview-stack-en.html" title="ZLink internal layers — a thin 3-layer stack for multi-language" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/overview-stack-en.html" target="_blank">↗ View larger</a></p>

**As code.** The blocks below are the tutorial's real room-spot code, unedited — the mesh
name and the room type name are the tutorial's own `"game"`/`"game-room"`, not this
section's "Bingo room."

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:mesh-register"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:object-server"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:spot-register"
    ```

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Spots/GameRoomHandlers.cs:spot-handlers"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:mesh-register"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:object-server"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:spot-register"
    ```

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/spots/game_room.hpp:spot-handlers"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:mesh-register"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:object-server"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:spot-register"
    ```

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/spots/GameRoom.java:spot-handlers"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:mesh-register"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:object-server"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:spot-register"
    ```

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/spots/GameRoom.kt:spot-handlers"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/main.ts:mesh-register"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:object-server"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:spot-register"
    ```

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/Spots/game-room.ts:spot-handlers"
    ```

Several players send chat messages and query state in this room at the same time, yet
there's no `lock`, no `Interlocked`, no Redis distributed lock. That's because the framework
puts every message for one room (requests, subscription events, timer ticks, actor
packets) into **the Spot queue and runs them in order** — timer ticks and actor
packets enter that same Spot queue too, but this tutorial code only handles chat messages and
state queries. Here, "serial" isn't codec serialization — it's **serialization of
execution order** ([06 §3](21-spot.en.md)).

Runnable reference samples: [TicTacToe](../../../common/sample/tictactoe/README.en.md) ·
[Bingo](../../../common/sample/bingo/README.en.md) · [GameQuest](../../../common/sample/event/gamequest.en.md)

### 2.2 Concurrent Access to One Entity

Instance Spot serialization applies to nodes sharing location records in one Location Store.
It does not guarantee automatic recreation after owner failure. Other DB write paths and financial
state also need protection in the store. [Single activation scope and durable state protection](34-activation-lifetime.en.md#11-instance-spot-single-activation-scope)
explain failure results and the limits of the public generation value.

**Why it's hard.** There are cases, like a guild, where **several different users need to
modify the same entity at the same time.** Just like two users applying to join at the same
time can exceed the roster cap, or two donations landing at once can lose one of them,
several stateless API servers touching the same row at the same time creates a race
condition.

- **Concurrent modifications collide.** If several API instances read-modify-write the same
  guild row at the same time, a lost update happens.
- **You have to assemble your own serialization mechanism.** A Redis distributed lock or DB
  row lock has to build a per-guild critical section.
- **The lock itself is a new failure mode.** Lock acquisition failure, timeout, deadlock, and
  a stale write after lock expiry all land on the app to handle.

**What ZLink provides.** Instead of assembling a lock, it turns that entity into a serial
execution unit.

| What you used to assemble | ZLink feature | Details |
| --- | --- | --- |
| A Redis distributed lock per guild id | **Instance Spot** — one spot, cold-activated by guild id, processes every request for that guild serially | [06](21-spot.en.md) |
| Lock acquire/release/timeout handling | **Serial execution** — the lock concept disappears entirely; everything is always processed in spot queue order | [06 §3](21-spot.en.md) |
| Inter-server calls/LB to find the guild spot | **channel name + location store** | [05](20-channel-messaging.en.md)·[10](25-location.en.md) |
| Pre-provisioning a new guild | Cold-activated on the spot when the first request arrives — no separate preparation needed | |

**The existing approach** — lock acquire/release makes a round trip on every request.

<iframe class="zlink-diagram" src="/common/diagrams/01-guild-existing-en.html" title="Guild state change — existing approach" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-guild-existing-en.html" target="_blank">↗ View larger</a></p>

**The ZLink approach** — the lock disappears, and the guild id itself becomes the spot
address the request will arrive at.

<iframe class="zlink-diagram" src="/common/diagrams/01-guild-zlink-en.html" title="Guild state change — ZLink approach" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-guild-zlink-en.html" target="_blank">↗ View larger</a></p>

A request for the same guild always passes through the same GuildSpot's queue, so the second
request is only processed once the first finishes — it's not that another request is blocked
for as long as the lock is held; two requests simply can never touch the same state at the
same time in the first place.

**As code.** Where lock acquire/release used to sit, one Instance Spot call remains. Below
is the tutorial's match-queue call — a queue id stands where the guild id would, and the
call has the same shape. No lock beforehand, no creation beforehand ([06](21-spot.en.md)).

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Client/Program.cs:instance-spot-call"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Client/main.cpp:instance-spot-call"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Client/src/main/java/systems/zlink/tutorial/client/ClientApplication.java:instance-spot-call"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Client/src/main/kotlin/systems/zlink/tutorial/client/MatchQueueEndpoints.kt:instance-spot-call"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Client/main.ts:instance-spot-call"
    ```

The guild scenario itself has no runnable reference sample yet — the same API surface in
real use can be seen in GameQuest's `PlayerQuestSpot` registration/call approach.

### 2.3 Adding Real-Time Features to an Existing Web Service

**Why complexity goes up.** Consider a **food-delivery order app**: placing and viewing an
order are ordinary HTTP requests and responses, but status updates such as "preparing → out
for delivery → arriving soon" need to be pushed in real time without requiring the user to
refresh the app. The standard shape of a large web service — Spring/`ASP.NET Core` + Redis
(cache) + Kafka (events) + LB/K8s — is optimized for **stateless request/response.** The
moment you add a real-time feature like this, those assumptions stop fitting one by one, and
complexity rises.

- **The connection becomes state.** An HTTP request can land on any instance, but a
  WebSocket connection is pinned to one specific instance. That's how you end up with a
  sticky LB that pins connections, and the app starts managing "which instance is this user
  connected to right now" in Redis.
- **Real-time delivery between servers has to take a detour.** Since connections are
  scattered across instances, server-to-server delivery routes through a broker (Redis
  pub/sub, or even Kafka when you don't actually need replay) — one more piece of
  infrastructure to operate.
- **Order-sensitive units appear.** For an order or a conversation, the order events are
  processed in is correctness itself. Since several instances could touch the same order at
  the same time, you serialize with a distributed lock.

One feature bolted on, and you've grown a whole assembly kit — a WebSocket server, sticky
LB, broker detour, distributed lock — plus the operational burden of running it.

**What ZLink provides.** A feature answers each piece of the kit.

| What you used to assemble | ZLink feature | Details |
| --- | --- | --- |
| A WebSocket server + sticky LB | **STREAM** — the app server receives client connections directly | [09](23-stream.en.md) |
| A distributed lock for ordering | **SPOT owner routing** — the same order/conversation always executes serially in its own one Spot | [06](21-spot.en.md) |
| Real-time delivery through a broker | **channel/fanout** — inter-server delivery and fan-out go through transport directly | [05](20-channel-messaging.en.md) |
| Managing "who's connected where" | **Actor binding + location store** — the framework owns reconnect portability and location lookup | [08](24-actor-session.en.md)·[10](25-location.en.md) |

Drawing the same food-delivery order app — HTTP order processing + real-time delivery-status
pushes — both ways shows the difference right in the picture.

**The existing approach** — the components for the real-time feature (orange) add up to as
much as the main body.

<iframe class="zlink-diagram" src="/common/diagrams/01-delivery-existing-en.html" title="Existing approach — food-delivery order app" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-delivery-existing-en.html" target="_blank">↗ View larger</a></p>

**The ZLink approach** — every orange piece disappears, leaving one location store that
provides node/actor/spot location information.

<iframe class="zlink-diagram" src="/common/diagrams/01-delivery-zlink-en.html" title="ZLink approach — food-delivery order app" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-delivery-zlink-en.html" target="_blank">↗ View larger</a></p>

The api node receives orders and read requests over HTTP. The play node hosts the Instance
Spot that processes order state in sequence. The session node manages WebSocket connections
and delivers status updates to clients. The Location Store resolves server addresses.

**As code.** Where the distributed lock used to sit, one Instance Spot call remains — the
blocks below are the tutorial's real code ([06](21-spot.en.md)).

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Client/Program.cs:instance-spot-call"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Client/main.cpp:instance-spot-call"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Client/src/main/java/systems/zlink/tutorial/client/ClientApplication.java:instance-spot-call"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Client/src/main/kotlin/systems/zlink/tutorial/client/MatchQueueEndpoints.kt:instance-spot-call"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Client/main.ts:instance-spot-call"
    ```

Where sticky routing used to sit, an actor's bound-session push remains — this too is the
tutorial's real code.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Actors/PlayerHandlers.cs:actor-push"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/spots/lobby_spot.hpp:actor-push"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/actors/ChangeNicknameHandler.java:actor-push"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/actors/PlayerHandlers.kt:actor-push"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/Actors/player.ts:actor-push"
    ```

Runnable reference samples: [SupportChat](../../../common/sample/supportchat/README.en.md) ·
[DeliveryDispatch](../../../common/sample/deliverydispatch/README.en.md)

### 2.4 Simplifying Event-Driven Business Processing

An Instance Spot runs callbacks for the same id serially. The application prevents duplicate business
effects with request ids and store transactions. [Single activation scope and durable state protection](34-activation-lifetime.en.md#11-instance-spot-single-activation-scope)
explain waiting and failure during creation races, Store outages, and relocation.

Where ZLink applies isn't limited to real-time features. Business processes like order
handling, settlement, and inventory — where **the same entity's events must be processed in
order, without duplication** — run into the same complexity problem even with zero real-time
push on screen.

**Why it gets complicated.** The standard answer for this kind of work is a log-based
pipeline like Kafka (an event-sourcing setup is usually built on top of this too). But what
the log actually solves is "gather the same key in one place, in order," and a whole train
of pieces follows just to get that one thing.

- **Order is tied to a partition.** To process the same order's events in order, you have to
  gather them by key partition, consumer count is tied to partition count, and consumer
  group rebalance and offset management follow as operational items.
- **Consumers are stateless, so state means a DB round trip every time.** Processing one
  event means reading, modifying, and writing current state in the DB every time. Adding a
  cache to cut repeated reads brings an invalidation problem along with it.
- **At-least-once delivery pushes idempotency onto the app.** Redelivery, rebalance, and
  reprocessing can bring the same event twice, so without a version check or a dedupe
  policy, it gets applied twice.
- You build a separate read model to query the processing result, and once the pipeline
  falls behind, lag monitoring and a resync job stay as leftover work.

Keeping state next to the consumer with a stateful stream processor (Kafka Streams/Flink)
cuts the DB round trips, but partition design, state-store recovery, and rebalance remain
your operational responsibility — the detailed comparison is covered by
[GameQuest common scenario §3](../../../common/sample/event/gamequest.en.md).

Drawing the same business process — an order workflow — both ways shows the difference in
pieces right in the picture.

**The existing approach** — the pipeline pieces for ordered processing (orange) add up to as
much as the main body.

<iframe class="zlink-diagram" src="/common/diagrams/01-order-existing-en.html" title="Order processing — existing approach" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-order-existing-en.html" target="_blank">↗ View larger</a></p>

**The ZLink approach** — this doesn't replace Kafka. **On the order-processing path**, the
pipeline pieces (orange) disappear, and Kafka stays in its natural role (gray) — propagating
confirmed facts to independent systems and preserving events that need replay, as a durable
log.

<iframe class="zlink-diagram" src="/common/diagrams/01-order-zlink-en.html" title="Order processing — ZLink approach" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-order-zlink-en.html" target="_blank">↗ View larger</a></p>

The key thing across the two pictures is that Kafka's color changes. Kafka (orange), which
used to own ordering **inside** the processing path, moves **outside** the processing path
and only handles propagation/preservation (gray). And with that, the pieces assembled just
for ordering — the order-processing consumer group (offset/rebalance/dedupe), the cache, the
read model for queries, the resync job — disappear. Since the same `OrderId` is always
processed serially by the same owner, there's no longer a need to assemble the ordering and
duplicate-prevention a pipeline used to provide.

**The inter-server-call LB disappears too.** Order processing calls other services like
inventory and payment synchronously, and the existing approach has to find and distribute to
the peer on every one of those paths via a K8s Service or service discovery (you can't
hardcode the address in code). In ZLink, you call by **channel name**, like `"inventory"`,
**and the location store tells you the currently available peer**, so there's no separate LB
layer needed for inter-server calls — that's why the orange "LB for inter-server calls" is
gone in the after picture.

**What stays, stays.** Client HTTP ingress is still stateless, so an L7 LB/Ingress
distributes to API servers as usual (gray), and order state is still stored in the DB.
Unlike gRPC, this HTTP ingress path also doesn't **additionally** require an L7 distribution
device.

**What ZLink provides.** Solving "gather the same key in one place, in order" with **owner
routing** instead of a log means most of the pieces above simply never need to be assembled.

| What you used to assemble | ZLink feature | Details |
| --- | --- | --- |
| Key partition + consumer group | **SPOT owner routing** — the same `OrderId` always executes serially on the same Spot. Whichever API instance receives it, it's routed to the same owner | [06](21-spot.en.md) |
| DB load-modify-store per event | **The owner spot's hot state** — state lives in the owner's memory, and the app decides when to persist based on business rules | [06](21-spot.en.md) |
| Version check/distributed lock against redelivery | **Serial execution** — no concurrent writer for the same unit, so there's no lock/version contention on the normal path | [06 §3](21-spot.en.md) |
| LB/service discovery for inter-server calls | **channel name + location store** — call by the name `"inventory"` and it sends directly to a currently available peer | [05](20-channel-messaging.en.md)·[10](25-location.en.md) |
| Operating offset/lag/resync jobs | With no consumption pipeline, that operational item doesn't exist at all | |

**This doesn't replace your existing stack.** Kafka stays exactly where it is, as a durable
event stream, and Redis stays as cache/persistence support. What ZLink cuts is the
**complexity of connection, routing, and state management** you used to assemble by hand in between.

**The boundary stays where it is.** Where a durable log is genuinely needed — event replay,
long-term retention, broad fan-out to independent systems — Kafka is the right fit and stays
exactly there. What ZLink cuts is the case where a
log pipeline was assembled **only** for entity-scoped ordered processing. If order and
consistency were the entire goal, owner routing achieves that goal directly, with no
pipeline.

**As code.** Where the partition consumer used to sit, an owner Spot handler comes instead
— a single Spot receives every request for the same id, serially. Below is the tutorial's
match-queue handler. A queue id stands where the order id would, and the handler touches the
Spot's state directly, with no partition, no offset and no distributed lock
([06](21-spot.en.md)).

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Spots/MatchQueue.cs:instance-spot-handler"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/spots/match_queue.hpp:instance-spot-handler"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/spots/JoinMatchQueueHandler.java:instance-spot-handler"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/spots/MatchQueue.kt:instance-spot-handler"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/Spots/match-queue.ts:instance-spot-handler"
    ```

Runnable reference sample: [ShoppingMall](../../../common/sample/event/shoppingmall.en.md) —
the reference sample for this exact situation, built with no real-time push at all, just an
HTTP API + order workflow. It verifies order state transitions, compensation flow, duplicate
prevention, and projection rebuild, all on top of owner routing.

The three situations differ only in entry point — the surface you use is the same. Products
exist that provide one feature each — gRPC for RPC, Orleans for actors, a game engine for
connections — but ZLink's niche is the **combination that bundles major-framework
integration + serial-execution state units + auto-connect topology into one.**

## 3. Surface and Structure

### 3.1 The Call Unit — MeshName and ChannelName

An inter-server call in ZLink Framework picks its target by **`MeshName` and
`ChannelName`.** In the application, you use it like "send a request over the `orders`
channel in the `services` mesh." Which node handles that channel is decided by the framework,
which checks the membership registered in the location store.

The framework handles what you'd otherwise have written by hand to build one server.

=== "C#/.NET"

    | What you used to build yourself | How the framework handles it |
    | --- | --- |
    | Opening an endpoint, managing peer connections | Declare a MeshNode and STREAM node, and the hosted service connects them |
    | Message serialization/deserialization | Codec registration and the handler contract exchange DTOs directly |
    | Request routing/dispatch | Registering a typed handler on a `ChannelName` delivers the message to the right handler |
    | Repeating common processing like logging/validation/authorization | An HTTP route uses middleware; a ZLink handler separates this into `IZLinkHandlerFilter` |
    | Protecting state under concurrent requests | SPOT's serial execution manages state with no lock |
    | Creating services, managing dependencies | ASP.NET Core DI creates the handler, client, and filter |
    | Managing server addresses, deciding connections | Tracks the currently active endpoint through the location store |
    | Configuration, logging, monitoring | Integrated with ASP.NET Core configuration/logging/hosted service |

=== "C++"

    | What you used to build yourself | How the framework handles it |
    | --- | --- |
    | Opening an endpoint, managing peer connections | Declare a MeshNode and STREAM node, and the hosted service connects them |
    | Message serialization/deserialization | Codec registration and the handler contract exchange DTOs directly |
    | Request routing/dispatch | Registering a typed handler on a `ChannelName` delivers the message to the right handler |
    | Repeating common processing like logging/validation/authorization | An HTTP route uses middleware; a ZLink handler separates this into a handler filter |
    | Protecting state under concurrent requests | SPOT's serial execution manages state with no lock |
    | Creating services, managing dependencies | The framework's DI container creates the handler, client, and filter |
    | Managing server addresses, deciding connections | Tracks the currently active endpoint through the location store |
    | Configuration, logging, monitoring | The framework's built-in config/logging/hosted service |

=== "Java"

    | What you used to build yourself | How the framework handles it |
    | --- | --- |
    | Opening an endpoint, managing peer connections | Declare a MeshNode and STREAM node, and the hosted service connects them |
    | Message serialization/deserialization | Codec registration and the handler contract exchange DTOs directly |
    | Request routing/dispatch | Registering a typed handler on a `ChannelName` delivers the message to the right handler |
    | Repeating common processing like logging/validation/authorization | An HTTP route uses middleware; a ZLink handler separates this into `ZLinkHandlerFilter` |
    | Protecting state under concurrent requests | SPOT's serial execution manages state with no lock |
    | Creating services, managing dependencies | Spring DI creates the handler, client, and filter |
    | Managing server addresses, deciding connections | Tracks the currently active endpoint through the location store |
    | Configuration, logging, monitoring | Integrated with Spring configuration/logging/lifecycle |

=== "Kotlin"

    | What you used to build yourself | How the framework handles it |
    | --- | --- |
    | Opening an endpoint, managing peer connections | Declare a MeshNode and STREAM node, and the hosted service connects them |
    | Message serialization/deserialization | Codec registration and the handler contract exchange DTOs directly |
    | Request routing/dispatch | Registering a typed handler on a `ChannelName` delivers the message to the right handler |
    | Repeating common processing like logging/validation/authorization | An HTTP route uses middleware; a ZLink handler separates this into `ZLinkHandlerFilter` |
    | Protecting state under concurrent requests | SPOT's serial execution manages state with no lock |
    | Creating services, managing dependencies | Spring DI creates the handler, client, and filter |
    | Managing server addresses, deciding connections | Tracks the currently active endpoint through the location store |
    | Configuration, logging, monitoring | Integrated with Spring configuration/logging/lifecycle |

=== "Node/TypeScript"

    | What you used to build yourself | How the framework handles it |
    | --- | --- |
    | Opening an endpoint, managing peer connections | Declare a MeshNode and STREAM node, and the hosted service connects them |
    | Message serialization/deserialization | Codec registration and the handler contract exchange DTOs directly |
    | Request routing/dispatch | Registering a typed handler on a `ChannelName` delivers the message to the right handler |
    | Repeating common processing like logging/validation/authorization | An HTTP route uses middleware; a ZLink handler separates this into `ZLinkHandlerFilter` |
    | Protecting state under concurrent requests | SPOT's serial execution manages state with no lock |
    | Creating services, managing dependencies | NestJS DI creates the handler, client, and filter |
    | Managing server addresses, deciding connections | Tracks the currently active endpoint through the location store |
    | Configuration, logging, monitoring | Integrated with NestJS configuration/logging/lifecycle |

### 3.2 How It Feels Compared with the Existing Approach

The difference in the amount of code needed to wire up the same "inter-server
request/response."

**Directly with raw bindings (conceptual)** — not runnable code, but the list of work a
direct implementation would require. Supported languages use the same list, so it isn't
split into language tabs.

```text
Location-store lookup, connecting the endpoint, reconnect management,
correlation id matching, serialization, receive loop ... dozens of lines of connection/setup code
```

**ZLink Framework** — the blocks below are the tutorial's real "profile" channel code
(handler registration, server registration, client call). The only difference from a price
lookup is that the target is a player profile lookup instead.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Channel/GetPlayerProfileHandler.cs:channel-request-handler"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:mesh-register"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:channel-register"
    --8<-- "framework/languages/dotnet/tutorial/Client/Program.cs:channel-request-call"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/channel/get_player_profile_handler.hpp:channel-request-handler"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:mesh-register"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:channel-register"
    --8<-- "framework/languages/cpp/tutorial/Client/main.cpp:channel-request-call"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/channel/GetPlayerProfileHandler.java:channel-request-handler"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:mesh-register"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:channel-register"
    --8<-- "framework/languages/java/tutorial/java/Client/src/main/java/systems/zlink/tutorial/client/ClientApplication.java:channel-request-call"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/channel/GetPlayerProfileHandler.kt:channel-request-handler"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:mesh-register"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:channel-register"
    --8<-- "framework/languages/java/tutorial/kotlin/Client/src/main/kotlin/systems/zlink/tutorial/client/PlayerEndpoints.kt:channel-request-call"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/Channel/get-player-profile-handler.ts:channel-request-handler"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:mesh-register"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:channel-register"
    --8<-- "framework/languages/node/tutorial/Client/main.ts:channel-request-call"
    ```

The connection/setup code disappears, leaving a handler and a few lines of channel
registration.

### 3.3 Layering and Registration Points

<iframe class="zlink-diagram" src="/common/diagrams/01-layers-en.html" title="Layer structure — ZLink on the host, business logic on top" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-layers-en.html" target="_blank">↗ View larger</a></p>

Put the host framework you already use (ASP.NET Core · Spring Boot · NestJS · C++ host) at
the bottom and register the ZLink Framework into it with `AddZLinkFramework` — the opposite
of bringing in a new engine and moving to a separate ecosystem; all of this runs inside the
framework you already use. On top of that, the only code you write is the **business logic**
(Spot · Actor · handler), and the Framework exposes its own functionality through the
**DI · hosted service · handler · attribute** model.

The point where the application meets this stack is **one registration spot.** This is where
you declare the location store, MeshNode, fanout, and STREAM node. The blocks below splice
together the tutorial's real registration code as-is — the mesh, channel, and fanout names
are the tutorial's own `"game"`/`"profile"`/`"broadcast"`, not `"services"`/`"orders"`/
`"events"`.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:location-store"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:mesh-register"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:channel-register"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:fanout-subscribe"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:stream-register"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:location-store"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:mesh-register"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:channel-register"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:fanout-subscribe"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:stream-register"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:location-store"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:mesh-register"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:channel-register"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:fanout-subscribe"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:stream-register"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:location-store"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:mesh-register"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:channel-register"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:fanout-subscribe"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:stream-register"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/main.ts:location-store"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:mesh-register"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:channel-register"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:fanout-subscribe"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:stream-register"
    ```

Topologies you used to assemble separately with gRPC+LB, a broker, and a WebSocket server all
collapse down to **one declarative model.** Once the location store is registered,
connections auto-connect and auto-clean-up as servers scale up or down — nothing to edit in
a config file, no LB to reconfigure.
([05](20-channel-messaging.en.md)·[06](21-spot.en.md)·[09](23-stream.en.md)·[10](25-location.en.md))

What you declare, and where, comes down to three spots.

| Surface | Role | Chapter that covers it |
| --- | --- | --- |
| `builder.Services.AddZLinkFramework(...)` | Declare channel/SPOT/STREAM | [Chapter 5](20-channel-messaging.en.md)~[Chapter 9](23-stream.en.md) |
| `options.AddRouteMesh(...)` / `AddFanoutChannel(...)` | Declare RouteMesh/fanout | [Chapter 5](20-channel-messaging.en.md) |
| `IZLink*Runtime` status | Status observation and diagnostics | [Chapter 11](26-monitoring.en.md) |


The generated wire format does not appear in the application public API.
The Runtime references the generated modules in the zlink-wire repository, pinned by version tag.
[Section 5.2](#52-the-wire-repository-and-generated-modules) describes how the reference works.

## 4. The Four Integration Axes, Summarized

=== "C#/.NET"

    <iframe class="zlink-diagram" src="/common/diagrams/01-lang-dotnet-en.html" title="ZLink layers — .NET" style="width:100%;border:0"></iframe>
    <p><a href="/common/diagrams/01-lang-dotnet-en.html" target="_blank">↗ View larger</a></p>

    | Axis | What the user sees | Guide chapter |
    | --- | --- | --- |
    | channel messaging | `IZLinkRequestHandler`, `IZLinkSendHandler`, `IZLinkRouteClient`, `IZLinkHandlerFilter` | [05-channel-messaging](20-channel-messaging.en.md) |
    | fanout | `AddFanoutChannel`, `IZLinkFanoutHandler` | [05-channel-messaging](20-channel-messaging.en.md) |
    | SPOT | Typed spot factory, Spot context outbound, timer | [06-spot](21-spot.en.md) |
    | actor / session | Actor factory, Entry Spot, `IZLinkBoundSession`, session actor dispatch | [07-actor-spot](22-actor.en.md) · [08-actor-session](24-actor-session.en.md) |
    | STREAM | Framework session packet, Stream Connector | [09-stream](23-stream.en.md) |
    | Infrastructure | Location-based auto-connect/operational queries, runtime monitoring | [10-location](25-location.en.md), [11-monitoring](26-monitoring.en.md) |
    | Operations | Runtime metrics (one `AddMeter` line), graceful drain, readiness probe | [12-operations](12-operations.en.md) |

=== "C++"

    <iframe class="zlink-diagram" src="/common/diagrams/01-lang-cpp-en.html" title="ZLink layers — C++" style="width:100%;border:0"></iframe>
    <p><a href="/common/diagrams/01-lang-cpp-en.html" target="_blank">↗ View larger</a></p>

    | Axis | What the user sees | Guide chapter |
    | --- | --- | --- |
    | channel messaging | Request handler, send handler, `request_client_t`, handler filter | [05-channel-messaging](20-channel-messaging.en.md) |
    | fanout | `AddFanoutChannel`, fanout handler | [05-channel-messaging](20-channel-messaging.en.md) |
    | SPOT | Typed spot factory, Spot context outbound, timer | [06-spot](21-spot.en.md) |
    | actor / session | Actor factory, Entry Spot, `bound_session_t`, session actor dispatch | [07-actor-spot](22-actor.en.md) · [08-actor-session](24-actor-session.en.md) |
    | STREAM | Framework session packet, Stream Connector | [09-stream](23-stream.en.md) |
    | Infrastructure | Location-based auto-connect/operational queries, runtime monitoring | [10-location](25-location.en.md), [11-monitoring](26-monitoring.en.md) |
    | Operations | Runtime metrics (one registration line), graceful drain, readiness probe | [12-operations](12-operations.en.md) |

=== "Java"

    <iframe class="zlink-diagram" src="/common/diagrams/01-lang-java-en.html" title="ZLink layers — Java" style="width:100%;border:0"></iframe>
    <p><a href="/common/diagrams/01-lang-java-en.html" target="_blank">↗ View larger</a></p>

    | Axis | What the user sees | Guide chapter |
    | --- | --- | --- |
    | channel messaging | `ZLinkRequestHandler`, `ZLinkSendHandler`, `ZLinkRouteClient`, `ZLinkHandlerFilter` | [05-channel-messaging](20-channel-messaging.en.md) |
    | fanout | `AddFanoutChannel`, `ZLinkFanoutHandler` | [05-channel-messaging](20-channel-messaging.en.md) |
    | SPOT | Typed spot factory, Spot context outbound, timer | [06-spot](21-spot.en.md) |
    | actor / session | Actor factory, Entry Spot, `ZLinkBoundSession`, session actor dispatch | [07-actor-spot](22-actor.en.md) · [08-actor-session](24-actor-session.en.md) |
    | STREAM | Framework session packet, Stream Connector | [09-stream](23-stream.en.md) |
    | Infrastructure | Location-based auto-connect/operational queries, runtime monitoring | [10-location](25-location.en.md), [11-monitoring](26-monitoring.en.md) |
    | Operations | Runtime metrics (one registration line), graceful drain, readiness probe | [12-operations](12-operations.en.md) |

=== "Kotlin"

    <iframe class="zlink-diagram" src="/common/diagrams/01-lang-kotlin-en.html" title="ZLink layers — Kotlin" style="width:100%;border:0"></iframe>
    <p><a href="/common/diagrams/01-lang-kotlin-en.html" target="_blank">↗ View larger</a></p>

    | Axis | What the user sees | Guide chapter |
    | --- | --- | --- |
    | channel messaging | `ZLinkRequestHandler`, `ZLinkSendHandler`, `ZLinkRouteClient`, `ZLinkHandlerFilter` | [05-channel-messaging](20-channel-messaging.en.md) |
    | fanout | `AddFanoutChannel`, `ZLinkFanoutHandler` | [05-channel-messaging](20-channel-messaging.en.md) |
    | SPOT | Typed spot factory, Spot context outbound, timer | [06-spot](21-spot.en.md) |
    | actor / session | Actor factory, Entry Spot, `ZLinkBoundSession`, session actor dispatch | [07-actor-spot](22-actor.en.md) · [08-actor-session](24-actor-session.en.md) |
    | STREAM | Framework session packet, Stream Connector | [09-stream](23-stream.en.md) |
    | Infrastructure | Location-based auto-connect/operational queries, runtime monitoring | [10-location](25-location.en.md), [11-monitoring](26-monitoring.en.md) |
    | Operations | Runtime metrics (one registration line), graceful drain, readiness probe | [12-operations](12-operations.en.md) |

=== "Node/TypeScript"

    <iframe class="zlink-diagram" src="/common/diagrams/01-lang-node-en.html" title="ZLink layers — Node/TypeScript" style="width:100%;border:0"></iframe>
    <p><a href="/common/diagrams/01-lang-node-en.html" target="_blank">↗ View larger</a></p>

    | Axis | What the user sees | Guide chapter |
    | --- | --- | --- |
    | channel messaging | `ZLinkRequestHandler`, `ZLinkSendHandler`, `ZLinkRouteClient`, `ZLinkHandlerFilter` | [05-channel-messaging](20-channel-messaging.en.md) |
    | fanout | `AddFanoutChannel`, `ZLinkFanoutHandler` | [05-channel-messaging](20-channel-messaging.en.md) |
    | SPOT | Typed spot factory, Spot context outbound, timer | [06-spot](21-spot.en.md) |
    | actor / session | Actor factory, Entry Spot, `ZLinkBoundSession`, session actor dispatch | [07-actor-spot](22-actor.en.md) · [08-actor-session](24-actor-session.en.md) |
    | STREAM | Framework session packet, Stream Connector | [09-stream](23-stream.en.md) |
    | Infrastructure | Location-based auto-connect/operational queries, runtime monitoring | [10-location](25-location.en.md), [11-monitoring](26-monitoring.en.md) |
    | Operations | Runtime metrics (one registration line), graceful drain, readiness probe | [12-operations](12-operations.en.md) |

## 5. The Overall Topology

An example showing how each feature fits together. Each feature's own chapter zooms into
part of this map.

<iframe class="zlink-diagram" src="/common/diagrams/01-topology-en.html" title="Overall topology" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-topology-en.html" target="_blank">↗ View larger</a></p>

- An **api node** receives HTTP requests and calls a play node when needed. A channel client
  calls a node handler or an Instance Spot by name. Spot and Actor clients call by ID.
- A **session node** receives client STREAM connections through L4.
- Spots and Actors on a **play node** own state and process messages in order.
- The **Location Store** resolves node endpoints. Dotted lines represent address lookups.

### 5.1 Session Node

To use Actor dispatch on a session-only node, register a STREAM listener and an **Object Client
MeshNode** in the same process. Configure the same `MeshName` and Location Store on the session
and play processes so the session relay can reach the Actor on the play node. Startup validation
fails if a process enables Actor dispatch without a MeshNode with the Object Client or Object
Server role. .NET reports the following error for a STREAM node named `players`.

```text
STREAM node 'players' requires at least one local Object Client or Server MeshNode.
```

To deliver a delayed response to the client, [send a message to the target Actor](../../../common/spec/server/03-spot-actor/04-actor-model.en.md#5-actor-messaging)
and have the Actor [send it to its current bound session](../../../common/spec/server/04-session/02-session-actor-binding.en.md#5-bind-and-relay).
The Session–Actor binding determines which session receives the message. An Object Client
[cannot register application Node direct handlers](../../../common/spec/server/02-channel-transport/01-channel-topology.en.md#4-when-a-call-can-start-without-a-local-server).
A Node direct call targeting an Object Client [ends with `NotFound`](../../../common/spec/server/02-channel-transport/02-channel-messaging.en.md#2-how-to-select-a-target--node-direct).

The example registers `session`, `play`, and `api` in separate processes. All three processes use
the `game` mesh and the same Location Store. The code shows the mesh roles and STREAM registration.
Configure the Location Store, the Actor and Spot factories on `play`, and the HTTP handler on `api`
in the corresponding processes.

=== "C#/.NET"

    ```csharp
    // session
    sessionOptions.AddRouteMesh("game").Listen(sessionMeshEndpoint).Objects().Client();
    sessionOptions.AddStreamNode("players")
        .Bind(streamEndpoint)
        .EnableActorDispatch()
        .AddSession<PlayerSession>();

    // play
    playOptions.AddRouteMesh("game").Listen(playMeshEndpoint).Objects().Server();

    // api
    apiOptions.AddRouteMesh("game").Listen(apiMeshEndpoint).Objects().Client();
    ```

=== "C++"

    ```cpp
    // session
    session_options.add_route_mesh ("game").listen (session_mesh_endpoint).objects ().client ();
    session_options.add_stream_node ("players")
      .bind (stream_endpoint)
      .enable_actor_dispatch ()
      .register_session<game_session_t> ();

    // play
    play_options.add_route_mesh ("game").listen (play_mesh_endpoint).objects ().server ();

    // api
    api_options.add_route_mesh ("game").listen (api_mesh_endpoint).objects ().client ();
    ```

=== "Java"

    ```java
    // session
    sessionOptions.addRouteMesh("game").listen(sessionMeshEndpoint).objects().client();
    sessionOptions.addStreamNode("players")
        .bind(streamEndpoint)
        .enableActorDispatch()
        .registerSession(GameSession.class);

    // play
    playOptions.addRouteMesh("game").listen(playMeshEndpoint).objects().server();

    // api
    apiOptions.addRouteMesh("game").listen(apiMeshEndpoint).objects().client();
    ```

=== "Kotlin"

    ```kotlin
    // session
    sessionOptions.addRouteMesh("game").listen(sessionMeshEndpoint).objects().client()
    sessionOptions.addStreamNode("players")
        .bind(streamEndpoint)
        .enableActorDispatch()
        .registerSession<GameSession>()

    // play
    playOptions.addRouteMesh("game").listen(playMeshEndpoint).objects().server()

    // api
    apiOptions.addRouteMesh("game").listen(apiMeshEndpoint).objects().client()
    ```

=== "Node/TypeScript"

    ```typescript
    // session
    sessionOptions.addRouteMesh('game').listen(sessionMeshEndpoint).objects().client();
    sessionOptions
      .addStreamNode('players')
      .bind(streamEndpoint)
      .enableActorDispatch()
      .registerSession(SessionFactory);

    // play
    playOptions.addRouteMesh('game').listen(playMeshEndpoint).objects().server();

    // api
    apiOptions.addRouteMesh('game').listen(apiMeshEndpoint).objects().client();
    ```

### 5.2 The Wire Repository and Generated Modules

The Runtime build takes the wire format from the generated modules in the zlink-wire repository.
The basis is [Repository Boundary and Version Pinning](../../../common/spec/server/02-channel-transport/06-wire-protocol.en.md#repository-boundary-and-version-pinning).

```text
 [zlink-wire repository]  schema/ golden/ gen/ + CI(schema self-test, generated-output comparison)
        | generate + version tag (pinned)
        v
 generated modules (generated files only, no hand-written code)  C++ | .NET | Java | Node
        ^ reference (Runtime -> generated code, one direction)
 [zlink repository] framework/languages/<lang>/ Runtime + per-language codec tests (read golden)
```

The zlink-wire repository owns the normative schema and the golden files and runs the generated-output comparison check in its own CI.
The Runtime references the generated modules by a pinned version tag instead of a path.

The Runtime decides Message ownership, relocation state, and completion and cancellation.
The public API that applications use and the wire format do not depend on this repository structure.

## 6. Who This Guide Is for, and Its Scope

This guide focuses on when to reach for channel, handler, SPOT, STREAM, and the location
store, rather than the runtime's internal structure.

The main readers are:

- **A backend API developer**: someone sending a request to another internal service from
  inside an HTTP endpoint, or looking to replace an existing gRPC call with a logical
  `channel name`-based request/response.
- **A microservices operations developer**: someone who wants server instances to scale up
  and down while auto-connecting through the current server list the location store
  manages, without hardcoding addresses in code.
- **A real-time service developer**: someone who wants to bundle a stateful unit — a game
  room, stage, zone, or an order workflow — into a SPOT, and process packets arriving at the
  same state in one execution flow.
- **A gateway/connector developer**: someone who wants to receive an external client over
  STREAM — TCP, TLS, WebSocket — and hand internal processing off to a channel or an actor.
- **A tech lead or reviewer**: someone judging whether a problem is worth adopting ZLink
  for, and checking which responsibilities ZLink should own versus which should stay with
  the DB, broker, or domain service.

To see ZLink's use concretely, as a business flow, look at the
[common samples](../../../common/sample/README.en.md). See the real-time game server shape
in [TicTacToe](../../../common/sample/tictactoe/README.en.md) and
[Bingo](../../../common/sample/bingo/README.en.md).
[ShoppingMall](../../../common/sample/event/shoppingmall.en.md),
[DeliveryDispatch](../../../common/sample/deliverydispatch/README.en.md),
[GameQuest](../../../common/sample/event/gamequest.en.md), and
[SupportChat](../../../common/sample/supportchat/README.en.md) are end-to-end samples that
go all the way to the business domain — order workflow, assignment/status tracking, game
progress, support/chat.

**What this layer doesn't do is also clear.** ZLink Framework isn't a layer that exposes a
transport implementation to the application

=== "C#/.NET"

    code. An application developer uses the public feature set through the DI, hosted
    service, handler, and location store model. Anyone reviewing the formal public API
    Anyone changing the runtime's internal structure should also read
    [internals/](../../../dotnet/internals/backend-dependency-policy.en.md).

=== "C++"

    code. An application developer uses the public feature set through the DI, hosted
    service, handler, and location store model. Anyone reviewing the formal public API
    Anyone changing the runtime's internal structure should also read
    [internals/](../../../cpp/internals/backend-dependency-policy.en.md).

=== "Java"

    code. An application developer uses the public feature set through the DI, hosted
    service, handler, and location store model. Anyone reviewing the formal public API
    Anyone changing the runtime's internal structure should also read
    [internals/](../../../java/internals/backend-dependency-policy.en.md).

=== "Kotlin"

    code. An application developer uses the public feature set through the DI, hosted
    service, handler, and location store model. Anyone reviewing the formal public API
    Anyone changing the runtime's internal structure should also read
    [internals/](../../../java/internals/backend-dependency-policy.en.md).

=== "Node/TypeScript"

    code. An application developer uses the public feature set through the DI, hosted
    service, handler, and location store model. Anyone reviewing the formal public API
    Anyone changing the runtime's internal structure should also read
    [internals/](../../../node/internals/backend-dependency-policy.en.md).

## 7. Naming Convention

=== "C#/.NET"

    The guide uses the following notation consistently throughout.

    - **Every public type the framework adapter exposes** (interface, record, enum,
      attribute, exception, DI extension method) uses the `ZLink` prefix (capital `L`). e.g.
      `IZLinkRouteClient`, `IZLinkMessageContext`, `[ZLinkRequest]`, `AddZLinkFramework`,
      `ZLinkFrameworkException`.
    - **Except**, types in the **client-side Stream Connector package**
      (`Zlink.Stream.Connector`) use the `Zlink` prefix (lowercase `l`). e.g.
      `IZlinkStreamConnector`, `ZlinkStreamConnectorOptions`, `ZlinkStreamMessage`. This is
      because the connector is an independent client library with no dependency on the
      server framework package.
    - **The underlying zlink core C API** is `zlink_*` snake_case.
    - NuGet package ids use `Zlink` or `Zlink.*`. Namespace and assembly names retain
      their established values and are independent from the package id.

    > In short: **server framework = `ZLink`, client connector = `Zlink`.** If you see both
    > notations in the same code, it's not a typo — it's this rule.

=== "C++"

    The guide uses the following notation consistently throughout.

    - C++ framework public types and functions live in the `zlink::framework` namespace.
    - Type names use the `_t` suffix. e.g. `spot_context_t`, `message_context_t`.
    - The facade header is `#include <zlink/framework.hpp>`; the CMake target is
      `zlink::framework`.
    - A client-side HTTP request is owned not by the framework but by the separate
      `zlink::http_client` deliverable.
    - The underlying zlink core C API is `zlink_*` snake_case.

=== "Java"

    The guide uses the following notation consistently throughout.

    - Java framework public types use the `ZLink` prefix (capital `L`). e.g.
      `ZLinkRouteClient`, `ZLinkMessageContext`, `ZLinkFrameworkOptions`.
    - Annotations use the same prefix. e.g. `@ZLinkRequest`, `@ZLinkSpotActorSend`.
    - The Maven coordinates and package are `systems.zlink.*`.
    - The client-side Stream Connector is an independent library with no dependency on the
      server framework artifact.
    - The underlying zlink core C API is `zlink_*` snake_case.

=== "Kotlin"

    Uses the Java notation as-is. Any surface the Kotlin layer adds follows the same rule.

    - Public types use the `ZLink` prefix (capital `L`).
    - A coroutine extension is a `suspend` function, or returns a `Flow`.
    - The Maven coordinates and package are `systems.zlink.*`.
    - The underlying zlink core C API is `zlink_*` snake_case.

=== "Node/TypeScript"

    The guide uses the following notation consistently throughout.

    - Contract types use the `ZLink` prefix (capital `L`). e.g. `ZLinkRouteClient`.
    - A decorator starts lowercase. e.g. `zlinkRequestHandler`.
    - An injection token is uppercase SNAKE. e.g. `ZLINK_ROUTE_CLIENT`.
    - The npm package is `@zlink-systems/*`.
    - The underlying zlink core C API is `zlink_*` snake_case.

## 8. Reading Order

=== "C#/.NET"

    - [Quickstart](../../../dotnet/quickstart.en.md) — from installation to a first run
    - [Core concepts](03-concepts.en.md) — channels, roles, DI

    **Guides by feature**

    - [20-channel-messaging](20-channel-messaging.en.md) — Channel messaging — request, send, pub/sub
    - [21-spot](21-spot.en.md) — Spot — rooms, stages, zones, and timers
    - [22-actor](22-actor.en.md) — Actor — activation and state ownership
    - [23-stream](23-stream.en.md) — STREAM — the endpoint external clients connect to
    - [24-actor-session](24-actor-session.en.md) — Session and Actor — client push
    - [25-location](25-location.en.md) — Location — automatic connection and operational lookup
    - [26-monitoring](26-monitoring.en.md) — Monitoring — observing state and diagnosing

    **How it works**

    - [30-channel-patterns](30-channel-patterns.en.md) — How channels work
    - [31-handler-dispatch](31-handler-dispatch.en.md) — Handlers and message processing
    - [32-execution-model](32-execution-model.en.md) — The execution model
    - [33-backpressure](33-backpressure.en.md) — Backpressure — when arrival outruns processing
    - [34-activation-lifetime](34-activation-lifetime.en.md) — Activation and lifetime
    - [35-actor-membership](35-actor-membership.en.md) — Actor membership
    - [36-timer-worker](36-timer-worker.en.md) — Timers and workers
    - [37-relocation](37-relocation.en.md) — Relocation
    - [38-stream-boundary](38-stream-boundary.en.md) — How STREAM works
    - [39-session-binding](39-session-binding.en.md) — How session binding works

    **Operations and verification**

    - [12-operations](12-operations.en.md) — Operations — deployment and incident response
    - [14-samples](14-samples.en.md) — Confirming with runnable samples
    - [15-e2e-testing](15-e2e-testing.en.md) — End-to-end testing
    - [16-options](../../../dotnet/guide/server/16-options.en.md) — the option list and defaults
    - [Shared samples](../../../common/sample/README.en.md) — representative scenarios and their acceptance criteria

    ---

=== "C++"

    - [Quickstart](../../../cpp/quickstart.en.md) — from installation to a first run
    - [Core concepts](03-concepts.en.md) — channels, roles, DI

    **Guides by feature**

    - [20-channel-messaging](20-channel-messaging.en.md) — Channel messaging — request, send, pub/sub
    - [21-spot](21-spot.en.md) — Spot — rooms, stages, zones, and timers
    - [22-actor](22-actor.en.md) — Actor — activation and state ownership
    - [23-stream](23-stream.en.md) — STREAM — the endpoint external clients connect to
    - [24-actor-session](24-actor-session.en.md) — Session and Actor — client push
    - [25-location](25-location.en.md) — Location — automatic connection and operational lookup
    - [26-monitoring](26-monitoring.en.md) — Monitoring — observing state and diagnosing

    **How it works**

    - [30-channel-patterns](30-channel-patterns.en.md) — How channels work
    - [31-handler-dispatch](31-handler-dispatch.en.md) — Handlers and message processing
    - [32-execution-model](32-execution-model.en.md) — The execution model
    - [33-backpressure](33-backpressure.en.md) — Backpressure — when arrival outruns processing
    - [34-activation-lifetime](34-activation-lifetime.en.md) — Activation and lifetime
    - [35-actor-membership](35-actor-membership.en.md) — Actor membership
    - [36-timer-worker](36-timer-worker.en.md) — Timers and workers
    - [37-relocation](37-relocation.en.md) — Relocation
    - [38-stream-boundary](38-stream-boundary.en.md) — How STREAM works
    - [39-session-binding](39-session-binding.en.md) — How session binding works

    **Operations and verification**

    - [12-operations](12-operations.en.md) — Operations — deployment and incident response
    - [14-samples](14-samples.en.md) — Confirming with runnable samples
    - [15-e2e-testing](15-e2e-testing.en.md) — End-to-end testing
    - [16-options](../../../cpp/guide/server/16-options.en.md) — the option list and defaults
    - [Shared samples](../../../common/sample/README.en.md) — representative scenarios and their acceptance criteria

    ---

=== "Java"

    - [Quickstart](../../../java/quickstart.en.md) — from installation to a first run
    - [Core concepts](03-concepts.en.md) — channels, roles, DI

    **Guides by feature**

    - [20-channel-messaging](20-channel-messaging.en.md) — Channel messaging — request, send, pub/sub
    - [21-spot](21-spot.en.md) — Spot — rooms, stages, zones, and timers
    - [22-actor](22-actor.en.md) — Actor — activation and state ownership
    - [23-stream](23-stream.en.md) — STREAM — the endpoint external clients connect to
    - [24-actor-session](24-actor-session.en.md) — Session and Actor — client push
    - [25-location](25-location.en.md) — Location — automatic connection and operational lookup
    - [26-monitoring](26-monitoring.en.md) — Monitoring — observing state and diagnosing

    **How it works**

    - [30-channel-patterns](30-channel-patterns.en.md) — How channels work
    - [31-handler-dispatch](31-handler-dispatch.en.md) — Handlers and message processing
    - [32-execution-model](32-execution-model.en.md) — The execution model
    - [33-backpressure](33-backpressure.en.md) — Backpressure — when arrival outruns processing
    - [34-activation-lifetime](34-activation-lifetime.en.md) — Activation and lifetime
    - [35-actor-membership](35-actor-membership.en.md) — Actor membership
    - [36-timer-worker](36-timer-worker.en.md) — Timers and workers
    - [37-relocation](37-relocation.en.md) — Relocation
    - [38-stream-boundary](38-stream-boundary.en.md) — How STREAM works
    - [39-session-binding](39-session-binding.en.md) — How session binding works

    **Operations and verification**

    - [12-operations](12-operations.en.md) — Operations — deployment and incident response
    - [14-samples](14-samples.en.md) — Confirming with runnable samples
    - [15-e2e-testing](15-e2e-testing.en.md) — End-to-end testing
    - [16-options](../../../java/guide/server/16-options.en.md) — the option list and defaults
    - [Shared samples](../../../common/sample/README.en.md) — representative scenarios and their acceptance criteria

    ---

=== "Kotlin"

    - [Quickstart](../../../kotlin/quickstart.en.md) — from installation to a first run
    - [Core concepts](03-concepts.en.md) — channels, roles, DI

    **Guides by feature**

    - [20-channel-messaging](20-channel-messaging.en.md) — Channel messaging — request, send, pub/sub
    - [21-spot](21-spot.en.md) — Spot — rooms, stages, zones, and timers
    - [22-actor](22-actor.en.md) — Actor — activation and state ownership
    - [23-stream](23-stream.en.md) — STREAM — the endpoint external clients connect to
    - [24-actor-session](24-actor-session.en.md) — Session and Actor — client push
    - [25-location](25-location.en.md) — Location — automatic connection and operational lookup
    - [26-monitoring](26-monitoring.en.md) — Monitoring — observing state and diagnosing

    **How it works**

    - [30-channel-patterns](30-channel-patterns.en.md) — How channels work
    - [31-handler-dispatch](31-handler-dispatch.en.md) — Handlers and message processing
    - [32-execution-model](32-execution-model.en.md) — The execution model
    - [33-backpressure](33-backpressure.en.md) — Backpressure — when arrival outruns processing
    - [34-activation-lifetime](34-activation-lifetime.en.md) — Activation and lifetime
    - [35-actor-membership](35-actor-membership.en.md) — Actor membership
    - [36-timer-worker](36-timer-worker.en.md) — Timers and workers
    - [37-relocation](37-relocation.en.md) — Relocation
    - [38-stream-boundary](38-stream-boundary.en.md) — How STREAM works
    - [39-session-binding](39-session-binding.en.md) — How session binding works

    **Operations and verification**

    - [12-operations](12-operations.en.md) — Operations — deployment and incident response
    - [14-samples](14-samples.en.md) — Confirming with runnable samples
    - [15-e2e-testing](15-e2e-testing.en.md) — End-to-end testing
    - [Shared samples](../../../common/sample/README.en.md) — representative scenarios and their acceptance criteria

    ---

=== "Node/TypeScript"

    - [Quickstart](../../../node/quickstart.en.md) — from installation to a first run
    - [Core concepts](03-concepts.en.md) — channels, roles, DI

    **Guides by feature**

    - [20-channel-messaging](20-channel-messaging.en.md) — Channel messaging — request, send, pub/sub
    - [21-spot](21-spot.en.md) — Spot — rooms, stages, zones, and timers
    - [22-actor](22-actor.en.md) — Actor — activation and state ownership
    - [23-stream](23-stream.en.md) — STREAM — the endpoint external clients connect to
    - [24-actor-session](24-actor-session.en.md) — Session and Actor — client push
    - [25-location](25-location.en.md) — Location — automatic connection and operational lookup
    - [26-monitoring](26-monitoring.en.md) — Monitoring — observing state and diagnosing

    **How it works**

    - [30-channel-patterns](30-channel-patterns.en.md) — How channels work
    - [31-handler-dispatch](31-handler-dispatch.en.md) — Handlers and message processing
    - [32-execution-model](32-execution-model.en.md) — The execution model
    - [33-backpressure](33-backpressure.en.md) — Backpressure — when arrival outruns processing
    - [34-activation-lifetime](34-activation-lifetime.en.md) — Activation and lifetime
    - [35-actor-membership](35-actor-membership.en.md) — Actor membership
    - [36-timer-worker](36-timer-worker.en.md) — Timers and workers
    - [37-relocation](37-relocation.en.md) — Relocation
    - [38-stream-boundary](38-stream-boundary.en.md) — How STREAM works
    - [39-session-binding](39-session-binding.en.md) — How session binding works

    **Operations and verification**

    - [12-operations](12-operations.en.md) — Operations — deployment and incident response
    - [14-samples](14-samples.en.md) — Confirming with runnable samples
    - [15-e2e-testing](15-e2e-testing.en.md) — End-to-end testing
    - [16-options](../../../node/guide/server/16-options.en.md) — the option list and defaults
    - [Shared samples](../../../common/sample/README.en.md) — representative scenarios and their acceptance criteria

    ---

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>
