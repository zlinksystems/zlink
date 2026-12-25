# Reading Along: Bingo

!!! info "What you get from this chapter"

    You can open the Bingo sample in an editor and follow a message from the client's
    authentication to the end of a game, through the code of each server it passes. The code in this
    chapter comes from the [Bingo sample in the per-language example repositories](https://github.com/zlinksystems/zlink-<language>-examples/tree/main/samples/Bingo).

[Picking a Sample](14-samples.en.md#4-bingo--building-an-online-game-server) introduced what this
sample demonstrates. This chapter is what you read after that introduction — the roles and where
their code lives, the message flow of the main scenarios, and, for each flow, the framework feature
it uses and the chapter that explains it, in the order the source is laid out. This chapter explains
the Bingo sample's roles and code locations, its main message flows, and its run verification in
source order. See the [Bingo scenario](../../../common/sample/bingo/README.en.md) for requirements,
message contracts, and verification criteria.

## 1. What This Sample Demonstrates

`Session` is the session node that manages client sessions. `Play` is the play node that hosts room Spots.
`Api` is the api node that handles requests like an ordinary HTTP server, including authentication and matchmaking.
The play node `Play` calls the api node `Api` as the Client on the `bingo.api` [ClientServer Channel](../../../common/spec/server/02-channel-transport/03-client-server-channel.en.md).

The client keeps a single STREAM connection to a session node. API handles authentication,
Matchmaking reserves the waiting room, the play node that owns the room runs the game, and the
Location Store resolves both the connections between servers and the location of every object. A
game proceeds as authentication → matching → room join → card submission → timer draws and pushes →
winner and reward publish → cleanup, and the sections of this chapter follow the same order.

<iframe class="zlink-diagram" src="/common/diagrams/14-bingo-en.html" title="Bingo sample topology" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/14-bingo-en.html" target="_blank">↗ View larger</a></p>

This layout uses more framework features than any other sample because each flow needs a different
one. Binding a player to a single connection uses session binding; reserving a waiting room uses an
Instance Spot that is created when the first request arrives; the room is a User Spot that processes
members, timers and pushes in one line; and telling observers on other play nodes uses Logical
Multicast.

## 2. Roles and Where the Code Lives

Each role runs as its own process, and its code sits under `Server/<Role>` with the same name. The
package path differs per language, but the directory names are the same.

| Role | Processes | Owns | Code |
| --- | ---: | --- | --- |
| session node | 2 | STREAM connections, packets before authentication, Actor binding and relay | `Server/Session` |
| api node (Api) | 2 | Authentication, player records, matching coordination | `Server/Api` |
| play node (Matchmaking) | 1 | Waiting-room reservation per level bucket — Redis holds the decision | `Server/Matchmaking` |
| play node (room) | 2 | Player Actors, room Spots, timers, pushes, reward publish | `Server/Play/Infrastructure` |
| Client | 1 | The scenario from authentication to the end of observation, with self-checks | `Client` |

The Bingo rules — card validation, number draws, marks and the winner decision — live in
`Server/Play/Domain` and reference no framework type. This chapter does not cover them. Message names
and fields are set by the Protobuf schema in `Shared`; this is the only sample whose payload is
Protobuf.

## 3. Server Configuration

Each role's host configuration shows what that role receives and what it calls. Session receives
STREAM connections, calls objects in the Play mesh, and calls the API channel.

=== "C#/.NET"

    `Server/Session/SessionServerHostFactory.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Session/SessionServerHostFactory.cs:doc-bingo-session-register"
    ```

=== "C++"

    `Server/Session/session_server_host_factory.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Session/session_server_host_factory.hpp:doc-bingo-session-register"
    ```

=== "Java"

    `Server/Session/src/main/java/systems/zlink/samples/bingo/server/session/SessionServerApplication.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Session/src/main/java/systems/zlink/samples/bingo/server/session/SessionServerApplication.java:doc-bingo-session-register"
    ```

=== "Kotlin"

    `Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/session/SessionServerApplication.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/session/SessionServerApplication.kt:doc-bingo-session-register"
    ```

=== "Node/TypeScript"

    `Server/Session/bingo-session-module.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Session/bingo-session-module.ts:doc-bingo-session-register"
    ```

Registering the session type on the stream node makes packets flow to the Actor bound to an
authenticated session — the managed languages also enable actor dispatch there. The mesh and channel registrations carry no remote endpoint —
which node serves which name is resolved by the Location Store ([Location](25-location.en.md)).

Play registers the Entry Spot, the player Actor factory and the room Spot factory on the same mesh.

=== "C#/.NET"

    `Server/Play/PlayServerHostFactory.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Play/PlayServerHostFactory.cs:doc-bingo-play-register"
    ```

=== "C++"

    `Server/Play/play_server_host_factory.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Play/play_server_host_factory.hpp:doc-bingo-play-register"
    ```

=== "Java"

    `Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/PlayServerApplication.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/PlayServerApplication.java:doc-bingo-play-register"
    ```

=== "Kotlin"

    `Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/PlayServerApplication.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/PlayServerApplication.kt:doc-bingo-play-register"
    ```

=== "Node/TypeScript"

    `Server/Play/bingo-play-module.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Play/bingo-play-module.ts:doc-bingo-play-register"
    ```

The Entry Spot exists once per node and is where an Actor is first created. A room is a User Spot,
one per id, executed as `SpotWide`. Handlers are registered by scanning in the managed languages and
through the builder in C++ ([Handlers and Message Processing](31-handler-dispatch.en.md)). The
differences between the kinds are covered by
[Activation and Lifetime](34-activation-lifetime.en.md).

## 4. Authentication and the Session–Actor Binding

The first packet the client sends is an authentication request. Session has API verify the token,
creates or finds the player Actor by its global id, and binds that Actor to the current session.

<iframe class="zlink-diagram" src="/common/diagrams/sample-bingo-auth-binding-en.html" title="Authentication and binding" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-bingo-auth-binding-en.html" target="_blank">↗ View larger</a></p>

The session handler sends a request to the API channel and, if the result is valid, obtains the
Actor from the Play mesh. The Actor's creation payload travels with that call.

=== "C#/.NET"

    `Server/Session/Sessions/Handlers/AuthenticateSessionHandler.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Session/Sessions/Handlers/AuthenticateSessionHandler.cs:doc-bingo-session-auth"
    ```

=== "C++"

    `Server/Session/Sessions/Handlers/authenticate_session_handler.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Session/Sessions/Handlers/authenticate_session_handler.hpp:doc-bingo-session-auth"
    ```

=== "Java"

    `Server/Session/src/main/java/systems/zlink/samples/bingo/server/session/sessions/handlers/AuthenticateSessionHandler.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Session/src/main/java/systems/zlink/samples/bingo/server/session/sessions/handlers/AuthenticateSessionHandler.java:doc-bingo-session-auth"
    ```

=== "Kotlin"

    `Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/session/sessions/handlers/AuthenticateSessionHandler.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/session/sessions/handlers/AuthenticateSessionHandler.kt:doc-bingo-session-auth"
    ```

=== "Node/TypeScript"

    `Server/Session/Sessions/Handlers/authenticate-session-handler.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Session/Sessions/Handlers/authenticate-session-handler.ts:doc-bingo-session-auth"
    ```

The call that obtains the Actor does not decide which play node creates it. It returns the existing
Actor if there is one and a newly created Actor otherwise, and either way Session binds the returned
reference as it is.

=== "C#/.NET"

    `Server/Session/Sessions/Handlers/AuthenticateSessionHandler.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Session/Sessions/Handlers/AuthenticateSessionHandler.cs:doc-bingo-session-bind"
    ```

=== "C++"

    `Server/Session/Sessions/Handlers/authenticate_session_handler.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Session/Sessions/Handlers/authenticate_session_handler.hpp:doc-bingo-session-bind"
    ```

=== "Java"

    `Server/Session/src/main/java/systems/zlink/samples/bingo/server/session/sessions/handlers/AuthenticateSessionHandler.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Session/src/main/java/systems/zlink/samples/bingo/server/session/sessions/handlers/AuthenticateSessionHandler.java:doc-bingo-session-bind"
    ```

=== "Kotlin"

    `Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/session/sessions/handlers/AuthenticateSessionHandler.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/session/sessions/handlers/AuthenticateSessionHandler.kt:doc-bingo-session-bind"
    ```

=== "Node/TypeScript"

    `Server/Session/Sessions/Handlers/authenticate-session-handler.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Session/Sessions/Handlers/authenticate-session-handler.ts:doc-bingo-session-bind"
    ```

Packets that arrive after the binding are received by the Actor's handlers, not by the session
handlers. The session's dispatch callback makes that split — a packet that no registered session
handler handles is relayed to the bound Actor.

=== "C#/.NET"

    `Server/Session/Sessions/BingoSession.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Session/Sessions/BingoSession.cs:doc-bingo-session-relay"
    ```

=== "C++"

    `Server/Session/Sessions/bingo_session.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Session/Sessions/bingo_session.hpp:doc-bingo-session-relay"
    ```

=== "Java"

    `Server/Session/src/main/java/systems/zlink/samples/bingo/server/session/sessions/BingoSession.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Session/src/main/java/systems/zlink/samples/bingo/server/session/sessions/BingoSession.java:doc-bingo-session-relay"
    ```

=== "Kotlin"

    `Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/session/sessions/BingoSession.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/session/sessions/BingoSession.kt:doc-bingo-session-relay"
    ```

=== "Node/TypeScript"

    `Server/Session/Sessions/bingo-session.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Session/Sessions/bingo-session.ts:doc-bingo-session-relay"
    ```

Session stores no Play endpoint. When the Actor moves through relocation, the framework updates the
relay route. Binding itself is covered by [Session and Actor](24-actor-session.en.md); how
many may be bound and how the route is refreshed by
[How Session Binding Works](39-session-binding.en.md).

## 5. Matching and Preparing the Room

A matching request is relayed to the bound Actor and arrives at the Entry Spot's actor request
handler. The handler asks API for a match, reserves a room join with the `RoomId` it receives, and
replies.

<iframe class="zlink-diagram" src="/common/diagrams/sample-bingo-matching-start-en.html" title="Matching and game start" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-bingo-matching-start-en.html" target="_blank">↗ View larger</a></p>

=== "C#/.NET"

    `Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/MatchBingoActorHandler.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/MatchBingoActorHandler.cs:doc-bingo-match-actor"
    ```

=== "C++"

    `Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/match_bingo_actor_handler.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/match_bingo_actor_handler.hpp:doc-bingo-match-actor"
    ```

=== "Java"

    `Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/entryspot/handlers/MatchBingoActorHandler.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/entryspot/handlers/MatchBingoActorHandler.java:doc-bingo-match-actor"
    ```

=== "Kotlin"

    `Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/entryspot/handlers/MatchBingoActorHandler.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/entryspot/handlers/MatchBingoActorHandler.kt:doc-bingo-match-actor"
    ```

=== "Node/TypeScript"

    `Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/match-bingo-actor-handler.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/match-bingo-actor-handler.ts:doc-bingo-match-actor"
    ```

The join does not run inside the handler; it runs after the handler returns. That is why the state in
the matching reply is the pre-join `WaitingForPlayers`, and the game start is confirmed by the push
that follows. The reservation rules are covered by
[Actor Membership](35-actor-membership.en.md#2-reserving-a-join--it-runs-after-the-handler-ends).

API asks the Matchmaker Instance Spot, whose id is the level bucket, for a reservation, then creates
or finds the room Spot with the `RoomId` it gets back.

=== "C#/.NET"

    `Server/Api/Handlers/MatchBingoHandler.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Api/Handlers/MatchBingoHandler.cs:doc-bingo-api-match"
    ```

=== "C++"

    `Server/Api/Handlers/match_bingo_handler.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Api/Handlers/match_bingo_handler.hpp:doc-bingo-api-match"
    ```

=== "Java"

    `Server/Api/src/main/java/systems/zlink/samples/bingo/server/api/handlers/MatchBingoHandler.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Api/src/main/java/systems/zlink/samples/bingo/server/api/handlers/MatchBingoHandler.java:doc-bingo-api-match"
    ```

=== "Kotlin"

    `Server/Api/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/api/handlers/MatchBingoHandler.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Api/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/api/handlers/MatchBingoHandler.kt:doc-bingo-api-match"
    ```

=== "Node/TypeScript"

    `Server/Api/Handlers/match-bingo-handler.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Api/Handlers/match-bingo-handler.ts:doc-bingo-api-match"
    ```

An Instance Spot is created when its first request arrives. Concurrent requests for the same id wait
for the single creation, and the room's `GetOrCreate` follows the same rule — API does not decide
which play node the room is created on. The Matchmaker decides reservations atomically in Redis, so it
keeps no recovery ground in process memory, and it closes itself with a timer when idle.

=== "C#/.NET"

    `Server/Matchmaking/Infrastructure/ZLink/BingoMatchmakerHandlers.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Matchmaking/Infrastructure/ZLink/BingoMatchmakerHandlers.cs:doc-bingo-matchmaker-idle"
    ```

=== "C++"

    `Server/Matchmaking/matchmaking_server_host_factory.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Matchmaking/matchmaking_server_host_factory.hpp:doc-bingo-matchmaker-idle"
    ```

=== "Java"

    `Server/Matchmaking/src/main/java/systems/zlink/samples/bingo/server/matchmaking/BingoMatchmaker.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Matchmaking/src/main/java/systems/zlink/samples/bingo/server/matchmaking/BingoMatchmaker.java:doc-bingo-matchmaker-idle"
    ```

=== "Kotlin"

    `Server/Matchmaking/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/matchmaking/BingoMatchmaker.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Matchmaking/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/matchmaking/BingoMatchmaker.kt:doc-bingo-matchmaker-idle"
    ```

=== "Node/TypeScript"

    `Server/Matchmaking/bingo-matchmaker.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Matchmaking/bingo-matchmaker.ts:doc-bingo-matchmaker-idle"
    ```

The next request after a close creates an Instance Spot of a new generation. When each kind is
created is covered by [Activation and Lifetime](34-activation-lifetime.en.md#1-the-kinds-of-spot),
and calling an Instance Spot by [Spot](21-spot.en.md#6-the-other-kinds-of-spot).

## 6. Room Join and Yield

When the reserved join runs, the room Spot's joined callback is invoked. The player branch has to
read the player record from API, and if it held the room's execution turn for that round trip, the
other player's join and the timer would wait. So the request is sent with `Yield`.

=== "C#/.NET"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/BingoRoom.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/BingoRoom.cs:doc-bingo-room-join"
    ```

=== "C++"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo_room_spot.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo_room_spot.hpp:doc-bingo-room-join"
    ```

=== "Java"

    `Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.java:doc-bingo-room-join"
    ```

=== "Kotlin"

    `Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.kt:doc-bingo-room-join"
    ```

=== "Node/TypeScript"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo-room-spot.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo-room-spot.ts:doc-bingo-room-join"
    ```

Why this request gives its turn back with `Yield` and checks the pending join again after resuming
is covered by [The Execution Model §5](32-execution-model.en.md#5-serial-execution-and-thread-occupancy).

## 7. Cards, the Draw Timer and Pushes

Once both players have submitted cards, the room's timer starts drawing. Each tick draws one number,
marks both cards, and pushes the updated state to both players.

<iframe class="zlink-diagram" src="/common/diagrams/sample-bingo-card-draw-en.html" title="Cards, draws and the winner decision" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-bingo-card-draw-en.html" target="_blank">↗ View larger</a></p>

The timer handler runs inside the room Spot's turn, so it never overlaps the card submission handler.

=== "C#/.NET"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/BingoRoomDrawTimerHandler.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/BingoRoomDrawTimerHandler.cs:doc-bingo-draw-timer"
    ```

=== "C++"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/bingo_room_draw_timer_handler.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/bingo_room_draw_timer_handler.hpp:doc-bingo-draw-timer"
    ```

=== "Java"

    `Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.java:doc-bingo-draw-timer"
    ```

=== "Kotlin"

    `Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.kt:doc-bingo-draw-timer"
    ```

=== "Node/TypeScript"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/bingo-room-timer-handler.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/bingo-room-timer-handler.ts:doc-bingo-draw-timer"
    ```

Pushes go to the session bound to each player Actor. Whichever play node the Actor is on and
whichever session node the session is on, the sender addresses only the Actor's bound session.

=== "C#/.NET"

    `Server/Play/Infrastructure/ZLink/Spots/Notifications/BingoNotificationPublisher.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/Notifications/BingoNotificationPublisher.cs:doc-bingo-bound-push"
    ```

=== "C++"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/bingo_room_draw_timer_handler.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/bingo_room_draw_timer_handler.hpp:doc-bingo-bound-push"
    ```

=== "Java"

    `Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/actors/PlayerActor.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/actors/PlayerActor.java:doc-bingo-bound-push"
    ```

=== "Kotlin"

    `Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.kt:doc-bingo-bound-push"
    ```

=== "Node/TypeScript"

    `Server/Play/Infrastructure/ZLink/Actors/player-actor.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Play/Infrastructure/ZLink/Actors/player-actor.ts:doc-bingo-bound-push"
    ```

Timer registration and where a tick executes are covered by
[Timers and Workers](36-timer-worker.en.md#1-timers--periodic-execution), and the path to a bound
session by [How Session Binding Works](39-session-binding.en.md).

## 8. Rewards over Logical Multicast

Once the winner is decided, the room sends the end-of-game pushes and then publishes the reward event.
An observer may be on a different play node, so the room does not address a particular Spot; it
publishes with a topic that sets the scope — the managed languages name the channel as well.

<iframe class="zlink-diagram" src="/common/diagrams/sample-bingo-reward-observe-en.html" title="Reward observation" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-bingo-reward-observe-en.html" target="_blank">↗ View larger</a></p>

=== "C#/.NET"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/BingoRoom.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/BingoRoom.cs:doc-bingo-reward-publish"
    ```

=== "C++"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo_room_spot.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo_room_spot.hpp:doc-bingo-reward-publish"
    ```

=== "Java"

    `Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.java:doc-bingo-reward-publish"
    ```

=== "Kotlin"

    `Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.kt:doc-bingo-reward-publish"
    ```

=== "Node/TypeScript"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo-room-spot.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo-room-spot.ts:doc-bingo-reward-publish"
    ```

The observer room on each play node subscribes to the same topic. The subscription handler sends a
notify to the observer Actor's bound session only when the event's `RoomId` matches the room it
observes.

=== "C#/.NET"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/BingoRewardAcquiredEventHandler.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/BingoRewardAcquiredEventHandler.cs:doc-bingo-reward-subscribe"
    ```

=== "C++"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/bingo_reward_acquired_event_handler.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/bingo_reward_acquired_event_handler.hpp:doc-bingo-reward-subscribe"
    ```

=== "Java"

    `Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/handlers/BingoRewardAcquiredEventHandler.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/handlers/BingoRewardAcquiredEventHandler.java:doc-bingo-reward-subscribe"
    ```

=== "Kotlin"

    `Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/handlers/BingoRewardAcquiredEventHandler.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/handlers/BingoRewardAcquiredEventHandler.kt:doc-bingo-reward-subscribe"
    ```

=== "Node/TypeScript"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/bingo-reward-acquired-event-handler.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/bingo-reward-acquired-event-handler.ts:doc-bingo-reward-subscribe"
    ```

A publish that completes normally means the publish was started, not that a subscriber processed it.
The client confirms delivery by the notify that reaches the observer, not by the publish result. The
forms of pub/sub and target selection are covered by
[How Channels Work](30-channel-patterns.en.md#5-the-forms-of-pubsub).

## 9. End-of-Game Cleanup and Disconnect

When the game ends, the room removes the player Actors. Each Actor returns to the Entry Spot, and
the Entry Spot checks the destroy mark and destroys the Actor. The room does not destroy the Actor
itself because its leave callback gives the turn back with `Yield` while it reports the result to API.

<iframe class="zlink-diagram" src="/common/diagrams/sample-bingo-end-cleanup-en.html" title="End-of-game cleanup" loading="lazy" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-bingo-end-cleanup-en.html" target="_blank">↗ View larger</a></p>

=== "C#/.NET"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/BingoRoom.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/BingoRoom.cs:doc-bingo-room-cleanup"
    ```

=== "C++"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo_room_spot.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo_room_spot.hpp:doc-bingo-room-cleanup"
    ```

=== "Java"

    `Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.java:doc-bingo-room-cleanup"
    ```

=== "Kotlin"

    `Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomSpot.kt:doc-bingo-room-cleanup"
    ```

=== "Node/TypeScript"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo-room-spot.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo-room-spot.ts:doc-bingo-room-cleanup"
    ```

The Entry Spot's joined callback checks the mark and calls destroy. Destroy cleans up the Actor
object, the registry and the session binding, and does not invoke the leave callback again. A destroy called in an Entry Spot callback returns once the
Actor is recorded as being destroyed, and the cleanup continues after the callback ends, so do not create an Actor with
the same ID again in that callback
([Activation and Lifetime §3.2](34-activation-lifetime.en.md#32-actor-creation-and-destruction-happen-in-the-entry-spot)).

=== "C#/.NET"

    `Server/Play/Infrastructure/ZLink/Spots/EntrySpot/BingoEntrySpot.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/EntrySpot/BingoEntrySpot.cs:doc-bingo-entry-destroy"
    ```

=== "C++"

    `Server/Play/Infrastructure/ZLink/Spots/EntrySpot/bingo_entry_spot.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/EntrySpot/bingo_entry_spot.hpp:doc-bingo-entry-destroy"
    ```

=== "Java"

    `Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/entryspot/BingoEntrySpot.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/entryspot/BingoEntrySpot.java:doc-bingo-entry-destroy"
    ```

=== "Kotlin"

    `Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/entryspot/BingoEntrySpot.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/entryspot/BingoEntrySpot.kt:doc-bingo-entry-destroy"
    ```

=== "Node/TypeScript"

    `Server/Play/Infrastructure/ZLink/Spots/EntrySpot/bingo-entry-spot.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Play/Infrastructure/ZLink/Spots/EntrySpot/bingo-entry-spot.ts:doc-bingo-entry-destroy"
    ```

A dropped client connection is a separate path. When the connection drops, the framework notifies
every Actor bound at that moment. The session's disconnect callback only logs that fact; it neither
destroys the Actor nor removes it from the room — some languages also call the notification
directly, but even when it overlaps the automatic one the callback runs once.

=== "C#/.NET"

    `Server/Session/Sessions/BingoSession.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Session/Sessions/BingoSession.cs:doc-bingo-session-disconnect"
    ```

=== "C++"

    `Server/Session/Sessions/bingo_session.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Session/Sessions/bingo_session.hpp:doc-bingo-session-disconnect"
    ```

=== "Java"

    `Server/Session/src/main/java/systems/zlink/samples/bingo/server/session/sessions/BingoSession.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Session/src/main/java/systems/zlink/samples/bingo/server/session/sessions/BingoSession.java:doc-bingo-session-disconnect"
    ```

=== "Kotlin"

    `Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/session/sessions/BingoSession.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Session/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/session/sessions/BingoSession.kt:doc-bingo-session-disconnect"
    ```

=== "Node/TypeScript"

    `Server/Session/Sessions/bingo-session.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Session/Sessions/bingo-session.ts:doc-bingo-session-disconnect"
    ```

The order in which an Actor returns to the Entry Spot is covered by
[Activation and Lifetime](34-activation-lifetime.en.md), and where the disconnect notification lands
by [How Session Binding Works](39-session-binding.en.md#3-notification-when-the-connection-drops).

## 10. Preparing for Relocation

The room Spot factory chooses `SpotWide` execution and application-signaled relocation timing, and
names the adapter that preserves state. The Node implementation disables relocation for the room Spot
and keeps an adapter only for the player Actor.

=== "C#/.NET"

    `Server/Play/PlayServerHostFactory.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Play/PlayServerHostFactory.cs:doc-execution-mode"
    ```

=== "C++"

    `Server/Play/play_server_host_factory.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Play/play_server_host_factory.hpp:doc-execution-mode"
    ```

=== "Java"

    `Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/PlayServerApplication.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/PlayServerApplication.java:doc-execution-mode"
    ```

=== "Kotlin"

    `Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/PlayServerApplication.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/PlayServerApplication.kt:doc-execution-mode"
    ```

=== "Node/TypeScript"

    `Server/Play/bingo-play-module.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Play/bingo-play-module.ts:doc-execution-mode"
    ```

The adapter serializes only domain state. Queues, timers, the accepted journal and the owner fence
are moved by the framework and are not put in the adapter payload.

=== "C#/.NET"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/BingoRoomRelocationAdapter.cs`

    ```csharp
    --8<-- "framework/languages/dotnet/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/BingoRoomRelocationAdapter.cs:doc-bingo-relocation-adapter"
    ```

=== "C++"

    `Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo_room_relocation_adapter.hpp`

    ```cpp
    --8<-- "framework/languages/cpp/samples/Bingo/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo_room_relocation_adapter.hpp:doc-bingo-relocation-adapter"
    ```

=== "Java"

    `Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomRelocationAdapter.java`

    ```java
    --8<-- "framework/languages/java/samples/java/Bingo/Server/Play/src/main/java/systems/zlink/samples/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomRelocationAdapter.java:doc-bingo-relocation-adapter"
    ```

=== "Kotlin"

    `Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomRelocationAdapter.kt`

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/Bingo/Server/Play/src/main/kotlin/systems/zlink/samples/kotlin/bingo/server/play/infrastructure/zlink/spots/bingoroomspot/BingoRoomRelocationAdapter.kt:doc-bingo-relocation-adapter"
    ```

=== "Node/TypeScript"

    `Server/Play/Infrastructure/ZLink/Actors/player-actor-relocation-adapter.ts`

    ```typescript
    --8<-- "framework/languages/node/samples/Bingo.Ts/Server/Play/Infrastructure/ZLink/Actors/player-actor-relocation-adapter.ts:doc-bingo-relocation-adapter"
    ```

In the implementations with relocation enabled, the room reserves relocation-ready in the turn where
a round's pushes and publish have finished — that call sits at the end of the timer handler shown
above. The unit of a move and the point of no return
are covered by [Relocation](37-relocation.en.md).

## 11. Running and Verifying

One runner starts the Location server container, the Redis container that holds the waiting-room
reservations, the server processes and the client scenario together.

=== "C#/.NET"

    ```bash
    framework/languages/dotnet/samples/Bingo/run_sample.sh
    ```

=== "C++"

    ```bash
    framework/languages/cpp/samples/Bingo/run_sample.sh
    ```

=== "Java"

    ```bash
    framework/languages/java/samples/java/Bingo/run_sample.sh
    ```

=== "Kotlin"

    ```bash
    framework/languages/java/samples/kotlin/Bingo/run_sample.sh
    ```

=== "Node/TypeScript"

    ```bash
    framework/languages/node/samples/Bingo.Ts/run_sample.sh
    ```

The client asserts the authentication results, the matching state, the push order and the reward
notify, and prints `bingo=completed` at the end. The runner counts the lifecycle lines in the server
logs and prints `bingo-placement=completed`. The checks and the exact log strings are set by the
[Bingo scenario](../../../common/sample/bingo/README.en.md#9-client-self-check).

## 12. Related Documents

- Comparison with the other samples and how to choose: [Picking a Sample](14-samples.en.md)
- Requirements, message contract and completion criteria:
  [Bingo scenario](../../../common/sample/bingo/README.en.md)
- The same game built with manual connections and manual registration:
  [Reading Along: TicTacToe](51-tictactoe.en.md)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>
