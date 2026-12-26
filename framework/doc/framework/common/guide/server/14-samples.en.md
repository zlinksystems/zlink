# 14. Picking a Sample — Start with the Example Closest to Your Problem

!!! info "What you get from this chapter"

    You can choose and run the sample closest to the system you want to build.
    Each sample command uses its language-specific example repository.

The samples are split so each one owns a different bundle of features. You don't need to
read all of them — it's faster to pick the one closest to what you're building and follow its
registration code and handlers.

**If you don't know where to start, look at [Bingo](#4-bingo--building-an-online-game-server).**
It's where the most framework features show up, and its architecture mirrors that of a
typical online game server.

## 1. Clone the examples repository

Clone the repository below and run the samples from `samples/`.

=== "C++"

    [:material-github: **zlink-cpp-examples**](https://github.com/zlinksystems/zlink-cpp-examples){ .md-button .md-button--primary }

    ```bash
    git clone https://github.com/zlinksystems/zlink-cpp-examples.git
    cd zlink-cpp-examples/samples
    ```

=== "C#/.NET"

    [:material-github: **zlink-dotnet-examples**](https://github.com/zlinksystems/zlink-dotnet-examples){ .md-button .md-button--primary }

    ```bash
    git clone https://github.com/zlinksystems/zlink-dotnet-examples.git
    cd zlink-dotnet-examples/samples
    ```

=== "Java"

    [:material-github: **zlink-java-examples**](https://github.com/zlinksystems/zlink-java-examples){ .md-button .md-button--primary }

    ```bash
    git clone https://github.com/zlinksystems/zlink-java-examples.git
    cd zlink-java-examples/samples
    ```

=== "Kotlin"

    [:material-github: **zlink-kotlin-examples**](https://github.com/zlinksystems/zlink-kotlin-examples){ .md-button .md-button--primary }

    ```bash
    git clone https://github.com/zlinksystems/zlink-kotlin-examples.git
    cd zlink-kotlin-examples/samples
    ```


=== "Node/TypeScript"

    [:material-github: **zlink-node-examples**](https://github.com/zlinksystems/zlink-node-examples){ .md-button .md-button--primary }

    ```bash
    git clone https://github.com/zlinksystems/zlink-node-examples.git
    cd zlink-node-examples/samples
    ```

`main` is the latest release plus the fixes merged since, with package versions pinned to that
release. An older release is the tag `vA.B.C` (`git checkout vA.B.C`). Send issues and PRs to
`zlinksystems/zlink`.

## 2. Choosing by What You're Building

| System you're building | Sample | What this sample covers |
| --- | --- | --- |
| A real-time head-to-head game server | [TicTacToe](#3-tictactoe--building-a-real-time-head-to-head-game-server) | The smallest configuration, with auto-connect and auto-registration stripped away |
| A full online game server — where the most framework features show up | [Bingo](#4-bingo--building-an-online-game-server) | A conventional game server split into a connection gateway, auth/matchmaking, and room servers |
| A live chat support system | [SupportChat](#5-supportchat--building-a-live-chat-support-system) | An actor/routing setup where one agent handles several conversations at once |
| A dispatch system | [DeliveryDispatch](#6-deliverydispatch--building-a-dispatch-system) | Create a request → pick a fulfiller → reassign on no response → deliver to the party involved |
| An order-processing system | [ShoppingMall](#7-shoppingmall--building-an-order-processing-system) | Lossless event sourcing written as sequential code, with no orchestration layer |
| A quest/mission progression system | [GameQuest](#8-gamequest--building-a-quest-progression-system) | Owner processing that accepts possible data loss in exchange for real-time responsiveness |
| A zone-sharded MMORPG with ops control | [ZoneWorld](#9-zoneworld--building-a-zone-sharded-mmorpg-and-ops-control) — a common target sample in every language | Which surface to pick when doing something across multiple nodes |

To pick by feature instead, look at the `01. Overview` chapter's introduction order first.

Two pairs are built to contrast with each other, and looking at them together makes the
decision criteria clear.

- **TicTacToe ↔ Bingo** — the same real-time game shown once with manual connect/manual
  registration, and once with auto-connect/auto-registration; once with Play owning the
  session directly, and once with a separate gateway. Because C++ has no handler scanner, it
  registers handlers directly in both samples, but follows the same connection rule.
- **ShoppingMall ↔ GameQuest** — the same owner Spot/event sourcing shown once for a domain
  that needs zero loss, and once for a domain that tolerates loss and corrects for it.

## 3. TicTacToe — Building a Real-Time Head-to-Head Game Server

**The smallest real-time game server configuration**, handling a two-player match with 2
`Api`s and 2 `Play`s. It's also **the only sample that writes endpoints directly instead of
handing peer connections to the location store.** Even so, the Location Store still resolves
which node currently owns a room or actor — what's manual is **the connection between nodes**,
not **object location lookup.** In managed languages, it's also the only sample that registers
handlers directly in configuration code without scanning. C++ registers handlers directly in
every sample, but uses manual connections only in TicTacToe.

<iframe class="zlink-diagram" src="/common/diagrams/14-tictactoe-en.html" title="TicTacToe sample topology" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/14-tictactoe-en.html" target="_blank">↗ View larger</a></p>

With no separate Session server, each `Play` owns the stream session, actor, Entry Spot, and
room Spot together. The client connects directly to a Play from the list of Play endpoints
it got from `Api`. When the win count reaches 100, the room Spot publishes a milestone by
Logical Multicast, and an observer handler registered on another Play server's Entry Spot
receives it and pushes it to spectating clients.

- Paired chapters: [Channel Messaging](20-channel-messaging.en.md) (ClientServer channel),
  [Spot](21-spot.en.md) (creating a User Spot), [STREAM](23-stream.en.md)
- Scenario: [TicTacToe](../../../common/sample/tictactoe/README.en.md) · payload JSON
- Reading along: [Reading Along: TicTacToe](51-tictactoe.en.md) — the sample's code in flow order

## 4. Bingo — Building an Online Game Server

**If you pick only one, pick this sample.** Everything an online game server needs —
authentication, matchmaking, game progress, real-time push — is all in here, and it's where
the most framework features show up. Three kinds of Spot, actor-to-session binding, remote
Spot join, Spot timers, Logical Multicast, and location-store auto-connect all appear in
sequence within one flow.

At the same time, this shape isn't specific to Bingo — it's exactly **a typical online
game's server configuration.** The client connects to only one connection server;
authentication and matchmaking are handled by a separate server; and game progress is
processed by the server that owns the room. Even building a different genre, the role split
and connection shape rarely stray far from this, so it's a good starting point for a new
service.

<iframe class="zlink-diagram" src="/common/diagrams/14-bingo-en.html" title="Bingo sample topology" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/14-bingo-en.html" target="_blank">↗ View larger</a></p>

`Session` owns the client connection and actor binding; `Play` owns the player actor and the
room User Spot; `Api` handles auth and matching requests; `Matchmaking` owns a Matchmaker
Instance Spot per level. The client keeps **only one connection, to `Session`**, and the
shared Location Store resolves server-to-server connections. `Session`, `Api`, and `Play`
each run 2 instances, to confirm scale-out still holds even in a gateway shape.

This sample uniquely shows how the Matchmaker Instance Spot atomically decides waiting-room
reservations against Redis and how, even when the player actor and the room Spot **are on
different Play servers**, the framework finds the current owner and executes a remote Spot
join. After that, the room Spot draws a number on a timer, pushes it to the
bound session, and if a rare reward comes up, delivers it to spectators on other Play
servers via Logical Multicast.

This is the only sample where the payload is Protobuf. Because it's a gateway-shaped game
with many roles and contracts, the schema is used as the anchor so each language's sample
keeps the same field and wire names.

- Paired chapters: [Spot](21-spot.en.md) (all three Spot kinds appear),
  [Actor](22-actor.en.md), [Session and Actor](24-actor-session.en.md),
  [Location](25-location.en.md)
- Scenario: [Bingo](../../../common/sample/bingo/README.en.md) · payload Protobuf
- The registration-code examples in chapters 06 and 07 come from this sample.
- Reading along: [Reading Along: Bingo](50-bingo.en.md) — the sample's code in flow order

## 5. SupportChat — Building a Live Chat Support System

A system where a customer requests support, an agent is assigned, and they chat in real
time. One conversation maps to a conversation Spot, which owns the participants, message
order, typing state, and closed state.

The technical difficulty in this domain comes from **one agent handling several customers at
the same time.** A customer has only one conversation, so their own actor is directly that
conversation's participant. An agent can't work that way — in the framework, **one actor
belongs to only one Spot at a time**, and joining a new Spot means leaving the previous one.
One agent actor can't be inside three conversations at once.

So the agent side splits its actor into two kinds.

| actor | Belongs to | Responsibility |
| --- | --- | --- |
| roster actor | Entry Spot | Owns the agent's identity and availability, and receives assignment notifications. Created once at authentication |
| conversation actor | Each conversation Spot | The participant in one conversation. One is created for each conversation the agent joins |

**One connection, but several actors.** The agent client keeps only one stream connection
and binds both the roster actor and each per-conversation actor to that session.

<iframe class="zlink-diagram" src="/common/diagrams/14-supportchat-en.html" title="SupportChat sample topology" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/14-supportchat-en.html" target="_blank">↗ View larger</a></p>

Inbound messages are distinguished by **carrying `ConversationId` in the stream message's
metadata.** The Session server reads only the metadata to pick the target actor
and **never parses the payload.** This keeps the connection server decoupled from the
support domain's schema. On the outbound side, pushes from each conversation Spot converge
onto the same single connection through the session bound to that actor.

Assignment is capacity-based. If no agent has capacity left, the request stays pending
rather than erroring; once an agent's capacity fills up, they drop out of the assignment
list and rejoin once a conversation closes. On reconnect, a new session binds to the same
actor, allowing the conversation state to continue unchanged. If no message arrives for a
while, a Spot timer starts the conversation-closing flow.

This shape isn't specific to support. **Any system where one user participates in several
rooms/tasks at once** has the same architecture.

- Paired chapters: [Session and Actor](24-actor-session.en.md), [Spot](21-spot.en.md)
  (timer), [STREAM](23-stream.en.md)
- Scenario: [SupportChat](../../../common/sample/supportchat/README.en.md) · payload JSON
- Reading along: [Reading Along: SupportChat](52-supportchat.en.md) — the sample's code in flow order

## 6. DeliveryDispatch — Building a Dispatch System

Create a delivery, offer it to a courier, reassign it if there's no response within a set
time, and deliver status updates to the customer. This sample's point isn't delivery
business rules — it shows **how the common requirements to create a request, pick a
fulfiller, deliver to a specific user's connection, and retry on no response map to
framework features.** Ride-hailing, field dispatch, and on-site service requests use the
same architecture.

<iframe class="zlink-diagram" src="/common/diagrams/14-delivery-en.html" title="DeliveryDispatch sample topology" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/14-delivery-en.html" target="_blank">↗ View larger</a></p>

The external boundary still uses standard web technology. The customer creates a delivery
over HTTP and receives status over a stream. What changes is what's inside — instead of
keeping a session map or socket registry directly, the session bound to the customer actor
stands in for it, and courier selection and reassignment are owned by the dispatch worker
and the courier actor route. The client scenario verifies both the normal-dispatch and the
timeout-reassignment flows.

- Paired chapters: [Channel Messaging](20-channel-messaging.en.md),
  [Actor](22-actor.en.md), [STREAM](23-stream.en.md)
- Scenario: [DeliveryDispatch](../../../common/sample/deliverydispatch/README.en.md) · payload JSON
- Reading along: [Reading Along: DeliveryDispatch](53-deliverydispatch.en.md) — the sample's code in flow order

## 7. ShoppingMall — Building an Order-Processing System

One order is owned by an `OrderWorkflow` owner Spot, which reserves inventory → approves
payment → confirms the order, and compensates on failure. `CommerceApi` terminates the
outer HTTP boundary but never changes order state directly.

<iframe class="zlink-diagram" src="/common/diagrams/14-shoppingmall-en.html" title="ShoppingMall sample topology" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/14-shoppingmall-en.html" target="_blank">↗ View larger</a></p>

The payoff of an owner Spot in this sample isn't throughput. The key point is **writing a
multi-step process that's safe under retry and interruption as sequential code, with no
separate orchestration layer — no saga orchestrator, no coordination state, no scheduler, no
outbox.** What a web setup usually assembles from outside infrastructure — "save the
progress point, coordinate the next step, resume a stalled task" — collapses into a single
event stream. An idempotency key handles duplicate clicks, an expected version handles
periods when the previous owner is still present, and an explicit resume command handles
stalled orders. If the read model breaks, it can be rebuilt by replaying the events. The outbox has not
disappeared here: **the application's event store does its job.** The Framework does not commit an application's DB write and
a message send as one unit.

- Paired chapters: [Spot](21-spot.en.md), [12-operations](12-operations.en.md)
- Scenario: [ShoppingMall](../../../common/sample/event/shoppingmall.en.md) · payload JSON
- Event sourcing itself isn't a framework feature — it's a shape the application builds on
  top of a Spot.
- Reading along: [Reading Along: ShoppingMall](54-shoppingmall.en.md) — the sample's code in flow order

## 8. GameQuest — Building a Quest Progression System

This sample gathers per-player gameplay events and has **the server** determine quest
progress and completion. Letting the client say "I finished the quest, give me the reward"
invites cheating, so all progress and reward decisions happen inside the `PlayerId` owner Spot. One
owner processes the same player's events in order, and progress is pushed to the connection
through a projection.

<iframe class="zlink-diagram" src="/common/diagrams/14-gamequest-en.html" title="GameQuest sample topology" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/14-gamequest-en.html" target="_blank">↗ View larger</a></p>

Placed next to ShoppingMall, the decision criteria become clear. Game progress has
resynchronization as a safety valve, so **it accepts possible data loss in exchange for
real-time responsiveness.** That's why it doesn't have zero-loss mechanisms like blocking the previous
owner or requiring an explicit resume — a gap is absorbed by snapshot-based correction
instead. Anything that genuinely needs zero loss, like an actual currency payout, is split
into a separate tier.

- Paired chapters: [Spot](21-spot.en.md), [Session and Actor](24-actor-session.en.md)
- Scenario: [GameQuest](../../../common/sample/event/gamequest.en.md) · payload JSON
- Reading along: [Reading Along: GameQuest](55-gamequest.en.md) — the sample's code in flow order

## 9. ZoneWorld — Building a Zone-Sharded MMORPG and Ops Control

> ZoneWorld is a common sample implemented by all five framework languages. Each implementation
> follows this chapter and the common scenario for topology, actor relocation, operations
> fanout, and browser verification.

The world is divided into zones managed across several `ZoneNode`s. The Location Store and
the framework determine which node owns each zone. When a player crosses a
boundary, their actor joins the adjacent zone Spot, and if the owner differs, relocation
happens — but the client connection stays intact. A bot actor with no bound session makes
the same boundary crossing on a Spot timer.

<iframe class="zlink-diagram" src="/common/diagrams/14-zoneworld-en.html" title="ZoneWorld sample topology" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/14-zoneworld-en.html" target="_blank">↗ View larger</a></p>

This sample's teaching point is that **"doing something across multiple nodes" calls for a
different surface depending on the situation.**

| What you're trying to do | Surface used |
| --- | --- |
| See which nodes are registered/connected | runtime event — a change notification, not a request; a terminated node has no target to request from |
| Announce to every node | classic fanout — the publisher never holds a node list |
| Switch a specific node into maintenance mode | desired state + fanout — each node applies only the state associated with its own `NodeId` |
| Send to every player in one zone | zone Spot → its actors → each one's bound session |
| Send to one specific player | that actor → its own bound session |

State near a boundary is delivered by Logical Multicast on a per-adjacent-zone topic. If one
topic were shared by several zones, unrelated players would receive it too, so the topic
name carries both the sending and receiving zone. It's **the only sample with a browser
UI**, so you can watch boundary crossings and maintenance-mode changes in the browser.

- Paired chapters: [Relocation](37-relocation.en.md),
  `11. Monitoring` chapter, [12-operations](12-operations.en.md)
- Scenario: [ZoneWorld](../../../common/sample/zoneworld/README.en.md) · payload JSON
- The server and runner are provided in supported languages and share the business behavior and
  verification criteria. The .NET and Node.js browser smoke tests use the same TypeScript client.
- Reading along: [Reading Along: ZoneWorld](56-zoneworld.en.md) — the sample's code in flow order

## 10. Running It

One runner per sample directory brings up several servers together with a client scenario,
and runs verification too. The runner brings up the Location server container the sample needs
and cleans it up when done, so all you need is `docker`.

=== "C#/.NET"

    ```bash
    # Run one sample
    framework/languages/dotnet/samples/Bingo/run_sample.sh

    ```

=== "C++"

    ```bash
    # Inside the cloned zlink-cpp-examples/samples/. bootstrap.cmake installs the framework from the
    # published packages and configures the samples into build/ (inside the repository:
    # framework/languages/cpp/samples/).
    cmake -P bootstrap.cmake
    cmake --build build --parallel

    # Run one sample
    ./Bingo/run_sample.sh
    ```


=== "Java"

    ```bash
    # The java and kotlin samples sit under one sample root, split by language directory.
    framework/languages/java/samples/java/TicTacToe/run_sample.sh
    ```

=== "Kotlin"

    ```bash
    framework/languages/java/samples/kotlin/TicTacToe/run_sample.sh
    ```

=== "Node/TypeScript"

    ```bash
    # Once per sample, install its dependencies first
    cd framework/languages/node/samples/Bingo.Ts && npm install && cd -

    # Run one sample
    framework/languages/node/samples/Bingo.Ts/run_sample.sh

    ```

Run samples one at a time by invoking each sample's script from that language's sample root. ZoneWorld and its
browser UI work the same way: invoke `ZoneWorld/run_sample.sh` from that language's sample
root. Why no runner walks several samples is settled by
[the common sample](../../../common/sample/README.en.md).

## 11. Related Documents

- Each sample's language-neutral scenario and verification criteria:
  [Common sample](../../../common/sample/README.en.md)
- Per-language sample directory layout: the `README` at each language's sample root
- Per-feature usage: [Channel Messaging](20-channel-messaging.en.md) through
  [12-operations](12-operations.en.md)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>
