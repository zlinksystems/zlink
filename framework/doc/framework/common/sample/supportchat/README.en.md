# SupportChat Sample Scenario

[Sample List](../README.en.md)

> While a customer and an agent talk in the same Conversation Spot, SupportChat shows that the
> Framework provides session binding, multi-actor relay, and Spot lifecycle so the Application can
> focus on message ordering, agent assignment, idle timeout, and reconnect policy.

## 1. Purpose And Scope

This sample covers the minimal support flow where a customer starts a conversation, an agent gets
assigned, and messages are exchanged. The customer and the agent each connect to a Session STREAM.
After authentication, Session binds a customer identity actor or an agent roster actor to the
current session. An agent can participate in multiple conversations at once, binding an additional
actor per conversation to the same session.

The Framework's responsibility is global Actor/Spot routing, User Spot creation, actor membership
lifecycle, STREAM binding, and bound push. The Application owns the authentication result, agent
capacity, Conversation state, MessageSeq, typing, and idle/close policy. The API is responsible for
token validation and orchestrating Conversation Spot creation.

At start, a token, customer identity, and agent roster are assumed to already be prepared. The scope
runs from the customer's `OpenConversationReq` through agent join, greeting, customer reply, idle
close, and reconnect verification. The following are excluded.

- Escalation, file attachments, read receipts, search, and bot replies
- A message history store and full-text search
- A real authentication provider and an external ticket system
- Automatic crash failover after a Ready owner failure
- Planned relocation of Actors and the Conversation Spot
- UI design and agent-assignment optimization

When there's no agent available, the result isn't an error — it returns WaitingForAgent. After the
idle timeout, it goes through WaitingForClose and becomes Closed.

## 2. Requirements

### 2.1 Functional Requirements

- The Customer and Agent each authenticate over one STREAM connection.
- When the Agent sends `SetAgentAvailableReq(true)`, they become assignable within their capacity.
- When the Customer sends `OpenConversationReq`, a ConversationId is issued and the customer joins.
- If an assignable Agent exists, `ConversationAssignedNotify` is delivered and the Agent sends
  `JoinConversationReq`.
- Once the Agent's join completes via membership commit, both clients receive
  `ParticipantJoinedNotify` and the status becomes Active.
- One Agent participates in two conversations at once, and the MessageSeq and status of each room
  stay separate.
- Chat messages are request/reply; typing is a one-way send.
- Idle and explicit close each deliver a terminal result to both clients.
- After reconnecting, the same actor and Conversation state are looked up and pushes arrive on the
  new session.

### 2.2 Operational And Quality Requirements

| Category | Requirement | Owner |
|---|---|---|
| State ownership | A conversation's participant, message sequence, typing, and close state change within one Spot turn. | Sample domain + Spot |
| Multi-room | The agent roster actor and the conversation actor are separated, and capacity is managed separately. | Application |
| Routing | The packet's Actor slot decides which Actor a per-room packet is for — the Agent sends through that room's Actor handle. ConversationId isn't used as a transport route in metadata or payload. | Session application |
| Request completion | A chat response means acceptance, validation, and MessageSeq confirmation — it doesn't mean the counterpart read it. | Sample contract |
| Typing | Normal completion of a typing send is source-local admission and doesn't guarantee the counterpart received it. | Framework contract |
| Reconnect | Existing actor state is kept, and the new stream binding is used. | Framework contract |
| Failure | A Ready owner failure is not automatic replacement, and the operation becomes Unavailable. | Framework contract |
| Verification | The client directly asserts the response, push, state, and errors. | Sample self-check |

## 3. System Configuration And Topology

The base topology only expresses the placement of Client and server components and their
structural connections. The Location Store is placed in the resource table, and the time order of
authentication/assignment/typing belongs to the §7 sequence diagrams.

<iframe class="zlink-diagram" src="/common/diagrams/sample-supportchat-topology-en.html" title="System Configuration And Topology" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-supportchat-topology-en.html" target="_blank">↗ View larger</a></p>

- Only Session provides the client-facing STREAM endpoint.
- Api handles token validation and the Spot-creation request.
- Support provides the `SupportEntrySpot`, `ConversationSpot`, the customer actor, the agent roster
  actor, and the conversation actor.
- Session and Api are object clients, and Support provides object-server capability. No separate
  peer is created between the two object clients.
- `supportchat.api` is an independent ClientServer for API request/reply. Channel Server membership
  isn't mixed into the object RouteMesh.
- The Location Store manages peer discovery, Actor/Spot authority, and generation. The Session
  binding route is kept by the Session owner.

| Resource | Responsibility | Preparation |
|---|---|---|
| Location Store | Peer discovery and the current Actor/Spot owner | Location server container, per run |
| Agent roster directory | Availability and capacity | Support application store |
| Session binding | The current stream route and binding token | Framework session owner |
| Conversation state | Domain aggregate | Owned by ConversationSpot |

## 4. Roles And Responsibilities

| Role | Count | Responsibility | Separation Reason And Ownership |
|---|---:|---|---|
| Customer Client | 1 per scenario | Authentication, starting a conversation, messages, typing, close, and reconnect | Doesn't directly choose internal actors or Spots. |
| Agent Client | 1 | Registering availability, joining multiple rooms, messages, and reconnect | Uses the roster and per-room actors on one session. |
| Session | 1+ | STREAM, authentication packets, actor binding, and relay to the packet's Actor | Separates transport lifetime from support rules. |
| Api | 1+ | Token validation and requesting Conversation Spot creation | Doesn't directly own the client stream. |
| Support | 1+ | The actor factory, Entry Spot, Conversation Spot, and notification adapter | The execution owner of the conversation domain. |
| SupportEntrySpot | 1 per Support | Initial admission and disconnect lifecycle for customer/agent actors | Connects to the roster actor's availability lifetime. |
| ConversationSpot | 1 per ConversationId | Participant, MessageSeq, typing, idle, and close | The single state owner of one conversation. |

An agent has one roster actor at the SupportEntrySpot and a conversation actor per ConversationSpot.
Since one actor can only hold membership in one Spot at a time, handling multiple rooms means
separating the actor per room. The Customer doesn't create a separate conversation actor — it uses
the customer identity actor as the ConversationSpot participant.

Every identity, roster, and conversation Actor factory registered by Support, and the Conversation
Spot factory, selects `DisableRelocation`. Planned relocation isn't a completion criterion.

## 5. Framework Elements Used And Why

| Behavior Needed | Element Chosen | Reason And Contract Basis |
|---|---|---|
| Connect the client connection to an actor. | STREAM session binding | Delivers server push through the current binding route. [STREAM session](../../spec/server/04-session/01-stream-session.en.md) |
| Prepare the identity actor. | Actor GetOrCreate | Reuses the existing actor by its stable ActorId and type. [Interaction Model §2.1](../../spec/server/00-foundation/04-interaction-model.en.md#2-the-public-interface-that-starts-an-interaction) |
| Create the logical address of a new conversation. | User Spot manager Create | The Framework issues the global SpotId and selects the owner. [Framework API](../../spec/server/00-foundation/06-framework-api.en.md) |
| Join an actor to the ConversationSpot. | Public actor join | Doesn't send the ActorRef or owner NodeRid as application payload. [Spot/Actor membership](../../spec/server/03-spot-actor/05-spot-actor-membership.en.md) |
| Change conversation state in order. | Spot turn | Changes the domain aggregate's mutable state within one execution gate. [Async execution policy](../../spec/server/01-execution/README.en.md) |
| Relay to the packet's Actor. | The dispatch context's bound Actor | Session relays to the bound Actor named by the packet's Actor slot without decoding the payload. [Session-Actor dispatch](../../spec/server/04-session/02-session-actor-binding.en.md) |
| Express an owner failure. | Failure/failover policy | A Ready owner failure is not automatic replacement. [Failure policy](../../spec/server/05-location-relocation/06-failure-failover-policy.en.md#42-an-existing-actor-and-spot) |

Session doesn't directly cache the binding token or the current ActorRef. It uses the exact
ActorRef from the GetOrCreate result only for that same bind operation. If the same ActorId is
recreated after an Actor destroy, the existing binding ends, so an explicit bind is required.

## 6. Message Contract

SupportChat uses a typed JSON codec. The declarations below are the wire structure that
language-specific classes, records, and type aliases must share. Authentication and
`JoinConversationReq` are binding packets that a Session handler receives itself. Every other packet
is relayed — to the bound Actor named by its Actor slot, or without a slot to this connection's
identity Actor (the Customer identity, the Agent roster).

### 6.1 Authentication And Starting A Conversation

```text
message AuthenticateReq {
  accessToken: string
}

message AuthenticateRes {
  actorId: string
  displayName: string
  role: SupportRole
}

message AuthenticateUserReq {
  accessToken: string
}

message AuthenticateUserRes {
  accepted: bool
  actorId?: string | null
  displayName?: string | null
  role?: SupportRole | null
  reason?: string | null
}

message OpenConversationApiReq {
  customerActorId: string
  customerDisplayName: string
  subject: string
}

message OpenConversationApiRes {
  state: ConversationState
}

message ConversationCreateReq {
  customerActorId: string
  customerDisplayName: string
  subject: string
  createdAtUnixMs: int64
}

message ConversationCreateRes {
  state: ConversationState
}
```

`OpenConversationApiReq` and `ConversationCreateReq` are server-to-server request/reply. The
Framework-issued SpotId is used as the ConversationId, and the owner location and ActorRef are not
put into the response.

### 6.2 Conversation Requests And One-Way Sends

```text
message OpenConversationReq {
  subject: string
}

message OpenConversationRes {
  conversationId: string
  state: ConversationState
}

message SetAgentAvailableReq {
  isAvailable: bool
}

message SetAgentAvailableRes {
  isAvailable: bool
}

message JoinConversationReq {
  conversationId: string
  participantId: string
  role: SupportRole
  displayName: string
}

message JoinConversationRes {
  scheduled: bool
  actorId: string
  state: ConversationState
}

message JoinConversationFailedNotify {
  conversationId: string
  error: string
}

message SendChatMessageReq {
  text: string
}

message SendChatMessageRes {
  message: ChatMessage
  state: ConversationState
}

message SetTypingMsg {
  isTyping: bool
}

message CloseConversationReq {
  reason?: string | null
}

message CloseConversationRes {
  state: ConversationState
}
```

`JoinConversationReq` is sent at the connection level, without an Actor slot. For an Agent, the
Session handler gets or creates that room's conversation Actor from `conversationId`, binds it to
this connection, and relays the join to it; for a Customer it relays to the identity Actor. `JoinConversationRes.actorId` is the Actor that handles
that room on this connection (the Agent's per-room conversation Actor, the Customer's identity
Actor), and the client finds the Actor handle by this value and sends that room's
`SendChatMessageReq`, `SetTypingMsg`, and `CloseConversationReq` through it. A Customer with a single
Actor may send at the connection level without the handle and reaches the same Actor. participantId,
role, and displayName are values needed for the actor join; on reconnect, if membership already exists,
it returns the current state with `scheduled=false`.

`SetTypingMsg` is a one-way send with no response. After source-local admission, it doesn't
guarantee the target handler or the counterpart received it. A chat message is request/reply
because the server-assigned MessageSeq and acceptance errors must be confirmed.

### 6.3 Push And State

```text
message ParticipantJoinedNotify {
  conversationId: string
  actorId: string
  role: SupportRole
  state: ConversationState
}

message ConversationAssignedNotify {
  conversationId: string
  state: ConversationState
}

message ChatMessageNotify {
  conversationId: string
  message: ChatMessage
  state: ConversationState
}

message TypingChangedNotify {
  conversationId: string
  actorId: string
  isTyping: bool
  state: ConversationState
}

message ConversationIdleNotify {
  conversationId: string
  state: ConversationState
}

message ConversationClosedNotify {
  conversationId: string
  state: ConversationState
}

message ConversationState {
  conversationId: string
  subject: string
  status: ConversationStatus
  customerActorId: string
  agentActorId?: string | null
  lastMessageSeq: uint64
  lastMessageAtUnixMs?: int64 | null
  idleDeadlineUnixMs?: int64 | null
}

message ChatMessage {
  conversationId: string
  messageSeq: uint64
  senderActorId: string
  text: string
  sentAtUnixMs: int64
}

enum SupportRole {
  Customer
  Agent
}

enum ConversationStatus {
  WaitingForAgent
  Active
  WaitingForClose
  Closed
}
```

The ActorId in `ParticipantJoinedNotify` and `ConversationAssignedNotify` is the agent's identity
actor id, not the agent's conversation actor id — because the client must identify a participant
per person.

## 7. Business Flow

### 7.1 Authentication, Conversation Creation, And Agent Join

The starting state is that Session, Api, and Support readiness is complete, and the Agent roster is
either empty or has capacity. When the Customer opens a conversation, Support creates a new
Conversation Spot and joins the customer actor. If no Agent is assignable, it waits at
WaitingForAgent.

<iframe class="zlink-diagram" src="/common/diagrams/sample-supportchat-auth-join-en.html" title="Authentication, Conversation Creation, And Agent Join" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-supportchat-auth-join-en.html" target="_blank">↗ View larger</a></p>

`scheduled=true` means the join was scheduled, not that membership commit is complete. Agent join
should only be judged complete once both clients confirm the Active `ParticipantJoinedNotify`.

### 7.2 Chat And Typing

When the Agent sends a greeting, ConversationSpot assigns MessageSeq 1 and sends
`SendChatMessageRes` to the Agent and `ChatMessageNotify` to the Customer. The Customer's reply
becomes MessageSeq 2 and follows the same flow in the opposite direction. For `SetTypingMsg`, the
effect is confirmed once `TypingChangedNotify` arrives at the counterpart, and it doesn't wait for a
response to the requester.

<iframe class="zlink-diagram" src="/common/diagrams/sample-supportchat-chat-typing-en.html" title="Chat And Typing" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-supportchat-chat-typing-en.html" target="_blank">↗ View larger</a></p>

A chat response means acceptance, validation, and MessageSeq confirmation, but it doesn't mean the
counterpart read it. A `SendChatMessageReq` in the Closed state is an Application callback
rejection and returns a typed `Rejected` error response, and a `SetTypingMsg` in the Closed state
is silently ignored. This domain rejection is distinct from the Framework `ErrorKind` values used
for transport, route, and protocol failures.

### 7.3 Idle, Close, And Reconnect

After the domain idle deadline passes since the last message, ConversationSpot transitions to
WaitingForClose and sends `ConversationIdleNotify` to both sides. If a message arrives within the
grace timeout, it returns to Active; otherwise it sends Closed and `ConversationClosedNotify`. An
explicit close transitions directly to Closed.

Preparation and reconnect assertions across several processes can take longer than the domain
idle deadline. In that case, the runner may send a normal typed `SendChatMessageReq` before the
idle assertion and verify its response and new `MessageSeq` to renew valid application traffic.
This message is not a heartbeat or transport keepalive; a control packet, arbitrary sleep, or log
line must not replace it. The actual idle and grace behavior is checked with a separate bounded
wait.

<iframe class="zlink-diagram" src="/common/diagrams/sample-supportchat-idle-close-en.html" title="Idle, Close, And Reconnect" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-supportchat-idle-close-en.html" target="_blank">↗ View larger</a></p>

Reconnecting doesn't recreate the actor or the Conversation state. The Agent re-binds the roster
actor, sends `SetAgentAvailableReq(true)`, and then sends `JoinConversationReq` for each
conversation that was open. It finds each room's Actor handle again from the rejoin's
`JoinConversationRes.actorId`, and Session relays by the packet's Actor slot.

## 8. Implementation Structure

Every supported language places `Client`, `Shared`, and `Server` in the same order, and implements
the logical components below with the same responsibilities. Session owns only the stream and
binding, Api owns only the authentication/creation edge, and Support owns only the conversation
state. Merging this boundary makes the reconnect and idle flows incomparable across per-language
samples.

<iframe class="zlink-diagram" src="/common/diagrams/sample-supportchat-structure-en.html" title="Implementation Structure — Client · Shared · Server" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/sample-supportchat-structure-en.html" target="_blank">↗ View larger</a></p>

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=Math.max(d.body?d.body.scrollHeight:0,d.documentElement?d.documentElement.scrollHeight:0);if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>

| Logical Component | Responsibility Kept In Every Language | Dependency Direction And Forbidden Boundary |
|---|---|---|
| `Client/Program` | Composes the customer/agent connector and scenario execution entry point. | Doesn't create a Session binding token or a Support private type. |
| `Client/CustomerScenario` | Runs authentication, open, message, typing, close, and reconnect assertions. | Doesn't directly choose a ConversationSpot or binding token. |
| `Client/AgentScenario` | Runs availability, multi-conversation join, message, and reconnect assertions. | Doesn't directly modify the roster store. |
| `Shared/Configuration` | Fixes role, Mesh/Channel, timeout, and the smoke marker. | Doesn't put an ActorRef or binding token into the wire payload. |
| `Shared/JSON Contracts` | Owns the wire semantics of auth, conversation, chat, typing, and notify. | Doesn't treat a language-specific class/record as the common contract. |
| `Server/Session/Application` | Handles binding packets (authentication, join) and relays the rest to the packet's Actor. | Doesn't interpret domain payload beyond binding packets, or MessageSeq. |
| `Server/Session/Infrastructure` | Wires the STREAM, packet handler, actor relay, and push adapter. | Doesn't own conversation state. |
| `Server/Api/Application` | Coordinates token validation and the Conversation Spot creation request. | Doesn't manage session lifecycle or conversation transitions. |
| `Server/Api/Infrastructure` | Wires the API handler and the Support client. | Doesn't turn a private route, ActorRef, or owner NodeRid into payload. |
| `Server/Support/Domain` | Computes participant, MessageSeq, typing, and idle/close transitions. | Doesn't reference Zlink types, the stream connector, store clients, or a logger. |
| `Server/Support/Application` | Coordinates agent assignment, command order, and push mapping of domain events. | Doesn't store the session binding token. |
| `Server/Support/Infrastructure` | Wires the Entry Spot, Conversation Spot, actor, and timer adapter. | Doesn't use raw frames or a per-message codec registry. |

Domain Conversation owns participant, MessageSeq, typing, and idle/close transitions.
AgentAssignmentService only judges the roster actor's capacity. The Session adapter only handles
binding packets and Actor-slot relay and doesn't interpret any other domain payload. The ConversationSpot adapter
converts timer callbacks and typed requests into domain operations, and the notification publisher
maps domain events to bound-session pushes.

Language-specific implementations don't merge Session/Api/Support into one server module, nor do
they duplicate Conversation state into Session. The same logical component can live in one file, but
the component and its dependency direction must be findable from the package/namespace/module name.
What can differ per language is host/DI configuration, async expression, and the stream connector
wrapper — Actor separation, MessageSeq, timer transitions, and self-check order must match the
common document.

.NET attributes, Java/Kotlin annotations, and Node.js decorators auto-register handlers through
declarative metadata scanning. C++ has no runtime reflection scanner, so it explicitly registers the
same handler set using compile-time types and a public builder. This difference only applies to the
registration method and doesn't change the message or processing responsibility.

## 9. Client Self-Check

1. Confirm the Agent and Customer complete `AuthenticateReq`/`Res`.
2. Confirm the Agent's `SetAgentAvailableReq(true)` and its response.
3. Confirm the Customer sends `OpenConversationReq` and gets either WaitingForAgent or an
   assignment result.
4. Confirm the Agent receives `ConversationAssignedNotify`, sends
   `JoinConversationReq(conversationId)`, gets `scheduled=true`, and finds that room's Actor handle
   from `JoinConversationRes.actorId`.
5. Confirm both sides receive an Active `ParticipantJoinedNotify` with the same Subject.
6. Confirm the same Agent joins a second customer conversation, sends through each room's Actor
   handle, tells rooms apart by the Actor ID of received pushes, and that the two rooms'
   ConversationId, MessageSeq, and state don't get mixed up.
7. Confirm the Agent greeting's `SendChatMessageRes(MessageSeq=1)` and the Customer's
   `ChatMessageNotify`.
8. Confirm the Customer reply's MessageSeq=2 and the Agent's notify.
9. Confirm `SetTypingMsg` produces `TypingChangedNotify` for the counterpart and that the requester
   receives no response.
10. After reconnecting, confirm the customer gets `JoinConversationRes(scheduled=false)` and the
    existing state, and confirm the agent re-registers availability and rejoins each room.
11. Confirm that sending a message within the grace period after the idle notify returns to Active,
    and that exceeding the period delivers a Closed notify to both sides.
12. Confirm that `SendChatMessageReq` and `CloseConversationReq` on a Closed conversation return a
    typed `Rejected` error response from the Application callback rejection, and that
    `SetTypingMsg` is ignored.
13. Confirm that `OpenConversationReq` with no Agent present isn't an error and stays at
    WaitingForAgent.
14. Confirm that owner NodeRid, ActorRef, and the session route aren't included in the response or
    push.

Finish step 6, including the second conversation's open, join, and chat, before the first
conversation's idle deadline starts. If the first conversation stays quiet while the second one is
checked, a slow environment closes the first one as idle in the meantime. When checks after the
deadline has started can take long, refresh it with `SendChatMessageReq` as §7.3 describes.

Push waits use the stream connector's public wait interface and a bounded timeout. Sleep and
specific log lines are not used as success criteria.

## 10. Smoke Run

1. Prepare a per-run Location Store and Agent roster store.
2. Start Api and Support and confirm public readiness.
3. Start Session and confirm STREAM readiness.
4. Run the Agent and Customer clients through the authentication, assignment, multi-room, chat,
   typing, reconnect, idle, and close scenarios.
5. Check Application evidence and the completion marker.
6. On both success and failure, clean up the per-run resources.

```text
supportchat=completed
```

The per-language runner checks every piece of evidence fixed by §10.1 together with the common
completion marker above.

### 10.1 Evidence the Runner Confirms

The runner matches the strings in the tables below verbatim. These strings are not a per-language
choice. All five implementations emit the same string the same number of times; changing the
wording means changing this table first. Node names are fixed as `api`, `session`, and `support`.

**Evidence must be a string the sample owns.** Lines the framework prints — runtime readiness logs,
the message-flow tracer, structured-trace projections, process startup boilerplate — are not success
criteria. They change for framework reasons, and when they do, the sample runner breaks silently.

Readiness is confirmed before the clients run.

| Fact confirmed | Log | Emitting node |
| --- | --- | --- |
| The public endpoint is open | `supportchat-ready kind=public node=<NodeId>` | `api`, `support` |
| The STREAM endpoint is open | `supportchat-ready kind=stream node=session` | `session` |
| A route to the Support spot mesh is available | `supportchat-ready kind=spot-route node=<NodeId> mesh=<MeshName>` | `api`, `session` |

**Do not start the clients on the strength of an open endpoint alone.** `kind=public` and
`kind=stream` prove only that the endpoint is listening — if `api` or `session` has not yet
acquired a route to the Support spot mesh at that moment, the first conversation request dies.
The third row covers that window. Without it, an implementation whose routes converge quickly
passes by luck while a slower one fails, and papering over that difference with a fixed sleep is
exactly what §10 forbids.

Server evidence is confirmed after the client scenario finishes.

| Fact confirmed | Log | Exact count |
| --- | --- | --- |
| A conversation was created | `supportchat-conversation created conversation=<ConversationId>` | at least 1 |
| An agent joined the conversation | `supportchat-conversation agent-joined conversation=<ConversationId> agent=<AgentId>` | at least 1 |
| The status changed | `supportchat-conversation status=<Status> conversation=<ConversationId>` | at least 1 each for `WaitingForAgent`, `Active`, `WaitingForClose`, `Closed` |

**Status rows are counted across the `api` and `support` logs together.** Which node emits which
status is not a confirmed fact — pinning it in the runner breaks silently when ownership of a
transition moves, and it is how a `.sh` and a `.ps1` end up reading different files for the same
fact.

There are two completion markers, both printed by the client.

| Marker | Meaning |
| --- | --- |
| `supportchat=completed` | the whole §9 client self-check passed |
| `supportchat-closed-typing-ignore=verified` | typing and close requests after Closed were ignored |

The second marker has exactly the spelling above. Do not use a variant with a space instead of the
hyphen, such as `supportchat closed-typing-ignore=verified`. **The runner confirms both markers
directly** — a client process exit code or a browser verdict does not stand in for them.

#### Print a marker where the fact happened

**Do not print several markers unconditionally in one block at the end of a scenario.** If anything
upstream throws, not one line is printed, and the runner has already failed on the client's exit
code before it looks. A check for several markers then becomes **the same "the process exited 0"
fact confirmed several times**, unable to distinguish which fact actually occurred. Print each
marker at the point where its fact holds.

#### The self-check must travel the real path

A server-side self-check does not produce its result through an **in-process-only path that builds
domain objects directly**. A result that never passed through the Actor Spot, the Session relay, and
the wire codec does not verify what this sample exists to verify — it is no different from returning
pre-written `…=verified` strings. The real stream scenario already exercises the same facts.

Log waits poll every `100 ms` for at most `300` attempts. This budget applies to readiness and to
evidence alike, and **`.sh` and `.ps1` use the same value.** A single-shot check with no retry is
not allowed. All five languages ship both a `.sh` and a `.ps1`.

Once every row passes, the runner prints `supportchat-placement=completed` last. If any row fails,
it does not print this marker.

## 11. Completion Criteria

- Every supported language implements the same JSON declarations, Actor-slot relay rules, and state
  transitions.
- The topology expresses only the Client and server components and their structural connections.
- One conversation's state and MessageSeq change within a single ConversationSpot.
- One agent's roster actor and conversation actor are separated, and multi-room within a capacity
  range is confirmed.
- Chat messages are handled as request/reply, and typing as a one-way `SetTypingMsg`.
- After reconnecting, the actor and state are kept and pushes are delivered on the new binding.
- Idle, explicit close, and the error/ignore rules after Closed are confirmed by the client
  self-check.
- Only the Framework public API and the typed JSON codec are used, with no private runtime, raw
  frames, or sample-only routing helpers added.
- A Ready owner failure is not shown as crash failover, and the Unavailable boundary is kept.
- The runner performs build, readiness, self-check, and cleanup, and passes every row of the §10.1
  table down to the string and the count.
