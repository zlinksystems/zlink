---
title: "Session and Actor Binding"
---

# Session and Actor Binding

[Session topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 01. STREAM Server Session](01-stream-session.en.md)

> This document defines the typed dispatch, binding, owner handoff, and
> execution order connecting a STREAM session and the Actor runtime. It
> describes the responsibility boundaries of the Application, Runtime, Actor
> owner, and relocation runtime, and the normal flow and failure rules, as
> the contract a caller depends on, and also includes the
> execution-engine structure and swap order that satisfy that contract as
> implementation rules every language runtime must follow.

## 1. Session–Actor Binding Overview

When a Session binds an Actor, the app’s default request timeout starts at bind entry. Only the time remaining after owner lookup is passed to native bind. If lookup exhausts the budget, the operation fails with DeadlineExceeded without submitting native bind.

The application only uses the session object, `ActorRef`, typed
payload/reply, and the bound-session API. It doesn't directly assemble or
hold Node RID, STREAM transport handle, raw relay envelope, request
sequence, [AuthorityOwnerGeneration](../00-foundation/02-glossary.en.md#authorityownergeneration),
or endpoint.

This document calls the number that distinguishes different incarnations of the same
Actor [ObjectGeneration](../00-foundation/02-glossary.en.md#objectgeneration); it stays
the same when an Actor relocates to another node as long as it's the same
incarnation, and once an Actor is destroyed, an incarnation created later under the
same ActorId gets a new value that invalidates the previous binding. The logical
instance an Actor belongs to is called a
[Spot](../00-foundation/02-glossary.en.md#spot), and different Actors aren't
serialized into a session's execution context, so that processing a packet from
one client doesn't hold that whole Spot. Execution order between Actors is determined by
the Actor model's execution mode. The current owner location of a Spot and an
Actor is kept by the [Location Store](../00-foundation/02-glossary.en.md#location-store)
so multiple nodes can check it together; as shown below, this document's binding
doesn't re-query that store on every message.

The overall flow has the following five steps.

1. A session callback authenticates the client and decides the domain Actor
   identity and type.
2. Using the global ActorId, it looks up an `ActorRef` that's finished creation and
   initialization and so can receive messages —
   [Ready](../00-foundation/02-glossary.en.md#ready) — or explicitly creates an Actor
   according to application policy.
3. It binds the session and Actor via a
   [binding token](../00-foundation/02-glossary.en.md#binding-token).
4. The session handler submits typed payload to the current Actor route.
5. The Actor handler returns a typed reply, or sends a one-way push to the
   current bound session.

| Question to check | Contract |
|---|---|
| How many Actors can one session bind | It can bind multiple Actors. |
| How many sessions can one Actor be bound to at once | One. Once a new binding is confirmed, the previous binding is invalidated. |
| How Actor location is found for each message | Uses the route confirmed at bind time. The Location Store isn't re-queried when relaying. |
| [Route and location after an Actor moves to another node](../00-foundation/02-glossary.en.md#binding-route-ack) | After a relocation commit, the framework updates the Actor route and bound-session current Actor location snapshot kept in the session to the target. `ActorId`/`ObjectGeneration` are kept. |
| How an Actor can learn a connection dropped | The framework automatically notifies every Actor in the current binding snapshot. |

## 2. Roles and Responsibilities

| Party | Responsibility |
|---|---|
| Application | Decides the domain identity in the session callback and binds an `ActorRef`. Doesn't directly build a [binding route](../00-foundation/02-glossary.en.md#binding-route) (the Actor delivery path a session owner keeps), a Location row, or a global proxy between sessions. |
| Session owner | Keeps the binding token, route, and generation, and performs relay, rebind, disconnect, and the route switch during relocation. |
| Actor owner | Validates bind/rebind requests, registers the binding generation, and keeps exactly one current binding. |
| Relocation runtime | Chooses the target for Actor/Spot moves, decides readiness, and accesses the Location Store. Only requests seal installation and route application from the Session owner. |

Validating the same value twice can produce a different result per language,
depending on when the value changes during a retry. `SessionBindingAggregate`
is the name for the collection of Session-side validation that handles
physical Session identity, binding generation, `ActorId`/`ObjectGeneration`,
relocation identity, and route change in one serial execution span. This
aggregate doesn't select a relocation target, doesn't read or write the
Location Store, and doesn't revalidate Actor authority. Validation
responsibility is placed once per boundary, as follows.
[Message Follow](../00-foundation/02-glossary.en.md#message-follow), named in the table
below, is the action of forwarding, on behalf of the new owner, a message that
arrives at the previous owner after a relocation; this boundary doesn't revalidate
it either.

| Boundary | Value validated once | Where it isn't revalidated |
|---|---|---|
| Transport ingress | Authenticated peer RID/node generation, frame shape | Target queue, Session owner |
| Target handoff (relocation) | Source owner fence, target fence, Store version, complete-relay and cutover verification in [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover) | Source, Message Follow, Session owner |
| Session owner (`SessionBindingAggregate`) | Physical Session identity/SessionRid, binding generation and the `ActorId`/`ObjectGeneration` it points to, relocation identity | Actor Join, host relocation, Message Follow, route cache |

## 3. Startup Conditions

`EnableActorDispatch()` doesn't take a
[`MeshName`](../00-foundation/02-glossary.en.md#meshname), the name identifying one of
several physical connection groups; it enables global object dispatch capability. Startup confirms that the same process has at least one Object `Client` or
`Server` role and a Location Store configured.

Having multiple Meshes configured isn't an error. Global ActorId authority
finds the current Mesh and owner. A MeshNode isn't needed if a STREAM-only
node doesn't use Actor dispatch.

| Condition | Result |
|---|---|
| There's no Object `Client`/`Server` role. | Fails startup as a configuration error. |
| There's no Location Store. | Fails startup as a configuration error. |
| A handler with the same packet key was registered twice. | Fails startup as a configuration error. |

If object role is `None` or there's no Location Store, Actor dispatch
enablement is rejected at startup. It doesn't provide a hidden same-process
Actor [authority](../00-foundation/02-glossary.en.md#authority) or local-only binding
meaning.

## 4. What Binding Connects and What It Stores

A binding is a runtime relationship linking the following values.

- The bound `ActorRef`'s `ActorId` and `ObjectGeneration`
- The current `AuthorityOwnerGeneration` and
  [OwnerLeaseGeneration](../00-foundation/02-glossary.en.md#ownerleasegeneration)
- [STREAM session](../00-foundation/02-glossary.en.md#stream-session) identity
- Binding generation and token. Binding generation distinguishes the order
  in which a binding was replaced within the same session owner lifecycle.

One Actor has only one session binding at a time. One session can bind
multiple Actors, so a session keeps its binding and route separately per
Actor.

An Actor direct send/request targets the current Ready Actor a global
ActorId points to, but a Session relay first checks the current binding
token. Destroying an Actor also ends that incarnation's binding. Even if a
new incarnation is later created under the same ActorId, the previous
binding token doesn't become valid again. A late-arriving
relay/unbind/disconnect is rejected not because `ObjectGeneration` is
compared against the application message target, but because it's a
terminated or replaced binding identity. The application must start a new
bind with the new `ActorRef`.

A route and current-location-snapshot update during an Actor relocation that keeps
the same `ObjectGeneration` doesn't create a new binding identity and isn't
a rebind. Once a new `ObjectGeneration` is created under the same ActorId
after Destroy, the previous binding is invalid, so the application must
explicitly bind the new `ActorRef`.

The session owner keeps the following information as one binding per Actor.

| Information | Reason it's used |
|---|---|
| `ActorId`, `ObjectGeneration` | Used to avoid sending to a different Actor re-created under the same ID. |
| `MeshName`, owner `NodeRid` | Used as the address to send relay and disconnect notifications to after bind. |
| `NodeGeneration`, `AuthorityOwnerGeneration`, `OwnerLeaseGeneration` | Verified to avoid sending to a node before restart or a previous owner. |
| Session owner identity (defined below), binding generation and token | Rejects late messages from a previous connection or a replaced binding. |
| [Session sequence](../00-foundation/02-glossary.en.md#session-sequence) | Preserves the order of messages accepted on the same session. |
| Actor slot | A non-zero `u16` address that points at one binding within this STREAM session. Only a new binding is given the next value not yet issued, and a value is never reused within the same session. Binding the current binding of the same physical session again, or obtaining it with `BindOrGet`, keeps its existing slot. When a session that has issued up to `65535` needs a new binding, the bind ends as `InvalidOperation` without changing the existing bindings. |

**The Session owner identity is four values: Node RID, lifecycle generation, owner ID and owner lease generation.**
The owner ID and owner lease generation are the Session owner host's `(OwnerId, LeaseGeneration)`
([Location runtime §3.1](../05-location-relocation/01-location-runtime.en.md#31-distinguishing-whether-the-host-process-restarted)),
the values that node publishes in its MeshNode descriptor. The Actor owner takes them from a descriptor when it accepts the
bind and stores them in the current binding. When the Session owner is another node, it uses the descriptor whose RID and
lifecycle generation match that peer's [peer admission](../00-foundation/02-glossary.en.md#peer-admission) and that passed
the owner-lease check of [Location runtime §4.1](../05-location-relocation/01-location-runtime.en.md#41-validating-a-target-descriptors-owner-lease);
when it is the same node, it uses its own descriptor. Without such a descriptor, the
operation is rejected with `Unavailable`. Commands 42, 51, 54 and 57, which carry this identity, send the stored
values unchanged, and the receiving Session owner compares them exactly with its own current values
(acceptance of the immediately previous generation within the same lifecycle follows [§5](#5-bind-and-relay)). The binding identity
below uses only the Node RID and lifecycle generation of these; the owner ID and owner lease generation are fence values
for commands 42, 51, 54 and 57.

Binding identity uses the session owner Node RID, that node's lifecycle
generation, and an owner-local binding generation together. Comparing
binding generation magnitude is only valid within the same session owner
lifecycle. If a different MeshNode binds, or the session owner restarts, it
can register a new lifecycle identity even if the owner-local counter is
smaller than the previous value.

## 5. Bind and Relay

**Store outage and fence copies.** While the Store can't be reached, keep using both existing
binding-fence copies and the exact-match checks. [Location runtime §5.1](../05-location-relocation/01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin)
decides whether execution continues. If renewal of the same token succeeds, the fence stays the same.
If the Actor owner loses its lease, its Actors are discarded, so do not replace the Actor-side fence
with a new token. When the Session owner confirms a different owner, incarnation, or lifecycle, or a
Location runtime §6.1 release commit, it invalidates the route under Routing §3.2.

**When the Session owner's lease changes, refresh the fence.** A Session is not an object recorded in
the Location Store, so the client connection and binding remain even when the Session owner loses its
lease and claims again with the same `OwnerId`. In this case, refresh the Session fence that the Actor
owner keeps. When the existing Location `PollingInterval` descriptor check shows the Actor owner that
the Session owner's lease token differs from the copy, the Actor owner exact-reads that owner lease.
If the RID and lifecycle are the same, the existing binding manager updates only the copy's lease token
at the execution gate. Manual topology uses the same polling path; do not read the Store per message or
add a timer or wire.

After observing a changed token and before Store validation, submit no new controls with the
old fence. Submit and accept relay and commands 42/51/54/57 after refresh. The Session fence in
these commands carries the Session owner's own owner ID and lease generation. If its current
lease is valid and RID, node lifecycle, owner ID, SessionRid, binding generation, and ActorRef
are unchanged, the Session owner accepts and processes the command as the same binding even
when the fence carries its immediately previous `LeaseGeneration` within the same lifecycle,
and refreshes the copy to its current generation. This compares values within its own lifecycle
without a Store read. Reject a different lifecycle, owner, binding, or any other lease generation
through existing exact-match checks and result classifications. Actor owner values in command
42 follow [§8.3](#83-sealing-an-already-cleaned-binding); command 51's source fence follows the
existing decisions in [§6](#6-rebind-and-replacing-the-previous-connection).
Keep binding generation/token, Actor incarnation, and Session sequence. Add no wire field or
retransmission. Existing binding-fence management owns this refresh.

A STREAM packet is first dispatched to the session's typed handler
registry. The framework resolves the packet's `actor_slot`
([Stream Connector common spec §4.2](../../stream-connector/32-stream-connector.en.md#42-header))
against the current bindings and puts that Actor into the dispatch context —
no slot means no Actor. This resolution happens once, when the packet's handler turn
starts, and its result holds for that turn. The connection established callback completes
before the connection's first packet callback, and the connection closed callback completes
after the packet callbacks already accepted. **A packet whose slot has no current binding when its
handler turn starts is not delivered to the session handler.** A `Request` ends with an `Error` reply on the same sequence
(`InvalidOperation`), recorded as `zlink.dispatch_error` with `surface=stream`,
`message_kind=request`, `outcome=failed`, `reason=stale_target`, `action=reply_error`. A `Send` is
dropped and recorded in message-flow with `surface=stream`, `message_kind=send`,
`outcome=dropped`, `reason=stale_target`
([Message-flow tracing](../06-observability/03-message-flow-tracing.en.md)).
So no Actor in the session handler always means no slot. For a request
delivered to the handler, its `Response` and `Error` are results the session handler produced, and
when the handler produces no terminal reply the existing request timeout rule
applies. The session callback relays to that Actor or chooses another
handling. If the handler
chooses Actor dispatch, the framework preserves the following values in the
internal envelope.

- The original request correlation
- The registered binding generation. The binding token is a handle the
  session owner uses locally to point to the current binding, and isn't
  carried on the record.
- Actor `ObjectGeneration`
- `AuthorityOwnerGeneration`
- `OwnerLeaseGeneration`: distinguishes the current owner host process
  lifecycle.
- Session sequence: indicates the order of messages accepted on the current
  session.

Bind sends one control request using the location of the `ActorRef` the
caller submitted as the initial route. If the Actor and STREAM session are
on different MeshNodes, the session owner sends a
`boundSessionBind(38)` control request to the Actor owner. The Actor owner
checks the Actor `ObjectGeneration`, target `NodeGeneration` (the generation
identifying the target node's process lifecycle), and
`AuthorityOwnerGeneration`, all together, then applies the duplicate-bind decision in §6,
registers the [binding generation](../00-foundation/02-glossary.en.md#binding-generation) of an accepted
request, and returns one success or failure terminal reply. **Authority validation uses only these three values.** The content decision to accept or
reject a duplicate bind is owned by [§6](#6-rebind-and-replacing-the-previous-connection).
When the bind completes, the session owner sends the binding's Actor
slot and `ActorId` to the client as the `$zlink.actor.bound` control packet.
**The session owner submits `$zlink.actor.bound` before the first STREAM
packet that carries that slot, and `$zlink.actor.unbound` after the last
STREAM packet that carries it.** A push and the reply of a relayed request are
instances of that one rule. A binding ends with the replacement in §6, the
tombstone in §7, or an Actor destroy. Binding the same current binding again
keeps its slot by the §4 rule and doesn't send `$zlink.actor.bound` again. The
format of both control packets is owned by
[Stream Connector common spec §4.6](../../stream-connector/32-stream-connector.en.md#46-control-frame).

`OwnerLeaseGeneration` is a value preserved in the envelope, not an
input to the bind admission decision — a bind is never rejected because the
lease copy carried by the caller-side lookup or projection differs from the
Actor owner's current lease. The lease belongs to route-fence
verification ([routing](../03-spot-actor/08-routing.en.md)); using it in bind
admission would turn a derived-copy mismatch into grounds for a stale verdict,
conflicting with the judging-authority principle of §8.1.

**The Actor owner compares a request that passed authority validation with the current binding once
and decides the result.** It compares binding generations only within the same
Session owner lifecycle, as [§4](#4-what-binding-connects-and-what-it-stores)
requires.

| Request compared with the current binding | Result |
|---|---|
| Both the binding identity (§4) and SessionRid are the same. | The current binding stays and the bind succeeds. |
| The first row does not apply, the Session owner Node RID and lifecycle generation are the same, and the requested binding generation is less than or equal to the current one. | The current binding stays and the bind ends with the binding fence stale result of [§12](#12-failure-and-errors) (`Unavailable`). |
| Any other case (no current binding, a larger generation in the same Session owner lifecycle, a different Session owner lifecycle) | With no current binding, register the requested identity. With a different Session current, register it only when the duplicate-bind decision in [§6](#6-rebind-and-replacing-the-previous-connection) accepts it (always accepted without a callback). Resubmission by the same physical Session follows the existing idempotent rule in §6. |

The tail of a successful `boundSessionBind(38)` reply carries the binding
generation and `AuthorityOwnerGeneration` of the binding accepted by this
comparison. A bind succeeds only in the first row or when the requested
identity is registered, so both values equal the requested values.
The Session owner commits the binding with these two values.

Payload going from session to Actor is delivered to the Actor owner as an
`actorSend(24)` or `actorRequest(25)` record including the registered binding generation and
session sequence. Outside a relocation seal, the payload is
added directly to the target Actor's application queue, whether local
or remote. During a relocation seal, the Session owner holds it under §8.1
and submits it after route application or abort. The current Spot is used for authority verification but isn't
the callback execution context. The Actor handler doesn't run on the
session callback thread, and different Actors aren't serialized into a
session's execution context. Execution order between Actors is determined by
the [Actor model](../03-spot-actor/04-actor-model.en.md)'s execution mode
(`PerActor` or `SpotWide`) — Actors belonging to a `SpotWide` User Spot share
that Spot's common gate.

- For each binding, the Actor owner accepts a relayed session sequence only
  when it is greater than the last sequence accepted for that binding. A
  duplicate or lower sequence does not reach the Actor handler. A `Request`
  ends with an `Error(InvalidOperation)` on its original request sequence and
  is recorded in `zlink.dispatch_error` (`surface=stream`,
  `message_kind=request`, `outcome=failed`, `reason=stale_target`,
  `action=reply_error`). A `Send` is dropped and recorded in message-flow as
  `surface=stream`, `message_kind=send`, `outcome=dropped`,
  `reason=stale_target`.

- **A session's execution authority and an Actor's execution authority are
  different authorities.** The context that runs a session callback doesn't
  run the Actor handler. Not separating them means processing a packet sent
  by one client could hold the whole
  Spot that Actor belongs to, or conversely,
  when the Spot is busy, even that connection's keepalive processing gets
  delayed. Connection-lifetime management and business processing differ in
  both frequency and latency requirements.
- **A control record the runtime uses isn't put into the application
  queue.** If a keep-alive signal waits in the same queue as business
  messages, business backlog can cause the connection to be misjudged as
  dropped.

A push sent by the Actor to the session is delivered to the session owner as
a `boundSessionSend(36)` record. The session owner submits a push to the actual STREAM connection only after the
Session-owned binding checks in [§8.1](#81-seal-held-messages-and-route-switchover).
Source node and authority generations are checked at the transport and Actor-owner
boundaries respectively. The submitted frame carries the binding's Actor
slot. The application payload of a push, reliable or `unreliable` (`0x10`), contains exactly
one STREAM frame. The public bound Session push API takes a single message, so one push is one frame, and an unreliable
submission carries one STREAM header and one payload in one unreliable message (one datagram on UDP)
([Stream connector](../../stream-connector/32-stream-connector.en.md)). A record with any other frame count, or an `unreliable` push whose frame header sets the payload compressed flag (an unreliable send is never
compressed, [Stream connector §5.1](../../stream-connector/32-stream-connector.en.md#51-message-kind)), is a
protocol error ([Wire protocol](../02-channel-transport/06-wire-protocol.en.md)).
An `unreliable` push that has no path to be sent unreliably is rejected at submit with
`InvalidOperation`. This covers a binding that is not a native Session binding (bound through a
Spot), and a native binding whose only remaining path is a reliable send because neither the local
direct send nor a remote relay can carry it. It is not sent as a reliable push instead, and no drop
is recorded, because nothing was sent and the caller receives the error.

**Binding completion and its recognition are defined by two linearization
points that leave no room for interpretation. A push's current judgment never
uses a copy outside those linearization points.**

1. **Actor-owner-side completion — published after the terminal reply is
   submitted.** The Actor owner prepares the validated binding state **within
   one owning turn**, submits the `boundSessionBind(38)` terminal reply first,
   and only then publishes the binding to the `boundSessionSend(36)` and
   `boundSessionClose(54)` send paths. A push sent by an Actor handler that runs
   after the binding is established (including a join callback) is therefore
   always observed against the registered binding on that node. The terminal
   reply and commands 36 and 54 travel on different connections, so a reply
   submitted first is not assumed to arrive first. "Pushes, closes and seals that arrive before the bind finishes" below handles a
   record that arrives early.
2. **Session-owner-side completion = the point at which binding completion is
   recognized.** In the turn that handles the reply, the session owner commits
   the registry's binding, puts `$zlink.actor.bound` into that session's single
   ordered STREAM submission queue first, and only then publishes the binding
   to the command 36 and relayed-reply submission paths. The end of that order
   is when "the binding is complete" is recognized, and the bind caller's
   successful completion is observable only after it. Publishing exposes
   **every derived state the push-judgment and STREAM-submission paths consult
   (projections, route copies) at the same linearization point**, so a record
   that arrives after the commit became observable is never judged against
   derived state that has not yet been updated. Ending a binding runs the
   reverse order: new slotted submissions are stopped first, the frames already
   accepted are submitted, and `$zlink.actor.unbound` goes into the same queue. The Session
   owner's single ordered submission path decides a terminal reply's Actor slot
   once in the submission turn. If that binding has already ended, it removes
   `actor_slot` and submits a session reply with the same request sequence.
   The binding state at reply creation is not used for this decision.
3. **There is one judging authority.** A push's current judgment uses only the
   session-owner validation items enumerated by
   [§8.1](#81-seal-held-messages-and-route-switchover). A derived copy being stale or mismatched is never grounds
   for judging the binding stale. The source side likewise requires no field
   agreement beyond the binding identity (SessionRid, binding generation) as a condition for sending — after the binding is
   established, a refresh of owner-lifecycle fields still sends the same
   binding's push over the currently registered route.
4. **A rejection never disappears silently.** A push refused submission
   because it is not current is recorded with the existing closed vocabulary
   of [flow tracing](../06-observability/03-message-flow-tracing.en.md).

**A binding's replies, pushes and closes travel on the same connection.** Between two nodes, command 20 travels on Core's
Completion connection and commands 24, 25, 33, 36, 54, 56 and 57 travel on the Application connection. Order holds within one
connection, but the arrival order across the two is not determined. The result of a relayed Request sent as command 20 could
therefore change places with a push or close submitted before or after it.

- **One line at the Actor owner.** Commands 33, 36, 42, 54, 56 and 57 are submitted in one line per binding. The order of entering
  this line is the binding's submission order, whichever turn, timer or other Actor sent the record, and a later record is not
  submitted before an earlier one.
- **Result of a Request.** Once an `actorRequest(25)` with a bound session tail has entered an Actor turn, its result, success or
  error, is sent as `boundSessionReply(56)`. The receiver is the Session owner of the binding whose generation was checked when the
  Request was accepted, which is the same destination as command 36. This also holds for a Request that came by Message Follow. The
  reply takes its place before that Actor's next turn opens. When there is no room to send, it is not dropped but waits in its place.
  This wait blocks neither the next turn's execution nor other bindings' submissions. If the route to the Session owner ends and it
  cannot be submitted, it gives the place up and ends the original Core request once with a command 20 that carries `Unavailable`.
- **End of the original Core request.** After the submission of command 56 is accepted, the Actor owner ends the original
  request with a command 20 that carries only the `boundSessionReplied` tail. This command 20 has no result and no payload. A
  node the Request passed through by Message Follow returns this tail or failure as is. A Request rejected before it enters an Actor turn
  has no order to keep, so its result is sent as command 20 as before.
- **A Request moved by relocation.** The result of a Request the source accepted and the target executed is sent as command 33
  as before, and this command 33 takes the place of command 56. Its destination is the binding's Session owner, even for a Request
  that came by Message Follow: when the Request is accepted, the Session owner identity the binding refers to is recorded as the
  source request information of
  [Location runtime §9.3](../05-location-relocation/01-location-runtime.en.md#93-handling-a-request-that-finished-after-the-source-changed). It can be
  sent only after the row write finishes, so later records of the same binding wait in the line until then. The place is given up when
  command 33 is first submitted, when it is decided that the result will not be used or the row cannot be read, or when the writer
  lease ends. While the outcome of the write is unknown or there is no route for a while, the place is kept. Command 46 is not awaited.
- **The original Core request of a Request moved by relocation.** After the source confirms that the target has become the owner, it
  ends the original Core request of each such Request that has an `accepted` row with a command 20 that carries only the
  `boundSessionReplied` tail. It does not end it before that confirmation, because the source runs the Request again if the
  relocation is cancelled. If the source cannot confirm the change of owner, it does not send this command 20 and does not end the
  Core request with a failure instead. After receiving this command 20, the Session owner does not end the Request when the
  connection to the source ends, and keeps waiting for command 33.
- **When the connection comes back.** When the connection to the Session owner ends, commands 36, 54, 56 and 57 in the line end as failed
  submissions. When a new connection is made, the binding's commands 33 that have not received command 46 are sent again first, and
  new records are sent after them. A source that runs again after a failed relocation continues to use the same line.
- **Order at the Session owner.** It puts commands 33, 36, 54, 56 and 57 received from one node into the binding's STREAM submission
  order in the order received, and does not change that order when it hands a record to another execution context. It handles
  command 42 after every record of that binding received earlier on the same connection has entered the STREAM submission order or
  has been judged as dropped. Command 43 therefore also means that every earlier record has been handled.
- **End of a Request at the Session owner.** A Request ends once, by whichever is settled first: the result in command 56 or 33, a
  rejection carried by command 20, failure of the original Core request, the deadline, or cancellation. Command 56 applies only to an
  unfinished Request whose `OperationId`, binding generation and Session sequence all match, and is dropped if there is none.
  `boundSessionReplied` means that the result comes separately as command 56 or 33, and ends only the Core request. A Request that
  has no result by then waits for command 56 or 33, and from then on also ends by its original deadline or cancellation. No timer is added for this wait.
- **Same process.** When the Session owner and the Actor owner are in the same process, the same order enters the STREAM
  submission order without commands.

An unreliable push (a command 36 with `channel`) is not part of this order, because it has no guaranteed order against
reliable traffic and only the latest one per channel remains.

**Pushes, closes and seals that arrive before the bind finishes.** When the binding generation of a command 36, 54 or 57 belongs to a
bind request whose terminal reply has not been handled yet, and the ActorId and `ObjectGeneration` match, the Session owner
holds the record until that bind finishes. Records of the previous binding do not wait. If the bind succeeds, the held records
pass §8.1's validation and are submitted in arrival order after the publication in item 2 above, and records of the same binding
that arrive meanwhile are submitted after them. If the bind fails, or loses to another bind and is never published, each held
push is recorded in message-flow with `outcome=dropped`, `reason=stale_target`, and a held close that has
not ended yet ends once with `Unavailable`. A held command 57 is dropped. None of them is submitted on another binding, and the bind caller's result does not change. The hold has no count or byte limit
([error model §5](../00-foundation/07-framework-error-model.en.md#bounded-queue-failure)), and receiving on both connections does
not stop during a hold. An unreliable push also follows this rule. Command 54's existing deadline and cancellation also apply
during a hold. A command 42 for the same bind request also waits in its place in the arrival order and is judged under §8.3 after the
bind finishes, so a binding that was just accepted is not taken as absent and left out of the relocation. If a command 44
abort for the same relocation arrives during the wait, that command 42 is discarded and no seal is installed.

**The same order holds after relocation.** The source's records and the target's records travel on different connections. Under
[common relocation §4.2](../05-location-relocation/04-relocation-flow.en.md#42-stop-source-execution-not-message-reception), the source does not let the target finish
the relocation before it confirms that the Session owner has handled everything it sent. The target's first record is therefore not
submitted before the source's last record.

This contract does not require a delivery acknowledgement (ack), retransmission,
or a client-delivery guarantee. The public completion meaning
of a one-way push follows the one-way contract of
[Submit And Completion](../01-execution/01-submit-and-completion.en.md) as-is.

The following diagram shows the normal path. It only shows
the logical order of bind, relay, and push, and the validating party at each
step. The node boundary and where the physical socket lives are shown by
the diagram in
[STREAM Server Session "8. From Session To Actor"](01-stream-session.en.md#8-from-session-to-actor).

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Session owner
    participant A as Actor owner
    participant Q as Actor queue
    participant L as Location Store

    Note over S,L: doesn't query the Store before bind
    S->>A: [request] command 38 · bind at the location of the ActorRef the caller submitted
    A->>A: [local] check ObjectGeneration/NodeGeneration/AuthorityOwnerGeneration, then register binding generation
    A-->>S: [reply] bind terminal (once)
    S->>S: [local] store the verified Actor route in the binding

    C->>S: STREAM packet
    S->>A: [send] command 24 or [request] command 25 · relay, attaching binding generation and session sequence
    A->>A: [local] check binding generation
    A->>Q: [local] submit directly to the Actor application queue
    Note over S,L: doesn't query the Store per message

    A->>S: [send] command 56 · result of a Request
    A-->>S: [reply] command 20 · boundSessionReplied, no result
    A->>S: [send] command 36 · Actor->session push
    S->>S: [local] check current Session identity, ActorId/ObjectGeneration, and expected binding generation under §8.1
    S-->>C: submit to the actual STREAM connection

    alt the stored route is no longer valid
        S->>A: [send] delivered exactly once via the active Message Follow route if sent using the stored route
    else no Message Follow route
        S-->>C: Unavailable
    end
```

The source doesn't pre-query the current route from the Store before bind.
It also doesn't provide an overload that takes a local Actor instance.

Once bind succeeds, the session owner stores the verified Actor route in
the binding. Afterward, relay, disconnect notifications, and pushes from
Actor to session use this binding information, and the Location Store isn't
queried again on every message send. If the stored route is no longer
valid, it either delivers exactly once via the active Message Follow route,
or ends with `Unavailable`. The resubmission boundary for the same message is defined by
[Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).

The stored route's lifetime follows
[Routing §3.2](../03-spot-actor/08-routing.en.md#32-sending-a-message-using-the-stored-route).
Do not guess a new route.

If the specified Actor doesn't exist on the target and there's an active
committed Message Follow route, the original bind control request and reply
route are relayed to that route's target. If there's no Message Follow
route or it has expired, it's `Unavailable`; if the same ActorId's
`ObjectGeneration` differs, `InvalidOperation`; during a relocation
pre-commit seal, `Unavailable`. The source doesn't find a new route from
the Store and silently retry the same bind. `BindOrGet`'s Get only returns
the same session's specified ActorId/
ObjectGeneration binding, and
doesn't return a different generation or a directory Actor.

The binding route is managed by the framework. The application doesn't
build a separate Location row, proxy, session RID, or endpoint.

The bound-session API sends a one-way push using the current binding or
requests a connection close. It doesn't provide a global proxy that
specifies an arbitrary session. Disconnect releases the binding but doesn't
destroy the Actor or change Spot membership.

**The Session owner performs the connection close.** When an Actor requests a close of its current binding, the Actor
owner preserves the Session owner identity, SessionRid, binding generation, ActorId
and ObjectGeneration that the current binding names, and sends them in `boundSessionClose(54)` to the Session owner.
The same decision applies when the Session owner is in the same process. The Session owner's binding aggregate runs the
§2 binding check once and starts the physical connection close of that session only when the request's whole identity
matches the current binding, including §5's acceptance of the immediately previous lease generation within the same
lifecycle. A mismatch ends with `Unavailable` and never retargets another binding or connection. The
existing transport and authority boundaries verify the Actor route's sender authority; the Session owner does not look
up Actor authority again. Relocation seal and route application do not delay the close of a valid current binding.

**Close runs after the replies and reliable pushes already submitted on the same binding.** In the order set by "A binding's
replies, pushes and closes" above, the Session owner submits to Core the replies and reliable pushes the Actor owner submitted
before the close, and then starts the physical connection close. No separate timer, ack or
retransmission exists for this order; if an earlier submission does not finish, the close ends with command 54's
existing deadline. [STREAM session §4.1](01-stream-session.en.md#41-transport-operation-teardown-boundary) owns the
completion of writes Core has accepted.

A reply returned by a turn's handler is registered in this order before that Actor's next turn opens, so a close
requested in the next turn is also submitted to Core after the earlier turn's reply. This is the Core submission
order, not a confirmation that the client received and processed the reply; when that confirmation is needed, the
application protocol provides it. (#4889)

The close reply carries the transport close terminal and does not wait for the §7 disconnect callback, tombstone or
local cleanup that this close triggers. Binding cleanup and the Actor notification come once from §7; the close request
path does not release the binding separately. Command 54's request/reply follows the existing correlation, deadline,
cancellation and error terminal contract. A close reply carries no application payload; a close reply with a payload is a
protocol error ([Wire protocol](../02-channel-transport/06-wire-protocol.en.md)).

<a id="actor-destroy-unbound"></a>
**Actor destroy ends only that Actor's bindings.** When destroy removes a binding, the Actor owner puts
`boundSessionUnbound(57)` in that binding's line as the last record and sends nothing more on this binding. The next step of the
destroy doesn't wait for this submission. After the Actor's registry entry is removed, the Actor owner still submits that line
under the rules above until it is empty, and a new incarnation of the same ActorId uses the line of its own binding. When the
whole identity matches the current binding, with §4's acceptance of the immediately previous lease generation, the Session owner ends the binding
in the reverse order of the Session owner's completion in item 2 above and submits `$zlink.actor.unbound`. The STREAM connection
and the same Session's other Actor bindings stay as they are, and the §7 disconnect notification isn't sent. While
the binding is sealed, the record is handled after command 44. A record whose identity doesn't match is dropped. When the Session owner is in the same process, the same order and check apply without a
command.

A failed submission isn't sent again. The Actor owner keeps rejecting records that arrive for the Actor on that binding, and the
remaining binding ends with a rebind or with the end of the Session. When the same Session successfully binds a new
`ObjectGeneration` of the same ActorId, it first ends the remaining previous binding and submits its `$zlink.actor.unbound`, and
then submits `$zlink.actor.bound` with a new slot.

The control commands this section and §8.2 use are as follows.

| Command | Name | Direction and use | How it completes |
|---|---|---|---|
| 38 | `boundSessionBind` | Session owner → Actor owner: bind request; §6 owns the duplicate-bind content decision | request/reply, terminal once |
| 24 | `actorSend` | Session owner → Actor owner: session→Actor one-way (includes bound-session tail) | send |
| 25 | `actorRequest` | Session owner → Actor owner: session→Actor Request (includes bound-session tail) | request — §5 defines which command carries the result; the existing correlation/deadline contract as-is |
| 36 | `boundSessionSend` | Actor owner → Session owner: Actor→session push | send |
| 56 | `boundSessionReply` | Actor owner → Session owner: the result of a relayed Request an Actor turn finished | send, once per Request |
| 51 | `boundSessionReplaced` | Actor owner → previous Session owner: binding-replacement notification | one-way, at most once |
| 54 | `boundSessionClose` | Actor owner → Session owner: physical connection close request for the current binding | request/reply, one terminal |
| 57 | `boundSessionUnbound` | Actor owner → Session owner: a binding ended because the Actor was destroyed | one-way, at most once per binding |
| 42 | `sessionRelocationSeal` | Relocation coordinator → Session owner: request to install a seal on the relocation-target binding | request |
| 43 | `sessionRelocationSealed` | Session owner → Relocation coordinator: seal-installation result or exact-binding absence (`sealResult`, §8.3) | reply |
| 44 | `sessionRelocationRoute` | Target runtime or relocation coordinator → Session owner: route apply or abort | one-way (send), no response |
| 45 | (reserved) | Reserved | Neither sent nor accepted |

A public interface excerpt is in §13.

## 6. Rebind and Replacing the Previous Connection

When an Actor already bound to another session is connected to a new
session, the two physical connections may briefly remain open. But the
Actor owner's current binding must always be exactly one.

**The Actor owner alone makes the content decision for a bind with a different Session current.**
For a request that passed the authority and binding-fence checks in §5, the Actor owner calls
`onDuplicateBind(current, incoming)` once in that Actor's handler order. `current` and `incoming`
are read-only information identifying the Sessions involved in the decision. Each carries the
binding identity from §4: session-owner node RID, that node's lifecycle generation, and binding
generation. The callback accepts when it returns no value or an empty string and rejects when it
returns a non-empty string. The
rejection message is returned in command 20's `streamBind` rejection tail. Each language's Actor interface owns its exact
representation. No callback runs with no current binding or for an idempotent resubmission by the
same physical Session. Without a callback, always accept and preserve the existing later-Session-wins behavior.

The callback uses the Actor gate and lifecycle lane from
[Handler Turn and Execution Gate §2 and §7](../01-execution/02-handler-turn-and-execution-gate.en.md).
It uses the shared Spot gate in `SpotWide`, and the Actor gate for Entry Actors and `PerActor` Actors.
Do not call it directly in a Session callback's execution context or add a separate queue, gate, or
current state for duplicate-bind decisions. The decision and its binding effect follow the same
Actor owner order.

**A bind that does not call the callback does not wait for the Actor gate.** A bind with no current
binding, an idempotent resubmission from the same physical Session, or a bind without a callback is
infrastructure progress that runs no user code. After the §5 fence checks, the Actor owner commits
its binding effect directly instead of queueing it on the Actor gate or lifecycle lane
([Handler Turn and Execution Gate §1 and §13](../01-execution/02-handler-turn-and-execution-gate.en.md)).
Whether the Actor gate is used is decided by one question: whether the callback is called.

**If the Actor defines a bind notification callback, the Actor owner calls it once within the same Actor handler
order that confirms the bind.** Its argument is the confirmed binding identity. The callback does not change the bind
result. Because this bind calls a callback, it uses the Actor gate; without the callback it does not wait for the gate,
as before. A bind that arrives after the Actor's destroy was accepted ends with the §12 result. The default
implementation does nothing.

The callback runs after the bind is confirmed, so its failure changes neither the bind result nor the incoming bind
reply. If the callback ends with an exception, the framework reports it once as a runtime task exception and the Actor
keeps running. Its time limit is `SessionReplacementCallbackTimeout` above; past it, the framework passes cancellation
to the callback and reports it once the same way. A callback cancelled by Actor destroy or runtime shutdown is not
reported.

| Language | Public callback |
| --- | --- |
| .NET | `ValueTask OnSessionBoundAsync(ZLinkSessionBindingIdentity incoming, CancellationToken cancellationToken)` |
| Java | `default CompletionStage<Void> onSessionBound(ZLinkSessionBindingIdentity incoming, ZLinkActorCallbackCancellation cancellation)` |
| Kotlin | `open suspend fun onSessionBoundSuspending(incoming: ZLinkSessionBindingIdentity, cancellation: ZLinkActorCallbackCancellation)` |
| Node.js | `onSessionBound?(incoming: ZLinkSessionBindingIdentity, signal: AbortSignal): void \| Promise<void>` |
| C++ | `task_t<void> on_session_bound(const actor_session_binding_identity_t &incoming, std::stop_token)` |

Argument types and the cancellation form match each language's duplicate-bind callback (`OnDuplicateBindAsync`,
`onDuplicateBind`, `on_duplicate_bind`).

The callback execution timeout uses the server setting `SessionReplacementCallbackTimeout`, default
`30,000 ms`. This setting also applies to the Actor owner's duplicate-bind callback. If no result arrives within that time, end the incoming
bind with `DeadlineExceeded` and signal cancellation to the callback. A late acceptance does not
change the binding. Do not extend the existing bind operation deadline. Cancellation and callback
continuations follow the execution-gate contract above.

On rejection or timeout, keep the current binding. End the incoming bind with the §12 error;
the framework neither closes the incoming connection nor sends command 51. The binding that was
current before the decision remains current while the callback runs. Perform the replacement
procedure below only on acceptance.

- **When the duplicate bind is accepted, the new connection is confirmed and the previous
  session is notified one-way of the replacement.** The new identity is
  first registered atomically with the Actor owner, and the new session
  owner that receives a successful reply stores the new route. From the
  moment the Actor owner's registration finishes, only the new session
  exists as the Actor's current binding. Ingress from the previous session
  is rejected because it carries the previous binding generation, and
  pushes from Actor to session are delivered only to the new session. The
  new bind's terminal is returned once the new session owner stores the
  route, and doesn't wait for a response, callback, or connection close
  from the previous session. Only when the new bind itself fails does the
  existing binding route remain.

```mermaid
sequenceDiagram
    participant SO as Session owner
    participant AO as Actor owner
    participant PO as Previous session owner

    SO->>AO: bind the specified Actor to new session
    AO->>AO: decide duplicate bind in Actor turn · accept
    AO->>AO: install new current binding
    AO-->>SO: return bind terminal
    SO->>SO: switch to new route
    AO-)PO: notify retired binding
    PO->>PO: run replacement callback
    PO->>PO: wait 100 ms after callback terminal
    PO->>PO: close previous connection
```

The framework applies a `boundSessionReplaced(51)` one-way record at most
once to the replaced previous binding. The record carries an Actor-authority
source fence together with the previous session owner's Session owner
identity (§4), session RID, and retired binding generation. The sending node must match the record's Actor-authority
target. The receiving node runs the session's duplicate-Actor-connection
callback only when every previous session-owner value matches the current
replacement target exactly (including the acceptance in §5 of the immediately previous lease
generation within the same lifecycle). The Actor-authority source fence isn't used by
the receiving node to look up a local Actor.

- **A connection relationship is identified not by a single value but by a
  `(connection identifier, swap sequence number)` pair.** During a swap, a
  response sent to the previous connection may arrive late, and comparing
  the sequence number is the only way to judge whether that response
  belongs to the current connection.

The callback is the application's final lifecycle turn in which it can send
a duplicate-connection notice to the client. The application doesn't
request connection close directly from the callback. Before starting the
callback, the previous session transitions to closing state, rejecting new
inbound application dispatch while still allowing outbound sends submitted
by the callback.

Once the callback reaches a successful or failed terminal, the framework
schedules a non-blocking timer to close the previous connection `100 ms`
after the previous session callback terminal, and immediately
returns the callback turn. It doesn't wait out the 100 ms with `sleep`, a
blocking wait, or occupation of a session serial lane or worker. Before
closing, the timer callback revalidates whether the session owner
lifecycle, session RID, and retired binding generation captured at
scheduling time are still the replacement target. An empty outbound queue
doesn't shorten this delay. If the callback doesn't reach a terminal within
the server-configured `SessionReplacementCallbackTimeout`, the framework
force-closes the previous connection when that timeout expires. Its default
is `30,000 ms`. A deployment where the application needs more or less time
to send a duplicate-connection notice can adjust this setting.

Failure to deliver the previous-session notification, callback failure, and
delayed connection close are recorded with bounded diagnostics, but they
never restore or remove the new binding. This notification's send follows the
ordinary one-way send rule ([Submit and completion §7](../01-execution/01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout)). The
Framework adds no separate retry and does not delay the bind terminal. Core
reconnect handles recovery after the connection is lost. If the previous
owner remains unreachable after all, the physical close is left to that
owner's ordinary connection liveness and shutdown, and the new binding isn't
rolled back. Even when the notification isn't delivered, ingress carrying the
retired binding generation continues to be rejected at the Actor owner. A late or duplicate
`boundSessionReplaced(51)` applies only to the retired identity and
never closes the new session. Only the exact corresponding previous identity is
removed: for an ordinary disconnect or a logical notification, in the Actor turn that
processes the [§7](#7-disconnect-notification) notification; for a binding that can't be notified,
via a tombstone transition of `boundSessionBind(38)`. A late-arriving
push/ingress/close from a previous owner lifecycle, a previous Actor
`ObjectGeneration`, a previous authority owner, or a pre-restart
`NodeGeneration` isn't applied to the current binding or connection. A
malformed control or one-way record isn't put on the application queue,
and a one-way record doesn't get a separate terminal route.

Resubmitting the already-current binding from the same physical session
is an idempotent success; it neither sends `boundSessionReplaced(51)` to
itself nor closes the connection. Closing the previous connection also
cleans up, once each via the ordinary physical-disconnect procedure, every
other Actor binding still held by that session. This cleanup must not
remove the replaced Actor's new binding identity.

When rebinding to a different owner or a different Actor generation, the
new Actor owner also registers the new identity atomically and returns the
bind terminal reply on acceptance by this section's duplicate-bind decision. It then sends `boundSessionReplaced(51)` one-way to
the previous binding route. No acknowledgment or request/reply waits
for the previous owner to finish. If a new identity under the same owner
has already replaced the previous identity, a late notification or
tombstone for the previous identity doesn't remove the new identity.

## 7. Disconnect Notification

When the framework observes a physical connection disconnect, it captures the
current binding snapshot and automatically submits a disconnect notification to each
binding identity. The application's session disconnect callback
doesn't iterate bound Actors itself. The framework verifies the route and
generation stored in the binding and delivers the notification to the
Actor queue, without querying the Location Store in this process either.

The notification carries its binding's identity. The body of packet
`zlink.framework.actor.session_disconnected` holds three values in this order: the length of the
Session owner Node RID (u8, 1–255) followed by its bytes, the Session owner lifecycle generation
(u64 big-endian), and the binding generation (u64 big-endian). A notification can arrive through
another node by Message Follow, so the Actor owner reads the identity from the body, not from the
transport source. In the Actor's turn, the Actor owner compares this identity with the current
binding: it drops the notification when a different current binding exists, and runs the callback
when there is no current binding or the binding is the same one. A body in any other form drops the
notification with a `ProtocolError` Warning. The Actor owner sends a success reply
even when it drops the notification. The success reply has a zero-byte body, and the Session owner
does not interpret it.

**The Actor turn that processes the notification cleans up the binding.** When the callback reaches
its terminal, the Actor owner turns the binding whose identity exactly matches the body into a
tombstone in the same turn, and then sends the success reply. It does so even when the callback
fails or is canceled, and it changes no binding when it drops the notification. A relay that entered the Actor
queue before the notification is therefore processed before the cleanup, and a notification that
reaches the Actor's new node by Message Follow cleans up the binding on that node. The Session owner
doesn't send a `boundSessionBind(38)` tombstone for a binding whose notification it submitted. That
tombstone is used only for a binding that can't be notified, such as one that was registered at the
Actor owner but that the Session owner couldn't publish as its current binding.

If the notification is lost before it reaches the Actor queue, the old binding can remain at the Actor
owner, as it can when the Session owner process ends abruptly. The Session owner neither resubmits the
notification nor sends another cleanup request. The remaining binding is cleaned up when the next bind
replaces it under §6 or when the Actor is destroyed. Until then, a push or close that arrives with
that binding isn't applied, because the Session owner has no current binding with that identity. The same holds
for a logical notification, where the connection stays open.

Even if one Actor's submission or callback fails, the framework uses an
all-settled rule that continues notifying the remaining Actors and session
cleanup. When the automatic notification and a public
`NotifyDisconnectedAsync(...)` logical notification race, they're deduped
by the same binding identity, and the current Spot's callback runs at most
once. The automatic notification waits for the callback terminal within the
lifecycle deadline before proceeding with the Session owner's local cleanup. Even
on a deadline or callback failure, the remaining binding cleanup continues.

**Accepted callbacks before the notification.** The session owner delays
submitting a session's automatic notifications until every packet callback
that the session accepted before the disconnect was observed has reached its
terminal. It waits for the terminal even when the callback has already
submitted a relay. A `Send` sent just before the client closes is therefore
safe once accepted: every relay its callback submits is processed on the same
Actor queue before the disconnect notification. The packet's Actor slot
doesn't narrow which callbacks are waited for, because the callback of a
slotted packet can also relay to another Actor bound to the same session.

This wait doesn't exceed the lifecycle deadline above. After the deadline the
notification is submitted without waiting for the remaining callbacks; a
relay submitted after that ends with `Unavailable` and is recorded in
message-flow with `outcome=dropped`. The wait delays only that session's
notification submissions and doesn't block other sessions' notifications or
handlers, or infrastructure tasks ([§10](#10-execution-and-lifetime)).

A public logical notification also waits for that callback terminal until its
deadline, then removes the Session owner's binding with a tombstone whether the
notification succeeded, failed, or reached the deadline. Callback failure is recorded in
diagnostics but doesn't restore the binding, and the callback isn't run
again for the same identity. The physical connection and Actor/Spot
membership remain unchanged.

The current Entry Spot or User Spot an Actor belongs to receives this
notification as `OnDisconnectActorAsync(...)`. Public
`NotifyDisconnectedAsync(...)` is an operation that explicitly sends the
same logical notification to one Actor the application chooses, while the
physical connection is kept. This language-neutral operation is called
`NotifyDisconnected`, expressed in the `.NET` interface document as
`NotifyDisconnectedAsync(...)`.

Both notifications only announce the fact that the connection ended — they
don't destroy the Actor or change Spot membership.

```mermaid
sequenceDiagram
    participant Client
    participant SessionOwner as Session owner node
    participant ActorOwner as Actor owner node
    participant ActorQueue as Actor queue
    participant CurrentSpot as Current Spot

    Client->>SessionOwner: send business message
    Note over SessionOwner: uses the Actor route stored at bind time<br/>no Location Store query
    SessionOwner->>ActorOwner: relay with binding generation and session sequence
    ActorOwner->>ActorQueue: submit the Actor message

    Client-xSessionOwner: connection ends
    SessionOwner->>SessionOwner: fix the current binding snapshot
    loop for each bound Actor
        SessionOwner->>ActorOwner: disconnect notification using the stored route
        ActorOwner->>ActorQueue: submit the disconnect work
        ActorQueue->>CurrentSpot: call OnDisconnectActorAsync
        ActorQueue->>ActorQueue: tombstone that binding in the same turn
    end
    SessionOwner->>SessionOwner: local cleanup after all-settled
```

## 8. The Session's Responsibility During Actor Relocation

Even when an Actor moves to another MeshNode, the physical STREAM
connection and Session scope remain in the Session owner process. The
socket, transport handle, and Session callback state aren't moved or
copied to the target Actor process. The Session's responsibility is to
install a seal on the binding during the move, change its Actor route once according
to the relocation result, and release the seal. The Session doesn't choose the
relocation target, judge Actor or Spot readiness, or read or change the
Location Store.

The complete order of temporary queue installation, Restore, cutover,
Location Store CAS, and queue merge that source and target perform is owned
by
[Complete Actor And Spot Relocation Flow "4. Normal Processing Order"](../05-location-relocation/04-relocation-flow.en.md#4-normal-processing-order).
This section defines only the seal, held messages, and route switchover
the Session owner handles within that flow.

- **A relocation seal and retired-binding rejection are different
  transitions.** §6's retired-binding rejection blocks ingress of a
  previous generation after replacing the current binding with a new
  session. A relocation seal holds messages from the Session to the Actor while moving the same
  binding's Actor route. A push from the Actor to the Session isn't held; it passes only
  the binding check of [§5](#5-bind-and-relay) and is submitted immediately. The two rules apply together and don't substitute
  for each other.

### 8.1 Seal, Held Messages, and Route Switchover

All Session-binding validation is performed in one place, by the Session
owner. The Session owner only validates these values.

- The current physical Session identity and SessionRid
- The current binding generation and the `ActorId`/`ObjectGeneration` the
  binding points to
- The relocation identity distinguishing the same relocation
- Whether the binding the seal was installed on matches the binding whose
  route is being changed

The transport validates the RID of the
[Authenticated peer](../00-foundation/02-glossary.en.md#authenticated-peer),
node generation, and frame shape at the transport boundary. After finishing
preparation, the target relocation runtime performs the Location Store CAS
using the expected source owner and generation.

- **Transport validation, the target's owner CAS, and the Session owner's binding
  route validation each run once at their owning boundary.** If Actor join, host
  relocation, Message Follow, the Session owner, or a callback path repeats
  another boundary's check or reconsiders its result, one fact gains several
  deciders.

Session route change doesn't use a numeric high-water,
per-message ACK journal, or relocation-specific capacity condition. A
message from the Session to the Actor arriving during the seal is held by the aggregate; the per-
message size and transport limits still apply unchanged.

For a one-way relay accepted at the admission boundary of
[Submit and Completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary), the caller doesn't wait
for the seal to be released; having completed by acceptance, it isn't subject to later deadlines or cancellation.
A relay request keeps its existing correlation, deadline, and cancellation. If a held one-way relay can't be submitted after route
application or abort, or is cleaned up by the seal timeout, the caller's already completed result doesn't change;
the failure is recorded once in that message's flow
([Message-Flow Tracing §6](../06-observability/03-message-flow-tracing.en.md#6-completion-failure-and-lifetime)).

The Restore, relay, cutover, CAS, and queue-merge order follows [common relocation §4](../05-location-relocation/04-relocation-flow.en.md#4-normal-processing-order). The Session seal and route transition here follow the validation values above and timeout rule below.

When installing a seal for command 42, if the target node carried in command 42 (`targetNodeRid` and
`targetNodeGeneration`) is not the Session owner itself, the Session owner checks whether a
[ready](../00-foundation/02-glossary.en.md#ready) route exists to that node and, if not, asks its auto-connect owner to reconcile that peer
immediately ([MeshNode §7.1](../03-spot-actor/03-mesh-node.en.md#71-peer-connection)). This request
doesn't make the seal result or command 43 wait. Together with the target-side preparation,
[relocation §4.3](../05-location-relocation/04-relocation-flow.en.md#43-restore-the-target-without-running-it)
gets the route ready before the target is ready to receive relay.

The Session owner applies a configurable `SessionRelocationSealTimeout`
from the moment the seal is installed. Its default is 3,000 ms and can be
changed by server configuration; it applies to the time from seal
installation to command 44 arriving for that binding. If
command 44 doesn't arrive within it, the physical Session is closed
and the binding, held message, and seal state are cleaned up. Timeout and
command 44 processing run in the same serial execution span, and only
whichever is processed first takes effect. A late command 44, or an update
for a different relocation, only records a `late_session_route_update`
Warning and is ignored. Receiving the same update again is a no-op that
doesn't change state.

The seal timeout ends at the moment a matching command 44 commit is accepted. Route application
after that (including per-language native route preparation and publication) is not subject to the
seal timeout. If applying the accepted commit's route fails, the Session owner closes the physical
Session once with the same terminal as the seal timeout and cleans up the binding, held messages,
and seal state. The target authority is already committed, so it doesn't revert to the source route
or prepare the source-side route again.

The target submits the command 44 commit without waiting for lifecycle callbacks or the dispatch opening
([Spot and Actor membership §4.2](../03-spot-actor/05-spot-actor-membership.en.md#42-the-order-for-joining-an-actor-to-a-spot-on-a-different-node)).
If that Actor becomes unusable after the submission and before dispatch opens, the relocation and the
binding route aren't reverted. The physical Session and the binding stay, and a request to that Actor
ends with `Unavailable`. A one-way message that the target already accepted doesn't run and is recorded once
in the flow of that message, like the held one-way relay above.

Cutover and command 44 are one-way, so they don't create a response-loss
state. Server-to-server delivery during the short handoff relies on TCP
ordering and retransmission. `send` adds no separate application ACK, and
`request` uses the existing correlation, deadline, and caller-retry
contract as-is.

If the target explicitly fails before the relay-ready reply becomes
accepted, the source remains owner. The relocation coordinator first
confirms a durable abort and source queue restoration, then sends the
command 44 abort one-way. The Session owner releases the matching seal and
resubmits held Session messages to the source route, and sends no reply.
If the result of a PREPARE or chunk transfer becomes unknown before the relay-ready
reply is accepted, the coordinator first confirms success of the source `Preserve`,
then restores the source queue and sends the command 44 abort in the same order
([Location runtime §9.4](../05-location-relocation/01-location-runtime.en.md#94-cancellation-before-relay-ready-is-accepted)).
After relay-ready, neither a CAS nor a cutover-submit result alone reopens the
source route. When the source `Preserve` fence wins, the coordinator sends the same
command 44 abort to release the matching seal and submit held messages to the source
route. Seal timeout during settlement follows the existing rule.

### 8.2 Control Messages 42, 43, 44

Commands 42 and 43 carry the Session seal's install request and reply.
Command 43 carries only the seal-installation result (`sealResult`), with no
Session message sequence or high-water. `sealResult` is `sealed` (1) or
`bindingAbsent` (2); §8.3 owns how `bindingAbsent` is decided and handled.
**When the Session owner rejects command 42, it sends no command 43.** A rejection is a missing
descriptor under §4 or a mismatch or protocol error under §8.3. The Session owner records the
rejection in the [message flow](../06-observability/03-message-flow-tracing.en.md), and the
coordinator settles that participant's failure through the seal wait deadline under "Failure" below. **Command 42 is submitted once to install the seal and once for the order check of [common relocation §4.2](../05-location-relocation/04-relocation-flow.en.md#42-stop-source-execution-not-message-reception), and is not retransmitted at the application level.** A command 43 for the installing command 42 that does not arrive by that deadline is the same failure, and no retransmission interval or separate response wait is added. Delivery relies on the order and retransmission of the TCP connection between servers.

Command 44 is a one-way control that carries the target runtime's commit,
or the relocation coordinator's abort before relay-ready becomes accepted.
**Command 44 is submitted once without a response and is not retransmitted at the
application level.** The Session owner's seal timeout owns missing-update handling,
so no separate response wait or retransmission interval is added.

The `sessionRelocationRoute` commit carries relocation identity, ActorId,
ObjectGeneration, target MeshName/NodeRid, Session identity, SessionRid,
and binding generation. The target also carries the `OwnerLeaseGeneration`
of the authority it committed, and the Session owner keeps that value in
the route and carries it in later envelopes. The Session owner compares only the values needed
for the current Session and binding it owns. When applying it, the route
and current `ActorRef` location snapshot are changed together. Route
application, submission of held messages, and release of the seal all occur
in the same serial execution span, so **held messages are submitted to the
target route before messages arriving after the seal is released.** The
execution order of those three actions within that span is not observable
and is **left to each language**. The route update applies only to the same
ObjectGeneration and is not a rebind, so no disconnect callback runs (§3). The routes
and physical connections of other Actors on the same Session that are not part of the
relocation are left unchanged. Per-language interfaces project the public ActorRef
query type and refer to this section for the route-update procedure.

An abort carries only the matching seal identity and the abort action. The
Session owner releases only the matching seal and submits the held
messages to the source route.

The commands are internal messages for coordinating relocation, not a
protocol that decides the Location Store owner. Whether target authority is
valid has already been decided by the target-only Location Store CAS, so
the Session owner doesn't re-query the Store or an Actor authority mirror.
The reserved command 45 is neither sent nor accepted. Each command's
direction, use, and completion style are in §5's command table.

### 8.3 Sealing an Already-Cleaned Binding

Command 42 can arrive after the binding was already cleaned up by §7's disconnect
notification or a logical notification. The Session owner decides command 42 once, in the
order below. Only the Session owner of §8.1 decides, and the lookup scope is every Session
that Session owner owns.

1. If a **result record for the same relocation identity and the same `ActorId`** exists, handle it
   under the result-record rules below. The current binding is not decided again. Other Actor
   participants of the same relocation each have their own record.
2. Within the Session owner, **look up the current binding for command 42's `ActorId`.** Do not
   narrow first by SessionRid or binding generation.
   - If there is no current binding, it is **exact binding absent**.
   - If a current binding exists and its Session identity/SessionRid, binding generation, and
     `ObjectGeneration` all equal command 42's (including the acceptance in §5 of the immediately
     previous lease generation within the same lifecycle), it is **seal installed**. If that binding already
     holds a seal of a different relocation identity, it is a mismatch.
   - If a current binding exists but any of those values differs, it is a **mismatch**. If command
     42's `expectedOwnerLeaseGeneration` is lower than the `OwnerLeaseGeneration` kept in the current
     binding route (§8.2), the request belongs to a finished relocation and is also a mismatch.

| Decision | Session owner handling |
|---|---|
| Seal installed | Installs the seal per §8.1 and returns command 43 with `sealResult = sealed`. |
| Exact binding absent | Creates no seal, held messages, or seal timeout, and returns command 43 with `sealResult = bindingAbsent`. |
| Mismatch | Rejects (§8.2, no command 43). It is never turned into an absence result. |

`bindingAbsent` doesn't mean a seal was installed; it means there is no current binding to
seal. The result describes only the Session binding and seal, and says nothing about the
progress of a disconnect callback.

**Result record and lifetime.** The Session owner records results keyed by relocation identity and
`ActorId`. The record is neither a binding nor a seal and is used only for step 1. A command 42 with the
same key must match every field of the original request; otherwise it is rejected as a protocol error.

- While the seal is open, a `sealed` record returns `sealed` again for the same command 42. When the
  seal ends by command 44, abort, or seal timeout, the record becomes a **closed record** and stays on
  that binding. A binding keeps only its last closed record, removed when the next seal is installed or
  the binding is removed. A command 42 matching a closed record is ignored with only a
  `late_session_relocation_seal` Warning and no reply. The seal of a finished relocation is never
  installed again.
- A `bindingAbsent` record is kept for `SessionRelocationSealTimeout` from the decision. When the same
  command 42 arrives after the record is gone, the decision starts again from step 2. A binding created
  in between has a larger binding generation and doesn't match command 42, so the new decision can only
  be absent or mismatch. No seal is installed.
- When a binding is removed, its closed record goes with it. A later identical command 42 is decided
  again from step 2: absent if there is no current binding, mismatch if the same Actor has another
  binding.

**Late requests of an earlier relocation.** Removing a closed record when the next seal is installed
relies on the delivery order of command 42. The relocation coordinator never resends a relocation's
command 42 after that relocation reaches a terminal, and the next relocation of the same Actor starts
only after the earlier one's terminal. A command 42 sent by the same source node reaches the Session owner
in one of two ways.

- On the same pipe, requests arrive in send order, so the earlier relocation's request arrives before
  the next relocation's request.
- If the next relocation's request comes on a newly selected pipe, the Session owner's ROUTER discards
  the DATA/REQUEST records left on the earlier pipe when it selects the new one
  ([Core ROUTER §10.1](../../../../../../../core/doc/spec/core/socket/07-router.en.md)). The next
  relocation's request is returned only after that selection, so no request from the earlier pipe is
  returned afterwards.

So once the next relocation's command 42 has arrived, no request of an earlier relocation from the same
source node arrives. An earlier relocation's request from another node
belongs to a changed owner and is a mismatch under the `OwnerLeaseGeneration` fence above.

No separate message ACK journal or second binding registry is kept.

**Coordinator handling.** The relocation coordinator uses only the first command 43 it receives
for each participant as the seal result. A later command 43 of the same relocation identity is used
only for the order check of common relocation §4.2. A
participant that received `bindingAbsent` is treated like an unbound participant. It is left out
of the relocation envelope's `sessionBindings`, the target sends no command 44 to that Session,
and the relocation continues. The participant's Actor and Spot membership still go into the
envelope. Only the Session owner decides absence. The coordinator and the Actor owner don't skip
the seal or guess absence from binding information they keep. A command 44 that arrives late for
a `bindingAbsent` record only records §8.1's `late_session_route_update` Warning and is ignored.
That command 44 never changes a binding created later or another relocation's seal.

**Disconnect notification in flight.** When `bindingAbsent` is returned, the binding's disconnect
notification may not have reached the Actor yet. De-duplication of notifications and running the
callback at most once remain owned by §7's Session owner per binding identity. The notification is
handled like an ordinary Actor message. If the source accepted it before capture, it moves to the
target as saved work; if it arrives after capture, Message Follow forwards it to the target. The
Actor owner judges the notification by §7's identity comparison. The coordinator never
creates or resubmits a disconnect notification.

**Failure.** If no command 43 arrives by the seal wait deadline, the relocation fails. A
rejection by the Session owner (§8.2) is this case. What is restored is every participant capture already started and the seal of
every participant whose command 42 was submitted and that got neither `bindingAbsent` nor a rejection. Even without a command 43,
the Session owner may have installed the seal, or may install it once a bind finishes. A command 42 of that relocation still
waiting in the line of §5 is taken out without being submitted. The restore order follows §8.1's abort order: durable
abort and source queue restoration are confirmed first, and then the matching command 44 abort is
sent ([Relocation §9](../05-location-relocation/04-relocation-flow.en.md#9-timeout-failure-and-cancellation)).

## 9. Distinguishing Reconnection from Relocation

These two look similar on the surface but are handled in opposite ways.

| Situation | Connection relationship | What the application must do |
|---|---|---|
| Client reconnects | Built fresh | Redo authentication and connection |
| Actor moves to a different node | Kept | Nothing. The runtime just refreshes the route |

Reconnection creates a new session, and the previous connection's responses
and updates aren't applied to the new session
([Failure Response And Failover Scope "7. Store Failure"](../05-location-relocation/06-failure-failover-policy.en.md#7-store-failure)).
The reconnection attempt itself is the client library's own job.

- **It doesn't attempt to carry over a previous connection relationship
  into a new session.** Retaining previous connection information and
  restoring it into a new session could let an unauthenticated connection
  inherit previous authority, and it also conflicts with the formal
  contract.

To keep a connection to a moved Actor, the path that forwards a message
arriving at the old address to the new owner must be kept
([Message Continuity During A Move](../05-location-relocation/04-relocation-flow.en.md)).
Without that path, even if the move itself succeeds, the session silently
drops.

After switching from the previous owner to the new owner, a server message
arriving at the previous address is delivered to the target by Message Follow. Global order across messages
arriving on different connections isn't guaranteed. A physical Session
disconnect isn't evidence of relocation success or failure, and if the
Session owner process terminates, the connection is closed rather than
recovered in another process.

## 10. Execution and Lifetime

The session owner serializes the same session's handler turn, binding
mutation, close, and relocation barrier. Once submitted to the Actor, the
Actor queue owns the order. Session turn and Actor turn aren't merged via a
shared lock or callback stack.

Request and binding-operation completion, binding update, relocation
barrier, and disconnect cleanup proceed on an infrastructure task. This
must proceed even while a session or Actor application callback is
awaiting an async operation. The only exception is the accepted-callback wait
in §7, which delays just that session's disconnect notification submissions
up to the lifecycle deadline.

The Actor owner host's Relocate uses the §8 barrier. The session owner
host's Relocate and Shutdown reject new sessions/bindings and process
accepted callbacks/replies/cleanup up to the
[deadline](../00-foundation/02-glossary.en.md#deadline), then close the connection. The
physical connection isn't moved to a different process. The cleanup of
the bound Actors of a connection that Shutdown closes is the §7 disconnect
notification — there is no shutdown-specific unbind path and no remote
terminal is required.

The internal confirmation condition for the above rule — that two session
callbacks of the same connection don't run at the same time, and the Actor
handler doesn't run in the context that runs a session callback — is
confirmed as a white-box invariant.

The host permit rule shared by Session application records and ordinary
control is owned by
[Application Job Queue And Backpressure "3. Ordinary Ingress Permit Order"](../01-execution/04-application-job-queue-and-backpressure.en.md#3-ordinary-ingress-permit-order).

## 11. Execution Engine and Lane Policy Types

If separate serial-execution primitive types are built for Spot, session,
and Actor delivery, and for each of the two domain mailboxes, the rules for
managing order, admission, and the ready set also get scattered across
those types.

- **Keep only one execution engine that manages order, admission, and the
  ready set.** Building separate types would mean each type has to
  reimplement the limit handling and ready-set management of
  [Handler Turn And Execution Gate](../01-execution/02-handler-turn-and-execution-gate.en.md).
  Then the same defect would have to be fixed in several places.
- **Express the difference per use site as a lane policy type, not as
  several boolean settings.** The states the three lanes need to express
  are as follows.

| Site | States it has | States it doesn't have |
|---|---|---|
| Spot lane | Return-wait, move sealing | Connection closed |
| session lane | Connection closed | Return-wait, move sealing |
| Actor-delivery lane | None | Return-wait, move sealing, connection closed |

The reason this should not be expressed with two or three booleans is that
most combinations are meaningless. A combination like "move sealing on in
a session" or "return-wait on in Actor delivery" is a state that can't
exist, but if the type allows it, the caller has to know which combinations
are valid. Sealing, return-wait, and closing are each domain concepts with
different lifecycles and different transition rules, not feature switches.

A policy type expressing only the valid states for each lane is passed to
the common engine. **Language-specific discretion** — whether it's a
sealed hierarchy or a tagged union depends on the language. The criterion
is whether a meaningless combination can be constructed. As long as that
condition is satisfied, the observable execution order and lane state
transitions are the same regardless of representation.

There are two internal confirmation conditions. The condition that there is exactly one
serial-execution primitive type within the runtime is confirmed as a
white-box invariant, and that the lane policy type can't express a
combination not in the table (for example, move sealing on the session
lane) is confirmed by static inspection.

This lane policy operates on top of the separation of queue and execution
gate, and the ready-set management, defined by
[Handler Turn And Execution Gate](../01-execution/02-handler-turn-and-execution-gate.en.md).

## 12. Failure and Errors

A request reply/error completes the original STREAM correlation
terminal-once. If a timeout, cancellation, or route failure happens after a
request is submitted to the target Actor route, whether the target already
ran the work may be undetermined. The resubmission boundary for the request after such a failure is defined by
[Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification). A reply arriving late after the
session has closed isn't used as a reply for a new session or a new
binding either. This is a boundary preventing requests from different
sessions from sharing the same business result.

| Condition | Result |
|---|---|
| The `ActorRef` location is stale and there's no Message Follow route. | Ends with `Unavailable`. |
| The Actor the `ActorRef` names has no authority (it was never created, or a destroy removed it). | Ends with `NotFound`. It is distinct from `Unavailable` (no route), and retrying with the same ref doesn't succeed ([Framework API §19](../00-foundation/06-framework-api.en.md#19-error-kinds)). |
| `ObjectGeneration` differs. | Ends with `InvalidOperation`. |
| The Actor is in a relocation pre-commit seal state. | Ends with `Unavailable`. |
| There's no Actor factory. | Ends with `NotFound`. Because the type is not registered, retrying cannot resolve it. |
| Push or close was requested with no current binding. | Ends with a session-not-bound error. The public kind is `InvalidOperation`. It isn't that no target exists — it's an ordering issue where a binding must be made first, and the same call succeeds once one exists. |
| The Actor/owner/binding fence is stale. | Ends with `Unavailable`, without falling back to a different target. |
| The duplicate-bind callback in §6 rejects. | End bind admission with `Rejected` and preserve the content message in the error. Binding and connection handling follow §6. |
| The duplicate-bind callback timeout in §6 expires. | End the incoming bind with `DeadlineExceeded`. Binding and connection handling follow §6. |

## 13. Public Interface Excerpt

The following .NET excerpt shows the public surface where a session binds
an `ActorRef` and relays payload to the Actor queue. It doesn't
require the same signature in other languages; the .NET contract is
defined by the
[.NET STREAM session interface](../languages/dotnet/interfaces/07-stream-session.en.md).

```csharp
// Obtained from the session object. Handles all of this session's Actor bindings.
public interface IZLinkSessionActors
{
    // Provides every Actor currently bound to this session.
    IReadOnlyCollection<IZLinkSessionActor> Bound { get; }

    // Binds the specified ActorRef (ActorId + ObjectGeneration) to this session. One control
    // request; the terminal is when the route is stored. Unavailable if the location is
    // stale, InvalidOperation if the generation differs (§5, §12).
    ValueTask<IZLinkSessionActor> BindAsync(
        ActorRef actor,
        CancellationToken cancellationToken = default);
    // Returns the same binding if it already exists on this session, otherwise
    // behaves like BindAsync. Doesn't return a different generation or a directory Actor.
    ValueTask<IZLinkSessionActor> BindOrGetAsync(
        ActorRef actor,
        CancellationToken cancellationToken = default);

    // Finds only the current session's binding, not the global Actor directory. Null if absent.
    IZLinkSessionActor? Find(string actorId);
}

// One binding. Uses the route stored at bind time and doesn't query the Location Store per message.
public interface IZLinkSessionActor
{
    // The ActorRef this is bound to. ActorId/ObjectGeneration stay the same even after relocation.
    ActorRef Ref { get; }
    // Submits to the current Actor route, preserving the original request info and session sequence (command 24).
    ValueTask RelayAsync(
        ZLinkMessage payload);
    // Sends a logical disconnect notification to this one Actor while the connection is kept.
    // Doesn't destroy the Actor or change Spot membership (§7).
    ValueTask NotifyDisconnectedAsync(
        CancellationToken cancellationToken = default);
}
```

```csharp
var boundActor = await session.Actors
    .BindAsync(actorRef, cancellationToken); // pins this incarnation and session together.

await boundActor.RelayAsync(
    payload); // submits while preserving the original request info and session sequence.
```

## 14. Verification Requirements

The following is confirmed using only the public surface —
`EnableActorDispatch()`, the bind/`BindOrGet`/relay/push/close/
`NotifyDisconnected` operations and their `ErrorKind`, the Spot's
`OnDisconnectActorAsync(...)` call, queries arriving at the Location Store
provider, the connection state a client observes, and the inter-node wire
records. Each item leads to one contract test. Conditions that can only be
confirmed by internal structure (one execution engine, the lane policy
type, a single validation point) are owned, together with the rule, by
[§10](#10-execution-and-lifetime) and
[§11](#11-execution-engine-and-lane-policy-types), and aren't restated
here.

**Startup and bind**

- `EnableActorDispatch()` doesn't take a `MeshName`. Without an object role
  or Location Store, startup fails as a configuration error.
- For both a local bind and a bind on another MeshNode, `$zlink.actor.bound`
  arrives before the first STREAM packet carrying that slot, and
  `$zlink.actor.unbound` after the last one.
- When two Actors are bound to one Session and one of them is destroyed after sending a reliable push and a reply within its deadline, the client receives
  that push and reply and then that Actor's `$zlink.actor.unbound` once. The connection stays open and the client keeps
  exchanging messages with the other Actor. This is the same whether the Session owner and the Actor owner are in one process or
  on different nodes.
- When the same `ActorId` is destroyed, created again and bound, a late command 57 of the previous binding doesn't end the new
  binding. Even when command 57 is lost, the client receives the previous slot's `$zlink.actor.unbound` before the new slot's
  `$zlink.actor.bound`.
- A push and the reply of a request relayed to the Actor carry the binding's
  Actor slot.
- If a binding ends after reply creation and before terminal submission, the
  observed order is `bound → unbound → Response/Error`; the terminal has no slot
  and completes the client's request with the same sequence.
- The dispatch context of a packet with an `actor_slot` points at that
  binding's Actor.
- A packet that arrives with a slot that is not a current binding doesn't
  reach the session handler. A `Request` ends with `Error` (`InvalidOperation`)
  on the same sequence, recorded as `zlink.dispatch_error` (`outcome=failed`,
  `reason=stale_target`, `action=reply_error`), and a `Send` is recorded
  with `outcome=dropped`, `reason=stale_target`.
- Binding two Actors gives them different slots, binding the same current
  binding again keeps the slot and sends no second announcement, a retired
  slot is never reused, and a new bind on a session that has issued up to
  `65535` ends as `InvalidOperation`.
- Binding two Actors on one session binds both, and each is relayed with
  its own independent route and binding token.
- Binding an `ActorRef` whose location is stale relays exactly once via a
  Message Follow route if one exists, and otherwise ends with
  `Unavailable`. It doesn't re-read the Store and retry.
- Binding an `ActorRef` with a different `ObjectGeneration` ends with
  `InvalidOperation`.
- Requesting push or close without a binding ends with `InvalidOperation`
  (session-not-bound), and the same call succeeds after binding.

**Relay and reply**

- Relaying after bind causes no query to the Location Store provider, and
  the payload reaches the Actor handler. It doesn't go through a Spot
  callback.
- Binding, relaying, and pushing to an Actor on a different MeshNode
  exchanges command 38, command 24 (including the bound-session tail), and
  command 36 records, respectively, each over the raw ROUTER path between
  nodes.
- Relaying a duplicate or lower session sequence on the same binding doesn't
  reach the Actor handler. A `Request` ends with `Error(InvalidOperation)` on
  the same request sequence and `zlink.dispatch_error`
  (`reason=stale_target`); a `Send` is recorded in message-flow with
  `outcome=dropped`, `reason=stale_target`. A greater sequence is accepted.
- The reply the Actor handler returns completes exactly once with the
  original STREAM request correlation.
- When binding to an Actor on another node, even if a push and a close the Actor sent right away arrive before the bind's
  terminal reply, the client receives that push after `$zlink.actor.bound` and the close runs after it. If that bind fails,
  the push does not reach the client and is recorded with `reason=stale_target`, and the close ends once with `Unavailable`.
- A reply (success or error), a reliable push and a close sent by an Actor on another node reach the client in the order the
  Actor owner submitted them. A push sent inside a handler goes before that handler's reply, and a push or close sent by the
  next turn or a timer goes after it. This holds whichever of the two connections is delayed.
- A Request ends once whether `boundSessionReplied` arrives before or after command 56. If command 56 never arrives, the Request
  ends by its original deadline, and a command 56 that arrives later does not reach the client.
- The result of a Request forwarded by Message Follow, and of a Request accepted before a relocation and executed by the target,
  also goes out in submission order with the pushes the target sends.
- Right after an Actor moves, the replies, pushes and closes the target sends do not go out before those the source sent. This also
  holds when the Actor moves twice in a row while the result of a Request taken over in the first move is still being recorded.
- When the Actor owner starts a relocation right after it accepts a bind and command 42 arrives before the bind's terminal reply,
  that binding is `sealed` and moves along if the bind succeeds and command 43 is received within the seal wait deadline. If the
  deadline passes first and the relocation fails, the Session owner discards the command 42 when the matching command 44 abort
  arrives while it waits for the bind. If the bind succeeded first and installed the seal, a matching command 44 abort that arrives
  before the seal timeout releases the seal. The physical session stays open in both cases.
- When the connection that carried command 33 broke and the result did not arrive, the result goes out before the later pushes and
  closes on the connection made next.
- When the relocation fails because the order-check command 43 does not arrive, and the matching command 44 abort arrives before the
  seal timeout, the records of the turns the source runs again go out after the records it sent before. If the seal timeout ends
  first, the physical Session closes, and those records do not go to another Session.
- For a Request moved by relocation, when the source host shuts down after the Session owner received `boundSessionReplied`, and the
  Session owner then receives command 33 before the original deadline or cancellation, the result the target produced goes out to the
  client once.
- The orders above are the same when the Session owner and the Actor owner use different languages.
- While a record waits for a bind to finish, pushes and replies of other bindings on the same Session do not wait.
- Even after a timeout/cancellation following request submission, the same
  request isn't resent to a different Actor/owner/MeshNode.
- A reply arriving after the session has closed isn't delivered to a new
  session or a new binding.

**Rebind and replacement**

- Binding an already-bound Actor from a new session completes the new bind
  without waiting for the previous session's callback or termination, and
  afterward pushes arrive only on the new session.
- After replacement, relay from the previous session is rejected, and the
  current binding doesn't change.
- Once the replacement callback reaches a terminal, the previous connection
  closes `100 ms` later. It doesn't close sooner even if the outbound queue
  empties first.
- If the same session binds the current binding again, it's an idempotent
  success, and neither a replacement callback nor a connection close
  occurs.
- A response arriving late on the previous connection isn't applied to the
  current connection.

**Disconnect**

- Disconnecting a connection with two bound Actors calls
  `OnDisconnectActorAsync(...)` exactly once on each Actor's current Spot,
  and one Actor's callback failing doesn't stop the other Actor from being
  notified.
- Even when `NotifyDisconnected` and a physical disconnect race, the
  callback for the same binding runs at most once.
- After a disconnect notification, the Actor isn't destroyed and Spot
  membership stays the same.
- When an Actor returns a reply and then requests a close in its next
  handler turn, the client observes the reply before the connection ends.
  The same holds for a push followed by a close.
- When a client reconnects, the previous binding isn't restored and a new
  bind is required.
- When the connection drops before an accepted callback that submits two relays
  has finished, the Actor processes both relays and then receives one disconnect
  notification. If the callback doesn't finish, the Session owner submits the
  notification at the lifecycle deadline.
- A session whose callback hasn't finished doesn't delay the submission of
  another session's disconnect notification.
- Even when the Session owner and the Actor owner use different languages, the
  disconnect notification carries the same binding identity in §7's body form, and
  the Actor owner runs the callback for the same binding and drops the notification
  when a different current binding exists.

**Actor relocation**

- Relocating a bound Actor to another node keeps the client connection,
  the relay is processed on the target after commit, and the bound
  session's current Actor location snapshot changes to the target.
  `ActorId`/`ObjectGeneration` stay the same.
- A message the client relays during relocation is processed on the target
  as either saved work or an ingress hold, depending on when it was
  accepted. It's neither lost nor processed twice.
- If command 44 doesn't arrive within `SessionRelocationSealTimeout`
  (default 3,000 ms), the physical session closes and that binding's held
  messages aren't delivered.
- A command 44 arriving after the timeout, or a duplicate one, doesn't
  change the route again and only leaves a Warning.
- The Session owner's route changes to the target even when the target's `OnJoinedActor` or Join
  completion callback hasn't finished yet. A message sent from the Session after that runs once, after
  the callbacks finish and dispatch opens, behind the work moved by the relocation. In `SpotWide` and
  `PerActor` User Spot relocation and host `Relocate`, the route update doesn't wait for the dispatch
  opening either.
- If the target Actor becomes unusable after the route change and before dispatch opens, the client
  connection stays and a request sent to that Actor ends with `Unavailable`.
- While a binding is sealed for Actor relocation, an Actor-to-Session push that passes the
  current binding check is submitted to the STREAM session without waiting for route update
  or seal release.
- If the target explicitly fails before relay-ready, the held messages are
  processed via the source route and the connection is kept.
- After relay-ready, source route resumption follows the source `Preserve` fence in common relocation §4.4. Seal timeout during settlement follows its existing rule.
- Sealing a binding already cleaned by disconnect ends command 43 with `bindingAbsent`, and the
  relocation continues without that Session. The Session owner installs no seal.
- On the wire, command 43 has no sequence/high-water, command 44 has no
  response, and command 45 isn't exchanged.

---

[Session topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 01. STREAM Server Session](01-stream-session.en.md)
