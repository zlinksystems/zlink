---
title: "Actor Model"
---

# Actor Model

[Spot And Actor topic index](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 03. MeshNode](03-mesh-node.en.md) · [Next: 05. Spot And Actor Membership](05-spot-actor-membership.en.md)

> **What this chapter defines** — an Actor's identity, location, message queue,
> lifecycle, and session binding.

## 1. Actor Model Overview

An [Actor](../00-foundation/02-glossary.en.md#actor) has per-ID state and a mailbox. Regardless of whether it is in a
[Spot](../00-foundation/02-glossary.en.md#spot) — a logical instance with an address and
state — such as an
[Entry Spot](../00-foundation/02-glossary.en.md#entry-spot-user-spot-and-instance-spot) or a User
Spot, or on a remote [MeshNode](../00-foundation/02-glossary.en.md#meshnode) — a runtime node
that sends or receives messages on a connection topology in which multiple nodes
participate — application payload is submitted to the Actor's own queue.
The gate that runs a handler once it's on the queue is determined by
[Actor membership](../00-foundation/02-glossary.en.md#actor-membership) — the relationship
representing which Entry Spot or User Spot the Actor currently belongs to —
and User Spot execution mode.

The related contracts are owned by the following documents.

| Related contract | Document that defines it |
|---|---|
| MeshNode route and peer admission | [MeshNode](03-mesh-node.en.md) |
| [Spot](../00-foundation/02-glossary.en.md#spot) membership transactions and relocation | [Spot And Actor Membership](05-spot-actor-membership.en.md) |
| [STREAM session](../00-foundation/02-glossary.en.md#stream-session) (a server-side execution unit kept alive from accepting one client connection until it closes) integration | [Session–Actor binding](../04-session/02-session-actor-binding.en.md) |
| Payload and metadata | [Message Model](../00-foundation/05-message-model.en.md) |
| Callback execution and completion | [Async Execution Policy](../01-execution/01-submit-and-completion.en.md) |

## 2. Actor Identity and Mutually Independent State

### 2.1 ActorId and Stable Type

An Actor is a stateful object identified by a logical `ActorId`, unique across
the whole namespace of the
[Location Store](../00-foundation/02-glossary.en.md#location-store) — the store that keeps
each Spot's current owner, ObjectGeneration, and lifecycle state where
multiple nodes can check it together.

`ActorId` is UTF-8 `1..255` bytes, compared byte-for-byte, case-sensitive. The
Framework doesn't apply Unicode normalization or case folding.

[`MeshName`](../00-foundation/02-glossary.en.md#meshname) is an attribute used when choosing
where to initially place an Actor and isn't part of Actor identity. So the same `ActorId` can't be
duplicated across different Meshes.

Actor type is a stable name, UTF-8 `1..255` bytes. This name selects the
factory when creating an Actor. A language's class name or generic type name
isn't used as Store or wire identity. Registering the same stable type twice
on the same server is a startup error.

### 2.2 ActorRef

`ActorRef` is an immutable snapshot representing an Actor's location at a
specific point in time.

| `ActorRef` field | Meaning |
|---|---|
| `ActorId` | Logical Actor identity. |
| [`ObjectGeneration`](../00-foundation/02-glossary.en.md#objectgeneration) | A non-zero unsigned 63-bit value distinguishing different logical incarnations of the same ActorId. `RecreateOnRelocation`, which re-creates the Actor object on the target during relocation, doesn't change this value, since it's the same incarnation continuing. |
| Current `MeshName` | The Mesh the current owner belongs to. |
| Current `NodeRid` | The RID of the current [owner](../00-foundation/02-glossary.en.md#owner) node. |

`ActorRef` isn't a value used as an Actor message target. If the Actor moves
or is re-created, a previous `ActorRef` can become stale.

[`ObjectGeneration`](../00-foundation/02-glossary.en.md#objectgeneration) is represented as
a decimal string in JSON. A separate `ActorRefSnapshot` public type isn't
provided.

### 2.3 Spot Membership and STREAM Binding

An Actor manages the following two states independently of each other.

| State axis | Possible states | What this state represents |
|---|---|---|
| Spot membership | [Entry Spot](../00-foundation/02-glossary.en.md#entry-spot-user-spot-and-instance-spot), user Spot, moving | Represents the Actor's logical location and Spot membership. |
| STREAM binding | unbound, bound | Represents whether it can currently push to a client session or receive session payload. |

An Actor doesn't need a bound session to exist in a user Spot. Session bind or
unbind also doesn't change the Actor's current Spot.

One Actor can bind to only one session at a time. Conversely, multiple Actors
can be bound to one session.

## 3. Actor Queue

The Actor payload queue and execution gate are defined by
[Execution contract §2](../01-execution/02-handler-turn-and-execution-gate.en.md#execution-gate).
Actor send/request, [STREAM session](../00-foundation/02-glossary.en.md#stream-session) relay,
and calls between Actors use this Actor queue.

[Execution contract §2–§3](../01-execution/02-handler-turn-and-execution-gate.en.md#execution-gate)
owns gates, turns, Yield, and Actor claims. Membership processing order for Entry and User Spots follows
[Spot and Actor membership](05-spot-actor-membership.en.md#3-actor-membership-for-entry-spot-and-user-spot).

### 3.1 Deferred Join Barrier

An Actor Join is registered via `Defer()` on a `JoinSpot(...)` or
`JoinEntrySpot(...)` call. `Defer()` is a synchronous terminal that schedules
the Join to run after the current handler ends. At the call site itself, it
doesn't look up a target or access the Store. It records an immutable Join
request on the current handler and only registers a
[Deferred Join barrier](../00-foundation/02-glossary.en.md#deferred-join-barrier) (an
inactive queue barrier), so this Actor's next message doesn't run before the
Join.

The Join call doesn't provide `Async`, `await`, `submit`, a coroutine
terminal, or `Yield`. `Defer()` itself also doesn't return the Spot gate or
Actor queue claim. The current handler keeps running, and only once it ends
normally through its last awaited continuation does the framework activate
the barrier and start the Join. If the handler ends with an exception or
cancellation, every inactive barrier that handler registered is discarded.

Registration fixes the Actor's generation, current membership, an
immutable request snapshot, an absolute deadline, and a non-zero 128-bit
operation ID.

A cross-node Join request and application reply follow the
[service wire's application-payload size rules](../02-channel-transport/06-wire-protocol.en.md#decode-validation-and-size-limits).
If the request is omitted, an empty `ZLinkMessage` is
fixed. Each `Defer()` turns the request into an immutable snapshot and
computes an absolute deadline based on the monotonic clock. The default
timeout is 5 seconds; an explicit value must be a finite value in
`1..INT_MAX`, rounded up to milliseconds. A registration whose timeout is out
of range fails synchronously as a startup configuration error, without
leaving any partial record.

An Actor send/request handler, and a User/Entry Spot's
packet/request/subscription/timer handler, can register a local member
Actor's Join. It's `InvalidOperation` in the
[factory](../00-foundation/02-glossary.en.md#factory) (application-provided code that
creates an Actor instance matching a registered stable type), `Configure`,
lifecycle callback, relocation adapter, a detached task, an Instance Spot
handler, and a thread the framework doesn't manage. A second `Defer()` on the same call is
`InvalidOperation`; a different pending membership transition on the same
Actor is `Unavailable`.

The time window during which the framework allows `Defer()` to be called is
called the handler registration scope. This scope is open while the handler
is running and in an awaited continuation the framework tracks. Calling it
after the scope closes is `InvalidOperation`. It's a contract violation for
the application to call `Defer()` from a detached task the handler started
without awaiting. The framework doesn't guarantee catching this misuse before
handler completion in every language.

Handler turn, inactive barrier, and scope are kept only in the current
process's memory. If the process terminates before the Join runs or the
Location Store commits, this registration and completion aren't replayed —
source authority and membership are kept unchanged.

Payload that arrives after registration but before the source is sealed is
accepted by the Actor queue behind the barrier. In cross-node relocation, this
payload also moves to the target together with the accepted journal and
not-yet-run queue work.

After the source is sealed, handling differs before and after the
owner-change commit. Payload that arrives before the commit is kept in the
relocation ingress hold. After the commit finishes, payload that reaches the
previous owner is delivered to the new owner via
[Message Follow](../00-foundation/02-glossary.en.md#message-follow).

If the same handler that registered a barrier sends a request to that Actor
and waits for its reply, the request waits behind the barrier while the
handler also can't finish — creating a circular wait. The framework rejects
this request with `InvalidOperation` before submitting it.

If Join and maintenance race, whichever control state is confirmed first is
followed. If the Join claim comes before `Relocate`, maintenance waits until
Join reaches a terminal state. If the `Relocate` seal comes first, Join fails
with `Unavailable`; if the shutdown admission seal comes first, it fails with
`ShuttingDown`.

If the Actor already belongs to the requested User Spot, or an Entry Spot
Actor calls `JoinEntrySpot` again, an `Accepted` completion runs without
actually changing location. The Location Store and membership aren't
changed, and the join/joined/leave lifecycle callbacks aren't run either.

If a request handler fails to encode the application reply, it's treated as a
handler failure and the inactive barrier is discarded. If, after encoding
finishes, the caller closed the connection or the transport couldn't accept
the reply, the already-registered Join isn't canceled.

An Actor handler owns the Actor's own mutable state. To read or change state
a Spot owns — like a room, stage, or zone — the Actor handler must submit an
explicit Spot send/request. This work runs on the target Spot turn.

An Actor handler receives the containing Spot object. In `SpotWide`, Spot
state can be used within the shared gate. In `PerActor` and Entry, the
containing Spot's mutable state isn't directly shared — the explicit Spot
send/request above is used instead.

The framework processes notification that an Actor is Ready, request
completion, relocation stage transition, and session binding progress in a
dedicated queue. Since this is separate from the queue where the Actor's
business handler runs, it must be able to keep processing even while an
application handler is waiting for an async task.

## 4. Actor Control Handled by a Spot

A Spot doesn't process Actor application payload. The only Actor-related work
processed in a [Spot turn](../00-foundation/02-glossary.en.md#spot-turn) is membership and
lifecycle control.

| Control work | What the Spot processes |
|---|---|
| Join | Determines whether to allow Actor membership and updates the membership the Spot owns. |
| Leave | Releases membership and cleans up the state the Spot owns. |
| Relocation prepare/commit/abort | Changes the state the Spot owns consistently with the move transaction. |
| Actor lifecycle notification | Runs follow-up work the Spot owns after Actor creation/termination. |

The Framework puts lifecycle work on the target Spot's dedicated queue.
Callback gates and turns follow [execution contract §2](../01-execution/02-handler-turn-and-execution-gate.en.md#execution-gate).

Lifecycle work that changes state an Actor owns also runs one at a time on
the Actor's dedicated queue. The order for changing both Actor and Spot state
together, and the rule rejecting a stale owner's change, are defined by
[Spot And Actor Membership](05-spot-actor-membership.en.md).

The lane priority and acceptance order between an Actor's lifecycle work and application payload work follow [execution contract §7](../01-execution/02-handler-turn-and-execution-gate.en.md#execution-lanes).

## 5. Actor Messaging

An Actor send/request's target is a global `ActorId`. The framework finds the
current, [Ready](../00-foundation/02-glossary.en.md#ready) incarnation and the owner route
[authority](../00-foundation/02-glossary.en.md#authority) points to, either in the positive
route cache or the [Location Store](../00-foundation/02-glossary.en.md#location-store). It
then checks owner fence and submits the message to the target queue. The
`ObjectGeneration` confirmed while resolving is information distinguishing a
route snapshot from a stale cache — it isn't a target-match condition for the
Actor handler.

A local Actor and a remote Actor use the same meaning for handler execution
and completion.

The caller doesn't specify the following values as an Actor message target.

- `MeshName`
- `ActorRef`
- Owner RID
- The current Spot's global address

### 5.1 Route Cache and Generation

- `Missing`, `Creating`, and Store failure results aren't stored in a negative
  cache.
- The lifetime of the positive cache holding the current Ready location follows
  [Location runtime §7.3](../05-location-relocation/01-location-runtime.en.md#73-delivering-a-message-arriving-at-a-previous-owner-to-the-new-owner).
- The positive cache is invalidated immediately on confirming a larger
  StoreVersion or a stale result.
- `ObjectGeneration` isn't a target-match condition for an Actor direct
  message.
- If, after resolve, an Actor is destroyed by the same owner and re-created
  under the same `ActorId`, the current Ready Actor at the moment the target
  queue accepts it processes the message.
- If the resolved owner no longer owns that ActorId, the current operation
  ends with a stale-route error. The resubmission boundary is defined by
  [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).
- Resubmission after request timeout or an uncertain execution status follows the same
  [§5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).
- Actor direct messaging doesn't create or change a session binding.

### 5.2 Handler Selection

The framework selects a handler by Actor type, message kind, and packet name.
Registering the same key twice in the same Actor handler namespace is a
startup error.

Handler type and signature are defined by each language's public interface
document. The handler instance and scoped dependency are owned by that
Actor's activation, not the hosting Spot. Different Actors don't share the
same handler instance — it's re-created in the target Actor activation after
relocation and cross-node Join. The detailed lifetime contract follows
[Framework API's Handler Lifetime](../00-foundation/06-framework-api.en.md#11-handler-execution-object-and-dependency-lifetime).

Actor and Actor Context have a composition relationship. Before calling the
factory, the framework builds a Context holding `ActorId`,
`ObjectGeneration`, current `MeshName`, a nullable current `SpotId`, and
bound-session capability. The factory receives only this Context — it doesn't
take the ID as a separate argument. The returned Actor must expose the
received Context as-is via a read-only `Context` member, and `Configure()`
doesn't take a Context argument. Returning a different Context means the
staging Actor isn't exposed as Ready.

A same-node Join keeps the Actor instance and Context, only changing `SpotId`
in the membership commit. A cross-node Join keeps the Actor ID and
ObjectGeneration but passes a new Context, bound to the target owner and
membership, to the target factory. After commit, the source Context's
identity can still be read through the source leave callback, but a new
send/request/session mutation/Join ends with `Unavailable` and isn't
automatically forwarded to the current target.

## 6. Actor Lifecycle

### 6.1 Registering Factory and Relocation Policy

The Object Server registers the following values together.

- Actor [stable type](../00-foundation/02-glossary.en.md#stable-type)
- [Factory](../00-foundation/02-glossary.en.md#factory)
- The relocation policy chosen in the factory configure callback

An overload that omits relocation policy, or a compatibility default, isn't
provided.

If `PreserveStateWith` is chosen, an `ActorRelocationAdapter` matching that
Actor type must be provided in the same registration. The adapter stores and
restores Actor state as a byte sequence only the application interprets. The
Framework doesn't interpret this byte sequence's content and doesn't manage a
separate state contract ID either.

`PreserveStateWith` captures application state at the moment the source
handler ended normally, and restores it into the target Actor.
`RecreateOnRelocation` re-creates the Actor object on the target but doesn't
restore application state. Instead, framework-owned not-yet-executed queue
and timer information are kept after the move. Neither policy changes
`ObjectGeneration`, since it's the same logical Actor moving. On a cross-node
move where the owner changes, only
[`AuthorityOwnerGeneration`](../00-foundation/02-glossary.en.md#authorityownergeneration) —
a value marking the order in which the authority owner
changed for the same object incarnation — increases.

When an Actor bound to a Session moves,
[Spot And Actor Membership §4.2](05-spot-actor-membership.en.md#42-the-order-for-joining-an-actor-to-a-spot-on-a-different-node)
defines when command 44 `sessionRelocationRoute` is submitted, and
[Session–Actor binding §8](../04-session/02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation)
defines the Session owner's handling.

The following .NET excerpt is an example to help understand the common rule
of registering factory and relocation policy together. It doesn't require the
same signature in other languages; the .NET contract itself is defined by the
[.NET Actor interface](../languages/dotnet/interfaces/06-actors.en.md).

```csharp
public interface IZLinkActorRelocationAdapter<TActor>
    where TActor : class, IZLinkActor
{
    ValueTask<byte[]> CaptureAsync(
        TActor actor,
        CancellationToken cancellationToken);
    ValueTask RestoreAsync(
        TActor actor,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken);
}

public interface IZLinkActorFactoryBuilder<TActor>
    where TActor : class, IZLinkActor
{
    IZLinkActorFactoryBuilder<TActor> DisableRelocation();
    IZLinkActorFactoryBuilder<TActor> RecreateOnRelocation();
    IZLinkActorFactoryBuilder<TActor> PreserveStateWith<TAdapter>()
        where TAdapter : class, IZLinkActorRelocationAdapter<TActor>;
}
```

### 6.2 Create and GetOrCreate Input

The Actor manager's `Create` and `GetOrCreate` are fluent calls that can be
submitted only once. Both calls take the following required values.

- `ActorId`
- Stable Actor type

The following values are optional.

- `InMesh`
- Encoded creation request
- Timeout

The caller can't specify target RID, predicate, factory class, or placement
callback.

Setting the same option twice is `InvalidOperation`. Running the terminal submit
twice is `InvalidOperation`.

One end-to-end [deadline](../00-foundation/02-glossary.en.md#deadline) is fixed when
terminal submit starts. This deadline applies across resolve, reservation,
factory execution, and the whole Ready barrier.
If the creation terminal (including the Store response to the Ready commit) is not
settled by the deadline, the caller ends with `DeadlineExceeded` at the deadline and
does not wait for the Store response. If a commit sent before the deadline is accepted
after it, that caller's result does not change, and the authority and terminal record
in the Store are neither rolled back nor rewritten. The Store authority decides whether
the Actor was actually created, and later `Find` and create calls read the Store to
find out (the same rule as a timeout not undoing remote work in
[Submit and completion §9](../01-execution/01-submit-and-completion.en.md#9-request-completion--the-completion-race-and-timeout-budget)).

The following .NET excerpt shows how the fluent call splits required and
optional values.

```csharp
public abstract record ZLinkActorCreateResult
{
    public sealed record Existing(ActorRef Actor)
        : ZLinkActorCreateResult;

    public sealed record Created(
        ActorRef Actor,
        ZLinkMessage? Reply)
        : ZLinkActorCreateResult;

    public sealed record Rejected(ZLinkMessage? Reply)
        : ZLinkActorCreateResult;
}

public interface IZLinkActorManager
{
    IZLinkActorCreateCall Create(string actorId, string actorType);
    IZLinkActorGetOrCreateCall GetOrCreate(string actorId, string actorType);
    ValueTask<ActorRef?> FindAsync(
        string actorId,
        CancellationToken cancellationToken = default);
    ValueTask<bool> DestroyAsync(
        ActorRef actor,
        CancellationToken cancellationToken = default);
}

public interface IZLinkActorCreateCall
{
    // Specifies the Mesh to first create the Actor on.
    // Can be omitted if there is one object-role Mesh; InvalidOperation if omitted with two or more.
    IZLinkActorCreateCall InMesh(string meshName);
    IZLinkActorCreateCall Request(ZLinkMessage request);
    IZLinkActorCreateCall Request<TRequest>(TRequest request);
    IZLinkActorCreateCall Timeout(TimeSpan timeout); // Sets the whole creation deadline.
    ValueTask<ZLinkActorCreateResult> Async(
        CancellationToken cancellationToken = default);
}

public interface IZLinkActorGetOrCreateCall
{
    IZLinkActorGetOrCreateCall InMesh(string meshName);
    IZLinkActorGetOrCreateCall Request(ZLinkMessage request);
    IZLinkActorGetOrCreateCall Request<TRequest>(TRequest request);
    IZLinkActorGetOrCreateCall Timeout(TimeSpan timeout);
    ValueTask<ZLinkActorCreateResult> Async(
        CancellationToken cancellationToken = default);
}
```

```csharp
ZLinkActorCreateResult result = await actorManager
    .Create("player-42", "player") // ActorId and stable type are required values.
    .InMesh("world")
    .Timeout(TimeSpan.FromSeconds(5))
    .Async(cancellationToken);     // Returns Created or Rejected.
```

### 6.3 Selecting Mesh and Placement Target

If `InMesh` was specified, that Mesh is used. If omitted, the following rules
decide the Mesh.

| Condition | Result |
|---|---|
| There is exactly one Mesh with Object `Client` or `Server` role. | That Mesh is auto-selected. |
| There is no candidate. | Ends with `NotConfigured`. |
| There are two or more candidates. | Ends with `InvalidOperation`. |
| The Mesh specified via `InMesh` doesn't exist. | Ends with `NotFound`. |

The framework checks target candidates in the following order.

1. Checks object role.
2. Checks whether the requested stable type is registered. A Create or GetOrCreate that makes a
   new Actor keeps only the Object Servers among them that registered an Entry Spot type accepting
   that Actor stable type (nodes whose descriptor capability has `entryAccepted` set to `true`).
3. Checks whether active/pending capacity remains.
4. Applies node-wide placement weight to the remaining candidates.

The caller doesn't select the target node or endpoint.

On the node that creates a new Actor, the Entry Spot accepting that Actor stable type approves the
Actor's initial Entry Spot membership with `OnCreateActor` ([Spot model §3.2](01-spot-model.en.md#32-lifecycle-callback-per-spot-kind)). So a
node that registered an Actor factory but no Entry Spot type accepting that type doesn't create new
Actors. Such a node can still be the join or relocation target of an existing Actor. If the selected
target has no such Entry Spot type, it ends that creation as a Framework failure before the callback
(`Unavailable`, sent as its representative wire code in [Error model §2.1](../00-foundation/07-framework-error-model.en.md#21-wire-failure-codes-and-errorkind)).
This result isn't the application's `Rejected`, so the Framework excludes that host run generation and
picks another candidate up to the deadline, as for a `Reserve` failure in
[Location runtime §7](../05-location-relocation/01-location-runtime.en.md#7-creating-an-actor-or-user-spot).

### 6.4 Creation Request and Factory Execution

An encoded creation request is at most 1 MiB. The whole procedure that
confirms the authority to create only one object — the reservation, why
factory execution must be safe, the Entry Spot `OnCreateActor`'s
approve/reject/exception handling, and the authority exposed as its result —
is owned by
[Spot And Actor Membership §2](05-spot-actor-membership.en.md#2-the-process-that-confirms-only-one-object-is-created).
This section only defines the inputs the Actor manager uses to start that
procedure.

The Actor the factory builds is a staging instance not yet exposed
externally. Whether it's approved is decided by the Entry Spot's
`OnCreateActor`; a rejected Actor can't be looked up via `Find`, can't
receive messages, and doesn't consume active capacity. Rejection isn't
implemented by exposing the Actor as Ready and then destroying it.

### 6.5 The Difference Between Create and GetOrCreate

Running exclusive `Create` when a Ready Actor of the same type already exists
ends with `AlreadyExists`. If an Actor of a different type exists, it ends
with `TypeMismatch`. If an Actor of the same type is Creating, the call waits for the result of that
creation. A rejected or failed creation leaves no Actor, so Creating alone doesn't mean that the Actor
already exists. Once it is Ready the call ends with `AlreadyExists`, and once the authority is gone the
call competes for a new creation within the remaining deadline. If a destroy is in progress, the call
ends with `AlreadyExists` without waiting for it.

An Actor record whose owner has ended (for example, by a forced termination) follows the release rule of [Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas).

`GetOrCreate` returns the current incarnation as `Existing`, with no new
reservation or callback execution, if a Ready Actor of the same type exists.
If an Actor of the same type is Creating or being destroyed, it re-checks authority with bounded
backoff until that state ends. Once the destroy ends and the authority is gone, it competes to create a
new incarnation within the remaining deadline. Even if multiple processes concurrently call
`GetOrCreate` for the same ActorId, only the target whose Location Store
[reservation](../00-foundation/02-glossary.en.md#reservation-id) succeeds runs the
creation.

**The turn that called a destroy can't create the same ActorId again.** While a destroy called in one of the two
turns in [§6.8](#68-termination-and-destroy) is accepted and not yet finished, a `GetOrCreate` for the same ActorId
called in that turn doesn't wait for the destroy; it ends with `InvalidOperation` before submission, because that
destroy can need the current turn to end. The same applies to a call that joined a destroy already in progress. A `GetOrCreate`
called where the runtime can't know the current turn waits like one called in another turn, below.
`Create` ends with `AlreadyExists`, as it does anywhere else. The message of both errors states that this turn
destroyed the Actor and that it can be created after the turn ends. A `GetOrCreate` called in another turn waits for
the destroy under the rule above.

The meaning of each `Created`/`Rejected`/`Failed`/`Existing` state, how a
later operation joins a concurrent creation race, and how long `OperationId`
resends preserve the terminal record, are defined by
[Spot And Actor Membership §2](05-spot-actor-membership.en.md#2-the-process-that-confirms-only-one-object-is-created).

### 6.6 Find

The manager's `Find(ActorId)` returns the `ActorRef` of the current, Ready
authority. It doesn't start Actor creation and doesn't provide a separate
Actor directory either.

### 6.7 Spot Move

Moving an Actor to a user Spot through join/leave/relocation follows the fencing and
barriers of [Spot And Actor Membership](05-spot-actor-membership.en.md).

Payload accepted during a move isn't sent to the previous Spot callback.
Payload keeps its order in the Actor queue.

### 6.8 Termination and Destroy

Actor termination closes new payload admission and cleans up session binding
and location ownership. An Actor isn't automatically terminated, or
automatically made to leave its current Spot, merely because a bound
session's connection ended.

The actual state and transaction allowing lifecycle termination are defined by
[Spot And Actor Membership](05-spot-actor-membership.en.md).

Actor destroy takes an `ActorRef`. If the Actor is in a user Spot,
leave or Entry Spot join must finish first.

Destroy isn't a membership move. So `OnLeaveActor` isn't called again during
a successful destroy.

The framework proceeds with destroy in the following order.

1. Closes new payload admission and changes the Actor authority record in the Location
   Store to `Closing`. This change is a single CAS that preserves the current
   `objectGeneration` and owner. Other nodes observe through this state that a destroy is
   in progress (the `GetOrCreate` wait is in [§6.5](#65-the-difference-between-create-and-getorcreate); the `Create` result is
   the `Closing` row of the result table in [Location runtime §7](../05-location-relocation/01-location-runtime.en.md#7-creating-an-actor-or-user-spot)).
2. Cleans up in-progress lifecycle work.
3. Removes the session binding and [tells the Session owner](../04-session/02-session-actor-binding.en.md#actor-destroy-unbound).
4. Removes location ownership and the registry entry.

| State | Destroy result |
|---|---|
| That incarnation no longer exists. | Returns idempotent `false`. |
| A destroy of that incarnation is in progress. | When called on the owner node, joins that destroy and receives the result of step 1; if step 1 has already succeeded, returns `true` at once. When called on another node, follows the result-observation table below. |
| A different generation of the same ActorId exists. | Ends with `InvalidOperation`. |
| The Actor is sealed for a move. | Ends with `Unavailable`. |

The framework doesn't re-find the current `ActorRef` and terminate a new
incarnation.

**A destroy returns when it has the result of the step 1 `Closing` CAS.** The Entry Spot context's destroy and the
Actor manager's `Destroy` are the same, wherever they are called. A destroy is accepted when that CAS succeeds. The owner
continues with steps 2 through 4, and no call waits for them.

The remaining steps need that Actor's turn, and a lifecycle callback in progress for that Actor can need the
[Entry Spot's Spot gate](../01-execution/02-handler-turn-and-execution-gate.en.md#execution-gate). A call that waited
for the end of the destroy could wait for the end of its own turn, and the runtime can't recognize every such call from
where it is made. The return point therefore doesn't depend on where the destroy is called.

The remaining steps of a destroy started in one of these two turns run after that turn ends. The two turns are always on
that Actor's owner node.

- An Actor's destroy of itself, called in its own handler turn
- A destroy of an Actor in an Entry Spot, called in a Spot handler, timer, or lifecycle callback of that Entry Spot

The remaining steps of a destroy started anywhere else, or where the runtime can't know the current turn, run at once.

The calls that started or joined the destroy on the owner node receive a step 1 failure. A failure in steps 2 through 4 doesn't change the result of a call that already
returned; the owner records the original error in its diagnostics. If a remaining step fails, the authority stays `Closing`
and takes no new work, and the same ActorId can't be created again until that record is released. Releasing the record follows
[Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas).

**If the step 1 `Closing` CAS fails, that destroy ends with that failure and the incarnation returns
to its state before the destroy.** The authority stays `Ready` and the Actor keeps taking new work. The
admission and teardown marking this attempt closed are rolled back, and a later destroy call for the same
incarnation doesn't join this failure; it starts a new attempt from step 1. Calls that joined before the
attempt was rolled back receive the same failure.

If a notification that the Actor's Session disconnected arrives while the owner waits for the result of step 1, the owner
holds it. If the CAS fails, the owner delivers the held notification to the Actor; if it succeeds, the owner discards the
notification without running it and doesn't record an error. This way an Actor whose step 1 failed because the Location
Store didn't respond still learns that its Session disconnected.

Only the Actor's owner node runs a destroy. When destroy is called on a node that isn't the owner,
that node sends command 27 `actorDestroy`
([wire command table](../02-channel-transport/06-wire-protocol.en.md#3-command-space)) to the owner the
authority record names. This command is an infrastructure command with no reply. Its body is `correlation` and the actor
route fence carrying the `ActorRef`'s ActorId, generation, and owner fence (`actorDestroy` in the normative schema). The owner starts the destroy above for the received incarnation, or
joins the destroy of the same incarnation if one is in progress. For a different generation or a sealed
Actor, it doesn't start a destroy, as in the table above. The observation table below decides the calling node's result.

The calling node doesn't wait for a reply from the owner; it observes the result of step 1 through
the authority in the Location Store. The result is decided by the authority read before sending the command and the
observation after it.

| Observation | Result |
|---|---|
| No authority exists when read before sending. | Doesn't send the command; ends with `false`. |
| The authority read before sending already has a different generation. | Doesn't send the command; ends with `InvalidOperation`. |
| The authority read before sending is sealed. | Doesn't send the command; ends with `Unavailable`. |
| The authority read before sending is already `Closing` for that generation. | Doesn't send the command; ends with `true`. The destroy was already accepted. If the owner lease is invalid, starts the Location runtime §6.1 release before it ends. |
| The authority read before sending is `Ready` for that generation and its owner lease is invalid. | Doesn't send the command; ends with `Unavailable`. |
| After sending, the authority of that generation becomes `Closing`, is gone, or changes to a larger generation. | Ends with `true`. That incarnation takes no new work and never comes back. |
| The authority of that generation remains until the deadline without becoming `Closing`. | Ends with the call's existing deadline result. The reason for an owner's step 1 failure isn't relayed because there's no reply. |

The calling node doesn't delete the authority of an Actor whose owner is alive — the owner is the single
owner of the destroy steps. An Actor record with no owner, or whose owner lease has ended, follows the
release rule of [Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas).
That rule also releases a record whose owner ended after the destroy reached `Closing`.

## 7. Session Binding

Session binding is the runtime relationship between an Actor and the current
STREAM session. The binding token distinguishes reconnection and
late-arriving work from a previous session.

An Actor handler can use the current bound session to do the following.

- Send a one-way push to the client
- Request that the session connection be closed

Payload arriving from a session toward an Actor is also submitted directly to
the Actor queue. Spot membership can be used for route and lifecycle
verification, but isn't used as a basis to send payload to a Spot callback.

Bind, rebind, disconnect, and request correlation are defined by
[Session–Actor binding](../04-session/02-session-actor-binding.en.md).

## 8. Failure and Observability

### 8.1 Failure

| Condition | Result |
|---|---|
| A logical ActorId has no Ready authority. | Ends with an Actor target error. |
| No mapping in a call addressed by ActorRef. | Ends with `Unavailable`. A destroy returns `false` under [§6.8](#68-termination-and-destroy). |
| A call addressed by ActorRef has a generation differing from the current generation. | Ends with `InvalidOperation`. |
| The Actor is sealed before commit. | Ends with `Unavailable`. |
| An operation needing a bound session has no valid binding. | Ends with `InvalidOperation`. It's an ordering issue — a binding must be made first. |

<a id="where-a-bound-session-failure-surfaces"></a>
That row covers both never having made a binding and a binding that was made
and has since closed. Either way no valid binding exists now, so an operation
needing a bound session fails. Observability still separates the two: a closed
session must be recognisable as the peer having gone away.

A bound-session failure surfaces where every other call failure does: at the
call's terminal, observable through the language's asynchronous completion, not
thrown by the accessor that creates the call. An accessor that throws first
gives the same contract a different surface in each language.

If there's no handler, decoding fails, or the application handler returns an
exception, a request returns an error via a recoverable reply route. A
one-way message records the error in the runtime observability path. A one-way
failure that ends in that record does not make later calls on the Actor fail;
the Actor stays usable.

During drain, new Actor creation and membership assignment are blocked.
Already-accepted Actor turns and control transactions proceed to the
deadline.

The initial admission, failure, and resubmission boundary of a durable lifecycle
operation carrying an `OperationId` (Actor create/join, session bind, and so on)
are decided, as for an application request, by
[Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification)
and [§9](../01-execution/01-submit-and-completion.en.md#9-request-completion--the-completion-race-and-timeout-budget).
The Framework doesn't resend such an operation. The `OperationId` and the target's
terminal record are the contract for operation identity and result ownership
([membership §2](05-spot-actor-membership.en.md#2-the-process-that-confirms-only-one-object-is-created)),
not a basis for automatic resending.

- **The deadline has one owner: the operation (sender).** Layers that wrap an
  operation — deferred join, remote transaction wrapper — pass the deadline to
  the operation and wait for its terminal, and don't race with their own timer
  while admission is pending — with two timers the same operation ends twice,
  at different times and with different kinds.

### 8.2 Observability Information

The runtime must be able to observe each of the following separately.

- Current `MeshName` and Actor type
- Application queue and control backlog
- ObjectGeneration
- membership state
- Session-binding state
- Dispatch result

ActorId isn't used as a metric label.

## 9. Implementation and Contract-Test Verification Requirements

- Actor payload from both Entry Spot and user Spot is delivered directly to
  the Actor queue.
- Actor payload doesn't go through a Spot callback or the
  [Spot application queue](../00-foundation/02-glossary.en.md#spot-application-queue).
- A Spot's dedicated lifecycle queue holds only join/leave/relocation and
  lifecycle control — not Actor business payload.
- Inbound dispatch checks whether a current relocation temporary queue is
  registered before finding the Actor application instance. If so, it goes
  into that queue; if not, existing Actor dispatch is used.
- A message arriving during Restore isn't run from the temporary queue.
  After commit, saved work, pre-boundary relay, and remaining temporary work
  enter the real Actor queue in order, then the regular route is installed.
  Required lifecycle work finishes before dispatch opens.
- Temporary queue removal and regular-route switchover are handled
  atomically, so messages aren't duplicated or dropped.
- If Relocation Restore explicitly fails before relay-ready is accepted, the
  target temporary queue is discarded without running and the source-owned
  original is restored. Afterward, source resumption and target staging cleanup follow authority settlement in [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).
- Even after receiving multiple Restores with the same `RelocationId`,
  target attempt, and owner generation, the temporary queue and application
  instance are created only once. A previous attempt's temporary queue isn't
  used.
- The same Actor's payload runs in Actor-queue acceptance order, regardless
  of ingress kind.
Gate, Yield, Actor-claim, and self-request observations reference
[execution contract §16](../01-execution/02-handler-turn-and-execution-gate.en.md#16-verification-requirements).

- Actor Join doesn't provide `Async` or `Yield` — it's registered with
  synchronous `Defer()` inside the handler. The result is delivered via the
  Actor completion callback.
- `Defer()` registers only Join intent and an
  [inactive barrier](../00-foundation/02-glossary.en.md#deferred-join-barrier), with no
  target lookup or Store I/O, and runs the Join only once the handler ends
  normally.
- A default timeout of 5 seconds applies, and a cross-node Join request and
  reply follow the service wire's application-payload size rules.
- Same-node Join, cross-node Join, and the
  [`RecreateOnRelocation` relocation policy](../00-foundation/02-glossary.en.md#relocation-policy)
  keep the same logical incarnation's `ObjectGeneration`.
- An Actor handler doesn't directly access mutable Spot state — it uses an
  explicit Spot call.
- Session bind and Spot membership change independently and don't implicitly
  change each other.
- The same ActorId isn't duplicated across different MeshNames.
- Actor messaging takes only an ActorId and doesn't require the application
  to provide an [owner route](../00-foundation/02-glossary.en.md#owner-route) or
  generation.
- Even when the same Actor creation is requested concurrently, a target that
  didn't obtain creation authority doesn't run an additional factory — it
  waits for the same attempt's completion.
- A different operation observing Creating receives `Existing` after Ready,
  and competes for a new reservation after rejection/failure cleanup,
  without sharing an earlier application reply. `Create` receives
  `AlreadyExists` after Ready instead of `Existing`.
- `Create` for an Actor that another turn or another node is destroying ends
  with `AlreadyExists` without waiting.
- A create resent with the same source Node RID, lifecycle generation and
  `OperationId` receives the same semantic result as the first attempt
  (`Created`, `Rejected`, `Failed` and the optional reply) within 5 minutes
  after the original deadline, and after that is re-created through a new
  reservation when no Ready authority exists. When the first caller ended with
  `DeadlineExceeded` at the deadline and the terminal was accepted afterwards, the
  resend receives the stored terminal's result, which can differ from the first
  result (`DeadlineExceeded` is not a terminal record).
- After `Rejected` or `Failed`, `Find` doesn't find the Actor and the reserved
  capacity is returned.
- A durable lifecycle operation (Actor create/join, session bind) follows the
  initial admission of
  [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification)
  and its decision order, and starts the binding request zero times or once.
  Verification includes the case where only an unrelated outgoing connection
  failed while a selected route was ready, the case where a failure was confirmed
  during the initial wait, and a handover after the start; each result matches
  Submit §5 and §9, and the same operation isn't started again.
- A call that went through deferred join or a remote transaction wrapper ends
  with the same kind at the same moment as the wrapped operation's terminal,
  and the wrapper doesn't produce a timeout first while admission is pending.
- Destroy accepts only the same generation and doesn't retarget to a new
  incarnation.
- A destroy of an Actor in an Entry Spot, called in each of that Entry Spot's Spot handler, timer, and lifecycle
  callback, returns when the `Closing` CAS succeeds. It returns even while another lifecycle callback for that Actor
  waits for the same Spot gate, and that callback and the destroy's remaining steps all finish after the calling turn ends.
- The Entry Spot context's destroy and the Actor manager's `Destroy` return on the success of the `Closing` CAS while
  the remaining steps haven't finished, wherever they are called: the two turns, an asynchronous completion outside the
  framework, an application worker, or another node.
- If the `Closing` CAS fails, the call that started it and the calls that joined on the owner node receive the same failure and the Actor
  keeps taking new work.
- A failure in the remaining steps doesn't change the result of a call that already returned, and the owner's
  diagnostics carry the original error.
- While a destroy called in one of the two turns is accepted and not yet finished, `Create` for the same ActorId in the same turn ends with
  `AlreadyExists`, and `GetOrCreate` ends with `InvalidOperation` without waiting. `GetOrCreate` in another turn, or where
  the runtime can't know the current turn, waits for the destroy to finish and then competes to create a new incarnation.

---

[Spot And Actor topic index](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 03. MeshNode](03-mesh-node.en.md) · [Next: 05. Spot And Actor Membership](05-spot-actor-membership.en.md)
