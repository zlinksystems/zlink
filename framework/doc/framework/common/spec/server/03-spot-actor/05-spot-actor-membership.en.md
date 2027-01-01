---
title: "Spot and Actor Membership"
---

# Spot and Actor Membership

[Spot And Actor topic index](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 04. Actor Model](04-actor-model.en.md) · [Next: 06. Spot Address Messaging](06-spot-address-messaging.en.md)

> **What this chapter defines** — Actor creation, Spot membership, relocation,
> and aggregate relocation. Automatic failover is out of scope.

Automatic failover, where a different runtime takes over relocation after a
process terminates, isn't part of this document's contract.

[Core](../00-foundation/02-glossary.en.md#location-store) only provides raw sockets and
transport. The relationship that identifies an object's current
[Spot](../00-foundation/02-glossary.en.md#spot) — a logical instance with an address and
state, either an Entry Spot or a User Spot — is called
[Actor membership](../00-foundation/02-glossary.en.md#actor-membership). Each language's
framework runtime manages this relationship and the object's relocation state
and lifecycle.

## 1. Identity and Authority

Entry/User/Instance are the three kinds of Spot. ActorId and Spot ID are
logical keys global across the whole Location Store namespace.
[`MeshName`](../00-foundation/02-glossary.en.md#meshname) is an attribute used to decide
where to initially place an object, and isn't part of the authority key.

The [Location Store](../00-foundation/02-glossary.en.md#location-store) records, for each
logical key, which node currently processes the object and which
[Spot](../00-foundation/02-glossary.en.md#spot) an Actor belongs to. This current
processing right and location record is called authority. When an object
moves to another node, the logical key stays the same while only the current
owner information changes to a new value.

`ActorRef`'s and `SpotRef`'s [`ObjectGeneration`](../00-foundation/02-glossary.en.md#objectgeneration)
is a non-zero unsigned 63-bit conceptual value distinguishing an incarnation
re-created under the same logical identity. `ObjectGeneration` is kept even
when membership or the [owner](../00-foundation/02-glossary.en.md#owner) MeshNode changes
within the same incarnation. Instead, the Framework issues a larger
[`AuthorityOwnerGeneration`](../00-foundation/02-glossary.en.md#authorityownergeneration) —
a value marking the order in which the authority owner
changed for the same object incarnation — to distinguish the new owner.

Authority recorded in the Location Store includes the following information.

| Item | Meaning |
|---|---|
| Current owner | Points to the owner currently processing the Actor/Spot. |
| Spot membership | Points to the Entry Spot or User Spot the Actor currently belongs to. |
| `ObjectGeneration` | Distinguishes an incarnation re-created under the same logical identity. |
| `AuthorityOwnerGeneration` | Distinguishes a previous owner's work when the owner changes within the same incarnation. |
| `StoreVersion` | Verified so CAS applies only when it matches the read authority's state. |
| The current owner lease | Verifies whether the owner lifecycle recorded in authority is still valid. |

The runtime route cache is only a snapshot of the
[authority](../00-foundation/02-glossary.en.md#authority) row — the cache alone doesn't
determine current authority. Join, leave, relocation, destroy, and close all
only use a transaction that verifies the expected `StoreVersion`, generation,
and [owner lease](../00-foundation/02-glossary.en.md#owner-lease).
For both same-node and cross-node joins, a transaction adding membership to a User Spot checks the
target Spot authority's SpotId, `ObjectGeneration`, and `StoreVersion`, and the validity of the
owner lease recorded in that authority, as commit conditions. Application join approval or a
locally active Spot doesn't replace those conditions.
When a relocation aggregate commit moves that Spot authority in the same commit, "the owner lease
recorded in that authority" is the target owner lease this commit records. For a Spot that isn't moved
with it, it's the lease recorded now. This lease condition belongs to adding membership; it isn't a
target liveness check on the commit itself ([Location runtime §9.1](../05-location-relocation/01-location-runtime.en.md#91-when-restore-data-becomes-the-official-data)).

The Object Client or Server role requires a Location Store. Without a Store,
it's rejected at startup, and a hidden local Store or a runtime-local object
manager with a reduced meaning under the same name isn't created. Manual
topology with object role `None` can only use Node direct and Channel
operations.

## 2. The Process That Confirms Only One Object Is Created

Even if several nodes try to create the same Actor or Spot at the same time,
the factory must only start at the one location that obtained creation
authority. The framework ensures a single authority by reserving, in the
Location Store, both the object to create and the target node's capacity
together. This record is called a placement reservation.

**For all three kinds the selected target requests the reservation with itself as owner.** The source picks the target and
sends what it needs; it reserves nothing. The reason and the exact conditions are in
[Location runtime §7](../05-location-relocation/01-location-runtime.en.md#7-creating-an-actor-or-user-spot).
What the source sends to the target depends on how the object is created.

| Creation method | What the source sends to the target |
|---|---|
| Actor/User Spot manager create | The creation request, in command 47 for a User Spot and command 49 for an Actor. |
| [Instance Spot](../00-foundation/02-glossary.en.md#entry-spot-user-spot-and-instance-spot) created via [Spot direct](../00-foundation/02-glossary.en.md#spot-direct)(specifying one global [Spot ID](../00-foundation/02-glossary.en.md#spot-id) — a globally unique logical address identifying a Spot — to send/request to that Spot) [cold activation](../00-foundation/02-glossary.en.md#cold-activation) | The first message and the creation info. The target requests a reservation only when it has no currently usable Spot. |

The common result of both methods is the same. The Location Store grants
creation authority to only one target, and other targets don't start a
separate [factory](../00-foundation/02-glossary.en.md#factory).

The unchanging name used to register an object factory and compare whether
objects have the same type is called the stable type.

Remote Actor and User Spot manager create sends a separate terminal service operation to the target. This operation
fixes the source and target node lifecycle, global key/[stable type](../00-foundation/02-glossary.en.md#stable-type), the
creation request, and the deadline. The target runs the reservation, factory/initialize, and Commit in that order.
Location row polling or an application control packet isn't the terminal result.

Remote User Spot close is also a separate terminal service operation
carrying the `SpotRef` being closed, owner generation/`StoreVersion`, and target
lifecycle. The target checks active Actor membership and relocation state
before admission.

1. If a record of the same ID remains, the decision in
   [Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas) comes first. The steps below start from
   `Missing`. The runtime fixes the global key, stable type, optional Mesh/placement,
   and creation input, then selects a positive-node-wide-weight
   candidate satisfying role, type capability, and typed population
   capacity.
2. The source submits the creation request of an Actor or User Spot, or the first-message activation envelope of an
   Instance Spot, to a candidate target, and the target calls `Reserve`. If the target can't create the object, the
   source picks the next candidate or reads the current record again, depending on the answer.
3. Store `Reserve` changes the object state from `Missing` to `Creating`,
   and fixes the allocation and typed capacity bundle needed to create that
   object on the target as `Reserved`, in the same transaction. This
   authority state change is called the `Missing → Creating` transition.
4. Only the target that succeeds in this reservation runs factory and
   initialize. A target that requested concurrently but failed the
   reservation doesn't separately create the same object.
5. If the creation callback approves, the Store's terminal `Commit` changes
   the same fence to
   [`Ready`](../00-foundation/02-glossary.en.md#ready) — the state where Spot
   creation/initialization and Location Store recording have finished so it
   can receive application messages — transitions allocation and typed
   capacity bundle from `Reserved → Active`, and publishes a `Created`
   result.
   Instance Spot has no separate application creation approval — it submits
   the first message included in the envelope to the local queue once,
   after the activation barrier.
6. If the creation callback declines, the same terminal `Commit` doesn't
   create Ready or active capacity — it cleans up the Creating authority and
   reserved allocation/typed capacity bundle and publishes a `Rejected`
   result.
7. On a callback exception, that target cleans up the Creating authority and the `Reserved` allocation/typed
   capacity bundle and publishes a `Failed` failure. When the deadline or a shutdown cancels the callback, `Abort`
   cleans up the same things and creates no terminal record. A reservation left behind by node termination is cleaned up by
   recovery cleanup's `Abort`, which creates no terminal record (the terminal-record
   paragraph below).

The reservation carries which object to create on which target, and the
information needed to verify capacity and current owner. Precisely, it
fixes object kind, global key, stable type, target descriptor, typed
capacity bundle, the current owner lease, and `StoreVersion`. Creation authority
isn't judged by a fixed expiration TTL. Recovery, handoff to a different
target, and cancellation are decided by checking the recorded `Creating`
state and target owner lease together. Actor and Spot share this common
reservation operation.

An encoded creation request is at most 1 MiB. The source sends it to the target, and it isn't stored in the
Location Store. Only the target that obtained creation authority passes this request to the factory. Since factory execution and initialization
can run more than once per `(logical key, ObjectGeneration, attempt)`, they must
safely handle re-execution with the same input.

The staging instance an Actor factory builds is passed to the Entry Spot's
`OnCreateActor`. The callback returns approve/decline and an optional
reply. If approved, initial Entry membership/Ready authority/active
capacity and a `Created` terminal record are published together. If
declined, Ready and message admission aren't opened — the Creating
authority/pending capacity are cleaned up and a `Rejected` terminal record
is published. A callback exception is an existing typed creation failure —
it isn't an application rejection.

A caller that requested concurrently but didn't obtain creation authority
doesn't start a separate factory. A different operation waits for the
authority change. Once authority becomes Ready, `GetOrCreate` receives
`Existing` and `Create` receives `AlreadyExists`; if it becomes Missing via callback rejection or failure cleanup, it competes
for a new reservation to process its own creation request. It doesn't share
an earlier operation's `Rejected` state or application reply. One terminal
call deadline applies across the whole of resolve, waiting, reservation,
factory, and [Ready](../00-foundation/02-glossary.en.md#ready) preparation. If the
[deadline](../00-foundation/02-glossary.en.md#deadline) expires before the operation's
completion condition is met, the framework raises the
[`DeadlineExceeded`](../00-foundation/02-glossary.en.md#deadlineexceeded) exception. If
a caller re-checking the Creating state reaches this deadline, that caller
ends with `DeadlineExceeded`, but the creation attempt itself isn't
considered failed. The next call re-checks the Store's current authority and
retained terminal record to clean up or continue an interrupted attempt.
`Missing`, `Creating`, and Store failure aren't stored in a negative cache.

If multiple processes concurrently call `GetOrCreate` for the same
ActorId, only the target whose `Reserve` succeeded runs factory and
`OnCreateActor`. If the same Actor is Creating, other callers don't create a
new reservation — they wait for the authority change.

```text
Missing
  → Reserved(R1)
      ├─ Created(R1, ActorRef, ReplyRef?)
      ├─ Rejected(R1, ReplyRef?)
      └─ Failed(R1, Failure)
```

`Created` and `Rejected` are normal
[terminal results](../00-foundation/02-glossary.en.md#creation-terminal-result) of the
reservation winner operation. A callback exception is `Failed`; recovery
cleanup is `Abort`, which creates no terminal record. `Existing` is the
lookup result of a different operation that found a Ready Actor, and
doesn't create a new reservation or callback.

A `Created` terminal publish also performs the Ready authority and active
capacity transition together. A `Rejected` terminal publish doesn't create
Ready authority or active capacity — it cleans up Creating authority and
reserved capacity. A terminal record is identified only when the source Node
RID/lifecycle generation/`OperationId` all match, and is used only when the same
operation arrives again. The `creation-operation-terminal-v2` semantic envelope —
with no request correlation or reply route — and its SHA-256 are preserved
up to 5 minutes after the original deadline. When the same operation arrives
again, the framework encodes a new command reply using that request's
correlation and reply route. The sender doesn't send the operation again
([Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification)).

An Entry Spot isn't published to descriptor and resolver before finishing
startup initialization. Actor creation completes initial Entry Spot
membership and the Ready barrier in the same lifecycle, without calling
`OnActorJoin` or `OnJoinedActor`.

## 3. Actor Membership for Entry Spot and User Spot

The three Spot kinds' creation methods and functional differences, and the
Entry Spot's overall role, are defined by
[Spot Model](01-spot-model.en.md). This section only defines the order in
which Entry/User Spot handles Actor membership.

When an Actor is created, the Entry Spot of the selected owner
[MeshNode](../00-foundation/02-glossary.en.md#meshnode) handles initial membership. Actor
business messages are delivered directly to the Actor queue, without going
through an Entry Spot or User Spot callback.

The placement of Actor payload on the Actor queue and the gate that
determines handler execution authority are separate contracts. The execution
gate assignment for Entry Spot Actors and User Spot Actors, the scope where
`Yield` is allowed, and the registration rules/timeout limits of
Actor Join `Defer()` are owned by
[Actor Model §3](04-actor-model.en.md#3-actor-queue) and apply as-is
regardless of membership state.

A User Spot serializes Join request processing, joined, leave, and
disconnected lifecycle control on that Spot's control queue. The order of
packet/timer turns and callbacks on the same Spot is set by the Spot turn.
Instance Spot isn't an Actor membership target.

The Actor disconnected callback runs from either the current binding
snapshot of a physical Session disconnect, or an explicit logical
notification from public `NotifyDisconnected`. The framework runs it at
most once per binding identity, and doesn't interpret it as Actor
destroy, leave, or a membership change. One Actor callback's failure
doesn't block other binding notifications or Session cleanup.

A regular User Spot Close returns public `false` and keeps admission and
authority if even one current Actor membership remains. It can only close
once the caller finishes an explicit leave or destroy. The framework
doesn't secretly move or destroy an Actor.

## 4. Actor Join and Commit Order

`JoinSpot` takes the global Spot ID of the User Spot to move to.
`JoinEntrySpot` doesn't take a target node RID. The framework finds the
target Spot and owner node to use. The target node of `JoinEntrySpot` is chosen by applying conditions 1-5 of
[MeshNode §5.2](03-mesh-node.en.md) to the Actor's Mesh and stable type. Candidates are nodes that register an
Entry Spot type accepting that Actor stable type (descriptor `entryAccepted` is `true`); the Actor's current node
is a candidate under the same conditions. The framework does not prefer the current node and applies the
node-wide placement weight to the remaining candidates. If the selected node is the Actor's current node, the
Join is handled as a same-node Join; if there is no candidate, it ends with `Unavailable`. If the Actor's and target Spot's owner
node differ, Actor relocation is also performed within the same Join
operation. The framework handles same-node Actor Join directly through a
single local Join path and submits neither a Mesh `actorJoin` request nor a
local control record that stands in for one.

The application doesn't directly specify relocation stage, target node,
state adapter, or owner token. The framework decides these values based on
current configuration and authority.

The following C# excerpt is a .NET expression to help understand the common
join behavior. It doesn't require the same signature in other languages;
the full contract is defined by the
[.NET Actor interface](../languages/dotnet/interfaces/06-actors.en.md).

```csharp
public interface IZLinkActorContext
{
    IZLinkActorJoinSpotCall JoinSpot(
        string spotId,
        ZLinkMessage request);

    IZLinkActorJoinEntrySpotCall JoinEntrySpot(
        ZLinkMessage request);
}

public interface IZLinkActorJoinSpotCall : IZLinkActorJoinCall
{
    IZLinkActorJoinSpotCall Timeout(TimeSpan timeout);
}

public interface IZLinkActorJoinCall
{
    void Defer();
}
```

A minimal example of an Actor handler joining a specific User Spot is as
follows. The application only specifies the
[Spot ID](../00-foundation/02-glossary.en.md#spot-id) and the request needed for the
admission decision. The framework finds the current owner, and if it's on a
different node, performs relocation within the same operation.

```csharp
Context
    .JoinSpot(targetSpotId, ZLinkMessage.From(joinRequest))
    .Timeout(TimeSpan.FromSeconds(5)) // applies to the whole of Join plus any needed relocation.
    .Defer(); // registers the Join to run once the current handler ends normally.
```

The Join request is optional. If omitted, an empty request is passed to
the target User Spot's `OnActorJoin` callback. Once `Defer()` is called, the
framework stores an unchangeable copy of the request and an absolute
deadline. This request is only used to judge Join admission — it isn't
reused as a relocation state payload.

`Defer()` can only be called while the current handler's registration scope
is open. An awaited continuation the framework tracks also uses the same
scope. Calling it after the handler ends and the scope is closed is
`InvalidOperation`. Calling it from a background detached task, without
waiting for work the handler started, is an application contract
violation. The framework doesn't guarantee catching such a call before the
scope closes, in every language.

Once the handler ends normally, the framework activates every registered
barrier. If the handler ends with an exception, cancellation, or request
reply encoding failure, every barrier is discarded. Once reply encoding
finishes, Join isn't canceled even if the caller closed the connection or
transport couldn't accept the reply.

<a id="actor-join-completion"></a>

The framework notifies the application of the Join result via an Actor
Join completion callback, together with a non-zero 128-bit `OperationId`.
This callback delivers the final result of a Join that proceeded
asynchronously after the handler ended. `Accepted` is received by the
target Actor that committed the location change. `Rejected` and `Failed`
before relay-ready is accepted are received by the existing source Actor.
After relay-ready is accepted, the Framework chooses the Actor that receives the completion callback from the confirmed
owner.

- If success of the source `Preserve` in
  [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover)
  is confirmed, the source Actor receives `Failed(DeadlineExceeded)`. The source runs this completion callback and
  then resumes the retained work behind the barrier in its original acceptance order.
- If the target commit is confirmed, the source Actor receives no result. The target Actor receives it.
- While neither is confirmed, neither the source nor the target delivers a result. If the source lease ends before
  the source confirms that it is still the owner, the source Actor does not receive `Failed`.

One `OperationId` has one result. When the source Actor received `Failed` for a Join, the target Actor receives no
result for it, and the reverse is also true.

Before the target's `OnJoinedActor` callback finishes, the completion
callback and application payload waiting behind it aren't run. The
source's `OnLeaveActor` notification is sent one-way. This notification's
completion or failure doesn't block completion. A separate cleanup stage
for resources left on the source isn't added to the Join procedure.

Regardless of whether a bound Session exists, once the target's
`OnJoinedActor` callback ends, the target Actor receives the `Accepted`
result via the Join completion callback. Once this callback ends, the
target Actor processes pending messages. If there's a bound Session, the
Session owner seals that binding before relocation starts. After target
preparation and the target-only Location Store CAS, the Session owner
changes the binding route and current `ActorRef` location snapshot to the
target and releases the seal. The Session neither selects the target nor
changes the Location Store. A message arriving on the pre-update route is
delivered to the target Actor by the source's
[Message Follow](../00-foundation/02-glossary.en.md#message-follow) route — the behavior
that, even after an Actor is relocated, still delivers a message arriving at
its previous owner on to the new owner. The
procedure by which the Session owner performs this seal, validation,
and route switch is owned by
[Session-Actor Binding §8](../04-session/02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation).

The completion, `OperationId`, optional reply, and retry cursor of a
same-node and cross-node Join are preserved only while the current source
and target processes are running. The relocation payload is kept in source
memory and used to deliver state and queue directly to the target during a
normal handoff, and isn't used as the basis to automatically replay
completion after process termination.

`OperationId` is the idempotency ID the application uses to distinguish
completion callback retries as the same work. It's a different value from
`RelocationId`, which identifies the whole relocation, the placement
reservation ID, or an [aggregate commit ID](../00-foundation/02-glossary.en.md#bounded-aggregate-commit) confirming several Store entries
together.
| Completion outcome | Actor that runs the callback | Information the application receives |
|---|---|---|
| `Accepted` | The target Actor that committed the location change receives it. For a same-target no-op, the current Actor receives it. | Receives the current `ActorRef` and the optional reply the target User Spot's `OnActorJoin` callback returned. |
| `Rejected` | The existing source Actor receives it. | Receives the optional reply the target User Spot's `OnActorJoin` callback returned. |
| `Failed` | Before relay-ready is accepted, the source Actor receives it. The source Actor also receives it afterward if success of the source `Preserve` is confirmed. If it fails on the same target runtime after target commit, the target Actor may receive it. If the process terminates, the callback isn't re-run on a different runtime. | Receives a typed framework error kind. |

The target doesn't send a separate completion reply to the source after
queue opening and lifecycle finish. The source sends cutover one-way and
proceeds with Message Follow cleanup. For a bound Actor, the target runtime
notifies the Session owner of the target route application and seal
release one-way.

<a id="join-failed-kind"></a>
The error kind delivered by `Failed` distinguishes the point of failure as
follows. A result where the target's `OnActorJoin` callback normally
declines isn't an error, so it's `Rejected`, not `Failed`.

| Point of failure | `Failed.Kind` |
|---|---|
| The requested User Spot can't be found. | `NotFound` |
| There's no Entry Spot to move to, or no compatible target node. | `Unavailable` |
| The target node cannot take any more. | `Unavailable` |
| The Actor's relocation policy forbids cross-node moves. | `Rejected` |
| The location change wasn't committed by the deadline. This includes confirmed success of the source `Preserve` after relay-ready is accepted. If connection loss or handover made the result unknown before both relay-ready acceptance and the deadline, the next row applies. | `DeadlineExceeded` |
| Before relay-ready is accepted and before the deadline expires, the connection to the target is lost or handed over and the result becomes unknown, and success of the source `Preserve` is confirmed. This also holds if the deadline passes while `Preserve` is being confirmed ([Relocation flow §9](../05-location-relocation/04-relocation-flow.en.md#9-timeout-failure-and-cancellation)). | `Unavailable` |
| Capture/factory/restore/staging fails with an internal error. | `InternalFailure` |
| Authority generation issuance fails with `GenerationExhausted` as defined in [Location runtime §3.2](../05-location-relocation/01-location-runtime.en.md#32-object-re-creation-and-owner-change-use-different-generation-numbers). | `InternalFailure` |
| Chunk assembly or checksum verification of the transferred relocation payload fails. | `DataLost` |
| The Actor generation differs from the current value. | `InvalidOperation` |
| The owner or membership fence differs, or the Actor is moving. This also includes a membership change to the target User Spot rejected under the `SpotWide` aggregate constraints in [Location runtime §8.1](../05-location-relocation/01-location-runtime.en.md#81-values-distinguishing-the-same-move-and-target-request). | `Unavailable` |
| Runtime shutdown started first and interrupted before relay-ready was accepted. | `ShuttingDown` |
| The target User Spot was discarded under [Location runtime §5.1](../05-location-relocation/01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin) and interrupted before relay-ready was accepted ([Relocation flow §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover)). | `Unavailable` |

`Accepted` means location and membership change was committed. It doesn't
mean the completion callback execution has finished too. The framework
runs the completion callback after processing the lifecycle callback and
source membership cleanup. If completion keeps failing, the Actor is kept
sealed, and regular messages behind the barrier aren't run. A regular request that arrives after that isn't left waiting: it ends at
once as `Unavailable` without running. A sender on another node gets the same `Unavailable` (handoff, Message Follow,
and the relocation terminal relay carry the error kind unchanged).
`OnJoinedActor` and the completion callback run after the location change is committed, so an
exception from them or a failed application send inside them does not undo the committed `Accepted`
or target publication, nor turn them into a failure.

When one handler registers Joins for several Actors, each Join is an operation
for its own Actor. "The Actor is moving" in the table above is cleared when that
Actor's own Join terminal and the completion ordering of its
[Deferred Join barrier](../00-foundation/02-glossary.en.md#deferred-join-barrier)
have finished. Completion of other Actors' Joins registered by the same handler is
not a condition for clearing it.

A same-node join isn't relocation, so it's allowed even if the relocation
policy is `DisableRelocation`.

If the Actor already belongs to the requested User Spot, or an Entry Spot
Actor calls `JoinEntrySpot` again, the framework submits an `Accepted`
completion with no actual move. In this case the Location Store,
membership, and capacity aren't changed. It also doesn't call
`OnActorJoin`, `OnJoinedActor`, or `OnLeaveActor`.

If Join and host maintenance start at the same time, whichever sealed or
claimed the work first takes priority. If the Join claim comes before
`Relocate`, maintenance waits until Join reaches a terminal state. If the
`Relocate` seal comes first, Join ends with `Unavailable`. If the
[Shutdown](../00-foundation/02-glossary.en.md#shutdown) — the state where the runtime is
in the process of terminating and can't accept new operation admission —
admission seal comes first, Join ends with `ShuttingDown`.

If the same handler that registered a barrier sends a request to that
Actor and waits for the reply, a cycle can form where the request and
handler each wait for the other to finish. The framework rejects it with
`InvalidOperation` before submitting the request to the queue.

### 4.1 Comparing Entry Spot and User Spot Callbacks

Entry Spot and User Spot are different Spot instances. A User Spot decides
whether to accept an Actor in `OnActorJoin`. Entry Spot has no such
callback. In a regular same-node membership change, once committed, it
runs the target Spot's `OnJoinedActor` and the source Spot's
`OnLeaveActor`. In a cross-node Join, it first processes the restore
request and source relay. After the target restore and membership commit
finish, it calls the target Spot's `OnJoinedActor`, and sends the source
Spot `OnLeaveActor` one-way.

When first placing a new Actor into an Entry Spot, the Entry Spot's
`OnCreateActor` is used. When moving from Entry Spot to User Spot, the
target User Spot's `OnActorJoin` decides admission. When returning from
User Spot to Entry Spot, membership is committed with no admission
decision. Both regular moves use the target's `OnJoinedActor` and the
source's `OnLeaveActor` after commit.

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryTextColor": "#111827", "secondaryTextColor": "#111827", "tertiaryTextColor": "#111827", "textColor": "#111827", "lineColor": "#374151", "actorBkg": "#ffffff", "actorBorder": "#111827", "actorTextColor": "#111827", "signalColor": "#111827", "signalTextColor": "#111827", "labelBoxBkgColor": "#ffffff", "labelBoxBorderColor": "#111827", "labelTextColor": "#111827", "noteBkgColor": "#ffffff", "noteBorderColor": "#374151", "noteTextColor": "#111827"}}}%%
sequenceDiagram
    participant E as Entry Spot
    participant F as Framework
    participant U as User Spot

    rect rgb(235, 245, 255)
        Note over E,F: Initial membership of a new Actor
        F->>E: call OnCreateActor
        alt approved
            E-->>F: return Accepted with an optional reply
            F->>F: confirm the Actor and Entry membership as Ready
        else declined
            E-->>F: return Rejected with an optional reply
            F->>F: clean up the staging Actor and reservation
        end
    end

    rect rgb(240, 255, 240)
        Note over E,U: Moving from Entry Spot to User Spot
        F->>U: call OnActorJoin (passing Actor ID and join request)
        alt approved
            U-->>F: return Accepted with an optional reply
            F->>F: confirm User Spot membership
            F->>U: call OnJoinedActor
            F->>E: call OnLeaveActor
        else declined
            U-->>F: return Rejected with an optional reply
            F->>F: keep Entry Spot membership
        end
    end

    rect rgb(255, 245, 235)
        Note over E,U: Returning from User Spot to Entry Spot
        F->>F: confirm Entry Spot membership
        F->>E: call OnJoinedActor
        F->>U: call OnLeaveActor
    end
```

So an Actor returning from a User Spot to an Entry Spot isn't a new Actor.
The target Entry Spot doesn't call `OnCreateActor` or `OnActorJoin` — it
only runs `OnJoinedActor`, while the source User Spot runs `OnLeaveActor`.

<a id="leave-actor-completion"></a>
**`LeaveActor` completes successfully once the membership commit to the Entry Spot is settled.** It doesn't wait
for the Entry Spot's `OnJoinedActor` or the source User Spot's `OnLeaveActor`, which run afterward, and a failure of
those callbacks doesn't change the result. When it is confirmed that the commit wasn't made, the Actor stays in the
source User Spot, and the call ends with an error of the same kind as [Join's `Failed.Kind`](#join-failed-kind). While
the Store's answer is indeterminate, the call waits until it is settled according to
[Location runtime §10](../05-location-relocation/01-location-runtime.en.md#10-when-a-store-response-isnt-received), and ends with `Unavailable` if the owner
lease expires first.

- The call waits for the commit wherever it is made: a handler, a timer, or a lifecycle callback. Meanwhile the runtime
  releases the execution rights that the commit needs. The commit of a leave called from a lifecycle callback runs
  inside the [lifecycle lane](../01-execution/02-handler-turn-and-execution-gate.en.md#execution-lanes) item that the
  callback belongs to, and doesn't start the lane's next item. A callback that moves itself or another member out and waits therefore never deadlocks.
- A User Spot's `OnJoinedActor` can move out the Actor that has just joined. The "moving" check of that Join doesn't
  apply to this call. The result of the Join stays `Accepted`, and the same Actor, now in the Entry Spot, receives it in
  its completion callback after `OnJoinedActor` ends. The Actor's next message runs after both this completion callback
  and the Entry Spot's `OnJoinedActor` have ended.
- After the commit, the Actor's next message doesn't run until the Entry Spot's `OnJoinedActor` ends, and the cleanup of a
  destroy doesn't start before that callback. The source User Spot's `OnLeaveActor` runs before a later Close of that Spot.
- If the Actor is already in that node's Entry Spot, the call succeeds without changing anything. If the Actor is a
  member of another User Spot, the call ends with `NotFound` and doesn't move it.
- Cancellation by the caller ends only the wait. A commit that has started continues.

### 4.2 The Order for Joining an Actor to a Spot on a Different Node

The single source for the complete owner transition, ordered relay, target
queue merge, and Location Store CAS is
[Complete Actor And Spot Relocation Flow](../05-location-relocation/04-relocation-flow.en.md). This
section defines only target admission, membership, and lifecycle callbacks
specific to Actor Join within that common flow. When a moving Actor is
bound to a Session, step 8 of the 8-step flow below defines when the target
runtime submits command 44 `sessionRelocationRoute`. The composition of
command 44 and the Session owner's handling are owned by
[Session–Actor binding §8](../04-session/02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation).

In an Actor Join to another node, the target's admission wire reply reports the target's
acceptance and its temporary queue and factory preparation; it doesn't confirm the owner or
membership commit. The conditions for the target-only CAS and the handling under settled authority follow
[Complete Actor And Spot Relocation Flow §4.4–§4.6](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover);
settlement and resubmission after an indeterminate CAS response follow
[Location runtime §10](../05-location-relocation/01-location-runtime.en.md#10-when-a-store-response-isnt-received), as referenced there. A failure
after the admission reply is accepted doesn't produce a second reply to the same wire request;
Actor Join completion reports it according to the settled authority.

Once an Actor handler calls `JoinSpot(...)` or `JoinEntrySpot(...)` and
calls `Defer()` on the returned call object, the framework runs the Join in
the following order after the handler ends normally.

1. The handler calls `JoinSpot(...)` or `JoinEntrySpot(...)` and executes
   `Defer()`. `Defer()` only registers the Join. Before the handler ends
   normally, no Actor is created and no message is sent.
2. Once the handler ends normally, the framework confirms the target. If
   the target is a User Spot, it passes `ActorId` and the join request to
   the target's `OnActorJoin`. While processing this approval request, and
   before returning `Accepted`, the target also finishes registering the
   [relocation temporary queue](../00-foundation/02-glossary.en.md#relocation-temporary-queue)
   for the ActorId and `ObjectGeneration` and preparing factory execution.
   The factory's stable type is resolved from the Actor's Location Store
   Authority row (`allocation.stableType`, keyed by `ActorId`), matched
   against the join request's actor route fence, not from a type supplied
   on the wire; the cross-language wire form carries no Actor stable type
   (see [51 §9](../02-channel-transport/06-wire-protocol.en.md)). The later
   Restore request doesn't repeat this preparation, so the number of round
   trips stays the same and only the post-seal processing time shrinks.
   The approval reply also carries the target's effective receive limit
   for the [relocation state chunk](../00-foundation/02-glossary.en.md#relocation-state-chunk) —
   the unit the relocation payload is split into for transfer — a
   conservative value based on a stable lower bound that doesn't drop on
   recomputation. If `Accepted`, it continues; if `Rejected`, the target
   removes the temporary queue it registered and the prepared factory
   resources within the same processing, and it ends while keeping source
   membership. If the target is an Entry Spot, the target processes the same approval
   request but doesn't call `OnActorJoin` — temporary queue registration, factory
   execution preparation, and the chunk limit in the approval reply are the same as
   for a User Spot. The node
   receiving the Join request accepts it only through an active local target Spot. A
   target in the `Closing` state follows the `Closing` row of
   [Spot address messaging §9](06-spot-address-messaging.en.md#9-failure-and-observability).
   Otherwise, if the Spot is absent or not yet active, it doesn't create one and rejects the
   request with `Unavailable`.
3. The framework checks the relocation policy and target capacity. If the
   move can proceed, it briefly blocks new message processing on the
   source Actor, captures application state and the current Actor queue,
   and keeps them in source memory. The relocation payload is delivered
   directly from source to target without going through a store. If it's
   `DisableRelocation`, it's rejected at this stage.
4. The source runtime **sends the Actor Restore request to the target
   runtime first**. The Restore request includes a manifest carrying the
   total payload size, chunk count, and checksum, and the payload follows
   in chunks on the same ordered connection — chunk size and checksum
   rules are defined by
   [Complete Actor And Spot Relocation Flow](../05-location-relocation/04-relocation-flow.en.md).
   The target dispatcher uses the relocation temporary queue registered
   during approval processing. Afterward, a message arriving for the same
   Actor goes into the temporary queue without looking up the application
   instance. After verifying the assembled payload's checksum, the target
   creates the Actor and restores application state and the existing
   queue, but doesn't run application work yet.
5. Source ingress hold and pre-boundary relay follow the order in [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover). Target uses the temporary queue registered during Join approval.
6. After cutover verification, the target's owner, membership, capacity, and generation CAS follows [common relocation §4.4–§4.5](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover). This CAS includes the Join membership change.
7. Queue merge and regular-route transition after CAS follow [common relocation §4.6](../05-location-relocation/04-relocation-flow.en.md#46-target-opens-the-queue-progressively-starting-with-existing-work). For a bound Actor, the target then submits the command 44 of step 8. After that, it calls the target Spot's `OnJoinedActor`, sends the source Spot `OnLeaveActor` one-way, finishes the Actor's Join completion callback, then opens dispatch. The target normalizes the authority's relocation record to steady after the completion conditions of [Location runtime §9.3](../05-location-relocation/01-location-runtime.en.md#93-handling-a-request-that-finished-after-the-source-changed) hold. With no accepted request, it attempts normalization once before the Join completion callback. The bound on waiting for that attempt and the remaining cleanup follow [Location runtime §8.3](../05-location-relocation/01-location-runtime.en.md#83-storage-format-of-aggregate-records-and-the-participant-inventory), and the callback and the dispatch opening don't wait for the retries. With accepted requests, it normalizes when it opens dispatch, and reply rows deliver the remaining completion results for them ([Location runtime §9.3](../05-location-relocation/01-location-runtime.en.md#93-handling-a-request-that-finished-after-the-source-changed)). Normalization doesn't wait for row states. With accepted requests, the Join completion callback and the dispatch opening don't wait for that normalization. The source runs the source Spot's `OnLeaveActor` once after it confirms the target commit. If the target deleted the authority after its commit and the source reads `Missing`, this `actorLeft` (29) is the commit evidence ([Location runtime §10](../05-location-relocation/01-location-runtime.en.md#10-when-a-store-response-isnt-received)).
8. For a bound Actor, the target runtime submits a command 44 `sessionRelocationRoute` commit to
   the Session owner one-way as soon as CAS, the queue merge, and the regular-route switch are done
   and it's ready to receive the messages of that Session. It doesn't wait for `OnJoinedActor`, the
   Join completion callback, the dispatch opening, or the normalization of step 7. A message that
   arrives on the new route stands behind the work already merged and doesn't run until dispatch opens.
   [Session–Actor binding §8](../04-session/02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation)
   defines the command's composition and the Session owner's validation, route
   application, held messages, seal, and timeout handling.

Even after an `Accepted` approval, the move may not start due to the later
relocation policy check (`DisableRelocation`), a capacity conflict, or a
state compatibility failure. Prepared resources are identified by an
identity composed of `RelocationId` and target attempt, and if the move
doesn't start, the target removes them once the preparation validity
period passes. The preparation validity period is the target's own default
request timeout, counted from when the target approves that Join as
`Accepted`. The `actorJoin` (28) request carries no deadline, so the target
doesn't use the source's deadline, and it keeps no separate retention time
or copied constant. An Actor Restore request that arrives after the preparation
validity period has passed ends with `Unavailable`, because the target has already
removed the preparation. The first Actor Restore request (command 40) that arrives within the preparation
validity period takes over that target attempt's preparation resources, and once it has
taken them over the target doesn't remove the preparation when the preparation validity
period expires. From then on the deadline is the source operation deadline of command 40
(confirmed: PM decision 2026-12-08). There's no path where a merely-prepared target becomes
owner, and even with the temporary queue registered, no application
handler runs before the Location Store CAS.

Only one relocation temporary queue exists per object. If an approval or
Restore with a different identity arrives before the existing
preparation is cleaned up, the target first aborts and cleans up the
existing preparation state, then builds the preparation for the new
identity — the later attempt wins, and late chunks and Restores of the
previous identity are discarded without being linked to assembly.

A previous move of the same object whose source cleanup hasn't finished
yet isn't a reason to reject the approval. The target admits the request
and waits for that source cleanup to finish before Restore; it doesn't
report the remaining source move as a conflict.

If the target Spot is closed while it waits for the Restore after approval, the target
classifies the result when the Restore arrives with the same acceptance rule as step 2
above — the `Closing` row of [Spot address messaging §9](06-spot-address-messaging.en.md#9-failure-and-observability)
when the Spot is `Closing`, and `Unavailable` when the entry is absent or not active. The
target sends that kind as the `failureCode` of `relocationFailed` (53), and the source settles
the Join with that value without reclassifying it.

After relay-ready, target staging cleanup and source resumption follow authority
settlement in [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover). This is
because, once target commit (the Location Store CAS) succeeds, the move is
considered confirmed, and an already-moved state isn't rolled back even on
failure. This invariant applies in common to Actor Join, User Spot
aggregate relocation (§7), and the §8 failure-handling scope, and every
place below that references this rule points here.

Since `Accepted` and `Rejected` are mutually exclusive results that don't
happen at the same time, they're split with `alt` in the diagram. Whether a
bound Session exists is optional, so only that part is marked `opt`.

```mermaid
sequenceDiagram
    participant Handler
    participant SourceRuntime as Source runtime
    participant SourceActor as Source Actor
    participant SourceSpot as Source Spot
    participant TargetRuntime as Target runtime
    participant TargetTemp as Actor temporary queue
    participant TargetQueue as Target Actor queue
    participant TargetSpot as Target Spot
    participant LocationStore as Location Store
    participant TargetActor as Target Actor
    participant SessionOwner as Session owner

    Handler->>SourceRuntime: [local] call JoinSpot(...) then Defer() on the returned object
    Handler-->>SourceRuntime: [local] handler ends normally
    Note over SourceRuntime,TargetSpot: the flow below is for a User Spot target
    SourceRuntime->>TargetSpot: [request] OnActorJoin · decide whether target Spot accepts Actor
    alt Accepted
        TargetRuntime->>TargetTemp: [local] register relocation temporary queue and prepare factory during approval
        TargetSpot-->>SourceRuntime: [reply] Actor admission Accepted · optional reply and effective receive chunk limit
        SourceRuntime->>SourceActor: [local] block new messages on the source Actor
        SourceRuntime->>SourceRuntime: [local] run Capture · keep payload in source memory
        SourceRuntime->>TargetRuntime: [request] Actor Restore request · includes payload size, chunk count, checksum
        loop transfer payload in chunks
            SourceRuntime->>TargetRuntime: [send] payload chunk · same ordered connection
        end
        TargetRuntime->>TargetActor: [local] assemble chunks, verify checksum · create Actor and Restore application state
        TargetRuntime-->>SourceRuntime: [reply] Actor Restore and relay-reception ready · source still owner
        SourceRuntime->>TargetRuntime: [send/request relay] ingress hold
        TargetRuntime->>TargetTemp: [local] add message to the pre-boundary relay span
        SourceRuntime->>TargetRuntime: [send] cutover · pre-boundary relay sent
        TargetRuntime->>TargetRuntime: [local] verify the complete relay and cutover
        TargetRuntime->>LocationStore: [request] CAS membership/owner if source fence still matches
        LocationStore-->>TargetRuntime: [reply] target membership/owner CAS succeeds
        TargetRuntime->>TargetQueue: [local] merge saved work, pre-boundary relay, remaining temporary work
        TargetRuntime->>TargetTemp: [local] remove temporary queue, switch regular route · dispatch closed
        opt if a bound session exists
            TargetRuntime-)SessionOwner: [send] command 44 sessionRelocationRoute
            Note over TargetRuntime,SessionOwner: Session owner handling follows Session–Actor binding §8
        end
        TargetRuntime->>TargetSpot: [local] call OnJoinedActor
        SourceRuntime-)SourceSpot: [send] OnLeaveActor
        TargetRuntime->>TargetActor: [local] deliver Accepted via the Join completion callback
        TargetRuntime->>TargetQueue: [local] open application dispatch
        TargetQueue->>TargetActor: [local] process messages in queue order
    else Rejected
        TargetSpot-->>SourceRuntime: [reply] Actor admission Rejected with optional application reply
        SourceRuntime->>SourceActor: [local] keep existing source membership
    end
```

This diagram shows only the path that ends normally. If `OnActorJoin`
returns `Rejected` or explicitly fails before relay-ready is accepted,
source membership is kept (see the rule above). `OnLeaveActor` is only sent
after owner commit, so it isn't called on this source-restoration path. The
target uses the relocation temporary queue registered during approval
processing. Messages and requests
arriving in that time wait in the temporary queue and aren't run before
moving to the real Actor queue. If it fails after target commit, it isn't
rolled back to the source. Only while the same target process is running
is it retried within the deadline; if the process terminates, relocation
isn't automatically taken over.

If a reject, timeout, or `Capture`/`Restore` failure occurs explicitly
before relay-ready is accepted, the target application instance isn't
exposed. The relay record the target received is a staging copy, so it's
discarded from the temporary queue without running or creating a terminal
result. The source restores the ingress hold's requests and one-way
messages to the original Actor queue in arrival order. Once the queue is
empty, that temporary queue registration is removed. Source owner, state,
and membership are kept unchanged throughout. After relay-ready, neither a cutover-submit result nor an earlier read naming source reopens source dispatch. A confirmed source `Preserve` fence under [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover) returns retained work to source dispatch; confirmed target commit does not. If the same target process is running, it can retry within the
deadline using the confirmed location information and a resend of the
payload the source keeps in memory. If the target process terminates, a
different runtime doesn't automatically recover it.

[ObjectGeneration](../00-foundation/02-glossary.en.md#objectgeneration) is kept
unchanged. Since the owner changes via a cross-node move, only
`AuthorityOwnerGeneration` increases. The target Context uses the existing
`ObjectGeneration` and the new owner generation. Once the Location Store
CAS succeeds, it blocks the source Context from executing any further
operations.

A message arriving after `Defer()` but before the source seal is captured
together with the current Actor queue and included in the relocation
payload kept in source memory. A message arriving after the source seal is
temporarily held in a relocation ingress hold. This hold has no
relocation-specific record-count or byte bound.

The source runtime keeps relaying the hold's records and later records
arriving on the previous route to the target temporary queue. If
explicitly interrupted before relay-ready is accepted, the hold's records
are restored to the source queue in arrival order and the target temporary
queue is discarded (see the rule above). If owner commit succeeds,
pre-boundary relay and remaining temporary records move in order behind
saved existing work. The source doesn't wait for target dispatch-switchover
completion. After sending cutover, it changes ingress hold to Message
Follow relay and removes the original when the defined Message Follow
duration ends.

In an application-requested User Spot join, the target User Spot's
`OnActorJoin` first decides admission. In a cross-node Join, after the
restore request and source relay, the target restore and membership commit
finish. Then the target's `OnJoinedActor` is called, the source's
`OnLeaveActor` is sent one-way, Join completion finishes, and only then
target dispatch opens. When returning from User Spot to Entry Spot,
`OnActorJoin` isn't called — membership is committed directly. Afterward,
the target Entry Spot's `OnJoinedActor` and source User Spot's
`OnLeaveActor` are called. These callbacks are only used for an
application-requested logical membership change.

The Entry Spot itself isn't a relocation participant, and it isn't
addressable through mesh spot routing — see
[Complete Actor And Spot Relocation Flow](../05-location-relocation/04-relocation-flow.en.md#3-what-moves-as-one-unit).
A framework notification targeting a node's Entry Spot is delivered
node-level and dispatched to the local Entry Spot by the receiving node.
When Host `Relocate` moves a source Entry Spot's Actor to the target
node's Entry Spot, the framework restores state via the Actor adapter.
Owner, membership, queue, timer, and session route also move to the
target. This infrastructure relocation doesn't call the target's
`OnJoinedActor` or the source's `OnLeaveActor`. A dedicated relocation
application callback also isn't provided. During target Actor dispatch,
messages arriving during Restore are held in the relocation temporary
queue. After commit, saved queue and timers, pre-boundary relay, and
remaining temporary messages enter the real Actor queue in order. After the
switchover, Message Follow and target direct messages use the existing
Actor queue path.

## 5. Spot Termination and Lifecycle Callback

A Spot's terminal lifecycle callback is `OnClosing(ClosingContext)`. Since
an Actor always belongs to an Entry or User Spot, a separate per-Actor
closing callback isn't provided. `ClosingContext` provides the closed set of four reasons (`ExplicitClose`,
`HostShutdown`, `RelocationOut`, `IdleEvicted`) and the operation's absolute deadline.
The value, call condition and per-Spot-kind scope of each reason are owned by the table in
[Spot Model §3.4](01-spot-model.en.md#34-the-callback-called-when-a-spot-instance-terminates).

A standalone Actor move doesn't close the Entry Spot itself, so it doesn't
call the Entry Spot's `OnClosing`. Infrastructure relocation also doesn't
call Actor membership callbacks. If Actor membership remains on a User Spot
and explicit close is rejected, `OnClosing` isn't called. On host
`Shutdown`, after bringing accepted handler and timer turns to a terminal
state, Spot `OnClosing` is called while Actor membership and the local
instance are still valid. After callback completion, the Actor/Spot scope
is disposed and Location authority and resources are cleaned up.

If the language runtime has a standard cooperative cancellation
expression, the remaining cleanup budget can be passed to the callback
along with it. A separate framework cancellation type just for Spot
closing isn't created. In a language with no standard expression, only
`ClosingContext`'s deadline is passed. For `HostShutdown`, the framework waits until
the callback returns even after the deadline
([Host relocation §14](../05-location-relocation/05-host-relocation-flow.en.md#shutdown-after-deadline));
for any other reason, it ends the wait for callback completion at the deadline.
A callback still running after that counts as application code that host shutdown
waits for. The application doesn't keep the
context or cancellation signal after the callback. `HostShutdown` doesn't
start relocation or rollback due to callback failure. A callback exception
ends as `ForceStopped/TeardownFailed`; deadline expiry ends as
`ForceStopped/DeadlineExceeded`. Callback execution isn't guaranteed on
process crash or `SIGKILL`. The enum, context, and standard
cancellation expression are set by each language's interface document.

## 6. Relocation Policy Shared by Every Move Path

An Actor's/User Spot's/Instance Spot's
[Object Server](../00-foundation/02-glossary.en.md#object-client-and-object-server-role)
factory must register one of the following policies.

| Policy | Meaning |
|---|---|
| `DisableRelocation` | Rejects cross-node relocation before capture and keeps the source owner and admission. |
| `RecreateOnRelocation` | Runs the target factory and keeps framework queue/timer information, but doesn't deliver an application state payload. `ObjectGeneration` is kept even though a new application object is built, since it's the same logical incarnation. |
| `PreserveStateWith` | Captures application state, at the boundary where the handler ended normally, into an opaque byte sequence via a relocation adapter matching the object kind, and restores it on the target. Framework queue/timer information is also kept. |

Actor uses `ActorRelocationAdapter`. `SpotWide` User Spot and Instance Spot
use `SpotRelocationAdapter`. Since a `PerActor` User Spot's Spot shell
doesn't move application state, only the `RecreateOnRelocation` policy is
allowed, and registering a Spot adapter is a startup configuration error.

Both adapters' operation names are `Capture` and `Restore`. `Capture`
takes the source instance and returns a byte sequence; `Restore` takes the
instance the target factory built and the byte sequence, and applies the
state. It doesn't return an instance.

The application manages byte format, version, compatibility, and
migration. The framework doesn't add a state contract ID, generic state
type, serialization profile, or message codec to the relocation adapter
contract. The framework transfers application bytes as-is, as an opaque
payload, directly from source to target, and only verifies the chunks the
payload was split into and the whole-payload checksum. Chunk size and
checksum rules and the
[in-flight payload budget](../00-foundation/02-glossary.en.md#in-flight-payload-budget),
which limits concurrent transfer volume, are defined by
[Complete Actor And Spot Relocation Flow](../05-location-relocation/04-relocation-flow.en.md).

Relocation adds no separate size bound to the byte sequence returned by
`Capture`. Connection occupancy during transfer is limited by the chunk
size and in-flight budget, and even a payload larger than the budget can
start and complete as chunks flow through in order. An empty byte sequence
is valid application state, and a null result is an adapter contract
violation. Once the callback succeeds, the framework immediately copies the
result or takes ownership of it, so the application doesn't change the
result afterward. Bytes passed to `Restore` are only valid until the
callback completes — the callback must copy them itself to keep them.

Join and host maintenance use the same factory relocation configuration
and adapter registration. The Actor adapter is called when an Actor that
chose `PreserveStateWith` joins a User Spot/Entry Spot on a different node,
or moves via maintenance. In User Spot aggregate relocation, the adapters
of a Spot registered with `PreserveStateWith` and each member Actor are
called separately. The adapter isn't called on a same-node join, a
`DisableRelocation` rejection, or `RecreateOnRelocation`. A per-operation
policy, an omission overload, and a separate adapter registry aren't
provided. Policy and adapter registration don't change after startup.

The stages and sequence diagrams for moving an Entry Spot Actor,
`PerActor`/`SpotWide` User Spot, and Instance Spot in host relocation are
defined by
[Graceful Drain And Handoff §8](../05-location-relocation/05-host-relocation-flow.en.md#9-the-order-for-relocating-one-unit--owned-by-04).

## 7. Maintenance Aggregate Moving a User Spot and Member Actors Together

When host `Relocate` moves a User Spot, it treats that Spot and every
current member Actor at seal time as one aggregate. The application
doesn't choose which participant or relocation phase to include in the
aggregate.

Once the host transitions to `Relocating`, the framework schedules an
infrastructure intent notification on the aggregate's Spot control queue.
This notification isn't an application callback. If a permit isn't
obtained at the turn boundary where the notification is processed, it
doesn't seal — it schedules the next notification instead, so the Spot and
member Actors keep processing application messages and timers.

Aggregate ID is a non-zero 128-bit value. There's no fixed cap on the
total number of Actors that can be included in an aggregate. The actual
total is limited by the membership existing on the source and the
population capacity the target advertised.

The framework doesn't put every participant into one record. It sorts
object kind, global key, ObjectGeneration, owner fence, and policy, then
stores it in the Location Store as several immutable inventory chunks. One
leaf chunk stores at most 1,024 entries, and its encoded size doesn't
exceed 1 MiB. If the list doesn't fit in one leaf, an index chunk is added
to build a tree. Aggregate authority holds only the following values.

| Value | Purpose |
|---|---|
| `AggregateId` and generation | Identifies the same User Spot move and its commit generation. |
| Participant count | The total number of participants — the Spot and Actors — in the tree. |
| Inventory root and digest | Points to the whole list the Location Store uses as authority. |
| Owner | Points to the current owner. The payload to restore originates from source memory, not a store, so authority doesn't point to it. |

```mermaid
flowchart LR
    Members["The User Spot and every member Actor"] --> Split["split into groups of at most 1,024"]
    Split --> C1["Inventory leaf 1"]
    Split --> C2["Inventory leaf 2"]
    Split --> CN["Inventory leaf N"]
    C1 --> Root["Inventory root<br/>count and digest"]
    C2 --> Root
    CN --> Root
    Root --> CAS["Aggregate authority CAS"]
    CAS --> Visible["The Spot and every Actor<br/>use the new owner"]
```

The current owner of an Actor belonging to a `SpotWide` User Spot follows
the User Spot aggregate authority. A per-Actor membership record points at
that aggregate and doesn't publish owner one at a time during relocation.

1. At a Spot queue turn boundary, the source User Spot's join/leave and
   every participant's application admission are reversibly sealed.
2. The participant inventory captured at the seal is stored as an immutable tree, and
   root/count/digest are verified.
3. Every relocation configuration and target type/state-preservation
   adapter capability is checked.
4. Every `PreserveStateWith` participant's state, not-yet-executed message
   queue, and timer logical registration/pending tick are captured, and
   target factory/restore are prepared with admission closed.
5. The prepared target uses one Location Store CAS to transition aggregate
   owner, generation, and inventory root. Once this CAS succeeds, the Spot
   and every member Actor use the new owner together.
6. After the authority commit, target lifecycle callbacks, saved-message
   replay, and automatic framework timer restore finish, and the target
   User Spot and member Actors start processing messages. For each bound
   Actor, target runtime sends the Session owner a one-way route update
   after CAS and queue opening. The Session owner changes that binding
   route and current Actor location snapshot to target and releases the
   seal. Routes and physical STREAM connections of Actors outside the
   aggregate on the same Session are unaffected.

Step 4's restore must finish before step 5's aggregate commit. Since a
`SpotWide` User Spot aggregate moves logical membership as-is, it doesn't
call application membership callbacks for member Actors. Only the
Spot/Actor adapters' restore and Spot lifecycle callback finish before
target admission.

Before commit, the new inventory tree and target staging aren't visible
to the resolver. **If even one participant fails before relay-ready is
accepted, target staging is discarded and the whole aggregate's source
state is kept. Afterward, authority settlement follows [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover). It keeps the same aggregate identity and inventory root; source resumption is decided for the aggregate, not individual participants.** Only while the same target process is running is the
whole aggregate continued; if the process terminates, a different runtime
doesn't take over.

A `PerActor` User Spot doesn't use an aggregate owner change. The
framework prepares a runtime-private Spot shell on the target, finishes
the Spot queue's current turn and in-progress Create/Join, then CASes the
Location Store's Spot authority to the target. The public SpotId and
ObjectGeneration don't change — a temporary public SpotId isn't created
and the SpotId isn't reassigned after target activation.

After the Spot authority commit, new `ToSpot`, Actor Create, and Join go
to the target. The source shell only runs handler and relocation control
for Actors still left on the source. Each Actor is an independent
relocation unit — after sealing the Actor queue, it moves state, the
not-yet-executed queue, timer, and bound-session current Actor location
snapshot to the target. The snapshot keeps the same
ActorId/ObjectGeneration and provides the target MeshName/NodeRid. Once a
per-Actor owner CAS succeeds, a message arriving at the previous owner is
relayed to the target with the same operation identity, ObjectGeneration,
deadline, request correlation, and reply route.

Once the last Actor becomes owned by the target and the source has finished
all already-accepted Spot work and relay, the source shell closes with
`RelocationOut`. During relocation, some Actors may be on the source and
some on the target. This distributed state is only allowed within the
same relocation operation — in steady state, Spot authority and every
member Actor owner must be the same.

If a `SpotWide` User Spot uses the application-signaled relocation
boundary, `RelocationReady().Defer()` registers a framework-owned barrier
after the current turn. After aggregate CAS, queue merge, and the
regular-route switch, the framework calls the Spot's default no-op
`OnRelocationReadyCompleted` callback on the target owner before opening
dispatch. This callback isn't an Actor membership change callback and
isn't delivered to member Actors. An application that overrides the
callback can start the next round or match here.

## 8. Failure-Handling Scope

**An explicit failure before relay-ready is accepted finishes an
`Aborted` CAS, confirms route and source location snapshot cancellation,
cleans up the relocation reservation and target staging, and restores
source state before reopening source admission. After that boundary,
source resumption follows the `Preserve` fence in [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover)** — this is the
common authority rule, and it applies to both Actor Join and User Spot aggregate
relocation (§7). After cutover, an indeterminate Location Store result is settled by the authority
read for the same `RelocationId` under [Location runtime §10](../05-location-relocation/01-location-runtime.en.md#10-when-a-store-response-isnt-received). Target CAS resubmission and staging terminals follow [Location runtime §10](../05-location-relocation/01-location-runtime.en.md#10-when-a-store-response-isnt-received).

If `Capture` fails, no Restore request is sent and the source is kept. If
`Restore` fails, the target staging instance and temporary queue are
discarded. If the same source and target processes are still running and
the deadline remains, a new instance can be created to retry Restore with
the same payload. The re-Restore's payload origin is source memory, not a
store — the source transfers the same payload again. A different target
isn't automatically selected — if it doesn't succeed by the deadline, the
source is kept and it ends with `StateIncompatible` or a `Failed` result
matching the cause.

A failure after the owner and membership commit isn't a source-rollback
condition. While the same target process is running, lifecycle callback
or dispatch switchover can be retried within the deadline, with target
admission closed. If the source or target process terminates, a different
runtime doesn't take over the relocation. If the target terminates after
commit, authority keeps the target, but the object becomes unavailable.
Automatic target replacement and relocation resumption after a process
restart are outside this contract.

Because of retries within the same process, factory, `Restore`, and
lifecycle callback can be called more than once. A callback must converge
even when it receives the same object generation and input again, and
must not assume exactly-once external side effects. A previous owner that
resumes after a process pause can't perform new message, timer, phase update,
or cleanup work, due to a stale
[AuthorityOwnerGeneration](../00-foundation/02-glossary.en.md#authorityownergeneration),
owner lease, and the
[execution right decision](../05-location-relocation/01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin).

## 9. Message Follow

After commit and within `MessageFollowDuration`, the source relays
messages arriving at the old address to the committed target (except under
[Location runtime §10](../05-location-relocation/01-location-runtime.en.md#10-when-a-store-response-isnt-received)'s chained-move exception). Relay
doesn't read the Store or run an application handler, and it preserves
original operation identity, generation, payload, and reply route. After
route duration ends, a request arriving at the old address ends with
`Unavailable`.

Message Follow isn't a resend queue waiting for a Session route update.
Even after the target sends the Session route update, it remains for the
defined period to handle server messages already sent to the old address.
There's no global ordering promise between messages from different
connections.

## 10. Bound Session

The physical STREAM connection, Session identity, and ObjectGeneration
remain when an Actor moves. §4.2's 8-step flow (in particular step 8)
defines the Actor/target-side procedure for the seal installation, held
message storage, route validation and switch, and timeout handling that
the Session owner is responsible for throughout the whole relocation flow,
and
[Session-Actor Binding §8](../04-session/02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation)
owns the Session-owner-side validation and processing procedure — this
document points to that document rather than restating it.

The Session route contract is defined by
[Session-Actor Binding §8.2](../04-session/02-session-actor-binding.en.md#82-control-messages-42-43-44).

## 11. Implementation and Contract-Test Verification Requirements

- An object role doesn't start up without a Store and doesn't create a
  hidden local manager.
- A creation reservation atomically fixes global key authority and
  pending capacity.
- Even when the same Actor creation is requested concurrently, only the
  target whose `Reserve` succeeded runs factory and the creation callback, while
  the other requests wait for the authority change.
- Once Ready, a different operation receives `Existing` for `GetOrCreate` and
  `AlreadyExists` for `Create`, and it competes for a
  new reservation after cleanup — only a resend with the same source
  lifecycle/`OperationId` replays the terminal.
- `Rejected` and `Failed` don't create Ready authority or active
  capacity — they return pending capacity.
- A terminal record allows replay of the same operation for 5 minutes
  after the original deadline, and if there's no Ready authority after
  TTL, it can be re-created via a new reservation.
- The target User Spot's `OnActorJoin` runs before `Capture`, and an
  explicit failure before the relay-ready reply is accepted keeps the
  whole source. Later source resumption follows common relocation §4.4's `Preserve` fence.
- When connection loss or handover makes the result unknown before the relay-ready reply is accepted, the source starts
  `Preserve` right away without waiting for the deadline. If success of `Preserve` is confirmed before the deadline, only the
  source Actor receives `Failed(Unavailable)`, once. The result is still `Unavailable` if the deadline passes while `Preserve`
  is being confirmed. The source does not resume before that success is confirmed.
- When relay-ready is accepted, no target commit happens by the deadline, and success of the source `Preserve` is
  confirmed, the source Actor receives `Failed(DeadlineExceeded)`. Only after that callback ends does it process the
  messages behind the barrier, in their original acceptance order. The target Actor receives no result for the same
  `OperationId`. `Failed` is not delivered while the result of `Preserve` is unknown. If the source lease ends while it
  is unknown, a late success reply of `Preserve` runs neither the source callback nor the retained work.
- Actor join doesn't provide `Yield`, regardless of execution mode.
- `Defer()` leaves only Join registration and an inactive barrier on the
  current handler, without a target lookup or Store I/O, and runs once
  the handler's last continuation ends normally.
- If the handler fails, every barrier that handler registered is
  discarded.
- A cross-node Join request and reply follow the service wire's
  application-payload size rules, and a registration whose timeout is out
  of range fails synchronously with no partial record.
- If the timeout is omitted, the framework uses 5 seconds and fixes a monotonic absolute
  deadline at `Defer()` time.
- Rejects `Defer()` after the registration scope closes, and treats a
  call from a detached task as an application contract violation.
- A `SpotWide` member Actor's request/worker `Yield` keeps the Actor
  queue claim, so the continuation completes before the same Actor's next
  job.
- An awaited request, from the same handler, to an Actor with a barrier
  is rejected with `InvalidOperation`.
- In a race between Join and Relocate/Shutdown, whichever claim/seal is
  confirmed first decides wait, `Unavailable`, or `ShuttingDown`.
- A same-target User Spot Join and an Entry Spot Actor's `JoinEntrySpot`
  complete with `Accepted` and no Store mutation or lifecycle callback.
- A reply encoding failure discards the barrier, but a caller disconnect
  or transport admission failure after encoding doesn't cancel the Join.
- A cross-node join uses the shared factory policy, and a same-node join
  isn't blocked by `DisableRelocation`.
- Actor `ObjectGeneration` is kept in same-node Join, cross-node Join, and
  `RecreateOnRelocation`, and `AuthorityOwnerGeneration` only increases on
  a cross-node owner change.
- Actor authority, source/target membership, capacity, and aggregate
  generation are confirmed in one bounded aggregate commit, and the same
  aggregate isn't committed again for post-processing.
- The public [Actor Join `OperationId`](../00-foundation/02-glossary.en.md#actor-join-operationid)
  is only used for completion idempotency, and `RelocationId`, reservation
  ID, and aggregate commit ID aren't reused.
- A message after `Defer()` but before the source seal goes in the Actor
  queue behind the barrier; only a post-seal message is held in the
  [relocation ingress hold](../00-foundation/02-glossary.en.md#relocation-ingress-hold).
- A cross-node Join's target registers the relocation temporary queue
  during Join approval processing, before the Actor instance — the same
  for a User Spot join and an Entry Spot join. A message in this queue during Restore doesn't run an
  application handler.
- If Join approval is `Rejected`, no temporary queue or prepared factory
  resources remain on the target.
- Even a target that finished preparation in the approval round trip
  doesn't run an application handler before the Location Store CAS, and
  if the move doesn't start, the prepared resources are removed after the
  preparation validity period.
- If an approval or Restore with a different identity arrives while
  an existing preparation remains, the existing preparation is cleaned up
  first and the later attempt wins.
- The approval reply carries the target's effective receive chunk limit.
  The approval reply of `JoinEntrySpot` does the same.
- A `Restore` retry's payload origin is a resend from source memory, not
  a store.
- Queue merge and source recovery follow [common relocation §4.4–§4.6](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).
- A duplicate Restore with the same `RelocationId`, target attempt, and
  owner generation doesn't restart the work — it uses the existing
  temporary queue and progress state.
- Join callback and dispatch order follow [§4.2](#42-the-order-for-joining-an-actor-to-a-spot-on-a-different-node).
- `PreserveStateWith` restores application state at the handler-end
  boundary along with framework queue/timer; `RecreateOnRelocation`
  restores only framework queue/timer, without application state.
- A User Spot and member Actors switch together in one Location Store
  conditional batch CAS performed by the target.
- A post-commit failure doesn't roll back just some participants to the
  source.
- Message Follow only uses a committed route. Its relay queue has no
  relocation-specific item-count or byte bound, and it preserves
  [operation identity](../00-foundation/02-glossary.en.md#operation-identity).
- `LeaveActor` completes successfully after the commit even while the Entry Spot's `OnJoinedActor` is kept from
  starting. After it starts, the Actor's next message still doesn't run until it ends.
- When it is confirmed that the commit wasn't made, `LeaveActor` ends with an error and the Actor receives messages in
  the source User Spot again.
- Waiting for another member's `LeaveActor` in a User Spot's `OnActorJoin` and `OnJoinedActor`, for the `LeaveActor` of
  the Actor that has just joined in `OnJoinedActor`, and for an Actor's own `LeaveActor` in its handler completes
  successfully in both `SpotWide` and `PerActor`.
- When the last member's `LeaveActor` is awaited and the Spot is closed right after, `OnLeaveActor` runs before `OnClosing`.
- `LeaveActor` for a member of another User Spot ends with `NotFound` and leaves that membership unchanged. For an
  Actor already in the Entry Spot it succeeds and calls no callback.
- A bound STREAM connection doesn't move. In one Session owner, current
  Session, binding generation, and relocation identity are checked, and
  only that Actor route and location snapshot change to the target.
  ActorId/ObjectGeneration are kept.

---

[Spot And Actor topic index](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 04. Actor Model](04-actor-model.en.md) · [Next: 06. Spot Address Messaging](06-spot-address-messaging.en.md)
