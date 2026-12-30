---
title: "Spot Address Messaging"
---

# Spot Address Messaging

[Spot And Actor topic index](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 05. Spot And Actor Membership](05-spot-actor-membership.en.md) · [Next: 07. Stage Wrapper On Spot](07-stage-wrapper-on-spot.en.md)

> Defines how to create and look up a global SpotId, how to call a
> [Spot](../00-foundation/02-glossary.en.md#spot) — a logical instance with an address and
> state, reachable by the same global Spot ID even when its executing node
> changes — directly by that SpotId, and the cold
> activation procedure that creates an
> [Instance Spot](../00-foundation/02-glossary.en.md#entry-spot-user-spot-and-instance-spot) for the
> first time via a message.

## 1. Overview of Spot Address Messaging

User Spot and Instance Spot use the same logical address and placement
lifecycle. Only User Spot supports
[Actor membership](../00-foundation/02-glossary.en.md#actor-membership) — the relationship
that says which Entry Spot or User Spot an Actor currently belongs to.

| Party | Responsibility |
|---|---|
| Core | Provides only raw sockets and transport. It doesn't interpret [Spot kind](../00-foundation/02-glossary.en.md#spot-kind) (the value that says whether a Spot is Entry, User, or Instance)/type, logical address, owner claim, generation, activation, or maintenance authority. |
| Framework | Manages target selection, Store transactions, route cache, and the activation barrier. |
| Application | Specifies a [Spot ID](../00-foundation/02-glossary.en.md#spot-id) (the global logical address that identifies a Spot)/stable type to call Create, GetOrCreate, or direct call. It doesn't specify the owner node or endpoint. |

This document alone owns the whole procedure for creating an Instance Spot
for the first time via a message
([cold activation](../00-foundation/02-glossary.en.md#cold-activation)) — other documents
only summarize this procedure and link to this document. The fields
and invalidation conditions of the positive route cache are owned by
[Spot/Actor Routing](08-routing.en.md); this document explains only as much
of that boundary as it needs (§7). The sequence by which an Actor joins a
User Spot, and the seal/commit/restore procedure for relocation, are owned
by [Spot And Actor Membership](05-spot-actor-membership.en.md); this document
explains only the message routing that interlocks with that procedure (§8).

## 2. Spot ID and SpotRef

User and [Instance Spot](../00-foundation/02-glossary.en.md#entry-spot-user-spot-and-instance-spot) are
identified by a Spot ID unique across the whole
[Location Store](../00-foundation/02-glossary.en.md#location-store) namespace — the store that keeps
each Spot's current owner, ObjectGeneration, and lifecycle state so multiple nodes can check them
together.

- **A Spot ID is a string compared byte-for-byte, case-sensitive, UTF-8 encoded, 1..255 bytes.**
- **A Spot ID isn't transport routing identity.** Only the `NodeRid` of a
  [MeshNode](../00-foundation/02-glossary.en.md#meshnode) — a runtime node that sends or
  receives messages within a [RouteMesh](../00-foundation/02-glossary.en.md#routemesh), the
  connection topology multiple MeshNodes participate in — uses Core's
  `RoutingId`. The framework doesn't convert a Spot
  address into a Core routing ID, or infer an owner node by parsing the Spot
  ID string. It queries current authority from the Location Store and uses
  that result's `NodeRid` as the transport route.
- On the service wire, the Spot ID and fields derived from source/target
  Spot ID are encoded as `text8` or `optional-text8`. Only the Node RID
  field uses `rid` or `optional-rid` encoding. The framework doesn't
  automatically decode a previous binary Spot address or convert it into a
  base64 or replacement-character string.
- Invalid UTF-8, 0-byte, and 256-byte-or-more values are rejected as a
  protocol or configuration failure before application admission and Store
  mutation.

[`MeshName`](../00-foundation/02-glossary.en.md#meshname) — the name that identifies one
RouteMesh physical connection group — is only used to decide where to first place a
[Spot](../00-foundation/02-glossary.en.md#spot) and isn't part of Spot identity. So the
same Spot ID can't be used concurrently with a different `MeshName`,
[Spot kind](../00-foundation/02-glossary.en.md#spot-kind), or stable type.

A User/Instance Spot type is a case-sensitive stable name, UTF-8, 1..255
bytes. The framework doesn't apply normalization or case folding, and does
not use a language class FQN as Store or wire identity. Registering the same
[stable type](../00-foundation/02-glossary.en.md#stable-type) twice on the same Object
Server is a startup error.

### 2.1 Entry Spot ID

The Entry Spot ID is issued by the framework, and the caller doesn't
specify it as a create target. The format
`<diagnostic-prefix>-entry-<lowercase-canonical-uuid-v4>` is reserved for a
Framework-issued Entry Spot ID. The UUID part is an RFC 4122 UUID v4 value
generated separately from the MeshNode RID.

**If a caller-specified User/Instance Spot ID matches this reserved format,
it's rejected with `InvalidOperation` before starting a Location Store
reservation or factory.** A User/Instance Spot's generic `Reserve` also
checks the same global namespace, so an active Entry Spot ID can't be used
as caller-created Spot authority. The framework doesn't compute a MeshNode
relationship from the Spot ID string — it uses the Entry Spot ID
mapping the MeshNode descriptor published.

The Entry Spot ID is kept for the same Object Server lifecycle. Even on a
replacement lifecycle at the same endpoint, a new Entry Spot ID is issued, and with an automatic
RID a new MeshNode RID is issued as well. The framework doesn't build the Entry Spot
ID by concatenating the full MeshNode RID.

The Object Server descriptor's `NewClaim` creates the `(MeshName, NodeRid)` descriptor identity in
the Location Store, linked to the owner lease and lifecycle. `EntrySpotId` has no Store claim — its
uniqueness comes from the UUID v4 issued anew for each lifecycle and from rejecting caller-chosen User
and Instance Spot IDs in the reserved format (the paragraph above). If the descriptor identity conflicts
with an active claim, it changes neither the descriptor nor the index, returns a startup configuration
error, and doesn't create a second Entry UUID.

[Descriptor](../00-foundation/02-glossary.en.md#descriptor) remove and owner cleanup — a
descriptor being the registration record a remote runtime publishes so its endpoint, identity,
and status can be discovered — release the descriptor only if the stored descriptor's owner lease and
lifecycle match the request. Stale cleanup from a previous lifecycle can't delete a replacement
lifecycle's descriptor. `EntrySpotId` is included in the descriptor's immutable fields and immutable
digest, and can't be changed by `Renew` or a mutable descriptor update.

### 2.2 SpotRef

`SpotRef` is an unchangeable snapshot representing the location at lookup
time.

```text
SpotRef                              // contract pseudocode, not an actual API.
  SpotId        global Spot ID
  ObjectGeneration  non-zero unsigned 63-bit  // represented as a decimal string in JSON.
  MeshName      the placement Mesh at lookup time
  NodeRid       the owner node at lookup time
```

`SpotRef` isn't a messaging target or
[owner](../00-foundation/02-glossary.en.md#owner) capability. If the owner moves,
`MeshName` and `NodeRid` may differ from the current location. If the
application needs to confirm the current location, it re-queries by
[Spot ID](../00-foundation/02-glossary.en.md#spot-id). `SpotHandle`, a separate resolver
handle, and `InstanceSpotAddress` aren't provided.

### 2.3 Instance Spot

Instance Spot is a Spot with no
[Actor membership](../00-foundation/02-glossary.en.md#actor-membership). It can use a direct
packet handler, timer, and outbound call, but can't use Actor
create/join/leave/relocation or
[Logical Multicast](../00-foundation/02-glossary.en.md#logical-multicast) subscription — the way
of delivering one message to multiple Spots of the same Channel by ChannelName and topic.

## 3. Explicit User Spot Creation — Create and GetOrCreate

The Spot manager's `Create` and `GetOrCreate` only explicitly create a User
Spot.

| Operation | Identity the caller specifies |
|---|---|
| `Create` | The caller specifies the required stable type, and the framework builds the global Spot ID. |
| `GetOrCreate` | The caller specifies both the global Spot ID and stable type. |

**A manager overload that takes the Instance Spot kind, and an Instance-Spot-only
create operation, aren't provided.** Neither operation takes a target node
or endpoint, and both are fluent calls that can only be submitted once.

`InMesh`, an encoded creation request, and a timeout are optional. The
operations do not take a caller callback, target RID, or predicate. Setting the same
option twice, or running terminal submit twice, is `InvalidOperation`. When
terminal submit starts, one end-to-end deadline is fixed, applying across
resolve, reservation, factory, and the
[Ready](../00-foundation/02-glossary.en.md#ready) barrier — Ready being the state, reached once
Spot creation and the Location Store record finish, in which the Spot can receive application
messages.

The following .NET excerpt shows the two operations' identity input and
common optional values. It doesn't require the same signature in other
languages; the actual .NET contract is defined by the
[.NET Spot Interface](../languages/dotnet/interfaces/05-spots.en.md).

```csharp
public interface IZLinkSpotManager
{
    IZLinkSpotCreateCall Create(string spotType);
    IZLinkSpotGetOrCreateCall GetOrCreate(
        string spotId,
        string spotType);
}

public interface IZLinkSpotGetOrCreateCall
{
    IZLinkSpotGetOrCreateCall InMesh(string meshName);
    IZLinkSpotGetOrCreateCall Request<TRequest>(TRequest request);
    IZLinkSpotGetOrCreateCall Timeout(TimeSpan timeout);
    ValueTask<ZLinkSpotCreateResult> Async(
        CancellationToken cancellationToken = default);
}
```

```csharp
ZLinkSpotCreateResult result = await spotManager
    .GetOrCreate(roomId, "room")  // The caller specifies the global Spot ID and stable type together.
    .InMesh("world")              // Only restricts the initial placement Mesh.
    .Timeout(TimeSpan.FromSeconds(5))
    .Async(cancellationToken);    // Returns Existing, Created, or Rejected.
```

### 3.1 Mesh and Capacity Selection

If `InMesh` is specified, that Mesh is used. If omitted, it's auto-selected
when there is exactly one object-Client-or-Server-role Mesh. With 0
candidates, `NotConfigured`; with two or more, `InvalidOperation`; if the
specified Mesh doesn't exist, `NotFound`. The framework checks role,
stable-type capability, and active/pending capacity first, then selects
among the remaining candidates by node-wide placement weight.

An encoded creation request is at most 1 MiB. The source sends it to the
target, and it isn't stored in the Location Store. Only
the target that obtained creation authority delivers the request to the
[factory](../00-foundation/02-glossary.en.md#factory). **Since the factory can run more
than once per `(SpotId, ObjectGeneration, creation attempt)` — where
[ObjectGeneration](../00-foundation/02-glossary.en.md#objectgeneration) is the number that
distinguishes different logical incarnations of the same ActorId/Spot ID — it must safely
handle re-execution with the same input.**

### 3.2 Convergence of Concurrent Requests

`Create` issues a lowercase canonical UUID v4 string as the automatic global
Spot ID. On conflict with active
[authority](../00-foundation/02-glossary.en.md#authority), it returns a terminal
completion of `AlreadyExists` without generating a new UUID or reservation.
If the same caller Spot ID's kind or stable type differs, it's
`TypeMismatch`.

`GetOrCreate` returns a Ready object of the same User Spot type as
`Existing` when its owner lease is valid, and otherwise follows the release
result of [Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas). A different operation observing an in-progress Creating attempt
or a Closing authority doesn't start a new reservation or factory — it waits for the authority
change. When it observes a Ready authority of the same type, it returns `Existing` and that
incarnation's `SpotRef`. If it becomes Missing via rejection/failure
cleanup or a completed Close, it competes for a new reservation within the remaining deadline,
and the winner runs factory and callback with its own creation request. A
different operation doesn't share an earlier attempt's `Rejected` state or
application reply. Only a redelivery of the same operation ID resends the
retained terminal result. If authority doesn't change to Ready or Missing
by the [deadline](../00-foundation/02-glossary.en.md#deadline), the operation
ends with [`DeadlineExceeded`](../00-foundation/02-glossary.en.md#timed-out) — the Framework
exception raised when an operation's completion condition isn't met by its
allowed deadline — and the next call re-checks the Store's current authority.

The terminal result returns that attempt's `SpotRef`, the
`Existing`/`Created`/`Rejected` state, and an optional creation reply
together.

| State | Meaning |
|---|---|
| `Existing` | A Ready incarnation of the same stable type was used and the factory callback wasn't run. There is no application reply. |
| `Created` | A new incarnation was committed as Ready. A reply the callback built can optionally be included. |
| `Rejected` | The application create callback declined, cleaning up reservation and authority. `SpotRef` identifies the declined attempt and doesn't guarantee the current Ready location. A reply the callback built can optionally be included. |

The reply is the opaque framework message the create callback returned.

### 3.3 Remote User Spot Creation — Commands 47 and 20

If the target that creates the Spot is a different MeshNode, the source sends command 47 `userSpotCreate` to it. The
source reserves nothing. This command includes the following values.

- A correlation linking the reply to the original request
- An operation ID ensuring the terminal result is only built once
- Source node RID and [lifecycle generation](../00-foundation/02-glossary.en.md#lifecycle-generation)
- Target node RID and lifecycle generation
- The global Spot ID and stable type
- One deadline applying across the whole create
- The creation request, carried as the application payload

The target runs factory and initialize with the creation request it received only after it made the reservation with
itself as owner. What it answers when it couldn't create the Spot, and what the source does with that answer, are defined
in [Location runtime §7](../05-location-relocation/01-location-runtime.en.md#7-creating-an-actor-or-user-spot).

The target returns the result of committing that reservation exactly
once via command 20 `reply`. The reply's `correlation`, `terminalResult`,
`failureCode`, and operation-specific tail order don't change. The success
tail includes `Existing`/`Created`/`Rejected` and the `SpotRef`.
`Existing` has no application reply; `Created` and `Rejected` can optionally
include a reply the callback built. The source doesn't use a Location row
lookup result as the current call's terminal reply, and can't build create
control from an application packet instead.

### 3.4 Find and Query

The manager's `Find(SpotId)` returns the current Ready authority's
`SpotRef` and doesn't start creation. Beyond the manager's current-Spot
query and an operational query bounded to page size 1..1000 and encoded at
most 4 MiB, an unbounded list or separate resolver isn't provided.

## 4. Cold Activation — How to Create an Instance Spot for the First Time via a Message

This section owns the cold-activation sequence and first-message preservation for
calls with Instance intent. Per-language interfaces project marker overloads, stable
types, and completion types and refer here for the common activation procedure.

By default, a [Spot direct](../00-foundation/02-glossary.en.md#spot-direct) call — one that sends a
send/request to a Spot by specifying a single global Spot ID — only calls an
already-existing Spot. A send/request that doesn't specify Instance Spot intent on the call builder
doesn't run a factory or create a creation intent, even if the RID is
Missing.

The following .NET excerpt shows the difference between a regular direct
call and a call allowing cold activation. It doesn't require the same
signature in other languages; the actual .NET contract is defined by the
[.NET Spot Interface](../languages/dotnet/interfaces/05-spots.en.md).

```csharp
public interface IZLinkSpotClient
{
    IZLinkSpotRequestCall RequestToSpot<TRequest>(
        string spotId,
        TRequest request);
}

public interface IZLinkSpotRequestCall
    : IZLinkMetadataCall<IZLinkSpotRequestCall>
{
    IZLinkSpotRequestCall InstanceSpot(); // Auto-selected only if exactly one type is registered on the Mesh.
    IZLinkSpotRequestCall InstanceSpot(string instanceSpotType);
    // Specifies the Mesh to first create a Missing Instance Spot on.
    // Can be omitted if there's one candidate Mesh; InvalidOperation if omitted with two or more.
    IZLinkSpotRequestCall InMesh(string meshName);
    IZLinkSpotRequestCall Timeout(TimeSpan timeout);
    ValueTask<TReply> Async<TReply>(
        CancellationToken cancellationToken = default);
}
```

```csharp
var reply = await spotClient
    .RequestToSpot<CartRequest>(cartId, request)
    .InstanceSpot("shopping-cart") // If Missing, prepares it with this stable type.
    .InMesh("commerce")            // Doesn't change an Existing owner's current Mesh.
    .Timeout(TimeSpan.FromSeconds(5))
    .Async<CartReply>(cancellationToken);
```

The process of newly creating an Instance Spot when the Location Store's
authority is `Missing`, and preparing it to process the first message, is
called [cold activation](../00-foundation/02-glossary.en.md#cold-activation). To allow
cold activation, specify Instance intent on the same
[Spot direct](../00-foundation/02-glossary.en.md#spot-direct) call builder.

The builder provides both a form omitting stable type and one specifying
it. `InMesh` can only be used on a call with
[Instance intent](../00-foundation/02-glossary.en.md#instance-intent) specified, and
selects the Mesh to first place a Missing Spot on. It isn't an option that
moves an Existing Ready owner to a different Mesh or restricts current
placement.

### 4.1 Procedure — From Resolve to Activation

The terminal call doesn't split into a separate check and send — it
performs resolve and activation in the following order.

1. Queries the global Spot ID's current authority.
2. If Ready authority with a valid owner lease exists, sends to the current owner using the stored
   kind and stable type. A caller-specified type that differs from the stored type is `TypeMismatch`.
3. If authority is Missing and there is no Instance intent, ends with the
   result in the §9 table.
4. If authority is Missing, or Ready with an invalid owner lease, and there is Instance intent,
   selects an eligible Object Mesh. In the latter case, the source doesn't report the authority as
   Missing and uses its stored kind, stable type, and Mesh to identify the target object (a
   caller-specified type that differs is `TypeMismatch`). The optional initial Mesh and automatic
   type selection apply only when Missing. The target re-reads the current authority and requests
   the [Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas) release before `Reserve`;
   if the release doesn't commit, it ends with `Unavailable` without running the factory. The
   source doesn't decide release eligibility. Starting at this step, only descriptors with a valid owner lease
   are used to compute candidates —
   [Location runtime §4.1](../05-location-relocation/01-location-runtime.en.md#41-validating-a-target-descriptors-owner-lease)
   defines the criteria. If authority is Missing, `InMesh` is omitted, and there are 0 candidates,
   `NotConfigured`; with two or more, `InvalidOperation`.
5. If authority is Missing and stable type is specified, only uses serving nodes with that
   capability as candidates. If no node provides that type, `NotFound`.
6. If authority is Missing and stable type is omitted, computes the distinct Instance types
   registered in the selected Mesh's serving descriptor. If exactly one,
   auto-selects it; with 0, `NotFound`; with two or more, `InvalidOperation`
   for omitting the required type.
7. If no node providing the selected stable type can take any more,
   `Unavailable`. For Ready with an invalid owner lease, the stored stable type is the selected
   type. Even when no node provides that type, the result is `Unavailable`, not `NotFound`.
8. The source puts the following values into one activation envelope and
   sends it to the target — the global Spot ID, the selected Mesh/stable
   type and target descriptor fence, source node RID/lifecycle
   generation/optional source Spot ID, operation identity/reply
   correlation/deadline, whether command 39's optional metadata is present
   and the metadata frame, and the first application message.
   - **The source doesn't register itself or the target as owner, create a creation reservation, or reserve capacity in advance.**
     The target must check the current owner and its local Spot before acquiring
     creation authority and capacity together.
   - Command 39's route kind `1` uses the generation fence of an
     already-Ready authority.
   - Missing cold activation uses route kind `2` and only delivers target
     Mesh/node RID/lifecycle, Spot ID, stable type, descriptor version, and
     deadline. It doesn't include a not-yet-existing authority generation.
   - Both cold-activation send and request use a non-zero operation
     identity preventing duplicate execution.
9. The target checks the Location Store's current owner record together
   with its own Spot list. If it's the current owner and a Spot of the
   same generation already exists, it puts the first message into that
   Spot's existing queue. Even if a Spot exists in its own list, if the
   Store points to a different owner or generation, it's judged stale and
   the message isn't run.
10. If the Store has no owner and the target also has no currently usable
    Spot, the target keeps the received
    [activation envelope](../00-foundation/02-glossary.en.md#activation-envelope) in memory and
    requests, via `Reserve`, permission to create this Spot itself. The first message isn't stored
    in a store. The Location Store
    re-checks the target's lifecycle, owner lease, type, and remaining
    capacity. If conditions are met, it changes object state from
    `Missing` to `Creating` (the `Missing → Creating` transition). In the
    same transaction it records the creation reservation and the in-progress creation capacity.
11. Only the target that succeeds this reservation runs factory and
    initialize. `Commit` for the same reservation publishes a `Ready`
    authority and active capacity. The target keeps the first message at the head of
    the local queue, publishes `Ready`, and then opens the queue. A subsequent message can't
    overtake the first message, and the source doesn't resend the same message
    after readiness is confirmed. The handling of a first request the target couldn't start, of the same
    operation arriving again, and of a `Reserve` whose response isn't received is defined by
    [Location runtime §7.1](../05-location-relocation/01-location-runtime.en.md#71-first-creating-an-instance-spot-on-the-node-that-received-the-message).

```mermaid
sequenceDiagram
    participant Caller
    participant Source
    participant Store as Location Store
    participant Target
    participant Spot

    Caller->>Source: Submit the request with Instance intent
    Source->>Store: Query current authority
    Store-->>Source: Return Missing
    Source->>Target: Deliver the first request as an activation envelope
    Target->>Store: Request an owner reservation
    Store-->>Target: Confirm Creating authority and reservation fence
    Target->>Spot: Run factory and initialize
    Target->>Store: Commit Ready
    Target->>Spot: Run the first request at the queue head
    Spot-->>Caller: Return the reply with the original correlation
```

This diagram shows the normal flow of a request where the Location Store has
no owner and the selected target obtains creation authority. If a Ready
owner with a valid owner lease already exists, the factory isn't run — the request is put on the
existing Spot queue. If another target acquired creation authority first, the current target does not create a Spot
and sends the answer in §4.2.

### 4.1.1 If the Target Process Terminates During Activation

**If the target process terminates after `Reserve`, the startup complete
authority scan passes the previous lifecycle's `Creating` authority to the
reservation release of [Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas).**
The first message was lost with the process, so the creation isn't continued.

**If the process terminates after the `Ready` commit but before the first
message finishes, the restarted host doesn't take over that
message.** The authority is released under the conditions of
[Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas),
and the next Instance-intent message creates a new incarnation.
A new message doesn't join the activation of an authority whose owner
lease became invalid, even if that activation's handler is still running.

### 4.2 When Several Nodes Receive the First Message at Once

Even if several [MeshNode](../00-foundation/02-glossary.en.md#meshnode)s register the
same stable Instance type, it's treated as one type with multiple
placement candidate nodes. Even if concurrently sent first messages arrive
at different targets, only the target that obtains creation authority in
the Store runs the factory. The other targets don't create a local Spot.

**A target keeps only one local activation with a valid owner lease per Spot ID.** An activation of an
authority whose owner lease became invalid isn't counted here, and its handler finishing late doesn't change
the new activation. An Instance-intent operation that arrives
at that target while a valid activation of the same Spot is in progress joins that activation instead of
trying `Reserve` again. Joined operations enter the queue in their arrival order at the target after
the activation becomes `Ready`. An activation failure is handled by the existing completion contract
of each joined operation, preserving its original identity, deadline, reply correlation, and reply
route. A request keeps a terminal that is already settled and, while still valid, returns the
activation error once on its original reply route. A one-way send whose outbound admission has
finished keeps its completion result, and the failure is recorded in the existing diagnostics. The `Reserve` loser rule below applies only to competition between different targets.

A target that loses `Reserve` does not select the current owner again or forward the first
operation. That target preserves the original operation ID, payload, absolute deadline, reply
correlation, and reply route and answers once with `Unavailable` and the failure code `spotMoving`. The source of a request
treats this answer as a pre-admission stale route and reads the current authority again through the procedure in §9. Once the
target that obtained creation authority becomes `Ready`, that request runs on its Spot too. If the deadline has
passed, the existing timeout terminal remains. For a one-way send
whose source-local outbound admission has already completed, it records the failure in diagnostics. An Instance-intent call whose source
resolver observes `Creating` follows the activation wait in
[Object lifecycle §3](09-object-lifecycle.en.md#3-when-to-build-a-missing-object). If the existing authority is a User Spot or
differs from the stable type specified in the builder, it's
`TypeMismatch`. A regular direct call with no type specified to an
existing Instance Spot uses the type stored in authority, so it can be sent
regardless of the number of registered types.

## 5. Direct Call to an Existing Owner and the Completion Boundary

Spot direct send/request's starter method only takes a global Spot ID and
typed payload. The framework resolves the current Ready Spot and owner
route from the positive route cache or the Location Store. The fields,
lifetime, and invalidation conditions of the cache are owned by
[Spot/Actor Routing](08-routing.en.md).

The `ObjectGeneration` confirmed while resolving is recorded in the route
snapshot but isn't used as an application message's target-match
condition. A local and remote owner have the same handler, metadata, and
completion meaning. A direct call with no Instance intent is an
existing-only operation, targeting only an already-existing Ready Spot.

A message addressed by Spot ID (a direct call or a cold activation with Instance
intent) finds its target by Spot ID and route and its handler by packet name.
The inner application envelope header's `channelName` isn't used for this
dispatch. The sending MeshNode may leave it as an empty string, and the
receiving MeshNode doesn't reject the message because the value is empty or has
any particular value.

- **If close and recreate happened on the same owner after resolve, the
  current Ready Spot at the moment the target queue accepts it processes
  the message.**
- **If the resolved owner no longer owns that SpotId, the current operation
  ends with a stale-route error.** The resubmission boundary is defined by
  [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).
- **Resubmission after timeout, cancellation, or disconnect follows
  [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).**

<a id="ready-spot-arrival-order"></a>
**Messages for the same Spot enter that Spot's queue in the order the target received them.** The order is
set when the target MeshNode first receives the message, before it reads the Location Store or prepares the
local Spot. The same rule applies to User Spots and Instance Spots, to messages from different sources and
connections, and to messages sent on the same host. A message that joined an activation in §4.2 enters
before a message received after the Spot became `Ready`.

- **Waiting:** While the Store read or the local Spot preparation of an earlier message isn't finished, a
  later message for the same Spot waits. If the earlier message fails or expires, only that message ends,
  and the next one proceeds. Each message follows the acceptance conditions of this section and
  [§7](#7-close-and-the-generation-boundary) when it enters the queue.
- **End of the wait:** A request uses its own deadline. The source writes the UTC time at which the request's
  timeout ends into `ChannelHeader.deadline` of the `spotRequest`, in the same format as
  [ClientServer Channel §5.4](../02-channel-transport/03-client-server-channel.en.md#54-replies-waiting-for-room-to-send).
  When the value is absent, cannot be read, or has already passed on receipt, the target treats the request
  as having no deadline. When a deadline that was valid on receipt passes during the wait, the target ends
  that request as expired and starts no new Store read for it. The Store read for a request without a deadline or for a one-way send uses the
  target MeshNode's default request timeout. If the read doesn't finish within it, that
  message ends as a failure and is recorded in diagnostics. This limit doesn't apply to the time the factory
  takes to prepare the local Spot, which has no limit of its own.
- **Other work isn't blocked:** This wait doesn't stop receiving on that connection. Messages for other
  Spots proceed on their own within the shared limits of
  [Application job queue and backpressure](../01-execution/04-application-job-queue-and-backpressure.en.md).
- **Orders that aren't defined:** The order in which a source submitted messages before and after a
  reconnect isn't guaranteed. The order of messages the source holds during a relocation follows
  [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).
  The times at which the two nodes received messages aren't compared.

A one-way call only waits up to local outbound admission. Even if cold
activation is needed, it doesn't wait for application handler execution.
Here, outbound admission is the moment the activation envelope is accepted
by the selected target transport — it doesn't mean reservation or Ready
commit completion. A one-way call's activation deadline (the deadline of route kind `2`)
is computed once as the terminal send submission start time plus the source MeshNode's default
request timeout, and isn't recomputed after resolve. This deadline applies only
to the target's activation work and doesn't end the caller's send
wait — the send wait follows
[Submit and completion §7](../01-execution/01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout). A request completes terminal-once, within one deadline,
across resolve, cold activation, first-message dispatch, and reply. A
failure after target queue admission isn't hidden-retried by re-finding
the current owner.

## 6. Route Cache Figures and Message Follow

The cache and Message Follow defaults, duration, validation, and delivery outcomes are
defined by [Location runtime §7.3](../05-location-relocation/01-location-runtime.en.md#73-delivering-a-message-arriving-at-a-previous-owner-to-the-new-owner).
The resubmission boundary for a failed application operation is defined by
[Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).

### 6.1 Route Installation for SpotWide and PerActor

`SpotWide` User Spot relocation installs the Spot's and member Actors'
Message Follow routes in the same aggregate commit. An individual
participant route isn't published as the current route before commit.

`PerActor` User Spot relocation separates the Spot's and Actor's Message
Follow routes. After the Spot authority commit, `ToSpot`, Actor Create, and
Join go to the target. An Actor still on the source keeps its `ToActor`
route pointing at that Actor's current owner. A per-Actor source→target
Message Follow route is installed each time an Actor moves.

The seal/commit/restore order for the whole relocation procedure is owned
by [Spot And Actor Membership](05-spot-actor-membership.en.md). This
document explains only the message routing that interlocks with that
procedure.

- **After a relocation unit is sealed, ingress arriving on the source route
  is kept in the relocation hold, and no application handler runs for it.**
- **If the operation explicitly aborts before relay-ready is accepted, the
  held ingress returns to the source queue in arrival order.** Afterward, authority settlement in [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover) decides whether source processes held ingress or relays it to target with its operation ID, generation, and reply route preserved.
- **A `Relocating` unit that is waiting for a permit hasn't been sealed
  yet.** So it continues accepting application messages and timers on its
  existing [owner route](../00-foundation/02-glossary.en.md#owner-route).

## 7. Close and the Generation Boundary

The Spot manager's public `Close` takes a User Spot's `SpotRef`. For
Instance Spot, an application handler or timer requests local `Close` from
its own lifecycle context. Host shutdown and `Relocate` can clean up or
move an Instance Spot via a separate operational lifecycle.

The close procedure proceeds in the following order.

1. A Close request enters the Spot's lifecycle lane as one Close work item. Messages and timers
   that ran before the Close work item starts run on the existing generation. Messages not yet run
   when the Close work item starts, and messages that reach this node after it, are placed after
   the Close work item. Timers that haven't run are cleaned up with the existing incarnation.
2. When the Close work item starts, it verifies expected owner and ObjectGeneration and
   transitions authority to `Closing`. Once all of the Spot's worker jobs have finished
   ([Spot model §3.4](01-spot-model.en.md#closing-waits-for-workers)), it invokes `OnClosing` at most once per Close, then cleans up
   the handler scope, timer, and local activation resource once. If `OnClosing` fails, the failure
   is recorded in diagnostics and cleanup continues. Resuming Close does not invoke `OnClosing`
   again if it was already invoked.
3. If Instance-intent messages are placed after the Close work item and this host isn't draining
   or relocating, `Reincarnate` of
   [Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas)
   changes the authority to a new `ObjectGeneration` on the same node. After initialization and
   restoring the stored state, the new incarnation runs only those Instance-intent messages, in
   arrival order. If initialization or restoration fails, that generation is `Delete`d and the
   waiting messages end with a typed failure. If the `Reincarnate` condition of this step (an Instance-intent message is
   waiting and the host is neither draining nor relocating) is not met, the authority is released
   with the same fence. A waiting Instance-intent request then ends with `ShuttingDown` when this host is draining
   or `Unavailable` when it is relocating (before or after the seal), and a send is recorded in
   diagnostics. An already accepted message is not placed again
   ([Submit and Completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification)).

**When a Close for the same incarnation is already registered, a later Close request creates no new Close
work item and joins that Close's result.** Joining is decided once, when the request arrives, by that incarnation's
single Close registration. The request isn't decided after waiting for a catalog or lifecycle lane turn, and isn't
decided again while it waits on the steps of the Close in progress. The registration is released when that
Close's result is settled. If the joined caller's
cancellation is observed before the shared result is settled, that call ends as cancelled and the Close in
progress is unaffected. An internal reason a lifecycle turn couldn't resume (the Spot is closed) isn't the
joined call's result; a joined call ends only with the shared result or its own cancellation. Own cancellation exists only in languages whose public Close accepts a caller cancellation (a cancellation token, signal and so on). In a language whose public Close does not (C++ `spot_context_t::close()`), a joined call ends only with the shared result.

**A context Close requested before Ready starts after Ready.** Handlers and timer callbacks don't run
before Ready ([Spot timer §1](10-spot-timer.en.md#1-timer-generation-and-cancel)), so such a request only comes from
`Configure`, `OnCreateAsync` or `OnInitializeAsync`. The request enters the lifecycle lane as the single Close work
item of step 1 and starts after the Spot becomes Ready. For an Instance Spot created by a message (a cold activation or
the `Reincarnate` of step 3), Ready isn't enough: it starts only after the message that is first in that incarnation's queue
has ended, whether its handler completed or it ended without running a handler. Starting earlier would pass that message to the next
generation, and if that initialization requests a Close again, it would never run. Once started, the Close follows this section's
membership check, owner and generation fences and completion rules; deferral doesn't guarantee `true`. For example, a
Close requested during relocation target initialization ends `false` if the Spot has member Actors. The requesting
callback doesn't wait for the Close to complete — the Close starts only after that callback returns and the Spot
becomes Ready, so waiting inside it could never complete. If a new User Spot creation, an Instance Spot cold
activation, or a `Reincarnate` is rejected or fails before Ready, there is no incarnation to close and that Close ends with idempotent
`false`. Relocation target initialization runs after the authority CAS, so it is outside this rule; its failure follows
the [relocation rules](../05-location-relocation/04-relocation-flow.en.md#46-target-opens-the-queue-progressively-starting-with-existing-work).

<a id="self-close-wait"></a>
**A handler or timer callback can request the Close of its own Spot but doesn't wait for it to complete.** The Close
proceeds only after the handlers and timer callbacks that have already started end. Waiting inside one of them makes the
handler and the Close wait for each other, and neither ends. The same happens when another asynchronous operation that the
handler started waits for the Close and the handler waits for that operation. The application requests the Close and lets
the handler end. The runtime can't know at call time whether the caller will wait, so it doesn't reject the call.

A message placed after the Close work item that has no Instance intent ends with the result of
[§9](#9-failure-and-observability). If that incarnation no longer exists, idempotent `false`; if a
different generation of the same Spot ID exists, `InvalidOperation`; if sealing for a move,
`Unavailable`. The framework doesn't re-find the current ref and close a new incarnation.

**If even one current Actor membership remains on a User Spot, Close ends
with `false` and keeps admission and authority.** The framework doesn't
secretly move or destroy a member Actor. Close performs its membership check
and step 1 in the User Spot's
[lifecycle lane](../01-execution/02-handler-turn-and-execution-gate.en.md#execution-lanes).
Under the lane's completion boundary, a Join or leave admitted to that lane
earlier ends only after its membership outcome is settled, so Close checks the
membership that includes that outcome.

### 7.1 Remote Close — Commands 48 and 20

When closing a remote owner, the source sends command 48 `userSpotClose` to
the current owner. The request includes correlation, an operation ID
ensuring the terminal result is only built once, source node RID and
lifecycle generation, the `SpotRef`, target node RID and lifecycle
generation, expected `AuthorityOwnerGeneration`/`StoreVersion`, and one
deadline.

The target first verifies the peer identity and target lifecycle confirmed
at service admission, and reads the current User Spot
authority directly from the store. Only then does it check object generation, owner generation,
`StoreVersion`, active Actor membership, `Closing`, and relocation state,
all together, before placing the Close work item in that Spot's execution order. The
target performs this check and step 1 under the lifecycle-lane rule of §7.

Command 20's close-success tail is a single `closed` bool. `false` is only
used when the same incarnation no longer exists, or authority was kept due
to active membership. Stale generation and a moving conflict are typed
failures. The source doesn't re-find the current ref to switch the target
to a different incarnation, and doesn't use a Location row lookup as
completion.

## 8. Maintenance Materialization — Moving a Spot Owner

Moving an already-existing Spot owner only starts via an explicit host
`Relocate` transaction. The
[Object Server](../00-foundation/02-glossary.en.md#object-client-and-object-server-role) factory must choose one
of `DisableRelocation`, `RecreateOnRelocation`, or `PreserveStateWith`. An
omission overload or compatibility default isn't provided.
`PreserveStateWith` requires a `SpotRelocationAdapter` matching the Spot
type. The adapter captures/restores an opaque byte sequence whose format
and version the application manages.

A `PerActor` User Spot only allows `RecreateOnRelocation` and doesn't use
a Spot adapter. The target Spot shell keeps the same public SpotId and
ObjectGeneration, but isn't exposed to resolver and application handlers
before the Location Store authority changes to the target. It doesn't
create a temporary public SpotId or change SpotId after creation.

The source seal, durable capture, target reservation/factory/restore,
authority commit, and admission order are set by
[Spot And Actor Membership](05-spot-actor-membership.en.md).

- **Only an explicit failure before relay-ready is accepted keeps the
  source.** Afterward, authority settlement follows [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover). A confirmed target commit continues only on the same target process selected earlier. If the target process
  terminates, a different target isn't selected and relocation isn't
  automatically resumed.
- **Not-yet-executed messages at seal time, the accepted journal, and
  timer logical registration/pending tick are included in the relocation
  payload, and the target framework automatically restores timers.** The
  application doesn't re-register framework timers in `Restore`.
- This queue/timer rule applies to `SpotWide` and Instance Spot. In
  `PerActor`, only the Actor queue and Actor timer move with the Actor —
  a Spot-level application timer doesn't move.

The resubmission boundary for the original send/request is defined by
[Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).
After seal, the source ingress hold is relayed via the committed Message Follow route.

## 9. Failure and Observability

| Condition | Outcome |
|---|---|
| Create and cold activation with no or multiple object-role Mesh candidates | Ends with a §3/§4 typed error (`NotConfigured`/`InvalidOperation`/`NotFound`). |
| The target authority of a Spot direct send or request without Instance intent is `Missing` or `Creating` | `NotFound`. |
| The generation of a control addressed by `ActorRef`/`SpotRef` differs from the current generation (a direct message doesn't compare generations, per [08-routing §2.6](08-routing.en.md#26-where-objectgeneration-is-used-and-where-its-not)) | `InvalidOperation`. |
| The [owner fence](../00-foundation/02-glossary.en.md#owner-fence) differs | A Spot direct request with Instance intent follows the authority-following procedure below. Other operations get `Unavailable`. |
| Work reached a `Closing` owner, or the resolver observed `Closing` authority | User Spot `GetOrCreate` follows §3.2. Work with Instance intent is sent to that owner node and runs on the new generation per §7 step 3. All other work gets `NotFound`, the same as `Missing`. |
| New admission requested on a `Draining` or `Stopped` owner, or on an owner whose admission is closed | Do not drop a new request silently; end it immediately with a `ShuttingDown` error reply (an owner-fence mismatch keeps `Unavailable` per the row above). |
| Ingress arrives on the source route after a relocation seal | Not rejected — retained in the relocation hold. |
| A message arrives at a `Relocating` unit not yet sealed | Accepted, keeping existing owner admission. |
| A request failed | Not bypassed by a different Spot ID, MeshName, or owner. |
| Owner is expired | Can't perform new message/timer admission or a location update. Do not drop a rejected new request silently; end it immediately with a `ShuttingDown` error reply. |

If a Spot direct request with Instance intent is refused before target queue admission because of
an owner-fence mismatch or a stale route error such as `SpotMoving`, the Framework rereads authority
within the original deadline, preserving the same logical request and terminal entry. `Missing`
starts cold activation; `Ready` sends to the current owner; `Creating` and `Closing` follow their
respective target selection and waiting rules. Another pre-admission stale-route refusal repeats
this procedure. [Location runtime §7.1](../05-location-relocation/01-location-runtime.en.md#instance-first-request-refusal) defines
the wait before sending again to the same target for the same authority. There is no attempt limit: the original deadline bounds the procedure. On expiry,
the request completes with `DeadlineExceeded` or the language's existing typed timeout result.
When the target of a cold activation answers that this node can't create the Spot, the source excludes that host and picks
again under [Location runtime §7.1](../05-location-relocation/01-location-runtime.en.md#instance-first-request-refusal).
Other failures complete with their corresponding typed result.

This is a delivery procedure that follows current authority after a pre-admission stale-route
refusal, rather than a detour to another owner after “Request failed” in the table. It does not
resubmit a binding operation itself and does not apply to already accepted messages, timeout,
cancellation, or disconnect.

Observability information distinguishes the global Spot ID, current
[MeshName](../00-foundation/02-glossary.en.md#meshname), ObjectGeneration, resolve/cache
result, creation attempt, cold activation/close/maintenance operation kind,
and Message Follow hop/drop and stale classification. Spot ID isn't used
as a metric label.

## 10. Implementation and Contract-Test Verification Requirements

Only the public surface (the Spot manager's
`Create`/`GetOrCreate`/`Find`/`Close`, the Spot direct call builder's
Instance intent/`InMesh`, `SpotRef`, the wire tail of commands 47/20/48,
and return values and typed errors) is used to confirm the following. Each
item maps to one contract test.

**Spot ID and the reserved format**

- Spot ID is a global key across the whole Store namespace and doesn't
  allow duplication per MeshName.
- If a caller specifies a User/Instance Spot ID in the reserved
  `<prefix>-entry-<lowercase-canonical-uuid-v4>` format, it's rejected
  with `InvalidOperation` before Store reservation and factory execution.
- User Spot `Create` issues a lowercase canonical UUID v4 string and does
  not generate a second UUID on an active conflict.
- Entry Spot join and placement use the descriptor's lifecycle
  mapping and don't parse the Spot ID string.

**Convergence of Create and GetOrCreate**

- User Spot Create/GetOrCreate don't require target RID and endpoint from
  the application.
- The Spot manager doesn't provide Instance Spot create/get-or-create.
- Concurrent create converges to one authority attempt and factory
  execution.
- Remote User Spot create carries the creation request and the target lifecycle in
  command 47. The target reserves with itself as owner, creates the Spot, and
  returns the terminal result exactly once via command 20.
- `SpotRef` preserves the public generation but isn't used as a
  messaging target.

**Direct call and cold activation**

- The Spot direct starter method only takes a Spot ID and doesn't require
  an owner route.
- A Missing Spot message with no Instance intent doesn't create a
  creation intent.
- Instance intent only starts cold activation on a Missing Spot, using
  optional initial Mesh and stable type.
- If the selected Mesh has exactly one distinct Instance type, it's
  auto-selected; with multiple, type specification is required.
- The cold-activation source doesn't create an owner claim — it submits
  the activation envelope, including the first message, to the target.
- Only the target that obtained creation authority records itself as owner
  and runs the factory, and the first message of cold activation is
  always processed first among the messages that Spot handles.
- When first requests that two sources send at once to a missing Instance Spot reach different targets, the factory runs only
  once. If the target that obtained creation authority becomes `Ready` within the deadline, both requests run once each on that
  Spot, and both succeed when the handler replies normally.
- Over one connection, send one-way messages A and B to the same `Ready` Spot and then C to another Spot,
  and hold the Store read for A. With no close or relocation and with room to accept messages, C runs
  meanwhile and B doesn't start. If the read for A succeeds in time, the handlers of A and B start in that
  order. If it fails or times out, only the handler of B starts. The read for B succeeds.
- A message isn't delivered to a local instance that doesn't match the
  Store's current authority. A target that didn't obtain creation
  authority doesn't create a separate instance.

**Route cache and Message Follow**

- `Missing`, `Creating`, and Store failure aren't negative-cached.
- Message Follow only uses a committed route. Its relay queue has no
  relocation-specific item-count or byte bound, and it preserves
  operation identity.

**Close**

- Close checks that the generation matches and doesn't retarget to a new
  incarnation.
- User Spot Close doesn't secretly clean up active membership.
- Remote User Spot Close fixes the `SpotRef`, owner generation,
  `StoreVersion`, and target lifecycle in command 48, and doesn't use a
  Location row lookup or application control packet as completion.

**Cross-language consistency**

- C++, .NET, JVM, and Node.js provide the same terminal results for create
  competition, logical messaging, cold activation, close, and Message
  Follow.

---

[Spot And Actor topic index](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 05. Spot And Actor Membership](05-spot-actor-membership.en.md) · [Next: 07. Stage Wrapper On Spot](07-stage-wrapper-on-spot.en.md)
