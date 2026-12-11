---
title: "Spot/Actor Routing"
---

# Spot/Actor Routing

[Spot And Actor topic index](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 07. Stage Wrapper On Spot](07-stage-wrapper-on-spot.en.md) · [Next: 09. Object Kind And Activation](09-object-lifecycle.en.md)

> This document defines the path a message sent to a global SpotId/ActorId takes to find
> the current owner and arrive, the path to an Actor bound to a Session, and the path a
> request's reply travels back. It also covers how often location is looked up, and when
> the cache is used and invalidated.
>
> **Merge scope** — This document absorbs only §1, §1.1, and §2 (the positive route cache
> itself, the resolver result type, cache lifetime, and relocation cache invalidation) of
> [45. Target Selection And Route Cache](08-routing.en.md). §3–§7 of
> that same document (the Channel target-selection algorithm, candidate cache, smooth
> weighted round-robin, direct-specification rule, and publish fanout) are owned not by
> this topic but by 02-channel-transport and 12-spot-messaging, and remain in place at
> [45. Target Selection And Route Cache](08-routing.en.md).

## 1. Which Message Uses Which Route

A logical instance that has an address and state, and that keeps answering to
the same global ID even when the node running it changes, is called a
[Spot](../00-foundation/02-glossary.en.md#spot). Not every path that sends a message to a
Spot/Actor queries the [Location Store](../00-foundation/02-glossary.en.md#location-store) —
the store that lets multiple nodes jointly confirm each Spot's current owner
and state. The framework decides the route based on how the message started,
as follows.

```text
+----------------------------------------------------------------------+
| Route source by message path                                         |
|                                                                      |
| Spot / Actor direct : Ready cache -> Store on cache miss             |
| Session -> Actor    : Stored binding route                           |
| Request reply       : Preserved reply route + correlation            |
|                                                                      |
| Only direct resolution reads the Location Store.                     |
+----------------------------------------------------------------------+
```

The three paths in the diagram above work as follows.

- If the application specifies a [Spot ID](../00-foundation/02-glossary.en.md#spot-id) — the
  global logical address that identifies a Spot — or Actor ID, the framework
  finds the current owner. If it has a recently confirmed
  [Ready](../00-foundation/02-glossary.en.md#ready) route — meaning creation,
  initialization, and the Location Store record are done and the object can
  receive messages — it uses that; otherwise it queries the Location Store.
- When relaying to an Actor bound to a Session, the route stored on the Session
  owner at successful bind time is used. Actor location isn't re-queried per
  message.
- A request's reply uses the return route and correlation included in the
  request. It doesn't query the requester's Spot/Actor location to send the
  reply.

This document defines, in one place, how the three paths above obtain and
verify a route and respond to location changes. It doesn't cover target
selection for [Node direct](../00-foundation/02-glossary.en.md#node-direct) — a caller
specifying both a MeshName and a target RID to send to one specific MeshNode
— Channel select-one, or Logical Multicast. Object
create/get-or-create, and close/destroy and membership transactions using an
`ActorRef`/`SpotRef`, are also each defined by its own lifecycle
document.

## 2. How to Send to a Spot/Actor by Global ID

### 2.1 The Order for Finding the Current Owner

Sending a one-way message or request to one Spot by specifying a single global Spot ID
is called [Spot direct](../00-foundation/02-glossary.en.md#spot-direct). A Spot direct call
takes a global Spot ID, and an Actor direct call takes a global Actor ID. The
source runtime converts the ID into an actual owner route before submitting
the message.

```text
+----------------------------------------------------------------------+
| Direct resolution                                                    |
|                                                                      |
| Global SpotId or ActorId                                             |
|            |                                                         |
|            v                                                         |
| [Positive Ready cache] -- miss --> [Location Store]                  |
|            | hit                         | Ready authority           |
|            +-----------------------------+                           |
|                          |                                           |
|                          v                                           |
|                 [Owner route + route fences]                         |
+----------------------------------------------------------------------+
```

The source runtime proceeds in the following order.

1. Looks for a recently confirmed Ready owner route by global Spot ID or Actor
   ID.
2. If no usable recent route exists, queries the current object state from the
   Location Store.
3. If the object is Ready, records the owner's
   [`MeshName`](../00-foundation/02-glossary.en.md#meshname) — a name that identifies one
   physical connection group — and `NodeRid`, object generation, and owner
   fence in a route snapshot.
4. Submits the message via the selected owner route.
5. The target checks whether it's the current owner of the same logical ID,
   whether a current Ready object exists, and whether local admission is
   possible, then puts the message on the application queue. Object
   generation isn't checked as a target-match condition for the application
   handler ([§2.6](#26-where-objectgeneration-is-used-and-where-its-not)).

The current owner, incarnation, owner generation, and lease information the
Location Store records per global object is called authority. The framework
only uses the current Ready [authority](../00-foundation/02-glossary.en.md#authority) as
the route for an application message.

A Spot ID or Actor ID string doesn't contain an owner address. The framework
doesn't parse the ID to infer a node or convert it into a Core routing ID.
The MeshNode that currently runs an Actor or Spot and manages its application
queue is called the [Owner](../00-foundation/02-glossary.en.md#owner), and the caller
doesn't specify the following values as a message target.

- `MeshName`
- Owner `NodeRid`
- `ActorRef` or `SpotRef`
- The Actor's current Spot ID

### 2.2 The Condition for Using a Recent Ready Route

The source runtime can briefly keep a Ready owner route confirmed from the
Location Store. This is called the positive route cache. This information
isn't a separate authority replacing the Store's current authority — it's a
snapshot of a recent lookup result. Round-tripping to the Location Store per
message means most calls pay the cost of a hop to another process (such as
Redis) on every call; this cache reduces that cost.

| Item to check | Contract |
|---|---|
| Information kept in the cache | The [positive route cache](../00-foundation/02-glossary.en.md#positive-route-cache) keeps the global object ID, [`ObjectGeneration`](../00-foundation/02-glossary.en.md#objectgeneration) — a number distinguishing different incarnations of the same logical ID — [`AuthorityOwnerGeneration`](../00-foundation/02-glossary.en.md#authorityownergeneration) — a number marking the order in which the authority owner changed within the same incarnation — `StoreVersion`, owner lease, node lifecycle, and owner route. |
| Usable duration | The cache entry is used only until the earlier of the current owner lease's local admission deadline and `RouteCacheMaxAge`. |
| Reason it's kept | Caching only the route and dropping the fence would mean sending to a stale owner without knowing it — this is why the owner route and the fence values needed for the acceptance judgment are kept together. |
| Default setting | `RouteCacheMaxAge` defaults to 15 seconds. `0` means the route cache isn't used. |
| Results not stored | `Missing`, `Creating`, and Store failure aren't cached. A previous failure alone doesn't end the next call. Caching this state would turn a brief failure into an outage lasting as long as the cache lifetime. |
| Conditions for immediate invalidation (ordinary cache; bound routes follow §3.2) | An entry is removed on confirming a larger `StoreVersion`, a stale-route result, a Store recovery event, owner-lease invalidation, or a **relay notification**. |
| Relay notification | [Message Follow](../00-foundation/02-glossary.en.md#message-follow) forwards a message that still arrives at the previous owner after an Actor or Spot has moved to a different MeshNode to the new owner, then notifies the original sending runtime. The notified runtime removes that entry and re-queries the owner on the next call. |
| Runtime setting change | The `RouteCacheMaxAge` runtime-change rule is defined by [Location runtime §7.3](../05-location-relocation/01-location-runtime.en.md#73-delivering-a-message-arriving-at-a-previous-owner-to-the-new-owner). |

When a failure indicating that the Actor is not at that location or that the location is stale is delivered to the Framework,
the current entry is removed only if it matches the route fence used by that request or one-way send,
preserving a newer route stored afterwards. For a request, the prepared final consumer in
[Submit and Completion §9](../01-execution/01-submit-and-completion.en.md#9-request-completion--the-completion-race-and-timeout-budget)
decides cache invalidation independently of the public result.

The lifetime and invalidation of a positive Actor route cache entry are limited
to the conditions in the table above. Operations that must verify authority read
the Location Store directly without first removing the cache entry to force a
lookup. Join or relocation completion alone does not remove an entry. When a new
Store result or route result is confirmed, the conditions in the table apply.

A relay notification is a framework-owned infrastructure record and doesn't
call an application handler. Losing the notification doesn't change
correctness — the same result is reached once the cache lifetime ends. The
notification is meant to shorten the window that flows through the bypass
path during the
[Message Follow duration](../00-foundation/02-glossary.en.md#message-follow-duration).

Whether the resolved owner still owns that object, and, if a new incarnation
was created under the same ID, which side processes the message, is set by
[§2.6](#26-where-objectgeneration-is-used-and-where-its-not).

The same handler, metadata, and completion contract applies to a local owner
and a remote owner.

**The resolver returns a lookup result as one of four closed results.**
Collapsing it into `null` or one "absent" value would make later stages guess
which state it was in again.

| Resolver result | Information preserved | Receiver of the result |
|---|---|---|
| `ReadyRoute` | Route and authority/owner-lease fences | Stored in the positive route cache and delivered to route admission. |
| `Missing` | The fact that no authority record exists | Delivered to the creation coordinator. |
| `Unavailable` | The fact that authority remains without a Ready route, and that authority's state (`Creating`, `Closing`, and so on) | Calls without Instance intent go to the terminal mapper of [Spot address messaging §9](06-spot-address-messaging.en.md#9-failure-and-observability). Instance-intent activation follows the `Creating` wait, the release request for a steady `Ready` with an invalid owner lease, and the idle-cleanup route refresh in [Object lifecycle §§3, 5](09-object-lifecycle.en.md#3-when-to-build-a-missing-object). An Instance intent that observes authority under explicit Close keeps the owner route and fence and is forwarded to that owner node; handling at the owner follows [Spot address messaging §7](06-spot-address-messaging.en.md#7-close-and-the-generation-boundary). |
| `StoreFailure` | The fact that authority presence couldn't be determined | Delivered to Store retry/reconciliation. |

Only `ReadyRoute` is stored in the positive route cache. Only resolver lookups
made to find a message delivery route fill the cache — a Store read made to confirm
authority, such as bind validation, is used only for that operation's decision and is
not put into the positive route cache. If that read observes a larger `StoreVersion` than an
existing entry, the entry is still removed as the table above requires. An entry filled by such a confirming read would
point at an old owner without Follow if the object moved twice before the first message. Forwarding to the
creation coordinator follows [Object lifecycle §3](09-object-lifecycle.en.md#3-when-to-build-a-missing-object). The resolver returns `Missing` only
after the lifecycle component that owns authority release completes that
release — without this order, an object still being cleaned up would look as
if it already didn't exist.

### 2.3 Preserving the Admission Fence Even for Manual Object Peer Connections

A Location Store object-peer descriptor contains an endpoint, RID, lifecycle
generation, and security identity. A manually configured endpoint supplies
only an intent to connect.

**When the runtime associates this endpoint with a descriptor and uses it as
an object peer, it must also pass all descriptor values the handshake needs
to transport.** The scope where multiple MeshNodes participate in exchanging
node and Channel messages is called a
[RouteMesh](../00-foundation/02-glossary.en.md#routemesh); its formal peer handshake
contract is owned by [RouteMesh topology](../02-channel-transport/01-channel-topology.en.md).

The JVM path passes these values in the following order. MeshNode startup
first registers a manual endpoint-only intent. When
`ZLinkFrameworkRuntime.connectManualObjectPeers`,
`ZLinkLocationAutoConnectHost.MeshNodeExecutor`, or
`ZLinkSpotRuntime.ensureManualObjectPeer` later finds a descriptor, it calls
`replacePeerConnection(endpoint, rid, lifecycleGeneration,
securityIdentity)`.

The replacement intent follows service admission in [Transport liveness §5](../02-channel-transport/05-transport-liveness.en.md#5-ready-and-failure-determination).
`ZLinkJavaRawMeshNode` retains
the intent, the observed peer routing ID, and the close state together while
processing the admission fence and liveness events. An endpoint-only intent
without a descriptor isn't used as placement evidence. A caller can't bypass
this procedure by directly setting the generation or security identity.

### 2.4 When There's No Object

A Spot direct call and Actor direct call with no Instance intent only target
an already-Ready object.

- A Missing Actor message doesn't create a new Actor.
- A Missing Spot message also doesn't create a new Spot by default.
- Only when Instance intent is specified on a Spot-specific fluent call can
  [cold activation](../00-foundation/02-glossary.en.md#cold-activation) of a Missing
  Instance Spot start.

Since `Missing`, `Creating`, and Store failure aren't cached, the next call
re-checks the current state at that time.

### 2.5 A Message Arriving at a Previous Owner Route

The Message Follow route, duration, validation, and outcome for a message arriving at a
previous owner route are defined by
[Location runtime §7.3](../05-location-relocation/01-location-runtime.en.md#73-delivering-a-message-arriving-at-a-previous-owner-to-the-new-owner).

During `PerActor` User Spot relocation, `ToActor` uses the per-Actor current
owner route, not Spot authority. Even after Spot authority changes to the
target, an Actor still remaining on the source keeps the source route. Once
the Actor owner CAS succeeds, the previous owner relays to the target via the
same Actor's Message Follow route.

Work accepted before sealing the Actor queue is included in the previous
queue and accepted journal. Work arriving at the source after the seal is
held in the ingress hold. The target uses the relocation temporary queue in
the following order.

1. On receiving a Restore request, registers the temporary queue before
   creating the Actor instance. A cross-node Actor Join's User Spot target
   uses the temporary queue already registered during `OnActorJoin` approval
   processing
   ([05. Spot And Actor Membership §4.2](05-spot-actor-membership.en.md#42-the-order-for-joining-an-actor-to-a-spot-on-a-different-node)).
2. Relays the source ingress hold's messages to this queue, preserving
   original operation identity and reply route.
3. Once Restore finishes, runs the owner CAS. The source keeps the ingress
   the original ingress hold until the target dispatch switchover finishes, and keeps
   relaying messages on the previous route to the target temporary queue.
4. Puts the previous queue and accepted journal into the real Actor queue
   first, then moves the temporary queue's work in behind it.
5. Removes the temporary queue registration and switches to existing Actor
   dispatch.

Work arriving at the target before the switch is held in the temporary
queue. After the switch, Message Follow and target-direct work run in the
order the existing Actor queue actually accepted them.

So even if an Actor is relocated mid-transmission, the caller doesn't need to
select a new route or rebuild the operation. Request deadline and
correlation, one-way operation identity, ActorId, and ObjectGeneration are
kept before and after the relay.

The resubmission boundary for a failed operation is defined by
[Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).
The next call re-finds the current owner from the cache or Location Store.

**Where a move meets the cache — a performance cliff.** When an object moves
to a different node, the route left in the cache points at the old owner. A
message that goes to the old owner isn't dropped — Message Follow hands it
to the new owner as described above — but while it's being handed off, every
message takes one extra hop. Without invalidating the cache, for the entire
Message Follow period after a move (30 seconds by default), all traffic to
that object flows through the detour path, and it can chain up to 8 hops, so
in an environment with frequent moves, hops pile up.

```mermaid
flowchart LR
    S["sending node<br/>still has the old owner cached"]
    O["old owner"]
    N["new owner"]
    S -- "① sends per the cache" --> O
    O -- "② hands off (one extra hop)" --> N
    N -. "③ carries the new location in the response" .-> S
    S -. "④ refreshes the cache" .-> S
```

The runtime that completed the relay notifies the original sending runtime; the notified runtime clears that cache entry
and re-queries the owner on the next call. The detour is a device that
bridges the transition until the cache refreshes, not the normal path —
without the notification, the detour continues until the cache lifetime
ends.

The `.proto` defines the common wire form of the notification record. Command
50 `MessageFollow` in `service-wire-v1.proto` carries the source and
target route fences, hop count, queue accounting at relay time, the original
operation ID, and reply route. Metadata and an application payload frame aren't allowed.

The `.proto` fixes only the record form. After relaying and receiving it, each
runtime must verify the source route's object generation, authority
generation, and target node. It invalidates the current cache entry only
when those values match, so it doesn't clear a newer route already stored.

A dedicated registry owns duplicate suppression. Its key contains every
field in both the source and target route fences — in addition to object
kind and logical ID, it compares object generation, target node
RID/generation, authority-owner generation, and owner-lease generation on
both sides. A key that keeps only some generations can let a marker from an
old route suppress a notification that must be sent to a new target.

```mermaid
stateDiagram-v2
    [*] --> idle: retain the acquired route fence
    idle --> inFlight: acquire notification-send authority
    inFlight --> sentUntilExpiry: send succeeds
    inFlight --> idle: send fails
    sentUntilExpiry --> [*]: route cache expires or is replaced
    idle --> [*]: route cache expires or is replaced
```

While a key is `inFlight`, no additional send for the same key starts. A
successful send keeps `sentUntilExpiry` until the cached route expires; a
failed send transitions to `idle` so it can be retried. The registry creates
no expiry timer of its own — route-cache expiry or replacement removes the
same key.

This registry manages notification duplication only. The original
operation's payload, reply route, and terminal completion continue to be
managed by their existing owners, so suppression state neither creates nor
changes the original operation's terminal result.

### 2.6 Where ObjectGeneration Is Used and Where It's Not

A regular Actor/Spot message only uses the global logical ID as target. An
Actor send/request delivers to the current Ready object `ActorId` points to;
a Spot send/request, including for an Instance Spot, delivers to the one
`SpotId` points to. `ActorRef`/`SpotRef` and the
[ObjectGeneration](../00-foundation/02-glossary.en.md#objectgeneration) within them aren't
an application message target.

`ObjectGeneration` distinguishes whether an object was removed and
re-created under the same ID. The framework uses this value as follows.

| Operation | How `ObjectGeneration` is applied |
|---|---|
| Actor/Spot direct send/request | **Excluded** from the target-match condition. If an object under the same ID was re-created by the same owner, the current Ready object at the moment the target queue accepts it processes the message. |
| `Destroy`/`Close` and membership change | Checks whether the caller-specified incarnation matches current authority. Work on a previous incarnation doesn't change a new object's state. |
| Creation recovery | Only continues the same creation attempt and incarnation. Doesn't mix in a factory or creation result from a different generation. |
| Relocation and Message Follow | Confirms the state/queue/relay route belongs to the same relocation ([§2.5](#25-a-message-arriving-at-a-previous-owner-route)). Doesn't apply a previous generation's relocation control to a new object. |
| Session bind and relay | Bind starts with the specified `ActorRef` and issues a binding token. Since removing an Actor ends the existing binding, a new incarnation needs an explicit bind. A late relay is rejected via the terminated binding token ([§3](#3-how-to-relay-to-an-actor-bound-to-a-session)). |

The result differs based on what happened to the owner after resolve.

| What happened after resolve | Result |
|---|---|
| The object was closed/destroyed by the same owner and a new incarnation was created under the same ID | Processed by the current Ready object at the moment the target queue accepts it. Applies identically to every Spot direct message, including Actor and Instance Spot. |
| The owner process terminated, or the owner changed to a different node, so the resolved route can't be used | Ends the current operation with [`Unavailable`](../00-foundation/07-framework-error-model.en.md). This policy (no automatic resubmit, no automatic reactivation) is owned by [failure policy §4.2](../05-location-relocation/06-failure-failover-policy.en.md#42-an-existing-actor-and-spot). |

The resubmission boundary in both cases is defined by
[Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).
When the application starts a new call, the current Ready owner of the logical ID is confirmed again.

Applying this distinction lets Actor and Instance Spot use the same
messaging rule. **The logical ID sets an application message's target, and
`ObjectGeneration` only restricts control that changes a specific
incarnation's state.**

## 3. How to Relay to an Actor Bound to a Session

### 3.1 The Route Is Stored at Bind Time

A session relay doesn't resolve the Actor ID per message. It verifies the
Actor route once at bind time, stores it on the Session owner, and uses that
information for subsequent relays.

```text
+----------------------------------------------------------------------+
| Session binding route                                                |
|                                                                      |
| Bind       : ActorRef -> validate -> store route                     |
| Relay      : Session -> stored route -> Actor owner                  |
| Relocation : Target -> command 44 one-way -> Session owner         |
|                                                                      |
| No per-message Location Store lookup                                 |
+----------------------------------------------------------------------+
```

The current Actor owner delivery path that a Session owner keeps for a specific
Actor binding is called the binding route.

Bind uses the location of the `ActorRef` the caller submitted as the
initial route. An overload where the source pre-queries the current route
from the Location Store before bind, or takes a local Actor instance, isn't
provided.

The Actor owner's bind admission, binding generation registration, and
terminal reply are defined by
[Session and Actor binding §5](../04-session/02-session-actor-binding.en.md#5-bind-and-relay).

Once bind succeeds, the Session owner stores the following information per
Actor in one [binding route](../00-foundation/02-glossary.en.md#binding-route).

| Stored information | Reason it's used |
|---|---|
| `ActorId`, `ObjectGeneration` | Doesn't relay to a different Actor re-created under the same ID. |
| `MeshName`, owner `NodeRid` | Used as the route to send Actor relay and disconnect notifications. |
| `NodeGeneration`, `AuthorityOwnerGeneration`, [`OwnerLeaseGeneration`](../00-foundation/02-glossary.en.md#ownerleasegeneration) — the value distinguishing the host-process lifecycle the current owner belongs to | Rejects a pre-restart node and a previous owner. |
| Session owner RID/lifecycle generation, binding generation/token | Rejects a late message from a previous connection or a replaced binding. |
| [Session sequence](../00-foundation/02-glossary.en.md#session-sequence) — the value marking the order in which one STREAM session accepted ingress messages | Preserves the order of messages accepted on the same Session. |

Rebind registration, the terminal reply, and the notification to the
previous Session are defined by
[Session and Actor binding §6](../04-session/02-session-actor-binding.en.md#6-rebind-and-replacing-the-previous-connection).
The Session owner keeps the existing route until the terminal reply, and
atomically switches to the new route afterward. So the Session owner doesn't
keep a separate durable retry journal after switching, and doesn't record the
binding route in the Location Store or Relocation Store.

### 3.2 Sending a Message Using the Stored Route

Once bind finishes, the following work uses the stored route.

- `RelayAsync(...)` from Session to Actor
- Physical disconnect and application logical-disconnect notification
- A push from Actor to the bound Session

Actor location isn't queried from the Location Store each time this work starts.
The stored route's ordinary validity ends at the current owner lease's local admission
deadline. Bound messaging during a short Store communication outage follows retained execution in
[Location runtime §5](../05-location-relocation/01-location-runtime.en.md#5-blocking-a-previous-owners-new-work-when-the-store-connection-drops).
Do not remove an established binding route solely because the Actor owner lease or ordinary
cache expires. The Session owner continues sending on that bound route; the receiving owner's
existing gate decides retained execution. Invalidate immediately on a stale binding,
another incarnation, or a Location runtime §6.1 release commit. Do not resend the same operation to a new
owner. Fence refresh after recovery follows
[Session binding §5](../04-session/02-session-actor-binding.en.md#5-bind-and-relay).
This does not extend the Store lease or ordinary route-cache lifetime.

If the stored route is no longer valid, the original operation is either
delivered exactly once via an active Message Follow route, or ends with
`Unavailable`. It doesn't find a new `ActorRef` from the Location Store and
automatically send the same operation to a different owner.

The Location Store and Relocation Store don't store or update the binding
route. This route is owned by the Session owner runtime. Updating the direct
route cache doesn't automatically change the Session binding route.

### 3.3 Changing the Stored Route After Actor Relocation

Even if the Actor moves to a different MeshNode, the physical STREAM
connection and Session object are kept on the Session owner process. The
socket, transport handle, and Session callback state aren't moved or
duplicated to the target Actor process.

During relocation, the Session owner's binding-route transition follows [Session and Actor Binding §8](../04-session/02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation). [Spot and Actor Membership §4.2](05-spot-actor-membership.en.md#42-the-order-for-joining-an-actor-to-a-spot-on-a-different-node) owns the Actor Join callbacks and command 44 order; [common relocation §4](../05-location-relocation/04-relocation-flow.en.md#4-normal-processing-order) owns the common Restore, relay, cutover, CAS, and queue-transition order.

A route update is only allowed for an Actor relocation matching the
`ObjectGeneration` the binding points to. If a new incarnation is created
under the same Actor ID, the existing binding isn't switched to the new
Actor — the application must start a new bind with the new `ActorRef`.

For a different Actor on the same Session that isn't included in the relocation,
the route, location snapshot, token, and generation are kept. The physical
STREAM connection is also kept as-is. Command 44 has no application reply,
and the target Actor processes messages once dispatch opens. A message
arriving on the previous route is delivered to the target Actor by the
source Message Follow route. The application doesn't rebind to learn about
the relocation.

On relocation failure, source and target route transitions follow the authority result in [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover), and [Session and Actor Binding §8](../04-session/02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation) owns the bound Session seal cleanup.

## 4. How a Request's Reply Returns

### 4.1 A Reply Doesn't Start a New Address Lookup

When the source runtime submits a request, it builds both the internal
path the reply will return on and the identifying value linking an arriving
reply to the original request.

```text
+----------------------------------------------------------------------+
| Request and reply                                                    |
|                                                                      |
| Request : Source -> Target  [reply route + correlation]              |
| Reply   : Target -> Source  [preserved reply route]                  |
|                                                                      |
| No SpotId / ActorId lookup for reply                                 |
+----------------------------------------------------------------------+
```

The target handler uses the reply capability the request carries. It
doesn't resolve the global ID of the Spot/Actor that started the request
from the cache or Location Store to send the reply.

The identifying value linking a request and terminal reply is called reply
correlation. [Reply correlation](../00-foundation/02-glossary.en.md#reply-correlation)
decides which request to complete, and the reply route decides the path
back to the original source runtime.

Reply route and correlation aren't application metadata. Application
metadata is key-value information delivered together with business payload.
Request metadata isn't auto-copied to a reply, and a regular reply doesn't
provide a metadata setter.

### 4.2 Resuming a Request Started from a Spot

If a request started from a Spot, the source runtime preserves the
following information together with request correlation.

- The Spot execution that started the request
- The `ObjectGeneration` of the Spot that started the request

Once the reply arrives, the original request completion resumes. Even if a
new incarnation is created under the same Spot ID, a previous reply isn't
delivered to the new Spot as an application message.

Even if a Spot/Actor operation goes through Message Follow or a relocation
payload, the original reply route and correlation are preserved. Operation
ID is a value distinguishing duplicate work and doesn't substitute for the
reply route.

### 4.3 When the Reply Route Isn't Usable

For a request whose reply route can be restored, the framework completes a
handler/decode failure with a structured error reply. An unrestorable reply
route doesn't cause the framework to bypass that failure by finding the requester's
Spot/Actor ID or a new owner in the Location Store. That failure
follows the drop, structured-log, and metric contract set by the
[Interaction Model](../00-foundation/04-interaction-model.en.md#10-handler-failure).

The request resubmission boundary after a route error, timeout, or cancellation is defined by
[Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).
A request completes with exactly one terminal result: the first confirmed reply, error, timeout,
cancellation, or shutdown.

## 5. Implementation and Contract-Test Verification Requirements

- Remove ordinary cache entries on lease expiry, while established bound routes keep delivering
  to an owner eligible for retained execution. A stale binding, another incarnation, or Location runtime §6.1 release
  commit invalidates the bound route without resending the same operation to a new owner.

Confirm the following using only the public surface — the Spot/Actor direct
starter method, the bind/relay method, reply completion, and the result tag
the route resolver returns rather than the Location Store.

**Global ID Lookup**

- The Spot/Actor direct starter method takes only a global ID and doesn't
  require owner RID, generation, or `ActorRef`/`SpotRef` as a message
  target.
- On a cache hit, the Location Store isn't read; the current Ready authority
  is queried after a cache miss or invalidation.
- `Missing`, `Creating`, and Store failure aren't negative-cached.
- The positive cache doesn't exceed the owner admission deadline and
  `RouteCacheMaxAge`, and is removed immediately on a higher `StoreVersion`,
  stale result, Store recovery, or lease invalidation.
- The resolver result returns `Missing` and `Unavailable` as distinct tags,
  connecting `Missing` only to the creation coordinator and `Unavailable`
  to the forwarding target of [Object lifecycle §3](09-object-lifecycle.en.md#3-when-to-build-a-missing-object) when an Instance intent meets `Creating`, an explicit Close, idle cleanup, or a steady `Ready` with an invalid owner lease, and otherwise to the terminal completion mapper.
- The positive route cache's lifetime doesn't exceed `MessageFollowDuration`.
- Target admission verifies the resolved owner's authority owner generation and lease
  fence, excludes a direct message's `ObjectGeneration` from the target judgment per §2.6,
  and doesn't retarget to a new incarnation.

**Move And Message Follow**

- A Message Follow relay only uses a committed route, doesn't read the
  Store, and preserves operation ID, generation, payload, and reply route.
- On receiving a valid `messageFollow` notification, it immediately
  invalidates the sending side's cache so the next lookup uses the new
  owner. If the notification is lost, the new owner is looked up only after
  the existing cache lifetime ends.
- In `PerActor` User Spot relocation, `ToSpot` uses Spot authority and
  `ToActor` uses the per-Actor current owner. The Spot's and Actor's
  relocation temporary queues are registered independently and switched to
  existing dispatch atomically.
- Verify failed-operation resubmission and next-call resolve against [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).

**Session Bind And Relay**

- Bind uses the caller's `ActorRef` location as the initial route,
  and only a verified route is stored in the Session owner binding.
- Session relay, disconnect, and Actor push use the stored binding route
  without querying the Location Store per message.
- Actor relocation applies command 44 `sessionRelocationRoute` one-way for the same
  `ObjectGeneration`, changing only that Actor's binding route while keeping the route
  and physical STREAM connection of another Actor not included in the relocation.
- Command 44 has no response and isn't retried as a request. Target Actor processing
  doesn't wait for its application, and the source Message Follow route delivers a
  message arriving on the previous route for `MessageFollowDuration`.

**Reply**

- A reply uses the request's reply route and correlation, and doesn't
  query the requester's logical ID from the Location Store.
- Application metadata doesn't substitute for owner route or reply route,
  and request metadata isn't auto-copied to a reply.

---

[Spot And Actor topic index](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 07. Stage Wrapper On Spot](07-stage-wrapper-on-spot.en.md) · [Next: 09. Object Kind And Activation](09-object-lifecycle.en.md)
