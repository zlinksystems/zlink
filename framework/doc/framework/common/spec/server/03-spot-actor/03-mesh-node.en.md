---
title: "MeshNode"
---

# MeshNode

[Spot and Actor topic index](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 02. Spot Messaging](02-spot-messaging.en.md) · [Next: 04. Actor Model](04-actor-model.en.md)

> Defines the identity, object role, object placement conditions, and
> startup order of a MeshNode participating in a RouteMesh.

## 1. MeshNode Overview

A [MeshNode](../00-foundation/02-glossary.en.md#meshnode) is physically connected to other
nodes and provides Channel membership. Actor and Spot use this connection but
don't use the MeshNode RID as their own logical identity. The framework links
the global logical identity of an Actor and [Spot](../00-foundation/02-glossary.en.md#spot)
to the route of the MeshNode where the current owner exists.

## 2. MeshNode Identity and Configuration

The following information belongs to one MeshNode.

| Item | Meaning and mutability |
|---|---|
| [`MeshName`](../00-foundation/02-glossary.en.md#meshname)(a name identifying one physical connection group of a RouteMesh) | Determines which physical [RouteMesh](../00-foundation/02-glossary.en.md#routemesh) and [MeshNode descriptor](../00-foundation/02-glossary.en.md#meshnode-descriptor) namespace it belongs to. A MeshNode descriptor is the registration information a MeshNode publishes to the Location Store to announce its identity and connection information for RouteMesh automatic discovery. Can't be changed after the MeshNode starts. |
| [Routing ID](../00-foundation/02-glossary.en.md#routing-id) (`RID`) | A byte value identifying a MeshNode within the same RouteMesh; the transport identity that identifies the current MeshNode lifecycle. |
| Endpoint | The address other peers connect to on this MeshNode's ROUTER. |
| [`ChannelName`](../00-foundation/02-glossary.en.md#channelname)(a name identifying the Channel scope a message is sent to) set | The list of Channels it participates in with a Server role. Zero or more can be registered, and can't be changed after starting. |
| Object role | One of `None`, `Client`, `Server`. Fixed before startup. |
| [Lifecycle generation](../00-foundation/02-glossary.en.md#lifecycle-generation) | A value distinguishing a previous run from the current one when the same logical server/listener restarts; a non-zero identifying value distinguishing different lifecycles on the same transport identity. |
| [Descriptor](../00-foundation/02-glossary.en.md#descriptor) revision | A non-zero value distinguishing [MeshNode descriptor](../00-foundation/02-glossary.en.md#meshnode-descriptor) content that can change within the same lifecycle. |

`MeshName` isn't included in the identity of an ActorId or SpotId. ActorId and
User/Instance SpotId are each a global key across the whole transaction scope
the Location Store manages. `MeshName` is an attribute representing the Mesh
where an object is first placed and the physical route by which the current
[owner](../00-foundation/02-glossary.en.md#owner) is reached.

Only one MeshNode with the same `MeshName` can be registered in the same
process. Multiple MeshNodes with different `MeshName`s can be registered, but
the framework doesn't automatically build a transport relay between
RouteMeshes.

Adding a `ChannelName` doesn't create a separate socket or endpoint. After a
MeshNode descriptor is published, the following settings can't be changed.

- Channel [membership](../00-foundation/02-glossary.en.md#membership)
- Object role
- The application-provided code that creates a Spot instance matching a
  registered stable type, [Factory](../00-foundation/02-glossary.en.md#factory)
- Stable type and type capability

## 3. Routing ID

One node-configuration owner retains the configured local identity throughout the configuration lifetime, including before native startup and after native shutdown. Reading that identity does not grant admission. The existing admission owner decides admission and shutdown outcomes. Descriptor and wire identities derive from this source and are not separate authorities for deciding whether a target is local.

From native startup until shutdown, locality is decided with the RID fixed when that lifecycle started. This is the same RID the transport actually uses. A configured identity change during the run does not change decisions for the current lifecycle; the new value applies from the next start.

### 3.1 Automatic RID

MeshNode automatic RID issuance, format, conflict, and lifecycle rules are defined by
[Transport RID and Spot ID Policy §6](../02-channel-transport/04-network-listener-identity.en.md#6-system-wide-transport-rid-and-spot-id-policy). If the prefix is omitted, the framework uses the default prefix for the listener kind.

### 3.2 Entry Spot ID

Entry Spot ID issuance, format, and conflict rules for an Object Server MeshNode are defined by
[Transport RID and Spot ID Policy §6.3](../02-channel-transport/04-network-listener-identity.en.md#63-entry-spot-id).

An Object Server MeshNode issues the Entry Spot ID and publishes it on its descriptor
whether or not the application registered an Entry Spot type. Registering an Entry Spot
type only chooses the application handler this Spot runs; it doesn't change whether the
descriptor carries `entrySpotId`, but it does decide whether the node is a candidate for
creating new Actors ([Actor model §6.3](04-actor-model.en.md#63-selecting-mesh-and-placement-target)).

The MeshNode descriptor mapping and publication rule for the Entry Spot ID are defined by
[Transport RID and Spot ID Policy §6.3](../02-channel-transport/04-network-listener-identity.en.md#63-entry-spot-id).

The order in which Entry Spot is prepared at startup, and the rule that it
isn't published to the descriptor/resolver before initialization finishes, is
defined by [§6](#6-registration-and-startup-order).

### 3.3 Fixed RID

A fixed RID is a setting in which the application chooses the MeshNode RID itself. Implementation
and test scenarios sometimes need to name a specific peer, which an automatic RID cannot do, so a
fixed RID can be used in manual topology and in
[automatic discovery](../00-foundation/02-glossary.en.md#automatic-discovery), regardless of the
object role. Setting a fixed RID and an automatic RID prefix together is a startup configuration
error.

If a MeshNode descriptor with the same fixed RID remains in the Store, the new host exact-reads the
owner lease of the previous lifecycle that the descriptor points to. If that lease is valid, apply the
existing `Conflict` rule. If it is invalid (`Missing`, a different token, or an expired record with
`ExpiresAt ≤ StoreNow`), the host waits until the release wait (35 seconds by default) of
[Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas) passes. It then
reclaims the same RID at the first claim opportunity on the renew-interval schedule, and submits no
claim before then. If the descriptor names this process's current node lifecycle generation, it is the
process's own descriptor and the host does not wait ([Location runtime
§5.1](../05-location-relocation/01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin)). During the
wait, the host start call finishes as in Location runtime §5's startup without
a lease, and the host remains `Preparing`.

**If the descriptor for the same MeshName and RID is `Missing`, the host doesn't wait.** Either the host is starting for
the first time, or the previous lifecycle shut down normally and deleted its descriptor. This is the
same as having no wait to create an object whose authority is `Missing`. After the Store is cleared,
there is no descriptor either, so the host doesn't wait. The operator stops every host that used the
Store before clearing it.

A restart that loses the observation observes again and restarts the entire wait. No mesh query or
existing connection is required, and no new RID is issued.
After reclaim, follow §6's descriptor publication, bind, and admission sequence.

## 4. Object Role and the Features That Can Be Registered

Each MeshNode may select an object role at most once. If none is selected, its role is `None`.

| Object role | Logical object operation | Local [factory](../00-foundation/02-glossary.en.md#factory) and Entry Spot | Target to place a new object on |
|---|---|---|---|
| `None` | Doesn't provide object operations. | Not created. | Excluded from candidates. |
| `Client` | Can start object create, find, and message. | Not created. | Excluded from candidates. |
| `Server` | Includes everything `Client` provides. | Hosts objects of registered types and the Entry Spot. | Becomes a candidate if the registered type and other placement conditions match. |

`Client` and `Server` roles require a Location Store. Selecting `None`
doesn't create an object manager, factory, placement feature, or hidden local
object runtime. Factory and Entry Spot can only be registered on the `Server`
builder. The Entry Spot ID is issued by the framework — the caller can't
generate it or specify a fixed RID for it.

An Object Client can't register a Spot/Actor factory or an application
[Node direct](../00-foundation/02-glossary.en.md#node-direct) handler, which sends a
message to a specific MeshNode by specifying both a MeshName and a target RID.
A RouteMesh Channel Server independent of object features can
be registered on the same MeshNode. This combination isn't an object
placement target, but it is a Channel target.

Only when both MeshNodes are Object Client and neither has RouteMesh Channel
Server membership is a peer connection not made. If either side has Server
membership, it connects even if weight is `0`. A pair with only Channel
Client membership doesn't connect.

The following .NET excerpt is an example for understanding common role
selection and factory registration. It doesn't require the same signature in
other languages; the .NET contract is defined by the
[.NET Configuration Interface](../languages/dotnet/interfaces/03-configuration-topology.en.md).

```csharp
public interface IZLinkMeshNodeBuilder
{
    IZLinkMeshNodeBuilder SetPlacementWeight(int weight);
    IZLinkMeshObjectRoleBuilder Objects(); // starts object role selection.
}

public interface IZLinkMeshObjectRoleBuilder
{
    IZLinkMeshObjectClientBuilder Client(); // can only start object operations.
    IZLinkMeshObjectServerBuilder Server(); // can also register factory and Entry Spot.
}

public interface IZLinkMeshObjectServerBuilder
{
    IZLinkMeshObjectServerBuilder AddEntrySpot<TEntrySpot>()
        where TEntrySpot : class, IZLinkEntrySpot;
    IZLinkMeshObjectServerBuilder AddActorFactory<TActor, TFactory>(
        string actorType,
        Action<IZLinkActorFactoryBuilder<TActor>> configure)
        where TActor : class, IZLinkActor
        where TFactory : class, IZLinkActorFactory<TActor>;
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

```csharp
var mesh = options
    .AddRouteMesh("world")
    .SetPlacementWeight(100); // weight used only for placement selection of a new object.

mesh.Objects()
    .Server()
    .AddActorFactory<PlayerActor, PlayerActorFactory>(
        "player",
        factory => factory.RecreateOnRelocation());
        // fixes stable type, factory, and relocation policy together in one registration.
```

When registering an Actor, User Spot, or Instance Spot factory, the following
two values must both be specified.

- [Stable type](../00-foundation/02-glossary.en.md#stable-type), UTF-8 `1..255` bytes
- One relocation policy among `DisableRelocation`, `RecreateOnRelocation`,
  `PreserveStateWith`

The framework synchronously runs the configure callback exactly once inside
the factory registration call. If the callback returns normally, the
configuration is fixed, and calling the retained builder again afterward is a
configuration error. If the callback throws, that factory isn't registered
and the exception is propagated to the caller.

Stable type is a value compared byte-for-byte, case-sensitive. The framework doesn't apply
normalization and doesn't use a language class FQN as wire or Store identity.
Registering the same `(object kind, stable type)` combination twice is a
startup error.

An overload that omits the relocation policy, or a compatibility default,
isn't provided.

## 5. Object Placement Capability

An Object Server's MeshNode descriptor includes a node-wide placement weight,
Actor/Spot capacity projection, and capability per registered type.

### 5.1 Weight and Capacity

| Item | Contract |
|---|---|
| Placement [weight](../00-foundation/02-glossary.en.md#weight) | Range `0..10000`, default `100`. Independent of Channel weight. An out-of-range value is a configuration error during startup configuration and runtime changes. |
| Per-node Actor limit | Default `0` means no limit. If positive, it's the maximum Actor count in range `1..2^31-1`. A negative value is a startup configuration error. |
| Per-node Spot limit | Default `0` means no limit. If positive, the range is `1..2^31-1`, summing User Spot and Instance Spot. A negative value is a startup configuration error. |
| Per-Spot-stable-type limit | Default `0` means no limit. If positive, the range is `1..2^31-1`, applying to that User/Instance Spot type. A negative value is a startup configuration error. |
| Entry Spot | Fixed at one per Object Server node, excluded from the configurable Spot limit. |
| Pending activation | Default `128`. The target MeshNode accepts a new activation only while its own in-progress activation count is below this limit. |

When creating a new object or moving an existing object to a different node,
the framework selects the target MeshNode. A MeshNode with placement weight
`0` is excluded from new-target candidates for these two operations.

A message sent to an object that already exists on that MeshNode isn't an
operation that selects a new target, so it isn't blocked by this weight
alone. Changing weight to `0` doesn't cancel a reservation already confirmed.

The framework first checks the configured Actor/Spot limit by summing active
count and reserved slots, then applies weight. A limit of `0` skips the
check. If no node satisfies the capacity condition, it's `Unavailable`.
The descriptor's count is a projection for candidate selection — the
Location Store's atomic reservation is the final judgment. The sum of
positive placement weight across remaining candidates is computed using at
least a 64-bit integer so it doesn't overflow.

The startup builder, runtime option, MeshNode descriptor, and monitoring
snapshot use the same weight and capacity values.

### 5.2 Conditions for Selecting a Target Node

A logical create's caller doesn't specify a target RID, predicate, or
placement callback. Even when `InMesh` is specified, it only selects the Mesh
to search for candidates in, not the target node.

The framework selects the target using the following conditions.

1. Confirms the node is in `Serving` state.
2. Confirms the current owner lease is valid.
3. Confirms the requested object kind and stable type are registered.
4. Confirms active/pending capacity remains.
5. Applies node-wide placement weight across the remaining candidates.

Each judgment selects among nodes that meet all of conditions 1-5 (condition 2 is the owner lease
validation of [Location runtime §4.1](../05-location-relocation/01-location-runtime.en.md#41-validating-a-target-descriptors-owner-lease)).
If there is none, but some node with positive placement weight meets conditions 2-4, the create
operation waits for the existing discovery refresh within its remaining deadline and judges again.
It doesn't re-read the Store per request. If there is neither, before ending with `Unavailable` it
reads that Mesh's discovery from the Store once and judges conditions 1-5 again within the same
remaining deadline. The fresh read updates the existing discovery observation, so other judgments
see the same result. This keeps a node that is not yet in the observation, such as a replacement that
has just become `Serving`, from being missed until the next discovery refresh. If there is still
neither, it ends with the `Unavailable` of §5.1. When the deadline expires the result is `DeadlineExceeded`.

The framework reserves a slot to place the object on the selected node so it
doesn't double-use capacity with another creation operation. It doesn't
require the application to select a target RID or owner token.

If `GetOrCreate` found an already-Ready object, it doesn't reapply the
current owner's capacity and weight.

## 6. Registration and Startup Order

The framework starts a MeshNode in the following order.

1. Validates `MeshName`, object role, routing mode, endpoint, Channel set,
   factory, stable type, relocation policy, factory option, and capacity.
2. If a role requires the Location Store, acquires the host
   [owner lease](../00-foundation/02-glossary.en.md#owner-lease) and completes the
   automatic RID's MeshNode descriptor owner CAS. If it's an Object Server
   role, issues the Entry Spot ID and initializes the instance at this step.
   The Entry Spot isn't published to the descriptor and resolver before
   initialization finishes. The wait required for Fixed RID reclaim follows
   [§3.3](#33-fixed-rid).
3. Binds the ROUTER, then fixes the actual endpoint to publish to other
   peers.
4. Publishes the MeshNode descriptor containing all necessary information
   and computes which peers to connect to.
5. After completing [Peer admission](../00-foundation/02-glossary.en.md#peer-admission),
   which checks a connecting remote node's MeshName, RID, lifecycle,
   descriptor, object role, and security identity to decide whether to admit
   it as a ready peer, and preparing the local handler and object runtime, the
   framework publishes `Serving` state and opens up new target selection.

A host using an object role must explicitly register a Location Store.

In manual mode, the application provides the endpoint. If the configuration
uses an expected RID, the expected RID and endpoint are provided together.
Manual mode doesn't provide an object runtime.

## 7. Peer Admission and Messaging

### 7.1 Peer Connection

The peer handshake exchanges the following information.

- `MeshName`
- RID
- [Lifecycle generation](../00-foundation/02-glossary.en.md#lifecycle-generation)
- [Descriptor revision](../00-foundation/02-glossary.en.md#descriptor-revision)
- The immutable `ChannelName` set
- Security identity

If `MeshName` differs or the trust profiles differ, it isn't admitted. When more than one pipe
exists for the same RID, Core selects one ([Core ROUTER §10.1](../../../../../../../core/doc/spec/core/socket/07-router.en.md#101-observing-the-selected-route)), and the framework
admits only the handshake received on the selected route.

**A node that has not yet accepted an admission acceptance (ADMIT) from the peer on the selected route
sends HELLO on that route again at each existing liveness management interval.** When the selection
changes, Core discards the pending records of the standby pipe right before promoting it
([Core ROUTER §10.1](../../../../../../../core/doc/spec/core/socket/07-router.en.md#101-observing-the-selected-route)), so a HELLO sent first on the new route may never reach
the peer. HELLO is idempotent for the same identity. No separate timer is added for this, and HELLO
is not sent again once the node accepts an ADMIT.

**A node accepts an ADMIT received on the selected route only when it arrives after Core has accepted the
node's own HELLO for that route.** While the selection changes, the ADMIT that answers a HELLO sent on the
previous route may arrive first on the new route. The peer hasn't admitted this node's HELLO on the new
route yet, so that ADMIT doesn't make the peer admitted, the node doesn't start a request, and it doesn't stop
sending HELLO. The node sends HELLO on the new route by the rule above and completes admission with an
ADMIT received after that.

**Sending and accepting HELLO close only at the host's [admission seal](../00-foundation/02-glossary.en.md#admission-seal)
(shutdown or drain).** A node that lost its owner lease and can't take new owner work still sends and
accepts HELLO, because replies, relays, and recovery requests for work it already accepted still need the
connection. Whether new work is taken is decided by the Location runtime's owner admission, and mesh
admission doesn't decide it again.

**A node that receives REJECT on the selected route leaves that route not admitted.** If the peer was admitted,
the node removes its admitted record and liveness admission. REJECT does not remove the connection intent; after it
the node follows the ADMIT wait rule above (HELLO is sent again every liveness management cycle). No separate peer
state or timer exists for REJECT.

**The receiver processes records other than the handshake that arrive on the selected route once it
has itself admitted the peer's HELLO on that route. Records received before that are discarded without
processing, and no response is sent.** The receive decision doesn't require that the peer's ADMIT has
arrived. Receiving the peer's ADMIT is the condition for the sender to use that route. The sender starts
a request only on a selected route where it received the peer's ADMIT
([Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification)), and the peer sends ADMIT only after it
admits the HELLO. So a record from the sender arrives after the receiver has admitted it. The receiver
processes that record even if it hasn't yet received the ADMIT for its own HELLO.

After the selected route changes, records the peer sent before the handshake of the new route are
discarded, because the receiver hasn't admitted the peer on the new route yet. A request lost this way
isn't sent again. This loss happens only at a selected-route change, and that request ends with the
binding's typed result or its deadline.

Lifecycle generation is a non-zero opaque equality token. Which lifecycle is
newer isn't judged by numeric magnitude.

When reconnecting with a fixed RID, a connection of a
different generation is only included in target selection after all of the
following conditions are met.

1. The application configuration expresses intent to connect to that peer.
2. Authenticated connection handover has completed.
3. Core's selected route has changed to a new route generation.

In automatic RouteMesh, only the MeshNode with the smaller RID initiates the
connection. If a duplicate candidate arises from manual bidirectional connect or
automatic connection competition, only one
[ready](../00-foundation/02-glossary.en.md#ready) connection is kept, per
[RouteMesh's Duplicate Peer Connection Rule](../02-channel-transport/01-channel-topology.en.md#automatic-only-the-meshnode-with-the-smaller-rid-starts-the-connection).

The intention to keep a connection to a specific peer is expressed as a
[connection intent](../00-foundation/02-glossary.en.md#connection-intent) that the
application configuration or the auto-connect owner registers once per peer. The runtime
attempts connect and reconnect only while the intent exists.

**When the auto-connect owner receives an immediate-reconcile request for a specific peer, it applies
the ordinary reconcile decision to that peer without waiting for its period.** It rereads that peer's
descriptor through the existing Location resolver, and in automatic mode the rule that only the
smaller RID starts connect still holds. The request creates no new kind of intent or separate state;
the requester observes the peer's ready route as the result. Who sends the request and when is
defined by [relocation §4.3](../05-location-relocation/04-relocation-flow.en.md#43-restore-the-target-without-running-it)
and [Session and Actor Binding §8.1](../04-session/02-session-actor-binding.en.md#81-seal-held-messages-and-route-switchover).

- **Removing an outbound intent also removes the binding's connection registration for
  that endpoint, as one decision.** The intent owner calls the binding's public disconnect.
  An inbound peer on the same endpoint doesn't own the outbound registration, so its
  presence is no reason to skip the disconnect — if the old registration remains, a Hello
  sent after reconnecting with a new RID is bound to the old registration and never reaches
  the peer. Whether an endpoint is being replaced is judged in exactly one place.
- **Removing an intent doesn't close a connection that the peer made.** The peer's intent
  owns that connection. While it remains, this node is in the same state as one that never had
  the intent and only accepted the peer's connection. If the selected route hasn't changed, the
  node keeps the peer's admission progress as it is and keeps processing the records it
  receives on that route under the rules above. If removing the intent changed the selected
  route, both sides complete admission again on the remaining route under the selected-route
  rules above.
- **The disappearance of a descriptor alone doesn't close an admitted peer's connection.** The
  peer's termination and [Transport liveness](../02-channel-transport/05-transport-liveness.en.md)
  decide when that connection ends. At each reconcile, the auto-connect owner looks at each peer
  that has no descriptor and removes its intent only if the peer isn't admitted and its RID has no
  ended admitted generation left
  ([Transport liveness §5](../02-channel-transport/05-transport-liveness.en.md#ended-admitted-generation)).
  If either remains, the owner decides again at the next reconcile. The ended admitted generation is
  cleared only after every record Core already received from that peer is delivered, so those records
  are delivered before removing the intent closes the connection. The result is the same on the side that
  started the connect and on the side that didn't. No timer or state is added for this, and
  outstanding requests aren't counted. A peer has no descriptor when it is absent from the re-read
  full list or its owner lease has expired
  ([Location runtime §4.1](../05-location-relocation/01-location-runtime.en.md#41-validating-a-target-descriptors-owner-lease)).
  [Location runtime §10](../05-location-relocation/01-location-runtime.en.md#10-when-a-store-response-isnt-received)
  defines when this is settled during a Store failure and right after recovery.
- **Keeping the connection doesn't extend a peer's eligibility as a target of new work.** A peer with
  no descriptor is left out of new target candidates even while its connection remains. Requests
  already sent and messages to an owner already decided keep using that connection.
- **In the following cases the intent is removed at once, whether or not the peer is admitted.**
  The same peer has a different endpoint, a new descriptor with a different RID uses the same
  endpoint, or the application removes the connection. Records received from that peer but not yet
  delivered aren't waited for and can be discarded with the connection. Normal termination of this
  host follows the socket close in [Transport liveness §7](../02-channel-transport/05-transport-liveness.en.md#mesh-close-linger).
- **A removed intent is terminal.** A late READY for the same endpoint and RID is a
  leftover observation of an earlier attempt, not a new intention to connect, so it doesn't
  reactivate the removed intent; only a new intent is activated. No separate generation or
  state is kept for this.
- **The state in which intent removal and the absence of an admitted peer hold together is
  that peer's lifecycle termination.** Transport loss or the mere absence of a peer is a
  transient state that reconnection can recover. How a request uses this fact and Core's
  connection attempt result is defined by [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).
- **When the binding rejects a connect, only that attempt fails and the intent remains.**
  The intent owner reports the binding's typed error as is through the runtime error
  reporting path and calls connect again at the same intent's next reconcile. A rejection
  neither removes the intent nor ends discovery of other peers or the host lifecycle. A
  rejection is not turned into a success flag that discards its cause.

The following diagram shows the order in which a physical connection is
established — the identity exchanged in the handshake must pass admission
judgment before the physical pipe becomes ready. How the logical target an
application specifies (ChannelName, ActorId, SpotId) uses this physical pipe
is defined by [§7.3](#73-target-selection-per-messaging-method) — this
diagram only draws the physical layer underneath that.

```mermaid
sequenceDiagram
    participant A as MeshNode A (smaller RID)
    participant B as MeshNode B (larger RID)

    Note over A,B: Physical connection layer — selecting a logical target such as<br/>ChannelName·ActorId·SpotId happens separately on top of this connection
    A->>B: starts connect (if automatic, only the smaller-RID side starts)
    A->>B: handshake: MeshName, RID, lifecycle generation,<br/>descriptor revision, ChannelName set, security identity
    B->>B: checks MeshName/trust profile match on the handshake of the route Core selected
    alt matches an admission-rejection condition
        B-->>A: admission rejected
    else new lifecycle, or all 3 manual-reconnect conditions are met
        B-->>A: admission accepted
        Note over A,B: this pipe becomes ready
        Note over A,B: when two pipes exist for the same RID, Core selects one and the framework admits only on the selected route
    end
```

**The accepting side records the other side as an admitted peer and then submits the admission
acceptance.** Records this node sends to that peer on the same Application lane as the admission acceptance
(DATA and REQUEST) leave after the admission acceptance.

### 7.2 Channel Weight Update

The handshake also carries per-Channel weight. When Channel weight is changed
at runtime, the lifecycle generation is kept and only the descriptor revision
increases.

A peer only applies the full weight [snapshot](../00-foundation/02-glossary.en.md#snapshot)
carrying a larger revision within the current generation. A weight change
doesn't recreate the connection or replay application messages, and doesn't
change node-wide placement weight either.

### 7.3 Target Selection Per Messaging Method

| Messaging method | How the target is selected and delivered |
|---|---|
| Node direct | Submitted once to a specific target RID within the caller-specified `MeshName`. An Object Client RID isn't an application Node direct target. |
| Channel | The process-local `ChannelName` index finds the RouteMesh; [Channel Messaging §3](../02-channel-transport/02-channel-messaging.en.md#3-how-to-select-a-target--channelname-select-one-selection-order-weighted-round-robin) selects the target. |
| [Logical Multicast](../00-foundation/02-glossary.en.md#logical-multicast)(a way of delivering one message to several Spots in the same Channel via ChannelName and topic) | First, every remote MeshNode that is a member of that ChannelName and is ready and has Channel weight greater than 0 is selected. Each receiving MeshNode delivers the message to every local Spot subscription matching the ChannelName and topic condition. |
| Actor direct | After confirming the global ActorId's current Ready authority, submits to the current owner route. |
| [Spot direct](../00-foundation/02-glossary.en.md#spot-direct)(a way of specifying a single global Spot ID to send/request to that Spot) | After confirming the global SpotId's current [Ready](../00-foundation/02-glossary.en.md#ready) [authority](../00-foundation/02-glossary.en.md#authority), submits to the current [owner route](../00-foundation/02-glossary.en.md#owner-route). |

Actor/Spot direct only use the logical ID as target. Where
[`ObjectGeneration`](../00-foundation/02-glossary.en.md#objectgeneration) — the number
distinguishing different logical incarnations of the same ActorId/Spot ID — is
used and where it isn't is defined by
[Spot/Actor Routing §2.5](08-routing.en.md).

The ChannelName target selection and message submit boundary is defined by [Channel Messaging §3](../02-channel-transport/02-channel-messaging.en.md#3-how-to-select-a-target--channelname-select-one-selection-order-weighted-round-robin).

Node/Channel/Actor/Spot send and request use the same MeshNode ROUTER.
Classic fanout is a separate PUB/SUB socket contract and isn't included in
MeshNode membership.

[Node direct](../00-foundation/02-glossary.en.md#node-direct) is used for infrastructure,
diagnostics, or manual topology where the specific `MeshName` and RID are part
of the operation's meaning. For an application request that multiple nodes
provide the same feature for, use [ChannelName](../00-foundation/02-glossary.en.md#channelname).

Actor and Spot messaging use the global ActorId or SpotId as target. The
caller doesn't pass NodeRid or MeshName as target.

The current `MeshName` and NodeRid of an existing Actor/Spot are provided by
the Location Store authority. Only for a Missing
[Instance Spot](../00-foundation/02-glossary.en.md#entry-spot-user-spot-and-instance-spot)
can an optional initial Mesh and stable type be specified on the Instance
intent of a [Spot direct](../00-foundation/02-glossary.en.md#spot-direct) fluent call. The
initial Mesh is only used for cold-activation placement, and doesn't
restrict or move an existing owner's current Mesh.

Application payload is processed on the execution object's application turn.
The receive boundary between service-wire control and Core completion follows
[Application job queue §3](../01-execution/04-application-job-queue-and-backpressure.en.md#3-ordinary-ingress-permit-order);
composition with binding completion follows [§7](../01-execution/04-application-job-queue-and-backpressure.en.md#7-composition-with-send-completion).
Internal Framework work such as location reconciliation and reservation proceeds even
while an application handler is waiting. Actor/Spot lifecycle application
callbacks run on the application turn. An application handler isn't run
directly from a transport readiness callback.

ChannelName handlers and RID direct handlers use different namespaces.

- The Channel handler context internally preserves `ChannelName` and reply
  source identity. It doesn't expose `MeshName` or physical route selection
  to business code.
- The RID direct handler context provides the direct route's `MeshName` and
  source RID.

Spot [Logical Multicast](../00-foundation/02-glossary.en.md#logical-multicast) checks the
`(ChannelName, topic filter)` [subscription](../00-foundation/02-glossary.en.md#subscription)
node-locally. The sending MeshNode submits a routed message once per remote
node of the target Channel. The receiving MeshNode acquires a reference to
the same immutable message storage for each matching local Spot and puts it
on the Spot queue.

## 8. Drain and Shutdown

New-work target selection and admission follow [Host relocation §14](../05-location-relocation/05-host-relocation-flow.en.md#14-the-race-between-shutdown-and-relocate) and [§15](../05-location-relocation/05-host-relocation-flow.en.md#15-admission-per-state).

The existing owner's message and timer for a unit that hasn't yet obtained a
relocation permit keep being processed. Once every unit is detached from
source dispatch the host becomes `Relocated`. `Draining` is entered only when
`Shutdown` closes admission; both transitions are owned by
[Host relocation §3](../05-location-relocation/05-host-relocation-flow.en.md#3-host-state-and-completion-results).

A create whose reservation is already finished, an accepted message, a
completion, and a relocation barrier proceed to a terminal state according
to their set deadline and fence. The full shutdown and handoff order is
defined by [Host Relocation And Shutdown](../05-location-relocation/05-host-relocation-flow.en.md).

The state where the runtime is in the process of terminating and can't accept
new operation admission, [`Shutdown`](../00-foundation/02-glossary.en.md#shutdown), doesn't
start a new relocation. `Relocate` moves the Actor, User
Spot aggregate, and Instance Spot according to the registered relocation
policy.

Changing node weight to `0` or starting drain isn't grounds for hiding and
re-creating an existing object, or submitting an application payload to a
different owner as a new operation.

## 9. Observability Information

Runtime snapshots and events provide the following information.

- `MeshName`, RID, lifecycle generation, and endpoint
- Object role and node-wide placement weight
- Active/pending/maximum capacity
- Type capability and reservation failure
- Drain state

RID and endpoint are only used as diagnostic information, not as a metric
label. The detailed contract is defined by
[Runtime State And Operational Diagnostics](../06-observability/01-runtime-monitoring.en.md).

## 10. Verification Requirements

The implementation and contract tests confirm the following using only the
public surface (the MeshNode builder, startup result, MeshNode descriptor,
runtime snapshot and event).

- A duplicate `MeshName` in the same process and an invalid object role
  configuration fail at startup.
- `None`, `Client`, `Server` restrict manager, factory, and placement
  capability as contracted.
- A MeshNode with no selected object role starts as `None` and creates no
  object manager, factory, Entry Spot, or placement capability.
- An invalid combination of object role and Location Store, or a fixed RID set together with an
  automatic RID prefix, fails at startup.
- Automatic RID follows the prefix and lowercase canonical UUID v4 format,
  and fails with a startup configuration error on active conflict without a
  second claim.
- An Object Server node that registered no Entry Spot type still carries
  `entrySpotId` on its descriptor, and a node whose role isn't `Server` carries
  none.
- A replacement lifecycle using an automatic RID uses a new RID.
- The Entry Spot ID uses the same diagnostic prefix as the MeshNode and a
  separately generated UUID v4, and the descriptor publishes the
  lifecycle mapping.
- A replacement lifecycle issues a new Entry Spot ID, and with no provider are
  Entry Spot ID conflicts judged on descriptor writes.
- Duplicate stable type and an omitted relocation policy fail at startup.
- Placement weight allows `0`, default `100`, and the upper bound `10000`,
  and rejects `-1` and `10001` in both startup config and runtime change.
- Capacity is applied before weight, and weight `0` doesn't cancel an
  existing object or an accepted reservation.
- A Channel weight change doesn't change placement weight.
- Channel select-one reflects Channel weight and drain, and doesn't affect
  Node direct.
- Logical Multicast is sent once per remote node, and node-local Spot queues
  share immutable storage.
- ChannelName handler and RID direct handler namespaces and contexts are
  distinguished.
- A Draining node doesn't become a new placement target, and an accepted
  operation proceeds to a terminal state.
- Actor/Spot application calls don't require NodeRid or owner token as
  target.
- Even when both MeshNodes' Application Job Queues are `PAUSED`, a reply for
  an already-started cross-node request progresses through the ROUTER-ROUTER
  Completion connection and can produce terminal completion before timeout.
- RouteMesh connection monitoring reports `CONNECTION_READY` once per logical
  peer, and only Completion physical events use the Completion lane value.
- After removing an outbound intent while an inbound peer on the same endpoint is
  admitted, reconnecting to that endpoint with a new RID makes the remote node receive the
  new RID's Hello and complete admission.
- When two nodes connect to each other and one removes its own intent, the connection the peer
  made isn't closed. Two runs, each with a different node removing its intent, cover both the
  case where the selected route stays and the case where it changes. When it stays, every
  request the peer sends during the removal reaches the handler once and gets its reply. When
  it changes, requests in both directions succeed after admission completes again on the
  remaining route.
- In automatic RouteMesh, when the descriptor of an admitted peer disappears while the peer is
  still running, the connection stays and requests already sent get their replies. This is
  checked on the side that started the connect and on the side that didn't.
- Meanwhile that peer isn't picked as the target of a new Channel select-one, Logical Multicast, or
  object placement. When its descriptor appears again, it becomes a candidate again without a new
  connection.
- When that peer's connection ends while the descriptor is still absent, the next reconcile removes
  the intent and the binding's connection registration together, and no further connect to that endpoint is attempted. This is
  checked for a peer that shut down normally and for a peer whose process ended abruptly.
- When the descriptor of an admitted peer disappears and a new descriptor with a different RID is
  published for the same endpoint, the connection switches to the new peer without waiting for
  the earlier peer's connection to end. It doesn't wait either when the endpoint of the same RID
  changes or when the application removes the connection.
- When the descriptor of a peer that was never admitted disappears, that reconcile removes the
  intent. If the peer is absent from the list read right after Store recovery, the intent is removed
  only after a list re-read past the owner lease TTL settles the absence.
- A late READY arriving for the endpoint and RID of a peer whose intent was removed
  doesn't report that peer as admitted again.
- While the receiving node has admitted the peer's HELLO but hasn't yet received the peer's ADMIT for
  its own HELLO, each Spot or Actor send and Logical Multicast the peer sends on that route reaches the
  receiving node's handler once.
- After the selected route changes, a node that receives ADMIT before it sends its own HELLO on the new
  route doesn't report the peer as admitted and doesn't start a request. The first request it starts after
  it sends HELLO and receives ADMIT on the new route reaches the peer's handler once and gets its reply.
- After the selected route changes, an application record that arrives before the new route's
  handshake doesn't reach a handler, and no response is sent.

---

[Spot and Actor topic index](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 02. Spot Messaging](02-spot-messaging.en.md) · [Next: 04. Actor Model](04-actor-model.en.md)
