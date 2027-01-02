---
title: "Location Runtime"
---

# Location Runtime

[Location And Relocation Topic Table Of Contents](README.en.md) · [Spec Table Of Contents](../README.en.md) · [Next: 02. Location Store](02-location-store.en.md)

> Defines how the Framework finds an application object's current location and moves it to another node.

## 1. Location Overview — Responsibilities of the Location Store

The unit that runs message handlers and Actors is called a
[Spot](../00-foundation/02-glossary.en.md#spot). An Actor can belong to an Entry Spot or a User Spot.
The Spot created as the server entry point when the Framework starts is called an
[Entry Spot](../00-foundation/02-glossary.en.md#entry-spot-user-spot-and-instance-spot). A Spot the
application explicitly creates and manages is a
[User Spot](../00-foundation/02-glossary.en.md#entry-spot-user-spot-and-instance-spot). A Spot created
by its first message, without a separate create call, is an
[Instance Spot](../00-foundation/02-glossary.en.md#entry-spot-user-spot-and-instance-spot).

The node currently processing one Actor/Spot is called the
[owner](../00-foundation/02-glossary.en.md#owner). **The Framework manages this so there are never two
owners at once.** The store holding the current owner and location so multiple nodes can
check it together is called the [Location Store](../00-foundation/02-glossary.en.md#location-store).
Creating and initializing a new Instance Spot from its first message when no instance is
running is called
[cold activation](../00-foundation/02-glossary.en.md#cold-activation). The first message and the
Actor/Spot relocation handoff payload — application state, queue, and timers — aren't stored. The
target that receives the first message keeps it in memory, and the source sends the handoff payload
to the target directly.

The SPI a store implementer must follow is defined by the
[Location Store provider](02-location-store.en.md) document. This document explains the order
in which the Framework uses the Location Store and the state it must keep on failure.

### 1.1 Results the Framework Guarantees

The Framework guarantees the following results.

- It finds the service and connection address that can handle the current request.
- It recognizes only one current owner per Actor/Spot.
- It secures the needed capacity in advance on the node that will create an Actor/Spot.
  Capacity for a move follows §8.1 and §8.2.
- It doesn't create the same Actor/Spot twice at once.
- It prevents a previous owner from belatedly changing the location.
- It restores application state and not-yet-executed work on another node during a host
  replacement.

**Relocation proceeds only while the source and the chosen target process are running.**
Once a process terminates, a different runtime doesn't take over the relocation, and there
is no automatic failover to a different target — creating automatic failover would open a
new path to two owners if the previous process belatedly came back to life.
Re-confirming the actual owner when a Location Store response is lost is, for this reason,
not failover but a required check to avoid creating two owners.

The Core transport only carries bytes — it doesn't interpret Actor/Spot location,
creation, or relocation state.

### 1.2 What the Location Store Stores and What It Doesn't

The Framework stores only location-decision information and completion results in the Location Store.

| Information | Where it's kept |
|---|---|
| Current owner and location, generation number, Spot membership, secured capacity, and relocation progress state | The Location Store. It makes the final decision on which node to recognize as the current owner. |
| Results of requests that finish after relocation | Location Store rows (§9.3) |
| An Instance Spot's first message | The memory of the target that received it. It's lost when the target process ends (§7.1). |
| The application state, unexecuted queue, and timers a new owner restores | The source's memory. They're sent to the target directly (§8). |

The relationship of which Actor belongs to which User Spot is called
[Actor membership](../00-foundation/02-glossary.en.md#actor-membership). The list of relocation targets
stored in the Location Store is the source of truth for membership. The payload the
Restore conversation carries can't change this relationship.

**Even with many Actors, the whole list isn't put into a single record.** The Framework
splits this list into multiple pages.

| Limited item | Value |
|---|---|
| System-wide Actor/Spot count | No fixed cap in this contract. |
| Total Actors belonging to one User Spot | No fixed cap in this contract. |
| One page of the relocation target list | At most 1,024 Actor/Spot entries; stored size at most 1 MiB. |

One entry in the list only states "which object needs to move." It records object
identity, generation, membership, and the change to apply during relocation. Here,
generation is the generation number distinguishing an object re-created under the same ID
from a previous owner's belated request (§3). Actor state and message payload aren't
included — the actual application state and unexecuted work are kept in source memory and
sent to the target directly through the Restore conversation (§8).

For example, if a User Spot has 10,000 Actors, roughly 10 list pages are created. The
last page holds only the remaining entries.

```text
User Spot object list
|
+-- Page 1  : User Spot + Actor 1..1023
+-- Page 2  : Actor 1024..2047
+-- ...
+-- Page 10 : Remaining Actors
```

With many pages, the upper-level list for finding pages is also split across multiple
pages. **The Location Store keeps the whole list's start position, total entry count, and
content checksum.** The Framework uses these three values to confirm no page was dropped
or changed.

The restore data itself doesn't pass through a store. The target verifies the directly
transmitted payload against the total length, chunk count, and checksum the Restore
request declared, and verifies the relocation target list against the Location Store's
total entry count and content checksum. **Restore only begins once both verifications
succeed.** Separate Stores aren't created for Actors versus Spots.

**An external Store provider implements only the Location Store SPI — it doesn't directly
implement the Framework's Actor/Spot rules.**

| Responsibility | Owner |
|---|---|
| Reads and, only when a specified version is unchanged, writes keys and bytes whose meaning it doesn't interpret. | Location Store provider |
| Interprets running node information, owner expiry, and the meaning of the current location record. | Framework |
| Computes remaining capacity, moves multiple objects together, and cleans up failure results. | Framework |

For example, the Location Store provider doesn't need to know whether the bytes it stores
are an Actor owner or capacity. The Framework builds the needed record and only asks the
provider for reads and "all-or-nothing" writes.

A runtime node that sends or receives messages within a connection group of several
participating runtime nodes is called a
[MeshNode](../00-foundation/02-glossary.en.md#meshnode). Among the registration info a host
publishes to the Location Store with its network address and running state, the information
for the MeshNode itself is called the
[MeshNode descriptor](../00-foundation/02-glossary.en.md#meshnode-descriptor), and what a
classic fanout publisher publishes is the
[fanout publisher descriptor](../00-foundation/02-glossary.en.md#fanout-publisher-descriptor).

**The keys and values of the MeshNode descriptor, owner lease, ClientServer descriptor, fanout publisher descriptor, and
authority record aren't an internal choice each language can make differently — they're a public contract.** Because runtimes in
different languages must read and write the same logical record, the Framework in every language passes the same key and the same
bytes to the provider. §3.4 defines this format. Language-private secondary indexes a provider adds aren't part of this public
contract.

The Framework doesn't convert a provider to a specific implementation to call features outside the SPI.
So a different database provider can also implement the same Location Store
SPI and the record format §3.4 summarizes.

The location-lookup and readiness APIs an application uses aren't Store implementation
APIs. The application uses Framework runtime APIs and doesn't call the Store provider
directly.

### 1.3 Normal Move Order — Overview

Moving an Actor or Spot to another node follows the order below. Each step's detailed
mechanics — payload chunk transfer, the temporary queue, the ingress hold, and backlog
merge order — are defined by
[Complete Actor And Spot Relocation Flow](04-relocation-flow.en.md). This document only
restates, in §8–§9, the records and conditions the Location Store records among them.

1. The Framework confirms the currently running node's information, the owner's expiry,
   and the location record.
2. When a `SpotWide` User Spot moves as a whole, it secures the capacity the target node will use in
   the Location Store ([§8.1](#81-values-distinguishing-the-same-move-and-target-request)). When one
   object moves, nothing is secured in advance; the CAS in step 6 checks and deducts the target's
   remaining capacity.
3. After finishing the current application turn, the source captures application state
   and not-yet-executed work and keeps them in memory. It records capture completion in
   the Location Store as `Captured`.
4. The source sends a Restore request to the target. The request carries the payload's
   total length, chunk count, and checksum, and the source sends the payload directly,
   split into chunks, on the same ordered connection.
5. On receiving the request, the target first registers a relocation temporary queue,
   assembles the transmitted chunks, verifies the checksum, and restores the payload into
   an instance not yet exposed externally. Once Restore finishes, it reports relay
   reception ready. The source then relays its ingress hold and sends cutover one-way on
   the same ordered connection.
6. After verifying the complete relay batch and cutover under
   [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover),
   the target changes owner, membership, and capacity together in one step, only if the
   version first read is unchanged. This method is called compare-and-set, abbreviated
   [CAS](../00-foundation/02-glossary.en.md#compare-and-set).
7. After owner change, saved existing work, pre-cutover relay, and remaining temporary
   work enter the real object queue in order. The temporary registration is removed and
   the regular route is installed while dispatch stays closed. Required lifecycle
   callbacks finish before application message processing starts.
8. The source waits for no completion reply after sending cutover and keeps Message
   Follow (except under §10's chained-move exception). It retains the payload and relay batch until authority settlement or the source-lease-expiry terminal under [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).

**The handoff payload and the owner change aren't bundled into one distributed transaction
or 2PC.** The Restore request, each chunk, and the target's owner CAS are bound by the
same `RelocationId`, target attempt, and source fence, and a single Location Store owner
CAS exposes the new owner — instead of synchronizing two systems, the design makes a
single CAS the only point that fixes the owner.

How a payload is handled depends on the work.

| Work | Framework behavior |
|---|---|
| Same-node Actor join | Changes only membership in the Location Store and creates no payload. |
| `DisableRelocation` cross-node move | Rejected before Capture. |
| `RecreateOnRelocation` cross-node Actor/Spot move | Captures the not-yet-executed queue/timers without application state and sends them to the target directly. |
| `PreserveStateWith` cross-node Actor/Spot move | Captures application state and the not-yet-executed queue/timers and sends them to the target directly. |
| Actor/User Spot move for host maintenance | Sends per-target state and incomplete work to the target directly. Only the results of requests that finish after relocation are stored, as Location Store rows (§9.3). |
| Cross-node Actor `JoinSpot`/`JoinEntrySpot` | Sends a payload matching the moving Actor's policy to the target directly. |
| Processing a message while first creating an Instance Spot | Sends creation info and the first message to the target directly. The target keeps the first message in memory and processes it. This is the same for every policy (§7.1). |

Information announcing a running node stops being used once that host's owner expiry
ends. An Actor/Spot's current location record is kept until deleted under a defined
condition. Transport readiness to send a message, the existence of node information, and
an Actor/Spot's current owner are different conditions. The Framework confirms every
needed condition before sending a request or placing a new object.

## 2. Roles and Responsibilities — Provider vs. Framework

The Location Store is registered exactly once in the Framework configuration.

A connection group where several runtime nodes exchange messages is called a
[RouteMesh](../00-foundation/02-glossary.en.md#routemesh). A MeshNode participates in a RouteMesh to
send or receive messages. The
[Object Client role](../00-foundation/02-glossary.en.md#object-client-and-object-server-role) can
request Spot creation/lookup and messages. The
[Object Server role](../00-foundation/02-glossary.en.md#object-client-and-object-server-role) provides,
in addition to this, a function for creating a Spot and the associated lifecycle. This function,
which the application registers and the Framework calls when creating an object, is
called a [factory](../00-foundation/02-glossary.en.md#factory).

**A MeshNode with object role `Client` or `Server` requires a Location Store.** Without a
Store, startup fails with a configuration error before a network socket is opened. The
Framework doesn't create a substitute in-process Store. A MeshNode with role `None`
doesn't provide object create, find, message, or factory.

The mechanism that determines how application state is restored when moving an object to
another node is called a [relocation policy](../00-foundation/02-glossary.en.md#relocation-policy).
`RecreateOnRelocation` creates a new instance without application state, and
[PreserveStateWith](../00-foundation/02-glossary.en.md#preserve-state-relocation-policy) restores stored
application state.

Once registration succeeds, the Framework is responsible for terminating the Store
instance. It first finishes work that uses the Store, then disposes of the instance exactly
once.

The following is the .NET registration example. Other languages follow the same registration rules.

```csharp
services.AddZLinkFramework(options =>
{
    options.AddLocationStore(locationStore);     // makes the final decision on the current owner and location.
});
```

### 2.1 Provider Package Principles

The operation list of the Location Store SPI is
defined by [02](02-location-store.en.md#2-responsibilities-of-the-public-spi). The provider
package boundary is as follows.

- **The SPI types and interfaces are owned by a provider abstraction package or module
  separate from the core Framework API.** The core Framework package depends on this
  abstraction but doesn't re-expose Store operations as an application API.
- **An external provider must be able to implement only the abstraction, without
  depending on the application/Actor/Spot package.** This lets a provider developer write
  a provider that satisfies the SPI without pulling in the Framework's entire Actor/Spot
  implementation.
- Public methods or DTOs specific to descriptor, authority, reservation, capacity,
  aggregate, lease, or change-stamp aren't added to the SPI. The store's commands, key layout,
  scripts, and private record encoding aren't exposed on the SPI either — this boundary
  is what makes §1.2's "the provider doesn't interpret meaning" hold.

## 3. Values Distinguishing Re-Creation of the Same ID from an Owner Change

### 3.1 Distinguishing Whether the Host Process Restarted

For as long as one host process runs, the Framework uses the `(OwnerId, LeaseGeneration)`
combination. **On a process restart, it issues a combination different from the previous
value.** If a running process learns that the Location Store was emptied, changed, or rolled back
to an old state, it creates a new `OwnerId` ([§5.1](#51-decide-the-execution-right-and-rejoin)). In that case the MeshNode's
RID and node run generation stay the same, and connections already made are not closed.

| Value | Issuance and purpose |
|---|---|
| `OwnerId` | A non-reusable value the Framework creates. |
| [LeaseGeneration](../00-foundation/02-glossary.en.md#ownerleasegeneration) | Issued by conditionally incrementing a counter kept in the Location Store. `0` isn't used. Used to reject a previous process's late request; unrelated to how many times an object owner changed. |

Whether a host is currently valid is judged by the expiration time recorded in the Store.
This valid period is called the [owner lease](../00-foundation/02-glossary.en.md#owner-lease). Every
MeshNode, ClientServer, fanout publisher, and Actor/Spot location record uses the same
host-run combination and owner lease.

The Framework directly reads the needed `OwnerId` record. It doesn't judge change
authority merely from enumerating owner leases across the whole Store.

A new `LeaseGeneration` is only issued when a new host acquires owner eligibility or takes
over an expired one. Extending expiry and normal release don't change the value. If the
counter reaches `2^63-1`, it's `GenerationExhausted`. Retrying this result doesn't
succeed, and it doesn't change the Store record or counter.

Renewing an owner lease preserves its SPI value bytes while updating its expiry and provider
version. When a Store batch checks a host's eligibility without mutating that owner lease, the
Framework uses a [`Value` condition](02-location-store.en.md#4-conditional-atomic-batch)
for each lease checked, whether source or target, with the canonical SPI value bytes of that
host run as the expected value.

### 3.2 Object Re-Creation and Owner Change Use Different Generation Numbers

The formal record in the Location Store deciding an Actor/Spot's current owner and change
generation is called [authority](../00-foundation/02-glossary.en.md#authority). Authority uses the
following values for different purposes.

The number distinguishing an object deleted and re-created under the same ID from the
previous object is called
[ObjectGeneration](../00-foundation/02-glossary.en.md#objectgeneration). This number doesn't change when
moving an object to another node, since it's the same object continuing.

| Value | Meaning |
|---|---|
| `ObjectGeneration` | Distinguishes whether an object under the same ID was deleted and re-created. Relocation moves the same object, so the value is kept. |
| [AuthorityOwnerGeneration](../00-foundation/02-glossary.en.md#authorityownergeneration) | Indicates the order in which the same object's owner changed. |
| `StoreVersion` | A provider-issued value CAS uses to check whether a different caller changed the record since it was first read. The Framework doesn't interpret its internal makeup. |
| `OwnerLeaseGeneration` | Indicates which process run the current owner host belongs to. |

**The Framework issues object and owner generations as increasing counters. Only
`StoreVersion` is issued by the provider.** ActorRef and SpotRef use ObjectGeneration.

The stored generation range is `1..2^63-1`; `2^63-1` is the exhausted sentinel and is
never issued. The issued range is therefore `1..2^63-2`. Once the stored counter is the
sentinel, a further issuance is `GenerationExhausted`, and the Store isn't changed.
Repeated calls give the same result. The Framework records that authority as an error
state and doesn't send a network command. The counter isn't reset to 0 or reused past the
range.

### 3.3 Values Stored in the Current Location Record

Nodes registered under the same name participate in one RouteMesh connection group. This
group name is called a [MeshName](../00-foundation/02-glossary.en.md#meshname). It's used to choose
which Mesh to place an object on initially, but isn't part of the SpotId.

The global string address used to find a Spot system-wide is called a
[Spot ID](../00-foundation/02-glossary.en.md#spot-id). It's noted as `SpotId` in the public interface.

**Authority's key is a global ActorId or SpotId.** Both IDs are UTF-8 `1..255` bytes and
must match exactly, including case, to be the same ID. Unicode normalization and case
conversion aren't applied. Spot kind is one of `Entry | User | Instance`. MeshName is the
current placement location and isn't part of the identity key.

A string chosen when registering a factory to identify the same object type regardless of
language is called a [stable type](../00-foundation/02-glossary.en.md#stable-type).

| Stored item | Contract |
|---|---|
| Values preventing change conflicts | `StoreVersion`, `ObjectGeneration`, `AuthorityOwnerGeneration`, current `OwnerId`, and `OwnerLeaseGeneration` |
| Placement information | `Reserved \| Active`, object kind, stable type, target node run generation, and per-kind capacity |
| Time the Store read the record | `StoreNow` |
| Framework-internal data | Initial placement request, the `reservationId` of a pending creation, and relocation progress state |

Key and placement information aren't put again into the Framework-internal data. The
provider doesn't interpret the meaning of the stored bytes.

| Object | Required capacity (slots in range `0..2^31-1`) |
|---|---|
| Actor | 1 Actor slot |
| User/Instance Spot | 1 Spot slot plus 1 slot of that Spot kind/stable type |
| Relocation of a User Spot and its member Actors | 1 Spot slot, 1 slot of that Spot type, and one Actor slot per member Actor |

A bundle secured at once must have at least one positive slot. The capacity secured at
creation and relocation, current usage, and the Store counter all use the same kind
categorization.

**An authority record has no automatic expiration time.** The record is kept even after
the owner lease ends. The owner is replaced and the record is deleted only by an explicit
operation (`NewOwner` or `Delete`) or a conditional release in [§6.1](#61-read-and-cas),
conditioned on the first-read `StoreVersion`. If the record
doesn't exist, only the time the Store read is returned. A temporary `StoreVersion` or
generation isn't created for a nonexistent record.

### 3.4 How Different Languages Read and Write the Same Record

MeshNode descriptor, owner lease, ClientServer server descriptor, fanout publisher
descriptor, authority record (§4, §3.2, §3.3), creation terminal (§7), and
Store ID ([§5.1](#51-decide-the-execution-right-and-rejoin)) must be written with the
same key and value regardless of language, so a runtime in one language can read a record another language wrote. The Framework
calls this an "opaque record." The key of each record is a string that is byte-for-byte fixed (the "logical key preimage"), and
the Framework passes it to the provider as is. The name that
identifies which Channel a message goes to, referenced by the ClientServer server
descriptor's and fanout publisher descriptor's key, is called a
[ChannelName](../00-foundation/02-glossary.en.md#channelname).

| Record | Logical key preimage (UTF-8, values separated by `\0`) |
|---|---|
| MeshNode descriptor | `mesh-node\0{MeshName}\0{hex(RoutingId)}` |
| Owner lease | `owner-lease\0{OwnerId}` |
| Store ID | `store-id` |
| ClientServer server descriptor | `client-server\0{ChannelName}\0{hex(RoutingId)}` |
| Fanout publisher descriptor | `fanout-publisher\0{ChannelName}\0{hex(RoutingId)}` |
| Authority | `authority\0{actor \| spot}\0{Id}` |
| Creation terminal | `creation-terminal\0{hex(SourceNodeRid)}\0{SourceHostGeneration}\0{hex(OperationId)}` |
| Authority isolation revision | `authority-isolation-revision` |
| Authority isolation marker | `authority-isolation\0{actor \| spot}\0{Id}` |
| Authority isolation acknowledgment | `authority-isolation-ack\0{actor \| spot}\0{Id}\0{hex(IsolationGeneration)}\0{OwnerId}\0{LeaseGeneration}` |

`{hex(RoutingId)}` and `{hex(SourceNodeRid)}` are the lowercase hex representation of each
identifier's raw bytes. `{SourceHostGeneration}` is a decimal with no sign and no leading
zero, and `{hex(OperationId)}` is the 32-digit representation, in the same form, of the
128-bit `OperationId` laid out as 16 big-endian bytes. `{MeshName}`, `{ChannelName}`, `{OwnerId}`, and the authority's `{Id}` (the global ActorId
or SpotId, §3.3) are UTF-8 bytes concatenated as-is, without a length prefix — only the
`\0` bytes in the preimage fix the boundary between values, so `MeshName`, `ChannelName`,
and `Id` themselves must not contain a `\0` byte (§3.3 already imposes this constraint on
ActorId/SpotId). The authority preimage's second segment is the literal `actor` or `spot`
naming the object kind — the same string Id is a different key for an actor than for a
spot (e.g. `authority\0actor\0user:42` and `authority\0spot\0user:42` are different
keys), and the Spot kinds (`Entry | User | Instance`) share this segment, so one Id has
exactly one authority row (§3.3). The
[store record golden fixture](https://github.com/zlinksystems/zlink-wire/blob/v0.1.0/golden/store-record-v1.json)
pins the key-derivation vectors for this preimage shape.

The provider stores and compares each record's value only as bytes, without interpreting
its meaning. A creation terminal's value is the `creation-operation-terminal-v2` bytes as
they are (§7). The Store ID's value is the 16 bytes as they are
([Location Store §8.1](02-location-store.en.md#81-store-id)). Every other record's value is a
canonical JSON value that includes at least the following fields.

| Field | Meaning |
|---|---|
| `recordVersion` | The JSON structure version of this record. The current value is `1`. The Framework, not the provider, checks this value; on an unrecognized value it fails explicitly instead of guessing how to read it. |
| `ownerId`, `leaseGeneration` | The `(OwnerId, LeaseGeneration)` (§3.1) of the host that published this record. The authority record instead uses the names `ownerId`/`ownerLeaseGeneration` (table below). |
| `descriptorRevision` | The Revision from §4. Absent from the owner lease record and the authority record. |
| `descriptor` | The MeshNode/ClientServer/fanout publisher descriptor content (§4). Absent from the owner lease record and the authority record. |

`descriptor`'s field list follows this document's §3.3/§4 contract and the .NET
notation the [glossary](../00-foundation/02-glossary.en.md#meshnode-descriptor) already pins. Generation
and revision kinds of integer fields are written as JSON strings rather than JSON
numbers, the same as the generation fields on other records; magnitude values such as
weight, limit, and capacity counts are written as JSON numbers — the golden fixture's
pinned shape is authoritative. RoutingId is a lowercase hex string; timestamps are
strings carrying a Unix epoch millisecond value. All three records carry their own
`ownerId`/`leaseGeneration`/`descriptorRevision` again inside `descriptor` — these are the
same values the same publish operation writes at the record's top level, so they must
always match (written in two places, but CAS treats the whole record as one opaque byte
string, so there's no intermediate state where the two copies diverge). A
provider-internal storage-row version counter some implementations manage internally (for
example, one some implementations put inside the descriptor under the name `generation`)
isn't added to this canonical JSON. The `StoreVersion` that the provider returns already fills that role, and keeping a store
version in two places would require redefining which one is authoritative.

**MeshNode descriptor** — derived from
[the glossary](../00-foundation/02-glossary.en.md#meshnode-descriptor)'s `ZLinkMeshNodeDescriptor`.

| Field | Meaning |
|---|---|
| `meshName` | The RouteMesh group name. |
| `routingIdHex` | The RoutingId's raw bytes as lowercase hex. |
| `lifecycleGeneration` | Distinguishes the current MeshNode run. |
| `descriptorRevision` | Same value as the top-level field above. |
| `endpoint` | The actual advertised ROUTER endpoint to connect to. |
| `entrySpotId` | The Entry Spot ID for an Object Server lifecycle. `null` unless the role is `Server`. |
| `channelWeights` | Selection weight per ClientServer ChannelName. Key is the ChannelName; value is a `0..10000` integer. |
| `applicationVersion` | The application deployment sequence number. |
| `objectCapabilities` | The list of registered object-kind placement capabilities. Each entry has `objectKind` (`actor \| userSpot \| instanceSpot`), `stableType`, `policy` (`unspecified \| disabled \| recreate \| snapshot`), `hasSnapshotAdapter` (boolean), `limit` (integer, `0` means unlimited), and `entryAccepted` (boolean). `entryAccepted` is `true` only when `objectKind` is `actor` and an Entry Spot type registered on that node accepts that Actor stable type; new-Actor candidate selection ([Actor model §6.3](../03-spot-actor/04-actor-model.en.md#63-selecting-mesh-and-placement-target)) uses it. At most 1,024 entries. |
| `objectRole` | One of `none \| client \| server`. |
| `placementWeight` | `0..10000`, default 100 (§4). |
| `capacity` | The "descriptor's count is a copy for operators to check status" projection from §4. `actors` and `spots` are each `{active, reserved, limit}`. `spotTypes` is an array of `{objectKind, stableType, active, reserved, limit}`. Entry Spot isn't included (§4). |
| `activationConcurrency` | The concurrent Instance Spot factory execution limit. `{active, limit}`. |
| `maintenanceWave` | Optional maintenance wave stable ID. `null` if absent. |
| `state` | One of `preparing \| serving \| relocating \| relocated \| draining \| stopped \| error`. |
| `securityIdentity` | The identity that verifies the connecting peer. |
| `ownerId`, `leaseGeneration` | Same values as the top-level fields above. |
| `updatedAtEpochMs` | The time recorded in the Store at update. |

**ClientServer server descriptor** — derived from
[the glossary](../00-foundation/02-glossary.en.md#clientserver-server-descriptor)'s
`ZLinkClientServerServerDescriptor`.

| Field | Meaning |
|---|---|
| `channelName` | The service Channel name Clients query. |
| `serverRoutingIdHex` | The Server's RoutingId as lowercase hex. |
| `lifecycleGeneration` | Distinguishes the current Server run. |
| `descriptorRevision` | Same value as the top-level field above. |
| `endpoint` | The actual advertised endpoint to connect to. |
| `weight` | `0..10000`, default 100. The relative selection weight for new requests and sends. |
| `state` | The same value set as the MeshNode descriptor's `state`. |
| `securityIdentity` | The transport admission identity. |
| `ownerId`, `leaseGeneration` | Same values as the top-level fields above. |
| `updatedAtEpochMs` | The time recorded in the Store at update. |

**Fanout publisher descriptor** — derived from
[the glossary](../00-foundation/02-glossary.en.md#fanout-publisher-descriptor)'s
`ZLinkFanoutPublisherDescriptor`. The same fields as the ClientServer server descriptor
minus `weight`.

| Field | Meaning |
|---|---|
| `channelName` | The Fanout Channel name. |
| `publisherRoutingIdHex` | The Publisher's RoutingId as lowercase hex. |
| `lifecycleGeneration` | Distinguishes the current publisher run. |
| `descriptorRevision` | Same value as the top-level field above. |
| `endpoint` | The advertised PUB endpoint subscribers connect to. |
| `state` | The same value set as the MeshNode descriptor's `state`. |
| `securityIdentity` | The connection admission identity. |
| `ownerId`, `leaseGeneration` | Same values as the top-level fields above. |
| `updatedAtEpochMs` | The time recorded in the Store at update. |

**The authority record** (§3.2, §3.3) is stored as one opaque-record row addressed by one
logical key in all four languages. `objectGeneration` is issued from a
counter that exists once per ID; its key and issuance contract are defined by
[02 §8](02-location-store.en.md#8-generation-counters).

The encoded size of the whole authority record value (the canonical JSON below, including the base64 `payload`) must
not exceed the Location Store value limit ([02 §3](02-location-store.en.md#3-key-value-version-and-clock), 1 MiB).
Framework decides this in one place from the encoded size before writing the record; if it is over, it writes nothing
to the Store and rejects that create or save request as a caller error (the language's standard argument error,
[error model §3](../00-foundation/07-framework-error-model.en.md#3-errors-checkable-before-the-call)). There is no
separate payload size limit.

The authority record's canonical JSON includes at least the following fields. Except for
`payload`, integer fields are written as JSON strings rather than JSON numbers, the same
as the generation fields on the other records (because 64-bit values can exceed JSON
number precision).

| Field | Meaning |
|---|---|
| `recordVersion` | Same as above. The current value is `1`. |
| `payload` | Framework authority payload bytes that hold the Actor or Spot authority state. The format is the `ZLAU` envelope (`authority-payload-v1`, unchanged in 0.37.0 — [07 §10](../02-channel-transport/07-service-wire-schema.en.md#10-durable-envelope)), and its byte layout matches the shared golden (`*AuthorityPayloadHex` in `framework/runtime/wire/golden/aggregate-storage-v1.json`). The owner ID, owner lease generation, mesh name, node RID, and node generation inside it (the **owner location values**) are written in the same change as this record's owner. The Location Store doesn't interpret these bytes. Encoded in JSON as base64 in all four languages. |
| `objectGeneration` | The object's (§3.2) current generation. Issued from the Store-wide monotonic sequence defined above. |
| `authorityOwnerGeneration` | The value distinguishing owner changes (§3.2). |
| `ownerId`, `ownerLeaseGeneration` | The current owner's `(OwnerId, LeaseGeneration)` (§3.1). |
| `allocation` | Placement information (§3.3), derived from dotnet's internal `ZLinkPlacementAllocation`. Includes `state` (`reserved \| active`), `objectKind` (`actor \| userSpot \| instanceSpot` — no Entry Spot; an Entry Spot's Actor is counted as `actor`, §4), `stableType`, `descriptor` (`{meshName, routingIdHex}`, the same shape as a MeshNode descriptor key), `descriptorLifecycleGeneration` (the target MeshNode's `lifecycleGeneration`, CAS-checked against it), and `capacity`. `capacity` is `{actors, spots, spotType}`: `actors`/`spots` are the integer slot counts this allocation secured, and `spotType` is `null` unless the object is a Spot, in which case it's `{objectKind, stableType, count}` (§3.3's "1 Spot slot plus 1 slot of that Spot kind/stable type" — a single flat counter can't express which `(spotKind, stableType)` pair was secured). |
| `pendingCreation` | Creation-in-progress state (§7). `null` when absent; when present, it has `reservationId` and nothing else, the same for Actors, User Spots, and Instance Spots. The creation request and the first message aren't stored (§7, §7.1). A `pendingCreation` that has any other field is an unreadable authority record, handled as below. |
| `aggregate` | Progress of the aggregate change this record takes part in (§8.1). The field is omitted when absent. When present, it includes `aggregateId` (lowercase canonical UUID), `aggregateGeneration` (integer as a string), `index` (JSON number, position in the participant list), `expectedStoreVersion`, `ownerTransition` (`preserve \| newOwner`), `targetAuthorityOwnerGeneration` (integer as a string), and `authorityPayloadSha256`·`membershipMutationSha256` (64 hex characters). |
| `visibleStoreVersion` | The public `StoreVersion` from before aggregate preparation. The change that materializes the aggregate marker writes it, and preparation does not change it when it rewrites this record. The value the framework exposes as the public `StoreVersion` is decided by the `state` of the aggregate record the marker points to ([§8.3](#83-storage-format-of-aggregate-records-and-the-participant-inventory)). In `preparing` and `prepared` the framework exposes this value; in `committed` and `aborted` it exposes this record's physical `StoreVersion`. In `aborted` it ignores the marker and reads the record as an authority without a marker. Which stage this record's relocation is read as is decided by [§8.2](#82-which-node-is-owner-at-each-stage). The field is omitted when `aggregate` is absent. |
| `aggregate.relocation` | Relocation progress of this authority record (§9.1). Includes `relocationId` (lowercase canonical UUID), `phase` (`preparing \| captured \| prepared \| committed \| activating \| activated \| cleaning \| completed \| aborted`), `source`, `target`, `coordinator`, `sourceInventorySha256` (64 hex characters), and `applicationVersion` (integer as a string). `source` and `target` hold `nodeRid`, `nodeGeneration`, `ownerId`, and `ownerLeaseGeneration`; `target` also holds `attemptGeneration`. `target` is `null` in `preparing` and `captured` and complete from `prepared` on. `aborted` keeps the `target` of the phase it aborted from, so it is `null` after an abort from `preparing` or `captured` and complete after an abort from `prepared` or later. 64-bit integers are strings. This list is the complete set of fields; a record with a field outside it (including the earlier `completion`) isn't read and is treated as `DataLost`. |
| `aggregate.relocation.coordinator.expectedStoreVersion` | The original authority StoreVersion the coordinator that started the move read. An opaque string compared only for equality. Distinct from the current expected StoreVersion of a phase CAS. |

The reservation isn't a separate record; it's a state of this one. A reservation is the
interval during which `allocation.state` is `reserved` and `pendingCreation` is present,
and `pendingCreation.reservationId` identifies it. No logical key is reserved for it, and
releasing a reservation another node created is decided from this record alone (§6.1). Reservation state isn't held outside the fields in the
table above — reservation information placed in a field only one language reads doesn't
survive another language's update of that record. Aggregate and relocation progress is also state of this record, not a
separate lock record; whether one is in progress and the pre-commit values are decided from the `aggregate` and
`visibleStoreVersion` fields alone. The keys and body formats of the aggregate record, the participant inventory, and participant change bytes are defined in [§8.3](#83-storage-format-of-aggregate-records-and-the-participant-inventory).

The `aggregate` field holds the aggregate marker fields and an optional `relocation` field. In a relocation whose aggregate marker has not been materialized yet, `aggregate` may hold only `relocation`; that shape does not mean an aggregate transaction marker is prepared. When `aggregate` is present, the marker fields are either all present or all absent, and an empty object is invalid. An authority change that materializes or updates the aggregate marker preserves the existing `aggregate.relocation`, and meanwhile `visibleStoreVersion` keeps the public StoreVersion from before aggregate preparation. Relocation progress is removed by the existing terminal cleanup's conditional authority change; if no marker remains after removal, the `aggregate` field is omitted.

`aggregate.relocation` owns this record's durable relocation phase and the source, target, and coordinator fences. The same facts are not also recorded in `payload` or `visibleStoreVersion`; `payload` stays the §3.4 authority record `payload` (the `ZLAU` envelope). The aggregate generation is owned only by the same record's aggregate marker (`aggregate.aggregateGeneration`), with no copy in `aggregate.relocation`. A Direct Join whose marker doesn't exist yet receives the aggregate generation from the fence of the move request its caller holds. Source cleanup progress is represented by the single phase `cleaning`, with no separate cleanup-state field. Only this one representation is read and written. It is an optional field of `recordVersion` 1. Its absence alone is not taken to mean there is no relocation.

**An unreadable authority record ends with `DataLost`.** When the authority record's canonical JSON or its `payload` (the `ZLAU` envelope) cannot be decoded, or a required field from the table above is missing or malformed, lookup, creation, deletion, and relocation of that ID fail with `DataLost`. The record is not treated as absent, is never overwritten, and is deleted only through the §3.5 procedure below, because losing the owner and relocation facts left in a broken record could create the same object on two nodes. On each such failure the Framework logs the object kind, the ID, and the Location Store key. When this failure goes in a remote reply it uses `relocationDataLost`, the code in the `DataLost` row of [error model §2.1](../00-foundation/07-framework-error-model.en.md#21-wire-failure-codes-and-errorkind), with no new code. The Framework does not delete that record at once: it isolates it as [§3.5](#35-isolating-and-automatically-removing-an-unreadable-authority-record) describes and deletes it only after confirming that every host that could own the ID has let go of it (user decision 2026-12-15, #129, replacing the 2026-12-11 rule that an operator deletes it).

**The activation recovery section of `payload` is always empty.** The last section of the `ZLAU` body starts with a
presence byte and a 4-byte length. A writer writes `0` for both and nothing after them. A reader that finds a nonzero
value handles the record as the unreadable authority record above. This is how a record of an earlier version, which
kept the first message in a store, ends. A store used by an earlier version is emptied before use; there's no path
that reads the old values.

Each language implementation must run a conformance test against the shared golden
fixture that verifies the opaque record's key derivation and value byte representation
(§12).

### 3.5 Isolating and Automatically Removing an Unreadable Authority Record

A §3.4 `DataLost` record is deleted only through the following steps. They serve two purposes: a broken record must not make its ID unusable forever, and while it is being removed an old and a new owner must never run the same ID at once. There is no operator tool, CLI, or operations HTTP endpoint for this (user decision 2026-12-15, #129).

1. **Isolate.** A Framework that confirms `DataLost` creates an isolation marker for that ID only if the record still has the raw version obtained from the provider raw read and the ID has no marker yet; both conditions are checked in one batch. A marker carries an isolation generation unique to `(object kind, ID, broken raw version)`. Another caller that sees the same raw version uses the existing isolation generation instead of creating a marker. The authority bytes stay unchanged while isolated. `DataLost` and isolation apply only to a record whose provider exact read succeeded and returned its bytes and raw version. When a provider reports damage to its own storage format or a transport failure as a Store failure (an unknown `formatTag` or a one-sided key in [etcd §3.2](07-location-store-etcd.en.md#32-metadata-format), an out-of-range expiry, and so on), that is not `DataLost`; it is not isolated and is handled by [§10](#10-when-a-store-response-isnt-received).
2. **Close execution rights.** For an isolated ID, every host permanently closes local admission tied to the ID's earlier incarnation and, through the existing gate, clears queued work and timers that have not started and completions that arrive late. Lookup, confirming creation or recovery, resuming execution after a renewal of the same token, and settling or rolling back a relocation never bypass the isolation. An incarnation once closed is never reopened, and the same rule applies to rejoin in [§5.1](#51-decide-the-execution-right-and-rejoin) and to the startup of a new host. A handler that has already started may run to its end, and its completion is cleared as one that arrives late. A cleanup that fails is tried again at the next heartbeat.
3. **Record that each host let go.** A batch that changes the set of isolation markers also changes the domain's isolation revision. Owner lease claim and renew read the isolation revision **before the scan**, read the isolation list to the end, close admission as in step 2, and then record a `(isolation generation, broken raw version, OwnerId, LeaseGeneration)` acknowledgment for every ID whose cleanup has finished. **For an ID whose handler is still running, or whose cleanup has not finished, only the acknowledgment is put off.** It does not hold back the claim or renew, and it is written at a heartbeat after the cleanup has finished. An acknowledgment written earlier would let step 4 delete the record while the handler runs, so a new owner could run the same ID at once; a renew that waited for the cleanup would let one ID cost the whole host its owner lease. The conditional write of claim and renew also checks that the isolation revision it read is unchanged. If the scan of this round was not read to the end, or the write of an acknowledgment that was not put off cannot be shown, the host does not submit that claim or renew and does not count it as a successful renewal. An isolation revision conflict is not a loss of ownership; the host confirms it with an exact read and scans again. An acknowledgment that already exists is not written again. If the new acknowledgments together with the claim or renew write exceed the provider batch limit, the host first writes the acknowledgments in several batches, each conditioned on the same isolation revision, and then commits the claim or renew batch under that revision condition — these are acknowledgments by the same lease generation at the same revision, so this equals one batch. If not every acknowledgment that was not put off is written, the host does not submit that claim or renew.
4. **Delete.** Let `q` be the Store time at which the isolation marker committed. Marker bytes are fixed before the write, so the isolation batch writes `isolatedAtStoreMs` as `null` and then fills in the Store time returned by the commit response, conditioned on the marker's raw version. If the response was lost, `q` is the Store time of the first exact read of that marker (later than the real commit, so conservative). While `isolatedAtStoreMs` is `null`, step 3 acknowledgments proceed but nothing is deleted. After `q`, the deleting host reads the owner lease list to the end. It remembers the `StoreNow` of that scan (`s`) and the largest `ExpiresAt` among the leases that left no step 3 acknowledgment (`e`, or `s` if there is none). **Whenever a later scan finds a live lease that left no acknowledgment, the host takes `s` and `e` again from that scan.** The earliest deletion time is `max(s, e) + release wait` ([§6.1](#61-read-and-cas)). A generation that put off its acknowledgment can keep renewing, so the first `e` does not decide when it expires. This holds even when the TTL differs between hosts, because it uses the `ExpiresAt` written in the lease. As in §6.1, the host confirms with both clocks that this time has passed. Store time must reach `max(s, e) + release wait`. The host's own local monotonic clock must advance by `max(s, e) - s + release wait` from the time the host received the response for the first page of that scan. If the deleting host restarts and loses these values, it starts again from the scan. If a complete scan after that time finds that every live lease left an acknowledgment, no separate invalidity observation or release wait is proved for each old token. A lease that renewed and expired without the deleting host seeing it is not waited for either. A generation that put off its acknowledgment had closed admission for the ID's earlier incarnation before it renewed, so in either case no new work of that incarnation starts. A handler that had already started can run past the expiry and can overlap with an owner that creates the same ID after the deletion. The release wait does not prevent this. The remaining risk is the same as in [§5.2](#52-where-execution-cannot-overlap-and-the-remaining-risk). For this reason, no inventory of past generations is stored. If that scan finds a live lease that left no acknowledgment, the host does not delete the record and checks again after the time it has taken again. The final batch checks the same isolation generation and raw version together with the index, admission space, membership, and relocation cleanup conditions, and commits the authority deletion and the end of the marker in that same batch. Only after that does creating the ID take the ordinary `Missing` path. The step-4 decision and final batch are separate work from claim and renew: the outcome of claim and renew is decided by steps 1–3 alone, and a Store error, delay or parse failure in step 4 does not count as a claim or renew failure; it is logged and retried at the next heartbeat. A cleanup input (the admission space charge and its target node, membership, relocation state) is used only when it is settled in one of these ways: (a) the canonical JSON is readable and the damage is only in `payload` (the `ZLAU` envelope), so the values of JSON fields that decode and validate on their own are used; or (b) even with unreadable JSON, both permanent generation counters of the ID (the `ObjectGeneration` and `AuthorityOwnerGeneration` issuing counters) are `Missing`, so the ID was never allocated and is deleted with no charge, and the final batch also checks that both counters are `Missing`. Admission space is a per-node total, so in any other case no charge is guessed and subtracted. If a cleanup input cannot be settled this way, or the outcome is unknown, the isolation stays (the Framework keeps surfacing that ID and Store key in logs and monitoring) and is re-checked through [§10](#10-when-a-store-response-isnt-received).
5. **No changes while isolated.** Every batch that changes an authority checks in the same request that the ID is not isolated. If another batch committed first and changed the raw version before isolation, isolation judges the new record from the start.

The only new durable state is the isolation lifecycle: one domain isolation revision, one marker per isolated ID, and one acknowledgment per isolated ID and acknowledged lease generation. Their key preimages are the three rows of the §3.4 table. Values are canonical JSON like the authority, with `recordVersion` 1: the revision is `{"recordVersion":1,"revision":"<unsigned decimal>"}`, the marker is `{"recordVersion":1,"kind":"actor|spot","id":…,"isolationGeneration":"<32 lowercase hex digits, 128-bit random>","brokenRawVersion":"<provider raw version string>","isolatedAtStoreMs":<q>}`, and an acknowledgment is `{"recordVersion":1,"isolationGeneration":…,"brokenRawVersion":…,"ownerId":…,"leaseGeneration":"<decimal>"}`. In the keys, `{hex(IsolationGeneration)}` is the same 32-digit hex and `{LeaseGeneration}` is a decimal without sign or leading zeros. The same key and value vectors are added to the zlink-wire Store record golden fixture. No new periodic timer or per-object lease renewal is added; the existing heartbeat cycle is used. When the isolations and holders to handle at once exceed the provider batch limit, the records are not deleted in parts; the isolation stays.

## 4. Finding Running Nodes and Their Capabilities

A host publishes its network address, running state, and capabilities to the Store. This
information is called a [descriptor](../00-foundation/02-glossary.en.md#descriptor). A MeshNode,
ClientServer server, and fanout publisher each publish their own descriptor, which
includes the current host-run combination.

The feature that lets the Framework read this information from the Store and
automatically configure the necessary connections is called
[automatic discovery](../00-foundation/02-glossary.en.md#automatic-discovery). After reading a
descriptor page, the Framework checks whether the owner lease is live before targeting
that host. Section 4.1 defines the criteria.

| Descriptor item | Contract |
|---|---|
| Revision | A non-zero increasing value the host issues per descriptor. Not a counter shared across the whole provider. If the next value would exceed `2^63-1`, the host switches to `Error` and stops publishing. |
| Page | `1..1000` entries; stored size at most 4 MiB. The next-page value is issued by the provider and isn't interpreted by the Framework. |
| One descriptor | Stored size at most 1 MiB. The registered-type list and state-adapter-support list are each at most 1,024 entries. |

The Framework checks the change number before and after reading the list. It only uses
the whole page when the two numbers match. The provider doesn't expose a store-specific cursor to the Framework.

**A publisher's `RENEW` that carries the same Revision already stored is a harmless
no-op.** The Store reports it as ignored/stale and doesn't re-store the descriptor. A
publisher must increment Revision to change published content — a replayed `RENEW` at an
unchanged Revision never errors and never overwrites the stored descriptor, even if
replayed more than once.

**A runtime call that changes descriptor content starts, within that call, the
publication of the next Revision that reflects the change.** A host doesn't defer that
publication to the automatic discovery polling cycle — that cycle is the interval at
which a host reads descriptors other hosts published, and it doesn't set when a host
publishes its own change. When the publication completes follows the host's execution
model. A caller doesn't assume the new Revision is stored by the time the call returns.

**An automatic discovery coordinator waits for its own descriptor publication without
holding an execution resource.** Even when the coordinator must observe publication
completion, as in republishing after Store recovery, it doesn't block a thread
synchronously; it receives publication completion as a continuation. The same
coordinator may process its next snapshot after the current publication ends — snapshot
processing order is kept. Each publication wait ends within the renew timeout. A
publication not confirmed by the renew timeout counts as that round's publication
failure, and the next renewal publishes again. **Stop cancels a pending publication wait
and completes within the renew timeout even if the Store doesn't respond.** A Store
request that finishes late after cancellation doesn't make the coordinator process
another snapshot or publish again.

The `capacity` counts and `activationConcurrency.active` are copies used for candidate
selection and operational queries; they don't guarantee acceptance. Atomic reservation in the
Location Store secures capacity, and the target MeshNode decides activation acceptance through
its own admission. **A change in these counts alone doesn't start a descriptor publication or a
Revision increment.**

The host builds the whole descriptor during startup first. If it exceeds the size limit,
it doesn't publish a truncated or split version — the whole startup fails instead. The
format and version of application state aren't put in the descriptor.

A descriptor existing alone doesn't mean a message can be sent. RouteMesh must
finish the actual connection's handshake and usage admission too, and ClientServer needs Core to complete the connection. This
state is called [ready](../00-foundation/02-glossary.en.md#ready). A fanout subscriber becomes ready
once it receives, on the per-publisher connection, either the first normal application
record or a well-formed
[liveness beacon](../00-foundation/02-glossary.en.md#liveness-and-liveness-beacon). The liveness beacon
is a dedicated record the publisher sends to check connection state — it isn't an
application message.

### 4.1 Validating a Target Descriptor's Owner Lease

When a host shuts down normally, it deletes the descriptors it published. If the process
stops before doing so, no entity remains to delete the descriptors, and the records
remain in the Store — §11 defines the descriptor lifetime.

A node's automatic routing ID is newly generated for each host process. Therefore, a host restarted
with the same configuration adds its own descriptor under a new routing ID, while the
stopped host's descriptor remains and continues to point to the same endpoint. The Store
then has two descriptors pointing to one endpoint.

A descriptor with a different RID is not classified as self or as an expired host merely
because it points to the same endpoint. Self identification uses the node RID; whether
the publishing host is live is determined by the owner lease validation in this section.

**Before targeting a descriptor read from the Store, the Framework verifies that the
owner lease of the host that published the descriptor is live.** This rule applies to
**every path** that uses Store descriptors to determine a connection peer or operation
target. The table below shows frequently used paths and what happens if they don't
perform the check; paths not listed here aren't exempt from the rule.

| Target selection | Result without the check |
|---|---|
| Configuring an automatic-discovery connection | Connects to the stopped host's routing ID, and every message sent there fails to be delivered. |
| Placement candidates for a new Actor or Spot | Selects a stopped host and can't create the object, causing even an ID that has never been used to fail. |
| The target of Instance Spot **cold activation** | Selects a stopped host, so activation isn't delivered. |
| The **initial** relocation target selection | Attempts to relocate to a stopped host and also blocks cleanup of the source state. |
| A RouteMesh or ClientServer select-one target | Selects a stopped host, so the request isn't delivered. |
| A path that combines a manually configured object-peer endpoint with a Store descriptor | Puts the stopped host's routing ID into the connection intent. |

When incorporating a descriptor into a candidate set or connection intent, the
Framework performs an **exact read** of the owner lease using the owner ID recorded in
the descriptor. That read returns the lease record's bytes and version, expiration time,
and `StoreNow` together. **The Framework compares the two times returned by that read and
remembers the `ExpiresAt` of that owner token.** It doesn't compare against the time when
the descriptor page was read — the two reads observe different points in time, causing
implementations to judge the same lease differently.

A select-one operation using the same descriptor revision and the same owner token
(owner ID and lease generation) doesn't read the Store again. It uses as candidates only
ready targets for which the confirmed Store time of
[§5.1](#51-decide-the-execution-right-and-rejoin) has not reached the remembered `ExpiresAt`.
It does not count elapsed time on its own clock to exclude a target, so a ready target stays a
candidate even while the Store is stopped. If the lease is read again and its `ExpiresAt` has
advanced, the new value replaces the remembered one. **Because it doesn't read the Store,
select-one doesn't encounter a corrupted read result** — corruption has already been
checked when the candidate set is built.

**The same rule applies when receiving from a peer that is already connected.** It covers every case in which the receiver
uses the sending node's owner values (`OwnerId`, `LeaseGeneration`), such as the source request information of
[§9.3](#93-handling-a-request-that-finished-after-the-source-changed) and the bind of
[Session-Actor binding §4](../04-session/02-session-actor-binding.en.md#4-what-binding-connects-and-what-it-stores).

- When peer admission finishes and there is no value for that peer, the validation in this section starts immediately.
  Admission doesn't wait for it.
- **When a remembered value exists, a message neither reads the Store nor waits for a read in progress.** A remembered value
  is used only when its mesh, Node RID, and lifecycle generation all match the peer of the route the message was received on.
  That route must belong to the peer connected now or be an
  [ended admitted generation](../02-channel-transport/05-transport-liveness.en.md#ended-admitted-generation) of that RID.
- The descriptor check that runs every `PollingInterval` validates the descriptor and owner lease of every connected peer
  and, on success, refreshes the remembered `ExpiresAt`. This includes manual connections that don't use automatic discovery.
  The `ExpiresAt` of a peer that has sent no message for a while therefore stays recent.
- A remembered value is dropped only in the following cases. Elapsed time and communication failure do not drop it. This is
  how messages between connected nodes are processed as the table in
  [§5](#5-execution-right-and-new-work-during-a-store-outage) requires while the Store is stopped.
  - The confirmed Store time of §5.1 reached its `ExpiresAt`.
  - A definite Store answer said the lease has another token, or said it is `Missing` and this isn't the normal release
    described below.
  - The owner token in a descriptor that was read differs from the remembered value. In this case the previous value isn't
    used for a new request or bind even before the lease of the new token is validated.
  - The host learned, as described in §5.1, that the Store was replaced.
- **Messages that a peer sent before it shut down normally, and that Core has already received, are processed to the end.**
  While a value is remembered, if an exact read of that owner lease returns `Missing` and the `StoreNow` of that answer is
  earlier than the remembered `ExpiresAt`, the peer is taken to have released its lease normally. The peer is excluded from
  new target selection at once. The remembered value stays in use only for checking the source of records received on a
  RouteMesh route that already finished admission, and it is dropped at the earliest of the following. An answer that arrives
  late doesn't bring back a value that was already dropped.
  - One of the other cases above happens: the confirmed Store time reaches `ExpiresAt`, another token is read, or the host
    learns that the Store was replaced.
  - The peer's [ended admitted generation](../02-channel-transport/05-transport-liveness.en.md#ended-admitted-generation) is
    cleared.
- Dropping a value doesn't change the source information recorded for a request that was already accepted. The fence of an
  existing binding follows [Session-Actor binding §5](../04-session/02-session-actor-binding.en.md#5-bind-and-relay).
- Without a remembered value, a message starts the validation of that peer, or waits for it if it is already in progress.
  Messages from other peers don't wait. If a descriptor of that peer has already been read, the validation reads only the
  lease of that descriptor. If the lease has another token, the descriptor is read once more and validated. If the read or
  the validation fails, the result is `Unavailable`.
- A host doesn't read its own node's owner values from the Store. It uses the values of the owner lease it holds now.

An owner lease is live only when all three conditions below hold.

1. The owner ID in the lease record matches the owner ID recorded in the descriptor.
2. The lease generation in the lease record matches the lease generation recorded in
   the descriptor.
3. The expiration time returned by the read is later than the `StoreNow` from the same
   read.

A live host descriptor list contains only descriptors whose owner leases satisfy these three
conditions. A leftover descriptor record alone does not belong to the live list.

Store time is used because hosts' local clocks can differ. Comparing local clocks causes
different hosts to judge the same lease differently.

This validation applies to new target selection and connect/reconnect candidates. While an
already admitted physical connection serves an established bound route, lease expiry alone
does not remove its intent. This use is limited by §5's execution right and §6.1's release
boundary; ordinary physical-connection liveness still applies. It does not authorize a new route
lookup or admitting a new connection from an expired descriptor.

**If any of the three conditions doesn't hold, the Framework excludes that descriptor
from the candidates.** It also excludes the descriptor when the owner-lease read returns
`Missing`. The exclusion applies only to that descriptor, and target selection continues
with the remaining candidates.

**If the exact owner-lease read returns `Found` without an expiration time, the Framework
treats it as corruption, not expiration.** A lease is always written with a positive TTL,
so a read result without an expiration time can't arise on the normal path. Treating the
missing value as expiration wrongly excludes a valid host's descriptor, while silently
passing over the corruption makes subsequent decisions against the same record.

**The Framework doesn't apply target selection, reservations, or connection-intent
changes until a single target-selection operation has validated every descriptor it
read.** Here, "every" means the descriptors that operation considered as candidates — it
doesn't include descriptors already excluded from the candidates or descriptors it
didn't read. If even one read returns `Found` without an expiration time, processing ends
as follows.

| Call form | Handling |
|---|---|
| Create, activation, or relocation awaited by an application call | Ends with `InternalFailure`; it doesn't continue with the remaining candidates. |
| Background discovery reconciliation or manual peer combination | Applies none of that snapshot's changes; existing connections remain in place. |

The target-selection paths in the first table of §4.1 implement the rule that removes
stopped hosts from target candidates. Whether each remaining candidate can receive
messages is checked separately by the ready determination in the preceding section.

This rule applies **only to the stage that first adds a descriptor to a candidate set or
connection intent**. It doesn't replace an already selected owner or a confirmed target
because the lease expired — post-selection failure handling is owned by the
[failure and failover policy](06-failure-failover-policy.en.md). Section 10 owns how
connection intent is maintained during `StoreFailureGrace`. Even during that grace
period, a descriptor whose expiration time from the last owner-lease read has passed
isn't used for new target selection — this includes refreshing select-one candidates.

An Object Server descriptor has the `Server` role, node-wide placement weight, per-node
Actor/Spot count and limit, supported Spot stable types, and Entry Spot ID.

The relative share deciding how a new object is assigned among several target candidates
is called [weight](../00-foundation/02-glossary.en.md#weight). A larger value means it's selected more
often than a candidate with otherwise-equal conditions — it doesn't mean the number of
concurrent jobs it can handle.

| Setting | Range and meaning |
|---|---|
| Weight | `0..10000`, default 100. `0` excludes it from being chosen as a node to place a new object or to relocate to. |
| Overall Actor/Spot limit | Default 0 means no limit. A positive value is `1..2^31-1`. |
| User/Instance Spot type limit | Default 0 means no limit. A positive value is `1..2^31-1`. |
| Negative limit | A startup configuration error. |

Entry Spot isn't included in Spot count. The Entry Spot's Actor is included in the
overall Actor usage. There's no per-Actor-type limit. Current usage and secured capacity
recorded in the Location Store are the final source of truth. The descriptor's count is a
copy for operators to check status.

When placing an Actor or sending it to an Entry Spot, the target descriptor, host run
generation, and Entry Spot ID are fixed together. This relationship isn't computed by
parsing the SpotId string.

The Framework checks the owner-lease liveness defined in §4.1, `Serving` state, and
remaining capacity. It checks current usage and the amount other operations secured in
the Location Store all at once,
then picks a target by weight ratio. Even if weight changes to 0, an already-Ready object
or a completed reservation isn't canceled.

Topology enumeration only targets MeshNode descriptors. The status of ClientServer
channels and fanout channels is checked via
[Runtime Status Query And Operational Diagnostics "5. Topology State — RouteMesh, ClientServer, Automatic Fanout"](../06-observability/01-runtime-monitoring.en.md#5-topology-state--routemesh-clientserver-automatic-fanout)
(quoted again in §7.4).

<a id="5-blocking-a-previous-owners-new-work-when-the-store-connection-drops"></a>
## 5. Execution right and new work during a Store outage

**A host does not take down running objects only because it can't reach the Location Store.** When the
Store stops, no one can change an owner. So an Actor or Spot that is already running keeps processing
messages and timers, with no time limit, until the Store returns. Objects must be taken down when the
Store works but this host alone can't reach it. In that case another host can create the same object.
This section defines how to tell the two cases apart.
[§5.2](#52-where-execution-cannot-overlap-and-the-remaining-risk) defines when execution does not
overlap and when it can.

The Location runtime decides one execution right per host, and the existing execution gate applies the
result. Other modules do not decide the execution right separately.

| State | Meaning | New work |
|---|---|---|
| Open | The host has the execution right. The state can be open even while the host can't reach the Store. | Accepted. Only work that needs the Store fails, as in the table below. |
| Temporarily closed | The host is confirming the execution right. The state can open again. | Ends with `ShuttingDown`. Work already accepted is held. |
| Discarded | The host lost the execution right. It does not open that object again. | Not accepted. The host does the cleanup in [§5.1](#51-decide-the-execution-right-and-rejoin). |

**Every host that uses a Location Store validates the following relationships at startup.** This
applies whether each node's routing ID was created automatically or set manually.

```text
max(renew interval, renew timeout) + renew timeout < owner lease TTL - owner lease fencing margin
0.0005 × (owner isolation timeout + owner lease fencing margin) + 1 s <= owner lease fencing margin
(10 s + renew timeout + owner lease TTL) + (renew interval + renew timeout + 5 s)
    < owner isolation timeout + owner lease fencing margin
```

- The first formula lets a host try again before the lease ends when one renewal fails.
- The second formula checks that the amount by which Store time can run ahead of real time stays within
  the fencing margin. 0.0005 and 1 s are the bounds set by
  [etcd provider §4.1](07-location-store-etcd.en.md#41-properties-of-store-time), and the same formula
  applies to a Location Store that you implement yourself. With the default margin of 5 s, the owner
  isolation timeout can't exceed about 2 hours 13 minutes.
- The third formula checks that Store news of the expiry (a Store time that another host received and
  reports, §5.1) arrives before another host can take the objects. The first parentheses are the latest time at
  which this host treats the lease as expired (rule 2 of §5.1). The second parentheses are the time
  until a contact (§5.1) reads a Store time after the expiry and reports it in its next ACK. 5 s is the
  RouteMesh probe interval
  ([Transport liveness §3](../02-channel-transport/05-transport-liveness.en.md)). The defaults give
  `43 + 13 = 56 < 65`.

| Setting (per host) | Default |
|---|---:|
| Renew interval | 5 seconds |
| Owner lease TTL | 30 seconds |
| Renew timeout | 3 seconds |
| Owner lease fencing margin | 5 seconds |
| Owner isolation timeout | `owner lease TTL + 30 seconds` (60 seconds with the default TTL) |

Every value must be positive. Violating a relationship above is a startup error. **All hosts that use
the same Location Store namespace must set the same fencing margin, and the same value for owner
isolation timeout minus owner lease TTL.** If the releasing host's value is smaller than the old
owner's value, the release wait ([§6.1](#61-read-and-cas)) becomes shorter and execution can overlap.
This is an operational requirement. The Framework does not exchange settings between hosts to check it.
If the isolation timeout is not set, this requirement holds even when the TTL differs between hosts.

The next renewal starts one renew interval after the previous renewal started. If the previous renewal
hasn't finished yet, the next one starts after it finishes. One owner lease renewal renews the execution
right of the whole host. The host does not renew per object. Automatic RID descriptor registration also
uses the same host-run combination.

**New work while the host can't reach the Store.** When the state is open, work divides as follows. A
Store outage alone does not change the state.

| Work | While the host can't reach the Store |
|---|---|
| Messages to Actors and Spots this host is running, Spot timers, and confirmed bindings with their Sessions | Processed as usual. |
| Sending to an Actor or Spot on another host whose location is already known | Processed as usual (the cache rules of [§7.3](#73-delivering-a-message-arriving-at-a-previous-owner-to-the-new-owner)). |
| Finding a target whose location is unknown, creating an object, and confirming factory or restore results | Ends with `Unavailable`. |
| Starting a new relocation, changing capacity, publishing a descriptor, and changing an automatic RID owner | Not done. A relocation in progress follows the failure table in [Relocation flow §9](04-relocation-flow.en.md#9-timeout-failure-and-cancellation). |

**What temporarily closed blocks and holds.** It blocks all new work in the table above and the start of
every new callback.

- Unstarted work already accepted into the local queue, and timer ticks already in the queue, are held.
  When the gate opens again they run once, except the work that the rules below say does not run, and are not recreated or resent.
- An operation that arrives while closed is not accepted into the queue and ends with `ShuttingDown`.
  While closed, if this host starts to find a target whose location is unknown or to create an object, that
  also ends with `ShuttingDown`. `Unavailable` in the table above is the result while open.
- A timer tick not yet queued is not queued. It is kept and delivered after the gate opens again, under
  the [Spot timer](../03-spot-actor/10-spot-timer.en.md) rules.
- **Holding does not extend an operation's deadline or delay its cancellation.** The caller ends at its own deadline or
  cancellation without waiting for the gate. When the gate opens again, this host decides for each held piece of work whether to run it.
  Work whose deadline has already passed, or which is known to be cancelled, does not run and its permit is returned. It does not matter
  whether the deadline passed before or while the gate was closed. The caller may have requested the same work again after it ended, so
  running a request held for a long time easily runs it twice.
  - For a request from another host, use `ChannelHeader.deadline` for a Spot and
    [`ActorRequest.deadline_unix_ms` (command 25)](../02-channel-transport/06-wire-protocol.en.md#actor-typed-message-profile) for an Actor.
    The source writes the end of the timeout actually applied to the request. The target computes the remaining time once
    on receipt and uses a monotonic clock thereafter. An absent deadline or one already reached on receipt means no deadline,
    so the request runs. The same applies to an unreadable Spot deadline under
    [Spot address messaging §5](../03-spot-actor/06-spot-address-messaging.en.md#5-direct-call-to-an-existing-owner-and-the-completion-boundary).
  - A cancellation that was not delivered is unknown to this host and is not used.
  - One-way sends and timer ticks have no deadline and run under the rules above.
  - A request whose deadline passes after the gate opens runs in its existing order under
    [Submit and completion §9](../01-execution/01-submit-and-completion.en.md#9-request-completion--the-completion-race-and-timeout-budget).
- Processing and cleanup of results from work that already started can proceed within a separate
  deadline. No new Store change is made with owner eligibility that has become invalid.

The initial owner-lease claim at startup is a Store request like a renewal and
finishes within the renew timeout. If a timeout or provider error happens after the
request started, the Framework re-reads the same key to confirm the result, as in §10,
and that confirmation also stays within the same renew timeout. A host that has not
confirmed its lease by the renew timeout finishes startup in the temporarily closed state,
keeps claiming at each renew interval, and publishes descriptors once it holds the lease. A confirmed
descriptor publication is required for `Serving`: the host stays
[`Preparing`](05-host-relocation-flow.en.md#3-host-state-and-completion-results) until it confirms
the publication, and its move to `Serving` follows the readiness conditions in that section. If,
after the lease is held, a timeout or provider error leaves the publication result unknown, the
host confirms it again as in §10; if it still can't confirm it, the host finishes startup as
`Preparing` and retries the publication at each renew interval. A definite rejection because
another owner holds the row is a startup error. In a Fixed RID reclaim, the wait after observing an
invalid lease and the `Conflict` for a valid lease follow
[MeshNode §3.3](../03-spot-actor/03-mesh-node.en.md#33-fixed-rid).
Other claim results `Conflict` and `GenerationExhausted` are startup errors. If the caller
cancels startup, startup ends as cancelled; this rule does not turn it into a success.
A claim that already started is confirmed by re-reading the same key as in §10; a
confirmed lease is released normally and no heartbeat starts.
This confirmation and release are not bounded by the startup renew timeout. The host Stop
deadline is the only bound: within it, the runtime waits for the started claim request's result,
re-reads as in §10 when no result arrives, and releases the lease once it is confirmed as its own.
If the Stop deadline ends first, the runtime makes no further Store calls, leaves the lease to TTL
expiry and emits one diagnostic record (`location.startup_claim_cleanup_abandoned`).

### 5.1 Decide the execution right and rejoin

**A host does not count elapsed time to guess that the lease ended.** The lease expiry is written in
Store time, and when the Store stops, Store time stops too. This host learns of the expiry by receiving
Store time directly or by hearing it from another host. It uses its own clock only when it hears from no
one.

**Store ID.** The Store ID is a random 16-byte value, one per namespace. It serves two purposes. When
hosts that use different namespaces are mixed in one mesh, it keeps a host from applying another Store's
time to its own lease. It also keeps an old process from rejoining an emptied Store without noticing.
[Location Store §8.1](02-location-store.en.md#81-store-id) defines the storage format and the creation
procedure.

- A host first decides the storage format ([Location Store §8.2](02-location-store.en.md#82-store-format)). It does not
  skip this decision when a Store ID already exists. It then reads and remembers the Store ID before its first claim, and
  creates it if it is absent. **A process that has a remembered value does not create one.** If an old process created a new value
  in an emptied Store, it would not notice that the Store changed.
- The batch that prepares the storage format and the batch that newly acquires an owner lease carry a
  `Value` condition on the remembered Store ID. If such a batch ends in `Conflict`, the host reads the
  Store ID again. Other writes do not carry this condition. Those writes are conditioned on the host's
  own owner lease or on the version of a record just read, so an emptied Store already rejects them
  ([§6.1](#61-read-and-cas)).
- If the value differs from the remembered one or is absent, **the Store has changed**. The host discards
  every object. It drops every value it read from the old Store, such as the remembered Store ID, the
  confirmed Store time, the generation starting value, and the location cache. Then it **creates a new
  `OwnerId`** and rejoins. The order is the same as for a host that starts for the first time: storage format decision, Store ID,
  storage format preparation, owner lease claim, descriptor publication. When the host rejoins, the first three steps
  together also end within the renew timeout. If they exceed it, that attempt counts as failed, and the host starts over at
  the next renew interval. If it used the same `OwnerId`,
  the emptied Store could issue the same `LeaseGeneration` again, and an old write that arrives late could
  be accepted as a write of the new lease. A process that dropped its values this way has no remembered value,
  so if it reaches the emptied Store before any other host, it creates the Store ID. It has already recorded
  the discard, so it can't continue without noticing that the Store changed.

**Store news and contacts.** In the RouteMesh `livenessAck`, a host carries the **largest Store time among
the responses it received directly from the Store**, together with that Store ID
([Transport liveness §3](../02-channel-transport/05-transport-liveness.en.md)). This is called **Store
news**. If the host has received no response, it leaves the news empty. It does not pass on values it heard
from other hosts. In this section, a **contact** is a ready RouteMesh peer that has given Store news with
the same Store ID as this host at least once on the current connection. When the connection drops, the peer
is no longer a contact. After reconnecting, it is a contact only from the time Store news arrives on the new
connection. A host that does not create objects is also a contact if it gives Store news. A peer whose Store
news is empty and a `not_required` peer are not contacts.

The **confirmed Store time** is the largest Store time among the responses this host received directly and
the Store news with the same Store ID. Store news that is read late, is duplicated, or came on a connection
that has already dropped also counts, because the fact that this time has passed does not change.

The following rules decide the state. Before starting a new turn, the host applies all Store news it has
received and checks rules 1 to 4.

1. **Discard on confirming another owner.** If a definitive Store response (`Conflict`, `Missing`, or a
   different token) confirms that the host's own owner lease is absent or has a different token, the host
   discards all of its objects. If the host confirms that the authority of one object changed to another
   owner or another incarnation, it discards only that object. A communication failure is not a definitive
   response.
2. **Discard on confirming lease expiry.** When the confirmed Store time reaches the `ExpiresAt` of the
   host's own lease, the host discards all of its objects. If the result of a renewal is
   unknown, the host waits until the expiry that would apply if that renewal had taken effect. Only a
   renewal that started **within 10 seconds** (10 seconds included) after the request start of the last
   successful renewal postpones the expiry this way. The expiry is then taken as
   `ExpiresAt of the last successful response + (request start of that renewal − request start of the last successful renewal) + renew timeout`.
   With the defaults, the latest is 43 seconds after the request start of the last successful renewal. A renewal
   that started more than 10 seconds later does not postpone the expiry, even if its result is unknown.
   Without this limit, a host that heard Store news of the expiry could keep extending its execution.
3. **Close when alone for long, and discard when still alone.** If the owner isolation timeout has passed
   since the request start of the last successful renewal and the host has no contact, the state changes to
   **temporarily closed**. If the host stays without a contact for 15 seconds from the time it closed, it
   discards every object. If a contact appears before that, the reason for closing under this rule is gone.
   The 15 seconds exist so that a short connection drop while the Store is stopped does not take down every
   object.
   Before the first renewal, the host measures from the start of the successful claim request instead.
   - **This applies only to a host that can create objects.** A host that is not an Object Server holds no
     objects that another host would take, so it does not close even when alone.
   - **If no host could take the objects, the host neither closes nor discards.** This is the case where the
     last MeshNode descriptor list read to the end had no other host that can create objects. If the list
     for its own MeshName has no such host, the host checks the MeshNode descriptors of the whole namespace
     (prefix `mesh-node\0`) every time a renewal succeeds, because another MeshName in the same namespace
     can create the same objects. If reading the list fails, the host keeps using the previous list. If it
     has never read a list to the end, it assumes that another host exists.
4. **After a pause, close and confirm.** If the host could not start the next renewal attempt within
   `renew interval + renew timeout` (8 seconds by default) of the start of the previous attempt, the process
   was paused. The host checks this both before starting a new turn and before starting the next renewal. If
   the renewal ran first and overwrote the time of the previous attempt, the fact that the process was
   paused would be lost. If the process was paused, the host follows this order.
   1. It changes the state to **temporarily closed** and records all of its contacts at that time.
   2. It starts one renewal and sends each recorded contact a **probe with a new ID**. The new ID replaces
      the previous ID the host was waiting for.
   3. When the renewal has finished and, for each recorded contact, the ACK for the new ID has arrived or
      the connection has dropped, this confirmation ends.
   4. When 15 seconds have passed since it first closed, the host stops waiting for missing ACKs and for an
      unfinished renewal, and this confirmation ends.
   5. If the host finds that it was paused again during the confirmation, it records its contacts again and repeats
      the renewal and the probes with new IDs. The 15 seconds still count from the time it first closed. If those 15
      seconds had already passed when the process resumed, the earlier confirmation is over. The host then treats the
      new pause on its own: it closes and confirms again from step 1, with a new 15 seconds. Otherwise a host that was
      paused for a long time would open without confirming anything.

**The host opens only when every reason for closing is gone.** There are three reasons for closing: rule 3,
rule 4, and a new claim whose descriptor publication is not yet confirmed (the first claim at startup, and
rejoining after a discard). Each time one of them is gone, the host checks rules 1 to 4 again. It opens only
if no reason remains. Discarded objects do not open again even then, and the host accepts work starting from
newly created objects. Until the confirmation of rule 4 ends, the host does not open even if a renewal succeeds
or a contact appears.

**Clock.** Elapsed time in rules 3 and 4 is measured with a monotonic clock that also advances while the
host is suspended. If the platform has no such clock, the host uses the larger of the elapsed monotonic time
and the elapsed wall-clock time. If the wall clock jumps forward, the only effect is an unnecessary close
and confirmation. The 15 seconds of rule 3 are measured anew from the time of closing, so the jump alone does not
discard objects.

**When the Store returns**, the renewal that the host has been attempting at each renew interval decides the
outcome.

- **If a renewal of the same token succeeds, execution continues as it is.** The reason for closing
  under rule 3 is gone. Objects that were already discarded do not come back. The host does not re-read objects one by one. The Store rejects renewal of an
  expired token, so a successful renewal means the lease was never interrupted. Another host can't release
  or take the objects of an owner with a valid lease (§6.1). Individual Store requests whose result was unknown are
  confirmed as in [§10](#10-when-a-store-response-isnt-received).
- **If a definitive response rejects the renewal**, the host discards under rule 1.

**A host that discarded rejoins empty.** Discard is recorded (latched) immediately and is not deferred to the
next turn. After it is recorded, those objects are not opened or restored again, even if a peer or the Store
returns or a new claim succeeds.

- Queued work and timers that have not started end with loss of the execution right (`NotFound`) without
  running their callbacks. The host cleans up queues, timers, bindings, and delayed completions, and drops
  the state in memory.
- If the host lost its owner lease, the same process claims a new `LeaseGeneration` with the same `OwnerId`
  (or with a new `OwnerId` if the Store changed or rolled back). This claim does not wait until callbacks that
  already started have finished. The Store changes those callbacks make use the old token, so the Store rejects
  them. Waiting for them would let one long-running callback block the whole host from rejoining.
- **If the host discarded but did not lose its owner lease**, it keeps using that token. This happens after a discard
  under rule 3, and when rule 2 took the lease as expired although a renewal with an unknown result had in fact been
  applied. When a renewal of the same token succeeds, the host makes no new claim and does not republish as described
  below. Once every reason for closing is gone, it accepts work starting from newly created objects. It cleans up the
  records of the discarded objects with its own valid token.
- When the new claim succeeds, the host republishes the descriptor that records the new `LeaseGeneration`,
  with the Revision increment of §4 and the `Renew` intent. **The host accepts ordinary new work after it
  confirms that this publication is reflected in the Store.** Opening earlier would start work under the new
  token while other hosts still see the old descriptor. An uncertain publication result is confirmed under
  §10. When the host rejoins with a new `OwnerId`, what it does depends on the descriptor the Store has for the
  same MeshName and RID.
  - **If the node run generation is also the same,** the descriptor belongs to this process itself, even if the
    `OwnerId` written in it is the old one. The host replaces it without a release wait, conditioned on the
    `StoreVersion` it read.
  - **If the node run generation is different,** another process is using that RID. For a fixed RID, follow
    [MeshNode §3.3](../03-spot-actor/03-mesh-node.en.md#33-fixed-rid): the host does not replace the descriptor
    while its owner lease is valid, and replaces it after the release wait when the lease is invalid. While the host
    can't replace the descriptor, its publication is not confirmed, so it stays closed and checks again every renew
    interval. For an automatic RID, the host neither replaces the descriptor nor makes a new UUID. Because it is
    already running, it switches to `Error` and stops publishing ([RID
    collision](../02-channel-transport/04-network-listener-identity.en.md#62-rid-collision-and-lifecycle)).
  - **If the descriptor for that key is `Missing`,** the host creates a new one, conditioned on `Missing`.
- If the host detects a Store rollback ([Location Store §1](02-location-store.en.md#1-scope-and-audience)),
  it discards every object regardless of rules 1 to 4 and rejoins **with a new `OwnerId`**, as when the Store
  has changed, because a counter that rolled back can issue the same `LeaseGeneration` again. This does not
  permit deleting other owners' Store records or emptying the namespace.
- When a User Spot is discarded, the incoming Join attempts it accepted as target that are still before
  verified cutover end with this discard record under
  [Relocation flow §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover). The order of the
  discard record and cutover verification is settled once at the execution boundary that owns the attempt,
  and this ending waits for neither cutover arrival nor a handler turn.
- When a User Spot is discarded, the local member Actors of that incarnation on this host are discarded too.
  When one local member is discarded, the Spot and the other members stay as they are. The shared gate also
  blocks a discarded member's records through the discard record. Member Actors on other hosts are not
  included. Their own hosts decide their execution right.
- For an object in relocation (both source and target), the failure table in Relocation flow §9 and §10 of
  this document settle the result first. After that, if the source remains owner and this host lost its owner
  lease in the meantime, the host then discards the object and does the cleanup below. `Closing` objects
  follow their own lifecycle procedure.
- **Objects that are being created (`Creating`) are discarded too, without waiting for the creation to finish.** A
  factory, initialization, or creation callback that has already started may run to its end, but its result neither
  records `Ready` nor opens the queue. The host doesn't continue the creation with a newly acquired token either. The
  operation that requested the creation and the operations that joined it end once with `Unavailable`, unless their
  result is already settled, and the handler of a waiting message doesn't run. The remaining reservation is removed by
  `Abort` when the host's own token is valid, or by the reservation release of [§6.1](#61-read-and-cas) when it is
  invalid. Neither case has a release wait. If the result of a `Ready` write submitted before the discard is unknown,
  §10 settles it, and if the write was applied, the object is cleaned up below as a discarded `Ready` object.

**The host cleans up the authority of discarded objects.** After the Store returns, the Location repository
alone does this cleanup, one object at a time. The cleanup batch of one Actor handles only that Actor and
does not combine another Actor's authority, capacity, or membership row in the same batch. The batch includes
the conditions §6.1 requires (authority `StoreVersion`, owner lease, descriptor, capacity), the lookup-index
changes of that Actor, and, for a member Actor, removal of that Actor's membership row. For each object, one
of the following applies, based on a Store exact read.

- If the authority still has this host as owner with the same node lifecycle, `ObjectGeneration`, and
  `AuthorityOwnerGeneration`, and points at the host's currently valid lease token, the host performs §6.1's
  `Delete` conditioned on the `StoreVersion` it just read.
- If the authority is the same incarnation but points at the host's own old token that has become invalid,
  this cleanup starts §6.1's release without any application create call. **There is no release wait in this
  case.** The release wait is for another host that does not know whether the old owner is still running. Here,
  this process itself ran the object and has already recorded the discard. One batch checks
  authority `StoreVersion`, owner lease invalidity, descriptor, and capacity as conditions and releases the
  authority and capacity. It does not create a new incarnation, and it does not `Delete` with an invalid token.
- If the authority changed to another owner or incarnation, or is `Missing`, cleanup of that object ends.

A discarded User Spot is cleaned up after the cleanup of every discarded local member Actor is confirmed. The
Spot itself also follows the three cases above.

- Spot cleanup starts after the host confirms that every membership-adding operation the Spot accepted before
  the discard has settled (both target Join attempts coming from other nodes and Joins on the same node).
  Target Join attempts settle under the pre-cutover termination rule of
  [Relocation flow §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover) (including the discard
  record), Relocation flow §9, and §10 of this document. A same-node Join does not resubmit its transaction
  after the discard record and settles its result only through the §10 recheck. This confirmation arrives
  through the continuation of the existing operation, without waiting in a handler turn or creating a new gate
  or queue. On either path, an Actor whose commit is confirmed has become a local member of that Spot, so the
  discard and cleanup rules above apply to it and its row removal is confirmed. Once the source is confirmed
  as owner, that attempt adds no more rows.
- After that, the host reads the membership snapshot of that SpotId and `ObjectGeneration` to the end, and
  submits the `Delete` or release batch only after confirming that no row remains. The gate of the discarded
  incarnation is closed and accepts no new joins, and operations already accepted settle before the snapshot,
  so no new row commits after the snapshot. A Store failure or a scan not read to the end is not treated as
  empty membership. This keeps a live owner's Actor from pointing at a `Missing` Spot.
- While rows of members on other hosts remain, the host does not change the Spot authority and rechecks at
  each existing renew interval. Those rows decrease only through that owner's leave or destroy, a §6.1 Actor
  release started by a create operation for that ActorId, or a §6.1 Spot release started by a create operation
  after this Spot's lease has also become invalid. If a remote member whose owner ended remains and no create
  call arrives, this Spot record stays. The owner cleanup of §11 reclaims only records that match the
  terminating token, so a discarded record that points at an old token can remain even after a normal shutdown.
  Its release follows a create operation that meets the conditions of §6.1. A local discard alone does not
  delete another owner's Actor or its row.
- A `GetOrCreate` that reads the record of a discarded Spot follows the `Ready` result of the §7 table if that
  owner lease is valid, and the invalid-lease results of §6.1 and §7 if it is invalid. Each Actor batch has
  already removed its local member's row, so the number of local members does not enter the Spot batch size.

If the response to a cleanup request is uncertain, the host rechecks under §10. While the target record remains,
the host rechecks at each existing renew interval and resubmits the needed request. Cleanup ends on confirmed
deletion or release, or on a confirmed change to another owner or incarnation. The host does not delete records
of another owner or incarnation.

### 5.2 Where execution cannot overlap, and the remaining risk

If the Store works and only host A can't reach it, another host can take A's objects only after owner isolation
timeout + margin (65 seconds by default) has passed since A's last successful renewal (§6.1). Before that, A
closes or discards at the following times.

| State of A | When A stops new work |
|---|---|
| Connected to a contact that reaches the Store | When that contact has read a Store time after the expiry and an ACK carrying that value has reached A |
| No contact at all | At the owner isolation timeout (60 seconds by default). A closes at this time even if a contact dropped just before it. If A knows of no other host that can create objects, it does not stop (rule 3). |
| Connected only to contacts that can't reach the Store | **A does not stop.** |

In the following cases, the same object can run on two hosts at once.

- **Two or more hosts were cut off together.** If they are connected to each other and none of them reaches the
  Store, they can't tell this from a stopped Store, so they keep running. The overlap has no upper bound. When they
  are connected again, they discard under rule 1 or 2, and the work done in the meantime is not merged.
- **Store news of the expiry is very late.** This is the case where the contact could not read the Store for the
  whole release wait after the expiry, or where the contact or A did not process a received record for a long time.
  The same applies when A resumed from a pause and did not receive the ACK within 15 seconds.
- **A knew of no other host, and only A was cut off.** A does not close, because of the exception in rule 3. A does not
  know of a host that started after the cut, and also not of a host that started before the cut but after A last read
  the descriptor list to the end. A reads the list at every successful renewal, so this gap is usually one renew
  interval. The overlap has no upper bound.
- **The Store was emptied while hosts were alive.** An emptied Store has no records, so another host can create
  the same object without a wait. The old host learns of this only at its next renewal. For this reason, operators
  must stop every host that used the Store before they empty it.
- **The wall clock was set back while the host was suspended.** On a platform without a monotonic clock that counts
  suspended time, the host may not notice that it was paused. It then runs without the check of rule 4 until its next
  renewal or news of the expiry tells it that it lost the lease.
- **A callback that already started runs until it finishes.** Blocking new turns does not guarantee that a callback
  that already started has ended. This limitation also remains with lease/fencing in Orleans and Akka.

In these cases too, only one side succeeds in a change recorded in the Store, because of the token, generation, and
version conditions. These conditions can't block side effects outside the Store. If work must not be processed twice,
the application must block it in its own storage.

**Operational requirement.** Do not restart application hosts while the Location Store is stopped. A restarted host has
never received a Store response, so it can't be a contact, and a remaining host that is left alone discards its objects.
If a Location Store that you implement yourself lets Store time advance while the Store is stopped, then when that Store
returns after being stopped longer than the owner lease TTL, the leases have expired and objects are discarded. The
same rules apply to such a Store.

## 6. Reading and Changing the Current Location Record

`Reserve`, `Preserve`, `NewOwner`, `Commit`, and `Abort` are names of the operations the
Framework uses internally to change a location record. They aren't public methods on the
Store provider. The Framework builds the needed conditions and change content and runs
them as an all-or-nothing Store request.

### 6.1 Read and CAS

Reading authority returns `Missing(StoreNow)` if the record doesn't exist, or
`Found(currentRecord, StoreNow)` with the current value. Changing an existing record uses
CAS to confirm the first-read `StoreVersion` is unchanged.

| Operation | Allowed change |
|---|---|
| `Reserve` | `Missing → Reserved`. Issues ObjectGeneration, the first AuthorityOwnerGeneration, and capacity. |
| `Commit` | That reservation's `Reserved → Active`. |
| `Abort` | That reservation's `Reserved → Missing`. |
| `Preserve` | Keeps the Active owner, ObjectGeneration, AuthorityOwnerGeneration, and capacity in use; changes only `StoreVersion` and Framework-internal data. It does not change the lease token. Ordinary use requires no target information; relocation settlement may clear target information for the same `RelocationId`. |
| `NewOwner` | Changes an Active record to the target owner. Keeps ObjectGeneration and increments AuthorityOwnerGeneration. Moves the capacity the record uses from the source usage to the target usage in the same request. A single-object move has no relocation-specific capacity reservation ([§8.2](#82-which-node-is-owner-at-each-stage)). |
| `Delete` | Removes the Active record and lookup index, and decreases capacity in use in the same request. |
| `Reincarnate` | Changes an Active record under explicit Close into a new incarnation of the same owner. Issues a new ObjectGeneration and the first AuthorityOwnerGeneration, and keeps the owner, lease, and capacity in use. Used only in step 3 of [Spot address messaging §7](../03-spot-actor/06-spot-address-messaging.en.md#7-close-and-the-generation-boundary). |

Applying `Preserve`, `NewOwner`, `Reincarnate`, or `Delete` to a Reserved record is `Conflict` and
changes nothing. An Active owner change is only done via `NewOwner` or the final change of
a whole User Spot move. There's no separate create operation name.

The Framework puts the expected version, counter, record, and lookup-index changes into
one Store request.

**A batch that newly creates a record is conditioned on the writing host's own owner lease, unless it is
conditioned on the `Version` of a record it read.** If the batch were conditioned only on the target's
lease, an old host that does not yet know the Store was emptied could reserve with a new host as target and
write an old generation again. Storage format preparation and the lease claim, which happen before the host
holds a lease, are conditioned on the Store ID instead (§5.1).

`Preserve`, `Reincarnate`, and `Delete` verify the current owner lease. `NewOwner`
verifies the first-read `StoreVersion`, the target lease, and the target's remaining capacity. On
success it keeps the record's object kind, stable type, and capacity bundle and updates source and
target usage in the same request. The creation transitions
(`Reserve`, `Commit`, `Abort`) verify both the target owner lease (owner ID and lease generation)
and the `StoreVersion` of the target MeshNode descriptor record as first read. `Reserve` also verifies
the requesting host's own owner lease. The descriptor
condition carries the `descriptorLifecycleGeneration` CAS — the owner lease may stay the same when
a MeshNode lifecycle restarts within the same process. If the record
doesn't exist or the lease is stale, it's `Conflict` and nothing changes. If the target
information combination itself is invalid, it ends as a Framework-internal error before
calling the Store.

**Release and re-creation of a steady `Ready` record owned by another host, and Fixed RID reclaim, happen
only after the release wait.** The old owner may still be running without reaching the Store. This wait
does not apply to the following.

- The authority record itself is `Missing`. There is no record to release, so §7's creation procedure
  applies as is.
- Release of a reservation whose target lifecycle has ended, described below. Only its existing conditions
  are checked.
- Replacement, with a new `OwnerId`, of a descriptor that names this process's current node lifecycle
  generation (§5.1).
- Cleanup of an object whose discard this process itself recorded
  ([§5.1](#51-decide-the-execution-right-and-rejoin)).

```text
release wait = owner isolation timeout + owner lease fencing margin - owner lease TTL
             = 60 + 5 - 30 = 35 seconds (defaults)
```

The releaser watches for the first Store exact read that shows the owner token recorded in the authority
record to be invalid: that token's owner lease record is `Missing`, has a different `LeaseGeneration`, or is
expired with `ExpiresAt ≤ StoreNow`. At that first observation it records **its own local monotonic time and
the `StoreNow` of that response as one pair**. It submits the release CAS only after **both** times have
advanced by the release wait.

- **Its own clock alone is not enough.** While the Store was stopped, the old owner had no way to learn of
  the expiry, so that time does not count toward the wait.
- **Store time alone is not enough either.** Store time can run ahead of real time by up to its bound.
- There is one pair per owner token (owner id and `LeaseGeneration`). When releasing another authority record
  that names the same token, or a User Spot member, the releaser uses the pair already recorded for that token.
  It does not reuse an observation of a different token. If the Store ID changes, it drops the pairs.
- While waiting, the result is `Unavailable`. If the releaser restarts and loses the observation, it observes
  the invalidity again and measures both times from the start. This only delays release, so it is safe. Mesh
  queries, responses, and connection state are not release conditions. Neither the `ExpiresAt` of an expired
  lease nor the owner's last renewal time needs to be reconstructed.

A lease becomes invalid only after the TTL has passed since the last successful renewal request started, so
the release time is at least
`last successful renewal request start + TTL + release wait − ε = last successful renewal request start + owner isolation timeout + margin − ε`.
`ε` is the combined error of the amount by which Store time runs ahead and the difference in local monotonic
progress between the two hosts. If `ε ≤ margin`, this time is no earlier than the time at which an owner left
alone closes new work (the owner isolation timeout). This is not a comparison of absolute values from different clocks, and it applies within
the clock operational limits of [Location Store §1](02-location-store.en.md#1-scope-and-audience). Operators
must not shorten the wait by forcibly replacing or deleting tokens.

After a host ends abnormally, its objects can be created again 65 seconds after the last successful renewal
request started, with the defaults. If the host ended 0 to 5 seconds after that renewal, this is roughly 60 to
65 seconds after it ended. Time during which the Store was stopped, a delayed observation, and a releaser
restart postpone it further. A normal shutdown cleans up its own authority and lease, so it has no such wait.
Elapsed waiting time alone does not mean that the release succeeded. The final CAS checks all of the authority
version, lease invalidity, descriptor, and capacity conditions. The lease of the same authority token must
still be invalid at the time of the CAS.

**A reservation whose target lifecycle has ended is released.** If the target owner lease of a
`Reserved` record is missing, has a different `LeaseGeneration`, or has expired, or if the target
MeshNode descriptor record is missing or has a different `descriptorLifecycleGeneration`, that
reservation's target lifecycle has ended. The Framework then changes `Reserved → Missing` and
returns the pending capacity. This does not need the eligibility that created the reservation. The request
checks, as conditions together, the authority `StoreVersion` as first read, the state of the owner
lease record as read (version or absent), the state of the descriptor record as read, and the
capacity record. Capacity is the counter
keys of [Location Store §4.1](02-location-store.en.md), which a reservation always creates, so a release whose
key is absent means Store data corruption. There's one capacity record per
Mesh name and RID, and it carries over when the MeshNode lifecycle changes — it counts every
unreleased allocation and isn't reset when the descriptor is published again. Releasing a previous
lifecycle's reservation therefore returns capacity to the same record. If the return would
go below zero, it's judged as Store data corruption and nothing changes. The Location repository
alone makes this decision — `Reserve` uses the same decision when it reads an existing `Reserved`,
and so does the startup scan when it passes a previous lifecycle's `Creating`. If the target owner
lease is valid and the descriptor is the same lifecycle, the reservation isn't released.

**A steady `Ready` object record whose owner has ended is also released on re-creation.** An
operation that creates a new incarnation of the same ID is an Actor `Create` or `GetOrCreate`, a User
Spot `GetOrCreate`, or a new message with [Instance intent](../00-foundation/02-glossary.en.md#instance-intent). When such an operation reads a
steady `Ready` record whose owner lease is missing, has a different `LeaseGeneration`, or has
expired, the Location repository releases that record. **The type's relocation policy isn't considered.**
The policy configures planned moves, and no policy has state to bring back after the owner has ended. A User Spot's `Closing`
isn't eligible merely because its allocation is `Active`; it follows its own lifecycle procedure.
Whether an Instance Spot's first message has finished doesn't affect the steady `Ready` decision, and the same holds for "steady `Ready`" in other documents that refer to this release. An Actor's `Closing` is a state in which the destroy
has already closed admission, so if its owner lease is missing, has a different `LeaseGeneration`, or
has expired, it's released by the same conditional batch. Both a creating
operation and a call that destroys the same generation start this release. For an Instance Spot, the target
that received the activation envelope requests the release. If no placement target exists or `Reserve` fails
after the release commits, the record is already `Missing`, so the ordinary creation procedure applies. The
node that requested creation doesn't need to register the type — in a deployment that splits session nodes
from play nodes, the requesting node has no factory. A
User Spot is released only when every Actor membership remaining for that SpotId and
`ObjectGeneration` belongs to an **ended-owner member**; no membership at all satisfies this. An
ended-owner member is an Actor whose authority is a steady `Ready` record pointing at the same
SpotId and `ObjectGeneration`, and whose recorded owner lease is absent, has a different
`LeaseGeneration`, or has expired. If any member has a valid owner lease, carries relocation progress
or belongs to an aggregate, or hasn't finished its first activation, nothing changes — so that an
Actor of a live owner never points at a missing Spot and an in-flight move isn't cut. The repository
starts a new membership snapshot only after an exact read confirms that the owner lease recorded in
the old Spot authority is invalid, reads it to the end, and reads each member's Actor authority from
the same snapshot. Membership-addition commit conditions follow [Spot and Actor membership §1](../03-spot-actor/05-spot-actor-membership.en.md#1-identity-and-authority),
so no membership commits to that incarnation once its lease is invalid. An expired snapshot
discards prior pages and is read again; Store failure or an incomplete scan isn't treated as empty
membership, and neither is a process-local list. A record that carries relocation progress
or belongs to an aggregate isn't subject to this release and follows its own recovery procedure.
The first message of an Instance Spot released before that message's handler finished isn't run again. The release checks, in
one batch, the same conditions as the reservation release above (authority `StoreVersion`, owner
lease state, descriptor state, and capacity record), removes the authority together with that
incarnation's membership, and returns the active capacity. If ended-owner members exist, the same
batch also conditions on each member Actor authority's `StoreVersion` and invalid owner lease, and
releases that Actor authority and its capacity the same way. A released member Actor becomes
`Missing`, and a later creation of the same ActorId starts a new incarnation. If this batch exceeds
the provider's single-batch bound, nothing is removed partially; nothing changes and `Unavailable`
is returned. Only after the release commits is a new
incarnation created from `Missing` — the previous incarnation's state and accepted operations
aren't carried over. Before the release decision, the Framework checks that the kind and stable type match
(a different type keeps the existing `TypeMismatch`). If the owner lease is
valid, the existing result for the type and operation is returned. If the owner lease is invalid
and the release conditions aren't met, `Unavailable` is returned. Ordinary messages and `Find`
don't start this release. This release is a conditional repository batch, distinct from `Delete`,
which requires a valid owner lease. Besides create operations and a call that destroys an Actor in
`Closing`, only the post-discard cleanup of §5.1 starts this release. It does so when the owner's own record of
the same incarnation points at its own old, invalid token. The conditions are the same, and no new incarnation is created.

**An operation that receives `Conflict` continues after re-checking its eligibility.** A provider
`Conflict` changed nothing but doesn't say which condition failed. The Framework re-reads the
authority record and checks that the first-read state (still `Missing` if it was `Missing`, otherwise
the first-read `StoreVersion`) and the reservation identity the operation has are unchanged and
that the Location repository still judges the operation's §6.1 eligibility to hold. If so, it re-reads the capacity, counter, and descriptor records the request
needs, rebuilds all of its conditions and changes, and requests it again. Otherwise the operation's
existing result classification applies. Factories and application callbacks aren't run again. This
repetition happens within the operation's deadline with no separate retry cap, except that
[§10](#10-when-a-store-response-isnt-received) decides when the repetition of a relocation target's
`NewOwner` and a `SpotWide` whole-unit batch ends.

`Preserve` carries no relocation capacity reservation information. A standalone relocation's
`Preserve` updates target readiness data on the
first-read `StoreVersion` and keeps the owner and usage. Target readiness follows
[§8.2](#82-which-node-is-owner-at-each-stage). Relocation settlement uses this same `Preserve` operation.
For a `SpotWide` unit, source `Preserve` and the target's whole-unit conditional batch both compare the
`StoreVersion` of the Spot aggregate authority record. A successful request changes that version, so both
cannot commit. For a single-row unit, the source may first commit `Preserve` against the `StoreVersion` expected
by target `NewOwner`. The owner and generation then stay the same while that version changes, so a late
target CAS fails. The source verifies its current owner lease and clears target data for
the same `RelocationId`. If target `NewOwner` committed first, source `Preserve` cannot
succeed. An indeterminate response is checked using the same key and version under
[§10](#10-when-a-store-response-isnt-received).

### 6.2 Reading Multiple Pages as a List from the Same Point in Time

A recovery task reads a Store record across multiple pages. **The list as it existed when
reading of the first page began must be preserved through the last page.** One page is
`1..1000` entries and stored size is at most 4 MiB.

The first request has no next-page value. Subsequent values are non-empty, at most 4,096
bytes, and the Framework doesn't interpret or assemble their content. A value that's
expired, or used for a different list read, is `ScanExpired`.

The provider returns records in key byte order. A record found on a page is only a
candidate for change. The Framework re-reads that key and only changes it if the version
first read is unchanged. How the provider manages a same-point-in-time list, delete
markers, and cleaning up stale data isn't part of the public contract.

## 7. Creating an Actor or User Spot

Actor and User Spot are created via the Manager's `Create` or `GetOrCreate`. Instance
Spot doesn't use a separate create API. When there's no Instance Spot, the node that
receives the first message creates the Spot and processes that same message. This
behavior is described in §7.1.

| Object | How ID is decided |
|---|---|
| Actor | The caller specifies the global ActorId. |
| User Spot `Create` | The Framework issues a lowercase canonical UUID v4 string as SpotId. |
| User Spot `GetOrCreate` | The caller specifies the global SpotId and stable type. |
| Entry Spot | Only the Framework issues the ID. |

Specifying `InMesh` picks a node from that Mesh. If omitted, when there's exactly one
object-role Mesh, that Mesh is used. With no candidate, `NotConfigured`; with two or more,
`InvalidOperation`; if the specified Mesh doesn't exist, `NotFound`.

A Create call can only be submitted once. Submission uses one deadline spanning from
location lookup through `Ready` confirmation. Specifying the same option twice, or
resubmitting the same call, is `InvalidOperation`.

An encoded creation request is at most 1 MiB. The source sends it as the application payload of command 47 or 49 and
doesn't store it in the Location Store. Nobody continues a creation whose target ended partway, so there's no reason to
keep it.

```mermaid
sequenceDiagram
    participant S as Source
    participant T as Target
    participant L as Location Store

    S->>L: read the current location
    S->>T: send the creation request
    T->>L: secure a Creating record and capacity with itself as owner
    L-->>T: return the creation generation and StoreVersion
    T->>T: run factory, initialization, and callback
    T->>L: record Ready or a failure result together with returning space
    T-->>S: return the final result
```

**The source reserves nothing.** It reads the current record and applies the result table below, and only when the record
is `Missing` it picks one candidate with weight greater than 0 and sends the request.
[Actor model §6.3](../03-spot-actor/04-actor-model.en.md#63-selecting-mesh-and-placement-target) owns the Entry Spot
condition for creating a new Actor. The capacity numbers in a descriptor only help to pick a candidate; the target's
`Reserve` decides whether there is room. If sources reserved, several of them would change one target's capacity record
at the same time and cause each other's `Conflict`. When the source and the target are the same node, no command is sent
and the same procedure runs inside that node.

**The target `Reserve`s with itself as owner.** It keeps the request bytes in memory and submits `Reserve` after checking
the following.

- The command's target node RID and run generation are its own, and the source's RID and run generation are those of the
  peer connected now.
- It is in `Serving` state and has registered the requested stable type. For an Actor it also has an Entry Spot that
  accepts the type.
- The deadline hasn't passed.

`Reserve` handles the following as one batch. If any condition isn't met, nothing is written. An Instance Spot's `Reserve`
doesn't have the second condition, because its creation result isn't stored.

| Condition | What is written |
|---|---|
| The authority record is `Missing`. | A `Creating` record. `ObjectGeneration` and `AuthorityOwnerGeneration` are issued, and `pendingCreation.reservationId` is set. |
| The final-result record of the same operation is `Missing`. | — |
| The target's owner lease is valid and its descriptor has the same run generation. | — |
| There is room left. | The pending capacity is added. |

Only the target whose `Reserve` succeeded runs the factory. It passes the request it received to the factory and doesn't
read the creation request from the Store.

**A target that couldn't create answers with the reason, and the source decides what to do next.**

| What the target confirmed | Answer | What the source does |
|---|---|---|
| This node can't create it: no room left, not `Serving`, a type or Entry Spot condition that isn't met, or a different run generation. | `Unavailable`, `routeNotConnected` | Excludes that host run generation and picks another candidate up to the deadline. |
| There's an authority record that isn't its own reservation, or a reservation it made can no longer be continued. | `Unavailable`, `actorLocationStale` for an Actor and `spotMoving` for a User Spot | Excludes no candidate, reads the current record again, and applies the result table. |
| A final result of the same operation already exists. | That stored result | Ends with that result. |
| The deadline has passed. | `DeadlineExceeded` | Ends. |

- `routeNotConnected` is used only when the target confirmed that the Store holds no reservation of this operation. It
  isn't used for a failure after the reservation.
- Once the target has sent the request that records the final result, it doesn't answer with one of the `Unavailable`
  codes above before it confirmed that the request didn't take effect. This keeps the source from starting a creation
  again that was already declined or finished.
- When no candidate is left, the source ends with the last `Unavailable` it received.

**When `Reserve` is a `Conflict` or its response isn't received, the target reads the authority and then the final result of
the same operation.** If there is a final result, it answers with it. Only when there is none does it judge the authority it
read by the rules of §7.1, and a resubmission checks all the conditions above again. Without looking at the final result, a
creation that was already declined would be resubmitted until the deadline, because its authority is `Missing`. If the
authority is another reservation or another owner's record, the target answers with `actorLocationStale` or `spotMoving`. A
reservation that takes effect after the deadline is also deleted as in §7.1.

| Callback result | Result also recorded in the Location Store |
|---|---|
| Approved | `Creating → Ready`, converts secured space to in-use, and records `Created`. The same for Actors and User Spots. |
| Application decline | Deletes `Creating`, returns the space, and records `Rejected` with the object ID and `ObjectGeneration` of the declined reservation. The same for an Actor and a User Spot. |
| Exception | Deletes `Creating`, returns the space, and records a typed `Failed`. |
| Framework processing failure before the callback | Cancels the same creation record and returns the space. Doesn't create a final application result. |
| Cancellation while the callback runs (operation deadline, shutdown) | Same as the row above. Cancellation is not a creation result, so `Failed` is not recorded. |

Actor creation is decided by the Entry Spot callback; User Spot creation by that User
Spot's callback. An application-returned `Rejected` and a callback exception are
different results. If the process terminates mid-way, the factory may run again for the
same ID and same generation. So the factory must not break state if the same request
runs again.

If the existing record's owner lease is invalid, the operation completes with the [§6.1](#61-read-and-cas)
result and proceeds to the `Missing` creation procedure only when the release commits. The `Ready` rows
in the table below apply only to a record whose owner lease is valid.

| Current record | `Create` | `GetOrCreate` |
|---|---|---|
| `Ready` of the same type | `AlreadyExists` | existing ref |
| `Creating` of the same type | An Actor waits for the in-progress creation result, then follows [Actor model §6.5](../03-spot-actor/04-actor-model.en.md#65-the-difference-between-create-and-getorcreate). A User Spot gets `AlreadyExists`. | waits for the in-progress creation result. |
| `Closing` of the same type | `AlreadyExists` | For Actors and User Spots, follows the authority-change wait and subsequent steps in [Spot address messaging §3.2](../03-spot-actor/06-spot-address-messaging.en.md#32-convergence-of-concurrent-requests). When called in the turn that destroyed that Actor, it ends with the error in [Actor model §6.5](../03-spot-actor/04-actor-model.en.md#65-the-difference-between-create-and-getorcreate) before the Store is read. |
| A different Actor type | `TypeMismatch` | `TypeMismatch` |
| A different Spot kind or type | A User Spot gets `AlreadyExists`. The Framework issues the ID, so types are not compared. | `TypeMismatch` |

If the deadline passes while waiting without the creation-completion condition being met,
it's [`DeadlineExceeded`](../00-foundation/02-glossary.en.md#deadlineexceeded). The next call re-reads
the Location Store.

Even if a response is lost, the same request's result must be re-checkable. The Framework
uses the source Node RID, source host run generation, and a 128-bit `OperationId` as the
request identifier.

| Stored final result | Contract |
|---|---|
| Format | `creation-operation-terminal-v2` (a protobuf message, [07 §10](../02-channel-transport/07-service-wire-schema.en.md#10-durable-envelope)). Network correlation and reply route aren't stored. |
| Storage | One opaque record, `creation-terminal` in §3.4. No companion meta/payload key exists. |
| Size | At most 1,048,576 bytes. |
| Retention | Up to 5 minutes after the original deadline. Uses the Store time the provider returned. |
| Re-response | Only the same request can be read. The response is freshly built with the current connection's correlation and reply route. |

**When the application reply can't be encoded, or the final result with the reply exceeds this size, the target ends the
creation as a failure.** It encodes the reply and checks the size before it submits the result. In either case it does the
same as for a callback exception above: it deletes `Creating`, returns the space, records a typed `Failed`, and discards the
object it made. The call ends with `InternalFailure`. This is the same whether the callback approved or declined, for
an Actor and a User Spot, and for a local and a remote creation. If `Created` were recorded without the reply, a source that
lost the answer would read a different result.

**Only the target writes the final result.** The target writes it in the same batch as the `Ready` change or the deletion of
`Creating`, on the condition that the final result of the same operation is `Missing`. The source only reads it. When this
batch is a `Conflict` or its response isn't received, the target reads the authority again and **after that** the final
result. In the other order it would miss a result that takes effect between the two reads.

**When the target's owner lease or lifecycle ends before it confirmed the result, the target sends no answer**, because it
doesn't know whether the result was recorded. This also holds when a read already in progress returns the final result after
that. The source treats this as a lost answer. The table below applies when the target finished both reads before then.

| What it read again | What the target does |
|---|---|
| There is a final result. | Answers with that result. |
| There is no final result, and the authority is `Creating` with its own `reservationId`. | Reads the capacity record again too, and submits the result it already decided again, on the condition of its own reservation's `StoreVersion` for the authority and of the version it just read for the capacity. It doesn't run the callback again. |
| There is no final result, and the authority is in any other state. | This reservation has already ended, and the batch submitted earlier can no longer take effect. It doesn't submit again and answers with `actorLocationStale` or `spotMoving`. |

This batch becomes a `Conflict` when another creation on the same target changes the capacity record first. If the target
stopped there, `Creating` and the pending capacity would stay as long as its owner lease is valid. So the resubmission has
no deadline and goes on until the target confirmed that this reservation has ended, or until its owner lease or lifecycle
ends. In the latter case the [§6.1](#61-read-and-cas) release applies. Once the retention of the final result has passed, the target
submits the rest without that record. A batch that only cancels the reservation, without a final result, is finished the
same way.

In a remote creation the source ends the call with the result it received in command 20. A success response is
`Existing | Created | Rejected` with the exact ref, and only `Created` and `Rejected` can carry an application reply.
`Failed` is a failure response. `Existing` is an answer that returns the ref of an object that already exists, and it
isn't stored. The ref of `Rejected` is the object ID and `ObjectGeneration` of the declined reservation, and it is the same
value when the target answers with the stored `Rejected` or the source reads that record itself. The public result of an
Actor creation doesn't return this ref.

**Cancellation, timeout, or response loss alone isn't judged as creation failure.** When the source loses the answer to a
request it sent, it doesn't send the request again, not to another target either, because it can't know whether the target
is still processing it. It reads the final result of the same `OperationId` once: if there is one it ends with that, and
otherwise with the original failure. When the request certainly wasn't submitted to the connection, no answer was lost, and
the source picks another candidate as in the first row of the table above. An operation that received `Rejected` isn't
submitted to another target.

This read never extends [the deadline of the call](../03-spot-actor/04-actor-model.en.md#62-create-and-getorcreate-input). It
waits, from the moment the answer was lost, for the shorter of the renew timeout of the owner lease (3 seconds by default) and the time left for the call.

| What happened meanwhile | Result of the call |
|---|---|
| The renew timeout expired first, or the Store could not be reached. | The original failure |
| The deadline arrived. | `DeadlineExceeded`. The read is not started, and a read in progress is not waited for. |
| The record that was read cannot be decoded. | `DataLost` |
| The application canceled the call. | Cancellation. The read is not started, and a read in progress is not waited for. |

**One operation never creates two objects.** A request that arrives late ends at the deadline check. If it arrives within the
deadline, the first two conditions of `Reserve` stop it: when the earlier attempt is in progress or succeeded there is an
authority, and when it was declined or the created object was already deleted there is a final result. The final result stays
until 5 minutes after the original deadline. When the same operation arrives at the same target again during creation, it
runs only once, as in §7.1.

### 7.1 First-Creating an Instance Spot on the Node That Received the Message

A regular message sent to a Spot address only targets an already-`Ready` Spot. Only when
it's marked as an Instance Spot request and the Spot doesn't exist does the target node
that received the message create the Spot through cold activation.

| Current location and option | Behavior |
|---|---|
| A `Ready` record exists | Uses the stored Spot kind, type, and Mesh. The request option doesn't change the current owner. |
| No record, `InMesh` specified | Picks a target node from that Mesh. |
| No record, `InMesh` omitted | `NotConfigured` if there's no object-role Mesh; `InvalidOperation` if there are two or more. |
| No record, type omitted | Auto-selected if there's exactly one available Instance Spot type. `NotFound` if there are 0; `InvalidOperation` if there are two or more. |

Even if multiple nodes register the same type, it's treated as one type with multiple
target candidates.

```mermaid
sequenceDiagram
    participant S as Source
    participant T as Target
    participant L as Location Store

    S->>T: send creation info and the first message
    T->>T: keep the first message in memory
    T->>L: secure a Creating record with itself as owner
    L-->>T: return the generation and StoreVersion
    T->>T: run factory and initialization
    T->>L: record Ready and the capacity in use
    T->>T: process the first message at the head of the queue
```

The identifying information linking a request and reply to the same call is called
[reply correlation](../00-foundation/02-glossary.en.md#reply-correlation).

The creation info the source sends includes type, Mesh, target descriptor, SpotId, source
Node RID and host run generation, an optional source SpotId, operation ID, reply
correlation, deadline, command 39 information, and the first message. The source doesn't
pre-create an owner or generation.

The target checks the Location Store and the in-process Instance Spot list together. If
it's already the `Ready` owner of the same generation, it uses the existing queue. Only
when no record exists does it keep the first message in memory and secure
a `Creating` record together with capacity. If multiple targets try at the same time, only
the one that succeeds runs the factory.

**The first message isn't stored.** When the factory and initialization finish, the target records `Ready` with that
message at the head of a queue that isn't open yet. It puts the messages that arrived meanwhile behind the first message
in arrival order, and then opens the queue. Even if the first message's call ends early through cancellation or its
deadline, no other message runs before `Ready`. The source doesn't resend the first message, except for a request that the target
answered as not started in the table below.

<a id="instance-first-request-refusal"></a>
**A target that couldn't start the first request answers why, and the source resends it only when it certainly wasn't
started.** The target answers with one of the first two rows below only after it removed the request from the queue and the
activation so that it can't run later either. When the activation ends before the queue opens, each request that joined it gets
the same answer. After the queue opened, each request is answered with its own result. A request held in the closed queue before
`Ready` isn't admitted yet.

| What the target confirmed | Answer | What the source does |
|---|---|---|
| This node can't create it: no room left, not `Serving`, the type isn't registered on this node, a different run generation, or the release of an invalid owner wasn't committed. | `Unavailable`, `routeNotConnected` | Excludes that host run generation and reads the authority again. If it is `Missing`, or `Ready` with an invalid owner lease, it sends to a remaining candidate. In any other state it follows [Spot address messaging §9](../03-spot-actor/06-spot-address-messaging.en.md#9-failure-and-observability). |
| There is an authority record of an Instance Spot of the same type that isn't its own reservation, or it reserved and could no longer continue that reservation, and the handler wasn't started. | `Unavailable`, `spotMoving` | Excludes no candidate and reads the authority again through the same §9 procedure. |
| The factory, initialization, or handler failed. | A channel-envelope error reply with the `ErrorKind` and message of that failure | Ends. |

- When both rows apply, the target answers with the first one. A record of an invalid owner that wasn't released is such a case.
- `routeNotConnected` is used only when the target read the authority and found no reservation of this activation. If a
  `Reserve` with an unknown result remains, the target first puts its `reservationId` into the late-reservation cleanup below
  and then answers. It doesn't continue this activation even if that reservation takes effect later.
- A host run generation that was excluded once isn't picked again until the call ends. With no candidate left, the call ends with
  the last `Unavailable` it received.
- When the `StoreVersion` of the authority read again and the selected target are the same as at the refusal, the source doesn't
  send right away. It waits for a notification that the authority changed or for the next location refresh, and reads again.
- A resend keeps the operation ID, payload, original deadline, and reply correlation. Once the deadline passes, the call ends
  with the existing timeout result.
- When the request certainly wasn't submitted to the connection, the source picks another candidate as in the first row. When it
  can't tell whether the request was submitted, the answer didn't arrive, or the call was canceled, it doesn't resend, because
  the handler may already have started.
- A one-way send isn't resent. The result of a send that was already submitted doesn't change, and the failure is recorded in
  the existing diagnostics.
- **A failure the application returned is no reason to resend.** The source resends only when the command 20 refusal of the request
  it sent carries a failure code of the first two rows. The answer in the third row isn't such a refusal even when its `ErrorKind`
  is `Unavailable`. The same holds for an answer to a failed handler of a Spot that is already `Ready`.

**The same operation arriving again during activation runs only once.** Until the queue opens or the
activation ends in failure, the target keeps in memory the source node RID, the source's execution generation, and the
operation ID of each operation it received. A message arriving meanwhile is compared with these values before it joins
or is queued, and is dropped when all three match. Its content isn't compared. A message that arrives after the queue
opened is handled as a message to an existing Spot.

**When the `Reserve` response isn't received, the authority is read again to decide (§10).** The target creates
`reservationId` before the request and uses the same value when it resubmits. Once that operation's deadline
has passed, it doesn't submit again or start the factory.

- If the re-read record's `pendingCreation.reservationId` is that value, the reservation is its own. It continues when that
  record's owner lease and target lifecycle are valid and the deadline hasn't passed. Otherwise it cleans the reservation up.
- If the record is `Missing`, it resubmits. If the resubmission is a `Conflict` or its response isn't received either, it
  reads the authority again and decides the same way, because the earlier submission may have taken effect late.
- If the record is another reservation or another owner's, it follows the losing-`Reserve` result below.
- A read failure and the deadline follow the existing error and completion rules.
  If the target cannot read the authority and therefore cannot start the first request, it replies with a channel envelope containing `Unavailable` and the error message, as in the third row above. It has not confirmed that there is no reservation, so it does not use `routeNotConnected`.

**A reservation that takes effect after the deadline, or after an answer from the table above, is deleted by the target that
submitted it.** A write already submitted can still take effect afterwards, so reading `Missing` once doesn't settle it. The target keeps the `reservationId` whose
result it doesn't know in memory and reads that authority again each time it renews its owner lease. If its own reservation is
there, it deletes it on the condition of its fence. It stops once it confirmed the deletion, or once every write it submitted
is known not to have taken effect. If that reservation's owner lease or target lifecycle ends first, the
[§6.1](#61-read-and-cas) release applies. No new timer is added. This cleanup covers only reservations whose creation processing
has ended, and a reservation whose `Ready` was confirmed and whose object was opened isn't one of them.

| When the target process ended | What follows |
|---|---|
| Before recording `Creating` | Nothing remains in the store. |
| After recording `Creating`, before `Ready` | Follows the reservation release decision of [§6.1](#61-read-and-cas). |
| After `Ready` | The restarted host is a different execution, so it doesn't take over this authority. It becomes `Missing` after the [§6.1](#61-read-and-cas) release. |

In no case is the first message run again. Its handler may not have run, may have been cut off partway, or may already
have finished. A request that didn't get a result ends through the existing completion contract.

A steady `Ready` authority with an invalid owner lease first requests the [§6.1](#61-read-and-cas) release, and
after the release commits, `Reserve`s from `Missing`. If it wasn't released, the target answers with the first row of
the table above. If an existing `Ready` authority points to another valid owner or is `Creating`, the receiving target follows the losing-`Reserve` result in
[Spot address messaging §4.2](../03-spot-actor/06-spot-address-messaging.en.md#42-when-several-nodes-receive-the-first-message-at-once). A message isn't run on an in-process
instance of a previous generation. If it's a User Spot or a different type, it's
`TypeMismatch`. No separate owner change is allowed between location confirmation and
message delivery.

### 7.2 Finding the Current Object and Changing Only the Matching Generation

The Manager's `Find(global ID)` returns only the current `Ready` object and doesn't
create a new one. ActorRef and SpotRef contain the global ID, `ObjectGeneration`,
`MeshName`, and `NodeRid`. `ObjectGeneration` is a non-zero 63-bit unsigned value,
represented as a decimal string in JSON. `MeshName` and `NodeRid` show the location at
lookup time and aren't used as a regular-message target or a new-placement condition. The
ActorRef snapshot a bound-session accessor returns is updated to the target
MeshName/NodeRid after a relocation route switch, but the binding route itself isn't
stored or selected by the Location Store.

`Destroy` and `Close` target only the generation of the ref the caller passed. If that
generation doesn't exist, `false`; if a different generation of the same ID exists, a
stale-generation error; if moving, a typed moving error. The Framework doesn't
arbitrarily find the latest ref and terminate a newly created object.

Remote User Spot termination uses command 48 `userSpotClose`. It fixes the source's and
target's host run generation, operation ID, `SpotRef`, `AuthorityOwnerGeneration`,
`StoreVersion`, and deadline. The target only changes to `Closing` if the current record,
Actor membership, and move state all match. Command 20 returns the `closed` result
exactly once. This result isn't replaced by a separate Store query or application packet.

### 7.3 Delivering a Message Arriving at a Previous Owner to the New Owner

The Framework can briefly cache a `Ready` location. The cache stores ID,
`ObjectGeneration`, `AuthorityOwnerGeneration`, `StoreVersion`, owner lease, node run
generation, and route. `RouteCacheMaxAge` defaults to 15 seconds. `Missing`, `Creating`, and Store
errors aren't cached. An entry is removed immediately on confirming a higher `StoreVersion`, or when
the confirmed Store time of [§5.1](#51-decide-the-execution-right-and-rejoin) reaches the `ExpiresAt`
of that owner lease. A runtime change to `RouteCacheMaxAge` applies only to new cache entries and does not extend an existing entry’s lifetime.

**An entry past its age stays in use only while the host can't reach the Store.** When an entry is
past `RouteCacheMaxAge`, its next use reads the Store again to confirm it. If this read ends in a
communication failure, the host does not drop the entry and sends along that route. While the Store is
stopped, the owner can't change, so the last location read is still correct. Dropping it would cut
messages between running Actors and Spots after 15 seconds. If only this host can't reach the Store and
the owner changed in the meantime, the entry is removed when the confirmed Store time reaches the
expiry, or the previous owner rejects the message through generation validation. While Store reads are
already failing, the host does not read again for every message and rechecks only once per renew
interval. If `RouteCacheMaxAge` is 0, there is no cache, so this rule doesn't apply either.
A cache miss during a Store outage is not interpreted as `Missing`.

A message arriving at the previous owner right after a move can be delivered to the new
owner. This feature is called Message Follow, and its period, `MessageFollowDuration`,
defaults to 30 seconds. A value of 0 disables caching or delivery, respectively. Using both
features, the cache retention time must be at least 5 seconds shorter than the delivery
period. The defaults satisfy `15 <= 30 - 5`. An invalid configuration is a configuration error. The Message Follow duration starts
at relocation commit. The previous owner keeps the new owner's `ActorRef` or Spot location
and the expiration time, and removes the route after expiration.

**The previous owner uses only a committed source→target Message Follow route; it does not
re-read the Store or run an application handler.** The route verifies the global object ID,
`ObjectGeneration`, source and target `AuthorityOwnerGeneration`, and owner fence. Owner
generation must increase per hop, and forwarding continues for at most 8 hops. One route's
queue has no bound on message count or stored size, but each message respects the negotiated
message bound. The original operation ID, `ObjectGeneration`, payload, and reply route are
preserved. An absent or expired route or a loop is `Unavailable`; a generation mismatch is
`InvalidOperation`. The Message Follow route rejects packets and replies from a previous `ObjectGeneration`. This generation check confirms a move of the same incarnation rather than
restricting a regular message's target. A runtime change to `MessageFollowDuration` applies to
new relocations.

**A message that the application on the previous owner node sends itself after the move follows the same rules, starting
with the first one.** Its destination is chosen by the same sending rules, and the cache rules above, as for an
application on another node.
When that destination is the previous location on this node, the node forwards the message by the Message Follow rules
above and does not end it as `Unavailable` only because it is no longer the owner. The forwarding step does not read the
Store again to look for a route.

**A Ready Instance Spot one-way (command 39, operation ID 0) is forwarded as command 55
`instanceSpotFollow`.** The Spot forwarding commands 21 and 22 require a non-zero operation ID and a
source Spot ID, so converting the message to them would change the operation ID or drop the original
sender. Command 55 keeps the operation ID at 0 and carries the original source node RID and lifecycle
generation, the source Spot ID when present, the metadata, and the payload unchanged. It has no reply
route. The previous owner applies the route, hop, and fence checks above unchanged. Command 55 is used
only for a forwarded message, so its hop is `1..8`. The receiver rejects a command 55 with hop 0 as a
protocol error.

- **A forward with operation ID 0 creates no deduplication key.** This keeps different sends from the
  same sender from merging under one key. No new operation ID is issued during forwarding.
- **The previous owner doesn't send the location-cache invalidation notice (command 50) after forwarding
  command 55.** Command 50 identifies a notice by the non-zero original operation ID. The sender's cache
  expires within `RouteCacheMaxAge`, and sends in the meantime are forwarded on the same route.
- **When the route is absent, expired, or forms a loop, or forwarding would exceed eight hops, the
  previous owner discards the message and records one diagnostic.** A one-way completes at outbound
  admission, so no result can be returned to the sender. A generation mismatch has the same result.
- The target processes command 55 on the same Instance Spot path as a Ready one-way command 39 and treats
  the original source node RID and lifecycle generation as the sender (not the forwarding previous owner).

### 7.4 Querying the Current Location from Operational Tools

Operational tools can query the current location by ActorId or SpotId. A list per object
kind and stable type can also be read by page. This result is for checking operational
status and isn't used as an application message's target list or placement condition.

- Lookup by ID distinguishes Actor and Spot. A missing record returns empty and does not
  build a `Missing` entry.
- A paged list requires object kind as a filter, and accepts stable type and MeshName as
  optional filters.
- One page returns `1..1000` entries. When the caller doesn't set the size, it's 100.
- One encoded page is at most 4 MiB. If adding the next entry would cross the limit, that
  entry begins the next continuation page. Existing field-length limits keep one entry
  within this bound.
- Each entry has the global ID, `ObjectGeneration`, `MeshName`, Node RID, state, and
  stable type.
- The continuation token is opaque and is neither interpreted nor modified by the
  application. One page cycle does not return a duplicate ID; a change completed during a
  cycle may first appear in the next cycle.
- A function returning the whole set at once with no limit isn't provided.
- `Missing`, `Creating`, and Store errors aren't cached as "the object doesn't exist."

Query results use the following states.

| Stored state | Lookup by ID | Paged list |
|---|---|---|
| No record | Empty | No entry |
| `Creating` | A `Creating` entry | Includes a `Creating` entry |
| `Ready` | A `Ready` entry | Includes a `Ready` entry |
| Current owner unavailable after commit | An `Unavailable` entry | Includes an `Unavailable` entry |
| Store query failure | An `Unavailable` Framework error | Ends the whole page as an error and returns no partial successful entries |

Topology enumeration only targets MeshNode descriptors. Since ClientServer channels and
classic fanout channels aren't MeshNodes, they don't appear in this list; their status is
checked via
[Runtime Status Query And Operational Diagnostics "5. Topology State — RouteMesh, ClientServer, Automatic Fanout"](../06-observability/01-runtime-monitoring.en.md#5-topology-state--routemesh-clientserver-automatic-fanout)
(§4). Object location lookup is separate from this enumeration and answers only by
ActorId/SpotId.

A per-MeshName service summary counts the descriptors of the same enumeration. A descriptor that passes the
owner lease validation of [§4.1](#41-validating-a-target-descriptors-owner-lease) counts as ready, one that
doesn't counts as stopped, and the total is their sum. This enumeration doesn't use the error count, so it is 0. If an owner lease read fails or returns a lease
that §4.1 judges corrupted, no summary is returned and the whole query ends with an error: `Unavailable`
for a failed read and `InternalFailure` for a corrupted lease.

## 8. What This Store Does When Moving an Actor or Spot to Another Node

The single source of truth for the source/target handoff and queue order that Actors and Spots
share is [Complete Actor And Spot Relocation Flow](04-relocation-flow.en.md). This
section specifies only the records, generations, and target-only CAS conditions the
Location Store owns among them. It covers moving an Entry Spot Actor, a `PerActor` User
Spot's Actor, or a `SpotWide` User Spot aggregate from a source node to a target node.

The state where the runtime is proceeding with shutdown and not accepting new work is
called [`Shutdown`](../00-foundation/02-glossary.en.md#shutdown). Host-wide target selection and the
completion conditions for `Relocate` and `Shutdown` are defined by
[Complete Host Relocation Flow](05-host-relocation-flow.en.md).

**Only the prepared target performs the Location Store CAS that changes ownership from
source to target.** Neither the source nor the Session owner writes the Location Store
based on target selection or a timeout. The target starts CAS only after the completeness
verification in [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).
If CAS fails, it doesn't open application dispatch.

The following diagram shows the flow in which, while §5's owner-lease renewal maintains
§3.1's host-run combination, the target reads the current record and changes owner via
CAS — it draws only the part the Location Store owns; payload chunk transfer and backlog
merge are defined by [04](04-relocation-flow.en.md).

```mermaid
sequenceDiagram
    participant S as Source runtime
    participant L as Location Store
    participant T as Target runtime

    loop every renew interval
        S->>L: renew owner lease
        L-->>S: StoreNow · ExpiresAt
        S->>S: renew execution right (§5)
    end
    T->>L: read the current record by object ID · expected AuthorityOwnerGeneration
    L-->>T: current owner · membership · StoreVersion
    Note over T: Restore · temporary queue registration complete (owned by 04)
    T->>L: CAS owner · membership · capacity to target if the first-read StoreVersion is unchanged
    L-->>T: CAS result
    alt success
        T->>T: finish lifecycle before opening dispatch
        loop every renew interval
            T->>L: renew its own owner lease
            L-->>T: StoreNow · ExpiresAt
            T->>T: renew execution right (§5)
        end
    else condition mismatch
        L-->>T: Conflict · no change
        T->>T: remove the prepared target (§10)
    end
```

### 8.1 Values Distinguishing the Same Move and Target Request

| Value | Purpose |
|---|---|
| `RelocationId` | A non-zero 128-bit random number identifying one move. Used only by the runtime. |
| `TargetAttemptGeneration` | A non-zero value distinguishing a duplicate or previous Restore request sent to the same target. Not used to select a different target. Always compared only for equality, never ordered numerically ([51 §9](../02-channel-transport/06-wire-protocol.en.md#9-maintenance-capture-and-relocation-envelope)). Must not be derived from the target node's lifecycle generation — that value cannot distinguish a second attempt sent to the same target node from the first. |
| [Reservation ID](../00-foundation/02-glossary.en.md#reservation-id) | A non-zero 128-bit value identifying the request that secured target capacity for a whole `SpotWide` User Spot move. Separate from the creation ID. A one-object move doesn't secure capacity in advance and doesn't use this value. |

The Location Store's per-object location record is at most 1 MiB. Large lists are split
into multiple records, and the results of requests that finish after relocation are per-request rows (§9.3).

| Storage location | Content stored |
|---|---|
| Per-object location record | Source and target, current stage, application version |
| Location Store's relocation target list | Sorted object ID, generation, membership, and the change to apply during the move |
| `SpotWide` User Spot whole-move record | Owner, whole-change generation, total entry count, list start position, and content checksum |
| `PerActor` User Spot move record | Spot authority source/target, relocation operation ID, total Actor count, and source/target Actor counts |
| Per-request result row | The reply bytes and delivery state of a request that finishes after relocation (§9.3) |

The application state, queue, and timers to restore exist only in source memory and
aren't stored in the Location Store. Which Actor belongs to which User Spot is judged by the
Location Store's total entry count and list content checksum.

A whole `SpotWide` User Spot move secures target space first. That step fixes together the object ID,
`StoreVersion`, kind and stable type, source's and target's host run generation, owner information,
and needed capacity. A one-object move skips this step; the §6.1 `NewOwner` CAS checks and deducts
the target's remaining capacity.

| Check result | Handling |
|---|---|
| Current owner and space in use match the request | Continue target checking. |
| Source descriptor is missing or its owner lease has expired | Doesn't automatically take over the relocation. Leaves remaining staging records and payload for cleanup. |
| Target host run generation, owner lease, offered type, and remaining space are all valid | Secures target space in the same Store request. |
| Same Reservation ID, same content | Returns the previously issued value. |
| Same ID with different content, or the target's owner lease has expired | `Conflict` and nothing changes. |

Securing space alone doesn't change the owner or allow new work on the source. Space
isn't returned merely because time passed. Only after the running source and target
confirm that record in the Location Store can they continue or cancel.

Moving a whole `SpotWide` User Spot allows only two kinds of Store change.

| Change purpose | Allowed content |
|---|---|
| Move to a new owner | Changes one or more object owners, securing the sum of all needed target space. |
| Source fence or post-commit progress cleanup | Compares and changes the Spot aggregate authority record's `StoreVersion`. Keeps every object's owner, generation, membership, and space in use; erases only this move's progress info. |

A space or membership change that doesn't fit either purpose is `Conflict` and changes
nothing. On successful preparation, it records `(AggregateId, AggregateGeneration)` and
`Prepared` state. The same request is `AlreadyPrepared`; a different request is
`Conflict`.

`SpotWide`'s final change re-checks the relocation target list's start position, total
entry count, and content checksum. When changing owner, it converts the secured target
space to in-use. This single CAS must succeed for the User Spot and every Actor to follow
the new owner. On cancellation, only the space secured for the whole User Spot is
returned.

A `PerActor` User Spot changes Spot authority and Actor owner separately. It prepares a
runtime-private Spot shell on the target, then finishes the Spot queue's
current turn and any in-progress Create/Join. Then, keeping the same public SpotId and
ObjectGeneration, it CASes only the Spot authority to the target. This CAS checks and
deducts the target's remaining capacity. After this CAS, new
`ToSpot`, Create, and Join are handled by the target.

Member Actors each keep their current owner. The Framework prepares Actors left on the
source as independent relocation units and runs a per-Actor owner CAS. The Location
Store updates the relocation operation ID and source/target Actor counts together to
confirm the sum matches the total membership count. `PerActor` User Spot relocation is
only recorded as `Completed` once the last Actor and source relay finish.

### 8.2 Which Node Is Owner at Each Stage

Neither the source nor the Session owner writes the Location Store based on target
selection or a timeout.

| Stage | Recognized owner and target condition |
|---|---|
| `Preparing`, `Captured` | Source is owner. The first `Captured` has no target information. After capture finishes, target information that passed normal host admission can be linked to the same move. |
| `Prepared` | Source is owner. Target attempt number, target owner lease, and target node must all be present. A one-object move records no capacity; the owner-change CAS checks and deducts it. For a whole `SpotWide` User Spot move, the `capacity` of the §8.3 prepare record is the secured space. |
| `Committed` through `Completed` | The exactly recorded target is owner. Keeps the same target attempt number. |

A record that participates in an aggregate is read as the `Committed` row when the aggregate record ([§8.3](#83-storage-format-of-aggregate-records-and-the-participant-inventory)) is `committed`, even if its `aggregate.relocation.phase` is still `prepared`. When an authority read ([§6.1](#61-read-and-cas)) returns this record as `Found(currentRecord)`, its `aggregate.relocation` carries phase `committed` and keeps every other recorded value, including `target`. The field is not omitted.

If the aggregate record is `aborted`, that aggregate's `aggregate.relocation` (the one whose `relocationId` equals the marker's `aggregateId`) is read as absent, together with the marker. The change that removes this marker removes this relocation in the same write.

An Actor move that doesn't change User Spot membership changes owner with a single
`NewOwner` CAS. Re-preparing on the same target process only replaces the target attempt
number and prep info — it doesn't swap in a different target. A previous attempt can't
change the owner.

- **The first target attempt number of a relocation is `1`, and each replacement adds 1.** Comparison is
  by equality only.
- **The representative authority alone owns the target attempt number.** After `Prepared`, a new
  attempt on the same target changes the representative authority's `target.attemptGeneration` with one
  CAS conditioned on its `StoreVersion`. The aggregate record isn't changed because the prepare request
  content is the same (`AlreadyPrepared`), and the participant records and inventory aren't changed either.
  The commit CAS is conditioned on the representative's current attempt number, so a previous attempt
  can't commit.
- A target's Restore accepts a representative that is `Captured`, or `Prepared` with itself recorded as
  the target. `Prepared` with a different recorded target is `Conflict`.

| Move kind | Values changed together in the Location Store |
|---|---|
| One Actor's host relocation | Actor owner and `AuthorityOwnerGeneration`. If it's an Entry Spot member, source and target Entry membership also change. |
| Cross-node `JoinSpot`/`JoinEntrySpot` | Actor owner, source/target membership, capacity, and whole-change generation |
| `SpotWide` User Spot host relocation | Owner, membership, and capacity of the Spot and all member Actors |
| `PerActor` User Spot authority transition | Spot owner and generation, target Spot capacity, relocation operation ID |
| `PerActor` member Actor move | Actor owner and generation, source/target Actor counts, Actor capacity |

Relocation keeps `ObjectGeneration` and only increments `AuthorityOwnerGeneration`.
Before a `SpotWide` owner change completes, some objects aren't looked up as belonging to
the target owner. In `PerActor` relocation, since per-Actor current owner is looked up
after the Spot authority transition, a state where some Actors are on the source and some
on the target is allowed. This state is only valid within that relocation operation.

There's no fixed cap on the number of relocation targets for a `SpotWide` User Spot. As
described in §1.2, one list page applies a limit of at most 1,024 entries and 1 MiB, and
with many pages an upper-level list is built. If even one Actor fails to satisfy the
relocation policy, adapter, or target support condition, the whole User Spot move is
rejected before storing state.

Target factory and `Restore` finish before recording `Prepared`. The order of queue
merge, regular-route switch, callback, and dispatch opening is defined by
[04 "4. Normal Processing Order"](04-relocation-flow.en.md).

### 8.3 Storage Format of Aggregate Records and the Participant Inventory

This section defines the keys and body formats of the aggregate record, the participant list
(inventory), and the participant change bytes that an aggregate change (such as the whole
`SpotWide` User Spot move of §8.1) leaves in the Location Store. All four runtimes write the
same bytes under the same keys and read records the others wrote. The Location Store provider
treats these records as opaque bytes and doesn't interpret them
([02 §4](02-location-store.en.md#4-conditional-atomic-batch)).

**Keys.** `{prefix}` is the same provider storage namespace prefix as for the authority record.
`aggregateId` is a lowercase canonical UUID (8-4-4-4-12), and `aggregateGeneration`, `index`,
and `level` are decimal integers without leading zeros.

| Record | Key |
|---|---|
| Aggregate record | `{prefix}aggregate:{aggregateId}:{aggregateGeneration}` |
| Inventory root | `{prefix}aggregate-inventory:{aggregateId}:{aggregateGeneration}:root` |
| Inventory page | `{prefix}aggregate-inventory:{aggregateId}:{aggregateGeneration}:page:{level}:{index}` |
| A participant's new authority payload | `{prefix}aggregate-inventory:{aggregateId}:{aggregateGeneration}:participant:{index}:authorityPayload` |
| A participant's membership change | `{prefix}aggregate-inventory:{aggregateId}:{aggregateGeneration}:participant:{index}:membershipMutation` |

**Relocation key values.** When a relocation (`aggregate.relocation` of §9.1) writes the records of
this section, `aggregateId` is its `relocationId` and `aggregateGeneration` is `1`. A move of a single Actor with no aggregate record doesn't write the inventory (the `sourceInventorySha256` paragraph above). For any other relocation, the source writes
this inventory once at seal, before it chooses a target, and keeps using the same inventory when the
target attempt (`target.attemptGeneration`) changes.

**Participant change bytes.** A participant's new authority payload record and membership change
record store bytes as they are, not JSON. The new authority payload record is the
bytes that become the participant authority's `payload` at commit, with only the owner location values
(§3.4 authority record `payload`) left at the source authority's values, and
the membership change record is the body bytes of
`aggregate-participant-mutation-bytes` ([09. JSON Storage Formats §3](09-json-storage-formats.en.md#3-values-whose-format-did-not-change)). The length prefix isn't
stored in the record. The size limits and SHA-256 apply to the body bytes. The common body rules below
don't apply to these two records.

**Participant change bytes don't contain values that depend on the target.** These records are written at
seal before a target is chosen and are reused when the target attempt changes. Values that the target choice
decides, such as the target node, route, and target-side membership, are owned by the aggregate record's
target fields (`targetDescriptor`, `targetDescriptorLifecycleGeneration`, `targetOwner`) and the Restore
request (command 40), and commit builds the target-side change from those values.
The participant authority `payload` that commit writes is the new authority payload record's bytes with only
the owner location values replaced by `targetOwner` (owner ID, owner lease generation), `targetDescriptor`
(mesh name, node RID), and `targetDescriptorLifecycleGeneration` (node generation). `authorityPayloadSha256`
is the SHA-256 of the record's stored bytes before that replacement. For a single Actor's move, which stores no
inventory, commit writes the read source authority `payload` with the owner location values and the current
Spot values (Spot ID, kind, generation) replaced by the target attempt's values, and keeps every other value
from the source. The current Spot is the User Spot the target approved for a Cross-node Actor Join, and the
target node's Entry Spot for an Entry Spot Actor host relocation
([Relocation flow §8](04-relocation-flow.en.md#8-differences-by-actor-and-spot-kind)).

**A participant whose `ownerTransition` is `preserve` does not change its owner position values.** This aggregate does not change that participant's owner, so commit compares the owner position values of the new authority payload record bytes (owner ID, owner lease generation, mesh name, node RID, node generation) with the target values of the aggregate record (`targetOwner`, `targetDescriptor`, `targetDescriptorLifecycleGeneration`). If they are all equal, commit writes those bytes unchanged as the payload. If any differs, it does not commit the aggregate and treats it as `DataLost`. A `newOwner` participant replaces its owner position values with the target values as above. All four languages make the same comparison.

**Membership change bytes are opaque; other runtimes don't interpret the content and compare only the
SHA-256.** A participant with no membership change has the UTF-8 body `[]` (2 bytes). An empty body is
never written. In a `SpotWide` host move that keeps the logical Spot ID and generation, the membership of an
Actor already in that Spot doesn't change, so its body is `[]`; the existing membership isn't serialized again.

**Common body rules.** The bodies of the aggregate record and the inventory root and pages are UTF-8
JSON objects, stored exactly as the bytes produced by
[RFC 8785](https://www.rfc-editor.org/rfc/rfc8785) (JSON Canonicalization Scheme, JCS). 64-bit
integers (generations) are decimal strings, counts and positions (32-bit range) are JSON numbers,
and SHA-256 values are 64 lowercase hex characters. A record that has a field not in the tables
below, or lacks a field in them, is treated as corrupt. There's no format version field — runtimes
using this format are upgraded in all four languages at once, after in-progress aggregates finish.

**Aggregate record.** It holds the preparation request and the progress state of one aggregate
change. Whether two requests are the same is decided by whether all fields except `state` are
equal (`AlreadyPrepared` and `Conflict` of §8.1).

| Field | Format | Meaning |
|---|---|---|
| `aggregateId`, `aggregateGeneration` | UUID string, decimal string | Must equal the values in the key. |
| `state` | `preparing \| prepared \| committed \| aborted` | Progress state. It changes only from `preparing` to `prepared` or `aborted`, and from `prepared` to `committed` or `aborted`. It's a different value from the relocation phase (`aggregate.relocation.phase`). |
| `participantCount` | number | Total number of inventory entries. |
| `inventoryDigestSha256` | 64 hex | Equals the inventory root's `digestSha256`. |
| `targetDescriptor` | `{meshName, routingIdHex}` | Target MeshNode fixed by the preparation request. Same shape as the authority's `allocation.descriptor` (§3.3). |
| `targetDescriptorLifecycleGeneration` | decimal string | Target execution generation fixed by the preparation request. |
| `targetOwner` | `{ownerId, ownerLeaseGeneration}` | Target owner fixed by the preparation request. `ownerLeaseGeneration` is a decimal string. |
| `capacity` | `{actors, spots, spotType}` | Total capacity reserved. Same shape as the authority's `allocation.capacity` (§3.3). |

**Inventory root and pages.** The inventory sorts participants by the UTF-8 bytes of their
canonical authority key in ascending order and numbers them (`index`) from 0. A saved-work
participant ID is `index + 1` (the participant ID rule in [09. JSON Storage Formats §3](09-json-storage-formats.en.md#3-values-whose-format-did-not-change)). A level-0 page (leaf)
holds entries, and a page at level 1 or above holds references to pages one level below. One page
holds at most 1,024 entries or references and at most 1 MiB encoded
([02 §4](02-location-store.en.md#4-conditional-atomic-batch)).

Pages are split from the stored bytes alone, so the same inventory gives the same pages and check
values whichever language wrote it. The size of one entry varies with its authority key (at most 776
bytes) and `expectedStoreVersion` (at most 4,096 bytes), so a count alone can't keep the 1 MiB bound.

1. A level-0 page is filled with entries in `index` order. If adding the next entry would make the
   page's stored bytes exceed 1 MiB or make it hold 1,025 entries, the next page starts from that
   entry. Page `index` starts at 0 and increases by 1.
2. When a level has two or more pages, the level above is built. Pages of level `L + 1` are filled
   with the references to level-`L` pages in page `index` order, the same way (1 MiB and 1,024).
3. The level with exactly one page is the top level. The root's `topLevel` is that level, and
   `topPages` is the reference to that one page.
4. With zero entries no page is created. The root has `totalCount` 0, `topLevel` 0, and an empty
   `topPages`.

The stored bytes of one entry are far below 1 MiB, so every page holds at least one entry or
reference.

| Record and field | Format | Meaning |
|---|---|---|
| root `totalCount` | number | Total number of entries. Equals the aggregate record's `participantCount`. |
| root `topLevel` | number | Level of the topmost pages. |
| root `topPages` | array of references | References to the pages at the top level. |
| root `digestSha256` | 64 hex | Check value of the whole inventory (digest rules below). |
| page `level`, `index` | number | Must equal the values in the key. |
| page `startIndex`, `entryCount` | number | First `index` and number of the entries under this page. |
| page `entries` | array of entries | Holds entries only at level 0; an empty array at level 1 or above. |
| page `children` | array of references | Holds references only at level 1 or above; an empty array at level 0. |
| reference `level`, `index`, `startIndex`, `entryCount` | number | Equal to the same fields of the referenced page. |
| reference `sha256` | 64 hex | SHA-256 of the entire stored bytes (JCS bytes) of the referenced page. |
| entry `index` | number | Position in the inventory. |
| entry `authorityKey` | string | The participant's canonical authority key. |
| entry `expectedStoreVersion` | string | The participant authority's `StoreVersion` read at preparation. It's opaque and only compared for equality. |
| entry `ownerTransition` | `preserve \| newOwner` | Equals the participant authority's `aggregate.ownerTransition`. |
| entry `authorityPayloadSha256`, `membershipMutationSha256` | 64 hex | SHA-256 of the stored bytes of the participant change records with the same `index` (key table above). Equal to the values of the same names in the participant authority's `aggregate`. |

**Digest rules.** Every check value is the SHA-256 of stored bytes. Because the stored bytes are
JCS bytes, the same content gives the same check value whichever language wrote it.

- A page reference's `sha256` takes as input the entire stored bytes of one page record (with all
  of that page's fields). A single entry or the `entries` array alone isn't hashed separately.
- The root's `digestSha256` takes as input the JCS bytes of the root object without its
  `digestSha256` field (`totalCount`, `topLevel`, `topPages`). Because references carry the check
  values of the pages below, this value fixes the whole inventory.
- The aggregate record's `inventoryDigestSha256` is the same value as the root's `digestSha256`.
  It isn't computed separately or recorded twice.
- The authority's `aggregate.relocation.sourceInventorySha256` is also the same value as the
  `digestSha256` of the participant inventory root fixed at the seal. Because an entry's
  `expectedStoreVersion` is the value read at preparation, this value doesn't change after
  `preparing`. A move of a single Actor with no aggregate record uses the root `digestSha256` of an
  inventory whose only entry is that Actor. That move doesn't store inventory root, page, or participant
  records, because a one-entry inventory can be rebuilt from the authority record alone (the exception noted in "Relocation key values" below). The target builds the one-entry inventory from
  the authority record it read, computes its root `digestSha256`, and compares it with
  `sourceInventorySha256`; it doesn't read an inventory record from the Store.

**The batch that first writes these records carries a condition on the writing host's own owner lease.** The
source writes the inventory root, pages, and participant change records, and the target writes the aggregate
record. This keeps records without an owner from staying in an emptied Store. If this batch ends in `Conflict`,
the host re-reads its own owner lease. If the lease is not valid, the host does not write again and ends that
relocation.

The inventory root, pages, and participant change records aren't modified once written. Records
of the same `(aggregateId, aggregateGeneration)` aren't rewritten with different content; different
content uses a new `aggregateGeneration`. Cleaning up these records after commit or abort is done
by the progress-information removal change of §8.1.

**The inventory and the aggregate record are deleted only after every authority record's marker for this aggregate
has been removed.** If the record a marker points to disappears first, a live record can no longer be read.
**Cleanup deletes the pages and participant change records first, the inventory root next, and the aggregate
record last.** It can be split across batches because of the batch key limit. A reader that finds the
aggregate record `committed` or `aborted` without an inventory root treats cleanup as finished, and one that
finds the aggregate record `preparing` or `prepared` without its root or a page treats the records as
corrupt.

**The target is responsible for the participant records of a committed aggregate until their cleanup is confirmed.** After
confirming the owner-change commit, the target first removes the marker of each participant and then `aggregate.relocation`
(the progress-information removal of §8.1). The order relative to opening dispatch is defined below for each kind of relocation. If a Store error, a lost response, or a condition
mismatch keeps it from finishing, it re-reads that authority record on an existing cycle (the owner lease renew interval or
relocation polling) and removes only what remains. There is no retry limit, separate deadline, or new timer. The runtime
remembers only the records whose cleanup remains.

- It removes only when the re-read record's `ObjectGeneration`, `AuthorityOwnerGeneration`, and owner equal the commit result of
  this relocation. In addition, it removes a marker only when its `aggregateId` and `aggregateGeneration` belong to this relocation,
  and `aggregate.relocation` only when its `RelocationId` does. The change is conditioned on the `StoreVersion` read at that time
  and keeps a `payload` that changed after the commit.
- Cleanup of a record is finished when the record is `Missing`, its generations or owner differ, or it holds neither the marker nor
  the `aggregate.relocation` of this relocation. A failure on one participant doesn't block cleanup of the others.
- It starts no new retry once this target's owner lease ends or the host enters `Draining`. Store requests already sent follow the
  deadline of [Host relocation §14](05-host-relocation-flow.en.md#14-the-race-between-shutdown-and-relocate). After the target process
  ends, the object follows [Failure policy §5](06-failure-failover-policy.en.md#5-host-relocation-failure).
- Late cleanup doesn't change the result of a confirmed commit. Dispatch waits only for the first cleanup attempt and never for
  retries. The wait for the first attempt, over all participants together, is bounded by the owner lease renew timeout (3 seconds
  by default). If some participants failed or no result arrived by then, the target proceeds and retries what remains on the cycle
  above. Owner lease renewal doesn't wait for this cleanup.
  - In the default order, the first attempt removes the markers. The target then opens dispatch and removes `aggregate.relocation`.
  - A Deferred Join with no accepted request normalizes before the Join completion callback
    ([Actor membership §4.2](../03-spot-actor/05-spot-actor-membership.en.md#42-the-order-for-joining-an-actor-to-a-spot-on-a-different-node)),
    so its first attempt removes both the marker and `aggregate.relocation`. The callback then finishes and dispatch opens. The
    order is the same when the first attempt fails.
- The target flow becomes terminal after the cleanup of every participant finishes, and raises its completion signal then. The next
  Actor Join or User Spot authority transfer started before that waits for this signal within its own deadline, as defined in
  [Common relocation §9](04-relocation-flow.en.md#9-timeout-failure-and-cancellation). Host `Relocate` follows the
  `Blocked/OperationInProgress` rule of the same section.
- If retries stop while cleanup remains, the target flow becomes terminal and raises its completion signal at that point. The
  awakened call ends with `ShuttingDown` if the host is shutting down, and otherwise with `Unavailable`, because the end of the
  cleanup was not confirmed.

**Whoever removes the progress info also deletes an inventory left without an aggregate record.** After the §8.1
progress-info removal change succeeds, if the relocation has no aggregate record (it was cancelled after the inventory
was written at seal and before the aggregate record was written), the remover deletes the page and participant change
records of the same `(aggregateId, aggregateGeneration)` first and then the inventory root. If that runtime is still
writing these records, it deletes them after the writes finish. Records left because the process ended first or a delete
failed are kept as they are. No runtime uses the inventory of a relocation that has no progress info, and there is no
scan, timer, or expiry that finds and deletes the leftover records.

## 9. Restore, Completion Records, and Their Relationship to the Store

Queue stopping, the number of concurrent moves, payload composition, and timer/Session
handling are defined by
[05 "7. Relocation Units And Batch Order"](05-host-relocation-flow.en.md#7-relocation-units-and-batch-order). Payload
chunking, the transfer budget, and transfer failure rules are defined by
[Complete Actor And Spot Relocation Flow](04-relocation-flow.en.md). This section only
defines which data the Location Store recognizes as the basis for restore.

### 9.1 When Restore Data Becomes the Official Data

The Restore conversation establishes that "these bytes are this move's official
snapshot." The Restore request declares the payload's total length, chunk count, and
CRC-32C checksum, and this request, each chunk, and the target's Location Store CAS are
bound by the same `RelocationId`, target attempt, and source fence. The target discards,
without linking to assembly, any Restore or chunk whose values aren't exactly the same,
so a late-arriving previous attempt's payload never mixes into the current move. The
Location Store doesn't point at the payload's location or checksum.

| Stage | Value recorded in the Location Store | Condition for next stage |
|---|---|---|
| `Preparing` | Source owner information and the relocation target list's content checksum | Must match the current source exactly. |
| `Captured` | Capture completion and the list content checksum. No payload location is recorded. | The source must be keeping the whole payload in memory. |
| `Prepared` | Target attempt number and target owner information | Target's payload assembly and checksum verification, Restore, and relocation temporary queue registration must finish. |
| Owner change | Target owner and membership | Restore must finish and the CAS for one object or the whole User Spot must succeed. For one object, the same authority CAS checks target capacity and moves usage from source to target. For a whole `SpotWide` User Spot, the same CAS turns the space secured in §8.1 into space in use. |
| `Completed` | Target dispatch and required lifecycle are open, and required Session route updates were sent | There is no separate target completion reply, and it doesn't wait for all relay through the previous address to end. Message Follow handles late relay (§7.3). It doesn't wait for the [§9.3](#93-handling-a-request-that-finished-after-the-source-changed) result row states. |

The target puts into assembly only chunks whose binding values match the Restore
request. If the assembled payload's checksum differs from the declared value, or the
relocation target list's content checksum differs, it doesn't start Restore or the owner
change — it responds with an explicit failure and never restores from a partially
assembled payload. Even for the same `RelocationId`, a different target attempt doesn't
use a previous attempt's temporary queue or assembly state. A retransmitted Restore with
the same binding values reuses the existing assembly state only when the declared length
and checksum equal the first values. If a different length or checksum arrives for the
same binding values, the existing assembly state is neither reused nor overwritten — it
ends as an explicit conflict failure.

**The authority commit (the CAS in the "Owner change" row above) only validates the
authority row's own identity — the reservation id for a whole `SpotWide` User Spot move, and the generations
(`AuthorityOwnerGeneration`, target attempt) that identify which move this CAS belongs
to — and the `NewOwner` condition in §6.1 (`StoreVersion`, target owner lease, remaining
capacity).** It doesn't validate target-node liveness or the descriptor
lifecycle generation; that
validation belongs to the admission/join path (§7) that ran before Restore, not to the
Store commit itself. A Store commit that succeeds under matching identity fences is
authoritative regardless of whether the target node it points to is still live at that
instant.

| Failure point | Handling |
|---|---|
| Source terminates during `Preparing` or capture | Confirms the current source owner, then cancels the move. |
| Target explicitly fails after `Captured` and before the relay-ready reply is accepted | Cancels the move and keeps the source owner. The source restores its queue from the payload kept in memory. Doesn't automatically pick a different target. |
| Assembled payload's checksum mismatch | The target doesn't start restore and responds with an explicit failure. No retry; the source restores as above. |
| Required information disappears right before `Captured` or `Prepared` | Cancels the move without changing owner. |

A request failure before `Captured` is treated as a normal connection failure, timeout,
or cancellation. It doesn't guarantee that already-accepted work automatically runs on a
different node. After `Captured`, the payload in source memory is used as the basis for
the currently running source and target processes to continue a normal handoff. It isn't
used for automatic recovery after a process restart.

The target reads the current location directly by object ID and the expected
`AuthorityOwnerGeneration`. This gets it the kind, stable type, membership, capacity, and
`StoreVersion`. If the record doesn't exist or the generation differs, factory and
restore preparation aren't started. The whole location-information object isn't copied
into a network command.

### 9.2 When the Target Starts Accepting New Messages

While running factory and `Restore`, the target holds new messages in the relocation
temporary queue and doesn't deliver them to the application handler. If Restore is
retried within the same target process, the failed instance is discarded and a new one
is created. An application callback must not break state even if it receives the same
input again. The Framework doesn't guarantee that a change a callback made to an external
system occurs exactly once. If the target process terminates, a different runtime doesn't
automatically resume Restore with the same payload.

**The target only becomes `Ready` once all of the following conditions are met.**

- The owner and membership change is complete.
- Incomplete-work and timer restore are complete.
- Saved work, pre-boundary relay, and remaining temporary work have entered the real
  execution queue in order.
- The temporary queue registration has been removed and switched atomically to the
  regular route.
- Required lifecycle callbacks have finished and application dispatch is open.

Removing the original source ingress hold, changing the location record to `Completed`,
and applying the Session Actor command 44 route update don't block target application
message processing. The running source and target runtime each continue this follow-up
work independently.

Once the owner change commits, the resolver returns the target as the object's route. A target that
hasn't yet met all the `Ready` conditions above doesn't reject a message arriving on that route
(with `NotFound` or otherwise). Before the regular-route switch it accepts the message into the temporary
queue from this section's first paragraph, and after the switch into the real execution queue, behind the
work already there. It runs them in order when it opens application dispatch. When dispatch opens normally,
a caller's first request sent between the commit and the dispatch opening is therefore handled without
failing. If lifecycle or the Join completion keeps failing and dispatch can't open, the rules of
[Spot and Actor membership §4](../03-spot-actor/05-spot-actor-membership.en.md#4-actor-join-and-commit-order) apply. Reply delivery through the
previous owner after target dispatch switchover (the §9.3 rows) doesn't block `Ready` or `Completed`. (#5576)

A `PerActor` User Spot's target shell becomes Ready for `ToSpot`, Create, and Join once
the Spot authority CAS, source Spot queue relay, and target Spot admission preparation
finish. It doesn't wait for every member Actor's move. Actor direct resolve uses each
Actor's current owner and Ready state, and doesn't guess an Actor still on the source as
being on the target.

### 9.3 Handling a Request That Finished After the Source Changed

| Value | Purpose |
|---|---|
| `OperationId` | Distinguishes an already-accepted request to avoid processing it twice. |
| Source request information | Records the source `OwnerId`, `LeaseGeneration`, Node RID, and node run generation together. |
| `ReplyRouteId` | Distinguishes the route to send the original request's reply on. Absent for Send and event. |
| Key for the stored completion result | Uses `RelocationId`, source request information, and `OperationId` together. |

`OperationId` and `ReplyRouteId` are non-zero and not reused within the same source host
run. Exhausting all values is an error from which the runtime cannot proceed.

**The `OwnerId` and `LeaseGeneration` of the source request information come from the
MeshNode descriptor of the admitted peer that sent the request. An Actor request with a bound
session tail uses the Session owner identity its binding already refers to. The rule for choosing that
descriptor and the result when none is found are the same as for the Session owner identity
of a bind ([Session·Actor binding §4](../04-session/02-session-actor-binding.en.md#4-what-binding-connects-and-what-it-stores)).**
The owner that first accepts the request reads these values once at acceptance and records
them. A request handed over by relay or relocation keeps the recorded values and does not read
the Store again. Peer admission does not wait to read this descriptor from the Store.

**Each request's completion result is stored as one Location Store row.** The aggregate fields on the authority
(completion count, delivery-pending count, payload reference and checksum) aren't used.

**Row key and value.** The row's logical key is `$zlink/relocation-reply/<relocationId>/<ownerId>.<leaseGeneration>.<nodeRid>.<nodeGeneration>/<operationId>`.
Everything up to `<relocationId>/` is one relocation's prefix, and the prefix snapshot scan uses it including the trailing `/`.
Integers are decimal with no sign and no leading zeros, `nodeRid` is the RoutingId raw bytes in lowercase hex, and `operationId`
is the 32-character lowercase hex used by the §3.4 creation terminal key. The value is an [RFC 8785](https://www.rfc-editor.org/rfc/rfc8785)
canonical JSON object and follows the Location Store value limit (1 MiB, [Location Store](02-location-store.en.md)). Integers in the value (`formatVersion`, `replyRouteId`, `leaseGeneration`, `nodeGeneration`) are JSON strings in the same decimal form as the key; an integer value not in this form is `DataLost`.

| Field | Meaning |
|---|---|
| `formatVersion` | The current value is the string `"1"`. Any other value isn't read and is treated as `DataLost`. |
| `relocationId`, `objectKey`, `source`, `operationId`, `replyRouteId` | The key's values and the values in the table above. A mismatch with the key is `DataLost`. |
| `writer` | The target owner lease (`ownerId`, `leaseGeneration`) that may change this row. |
| `state` | One of `accepted`, `pending`, `terminalReceived`, `alreadyTerminal`, `sourceLeaseExpired`. |
| `reply` | The final reply bytes from `pending` on (the existing reply serialization, [RFC 4648 §4](https://www.rfc-editor.org/rfc/rfc4648#section-4) base64). Absent in `accepted`. Never changed once written. |

**The accepted set is fixed at target commit.** In the same batch as the authority and membership changes, the target
commit CAS creates one `accepted` row, with a `Missing` condition, for each captured request and each relay request before
the boundary. Ordinary requests, sends, events, and timers after the boundary aren't in the set. This batch shares the
Location Store batch limit (2,048 keys, 4 MiB encoded) with the authority and membership keys. Past the limit, the target
doesn't commit and aborts that relocation with `InternalFailure`. This limit is a limit outside relocation, which
[Relocation flow §5.3](04-relocation-flow.en.md#53-no-relocation-specific-capacity-limit) keeps.

**A result is accepted by one row CAS.** When a request finishes, the writer changes its row from `accepted` to `pending`
and writes `reply` (with a `Version` condition). If the row is already past `pending`, the result is discarded, so a
request's result is accepted once. If the row with the reply bytes would exceed the value limit, it stores an
`InternalFailure` (failure code `requestFailed`, [Framework error model §2](../00-foundation/07-framework-error-model.en.md))
failure reply instead. The request already ran and only its result bytes couldn't be kept, so there's no new error kind
and the relocation doesn't become a failure. The reply is sent to the original requester only after the `pending` CAS.

**Delivery confirmation is also a row CAS.** On the evidence in the table below, the writer changes the row once from
`pending` to that state. If it's already in the same state, that's an idempotent success; if it's in a different terminal
state, the row isn't changed.

| State | Evidence that the result was received |
|---|---|
| `terminalReceived` | The source that sent the original request answered that it received the first completion result. |
| `alreadyTerminal` | The source answered that it had already received the same completion result. |
| `sourceLeaseExpired` | The Location Store shows that the row's source owner lease ended. |

A connection close or reconnect, or a submit success on an intermediate node, alone isn't evidence that the result was
received. The target keeps sending `pending` rows on the current route. The `Relocate` deadline ends only the `Relocate`
call and doesn't stop delivery.

**Writer.** A CAS that changes a row runs only while the owner lease in the row's `writer` is valid. The writer is that
relocation's target owner lease, and it keeps recording results and confirmations with the same lease after dispatch opens
and the relocation publication is released. A new relocation that changes the object owner doesn't change the writer of an
earlier relocation's rows. A row whose writer lease ended goes away when the retention below runs out, and no other runtime
takes it over.

**Retention.** Rows are kept by Location Store expiry. `accepted` and `pending` rows keep 24 hours, and the writer extends
them by rewriting the same value before they expire. A terminal-state row is shortened to 5 minutes by that CAS (as for the
creation terminal). The Store removes expired rows, so there's no separate deleter.
An unreadable row (undecodable value, or a field that differs from its key) is only observed as `DataLost`; the writer does not
extend it, because without its state it cannot pick the extension period (24 hours or 5 minutes). The Store removes that row at
the expiry it was last written with. The runtime neither deletes nor overwrites it, and a scan skips only that row and keeps
processing the rest.

**Relocation end and the next relocation.** When dispatch opens, the relocation publication is released and `Completed` is
recorded. `Completed` doesn't wait for row states. Remaining `pending` rows don't block the object's next `Relocate`; the
next relocation waits only for a handoff in progress.

**After the target execution ends.** Per [failure policy §5](06-failure-failover-policy.en.md#5-host-relocation-failure), no other
runtime takes over this relocation. Only when that policy reactivates the object, that runtime finds the rows with the
relocation prefix snapshot before activation and resends only the reply bytes of `pending` rows. It doesn't rerun handlers,
Restore, unfinished queues, or target selection. A row left in `accepted` because the target ended before the result CAS
isn't sent and expires; that request's caller ends on its own deadline.

### 9.4 Cancellation Before Relay-Ready Is Accepted

Explicit cancellation before the relay-ready reply is accepted follows this order.

1. The source keeps not accepting new work.
2. The Framework discards the target temporary queue's work without running it. It restores
   the original source ingress hold and saved existing work to the source queue in original order.
3. If a bound Session exists, sends command 44 abort one-way. What the Session owner
   does in this abort — releasing the matching seal and the order it submits held
   messages — is defined by
   [Session and Actor Binding "8. The Session's Responsibility During Actor Relocation"](../04-session/02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation).
   All that matters here is that it doesn't wait for an apply reply.
4. Cleans up secured target space and the target's in-progress chunk-assembly staging.
5. Without reading or writing the Location Store, the Framework keeps source owner,
   generation, and space in use; it removes only the move's progress info.
6. The source starts accepting new work again.

The source must not accept new work before the cleanup above finishes.
The §8.1 change that removes the progress info from the Location Store, and the inventory cleanup that follows it
(§8.3), are not part of the order above and are not conditions for the source to accept new work.

An unknown result of a PREPARE or chunk transfer before the relay-ready reply is accepted
([common relocation §9](04-relocation-flow.en.md#9-timeout-failure-and-cancellation)) is not an explicit cancellation.
The source keeps not accepting new work and runs the `Preserve` of [§10](#10-when-a-store-response-isnt-received). Only after
its success is confirmed does the source restore its queue and send the command 44 abort in the order above. Step 5's rule of
not accessing the Store does not apply to this case.

After relay-ready, source resumption follows a successful `Preserve` fence under
[common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).
A failed target CAS removes target staging.

## 10. When a Store Response Isn't Received

If the Framework doesn't receive the result of a Store request, it doesn't guess success
or failure. It re-checks the Store with the same key and first-read version. This rule
applies to the Location Store CAS performed by the target. Cutover and Session route
update are one-way, so the target sends no completion reply to the source, and the
source doesn't update the Location Store on the target's behalf. The return values
and input limits of provider functions are defined by
[Location Store](02-location-store.en.md).

On a transient error or indeterminate response, the target resubmits its original `NewOwner` CAS (the §8.1 whole-unit batch for `SpotWide`) with the same expected source fence, `RelocationId`, and expected `StoreVersion`. The target sets no deadline or separate timeout on this resubmission. Resubmission ends on confirmed target commit with that `RelocationId`, a definitive `Conflict` that excludes this target commit, a confirmed source `Preserve`, or target lease expiry before commit confirmation. Confirmed target commit opens target dispatch; every other end discards staging. Dispatch stays closed until target commit is confirmed.

A standalone Actor target that discards its staging without a commit also resubmits, under this rule, the CAS that sets the relocation `phase` to `aborted` (§9.1); besides the ending conditions above, this resubmission also ends when that CAS is applied. A `Conflict` that leaves the expected `StoreVersion` unchanged doesn't exclude the target commit, so it is handled as an indeterminate response.

The source decides Restore validity (the deadline of the operation that started the relocation). At that time the source conditions §6.1's `Preserve` on the `StoreVersion` expected
by the target's `NewOwner` CAS. However, when a PREPARE or chunk transfer fails with an unknown result before
cutover is submitted ([common relocation §9](04-relocation-flow.en.md#9-timeout-failure-and-cancellation)), the source doesn't wait for that time and runs `Preserve` under
the same condition right away. A confirmed source `Preserve` success proves the target's
late CAS cannot commit; the source remains owner and resumes its retained work under
[common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).
If the target with this `RelocationId` is already owner, the source adopts its route.

**When later moves follow.** After the target commits, it may normalize the authority to steady or
move the same object again, so the authority the source rereads no longer holds this `RelocationId` or
the first target owner. The source decides that this relocation's target commit is confirmed when the
reread authority satisfies all three conditions:

- `ObjectGeneration` equals that of the object the source moved.
- `AuthorityOwnerGeneration` is greater than the value when the source started the relocation.
- The owner is not the source.

The basis is §6.1's owner-change kinds. Only `NewOwner` and the `SpotWide` whole-unit batch (§8.1)
keep `ObjectGeneration` and raise `AuthorityOwnerGeneration`; re-creation after owner lease expiry and
`Reincarnate` create a new `ObjectGeneration`. While the source is owner, the only such change that moves
ownership away from it is this relocation's target CAS: the source runs one relocation per object at a
time, including the aggregate relocation the object belongs to, and source `Preserve` excludes an earlier
relocation's late CAS. So when the three conditions hold, this relocation's target CAS
committed first, and later owner changes are moves continued from that target. This decision adds no
separate commit record.

In that case the source releases the retained copy and runs source cleanup once. The Message Follow
route depends on the reread owner.

- **If the owner is the first target**, the source installs the §7.3 route with the reread authority's
  current `AuthorityOwnerGeneration`. If the first target only normalized, this equals the first commit
  value (§6.1's `Preserve` keeps owner and generation); if the object came back to the first target through
  another node, it is the value the first target holds now. Either way, a message the route forwards is
  received by the current owner holding that value.
- **If the owner is neither the first target nor the source** (a further move followed from the first
  target), the reread authority no longer holds the first target's commit value, and the Store issues
  a new generation from that ID's counter on each later move, so the source cannot know it. The source installs no §7.3 route.
  Under this **chained-move exception**, a message that later reaches the source ends with §7.3's
  no-route result (`Unavailable`). The source neither creates a route straight to the reread current
  owner nor guesses the first target's generation. Bound Session routes are moved by each target's command 44
  and the seal and route switch of later moves
  ([Session and Actor Binding §8](../04-session/02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation)),
  and don't depend on the source's Message Follow route.
If `ObjectGeneration` differs, or `AuthorityOwnerGeneration` did not increase and the owner is neither the
source nor the first target, the source still fails with `DataLost`. An indeterminate `Preserve` result repeats under this section's Store-failure policy without a new timer while the source lease is valid. Source lease expiry ends source work under the expired-owner terminal in [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover). If the source rereads the authority as absent (`Missing`), the source fence no longer holds, so the source does not attempt `Preserve`. The source may resume dispatch only
while its owner lease remains valid under §5.

**Authority deleted after commit.** If the target destroys the Actor after its commit, the authority can become `Missing` before the source reads the commit. So the source does not decide the terminal from `Missing` alone; it confirms the commit with the `actorLeft` (29) sent by this relocation's target. The target sends 29 only after its CAS commit (step 7 of [Spot and Actor Membership §4.2](../03-spot-actor/05-spot-actor-membership.en.md#42-the-order-for-joining-an-actor-to-a-spot-on-a-different-node)), so a 29 that meets all of the following is commit evidence for this relocation.

- The sending node is the node of the target attempt the source sent cutover to (RID and node lifecycle generation).
- The `ActorId` and `ObjectGeneration` of `actor` equal the object the source moved.
- `previousMembership` equals the membership when the source started the relocation.
- `currentAuthorityOwnerGeneration` is greater than the `AuthorityOwnerGeneration` when the source started the relocation.

If this 29 arrived before the source read `Missing`, or arrives before the earlier of the restore deadline and source lease expiry, the source judges the target commit confirmed. The source releases the kept copy, runs source cleanup and the source Spot's `OnLeaveActor` once, and installs no Message Follow route — as in the chained-move exception above, a message that later reaches the source ends with §7.3's no-route result (`Unavailable`). If no matching 29 arrives by then, source work ends under the expired-owner terminal. This judgment adds no timer, constant or separate commit record; it uses only the 29 already exchanged and the restore deadline and lease the source already holds. A lost 29 ends under the expired-owner terminal, the same rule as a failed `OnLeaveActor` notification not blocking completion ([Spot and Actor Membership §4](../03-spot-actor/05-spot-actor-membership.en.md#actor-join-completion)).

During `StoreFailureGrace`, the last fully-read descriptor list is kept. The connection
intents for the targets in that list (including targets not yet connected) are kept and
connection-status judgment for existing connections continues, but no connect is made to a
new target outside that list. Even after grace ends, that list isn't changed until the
whole descriptor set is re-read as a same-point-in-time list.
Grace expiry does not change the execution right or admitted connections; grace only determines
the scope of connections to new targets.

This grace period doesn't extend the owner lease or relocation deadline. Section 5 alone
decides the execution right. Once the Store connection recovers, it re-checks owner information
and the full descriptor list, then applies only the needed connection changes.

A target missing from the first full list re-read after recovery doesn't lose its connection
intent right away, because a live owner may not have re-published its descriptor yet while
the Store was empty or its lease had expired. Removal starts only when the target is still absent
from a full list re-read after the owner lease TTL
([§5](#5-execution-right-and-new-work-during-a-store-outage)) has passed since recovery. A MeshNode
follows the condition in [MeshNode §7.1](../03-spot-actor/03-mesh-node.en.md#71-peer-connection),
which doesn't close an admitted peer's connection. A ClientServer client follows the condition in
[ClientServer channel §7](../02-channel-transport/03-client-server-channel.en.md#descriptor-removed). A connect to a newly visible target is
applied right after recovery.

If cancellation happens before starting a provider request, the Store may not be called
at all. If cancellation, timeout, or a provider error happens after starting the request,
whether the Store changed is unknown. In this case the Framework re-reads the same key
and expected `StoreVersion` to confirm the result, and only retries if needed.
When a MeshNode descriptor write is sent again and the stored record differs from the sent
descriptor only in its update time (`updatedAtEpochMs`), the earlier write already took effect, so the
write ends as `Stored` regardless of its intent (`NewClaim` or `Renew`).

If a provider keeps input bytes even after an async request finishes,
it must make a copy. Bytes returned as a success result must not change afterward.

## 11. Cleaning Up Store Records When a Host Shuts Down

The state and final result of host commands are defined by
[Complete Host Relocation Flow](05-host-relocation-flow.en.md). This section only
defines the order in which the Location runtime cleans up Store records and in-process
resources.

An Actor/Spot's current location record is only removed by an explicit `Delete` or a conditional
release in [§6.1](#61-read-and-cas).
`Delete` verifies `StoreVersion`, current owner, and space in use. An object's location
record isn't deleted merely because the host descriptor disappeared.

**The owner-cleanup sweep (`removeAllByOwner`) reclaims authority rows only** — the rows
matching the shutting-down host's owner id and lease generation. A host deletes its own
descriptors when it shuts down normally. **Descriptors don't expire.** A replacement
lifecycle with an automatic RID publishes a new descriptor under a new routing ID, so it doesn't
replace or delete the previous descriptor — the routing ID is part of the descriptor key. Therefore,
if a host using an automatic RID stops before a normal shutdown, no entity remains to delete its
previous descriptor. The owner lease expires after renewals stop, but that descriptor remains in
the Store. Section 4.1 defines the rule that prevents targeting it. Fixed RID lifecycle rules are
defined by [MeshNode §3.3](../03-spot-actor/03-mesh-node.en.md#33-fixed-rid). The two
cleanup paths are independent and operate with different lifetimes.

**A discard confirmed after host shutdown has waited for in-flight discard cleanup does local cleanup
only and ends normally.** Shutdown waits for the discard cleanup it has accepted so far before it closes
the transport. When a decision such as owner-lease loss or rule 3 of §5.1 confirms a new discard after
that, its cleanup doesn't report a closed transport or completion table as an error and treats it as an
"already shutting down" terminal. It still completes local object removal and registry cleanup. Peers of
the stopping host observe the result through that host's connection close, so nothing remains to send.
No separate state or ordering exists for this case.

The owner lease is released with the same token held by the terminating lifecycle.
Cleanup does not reread and release another lifecycle's lease. The time boundary for Store
cleanup and the return boundary of `ForceStopped` follow
[Host shutdown §14](05-host-relocation-flow.en.md#14-the-race-between-shutdown-and-relocate).

## 12. Implementation and Contract-Test Verification Requirements

The following is confirmed using only the public surface — the results of the Location
Store SPI (`ReadAsync`/`WriteAsync`/`ScanAsync`), the
results of the Manager's `Create`/`GetOrCreate`/`Find`/`Destroy`/`Close`, the responses of
remote commands 20/47/48/49, the result of host startup (success, startup error or
cancelled), and the key/value bytes a provider conformance test observes against the
store record golden fixture. Each item maps to one test.

**Generation And Owner Lease**

- The values distinguishing object re-creation, owner change, and host restart
  (`ObjectGeneration`, `AuthorityOwnerGeneration`, `OwnerLeaseGeneration`) never swap with
  each other.
- Issuing the next generation after `2^63-1` is always `GenerationExhausted` and doesn't
  change the Store.
- Every Location host checks §5's time relationship at startup; a violation is a startup
  error.
- When the Store is stopped for 10 minutes, Actors and Spots that were running keep processing messages and
  timers, and after the Store returns they continue with the same incarnation and the same token. In the
  meantime, while the state is open, creating a new object and finding a target whose location is unknown end
  with `Unavailable`, and they succeed after the Store returns. The result is the same whether the
  Store gives no response or refuses the connection.
- Even when the Store has been stopped longer than `RouteCacheMaxAge`, a message to an Actor or Spot on another
  host whose location was read before the stop succeeds. In the meantime, Store reads do not exceed one per
  renew interval.
- If only one host can't reach the Store and it is connected to other hosts, it starts no new turn and discards
  its objects after it receives a `livenessAck` carrying a Store time after the expiry. At no moment do they run
  together with the objects another host created again.
- A host that has only a ClientServer Server keeps accepting business messages even when the Store is stopped for
  10 minutes.
- If one host is cut off from the Store and from every other host, it closes new work at the owner isolation
  timeout and discards after it has had no contact for 15 seconds. Another host can't take those objects before
  `owner isolation timeout + margin` has passed since the request start of the last successful renewal.
- If the last list has no other host that can create objects, the host neither closes nor discards even when it
  can't reach the Store. If another MeshName has such a host, this exception does not apply. A failed list read
  does not empty the previous list.
- If the Store stops, the owner isolation timeout passes, every contact drops, and new Store news arrives within
  15 seconds, objects are not discarded, and only new work in the meantime ends with `ShuttingDown`. This
  includes creating a new object and finding a target whose location is unknown. Past 15 seconds,
  the objects are discarded. A peer whose connection returned without Store news does not count as a contact.
- A renewal that started 10 seconds after the request start of the last successful renewal and lost its response
  postpones the expiry. A renewal that started more than 10 seconds after it does not.
- When a process is paused for more than 8 seconds and resumed, it starts no new turn until the confirmation of rule 4
  ends, whether the renewal timer runs before or after a new turn. The confirmation ends when the renewal has a result and,
  for each recorded contact, the ACK for the new ID has arrived or the connection has dropped, and at the latest 15 seconds
  after the host first closed. A late ACK for a probe sent before the pause does not count. When the confirmation ends, the
  host evaluates rules 1 to 4 and the publication state again.
- If during that confirmation the host has not started its next renewal attempt more than 8 seconds after the start of the
  previous attempt, it was paused again. If it resumes within 15 seconds of first closing, the earlier renewal result and the ACKs for the earlier IDs do
  not count, it confirms with a restarted renewal and new IDs, and the 15 seconds do not restart. If it resumes after those
  15 seconds, it does not open on the earlier confirmation: it closes again and confirms from the start, with a new 15
  seconds. If those 8 seconds from the start of the previous attempt have not passed, the confirmation does not restart.
- When a renewal of the same token succeeds after a discard under rule 2, the discarded objects do not run, and newly
  created objects run without a new claim.
- Store news with a different Store ID is not applied to the confirmed Store time, and the peer that sent it does not count
  as a contact. Store news that is late, duplicated, or from a dropped connection does not lower the confirmed Store
  time, and raises it if it is larger than the current value.
- When a renewal of the same token succeeds, execution continues without reading object authorities one by one.
  When every reason for closing is gone, held work runs once.
- When the deadline of a request already accepted into the queue passes before the gate closes or while it is temporarily closed, its
  handler never runs after the gate opens again and the permit it held is returned. The caller ends at its own deadline before the gate
  opens. Requests with time left, one-way sends and timer ticks of the same Spot or Actor each run once in the order they entered the queue.
  This holds for requests sent by the same host and for Spot and Actor requests sent by another host.
- A request that another host sent with a timeout longer than the default request timeout runs once if its own deadline has time left, even
  when the gate opens after the default timeout. A request whose deadline value is absent or already past on receipt also runs once.
- A request whose deadline passes after the gate opens, while it waits for an earlier handler to finish, runs once in its existing order.
- When a host resumes from a pause, one contact keeps its connection, the host is not paused again by the measure of rule 4 during the
  confirmation, and no other reason for closing exists, held
  work runs once at the earlier of two times, and has run 0 times before then. The first time is when the renewal has
  finished and the ACK for the new ID has been received. The second is when 15 seconds have passed since the host first
  closed. If the ACK arrives before the renewal finishes, held work still waits for the renewal until the 15 seconds
  have passed.
- A location entry whose lease `ExpiresAt` was read is still used as the route when `RouteCacheMaxAge` has passed and
  the re-read ends in a communication failure. When Store news with the same Store ID confirms a Store time that has
  reached `ExpiresAt`, the entry is removed and nothing is sent along that route. The same applies when that Store news
  came on a connection that has already dropped.
- A ready ClientServer or RouteMesh target stays a select-one candidate even while the Store is stopped.
- While the execution right is open, a request and a one-way message from a peer whose owner values were validated before the
  Store stopped each run once, even after the Store has been stopped for longer than `PollingInterval`. This holds for
  automatically and manually connected peers, and for a peer that had sent no message before. Messages add 0 Store reads and
  don't wait for a read that doesn't answer.
- A peer renews the same token while it sends no message, the receiving host remembers the new `ExpiresAt` through the check that
  runs every `PollingInterval`, the confirmed Store time then advances to between the old and the new `ExpiresAt`, and the Store
  stops. That peer's request still runs.
- News with a different Store ID doesn't drop a remembered owner value. When news with the same Store ID or a directly received
  answer reaches the remembered `ExpiresAt`, the value is no longer used. A later request is validated again: it is accepted on
  success and ends with `Unavailable` on failure.
- A peer sends a request and a one-way message, then shuts down normally and releases its owner lease, and the receiving host
  reads `Missing` for that lease before it processes the messages. Each message runs once, even when it is processed after
  the connection ended. The peer is excluded from target selection made after `Missing` was read. This holds for
  automatically and manually connected peers.
- In the same order of events, if the confirmed Store time reaches the remembered `ExpiresAt`, another token is read, or the
  host learns that the Store was replaced before the messages are processed, the value isn't used. After a new route of the
  same RID finishes admission, the value of the previous generation isn't used. A `Missing` answer that arrives after the
  value was dropped doesn't bring it back.
- A request from a peer without a validated value ends with `Unavailable` when the Store can't be read. Concurrent requests from
  the same peer share one read, and requests from other peers are processed meanwhile.
- When a descriptor with a new token has been seen and the read of its lease is delayed, the previous value is not used to accept
  a bind or submit a new control in the meantime. The previous value isn't used either for a peer with the same RID and a different
  lifecycle. Once validated, the new value is accepted.
- A request or bind sent by the host's own node doesn't read the Store to obtain the owner values.
- A host whose lease expired does not open its previous objects again. It makes a new claim with the same `OwnerId`
  and republishes a descriptor with the new `LeaseGeneration`. Until that publication is reflected in the Store,
  new Actor and Spot creation and message admission are rejected.
- When the Store is emptied unexpectedly, a host that stayed alive discards every object and joins with a new
  `OwnerId`, whether it reaches the Store before or after a new host. It writes no record of the old `OwnerId` to
  the emptied Store. A late write conditioned on the old lease is rejected. A host that detects
  a Store rollback also joins with a new `OwnerId`.
- When a host with a TTL of 30 seconds isolates and deletes a broken authority held by a host with a TTL of 60 seconds,
  it does not delete the record until the release wait has passed since the `ExpiresAt` of the lease that left no
  acknowledgment.
- A Store change that a callback running at reclaim time submits with the old token after it finishes is
  rejected, and the reclaim proceeds without waiting for that callback to finish.
- The cleanup of §5.1 removes the authority, capacity, and membership rows of a discarded object, and a new
  incarnation can be created. If the authority points at a valid token, it is removed by `Delete`. If it points at
  the host's own old token that has become invalid, it is released without a wait. An uncertain cleanup response is
  rechecked under §10. Each batch includes §6.1's required conditions and index changes, and a batch whose
  conditions changed ends in `Conflict` with no change.
- When the host records a discard while a factory or creation callback is running, `Ready` isn't recorded even if that
  callback finishes normally, and the handler of a waiting message runs 0 times. If no other candidate can create it, the
  creation request and the requests that joined it end once with `Unavailable`. Creating the same ID again after the host acquires a new lease produces a
  new incarnation, and the old callback that finishes late doesn't change it.
- When a User Spot is discarded, the Spot is cleaned up after all local members are cleaned up. This finishes even
  when there are more than 2,048 local members. While a member row of another host remains, the Spot authority is
  not changed and the cleanup waits. It finishes at the next renew interval after that member leaves. Another
  host's Actor and its row are not deleted.
- When a Spot with a local member in relocation is discarded, that member is not cleaned up until §9 and §10 settle
  its result. If the target commit is confirmed, its cleanup ends. If the source `Preserve` wins, the member is
  discarded and cleaned up.
- If the target CAS of an incoming Join accepted before the discard commits after the discard, the Spot is cleaned
  up only after that Actor is cleaned up as a local member. For an attempt whose cutover never arrives because the
  source process ended before cutover, the discard record ends the staging. An old cutover that arrives after the
  discard creates no row. If a same-node Join was applied but its response was lost, cleanup follows after the §10
  recheck confirms the commit.
- After a normal shutdown with the same token, §11 reclaims the discarded record. After a shutdown that follows a
  new token claim, the old-token record remains.
- To release another host's object, **both** the releaser's own local monotonic time and Store time must advance by
  the release wait after it first observes that the owner token is invalid. If the Store is stopped right after the
  invalidity is observed and then started again, the stopped time does not count toward the wait. Lease `Missing`,
  a different token, and an expired record are treated as the same invalidity. This wait does not apply to initial
  creation where the authority itself is `Missing`, or to release of a reservation whose target lifecycle ended. A
  restarted releaser starts the observation and the wait again, and repeated create calls keep the first observation
  of the same token.
- If the owner isolation timeout is not set, it is `owner lease TTL + 30 seconds`. A set value that violates a
  formula of §5 is a startup error.
- Historical record generations and reordered concurrent issuance responses are not rollback.
  Only a smaller counter-current-value observation performed after the prior observation counts.
- When the Session owner's own lease changes, only the Session fence is refreshed, with binding identity and
  sequence preserved, and relay, seal, replacement, and close are permitted. Commands 42/51/54/57 carrying the
  immediately previous generation are accepted without a Store read under Session binding §5's same-binding
  conditions, and the copy is refreshed. Other lifecycles, bindings, and other generations are rejected. Actor owner
  values in command 42 follow Session binding §8.3, and command 51's source fence follows the existing decisions in
  §6 of that document.
- If the initial owner-lease claim has not confirmed a lease by the renew timeout,
  startup succeeds and the host stays temporarily closed.
- A host that finished startup without a lease claims at each renew interval and
  publishes descriptors only after the lease is held.
- A host that holds the lease but can't confirm its descriptor publication succeeds in
  startup, stays `Preparing`, and retries the publication at each renew interval. A definite
  rejection because another owner holds the row is a startup error.
- Claim error classification and Fixed RID reclaim deferral follow §5 and
  [MeshNode §3.3](../03-spot-actor/03-mesh-node.en.md#33-fixed-rid).
- Cancelling startup ends it as cancelled; an already committed claim is released and
  no heartbeat starts.
- A claim that commits after the startup renew timeout, following cancellation, is still read
  and released within the Stop deadline. After the Stop deadline, no Store call is made, the lease
  is left to TTL and one diagnostic record is emitted.

**Descriptor And Location Lookup**

- Exceeding the descriptor count or size limit fails startup entirely instead of
  publishing a partial set.
- Reading a nonexistent record returns `Missing` without creating a generation, and a
  location record doesn't auto-expire.
- A location looked up by global ID returns the same result independent of MeshName.
- The next-page value for a list read is at most 4,096 bytes; one page is at most 1,000
  entries and 4 MiB, and every page is from the same-point-in-time list.
- Even on a host configured with a long polling interval, a runtime descriptor change is
  observed in the Store as a new Revision before that interval elapses; with no change,
  the same wait fails to observe one.

**Creation**

- Even concurrent requests for the same ID create only one `Creating`, and only one
  target runs the factory.
- If the process is forcibly ended while an Instance Spot's first-message handler is running and is then
  restarted, the next Instance intent message for the same ID succeeds with a new `ObjectGeneration` after
  lease expiry and the release wait. The interrupted first message isn't run again. When the same process loses its
  owner lease and obtains a new one, it doesn't continue the old authority, and the result is the same. While
  the owner lease is valid, no release happens.
- If the lease becomes invalid while the old execution's first handler is still running, the release wait
  passes, and a new incarnation of the same ID is created, then when the old handler finishes, writes the old execution sends to
  the Location Store are rejected, and the new incarnation's authority remains unchanged.
- The [§6.1](#61-read-and-cas) ended-owner release applies the same inputs to the provider and in-memory
  repositories in all four implementations. Released inputs (an Actor, a User Spot with no members or only
  ended-owner members, a new Instance intent for a steady `Ready` Instance Spot) verify, for every relocation policy
  (including a `PerActor` User Spot), a new `ObjectGeneration`,
  return of the old allocation's capacity, and one factory execution. Inputs that break one release
  condition each (a valid lease, a User Spot with a
  member whose owner lease is valid or that is moving, members exceeding the provider's single-batch bound, a User Spot's `Closing`, an Actor `Closing` with a valid owner lease, aggregate or relocation progress, an ordinary
  message or `Find`) verify that authority, membership, capacity, and factory execution count don't
  change. Include an input that is released in a split
  deployment where the requesting node doesn't register the type. For an input with no placement target after the
  release, verify that the record becomes `Missing`, the capacity is returned, and no factory runs. Releasing a User
  Spot with only ended-owner members verifies that those member Actor authorities and capacity are released in the same
  batch and that a later creation of the same ActorId starts a new incarnation.
- A scan with a member after the first page, snapshot expiry, and Store failure aren't treated as
  empty membership. Racing old-Spot lease invalidation with a late Join commit, and racing two
  re-creation requests, verify that an old version doesn't delete new authority and capacity isn't
  returned twice.
- When creation finishes, it records `Ready`, capacity, and the final result together, or
  record deletion, space return, and a failure result together.
- The same request can re-read the stored final result for 5 minutes from the original
  deadline.
- When the application reply of an approval or a decline can't be encoded or makes the final result exceed 1,048,576 bytes,
  for an Actor and for a User Spot, `Failed` is recorded once and the call ends with `InternalFailure`. No object
  and no pending space remain, and the next `GetOrCreate` of the same ID creates a new one.
- A target in one language reserves and finishes a creation that a source in another language sent with command 47 or 49,
  and no creation record other than the authority record and the final-result record appears in the Store meanwhile.
- When several sources create on one target at the same time, every batch that secures that target's capacity is submitted
  by that target.
- When the first candidate has no room, the source creates on the next candidate, and no reservation or pending capacity
  stays on the first.
- When `Reserve` fails because of another request's authority record, the candidate isn't excluded and the record is read
  again. If it is `Ready` with the same type, `Create` ends with `AlreadyExists` and `GetOrCreate` with `Existing`. If it is
  `Creating`, the table in §7 applies.
- When the connection breaks before the deadline and only command 20 is lost for an Actor or User Spot, the source gets the
  stored `Created` or `Rejected` and doesn't send the request again.
- When command 20 is lost and the Store does not answer, the call ends with the original failure if the renew timeout expires
  first, and with `DeadlineExceeded` at the deadline of the call if that comes first. If the final result record that was read
  cannot be decoded, it ends with `DataLost`.
- When the application cancels after command 20 was lost but before the read, the Store is not read. When it cancels during the
  read, the call ends with the cancellation at once, and a late answer does not change the result.
- When the request of a declined operation arrives again within the deadline and the response of its `Reserve` is lost too,
  the target doesn't resubmit and answers with the stored `Rejected`.
- When a User Spot creation is declined, the first answer, the answer to the request that arrives again, and the answer the
  source builds from the stored result all have the same `SpotRef` and reply.
- When the response to the request that records the final result is lost and the target's owner lease ends before the target
  confirms it, the target sends no answer and the source doesn't send the request to another target.
- In the same situation, the result is the same when only the target lifecycle ends and the owner lease is still valid.
- When another creation on the same target changes the capacity record first after the callback finished, and the batch that
  records the result becomes a `Conflict`, the callback still runs only once, that result is recorded, and neither
  `Creating` nor pending capacity stays.
- When the request of an operation whose final result is stored arrives at another target within the deadline, that target
  doesn't run the factory and answers with that result, also after the created object was deleted.
- Commands 47/49 verify source and target run generation and `OperationId`; command 48 also verifies `StoreVersion` and
  object generation. Command 20's result is returned exactly once.
- The `Creating` record and securing/using/returning space are each handled as one Store
  request, and the same space info isn't duplicated in Framework-internal bytes.
- When a host with no room left or with closed admission receives the first request of an Instance Spot, another candidate runs
  that request once and the call succeeds. With no candidate that can take it, the call ends with `Unavailable`. Even if the
  refusing target's `Reserve` takes effect late, nothing runs on that target and the reservation is deleted.
- When a target keeps answering `spotMoving` for the same authority, the source doesn't resend without a pause, and the call ends
  at its deadline with the existing timeout result.
- When the factory, initialization, or handler throws a Framework exception on the first request of an Instance Spot, on a request
  that joined the activation, or on a request to a Spot that is already `Ready`, the call ends with that kind and message. Even
  when the kind is `Unavailable` or the cause is `spotMoving`, no host runs that request again.
- When the connection ends before the answer to the first request arrives, the request isn't resent and the call ends through the
  existing completion contract.
- During the initial creation of an Instance Spot, the source doesn't pre-create an owner, only
  one target runs the factory. The first message isn't written to the store and runs first in the new Spot (§7.1).
- A message that arrives after the first request was cancelled or passed its deadline also doesn't run before `Ready` (§7.1).
- When the same operation of the same source arrives again during activation, the handler runs only once (§7.1).
- When `Reserve` took effect and only its response is lost, the same target continues that reservation and runs the
  factory only once (§7.1). The same holds for Actors and User Spots.
- When `Reserve` takes effect after that operation's deadline and after one later read of `Missing`, and the owner lease and
  lifecycle are still valid, the target deletes that reservation and its pending capacity at its next owner lease
  renewal, and the next creation of the same ID succeeds (§7.1). The same holds for Actors and User Spots.
- An authority record whose activation recovery section isn't empty, and one whose `pendingCreation` has a field other than
  `reservationId`, end with `DataLost` (§3.4).
- A host that registers an Instance Spot factory and `RecreateOnRelocation`/`PreserveStateWith` factories starts with only
  a Location Store and moves Actors, User Spots, and Instance Spots to another node (§2).

**Relocation Space And Stages**

- Even if the source descriptor is missing or its owner lease has expired, recovery is
  possible using the Location Store's current owner and space in use. A target whose
  owner lease has expired is rejected without changing the Store.
- When changing owner for a whole User Spot move, only the space the new owner will use
  is secured; when clearing completion info, owner, generation, membership, and space
  are kept. An invalid combination doesn't change the Store.
- Deletion confirms the current owner lease and space in use, and handles
  location-record deletion and space reduction together.
- Follows §8.2's owner rules and target attempt number — a previous target attempt can't
  change owner or receive new messages.
- The target keeps receiving source messages even after registering the current target
  attempt's temporary queue. Temporary queue disposal follows §9.4 for cancellation before
  relay-ready acceptance,
  [Common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover)
  for staging termination before verified cutover, and §10 for CAS settlement after
  verification. Retention, release, and resumption of the source originals follow Common
  relocation §4.4.
- An Entry Spot member Actor move and a whole User Spot move each change the needed
  owner and membership together, in one step.
- In a committed `SpotWide` User Spot relocation, even if removing a participant's marker and removing its `aggregate.relocation`
  each fail because of a Store error or repeated condition mismatches, the target removes both after the Store returns, and that
  participant's next relocation, `Join`, `Leave`, and `Destroy` succeed. The same holds for a participant whose owner didn't
  change and for one whose `payload` changed after the commit, and the changed `payload` stays. A Join started during cleanup
  continues once cleanup finishes. Even if the first attempt fails or the Store doesn't respond, the wait for the first
  attempt ends within the renew timeout and dispatch opens. For a Deferred Join, dispatch opens after the Join completion callback ends. If the
  first attempt succeeds, a User Spot `Close` called by the first handler doesn't fail because of this relocation's marker. Owner
  lease renewal doesn't stop. A record that now belongs to another owner or
  another relocation is left unchanged. When no record has cleanup remaining, no Store request is made for this cleanup. If the
  owner lease ends or the host enters `Draining` while cleanup remains, a waiting Join ends with `Unavailable` or `ShuttingDown`
  instead of staying until its deadline (§8.3).

**Location Cache And Completion Results**

- `Missing`, `Creating`, and Store errors aren't left in the location cache. While the Store
  can be reached, an entry older than `RouteCacheMaxAge` isn't used without reading it again. An entry
  whose owner lease `ExpiresAt` has been reached by the confirmed Store time is never used. Delivery through the previous
  owner is at most 8 hops, with no cap on the retained amount (§7.3).
- After a move is committed, the first send and the first request that the application on the previous owner node sends to
  the previous location of a moved Actor or Spot each run once on the new owner when a valid Message Follow route for the
  same `ObjectGeneration` exists. They also run on the new owner when the sending step read the new owner. Without a route
  or after it expired the result is `Unavailable`; with another generation it is `InvalidOperation` (§7.3).
- The target commit batch creates one result row per accepted request, the result CAS succeeds once per request, and
  delivery confirmation changes only on the original requester's answer or the end of the source lease. A second
  transition to a different terminal state and a CAS after the writer lease ended are rejected (§9.3).
- A reply over 1 MiB is stored as an `InternalFailure` failure reply, and a relocation whose accepted rows exceed the batch limit is aborted before target commit. When dispatch opens, `Completed` is recorded and the next `Relocate` isn't blocked even with `pending` rows left (§9.3).
- A checksum mismatch on a directly transmitted handoff
  payload is observed as an explicit failure before restore, and it's never restored
  from a partially assembled payload. An already-changed owner never reverts to the
  source.
- On an explicit cancellation before the relay-ready reply is accepted, the Location
  Store doesn't change and only the target temporary queue is discarded. If a bound
  Session exists, command 44 abort is sent one-way before the source queue reopens, and
  it doesn't wait for an apply reply. After that point, a cutover-submit result alone does not reopen the source queue;
  a successful source `Preserve` under §10 does.

**Store Failure And Interoperability**

- During the Store failure grace period, only new discovery connections are blocked, and
  the owner deadline isn't extended. Relocation CAS resubmission end and staging terminals follow §10; no Session update is sent before target commit is confirmed.
- A descriptor isn't used as a candidate for automatic discovery, new-object placement,
  Instance Spot cold activation, initial relocation target selection, select-one target
  selection, or manual object-peer combination when its exact owner-lease read returns
  `Missing`, the lease record's owner ID or lease generation differs from the descriptor,
  or the owner lease has expired relative to the `StoreNow` from the same read.
- If an exact owner-lease read returns `Found` without an expiration time, target
  selection awaited by an application call ends with `InternalFailure`, and background
  discovery reconciliation and manual object-peer combination apply none of that
  snapshot's connection-intent changes.
- Per-language implementations of the MeshNode descriptor, owner lease, ClientServer
  server descriptor, fanout publisher descriptor, and authority record build the same
  key and the same canonical JSON value. The authority's `objectGeneration` is observed as a value issued from the
  counter of that ID.
- Each language verifies with a conformance test that directly consumes the
  key-derivation vectors and value byte vectors the store record golden fixture defines,
  and fails explicitly on an unrecognized `recordVersion`.

Permit, queue, timer, Session handoff, and host final-result verification are defined by
[05 "17. Implementation And Contract-Test Verification Requirements"](05-host-relocation-flow.en.md#17-implementation-and-contract-test-verification-requirements).

---

[Location And Relocation Topic Table Of Contents](README.en.md) · [Spec Table Of Contents](../README.en.md) · [Next: 02. Location Store](02-location-store.en.md)
