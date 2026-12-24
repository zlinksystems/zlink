---
title: "Location Runtime"
---

# Location Runtime

[Location And Relocation Topic Table Of Contents](README.en.md) · [Spec Table Of Contents](../README.en.md) · [Next: 02. Location Store (Redis)](02-location-store-redis.en.md)

> Defines how the Framework finds an application object's current location and moves it to another node.

## 1. Location Overview — Responsibilities of the Two Stores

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
[cold activation](../00-foundation/02-glossary.en.md#cold-activation). The store holding this
cold activation's creation record is called the [Relocation Store](../00-foundation/02-glossary.en.md#relocation-store).
The Actor/Spot relocation handoff payload — application state, queue, and timers — doesn't
pass through either Store; the source sends it to the target directly.

The SPI a store implementer must follow is defined by the
[Location Store provider](02-location-store-redis.en.md) and
[Relocation Store provider](03-relocation-store-redis.en.md) documents. This document
explains the order in which the Framework uses the two Stores and the state it must keep
on failure.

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

### 1.2 Information the Two Stores Store Separately

The Framework stores location-decision information and recovery payloads in different
Stores.

| Store | Information stored | How the Framework uses it |
|---|---|---|
| Location Store | Current owner and location, generation number, Spot membership, secured capacity, and relocation progress state | Makes the final decision on which node to recognize as the current owner. |
| Relocation Store | The Instance Spot cold activation's creation info and first message | Provides the data needed for cold-activation recovery. Results of requests that finish after relocation are Location Store rows (§9.3). |

The application state, unexecuted queue, and timers a new owner restores during
Actor/Spot relocation aren't stored in either Store. The source keeps them in memory and
sends them to the target directly (§8).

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

**An external Store provider implements only the Location Store SPI and Relocation Store
SPI — it doesn't directly implement the Framework's Actor/Spot rules.**

| Responsibility | Owner |
|---|---|
| Reads and, only when a specified version is unchanged, writes keys and bytes whose meaning it doesn't interpret. | Location Store provider |
| Stores, reads, and deletes a payload that, once stored, doesn't change. | Relocation Store provider |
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

**The Redis key/byte representation of the MeshNode descriptor, owner lease, ClientServer
descriptor, fanout publisher descriptor, and authority record isn't a provider's free
internal choice in this contract — it's the public contract the
[Location Store provider's official Redis implementation](02-location-store-redis.en.md#8-official-redis-provider--counter-issuance)
defines.** Because runtimes in different languages must read and write the same logical
record, a different provider implementation per language must still produce the same
Redis key and the same byte representation for interop to hold. §3.4 summarizes this
format. The Redis key/storage format for payloads the Relocation Store holds is also a
separately versioned public contract, defined by the
[Relocation Store's official Redis implementation](03-relocation-store-redis.en.md#8-the-official-redis-provider).
Language-private secondary indexes a provider adds aren't part of this public contract.

Beyond this public contract, a Redis provider can internally use Lua scripts or change
detection features. The Framework doesn't convert to a Redis implementation and call these
features directly. So a different database provider can also implement the same two Store
SPIs and the record format §3.4 summarizes.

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

Relocation Store usage depends on the kind of move. The Actor/Spot relocation handoff
payload doesn't pass through this Store.

| Work | Framework behavior |
|---|---|
| Same-node Actor join | Changes only membership in the Location Store and creates no payload. |
| `DisableRelocation` cross-node move | Rejected before Capture. |
| `RecreateOnRelocation` cross-node Actor/Spot move | Captures the not-yet-executed queue/timers without application state and sends them to the target directly. Nothing is stored in the Relocation Store. |
| `PreserveStateWith` cross-node Actor/Spot move | Captures application state and the not-yet-executed queue/timers and sends them to the target directly. Nothing is stored in the Relocation Store. |
| Actor/User Spot move for host maintenance | Sends per-target state and incomplete work to the target directly. Only the results of requests that finish after relocation are stored, as Location Store rows (§9.3). |
| Cross-node Actor `JoinSpot`/`JoinEntrySpot` | Sends a payload matching the moving Actor's policy to the target directly. |
| Processing a message while first creating an Instance Spot | Stores creation info and the first message together in the Relocation Store. Used even when policy is `DisableRelocation`. |

Information announcing a running node stops being used once that host's owner expiry
ends. An Actor/Spot's current location record is kept until deleted under a defined
condition. Transport readiness to send a message, the existence of node information, and
an Actor/Spot's current owner are different conditions. The Framework confirms every
needed condition before sending a request or placing a new object.

## 2. Roles and Responsibilities — Provider vs. Framework

Location Store and Relocation Store are each registered exactly once in the Framework
configuration. **The two Stores aren't bundled into one interface or a Redis-only
registration function.**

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

**A Framework configuration with even one `RecreateOnRelocation` or `PreserveStateWith`
policy registered on an Object Server factory, or even one Instance Spot factory
registered, must register exactly one Relocation Store.** Registering none or more than one
is a startup configuration error before socket bind. A Relocation Store is only unnecessary
when there's no Instance Spot factory and every factory is `DisableRelocation`.

Once registration succeeds, the Framework is responsible for terminating the Store
instance. It first finishes work that uses the Store, then disposes of the instance exactly
once. If the two Stores share the same database connection, the provider decides when to
close the connection.

The following .NET example registers the two Stores separately. Other languages follow
the same registration rules.

```csharp
services.AddZLinkFramework(options =>
{
    options.AddLocationStore(locationStore);     // makes the final decision on the current owner and location.
    options.AddRelocationStore(relocationStore); // stores the actual data to restore.
});
```

### 2.1 Package Principles Shared by the Two SPIs

The operation lists for the Location Store SPI and the Relocation Store SPI are
defined by [02](02-location-store-redis.en.md#2-responsibilities-of-the-public-spi) and
[03](03-relocation-store-redis.en.md#2-public-spi-and-responsibility-boundary)
respectively. The package boundary the two SPIs share is as follows.

- **The SPI types and interfaces are owned by a provider abstraction package or module
  separate from the core Framework API.** The core Framework package depends on this
  abstraction but doesn't re-expose Store operations as an application API.
- **An external provider must be able to implement only the abstraction, without
  depending on the application/Actor/Spot package.** This lets a provider developer write
  a provider that satisfies the SPI without pulling in the Framework's entire Actor/Spot
  implementation.
- Public methods or DTOs specific to descriptor, authority, reservation, capacity,
  aggregate, lease, or change-stamp aren't added to the SPI. Redis commands, key layout,
  scripts, and private record encoding aren't exposed on the SPI either — this boundary
  is what makes §1.2's "the provider doesn't interpret meaning" hold.

## 3. Values Distinguishing Re-Creation of the Same ID from an Owner Change

### 3.1 Distinguishing Whether the Host Process Restarted

For as long as one host process runs, the Framework uses the `(OwnerId, LeaseGeneration)`
combination. **On a process restart, it issues a combination different from the previous
value.**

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
Framework uses a [`Value` condition](02-location-store-redis.en.md#4-conditional-atomic-batch)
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
| Framework-internal data | Initial placement request, creation request, and relocation progress state |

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

### 3.4 How Different Languages Read and Write the Same Redis Record

MeshNode descriptor, owner lease, ClientServer server descriptor, fanout publisher
descriptor, authority record (§4, §3.2, §3.3), creation terminal (§7), and creation request record (§7) must be written to
Redis through the same storage scheme regardless of language, so a runtime in one language can read a
record another language wrote. This storage scheme is defined by the
[Location Store provider's official Redis implementation](02-location-store-redis.en.md#8-official-redis-provider--counter-issuance),
which the Framework calls an "opaque record." For each record, the Framework builds a
fixed string that is byte-for-byte identical across languages (the "logical key
preimage") and uses the lowercase hex
representation of its SHA-256 hash as the last segment of the Redis key. The name that
identifies which Channel a message goes to, referenced by the ClientServer server
descriptor's and fanout publisher descriptor's key, is called a
[ChannelName](../00-foundation/02-glossary.en.md#channelname).

| Record | Logical key preimage (UTF-8, values separated by `\0`) |
|---|---|
| MeshNode descriptor | `mesh-node\0{MeshName}\0{hex(RoutingId)}` |
| Owner lease | `owner-lease\0{OwnerId}` |
| ClientServer server descriptor | `client-server\0{ChannelName}\0{hex(RoutingId)}` |
| Fanout publisher descriptor | `fanout-publisher\0{ChannelName}\0{hex(RoutingId)}` |
| Authority | `authority\0{actor \| spot}\0{Id}` |
| Creation terminal | `creation-terminal\0{hex(SourceNodeRid)}\0{SourceHostGeneration}\0{hex(OperationId)}` |
| Creation request | `creation-request\0{reservationId}` |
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
they are (§7). Every other record's value is a canonical JSON value that includes at least
the following fields.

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
isn't added to this canonical JSON again, because the opaque record's own cmsgpack
`version` member ([02 §8](02-location-store-redis.en.md#8-official-redis-provider--counter-issuance))
already fills that role — keeping a store version in two places would require redefining
which one is authoritative.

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
logical key in all four languages. `objectGeneration` is issued from a Store-wide
monotonic sequence, which also guarantees per-identity monotonicity; this sequence's
counter keys and issuance contract are defined by
[02 §8](02-location-store-redis.en.md#8-official-redis-provider--counter-issuance).

The encoded size of the whole authority record value (the canonical JSON below, including the base64 `payload`) must
not exceed the Location Store value limit ([02 §3](02-location-store-redis.en.md#3-key-value-version-and-clock), 1 MiB).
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
| `payload` | Framework authority payload bytes that hold the Actor or Spot authority state. The format is the `ZLAU` envelope (`authority-payload-v1`, unchanged in 0.38.0 — [07 §10](../02-channel-transport/07-service-wire-schema.en.md#10-durable-envelope)), and its byte layout matches the shared golden (`*AuthorityPayloadHex` in `framework/runtime/wire/golden/aggregate-storage-v1.json`). The owner ID, owner lease generation, mesh name, node RID, and node generation inside it (the **owner location values**) are written in the same change as this record's owner. The Location Store doesn't interpret these bytes. Encoded in JSON as base64 in all four languages. |
| `objectGeneration` | The object's (§3.2) current generation. Issued from the Store-wide monotonic sequence defined above. |
| `authorityOwnerGeneration` | The value distinguishing owner changes (§3.2). |
| `ownerId`, `ownerLeaseGeneration` | The current owner's `(OwnerId, LeaseGeneration)` (§3.1). |
| `allocation` | Placement information (§3.3), derived from dotnet's internal `ZLinkPlacementAllocation`. Includes `state` (`reserved \| active`), `objectKind` (`actor \| userSpot \| instanceSpot` — no Entry Spot; an Entry Spot's Actor is counted as `actor`, §4), `stableType`, `descriptor` (`{meshName, routingIdHex}`, the same shape as a MeshNode descriptor key), `descriptorLifecycleGeneration` (the target MeshNode's `lifecycleGeneration`, CAS-checked against it), and `capacity`. `capacity` is `{actors, spots, spotType}`: `actors`/`spots` are the integer slot counts this allocation secured, and `spotType` is `null` unless the object is a Spot, in which case it's `{objectKind, stableType, count}` (§3.3's "1 Spot slot plus 1 slot of that Spot kind/stable type" — a single flat counter can't express which `(spotKind, stableType)` pair was secured). |
| `pendingCreation` | Creation-in-progress state (§7). `null` when absent; when present, includes `reservationId`, `requestContentReference`, `requestSha256` (hex, 64 characters), and `requestEncodedSize` (integer). For Actor and User Spot creation, `requestContentReference` has the single value `record-v1`, meaning the creation request bytes are in the creation request record (§7). For Instance Spot cold activation the field is the reference of the Relocation Store cold activation record, stored and verified by the Relocation Store payload rules (§10) — no creation request record is used. No other value is recognized. |
| `aggregate` | Progress of the aggregate change this record takes part in (§8.1). The field is omitted when absent. When present, it includes `aggregateId` (lowercase canonical UUID), `aggregateGeneration` (integer as a string), `index` (JSON number, position in the participant list), `expectedStoreVersion`, `ownerTransition` (`preserve \| newOwner`), `targetAuthorityOwnerGeneration` (integer as a string), and `authorityPayloadSha256`·`membershipMutationSha256` (64 hex characters). |
| `visibleStoreVersion` | The public `StoreVersion` from before aggregate preparation. The change that materializes the aggregate marker writes it, and preparation does not change it when it rewrites this record. The value the framework exposes as the public `StoreVersion` is decided by the `state` of the aggregate record the marker points to ([§8.3](#83-storage-format-of-aggregate-records-and-the-participant-inventory)). In `preparing` and `prepared` the framework exposes this value; in `committed` and `aborted` it exposes this record's physical `StoreVersion`. In `aborted` it ignores the marker and reads the record as an authority without a marker. Which stage this record's relocation is read as is decided by [§8.2](#82-which-node-is-owner-at-each-stage). The field is omitted when `aggregate` is absent. |
| `aggregate.relocation` | Relocation progress of this authority record (§9.1). Includes `relocationId` (lowercase canonical UUID), `phase` (`preparing \| captured \| prepared \| committed \| activating \| activated \| cleaning \| completed \| aborted`), `source`, `target`, `coordinator`, `sourceInventorySha256` (64 hex characters), and `applicationVersion` (integer as a string). `source` and `target` hold `nodeRid`, `nodeGeneration`, `ownerId`, and `ownerLeaseGeneration`; `target` also holds `attemptGeneration`. `target` is `null` in `preparing` and `captured` and complete from `prepared` on. `aborted` keeps the `target` of the phase it aborted from, so it is `null` after an abort from `preparing` or `captured` and complete after an abort from `prepared` or later. 64-bit integers are strings. This list is the complete set of fields; a record with a field outside it (including the earlier `completion`) isn't read and is treated as `DataLost`. |
| `aggregate.relocation.coordinator.expectedStoreVersion` | The original authority StoreVersion the coordinator that started the move read. An opaque string compared only for equality. Distinct from the current expected StoreVersion of a phase CAS. |

The node that runs the creation reads the creation request record (§7) and verifies that its
bytes have the length `requestEncodedSize` and the SHA-256 `requestSha256`. If the record is
absent, either value differs, or the request content (application envelope) cannot be interpreted, it doesn't run the
factory and records the creation as failed.
An absent record is a failure of that creation, not a Store inconsistency (Corrupt). Those two
values decide the request content's integrity, so the reference string carries no separate
checksum segment.

The reservation isn't a separate record; it's a state of this one. A reservation is the
interval during which `allocation.state` is `reserved` and `pendingCreation` is present,
and `pendingCreation.reservationId` identifies it. No logical key is reserved for it, and
completing or aborting a reservation another node created is decided from this record and
§7's final-result record alone. Reservation state isn't held outside the fields in the
table above — reservation information placed in a field only one language reads doesn't
survive another language's update of that record. Aggregate and relocation progress is also state of this record, not a
separate lock record; whether one is in progress and the pre-commit values are decided from the `aggregate` and
`visibleStoreVersion` fields alone. The keys and body formats of the aggregate record, the participant inventory, and participant change bytes are defined in [§8.3](#83-storage-format-of-aggregate-records-and-the-participant-inventory).

The `aggregate` field holds the aggregate marker fields and an optional `relocation` field. In a relocation whose aggregate marker has not been materialized yet, `aggregate` may hold only `relocation`; that shape does not mean an aggregate transaction marker is prepared. When `aggregate` is present, the marker fields are either all present or all absent, and an empty object is invalid. An authority change that materializes or updates the aggregate marker preserves the existing `aggregate.relocation`, and meanwhile `visibleStoreVersion` keeps the public StoreVersion from before aggregate preparation. Relocation progress is removed by the existing terminal cleanup's conditional authority change; if no marker remains after removal, the `aggregate` field is omitted.

`aggregate.relocation` owns this record's durable relocation phase and the source, target, and coordinator fences. The same facts are not also recorded in `payload` or `visibleStoreVersion`; `payload` stays the §3.4 authority record `payload` (the `ZLAU` envelope). The aggregate generation is owned only by the same record's aggregate marker (`aggregate.aggregateGeneration`), with no copy in `aggregate.relocation`. A Direct Join whose marker doesn't exist yet receives the aggregate generation from the fence of the move request its caller holds. Source cleanup progress is represented by the single phase `cleaning`, with no separate cleanup-state field. Earlier language-specific relocation encodings are read only as compatibility input, and new writers write this one representation. The field is an optional extension of `recordVersion` 1. Existing records without it are read as is, but its absence is not taken to mean there is no relocation. Finish in-flight relocations before upgrading to a runtime that writes this field, and do not roll back to an earlier version while records still carry it.

**An unreadable authority record ends with `DataLost`.** When the authority record's canonical JSON or its `payload` (the `ZLAU` envelope) cannot be decoded, or a required field from the table above is missing or malformed, lookup, creation, deletion, and relocation of that ID fail with `DataLost`. The record is not treated as absent, is never overwritten, and is deleted only through the §3.5 procedure below, because losing the owner and relocation facts left in a broken record could create the same object on two nodes. On each such failure the Framework logs the object kind, the ID, and the Location Store key. When this failure goes in a remote reply it uses `relocationDataLost`, the code in the `DataLost` row of [error model §2.1](../00-foundation/07-framework-error-model.en.md#21-wire-failure-codes-and-errorkind), with no new code. The Framework does not delete that record at once: it isolates it as [§3.5](#35-isolating-and-automatically-removing-an-unreadable-authority-record) describes and deletes it only after confirming that every host that could own the ID has let go of it (user decision 2026-12-15, #129, replacing the 2026-12-11 rule that an operator deletes it).

Payloads the Relocation Store holds (the cold-activation envelope)
don't use this opaque record. A separately versioned key space and raw-bytes storage
format is defined by the
[Relocation Store's official Redis implementation](03-relocation-store-redis.en.md#8-the-official-redis-provider).

Each language implementation must run a conformance test against the shared golden
fixture that verifies the opaque record's key derivation and value byte representation
(§12).

### 3.5 Isolating and Automatically Removing an Unreadable Authority Record

A §3.4 `DataLost` record is deleted only through the following steps. They serve two purposes: a broken record must not make its ID unusable forever, and while it is being removed an old and a new owner must never run the same ID at once. There is no operator tool, CLI, or operations HTTP endpoint for this (user decision 2026-12-15, #129).

1. **Isolate.** A Framework that confirms `DataLost` creates an isolation marker for that ID only if the record still has the raw version obtained from the provider raw read and the ID has no marker yet; both conditions are checked in one batch. A marker carries an isolation generation unique to `(object kind, ID, broken raw version)`. Another caller that sees the same raw version uses the existing isolation generation instead of creating a marker. The authority bytes stay unchanged while isolated. `DataLost` and isolation apply only to a record whose provider exact read succeeded and returned its bytes and raw version. When a provider reports damage to its own storage format or a transport failure as a Store failure (an unknown `formatTag` or a one-sided key in [etcd §3.2](07-location-store-etcd.en.md#32-metadata-format), an out-of-range expiry in [PostgreSQL](08-location-store-postgresql.en.md), and so on), that is not `DataLost`; it is not isolated and is handled by [§10](#10-when-a-store-response-isnt-received).
2. **Close execution rights.** For an isolated ID, every host permanently closes local admission tied to the ID's earlier incarnation and, through the existing gate, clears queued work and timers that have not started and completions that arrive late. Lookup, confirming creation or recovery, token rebinding, and settling or rolling back a relocation never bypass the isolation. An incarnation once closed is never reopened, and the same rule applies to retained rejoin in [§5.1](#51-retention-and-rejoining-after-a-short-outage) and to the startup of a new host.
3. **Record that each host let go.** A batch that changes the set of isolation markers also changes the domain's isolation revision. Owner lease claim and renew read the isolation revision **before the scan**, read the isolation list to the end, finish step 2, and then record a `(isolation generation, broken raw version, OwnerId, LeaseGeneration)` acknowledgment. The conditional write of claim and renew also checks that the isolation revision it read is unchanged. If the scan and acknowledgment of this round cannot be shown, that renew does not extend the deadline. An isolation revision conflict is not a loss of ownership; the host confirms it with an exact read and scans again. An acknowledgment that already exists is not written again. If the new acknowledgments together with the claim or renew write exceed the provider batch limit, the host first writes the acknowledgments in several batches, each conditioned on the same isolation revision, and then commits the claim or renew batch under that revision condition — these are acknowledgments by the same lease generation at the same revision, so this equals one batch. If not every acknowledgment is written, that renew does not extend the deadline.
4. **Delete.** Let `q` be the Store time at which the isolation marker committed. Marker bytes are fixed before the write, so the isolation batch writes `isolatedAtStoreMs` as `null` and then fills in the Store time returned by the commit response, conditioned on the marker's raw version. If the response was lost, `q` is the Store time of the first exact read of that marker (later than the real commit, so conservative). While `isolatedAtStoreMs` is `null`, step 3 acknowledgments proceed but nothing is deleted. The earliest deletion time is `q + renew interval + owner lease TTL`: by then every owner lease generation alive at `q` has either renewed with the step 3 acknowledgment or expired. A generation already expired before `q` has its admission closed under §5 and is not a holder, so no inventory of past generations is stored. A generation alive at `q` that expires before its first scan stops, without a renew, at the §5 admission limit (a margin ahead of expiry) before `q + owner lease TTL`; so if a complete scan after that time, reading the isolation list to the end, finds that every live lease left an acknowledgment, no separate invalidity observation or `3·margin` is proved for each such old token. After that time, the record is deleted only when every owner lease that could own the ID has left the step 3 acknowledgment, or, for a token that left none, when its invalidity was first observed as in [§6.1](#61-read-and-cas), `3·margin` has passed, and the final batch checks the invalidity again. The final batch checks the same isolation generation and raw version together with the index, admission space, membership, and relocation cleanup conditions, and commits the authority deletion and the end of the marker in that same batch. Only after that does creating the ID take the ordinary `Missing` path. The step-4 decision and final batch are separate work from claim and renew: the outcome of claim and renew is decided by steps 1–3 alone, and a Store error, delay or parse failure in step 4 does not count as a claim or renew failure; it is logged and retried at the next heartbeat. A cleanup input (the admission space charge and its target node, membership, relocation state) is used only when it is settled in one of these ways: (a) the canonical JSON is readable and the damage is only in `payload` (the `ZLAU` envelope), so the values of JSON fields that decode and validate on their own are used; or (b) even with unreadable JSON, both permanent generation counters of the ID (the `ObjectGeneration` and `AuthorityOwnerGeneration` issuing counters) are `Missing`, so the ID was never allocated and is deleted with no charge, and the final batch also checks that both counters are `Missing`. Admission space is a per-node total, so in any other case no charge is guessed and subtracted. If a cleanup input cannot be settled this way, or the outcome is unknown, the isolation stays (the Framework keeps surfacing that ID and Store key in logs and monitoring) and is re-checked through [§10](#10-when-a-store-response-isnt-received).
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
the whole page when the two numbers match. The provider doesn't build the whole list in
Lua memory at once, or expose a Redis `SCAN` cursor to the Framework.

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
computes the local deadline as defined in §5.** It doesn't compare against the time when
the descriptor page was read — the two reads observe different points in time, causing
implementations to judge the same lease differently.

A select-one operation using the same descriptor revision and the same owner token
(owner ID and lease generation) doesn't read the Store again. It only uses ready targets
whose deadline hasn't passed as candidates. **Because it doesn't read the Store,
select-one doesn't encounter a corrupted read result** — corruption has already been
checked when the candidate set is built.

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
does not remove its intent. This use is limited by §5.1's retained execution and §6.1's release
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
## 5. Execution Rights and Admission During a Store Outage

**Within §5.1's clock-progress and process-pause limits, the same object must not execute at two
owners concurrently.** During a short Store communication outage, bound Actor/Spot messaging and
Spot timers for objects already in steady `Ready` continue using their last confirmed state and routes. Location runtime owns the execution-right
decision, applied by the existing execution gate. Other modules must not add a separate
admission decision or transport connection state.

The ordinary new-work cutoff computed from Store response times is the
[local admission deadline](../00-foundation/02-glossary.en.md#deadline).
With the defaults below, it is at most 25 seconds after starting the last successful
renewal request. Retained execution during an outage and checks before release follow §5.1 and §6.1 together.

**Every host using a Location Store validates the following relationship at startup**,
regardless of the routing ID allocation method.

```text
max(renew interval, renew timeout) + renew timeout < owner lease TTL - owner lease fencing margin
```

| Setting (per host) | Default |
|---|---:|
| Renew interval | 5 seconds |
| Owner lease TTL | 30 seconds |
| Renew timeout | 3 seconds |
| Owner lease fencing margin | 5 seconds |

The defaults satisfy the startup constraint: `max(5, 3) + 3 = 8 < 30 - 5 = 25`.
They are chosen to tolerate the observed 5–9 seconds during Store node replacements such as
failover and pricing-plan changes.

Every value must be positive. Violating the relationship above is a startup error. The next renewal starts renew interval after the previous renewal started; if the previous renewal hasn't finished yet, it starts after that renewal finishes.
Automatic RID descriptor registration also uses the same host-run combination and
deadline.

The Framework computes remaining time from the `StoreNow` and `ExpiresAt` of a
successful register/read/renew result. Compute the deadline as
`request-start local monotonic + (ExpiresAt − StoreNow) − margin`. Use local monotonic times
before and after the Store request so response delay cannot extend the deadline. **A single owner-lease renewal
refreshes the host-wide local admission deadline. A per-object deadline can't extend this
time.**

Once the deadline passes or a mismatch between the current host-run combination and the Store
value is confirmed, ordinary new work in the following table is blocked. A confirmed mismatch
blocks even before the deadline. Bound
Actor/Spot messages and Spot timers continue only under §5.1's retained-execution conditions;
a confirmed mismatch stops them under §5.1's loss-of-execution-rights rule.
A mismatch between the current host-run combination and the Store value is distinct from
a new claim after normal expiry and does not itself grant retained objects execution rights.

| Blocked target |
|---|
| Descriptor publishing and automatic RID owner change |
| Starting Actor/Spot/Instance messages and timer callbacks |
| Work confirming factory/restore results in the Store |
| Relocation source/target state changes and capacity reservation |

Processing and cleanup of results from work already accepted into the local queue can
proceed within a separate deadline. But no new Store change is made with expired owner
eligibility.

**Temporarily closed versus permanently discarded.** While an object's execution is closed by the
blocking above or by Store recovery confirmation in §5.1, the Location runtime's execution policy
judges it temporarily closed, distinct from permanently discarded, and the existing execution gate
and admission apply that judgment.

- Unstarted work already accepted into the local queue, and timer ticks already in the queue, are
  held. When the gate of the same incarnation reopens they run once and are not recreated or resent.
- An operation that arrives while closed is not accepted into the queue and ends with `ShuttingDown`.
- A timer tick not yet queued is not queued; it is kept and delivered after reopening under the
  [Spot timer](../03-spot-actor/10-spot-timer.en.md) rules.
- Holding does not extend an operation's deadline or cancellation. If the deadline passes or the
  operation is cancelled while held, it ends once with that result and does not run when the gate
  reopens.
- `T` discard, loss of execution rights, and a confirmed different owner or incarnation are permanent
  discard. Held work and ticks are cleaned up under the §5.1 cleanup rules and the gate does not reopen.

The initial owner-lease claim at startup is a Store request like a renewal and
finishes within the renew timeout. If a timeout or provider error happens after the
request started, the Framework re-reads the same key to confirm the result, as in §10,
and that confirmation also stays within the same renew timeout. A host that has not
confirmed its lease by the renew timeout finishes startup as a host without a deadline:
it blocks every target above, keeps claiming at each renew interval, and once it holds
the lease computes the deadline and publishes descriptors as after a first renewal. A confirmed
descriptor publication is required for `Serving`: the host stays
[`Preparing`](05-host-relocation-flow.en.md#3-host-state-and-completion-results) until it confirms
the publication, and its move to `Serving` follows the readiness conditions in that section. If,
after the lease is held, a timeout or provider error leaves the publication result unknown, the
host confirms it again as in §10; if it still can't confirm it, the host finishes startup as
`Preparing` and retries the publication at each renew interval. A definite rejection because
another owner holds the row is a startup error. Waiting after an invalid-lease observation and `Conflict` for a valid lease
during Fixed RID reclaim follow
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

### 5.1 Retention and Rejoining After a Short Outage

The retention bound **`T = TTL + 2·margin`** is derived, not an independent setting. The default
example is `30 + 2·5 = 40 seconds`. Measure it by the owner's local monotonic clock from
starting the last successful lease-renewal request. Before the first renewal, use the start of
the successful initial claim request. Response delay or a new claim alone never extends the
previous outage's retention period. Store time determines lease expiry; each node measures
retention, discard, and release waits using its own local monotonic clock.

A domain includes every host that can read, release, or recreate global authority in the same
Location Store namespace, including hosts with different MeshNames, object clients, and hosts
that may restart or scale out. Store communication failure means a renew/read timeout or provider
error. Definitive Store responses such as `Conflict` or `Missing` are not communication failures
and do not enable retained execution. All hosts in the domain must use the same fencing margin.
A smaller releaser margin than the old owner's can make release precede the retention deadline,
breaking exclusivity. Domain-wide margin equality is an operational requirement; the Framework
does not validate it by exchanging settings through Store, descriptors, or wire. Different TTLs
across hosts do not affect release-wait safety, but identical TTLs are recommended for operational
simplicity. Derive the admission deadline under §5 and `T` from the formula above. Default examples
for TTL, margin, admission, and `T` are 30, 5, 25, and 40 seconds, with renew interval/timeout 5/3 seconds.

**Enable retention beyond the admission deadline only when every host in the domain supports
this section and §6.1's time-based release.** Use the startup-only Location option
`StoreOutageRetention` (bool, default `false`). Each host reads its own setting; do not propagate
it through Store, descriptors, or wire. When `false`, treat actual execution-retention `T` as the
admission deadline. Descriptor `objectCapabilities` describe placement by object kind/type,
not host protocol versions, and cannot establish support. Operators must verify support for the
0.33.0-or-later rules on every domain host before deploying identical retention configuration.
If any host lacks support or support is unverified, keep the option `false`. Hosts on 0.32 or
earlier release immediately on lease invalidity and cannot coexist with execution beyond the
admission deadline. Before a downgrade or adding an older host, disable retention and let all
existing `T` retention periods (default example: 40 seconds) end. Apply this decision only in
Location runtime's existing execution-right policy, without caller-side decisions. Disabling
retention does not shorten §6.1's release wait.

- Before the outage means before the host first observes a Store communication failure. Only
  objects confirmed steady `Ready` by successful Store CAS before that observation qualify.
  Once the token held before the outage is renewed without having expired, a later communication
  failure is a new outage, and this time is taken again from that failure. An object whose recovery
  validation did not finish in the earlier outage is not treated as validated: validate it at the
  next recovery, and reopen its gate, if the earlier outage closed it, only after that validation.
  Renewing a token obtained by a new claim does not extend the original `T` of an object whose
  token-replacement CAS has not finished.
  Before the admission deadline, use ordinary execution-right rules. After it, during Store
  communication failure, continue cached bound Actor/Spot messaging and Spot timers for objects
  that were steady `Ready` before the outage while below `T`. Mesh peer counts and connectivity
  are not execution-right conditions. This includes messaging between retained objects on the
  same node. Exclude new route lookups, object creation, factory/restore commits, new relocation,
  and capacity changes. In this state, when a new application call needs an excluded route lookup or
  object creation, the host that received the call ends it with `ShuttingDown` before submission. The
  host has stopped new admission, so the result is the same as in §5's temporary closure and does not
  become the `Unavailable` of a failed Store read. Operational queries follow
  [§7.4](#74-querying-the-current-location-from-operational-tools). Keep existing queues, timers, bindings, and delayed completions.
- Discard at `T` applies only until an outage that began with a Store communication failure ends.
  The outage ends once the lease is held again (a renewal of the same token or a new claim) and every
  retained object that was not discarded has been validated; if a new outage under the rule above
  begins first, that one replaces it. Outside an outage, passing the admission deadline is only the
  temporary closure of §5, and a successful renewal of the same token reopens it.
  At `T`, immediately record (latch) discard regardless of mesh state or whether any turn starts.
  Do not defer the decision until the next turn. The existing execution gate reads that record
  to block new execution of previous objects. Queued work and timers that have not started end with
  loss of execution rights (`NotFound`) without running their callbacks, and the progress of
  cleanup does not change that result. Clean queues, timers, bindings, and delayed completions,
  discard retained memory, and rejoin empty. Peer recovery or a successful new
  claim never reopens or restores discarded state. Detected Store rollback triggers the same
  cleanup regardless of `T`. This does not authorize deleting other owners' Store records or
  flushing the namespace. When a User Spot is discarded, the incoming Join attempts it accepted as
  target that are still before verified cutover end with this discard record under
  [Relocation flow §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover). The order of
  the discard record and cutover verification is settled once at the execution boundary owning that
  attempt, and this ending waits for neither cutover arrival nor a handler turn.
- A confirmed change to another owner/incarnation or loss of local execution rights stops new
  execution of the affected object regardless of mesh connectivity or `T`. Do not mutate the
  Store with an invalid token.
- Bind a User Spot incarnation and its local member Actors on that host only in the discard
  direction. When the Spot is discarded, discard its local members too. A discarded local member
  does not discard the Spot or other members; each follows its own retention and recovery
  confirmation. Reopen a local member's execution (its own gate for PerActor, its records under the
  shared Spot gate for SpotWide) only after its Spot's gate has reopened; the shared gate also blocks
  a discarded member's records through the discard record. Objects in relocation when the outage
  starts (both source and target) are outside this binding and outside §5.1 retention, and follow
  the failure table in Relocation flow §9 and §10 of this document. If the source remains owner
  after settlement, reopen its gate under the recovery rules below, and for a local member only after
  its Spot's gate reopens; if the Spot was discarded meanwhile, discard that member then and apply the
  cleanup rules. Even when settlement ends by source lease expiry, if the record still points at this
  host as owner, apply the same cleanup rules (release in the second case for an old invalid token). `Creating` and `Closing` objects follow §7 and their own lifecycle procedures.
  Member Actors on other hosts are outside this binding. Their respective owners
  own their authority and execution rights, so they follow the existing membership contract in
  [Spot/Actor membership §1 and §3](../03-spot-actor/05-spot-actor-membership.en.md#1-identity-and-authority)
  and §6.1's release conditions.
- On confirmed Store recovery, validate continuity and each retained object's authority,
  `ObjectGeneration`, `AuthorityOwnerGeneration`, owner token, node lifecycle, and that the
  object has not been discarded. If the admission deadline never passed during the outage,
  validate without closing the gate and discard only objects whose loss of execution rights is
  confirmed; if the deadline passes during validation, close the gate then. If the deadline
  passed during the outage, close the gate and then validate. With retention disabled that deadline
  is `T`, so discard instead of closing.
  If the existing token is still valid, renew that same token to refresh the admission deadline.
  Reopen a closed gate, without a token-replacement CAS, only after both that renewal and the object's
  validation have finished. Only normal expiry requires a new claim issuing a new `LeaseGeneration`
  and per-object token-replacement CAS. After a successful new claim, recompute the admission
  deadline as for the first renewal under §5, then republish the descriptor with the new
  `LeaseGeneration` under §4's Revision increment and §5's publication rules (`Renew` intent) before submitting per-object
  replacement CAS. Receive confirmation that publication has taken effect in the Store through
  the existing asynchronous continuation. Recheck an uncertain publication result under §10.
  Replacement CAS does not wait for publication confirmation, but gate reopening requires it.
  A definite republication rejection means loss of execution rights: do not recover, and apply
  the existing discard and cleanup rules.
  Reject renewal of expired tokens.
  Only for objects not discarded, replace with the currently valid new token when the same
  incarnation's old self-owned token and retained `StoreVersion`, `ObjectGeneration`, and
  `AuthorityOwnerGeneration` remain unchanged in the Store. Keep owner identity and node lifecycle.
  This is §6.1's `Preserve`, without changing other generations or capacity. Submit replacement
  CAS only if its request-start time plus renew timeout is at or before the original retention
  deadline `T`. Reopen each object's existing gate only when its own replacement CAS success and
  new descriptor publication in the Store are both confirmed before `T` (a local member also follows
  the binding rule above). Discard an object that lacks either confirmation within the original `T`
  or is already discarded; for a User Spot also discard its local members; then apply the
  post-discard authority cleanup rule below. If
  a response at or after `T` or §10's recheck reveals replacement success, follow the post-discard
  authority cleanup rule below. Never reconstruct `Missing`
  or another incarnation's or owner's records from local memory. Do not recreate or retransmit
  successful objects' pending messages, timers, bindings, or delayed completions. Keep binding
  identity and Session sequence. Late recovery also retains only objects whose new claim,
  descriptor publication confirmation, and own CAS finish within the original `T`.
  Refresh lease-fence copies under
  [Session binding §5](../04-session/02-session-actor-binding.en.md#5-bind-and-relay).
- For every discarded object, complete authority cleanup after Store recovery. The Location
  repository cleans objects one at a time. An Actor's cleanup batch handles that one Actor only and
  never combines another Actor's authority, capacity, or membership row. The batch includes, per the
  existing contract, the conditions §6.1 requires (authority `StoreVersion`, owner lease, descriptor,
  capacity), that Actor's lookup-index changes, and, for a member Actor, removal of its membership
  row. The Location repository alone decides cleanup eligibility under §6.1. For each object, apply
  one of the following based on a Store exact read.
  - If authority still has the same self-owned owner, node lifecycle, `ObjectGeneration`, and
    `AuthorityOwnerGeneration` and references the owner's currently valid lease token, perform
    §6.1's `Delete` conditional on the freshly read `StoreVersion`, whether the token was retained
    or replaced. This includes previously unconfirmed renewals confirmed later.
  - If authority is the same incarnation but references the owner's own old token that has become
    invalid, this cleanup starts §6.1's release without any application create call. It waits
    `3·margin` after first observing that token invalid, then checks authority `StoreVersion`,
    owner-lease invalidity, descriptor, and capacity as conditions of one batch and releases the
    authority and capacity. No new incarnation is created. Never `Delete` with an invalid token.
  - If authority changed to another owner or incarnation, or is `Missing`, cleanup for that
    object ends.
- Clean a discarded User Spot only after confirming cleanup of every discarded local member
  Actor. The Spot itself follows the three cases above. Spot cleanup starts only after every
  membership-adding operation the Spot accepted before discard (both incoming target Join attempts
  from other nodes and same-node Joins) has settled. Target Join attempts settle under the
  pre-cutover termination rule of
  [Relocation flow §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover) (including the
  discard record), Relocation flow §9, and §10 of this document. A same-node Join does not resubmit its
  transaction after the discard record and settles its result only through the §10 recheck. That
  confirmation arrives through the existing operation continuation, without waiting in a handler turn
  or adding a gate or queue. On either path, an Actor whose commit is confirmed has become a local
  member of that Spot, so apply the discard and cleanup rules above to it and confirm its row removal. Once the source is confirmed as owner, that attempt adds no row. Then, like §6.1 release,
  Spot cleanup reads the membership snapshot of that SpotId and `ObjectGeneration` to the end and
  submits the `Delete` or release batch only after confirming that no row remains. The batch conditions are those §6.1
  requires (authority `StoreVersion`, owner lease, descriptor, capacity). The discarded
  incarnation's gate is closed to new joins and accepted membership-adding operations settle before
  the snapshot, so no
  new row commits after the snapshot. A Store failure or an unfinished scan is never treated as empty membership.
  This keeps a live owner's Actor from pointing at a `Missing` Spot. While rows of members on other
  hosts remain, do not change the Spot authority and recheck at each existing renew interval. Those
  rows decrease only through that owner's leave/destroy, a §6.1 Actor release started by a create
  operation for that ActorId, or a §6.1 Spot release started by a create operation after this
  Spot's lease is also invalid. If a remote member whose owner ended remains and no create call
  arrives, this Spot record stays. The owner cleanup of §11 reclaims only records matching the
  shutting-down token, so a discarded record pointing at an old token can remain even after a normal
  shutdown; its release then follows a create operation meeting the conditions of §6.1. Discarding
  locally never deletes another owner's Actor or its row. This wait applies only to §5.1 cleanup and
  does not change §11. Meanwhile the Spot authority record stays,
  pointing at the discarded incarnation. The discarded incarnation's gate never reopens, and the
  discarded Spot's token is never replaced. A `GetOrCreate` that reads this record follows the
  `Ready` result of §7 when its owner lease is valid, and the invalid-lease results of §6.1 and §7
  when it is not. Each Actor batch has
  already removed its local member's row, so the local member count does not enter the Spot batch
  size.
- Recheck uncertain cleanup responses under §10. While the target record remains, recheck at each
  existing renew interval and resubmit the needed request. Finish cleanup on confirmed deletion
  or release, or a confirmed change to another owner or incarnation. Never reopen the discarded
  incarnation's gate or delete another owner's or incarnation's record.

**Owner lease reclaim by the same process.** When the host confirms that its owner lease expired
normally, the same process may request a new claim with the same `OwnerId`. This holds even when the host
is not recovering from a Store outage. After the new claim succeeds, descriptor republication, the
per-object token replacement CAS, gate reopening and discard follow the single recovery rule above.
Retained objects are those that were steady `Ready` before the host first observed a Store communication
failure, so after an expiry without an outage there is no replacement CAS target and the pre-expiry objects
are cleaned up under the existing discard and cleanup rule. If the reclaim path existed only for outage
recovery, the host would have no way to regain the owner role.

- **Ordinary new work is accepted only after the republication is confirmed.** After the new claim the
  host republishes the descriptor that records the new `LeaseGeneration` and does not accept the rest of
  the work in the §5 blocking table until it confirms that the publication is reflected in the Store.
  Opening admission on claim success alone would start work under the new token while other hosts still
  read the old descriptor.
- **Reclaim does not wait for old handlers and timers to finish.** On confirming normal expiry the host
  first closes the existing gates and fences and then requests the new claim. A callback that already
  started can run to completion within the limit below; the Store changes it makes carry the old token,
  so a CAS that validates the new token rejects them. Making completion a precondition of the claim would
  let one long-running callback block the whole host from rejoining.

A resumed process performs the same checks at the next turn gate. However, a monotonic clock that
stops during host suspend cannot reveal actual elapsed time. Nor can the gate prevent a process
paused for a long time inside a callback from resuming at the next instruction of that callback.
Blocking new turns does not guarantee completion of an already started callback. A normal callback
that runs longer than the margin and crosses `T` has the same limitation. This pause/resume
limitation also remains with lease/fencing in Orleans and Akka; the final defense is the Store CAS
check of token, generation, and version. Exclusivity of application side effects outside the Store
is not guaranteed. [Location Store §1](02-location-store-redis.en.md#1-scope-and-audience) owns clock
and suspend operational limits.

While the Store is unreachable, a host must not start a new relocation even before its local
admission deadline. In-flight relocations follow the failure table in
[Relocation flow §9](04-relocation-flow.en.md#9-timeout-failure-and-cancellation).
[Location Store §1](02-location-store-redis.en.md#1-scope-and-audience) owns the operational
continuity requirement; §6.1 owns release authorization.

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
| `Preserve` | Keeps the Active owner, ObjectGeneration, AuthorityOwnerGeneration, and capacity in use; changes only `StoreVersion` and Framework-internal data. During §5.1 retention recovery, only the lease token of the same owner and incarnation may change to the new token. Ordinary use requires no target information; relocation settlement may clear target information for the same `RelocationId`. |
| `NewOwner` | Changes an Active record to the target owner. Keeps ObjectGeneration and increments AuthorityOwnerGeneration. Moves the capacity the record uses from the source usage to the target usage in the same request. A single-object move has no relocation-specific capacity reservation ([§8.2](#82-which-node-is-owner-at-each-stage)). |
| `Delete` | Removes the Active record and lookup index, and decreases capacity in use in the same request. |
| `Reincarnate` | Changes an Active record under explicit Close into a new incarnation of the same owner. Issues a new ObjectGeneration and the first AuthorityOwnerGeneration, and keeps the owner, lease, and capacity in use. Used only in step 3 of [Spot address messaging §7](../03-spot-actor/06-spot-address-messaging.en.md#7-close-and-the-generation-boundary). |

Applying `Preserve`, `NewOwner`, `Reincarnate`, or `Delete` to a Reserved record is `Conflict` and
changes nothing. An Active owner change is only done via `NewOwner` or the final change of
a whole User Spot move. There's no separate create operation name.

The Framework puts the expected version, counter, record, and lookup-index changes into
one Store request. `Preserve`, `Reincarnate`, and `Delete` verify the current owner lease.
For §5.1 token replacement, verify the validity of the new owner lease being installed. `NewOwner`
verifies the first-read `StoreVersion`, the target lease, and the target's remaining capacity. On
success it keeps the record's object kind, stable type, and capacity bundle and updates source and
target usage in the same request. The creation transitions
(`Reserve`, `Commit`, `Abort`) verify both the target owner lease (owner ID and lease generation)
and the `StoreVersion` of the target MeshNode descriptor record as first read. The descriptor
condition carries the `descriptorLifecycleGeneration` CAS — the owner lease may stay the same when
a MeshNode lifecycle restarts within the same process. If the record
doesn't exist or the lease is stale, it's `Conflict` and nothing changes. If the target
information combination itself is invalid, it ends as a Framework-internal error before
calling the Store.

**Release and re-creation of another node's steady `Ready` record, and Fixed RID reclaim, use
elapsed time alone for the release wait.** Release of a reservation whose target lifecycle has
ended, described below, does not use this wait; check only its existing conditions. The releaser
records `t0` on its own local monotonic clock at the first Store exact-read observation that the
owner token recorded in authority is invalid: that token's owner lease record is `Missing`, has
a different `LeaseGeneration`, or is expired with `ExpiresAt ≤ StoreNow`. Apply the same rule to
each owner token when releasing User Spot members. Keep one `t0` per owner token (owner id and
`LeaseGeneration`). When releasing another authority record that names the same token, use the
`t0` already recorded for that token. The wait derives from the old owner lease becoming invalid
and does not depend on the record address. Do not reuse an observation for a different
authority token. If the authority record itself is `Missing`, there is no record to release;
apply §7's ordinary creation procedure without this wait.

Allow release CAS only after **`t0 + 3·margin`**. Derive the wait as
`T − TTL + margin = 3·margin` from the retention-enabled bound `T = TTL + 2·margin`. Disabling
retention and limiting execution `T` to the admission deadline does not shorten the release wait.
The default example is `3·5 = 15 seconds`. While waiting, return `Unavailable`. If the releaser
restarts and loses `t0`, observe invalidity again and restart the entire wait. Delaying release
is safe. Mesh queries, responses, and connectivity are not release conditions. Neither an
expired lease's `ExpiresAt` nor the owner's last-renewal time needs reconstruction.

On a common elapsed-time axis, Store application delay postpones release. Let `ε ≤ margin`
be the combined error from local-monotonic clock-rate differences and Store clock advance.
Release time is at least last successful renewal request start + old owner's TTL + 3·margin − ε,
which is no earlier than the old owner's discard bound: last successful renewal request start +
`T = TTL + 2·margin`. The default margin example is 5 seconds. This is not a comparison of
absolute values from different clocks; it applies within
[Location Store §1](02-location-store-redis.en.md#1-scope-and-audience)'s clock-progress and suspend
limits. Observing a different token also assumes the old token's normal TTL lifetime and Store
continuity; operations must not advance release by forcibly replacing or deleting tokens.

After server termination, recreation can become possible at last successful renewal request
start + TTL + 3·margin. The default example is 30 + 15 = 45 seconds; if termination occurs 0–5
seconds after that renewal, this is roughly 40–45 seconds after termination. Delayed observation
or a releaser restart can postpone it. Elapsed waiting time alone does not imply success: the
final CAS checks all authority-version, lease-invalidity, descriptor, and capacity conditions
below. The same authority token's lease must still be invalid at CAS. The recovering owner's
token-replacement CAS and the release CAS compete on the same `StoreVersion`.

**A reservation whose target lifecycle has ended is released.** If the target owner lease of a
`Reserved` record is missing, has a different `LeaseGeneration`, or has expired, or if the target
MeshNode descriptor record is missing or has a different `descriptorLifecycleGeneration`, that
reservation's target lifecycle has ended. The Framework then changes `Reserved → Missing` and
returns the pending capacity without the eligibility that created the reservation. The request
checks, as conditions together, the authority `StoreVersion` as first read, the state of the owner
lease record as read (version or absent), the state of the descriptor record as read, and the
capacity record. Capacity is the counter
keys of [Location Store §4.1](02-location-store-redis.en.md), which a reservation always creates, so a release whose
key is absent means Store data corruption (once the v11 capacity records have been moved to counter keys). There's one capacity record per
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
**A `Ready` Instance Spot that still has an activation recovery pointer counts as a steady `Ready` for
this release.** The same holds for "steady `Ready`" in other documents that refer to this release. An Actor's `Closing` is a state in which the destroy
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
A `Ready` that still has an activation recovery pointer can be released because, once the owner lease is
invalid and the release wait has passed, the old execution can no longer change the Store, and no
execution remains to take over the first message. After the release commits, the stored first message isn't run. The
releasing side deletes the payload that pointer referenced only after it confirms the commit. A payload
it fails to delete is removed when its retention ends. While the release isn't committed or its result
is unknown, the payload isn't deleted. The release checks, in
one batch, the same conditions as the reservation release above (authority `StoreVersion`, owner
lease state, descriptor state, and capacity record), removes the authority together with that
incarnation's membership, and returns the active capacity. If ended-owner members exist, the same
batch also conditions on each member Actor authority's `StoreVersion` and invalid owner lease, and
releases that Actor authority and its capacity the same way. A released member Actor becomes
`Missing`, and a later creation of the same ActorId starts a new incarnation. If this batch exceeds
the provider's single-batch bound, nothing is removed partially; nothing changes and `Unavailable`
is returned. Only after the release commits is a new
incarnation created from `Missing` — the previous incarnation's state, accepted operations, and
recovery information aren't carried over. Whether the kind and stable type match is checked before
the release decision (a different type keeps the existing `TypeMismatch`). If the owner lease is
valid, the existing result for the type and operation is returned. If the owner lease is invalid
and the release conditions aren't met, `Unavailable` is returned. Ordinary messages and `Find`
don't start this release. This release is a conditional repository batch, distinct from `Delete`,
which requires a valid owner lease. Besides create operations and a call that destroys an Actor in `Closing`, only the post-discard cleanup of
§5.1 starts this release, when the owner's own same-incarnation record points at its own old
invalid token. The conditions are the same, and no new incarnation is created.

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
[§8.2](#82-which-node-is-owner-at-each-stage). Relocation settlement uses this same `Preserve` operation. For a `SpotWide` unit, source `Preserve` and the target's whole-unit conditional batch both compare the `StoreVersion` of the Spot aggregate authority record and a successful request changes that version, so both cannot commit. For a single-row unit: if the source first commits it against the `StoreVersion` expected
by target `NewOwner`, owner and generation stay put while that version changes, so a late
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

The creation request's stored size is at most 1 MiB. Actor and User Spot requests are
stored in the Location Store's creation request record. They aren't stored in the
Relocation Store. The creation request record stores the request bytes as they are, not JSON
(the same way as the §8.3 participant mutation bytes). Its key follows the opaque record rule of
[§3.4](#34-how-different-languages-read-and-write-the-same-redis-record) with the logical key preimage
`creation-request\0{reservationId}` (`{reservationId}` is the `pendingCreation.reservationId` string as is); this is a
different rule from the `{prefix}` notation of the §8.3 aggregate keys. The reservation batch writes the creation request
record under a `Missing` condition: if the key already exists, the whole batch is a `Conflict` and nothing is written.
The reservation batch writes
it together with the authority record's `pendingCreation`, and the batch that removes
`pendingCreation` (commit, reject, abort, stale reclaim, owner removal) deletes it together. Its
lifetime is therefore that of `pendingCreation`, with no separate retention period.
For an Actor or User Spot it is deleted together with `pendingCreation` whatever the `requestContentReference` value is (even
unreadable or damaged).

```mermaid
sequenceDiagram
    participant S as Source
    participant L as Location Store
    participant T as Target

    S->>L: check the previous result and current location
    S->>L: secure target capacity and a Creating record
    L-->>S: return the creation generation and StoreVersion
    S->>T: request creation, specifying the secured record
    T->>L: check the record and target host run generation
    T->>T: run factory, initialization, and callback
    T->>L: record Ready or a failure result together with returning space
    T-->>S: return the final result
```

The target must be in `Serving` state, have registered the requested stable type, and
have a valid owner lease and remaining capacity. [Actor model §6.3](../03-spot-actor/04-actor-model.en.md#63-selecting-mesh-and-placement-target)
owns the Entry Spot condition for creating a new Actor. The Framework picks one candidate with
weight greater than 0.

The Location Store's `Reserve` records a `Creating` record together with the capacity to
use only when no record exists. It also issues `ObjectGeneration` and
`AuthorityOwnerGeneration` at this point. If it fails because target state or capacity
changed, that host run generation is excluded and a different candidate can be picked up
to the deadline. If a different request already created the record, the current record's
result is followed and a second factory isn't run.

Remote User Spot creation uses command 47; Actor creation uses command 49. The target
checks that the source's and target's host run generation, ID, type, first-secured
record, and `StoreVersion` all match.

| Callback result | Result also recorded in the Location Store |
|---|---|
| Approved | `Creating → Ready` and converts secured space to in-use. An Actor records `Created`. For a User Spot the `Ready` authority itself is the success record — a repeated creation request is answered `Created` when the authority is `Ready` and its ObjectGeneration equals the reserved one. |
| Application decline | Deletes `Creating`, returns the space, and records `Rejected`. |
| Exception | Deletes `Creating`, returns the space, and records a typed `Failed`. |
| Framework processing failure before the callback | Cancels the same creation record and returns the space. Doesn't create a final application result. |
| Cancellation while the callback runs (operation deadline, shutdown) | Same as the row above. Cancellation is not a creation result, so `Failed` is not recorded. |

If the reservation a creation request points to doesn't match the target's authority record (`pendingCreation` is absent or
`reservationId` differs), the factory doesn't run and the request ends with `Unavailable` — code `actorLocationStale` for an Actor,
`spotMoving` for a User Spot ([Framework error model §2](../00-foundation/07-framework-error-model.en.md#2-the-shared-errorkind)).
The reservation has already changed, which is a transient state.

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
| `Creating` of the same type | `AlreadyExists` | waits for the in-progress creation result. |
| `Closing` of the same type | `AlreadyExists` | For Actors and User Spots, follows the authority-change wait and subsequent steps in [Spot address messaging §3.2](../03-spot-actor/06-spot-address-messaging.en.md#32-convergence-of-concurrent-requests). When called in the turn that destroyed that Actor, it ends with the error in [Actor model §6.5](../03-spot-actor/04-actor-model.en.md#65-the-difference-between-create-and-getorcreate) before the Store is read. |
| A different Actor type | `TypeMismatch` | `TypeMismatch` |
| A different Spot kind or type | `TypeMismatch` | `TypeMismatch` |

If the deadline passes while waiting without the creation-completion condition being met,
it's [`DeadlineExceeded`](../00-foundation/02-glossary.en.md#deadlineexceeded). The next call re-reads
the Location Store.

Even if a response is lost, the same request's result must be re-checkable. The Framework
uses the source Node RID, source host run generation, and a 128-bit `OperationId` as the
request identifier. It first checks whether a stored result for the same identifier
exists before creation.

| Stored final result | Contract |
|---|---|
| Format | `creation-operation-terminal-v2` (a protobuf message, [07 §10](../02-channel-transport/07-service-wire-schema.en.md#10-durable-envelope)). Network correlation and reply route aren't stored. |
| Storage | One opaque record, `creation-terminal` in §3.4. No companion meta/payload key exists. |
| Size | At most 1,048,576 bytes. |
| Retention | Up to 5 minutes after the original deadline. Uses the Store time the provider returned. |
| Re-response | Only the same request can be read. The response is freshly built with the current connection's correlation and reply route. |

The Location Store handles the `Ready` change and final-result recording in one step. On
conflict, the stored result is re-read. **Cancellation, timeout, or response loss alone
isn't judged as creation failure.** The current record and stored result for the same `OperationId` are re-read to confirm the result; the original Create or GetOrCreate request is not submitted to another owner. Remote
creation only completes once it receives command 20's `Existing | Created | Rejected`,
the correct ref, and an optional application reply. After Create or GetOrCreate receives a `Rejected` terminal, the same operation is not resubmitted to another owner.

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
    participant B as Relocation Store
    participant L as Location Store

    S->>T: send creation info and the first message
    T->>B: store the first message so it can be recovered
    T->>L: secure a Creating record with itself as owner
    L-->>T: return the generation and StoreVersion
    T->>T: run factory and initialization
    T->>L: record Ready and the capacity in use
    T->>T: process the first message at the head of the queue
    T->>L: record processing completion and end use of recovery info
    T->>B: delete the stored data
```

The identifying information linking a request and reply to the same call is called
[reply correlation](../00-foundation/02-glossary.en.md#reply-correlation).

The creation info the source sends includes type, Mesh, target descriptor, SpotId, source
Node RID and host run generation, an optional source SpotId, operation ID, reply
correlation, deadline, command 39 information, and the first message. The source doesn't
pre-create an owner or generation.

The target checks the Location Store and the in-process Instance Spot list together. If
it's already the `Ready` owner of the same generation, it uses the existing queue. Only
when no record exists does it store the first message in the Relocation Store and secure
a `Creating` record together with capacity. If multiple targets try at the same time, only
the one that succeeds runs the factory.

Even after recording `Ready`, the stored data is kept until the first message's execution
completion is recorded. The Framework restores the first message to the head of the
queue before receiving new messages. Putting it on the queue alone doesn't delete the
stored data. Only after the handler-completion record is stored does it record the end of
use in the Location Store and delete the payload. The source doesn't resend the first
message.

This recovery info may remain only during the initial creation of a `Ready` Instance Spot.
It isn't used for Actor, other Spot kinds, `Creating`, `Closing`, `Relocating`, or host relocation.

| When the process terminated | Handling by the restarted Framework |
|---|---|
| After storing payload, before recording `Creating` | Data pointed to by no location record, so it's deleted once retention ends. |
| After recording `Creating`, before `Ready` | Follows the reservation release decision of [§6.1](#61-read-and-cas). |
| After `Ready`, before removing the activation recovery pointer | The restarted host is a different execution, so it doesn't take over the first message. The record becomes `Missing` after the [§6.1](#61-read-and-cas) release. The first message's handler may not have run, may have been cut off partway, or may already have finished; in no case is it run again. |

Resuming a restoration interrupted within the same execution lifecycle, while that authority's owner lease is
valid, is defined by
[Wire protocol §8](../02-channel-transport/06-wire-protocol.en.md#8-instance-spot-cold-activation-recovery).

A steady `Ready` authority with an invalid owner lease first requests the [§6.1](#61-read-and-cas) release, and
after the release commits, `Reserve`s from `Missing`. If an existing `Ready` authority points to
another valid owner, is `Creating`, or wasn't released, the receiving target follows the losing-`Reserve` result in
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
generation, and route. `RouteCacheMaxAge` defaults to 15 seconds and can't exceed the
last time the owner can accept new work. `Missing`, `Creating`, and Store errors aren't
cached. It's removed immediately on confirming a higher `StoreVersion` or owner lease
expiry. A runtime change to `RouteCacheMaxAge` applies only to new cache entries and does not extend an existing entry’s lifetime.
With the default 30-second lease TTL and 25-second ordinary admission cutoff, the cache bound
remains 15 seconds. Retained execution under §5.1 uses already confirmed bindings and local
authority; it neither refreshes expired cache entries nor replaces them with new routes.
A cache miss during a Store outage is not interpreted as `Missing`.

A message arriving at the previous owner right after a move can be delivered to the new
owner. This feature is called Message Follow, and its period, `MessageFollowDuration`,
defaults to 30 seconds. A value of 0 disables caching or delivery, respectively. Using both
features, the cache retention time must be at least 5 seconds shorter than the delivery
period. The defaults satisfy `15 <= 30 - 5`. The default examples of a 30-second Message Follow
duration and 40-second retention bound `T` govern relocation forwarding and outage memory retention,
respectively; neither extends the other. An invalid configuration is a configuration error. The Message Follow duration starts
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
        S->>S: refresh local admission deadline (§5)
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
            T->>T: refresh local admission deadline (§5)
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
aren't stored in either Store. Which Actor belongs to which User Spot is judged by the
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
([02 §4](02-location-store-redis.en.md#4-conditional-atomic-batch)).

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
([02 §4](02-location-store-redis.en.md#4-conditional-atomic-batch)).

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
(with `NotFound` or otherwise); it accepts it into the temporary queue from this section's first
paragraph and runs it in order when it opens application dispatch. A caller's first request sent
between the commit and the dispatch opening is therefore handled without failing. Reply delivery through the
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
MeshNode descriptor of the admitted peer that sent the request. The rule for choosing that
descriptor and the result when none is found are the same as for the Session owner identity
of a bind ([Session·Actor binding §4](../04-session/02-session-actor-binding.en.md#4-what-binding-connects-and-what-it-stores)).**
The owner that first accepts the request reads these values once at acceptance and records
them. A request handed over by relay or relocation keeps the recorded values and does not read
the Store again. Peer admission does not wait to read this descriptor from the Store.

**Each request's completion result is stored as one Location Store row.** The Relocation Store blob and the aggregate
fields on the authority (completion count, delivery-pending count, payload reference and checksum) aren't used.

**Row key and value.** The row's logical key is `$zlink/relocation-reply/<relocationId>/<ownerId>.<leaseGeneration>.<nodeRid>.<nodeGeneration>/<operationId>`.
Everything up to `<relocationId>/` is one relocation's prefix, and the prefix snapshot scan uses it including the trailing `/`.
Integers are decimal with no sign and no leading zeros, `nodeRid` is the RoutingId raw bytes in lowercase hex, and `operationId`
is the 32-character lowercase hex used by the §3.4 creation terminal key. The value is an [RFC 8785](https://www.rfc-editor.org/rfc/rfc8785)
canonical JSON object and follows the Location Store value limit (1 MiB, [Location Store Redis](02-location-store-redis.en.md)). Integers in the value (`formatVersion`, `replyRouteId`, `leaseGeneration`, `nodeGeneration`) are JSON strings in the same decimal form as the key; an integer value not in this form is `DataLost`.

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
[Location Store](02-location-store-redis.en.md) and
[Relocation Store](03-relocation-store-redis.en.md).

On a transient error or indeterminate response, the target resubmits its original `NewOwner` CAS (the §8.1 whole-unit batch for `SpotWide`) with the same expected source fence, `RelocationId`, and expected `StoreVersion`. The target sets no deadline or separate timeout on this resubmission. Resubmission ends on confirmed target commit with that `RelocationId`, a definitive `Conflict` that excludes this target commit, a confirmed source `Preserve`, or target lease expiry before commit confirmation. Confirmed target commit opens target dispatch; every other end discards staging. Dispatch stays closed until target commit is confirmed.

A standalone Actor target that discards its staging without a commit also resubmits, under this rule, the CAS that sets the relocation `phase` to `aborted` (§9.1); besides the ending conditions above, this resubmission also ends when that CAS is applied. A `Conflict` that leaves the expected `StoreVersion` unchanged doesn't exclude the target commit, so it is handled as an indeterminate response.

The source decides Restore validity (the deadline of the operation that started the relocation). At that time the source conditions §6.1's `Preserve` on the `StoreVersion` expected
by the target's `NewOwner` CAS. A confirmed source `Preserve` success proves the target's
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
Grace expiry does not change retained execution or admitted connections; grace only determines
the scope of connections to new targets.

This grace period doesn't extend the owner lease or relocation deadline. Section 5 alone
owns ordinary new-work blocking and retained execution of steady `Ready` objects. Objects
in relocation do not qualify for retained execution under §5.1. Once the Store connection
recovers, it re-checks owner information and the full descriptor list, then applies only
the needed connection changes.

A target missing from the first full list re-read after recovery doesn't lose its connection
intent right away, because a live owner may not have re-published its descriptor yet while
the Store was empty or its lease had expired. The intent is removed only when the target is
still absent from a full list re-read after the owner lease TTL
([§5](#5-blocking-a-previous-owners-new-work-when-the-store-connection-drops)) has passed since
recovery. A connect to a newly visible target is applied right after recovery.

If cancellation happens before starting a provider request, the Store may not be called
at all. If cancellation, timeout, or a provider error happens after starting the request,
whether the Store changed is unknown. In this case the Framework re-reads the same key
and expected `StoreVersion` to confirm the result, and only retries if needed.
When a MeshNode descriptor write is sent again and the stored record differs from the sent
descriptor only in its update time (`updatedAtEpochMs`), the earlier write already took effect, so the
write ends as `Stored` regardless of its intent (`NewClaim` or `Renew`).

A Relocation Store write must support being read or stored again using the same reference
the Framework fixed in advance. That recheck has no separate time limit and runs within the deadline of the operation that started the write. Confirming that the same bytes are stored ends it as a success. When the re-read finds nothing, the same bytes are stored again under the same reference. When the put returns `Conflict` or the re-read finds different bytes, it is treated as the same collision and the store starts again with a new reference. This proceeds within that operation's deadline, with no retry cap and no separate time limit. A payload the Location Store already points to that is missing or fails its checksum follows the `DataLost` handling below, not this rule. Payload not pointed to by the Location Store is deleted
after retention ends. If a provider keeps input bytes even after an async request finishes,
it must make a copy. Bytes returned as a success result must not change afterward.

**Payloads stored in the Relocation Store — the Instance Spot cold-activation record — are stored first and re-verified. Only afterward
does the Location Store CAS to point at that reference.** When replacing a payload,
the new payload is stored and verified first, then reference, checksum, and entry count
are changed together. On deletion, the Location Store first records the end of reference
use, then the payload is deleted. The two Stores don't need to be bundled in a
distributed transaction or 2PC, and can live on different Redis instances.

If the payload the Location Store points to is temporarily invisible, it's re-read only
a limited number of times, and the current location record is also re-checked. If the
payload is permanently missing or the checksum differs, it's `DataLost`. The runtime
records the error in the current location record. It doesn't roll back an already-changed
owner and membership to the source, or guess and use a different payload.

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
the transport. When a decision such as owner-lease loss or an outage deadline confirms a new discard after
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
Store SPI (`ReadAsync`/`WriteAsync`/`ScanAsync`) and the Relocation Store SPI
([03 §2](03-relocation-store-redis.en.md#2-public-spi-and-responsibility-boundary)), the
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
- After the admission deadline, block descriptor publication, new objects, and relocation changes.
  Permit only retained messages/timers during Store communication failure below `T`. When `T` arrives
  before the outage ends, latch discard even without a turn; peer recovery never reopens execution. Limit retention to the
  admission deadline in domains with unsupported hosts.
- A domain includes every host accessing global authority in the same namespace.
  `StoreOutageRetention` defaults to `false`; `T` is not an independent setting. Domain-wide
  margin equality is an operational prerequisite, not a Framework validation item. With the same
  margin, different host TTLs must not permit release before the old owner's `T`.
- A host whose owner lease expired normally without an outage claims again with the same `OwnerId` and
  republishes a descriptor with the new `LeaseGeneration`. Until that publication is reflected in the
  Store, new Actor and Spot creation and message admission are rejected, and the pre-expiry objects are
  cleaned up without reopening.
- A Store change that a callback running at reclaim time submits with the old token after it finishes is
  rejected, and the reclaim proceeds without waiting for that callback to finish.
- In an outage during which the admission deadline has not passed, a gate that was open accepts new
  operations while recovery is validated; if the deadline passes during validation, the gate closes then, or
  with retention disabled the objects are discarded.
- If, outside an outage, the admission deadline passes only because a renewal is late, objects are not discarded. After a successful renewal of the same token, held work runs once.
- If the Store is lost again after a successful renewal of the same token but before object
  validation finishes, objects whose gate is open keep executing until the `T` of the new outage,
  validated or not. Objects not yet validated are validated at the next recovery, and a gate closed in
  the earlier outage does not open before that.
- Recovery before expiry reopens the gate, if it was closed, with the same token after validation
  and renewal;
  replacement CAS is only for normal expiry. Its request start plus renew timeout must not
  exceed the original `T`. Losing the Store again after renewing the new token does not extend this
  `T`. A new claim recomputes the admission deadline. Gate reopening requires
  both replacement CAS success and new descriptor publication in the Store confirmed before the
  original `T`. Check existing discard and cleanup rules for delayed, uncertain, and definitely
  rejected publication. Success confirmed at or after `T` requires `Delete` of the record
  under §5.1's post-discard authority cleanup rule. Also cover same-token renew applied but
  response and recheck failed, discard at `T`, recovery before lease expiry, and continuing normal
  heartbeats: authority must be cleaned so a new incarnation can be created. Check §10 rechecks
  and cleanup termination for uncertain Delete responses. Also cover the combination where
  local member replacement CAS success is confirmed before `T`, Spot success is confirmed only
  after `T`, the batch including membership exceeds 2,048 keys, and heartbeats continue. No gate
  may reopen early because the Spot is unconfirmed; discard the Spot and its local members. When a
  Spot with a local member in relocation is discarded at `T`, that member is not cleaned until §9/§10
  settlement; after a confirmed target commit its cleanup ends, and after a source `Preserve` win it
  is discarded and cleaned. Also
  cover the combination where the Spot and only some members were replaced with the new token, the
  remaining members stay on the old token that became invalid, local members exceed 2,048 keys,
  heartbeats continue, and no Actor create call arrives; keep the confirmed Spot and members and
  discard only the unconfirmed members. In either case, among discarded members, valid-token
  members are cleaned by `Delete` and old-token members by release `3·margin` after first invalidity
  observation, each with its own row, and a discarded Spot's cleanup must then finish. In the second
  combination the retained Spot's and members' authority, rows, and bindings must stay. If another
  outage expires the owner lease while remote rows are pending and a new lease is claimed, the
  discarded Spot must not be restored, and while at least one remote member's owner lease stays
  valid its `GetOrCreate` must be `Unavailable` (when every member owner has ended, the §6.1
  creation checks apply). When an incoming Join accepted before discard commits its target CAS
  after discard, the Spot must be cleaned only after that Actor is cleaned as a local member, and an
  attempt whose source is confirmed as owner must add no row. For an attempt whose source process
  ended before sending cutover, the discard record must end the staging, and cleanup must proceed to
  the empty snapshot, Spot `Delete`, and creation of a new incarnation. When a same-node Join
  transaction was applied but its response was lost and the Spot is then discarded, the commit must be
  confirmed by the §10 recheck, that Actor cleaned as a local member, and then the Spot cleaned. An old cutover arriving after
  discard creates no row. When cutover verification precedes discard, the CAS result follows §10
  settlement to the end.
  A normal shutdown with the same token lets §11 reclaim the record; after claiming a new token,
  a shutdown must leave the old-token record. When a discarded Spot still has one member
  on another host, Spot cleanup must wait without change while the row remains after local member
  cleanup, and finish at the next renew interval after that member leaves. Each batch includes §6.1's required conditions and index changes, and a batch whose
  conditions changed must end in `Conflict` with no change. The same order must also finish when
  every replacement was applied. Keep existing membership and release
  conditions for members on other hosts. Same-token recovery before `T` keeps the existing
  object; never restore a discarded object.
- Release requires `3·margin` of local monotonic time (default example: 15 seconds) after first observing invalidity of the
  authority's owner token. Treat lease `Missing`, a different token, and expired records as invalid.
  Initial creation with authority itself `Missing` and release of reservations whose target
  lifecycle ended do not use this wait. Check final CAS conditions without mesh queries.
  A restarted releaser observes invalidity and waits again.
- Historical record generations and reordered concurrent issuance responses are not rollback.
  Only a smaller counter-current-value observation performed after the prior observation counts.
- Binding-fence refresh after lease replacement preserves identity/sequence and permits relay,
  seal, replacement, and close. Existing descriptor polling and Store exact reads progress fence
  copy refresh without new wire or retransmission. Descriptor republication after a new claim
  precedes per-object replacement CAS submission. Immediately after its own lease replacement,
  the Session owner accepts commands 42/51/54 carrying its immediately previous generation and
  refreshes the copy without a Store read under Session binding §5's same-binding conditions.
  Reject other lifecycles, bindings, and other generations. Actor owner values in command 42
  follow Session binding §8.3; command 51's source fence follows that document's existing §6
  decisions. Repeated creation calls keep the first invalidity-observation time for the same token.
- If the initial owner-lease claim has not confirmed a lease by the renew timeout,
  startup succeeds and the four targets above are blocked.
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
  lease expiry and the release wait. The interrupted first message isn't run again. Its stored
  payload is deleted, or, if the deletion fails, removed after its retention ends. When the same process loses its
  owner lease and obtains a new one, it doesn't continue the old authority, and the result is the same. While
  the owner lease is valid, no release happens.
- If the lease becomes invalid while the old execution's first handler is still running, the release wait
  passes, and a new incarnation of the same ID is created, then when the old handler finishes, the completion record the old execution writes to
  the Location Store is rejected, and the new incarnation's authority and stored first message
  remain unchanged.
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
- A target in one language can complete or abort a reservation secured in another, and no
  reservation record other than the authority record, the creation request record and the
  final-result record appears in the Store meanwhile.
- A `requestContentReference` other than `record-v1`, an absent creation request record, or
  record bytes whose length or SHA-256 differs from the authority record's values, doesn't run the factory and records the creation
  as failed; matching values run it.
- Commands 47/48 verify source and target run generation, `OperationId`, the creation
  record, `StoreVersion`, and object generation, and command 20's result is returned
  exactly once.
- The `Creating` record and securing/using/returning space are each handled as one Store
  request, and the same space info isn't duplicated in Framework-internal bytes.
- During the initial creation of an Instance Spot, the source doesn't pre-create an owner, only
  one target runs the factory, and the first message and recovery info are stored before
  `Ready` (§7.1).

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

**Location Cache And Completion Results**

- `Missing`, `Creating`, and Store errors aren't left in the location cache. The cache
  doesn't exceed the owner's new-work-acceptance deadline. Delivery through the previous
  owner is at most 8 hops, with no cap on the retained amount (§7.3).
- The target commit batch creates one result row per accepted request, the result CAS succeeds once per request, and
  delivery confirmation changes only on the original requester's answer or the end of the source lease. A second
  transition to a different terminal state and a CAS after the writer lease ended are rejected (§9.3).
- A reply over 1 MiB is stored as an `InternalFailure` failure reply, and a relocation whose accepted rows exceed the batch limit is aborted before target commit. When dispatch opens, `Completed` is recorded and the next `Relocate` isn't blocked even with `pending` rows left (§9.3).
- For a payload stored in the Relocation Store, its storage and verification are
  observed before the Location Store CAS, and the Location Store's ending of reference
  use is observed before payload deletion (§10).
- If a payload stored in the Relocation Store is permanently missing or its checksum
  differs, `DataLost` is observed. A checksum mismatch on a directly transmitted handoff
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
  Redis key from the same logical key preimage, and produce the same canonical JSON
  value. The authority's `objectGeneration` is observed as a value issued from the
  Store-wide monotonic sequence.
- Each language verifies with a conformance test that directly consumes the
  key-derivation vectors and value byte vectors the store record golden fixture defines,
  and fails explicitly on an unrecognized `recordVersion`.

Permit, queue, timer, Session handoff, and host final-result verification are defined by
[05 "17. Implementation And Contract-Test Verification Requirements"](05-host-relocation-flow.en.md#17-implementation-and-contract-test-verification-requirements).

---

[Location And Relocation Topic Table Of Contents](README.en.md) · [Spec Table Of Contents](../README.en.md) · [Next: 02. Location Store (Redis)](02-location-store-redis.en.md)
