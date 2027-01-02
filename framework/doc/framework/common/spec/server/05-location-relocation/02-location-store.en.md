---
title: "Location Store Provider SPI"
---

# Location Store Provider SPI

[Location And Relocation topic index](README.en.md) · [Spec index](../README.en.md) · [Previous: 01. Location Runtime](01-location-runtime.en.md) · [Next: 04. Relocation Flow](04-relocation-flow.en.md)

> Defines the public SPI a provider must follow (conditional commit, page-bounded snapshot), and the keys
> and values of the generation counters the Framework issues through this SPI.

## 1. Scope and Audience

The [Location Store](../00-foundation/02-glossary.en.md#location-store) holds
the current owner and state of a
[Spot](../00-foundation/02-glossary.en.md#spot) — a logical target that
receives messages — and an Actor so multiple nodes can check them together.
This document defines the public SPI a developer implementing that provider
must follow. The provider stores opaque keys and bytes the
framework builds. Condition checks and changes across several keys apply as
one commit. A recovery snapshot is provided with a bounded page size.

The provider doesn't need to know the meaning of Actor/Spot authority, owner
lease, placement reservation, aggregate commit, or relocation phase. How the
framework uses this SPI to build that state, and the Store registration
conditions, are owned by [Location Runtime](01-location-runtime.en.md). This
document doesn't repeat that behavior.

The application doesn't call this SPI's operations directly. Only a provider
package implements the SPI, and the framework uses the registered instance.

**§2~§6 are the SPI contract every provider implementing a Location Store must satisfy, and §8 is the contract of the
counters the Framework keeps through this SPI.** If the code disagrees, the code is fixed. The storage format that lets
providers in different languages share one store is owned by that provider's document. The storage format of the official etcd
provider is in [07. Location Store (etcd)](07-location-store-etcd.en.md).

**Operational requirement: the Location Store must not roll back.** Successful mutations and generation-counter
continuity must be preserved across failover and Store node replacement. Configuration names alone
do not establish this guarantee. Operators must ensure that recovery or promotion loses no
successful writes and fences writes from the previous primary. Restoring the same namespace
from a backup that lacks writes made after the last successful mutation is also a rollback. A store that
combines asynchronous replication with automatic promotion doesn't meet this requirement. The official provider that
several processes share is [07. Location Store (etcd)](07-location-store-etcd.en.md), replicated by consensus (Raft).
The official provider for a single process is the [in-memory provider](#71-the-official-in-memory-provider). What it
stores disappears with the process, so it never returns to an earlier state. On detected rollback, the
Framework discards all local objects and rejoins empty
([Location runtime §5.1](01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin)).
A node detects rollback only when an observation of an issuing counter's current value,
known to have been performed after a previous observation of that same counter, is smaller.
Historical generations read from object records and reordered responses to concurrent issuance
requests are excluded. This detects only some rollbacks: it cannot detect rollback that stays at or above
the observed maximum, or rollback of an unobserved counter. Operators are responsible for
confirming restored Store continuity before the node rejoins empty after rollback.
A lease `Missing` caused by normal TTL expiry is not itself evidence of rollback. Do not compare
opaque `StoreVersion` values numerically or treat absence of observed rollback as proof of continuity.

**Clock operational limits.** Store time is used to determine lease expiry and for the release wait.
The combined error from Store clock advance (including jumps during failover or promotion) and
each node's local-monotonic clock-rate differences must fit within the fencing margin
(default example: 5 seconds). Store time should stop while the Store can't process requests. If a
Store lets its time advance during that period, then when it returns after being stopped longer than
the owner lease TTL, all objects that were running are lost.
When a host resumes from suspend, or resumes after a long pause inside a callback, the Framework
closes new turns and confirms the execution right
([Location runtime §5.1](01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin)), but it
can't block a callback that already started. Exclusivity of side effects outside the Store requires
fencing at the application resource as well.

## 2. Responsibilities of the Public SPI

The Location Store SPI only provides the following three operation groups.

| Operation group | Result the provider guarantees |
|---|---|
| Exact read | Returns the current bytes, provider version, optional expiry, and `StoreNow` for one opaque key, as a single observation. |
| Conditional atomic batch | Applies every mutation as one commit, only if every condition is true. |
| Snapshot scan | Continues reading a [snapshot](../00-foundation/02-glossary.en.md#snapshot) fixed at the first page, with a fixed page size and opaque cursor. |

The provider abstraction package boundary that the SPI type and interface
follow is defined by
[Location Runtime §2.1](01-location-runtime.en.md#21-provider-package-principles).
Per-descriptor, per-authority, per-reservation, per-capacity, per-aggregate,
per-lease, and per-change-stamp public methods or DTOs aren't added. The store's
commands, key layout, and private record encoding also aren't
exposed in the public SPI.

The following .NET excerpt shows the minimal shape of the common SPI. The
formal declaration is in the
[.NET per-language interface](../languages/dotnet/interfaces/08-authority-relocation.en.md).

```csharp
public interface IZLinkLocationStore
{
    ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default);

    ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default);

    ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default);
}
```

The formal shape in other languages follows the
[Java](../languages/java/interfaces/location-maintenance.en.md),
[Kotlin](../languages/kotlin/interfaces/location-maintenance.en.md),
[Node.js](../languages/node/interfaces/08-location-maintenance.en.md), and
[C++](../languages/cpp/interfaces/07-location-store.en.md) per-language interfaces.
The registration example is kept only in
[Location Runtime §2](01-location-runtime.en.md#2-roles-and-responsibilities--provider-vs-framework).

## 3. Key, Value, Version, and Clock

| Item | Contract |
|---|---|
| Key | Opaque UTF-8 `1..1024` bytes the framework issues. Compared byte-for-byte, case-sensitive — no normalization or case folding is applied. |
| Value | Bytes, at most 1 MiB. Unchanged after commit until that version is replaced or deleted. With no expiry, kept until explicit delete. |
| Version | Opaque UTF-8 `1..4096` bytes the provider issues. The framework doesn't interpret the value's size or internal makeup. A value issued once for a key is never issued again for that key, even after the key is deleted and created again, because release and cleanup rely on this value alone when they delete a record. When the Store is emptied or created again, it must also be configured so that values issued before do not appear again. [etcd §2](07-location-store-etcd.en.md) and [§7.1](#71-the-official-in-memory-provider) define how the official providers do this. |
| `StoreNow` | The provider wall clock that read, commit, and scan pages use as reference. TTL and expiry correctness only use this time. |
| Retention | The provider applies retention in whole milliseconds, rounding any sub-millisecond remainder up. A returned expiry is the expiration time calculated from the retention applied to the stored value. |

An exact read returns `Missing(StoreNow)` or
`Found(bytes, version, optional expiry, StoreNow)`. An expired value is
returned as `Missing`. The provider doesn't change bytes, or reuse them in a
different result buffer, while a consumer is using a read result.

Framework domain generation is different from provider version. The provider
doesn't interpret a domain counter or provide a separate generation API.

## 4. Conditional Atomic Batch

A write request consists of a condition set and a mutation set.

- `Missing(key)` is true only if the key doesn't exist or has expired.
- `Version(key, expected)` is true only if the key exists, hasn't expired,
  and its current version equals `expected`.
- `Value(key, expected)` is true only if the key exists, hasn't expired, and
  its current bytes equal `expected` byte for byte.
- `Put(key, bytes, optional retention)` issues a new opaque version.
- `Delete(key)` removes the key.

**The provider checks every condition first. Only if all are true does it
apply every mutation as one commit.** A different caller can't observe the
commit's intermediate state. If even one condition is false, it returns
`Conflict`, and mutation and version increments are zero. `Conflict` doesn't
return the failed condition or the current value.

### 4.1 Capacity counters

Aggregates that many callers add to and subtract from at once, such as capacity, are not gated with a
`Version` condition, because a `Version` condition makes creates of different objects conflict with
each other. Such values are stored as **bare decimal counter keys** (the §8 counter format: `0..2^63-1`
without sign or leading zero) and use only these two operations.

- `SumAtMost(keys, delta, limit)` condition: true only when the sum of the listed keys' current values
  (absent counts as `0`) plus `delta` is at most `limit`.
- `Add(key, delta)` mutation: adds `delta` (may be negative) to the key's value and puts it. If a result
  is below `0`, the whole batch ends as `Corrupt` with zero mutations. `Corrupt` differs from `Conflict`
  and means Store data corruption (the negative-release rule of
  [Location runtime §6.1](01-location-runtime.en.md)). The whole batch is also `Corrupt` when a key value
  these operations read isn't a canonical decimal (`0..2^63-1`) or an `Add` result exceeds `2^63-1`. The
  Framework ends `Corrupt` as `DataLost`. Only an exhausted §8 ID counter row (`2^63-1`) is
  `GenerationExhausted` rather than `Corrupt`.

A dimension whose limit is `0` (no limit, [Location runtime §3.3](01-location-runtime.en.md)) gets no
`SumAtMost`. The provider interprets only the keys these two operations name as numbers; every other key stays
opaque. `SumAtMost` and `Add` in one batch are evaluated and applied in one commit. A batch with `Add`
and no condition does not conflict with other callers' `Add`. A Store that only offers value-comparing
compares (the official etcd provider) reads, computes, and commits with a revision compare, and retries
inside the provider if another caller changed the same key in between — the retry is not visible to
the Framework as `Conflict`. Only a false `SumAtMost` is a `Conflict`.

When a reservation batch carrying a finite-limit `SumAtMost` ends in `Conflict`, the Framework decides in
this order. It first rereads that operation's authority conditions to confirm eligibility; if they changed,
the operation's existing `Conflict` handling applies. If eligibility is unchanged, it rechecks with a batch
that carries only the same `SumAtMost` conditions and no mutation. If that is false, the candidate MeshNode is
judged out of capacity and placement's existing exhaustion handling applies (diagnostic reason
`capacity_exceeded`); if true, the batch is rebuilt and resubmitted within the operation's deadline.

The Framework keeps MeshNode capacity as one counter key per Mesh name, RID, dimension (Actor total,
Spot total, per Spot kind and type) and state (`active`, `pending`). A reservation puts, per dimension,
`SumAtMost([active, pending], n, limit)` and `Add(pending, n)`; a commit puts `Add(pending, -n)` and
`Add(active, n)`; a release puts `Add(..., -n)` — each in the same batch as its authority change.
**Only the reservation checks the limit.** A commit or a relocation move transfers space already
reserved, so it does not fail if the limit was lowered in between.

The logical key of a capacity counter is `zlink:v12:capacity\0<mesh>\0<rid>\0<dimension>\0<state>`.
`<mesh>` is the MeshName's UTF-8 bytes, `<rid>` is the lowercase `routingIdHex` used by the descriptor key,
and `<state>` is `active` or `pending`. `<dimension>` is `actors`, `spots`, or
`spot-type\0<objectKind>\0<stableType>`, where `<objectKind>` is the allocation's `userSpot` or
`instanceSpot` ([Location runtime §3.3](01-location-runtime.en.md)) and `<stableType>` is its UTF-8 bytes.
All four languages use this one key.

The following bounds apply to a batch.

- The total unique keys appearing across conditions and mutations is at most
  2,048.
- An encoded request is at most 4 MiB.
- The same key isn't used twice within conditions or within mutations.
- `Applied` returns each `Put`'s opaque version and the single `StoreNow`
  observed at commit.

The entire User Spot participant set isn't put into a single batch. The
framework pre-stores immutable inventory chunks bounded to at most 1,024
entries per relocation-target-list page and 1 MiB encoded — this page bound
is a separate figure from the CAS batch's unique-key-total bound above, and
applies to a different target. The final batch only puts in small records
that must change together at publish time — aggregate authority, inventory
root/count/digest, and capacity counter.

So the total number of Actors that can belong to one User Spot isn't set by
the batch's 2,048-key limit. The provider doesn't interpret the meaning of
inventory chunk, participant, or aggregate.

## 5. Size-Bounded Snapshot Scan

Snapshot scan lets recovery and maintenance read framework records within
size bounds.

- Prefix is UTF-8 `0..1024` bytes and is compared byte-for-byte, case-sensitive,
  the same way as a key.
- The first page request has no cursor. The provider builds a bounded
  snapshot and returns an opaque cursor if there's a next page.
- The next page for the same cursor reads only the snapshot fixed by the
  first-page request.
- When the snapshot is fixed, the `StoreNow` of that observation is fixed with
  it. Every page returns this time as `StoreNow` and uses only this time for
  expiry decisions. The local clock of the host running the provider instance
  is not used in its place.
- Page limit is `1..1000`, and encoded page size is at most 4 MiB.
- Cursor is opaque UTF-8 `1..4096` bytes.
- If the snapshot no longer exists or the cursor is invalid, `Expired` is
  returned.

On receiving `Expired`, the framework discards the previous page result and
re-reads from the first page. Since a scan item is only a recovery candidate,
it's re-checked with an exact read and expected-version condition before
mutation.

Cursor encoding and the snapshot retention structure are provider implementation details.

## 6. Cancellation, Result Loss, and Errors

Cancellation before an operation starts blocks I/O and commit from starting.
If cancellation, timeout, or a transport error occurs after an operation
starts, whether it committed can be unclear. The provider doesn't assume
success or `Conflict` in this case. The framework must be able to reconstruct
the result via an exact read and expected version.

An input bound violation, and a caller error specifying the same key twice
within conditions or mutations, are per-language argument validation errors.
`Missing`, `Conflict`, and `Expired` are normal closed results. A
provider-specific failure must be classifiable by the framework as a Store
failure, but information about the store's commands or key layout isn't exposed
in the application public API.

Input bytes must not change until the async operation finishes. If the
provider needs to keep them afterward, it copies them. A success result's
bytes must stay stable while the consumer uses them.

For a call whose result the framework has stopped observing (the handoff of
[Host Relocation §14](05-host-relocation-flow.en.md#14-the-race-between-shutdown-and-relocate)),
the provider still keeps the input and call resources until the async operation finishes.
That completion starts no runtime callback and no follow-up Store call.

## 7. Registration and Provider Instance Lifetime

The provider instance's registration conditions and the framework root's
ownership follow
[Location Runtime §2](01-location-runtime.en.md#2-roles-and-responsibilities--provider-vs-framework).
In a configuration where the framework owns instance lifetime, it's disposed
exactly once after every runtime and background operation using the Store, and
every provider call that Shutdown handed to a lifetime keeper, finishes. If a handed-over
call remains, the last lifetime keeper takes over that disposal. When several instances share a physical
connection, the provider implementation is responsible for preventing duplicate cleanup.

### 7.1 The Official In-Memory Provider

This is the official provider for a server that runs every role, such as connections, rooms, and APIs, in one
process. The base Framework package provides it. It has no settings and needs no external program. It satisfies the
contract of §2~§6 exactly as any other provider does, so the framework behaves the same.

| Item | Contract |
|---|---|
| Scope | Records exist only inside the instance. They aren't shared with another instance or another process. |
| Lifetime | What it stores disappears with the process. The new Store of a restarted process holds only the two first-generation keys below. |
| Version | When the instance is built, it generates 16 bytes of cryptographic randomness and prefixes them to every version. The total length stays within the limit of [§3](#3-key-value-version-and-clock). A version issued before a restart therefore never appears again after it. |
| Store time | The system clock time when the instance was built, plus the time that has passed since then on the monotonic clock. Changing the system clock while running doesn't change the remaining lease time. |
| First generation | When the instance is built, it writes `zlink:v12:generation-floor` and `zlink:v11:owner-counter` ([§8](#8-generation-counters)) with the Store time at that moment (Unix epoch milliseconds), without expiration. If that time is less than 1, it writes 1. This keeps an ActorRef or SpotRef received before a restart from referring to a new object created with the same ID. |
| Expired records | A record that is never read again is also removed from memory after it expires. A scan snapshot that wasn't read to the end can still be continued for at least one minute after its first page is returned, and is removed after that. The cursor of a removed snapshot returns `Expired`. Exactly when the removal happens after that minute or after the expiration time isn't part of the contract. An expired record is `Missing` even before it is removed. |

The first generation is higher than an earlier value only if the system clock time (in milliseconds) when the new
instance is built is greater than that value. There's no such guarantee if the system clock moved back, if the new
instance is built within the same millisecond, or if the earlier instance kept issuing values faster than one per
millisecond.

**Don't use this provider when several processes must find each other.** Two processes that each register this
provider don't see each other's descriptors or objects, and each creates its own object for the same ID. The
framework can't detect this layout. There is also no other process to move to, so objects can't be moved to another
server for maintenance.

## 8. Generation Counters

The following logical keys form one cross-language contract. The Framework creates them and reads and writes them through the
SPI; they are neither provider versions nor internal counters of the store. Each counter issues an
[OwnerLeaseGeneration](../00-foundation/02-glossary.en.md#owner-lease-generation)
value, which distinguishes the host process lifecycle the current owner
belongs to, an
[ObjectGeneration](../00-foundation/02-glossary.en.md#objectgeneration)
value, which distinguishes different logical incarnations of the same Actor
or Spot identity, or an
[AuthorityOwnerGeneration](../00-foundation/02-glossary.en.md#authority-owner-generation)
value, which marks the order in which the authority owner changed within
the same object incarnation.

| Logical key | Issued value |
|---|---|
| `zlink:v11:owner-counter` | `OwnerLeaseGeneration` |
| `zlink:v12:object-counter\0<kind>\0<id>` | `ObjectGeneration` of that Actor or Spot ID |
| `zlink:v12:authority-owner-counter\0<kind>\0<id>` | `AuthorityOwnerGeneration` of that Actor or Spot ID |

`<kind>` is `actor` or `spot`, and `<id>` is the UTF-8 bytes of the public ActorId or SpotId.
**There is one `ObjectGeneration` counter and one `AuthorityOwnerGeneration` counter per ID.** The two
values only order incarnations and owners within one ID; no rule compares values of different IDs to
decide execution. Creates and commits of different objects therefore do not conflict on a counter
condition.

- **Retention:** a per-ID counter row is not removed on object deletion, authority cleanup, or retention
  expiry. A caller's ActorRef or SpotRef has no lifetime bound ([Location runtime §7.1](01-location-runtime.en.md)),
  so if the row disappeared and the same ID received a lower value again, an old ref's control could
  reach the new incarnation. Storage grows with the number of IDs issued.
- **Starting value:** when the row is absent, the next value is the value of `zlink:v12:generation-floor` (a bare decimal). Only
  whoever initializes the Store can write this key, and once written it does not change. Writing it is optional; when it is absent, it
  counts as `1`.
- **Relocation:** an aggregate relocation issues one value per participant from that ID's
  `authority-owner-counter`. It does not hand out a global contiguous range.

Each value is bare UTF-8 canonical decimal: no sign, leading zero, JSON
envelope, or `recordVersion`. A missing row means the next value is `1`
for `owner-counter` and the starting value above for a per-ID counter;
issuing `v` CAS-puts `v + 1`. Block issue of `n` is used only for
`owner-counter`: it issues `v..v+n-1` and puts `v+n`. The valid stored counter range is `1..2^63-1`; `0` is never stored or
issued. A row storing `2^63-1` is exhausted and returns the typed
`GenerationExhausted` result without changing either record or counter.
Therefore, the maximum issued value is `2^63-2`.

**The counter mutation must be in the same conditional write batch as the record it gates.** Per-ID counters follow the same rule:
they are issued in the same batch as that ID's record. Counter logical keys remain outside the `authority\0` and descriptor
scan-preimage prefixes.

The Framework neither reads nor converts a Store that Framework 0.36 or earlier used. Empty it before use ([§8.2](#82-store-format)).

### 8.1 Store ID

The Store ID is a random value that identifies one Location Store namespace. The Framework creates it and reads
and writes it through the SPI, and the provider does not interpret it.
[Location runtime §5.1](01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin) defines its use.

| Logical key | Value |
|---|---|
| `store-id` | 16 bytes from a cryptographic random source. No expiry is set. |

- **Creation:** the Store ID is created only after the format in [§8.2](#82-store-format) is decided. Only a process that has no remembered Store ID does a `Put`, with the condition
  `Missing(store-id)`. Even if several hosts start at the same time, only one succeeds. A host that fails
  reads again and uses that value.
- **It does not change.** A value created once is not modified or deleted. A length other than 16 bytes is
  Store data corruption.
- **Conditions use `Value`.** The provider issues `Version`, so a store created again without meeting the
  configuration requirement of §3 can issue the same version. This condition, which detects that the Store changed,
  does not depend on that requirement.
- A Store restored from an old copy has the same Store ID, so this value can't detect it. The rollback
  detection of §1 applies.

### 8.2 Store format

Every node sharing one Location Store uses the same store format. Before any initialization that uses the Location
Store, a node reads the `zlink:v12:format` key and decides by its value. Every write to this Store comes after that
decision.

| Value | Action |
|---|---|
| `single-store` | Start. |
| Absent | Settle the Store ID first ([§8.1](#81-store-id)), then Put `single-store` and start. The conditions are `Missing` on this key and `Value` on the remembered Store ID. On `Conflict` or a lost response, read this key and the Store ID again. If the Store ID is the remembered one, decide by this table. If it differs or is absent, follow the case of a changed Store in [Location runtime §5.1](01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin). |
| `converted` | Framework 0.36 or earlier used this Store. Write nothing and stop with a startup configuration error. |
| Any other value | Write nothing and stop with a startup configuration error. |

The error for `converted` says what to do: `The Location Store was used by Framework 0.36 or earlier. Stop every
server, empty the store, and start again.` Some records that 0.36 wrote are not read by this version
([Location runtime §3.4](01-location-runtime.en.md#34-how-different-languages-read-and-write-the-same-record)), so the Store is emptied instead of
converted. A node of 0.36 or earlier also stops when it reads `single-store`, which it does not know. But when
both versions start at the same time on an empty Store, a Java or Kotlin node of 0.36 can lose the write of this key, not
check the value again, and run together with this version. So stop every node of 0.36 or earlier before starting this
version.

## 9. Verification Requirements

The following requirements are verified solely through the public surface: the return values of the Location Store SPI's three
operations. Each item maps to one test.

- An exact read returns bytes, version, optional expiry, and `StoreNow` as one
  observation.
- An expired value is `Missing` by the provider clock, and a durable value is
  kept until explicit delete.
- If one condition fails, every mutation and version increment is zero.
- A `Version` condition on an expired key, using the version read earlier, is
  `Conflict`, and the mutation is zero.
- `Value` stays true when a `Put` of the same bytes changes the version and
  expiry, and is false when the bytes change or the key is deleted or expires;
  the batch mutation is then zero.
- Up to 2,048 unique keys and a 4 MiB encoded request apply as one atomic
  commit.
- Scan pages use the same snapshot, and `Expired` is returned if the
  snapshot or cursor is invalid.
- Every page of the same snapshot returns the same `StoreNow` as the first
  page, and an item whose expiry passes after the first page still appears in
  that snapshot's pages. The result is the same even if the provider host's
  local clock is set differently from the Store time.
- The cursor round-trips opaquely up to 4,096 bytes, and pages respect the
  1,000-item/4 MiB bound.
- After cancellation or result loss, whether it committed can be
  reconstructed via an exact read and version.
- The provider's public declaration has no authority/reservation/aggregate DTO or key-layout type.
- When several hosts start at the same time on a Store that has no Store ID, only one value remains and all of
  them use it.
- In a Store without `zlink:v12:generation-floor`, the `ObjectGeneration` of the first object is `1`. With it, it is that value.
- When the same key is `Put` in two instances of the in-memory provider in turn, the two versions differ, and a record
  written in one is `Missing` in the other.
- When the system clock is moved forward or back while the in-memory provider is in use, `StoreNow` grows only by the
  time that passed, and a record that hasn't expired stays `Found`.
- When a new instance of the in-memory provider is built at a system clock time (in milliseconds) greater than the
  `ObjectGeneration` an earlier instance issued, the first object created with the same ID gets a higher
  `ObjectGeneration` than that value.
- A `Scan` of a new instance of the in-memory provider returns only the two first-generation keys. If the system clock
  is before the Unix epoch, both values are `1`.

---

[Location And Relocation topic index](README.en.md) · [Spec index](../README.en.md) · [Previous: 01. Location Runtime](01-location-runtime.en.md) · [Next: 04. Relocation Flow](04-relocation-flow.en.md)
