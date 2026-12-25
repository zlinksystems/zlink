---
title: "Location Store Provider SPI and the Official Redis Implementation"
---

# Location Store Provider SPI and the Official Redis Implementation

[Location And Relocation topic index](README.en.md) · [Spec index](../README.en.md) · [Previous: 01. Location Runtime](01-location-runtime.en.md) · [Next: 03. Relocation Store (Redis)](03-relocation-store-redis.en.md)

> Defines the public SPI a provider must follow (conditional
> commit, page-bounded snapshot), and the key/byte format the official Redis
> implementation must follow for cross-language interoperability.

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

**This document carries two layers of contract together.** §2~§6 are the SPI
contract every provider implementing a Location Store — including a
non-Redis provider — must satisfy; if the code disagrees, the code is fixed.
§8~§9 are the implementation contract that fixes the Redis key layout and
data type the official Redis provider itself uses. Within §8~§9, the part
that Redis providers in different languages must be able to read from each
other — the counter-issuance key, and the opaque storage format for the seven
records — is a **MUST-level public contract**, and if the code disagrees, the
code is fixed; a non-Redis provider doesn't need to follow this part. The
storage format of the official etcd provider is owned by
[07. Location Store (etcd)](07-location-store-etcd.en.md), and that of the official PostgreSQL provider by
[08. Location and Relocation Store (PostgreSQL)](08-location-store-postgresql.en.md). The
rest — implementation detail the Redis provider chooses internally, such as
Lua script splitting or connection management — is called out explicitly at
the end of §9, and that part is updated in the document, not the code, if the
implementation changes.

**Operational requirement: the Location Store must not roll back.** AOF, synchronous replication,
or equivalent measures must preserve successful mutations and generation-counter continuity
across failover, pricing-plan changes, and Store node replacement. Configuration names alone
do not establish this guarantee. Operators must ensure that recovery or promotion loses no
successful writes and fences writes from the previous primary. Restoring the same namespace
from a backup that lacks writes made after the last successful mutation is also a rollback. A
Redis or Valkey deployment that combines asynchronous replication with automatic promotion
doesn't meet this requirement. The official providers that meet it are defined by
[07. Location Store (etcd)](07-location-store-etcd.en.md), replicated by consensus (Raft), and
[08. Location and Relocation Store (PostgreSQL)](08-location-store-postgresql.en.md), replicated synchronously. On detected rollback, the
Framework discards all local objects without retention and rejoins empty
([Location runtime §5.1](01-location-runtime.en.md#51-retention-and-rejoining-after-a-short-outage)).
A node detects rollback only when an observation of an issuing counter's current value,
known to have been performed after a previous observation of that same counter, is smaller.
Historical generations read from object records and reordered responses to concurrent issuance
requests are excluded. This detects only some rollbacks: it cannot detect rollback that stays at or above
the observed maximum, or rollback of an unobserved counter. Operators are responsible for
confirming restored Store continuity before the node rejoins empty after rollback.
A lease `Missing` caused by normal TTL expiry is not itself evidence of rollback. Do not compare
opaque `StoreVersion` values numerically or treat absence of observed rollback as proof of continuity.

**Clock and suspend operational limits.** Store time is used only to determine lease expiry.
The combined error from Store clock advance (including jumps during failover or promotion) and
each node's local-monotonic clock-rate differences must fit within the fencing margin
(default example: 5 seconds).
Each node measures retention, stopping, and release waits with its own local monotonic clock,
not Store-time differences. If monotonic time stops during host suspend, even the next turn gate
cannot determine actual elapsed time. Execution exclusivity does not cover such suspend or
resumption after a long pause inside a callback. Operators must account for these limits in
deployment and shutdown procedures. Exclusivity of side effects outside the Store requires
fencing at the application resource as well.

[Location runtime §5.1](01-location-runtime.en.md#51-retention-and-rejoining-after-a-short-outage)
owns domain-wide support verification and rolling-upgrade operational requirements for the
`StoreOutageRetention` option. Operators must not enable retained execution alongside
unsupported hosts.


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
per-lease, and per-change-stamp public methods or DTOs aren't added. Redis
commands, key layout, scripts, and private record encoding also aren't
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
Registration examples for both Stores are kept only in
[Location Runtime §2](01-location-runtime.en.md#2-roles-and-responsibilities--provider-vs-framework).

## 3. Key, Value, Version, and Clock

| Item | Contract |
|---|---|
| Key | Opaque UTF-8 `1..1024` bytes the framework issues. Compared byte-for-byte, case-sensitive — no normalization or case folding is applied. |
| Value | Bytes, at most 1 MiB. Unchanged after commit until that version is replaced or deleted. With no expiry, kept until explicit delete. |
| Version | Opaque UTF-8 `1..4096` bytes the provider issues. The framework doesn't interpret the value's size or internal makeup. |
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

The logical key of a capacity counter is `zlink:v12:capacity <mesh> <rid> <dimension> <state>`.
`<mesh>` is the MeshName's UTF-8 bytes, `<rid>` is the lowercase `routingIdHex` used by the descriptor key,
and `<state>` is `active` or `pending`. `<dimension>` is `actors`, `spots`, or
`spot-type <objectKind> <stableType>`, where `<objectKind>` is the allocation's `userSpot` or
`instanceSpot` ([Location runtime §3.3](01-location-runtime.en.md)) and `<stableType>` is its UTF-8 bytes.
All four languages and the [§8.1](#81-converting-from-v11-to-v12) conversion use this one key.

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

Cursor encoding, snapshot retention structure, and whether Redis `SCAN` is
used are provider implementation details — whatever the Redis provider
chooses is irrelevant to this contract (§9).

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
failure, but Redis command, key layout, or script information isn't exposed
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
call remains, the last lifetime keeper takes over that disposal. Preventing duplicate disposal when several Stores share a physical
connection is the provider implementation's responsibility.

This registration condition is an SPI contract independent of provider kind.
From here on, this document defines the key and data type the official
Redis provider actually uses to satisfy that contract.

## 8. Official Redis Provider — Counter Issuance

The official Redis extension package provides a `RedisLocationStore`
implementation matching each language's naming convention. Public options
are limited to the connection, key namespace, and operation timeout needed
to build the instance. The operation timeout defaults to 5 seconds in every language.

**The Redis key and data type described from this section through §9 are
not an internal implementation choice left to the provider — they are a
MUST-level public contract that lets official Redis providers in different
languages read the same record.** If the code disagrees, the code is fixed.
This contract applies only to the official Redis extension package; a
non-Redis provider, or a provider that uses Redis but isn't the official
extension, only needs to satisfy the SPI in §2~§6 and doesn't need to follow
this key format.

The following logical keys form one cross-language contract; they are not
provider versions or Redis implementation counters. Each counter issues an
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
| `zlink:v11:owner-counter` | `OwnerLeaseGeneration` (unchanged) |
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
- **Transition floor:** when the row is absent, the next value is not `1` but the value of
  `zlink:v12:generation-floor` (a bare decimal). The key is written once and never changed, so no value
  issued before the transition is issued again for the same ID. A new Store writes `1`; [§8.1](#81-converting-from-v11-to-v12)
  owns initializing it from a v11 Store.
- **Relocation:** an aggregate relocation issues one value per participant from that ID's
  `authority-owner-counter`. It does not hand out a global contiguous range.

Each value is bare UTF-8 canonical decimal: no sign, leading zero, JSON
envelope, or `recordVersion`. A missing row means the next value is `1`
for `owner-counter` and the transition floor below for a per-ID counter;
issuing `v` CAS-puts `v + 1`. Block issue of `n` is used only for
`owner-counter`: it issues `v..v+n-1` and puts `v+n`. The valid stored counter range is `1..2^63-1`; `0` is never stored or
issued. A row storing `2^63-1` is exhausted and returns the typed
`GenerationExhausted` result without changing either record or counter.
Therefore, the maximum issued value is `2^63-2`.

Per-ID counters follow the same rule: they are issued in the same batch as that ID's record.
**The counter mutation must be in the same conditional write batch as the
record it gates (one `EVAL`).** The provider mapping
`{prefix}:{zlink-location-v3}:opaque:{sha256hex(logicalKey)}` gives every
logical counter the same `{zlink-location-v3}` hash slot automatically.
Counter logical keys remain outside the `authority\0` and descriptor
scan-preimage prefixes.

**Operational clean break:** flush once per Store the physical opaque keys
computed as SHA-256 of these retired logical literals:
`zlink:v11:counter:object`, `zlink:v11:counter:authority-owner`,
`zlink:v11:authority:object-generation-counter`,
`zlink:v11:authority:owner-generation-counter`, and
`zlink:v11:authority-generations`. Recompute each physical key from its
literal with the mapping above; do not guess it from a record or scan
prefix.

### 8.1 Converting from v11 to v12

Per-ID counters (§8) and capacity counter keys ([§4.1](#41-capacity-counters)) can't coexist with the
v11 Store format. Every node sharing one Location Store uses the same format — stop all v11 nodes
before starting v12 nodes; nodes of the two formats never write the same Store at the same time.

Before any initialization that uses the Location Store, a node reads the `zlink:v12:format` key and
decides by its value. Every write to this Store comes after that decision.

| Value | Action |
|---|---|
| `single-store` | Start. |
| Absent | Run the conversion procedure below, then write `single-store`. An empty Store is this case. |
| `converted` | Framework 0.36 or earlier used this Store. Write nothing and stop with a startup configuration error. |
| Any other value | Write nothing and stop with a startup configuration error. |

The error for `converted` says what to do: `The Location Store was used by Framework 0.36 or earlier. Stop every
server, empty the store, and start again.` Some records that 0.36 wrote are not read by this version
([Location runtime §3.4](01-location-runtime.en.md#34-how-different-languages-read-and-write-the-same-redis-record)), so the Store is emptied instead of
converted. A node of 0.36 or earlier also stops at `single-store`, which it does not know, so the two versions
never use one Store together.

The conversion is complete when the `zlink:v12:format` key (value `single-store`) exists. Without that
key, a v12 node runs the following procedure in step 2 of
[MeshNode §6](../03-spot-actor/03-mesh-node.en.md#6-registration-and-startup-order), before any
initialization or recovery that uses the Location Store (Entry Spot issuance, startup release,
reservation, commit, or release). Every write in the procedure is a [§4](#4-conditional-atomic-batch)
conditional batch; if any condition is false, none of the batch applies. Running it from several
nodes at once, or rerunning it after an interruption, gives the same result.

0. If an unfinished v11 aggregate (an in-flight relocation record) remains, finish it with the v11 procedure
   before converting. If a record that can't be finished remains, don't convert; stop with a startup
   configuration error. Because every v11 node has stopped, the v11 staging retention (24 hours after
   staging) doesn't apply. Abort Staging and Prepared aggregates (for Prepared, return the target v11 capacity
   record's pending count in the same batch), and finish participant and inventory cleanup for Committed and
   Aborted aggregates before deleting their root. If any aggregate's target owner lease is still live, a v11 node
   may still be writing; change nothing and stop with a startup configuration error (starting again after that
   lease expires proceeds).
1. If `zlink:v12:generation-floor` is absent, Put the larger of `zlink:v11:object-counter` and
   `zlink:v11:authority-owner-counter` (or `1` when both are absent) under a `Missing` condition. On
   `Conflict` or a lost response, read the key again: use its value when it exists, otherwise retry.
2. For each remaining v11 MeshNode capacity record, one batch Puts its active and pending values into
   the §4.1 counter keys and Deletes the old record. Its conditions are `Value` on the old record (the
   bytes read) and `Missing` on every target counter key. On `Conflict` or a lost response, read that
   record and its counter keys again and decide as follows. If the old record is gone, this batch or another
   node's batch moved it, so the record is done. If the old record's bytes changed, retry with the new bytes.
   If the old record's bytes are unchanged and any target counter key exists, no writer can repair the state,
   because a normal batch changes both together. The node doesn't retry and stops with a startup
   configuration error. A counter whose value is `0` isn't Put (an absent key is `0`). Such a key isn't a "target counter key": the `Missing` conditions, the check for remaining counter keys and the §4 key limit count only the keys this batch Puts. The RID part of the old
   record's key is decoded to bytes and compared with both the raw RID bytes and the rendered string of each
   current descriptor: when exactly one descriptor matches, it maps to that RID's `routingIdHex`; when none
   does, to the `routingIdHex` of those bytes parsed literally as a RoutingId. The old record value is read in
   both the nested form and the flat form (fields named per dimension and state, such as `actorsActive`). If
   two or more match, or
   one batch would exceed the §4 key bound, the record isn't moved and startup stops with a configuration error.
3. When a scan finds no old capacity record left, Put `zlink:v12:format` under a `Missing` condition. On `Conflict`
   or a lost response, read the key again and decide by the table above. If a node of 0.36 or earlier wrote
   `converted` meanwhile, stop.

Until `zlink:v12:format` exists, no v12 node reserves, commits, or releases, so ordinary capacity changes
never touch a record that is being converted. The conversion isn't rolled back; going back to v11 uses a
new Store.

## 9. The Official Redis Provider — Opaque Storage Format

A [MeshNode](../00-foundation/02-glossary.en.md#meshnode) — a runtime node that
sends or receives messages — publishes a
[MeshNode descriptor](../00-foundation/02-glossary.en.md#meshnode-descriptor)
for automatic discovery so other nodes can find its identity and connection
information. That descriptor, an owner lease, a ClientServer server descriptor,
a fanout publisher descriptor, an authority record, a creation request record, and a creation terminal
must use the same opaque record representation regardless of language —
otherwise a record one language writes can't be read by another. These seven
records **must** follow
this storage scheme.

The Redis key is `{prefix}:{zlink-location-v3}:opaque:{sha256hex(preimage)}`,
where `{prefix}` is the key namespace the provider specifies at registration
and `preimage` is the per-record logical key preimage defined by
[Location Runtime §3.4](01-location-runtime.en.md#34-how-different-languages-read-and-write-the-same-redis-record)
(note — this `sha256hex(preimage)` uses different input than §8's
`sha256hex(logicalKey)`: the counter hashes the short literal logical key
as-is, while these seven records hash a preimage string built per record).

The braces around `{zlink-location-v3}` are a Redis Cluster hashtag —
because `Put` changes the record, sequence counter, and index together in
one script (§4), the whole domain must be pinned to a single hash slot for
that multi-key `EVAL` to stay atomic under Cluster; without the braces,
Cluster could scatter the keys across different slots and break that
atomicity.

The data structure is a Redis `ZSET`; each `Put` appends to the log with the
provider's monotonically increasing `INCR` counter as the score — the member
with the highest score is the current value. The member value is a cmsgpack
array holding `{originalKey, rawBytes(value), version, expiresAtMs,
tombstone}`, prefixed with a 1-byte format tag `0x01`. `rawBytes` carries the
original bytes as-is, without re-encoding to base64. The provider fails
explicitly on an unrecognized format tag rather than guessing how to read
the value.

`cmsgpack` means the standard MessagePack encoding Redis's Lua `cmsgpack`
library produces, and the array's five members use these MessagePack types —
pinned explicitly because a generic encoder's defaults (for example a `bin`
family for byte strings) don't match Lua `cmsgpack`'s output byte-for-byte.

| Member | MessagePack type |
|---|---|
| `originalKey` | `str` family (fixstr/str8/str16/str32 by length) — never `bin` |
| `rawBytes` | `str` family, same rule — Lua strings carry raw bytes without a separate binary type |
| `version` | `str` family — an opaque `StoreVersion` string, not a number |
| `expiresAtMs` | unsigned `int` family (positive fixint/uint8/uint16/uint32/uint64 by magnitude); `0` means no expiry |
| `tombstone` | `bool` (`0xc2` false / `0xc3` true) |

The outer array itself uses the `array` family (fixarray for 5 elements).

There's no backward-compatible path that reads state already stored in Redis
under the old key/value format and converts it to the new opaque record. A
deployment upgrading to this format is a **clean break** — existing Redis
state must be drained or its loss accepted, and a mix of format tags or
`recordVersion` values fails explicitly instead of silently picking one to
read.

The Location Store, and the
[Relocation Store](../00-foundation/02-glossary.en.md#relocation-store) that
keeps the activation envelope needed for cold activation and the reply
payload returned after relocation completes as opaque bytes, can use
different key namespaces on the same Redis deployment, or be physically
separated. Correctness doesn't
depend on connection sharing or a cross-store Redis transaction.

**This is the end of the MUST-level public contract.** Outside these seven
records and their opaque record representation, the following items are
implementation details the Redis provider chooses freely, and aren't part
of the public contract — if the document disagrees with the code, the
document is updated to match the code.

- Lua script and transaction-splitting method
- Connection lease, retry, and snapshot cursor implementation
- Change stamp and polling optimization

The Redis provider must also support §4's generic atomic batch and §5's
snapshot scan as-is. It doesn't expose an authority DTO or change-stamp
capability interface.

## 10. Verification Requirements

The following requirements are verified solely through the public surface:
the return values of the Location Store SPI's three operations and the
key/value bytes that the official Redis provider verifies with the store
record golden fixture. Each item maps to one test.

**SPI (Common to Every Provider)**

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
- The Redis provider's public declaration has no authority/reservation/
  aggregate DTO, script, or key-layout type.
- The Location Store and Relocation Store can each be registered and used
  on the same Redis or on separate Redis configurations.

**Official Redis Provider's Key/Byte Format**

- The seven records of §9 are verified by a conformance test that consumes
  the store record golden fixture's
  (`framework/runtime/wire/golden/store-record-v1.json`) key-derivation
  vectors (preimage → SHA-256 → full key string) as-is; the five records
  with a canonical JSON value also consume its value byte vectors (including
  tombstone and expired variants). The service wire `.proto` and the [durable envelope](../02-channel-transport/07-service-wire-schema.en.md#10-durable-envelope)
  (`creation-operation-terminal-v2`) own the creation terminal's value byte format. A creation request record's value is the request bytes as-is ([Location runtime §7](01-location-runtime.en.md)).
- An unrecognized format tag or `recordVersion` fails explicitly, and
  there's no backward-compatible path that reads the old key/value format
  and converts it to the new opaque record.
- Starting a v12 node against a Store that still holds a v11 MeshNode capacity record and already holds one
  of that record's target counter keys ends startup with a configuration error, and leaves the old record
  and the counter key unchanged.

---

[Location And Relocation topic index](README.en.md) · [Spec index](../README.en.md) · [Previous: 01. Location Runtime](01-location-runtime.en.md) · [Next: 03. Relocation Store (Redis)](03-relocation-store-redis.en.md)
