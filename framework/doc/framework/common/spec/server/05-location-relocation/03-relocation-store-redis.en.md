---
title: "Relocation Store Provider SPI and the Official Redis Implementation"
---

# Relocation Store Provider SPI and the Official Redis Implementation

[Location And Relocation Topic Table Of Contents](README.en.md) · [Spec Table Of Contents](../README.en.md) · [Previous: 02. Location Store (Redis)](02-location-store-redis.en.md) · [Next: 04. Complete Actor And Spot Relocation Flow](04-relocation-flow.en.md)

> Defines the public provider interface (SPI) of the Relocation Store — which holds the byte
> payload needed for the Instance Spot cold-activation record — and the key format and data type the official Redis
> implementation must follow for cross-language interoperability.

## 1. The Contract This Document Fixes

The node currently responsible for running a [Spot](../00-foundation/02-glossary.en.md#spot) — a logical
instance with an address and state — is called the [owner](../00-foundation/02-glossary.en.md#owner). The store
that holds this owner and lifecycle state and coordinates creation authority is the
[Location Store](../00-foundation/02-glossary.en.md#location-store). The Relocation Store doesn't manage this
authority — it only holds, by reference, the payload before it's published to the Location Store
and the payload that's already published. The order in which the two Stores are linked to carry
out recovery is defined by [Location Runtime](01-location-runtime.en.md).

This document defines the public provider interface of the
[Relocation Store](../00-foundation/02-glossary.en.md#relocation-store), which holds the
byte payload needed for the Instance Spot cold-activation record. An interface the Framework calls and an external provider
implements, like this one, is called an SPI. A provider developer must use the reference the
Framework issued, unchanged, as the key to store the payload, and must use that same reference to
read the payload, extend its retention period, and delete it.

The Actor/Spot relocation handoff payload — application state, the unexecuted queue, and timers —
doesn't pass through this provider. The source sends it to the target directly over a mesh
connection, and its delivery and verification rules are defined by
[Complete Actor And Spot Relocation Flow](04-relocation-flow.en.md).

The application doesn't call this SPI directly. A provider package implements the SPI, and the
Framework uses the registered provider instance.

The provider doesn't interpret the business meaning of the bytes it stores. It stores, as
uninterpreted bytes, the [activation envelope](../00-foundation/02-glossary.en.md#activation-envelope) bundling
the first application message and creation information. Results of requests that finish after
relocation are Location Store rows, not this provider
([Location runtime §9.3](01-location-runtime.en.md#93-handling-a-request-that-finished-after-the-source-changed)). The execution
procedure for [cold activation](../00-foundation/02-glossary.en.md#cold-activation) — which creates a new
instance and prepares it to process the first message when an
[Instance Spot](../00-foundation/02-glossary.en.md#entry-user-instance-spot) that could be created
on demand in response to that first message isn't yet running — and the procedure for Actor Join
are also outside this document's scope.

**This document also carries the same two layers as
[02 §1](02-location-store-redis.en.md#1-scope-and-audience).** §2–§6 are the SPI contract every
provider implementing the Relocation Store must follow, and §8 is the implementation contract
that fixes the Redis key and data type the official Redis provider uses. In §8, the key format
that official Redis providers in different languages must be able to read from each other (as §2
already previews) is a MUST-level public contract; the rest of the internal Redis implementation
is separated out at the end of §8.

## 2. Public SPI and Responsibility Boundary

The Relocation Store SPI provides only the following four operations, and these are the
provider's responsibilities.

| Operation | Result the provider guarantees |
|---|---|
| `Put` | Stores the immutable payload at the Framework-issued reference, or confirms it's byte-identical to an already-stored payload. |
| `Read` | Returns the immutable payload at the specified reference together with its expiry time and the provider's current time. |
| `Renew` | Recomputes the retention period based on the provider clock. |
| `Delete` | Removes the specified reference. Succeeds even if the reference doesn't exist. |

Millisecond conversion of retention follows [Location Store §3](02-location-store-redis.en.md#3-key-value-version-and-clock).

The provider abstraction package boundary that the SPI type and interface follow is defined by
[Location Runtime §2.1](01-location-runtime.en.md#21-package-principles-shared-by-the-two-spis).

A separate public method or DTO isn't added per relocation phase, manifest, participant, replay
cursor, or completion. No operation for querying Actor/Spot move history is added either — move
observation is handled by [Runtime Metrics](../06-observability/02-runtime-metrics.en.md) and
[Message Flow Tracing](../06-observability/03-message-flow-tracing.en.md). This SPI's operation
types and DTOs are exactly as abstract as defined here — chunk storage structure and scripts
aren't exposed in the SPI. The Redis key layout and data type the official Redis provider uses are
themselves part of the public contract that §8 fixes at the MUST level, because official Redis providers in
different languages must be able to read a payload another language's provider stored under the
same reference.

The following .NET excerpt shows the minimal shape of the common SPI. The formal declaration is in
the [.NET per-language interface](../languages/dotnet/interfaces/08-authority-relocation.en.md).

```csharp
public interface IZLinkRelocationStore
{
    // stores the payload without changing the Framework-created reference.
    ValueTask<ZLinkBlobPutResult> PutAsync(
        ZLinkBlobReference reference,
        ReadOnlyMemory<byte> payload,
        TimeSpan retention,
        CancellationToken cancellationToken = default);

    // reads the same reference's payload together with provider-based expiry information.
    ValueTask<ZLinkBlobReadResult> ReadAsync(
        ZLinkBlobReference reference,
        CancellationToken cancellationToken = default);

    // only extends the expiry time based on the provider clock, without changing the payload.
    ValueTask<ZLinkBlobRenewResult> RenewAsync(
        ZLinkBlobReference reference,
        TimeSpan retention,
        CancellationToken cancellationToken = default);

    // succeeds even if the reference doesn't exist, so it can be safely called again.
    ValueTask DeleteAsync(
        ZLinkBlobReference reference,
        CancellationToken cancellationToken = default);
}
```

The formal declaration for other languages follows the
[Java](../languages/java/interfaces/location-maintenance.en.md),
[Kotlin](../languages/kotlin/interfaces/location-maintenance.en.md),
[Node.js](../languages/node/interfaces/08-location-maintenance.en.md), and
[C++](../languages/cpp/interfaces/07-location-store.en.md) per-language interfaces. A registration
example for both Stores is kept only in
[Location Runtime §2](01-location-runtime.en.md#2-roles-and-responsibilities--provider-vs-framework).

## 3. Reference and Storage Size

The only values the provider needs to interpret are reference, payload, and retention.

| Item | Contract |
|---|---|
| Reference | Opaque UTF-8 `1..4096` bytes the Framework issues before `Put`. The whole value is compared exactly and case-sensitively. |
| Application data chunk | At most 64 MiB, measured in application bytes before the Framework splits it. |
| Redis-encoded blob | The provider input combining the data chunk and the immutable envelope the Framework attaches. The official Redis provider's maximum size is `64 MiB + 23 bytes`. |
| Payload split across multiple blobs | The whole payload the Framework can compose from multiple blobs. Maximum size is 256 GiB. |
| Chunk count | The whole payload's leading index points to at most 4,096 data chunks. |
| `StoreNow` | The current time the provider includes in `Put`/`Read`/`Renew` results. Expiry is judged using this time and the provider clock. A payload is expired when `expiresAt ≤ StoreNow`: at the expiry millisecond itself it is already expired (the same boundary as the Location Store). |

This chunk-and-leading-index format is a common blob format independent of the kind of payload
stored. Since the Actor/Spot relocation handoff payload doesn't pass through this provider, the
figures above apply to the activation envelope. Results of requests that finish after relocation are Location Store rows, not this provider ([Location runtime §9.3](01-location-runtime.en.md#93-handling-a-request-that-finished-after-the-source-changed)).

**The provider doesn't create or change the reference.** Even for the same content, if the
Framework specifies different references, they're stored as separate values. A deleted or expired
reference must not be reused for different bytes.

The Framework splits a payload larger than 64 MiB into data chunks of at most 64 MiB measured in
application bytes. It attaches a checksum and a 23-byte immutable envelope needed for recovery to
each chunk before passing it to the Redis provider. So the application data limit and the encoded
blob limit the provider receives differ by 23 bytes. A separate leading index records the format
version, total length, checksum, chunk order, and each chunk's reference/length/checksum. The
provider also stores this index as plain bytes. The Framework confirms the index's content and the
chunk relationships.

**When storing, all data chunks are re-read to confirm bytes and checksum, and only then is the
leading index stored.** If storing or confirming any chunk fails, the leading index isn't stored.
In this case, no Location Store record points to the remaining chunks, so they're cleaned up when
their retention expires.

When reading, the Framework reads the data chunks and verifies each checksum. Regardless of I/O
completion order, it combines them in the chunk order recorded in the leading index. The combined
bytes' overall checksum must also match before that payload is used. If even one chunk is missing
or its checksum differs, the whole payload is treated as `DataLost` — it's never used from only
some chunks. When extending the retention period, the Framework also verifies the existence and
checksum of each data chunk, and extends the leading index's retention only after all checks succeed.

The default retention for each data chunk and the leading index is 24 hours, and the Framework
uses the point where 12 hours of retention remain as the default renew threshold. The provider must
compute expiry using its own clock. The application host's wall clock isn't used to judge expiry.

## 4. Result per Operation

### 4.1 `Put`

`Put(reference, payload, retention)` returns only one of the following results.

- `Stored(expiresAt, storeNow)`: the reference didn't exist, so the payload was newly stored.
- `AlreadyStored(expiresAt, storeNow)`: the same bytes are already stored at the same reference. This `Put` changes the expiry of that reference to this `retention`, and `expiresAt` is the changed expiry (the same as `AlreadyStored` in [PostgreSQL provider §8](08-location-store-postgresql.en.md)).
- `Conflict(storeNow)`: different bytes are stored at the same reference.

The provider compares the whole payload byte-for-byte. It doesn't provide an API that issues a new
reference for the same content or returns a provider-chosen reference.

### 4.2 `Read`

`Read(reference)` returns `Found(bytes, expiresAt, storeNow)` if an unexpired payload exists, and
`Missing(storeNow)` if the reference doesn't exist or has expired. `Found`'s bytes must not be
changed while the consumer is using them, or reused as the buffer for a different read result.

### 4.3 `Renew`

`Renew(reference, retention)` computes a new expiry based on the provider clock. If the payload
exists, it returns `Renewed(expiresAt, storeNow)`, and if the reference doesn't exist or has
already expired, it returns `Missing(storeNow)`. Repeating the same request doesn't change the
payload bytes.

### 4.4 `Delete`

`Delete(reference)` is an idempotent operation that succeeds even when the reference doesn't
exist. Running the same request multiple times still ends in the same final state of the reference
not existing.

## 5. Cancellation, Errors, and Result Reconstruction

If cancellation is requested before an operation starts, the provider doesn't start I/O or write.
If cancellation, timeout, or a transport error occurs after an operation has started, whether the
store or delete was applied may be unknown. The provider must not assume this case is a success or
a normal result.

The official Redis provider's `OperationTimeout` applies to the whole operation, combining the
time to obtain a connection and the time for the Redis command to finish. Once the time limit
passes, the provider waiter completes with the language-specific timeout, and the Framework public
operation converts this to
[`DeadlineExceeded`](../00-foundation/02-glossary.en.md#deadlineexceeded) — the completion condition
wasn't met by the deadline. A write already delivered to Redis may still be
applied after the timeout, so it isn't assumed to have failed.

A Framework that didn't receive a `Put` result must be able to reconstruct whether it was stored
by running `Read` with the reference it issued, or by running `Put` again with the same reference
and the same bytes. `Delete` reaches the same state even if run again, and `Renew` also doesn't
change the payload.

Violating an input contract such as reference length, payload size, or retention returns a
language-specific argument validation error. In `Put` and `Renew`, an expiry (provider current time plus
retention) above 9,223,372,036,854 also violates the input contract (the same limit as the Retention row of
[Location Store §3](02-location-store-redis.en.md)). `Missing`, `AlreadyStored`, and `Conflict` aren't
provider failures — they are normal results the caller can handle. Every other provider-specific
failure must be classifiable by the Framework as a Store failure. Redis command, key layout, and
script information aren't exposed in the application public API.

Input bytes passed by the caller must not change until the asynchronous operation finishes. If the
provider needs to reference the same memory after the operation completes, it must copy the bytes
first.

## 6. Payload Publication and Cleanup

A payload the Location Store authority doesn't yet point to is called an orphan. If work is
interrupted before Location Store publication, the provider or Framework cleanup must remove that
orphan after retention expiry.

**A published reference the Location Store authority points to may still be needed for recovery.**
The Framework must first commit the end of that reference's use in the Location Store before
deleting the payload. The provider doesn't arbitrarily delete a published payload that still has
retention remaining. This publish/release order, and the `DataLost` handling when a payload is
missing, are defined by
[Location Runtime §10](01-location-runtime.en.md#10-when-a-store-response-isnt-received).

## 7. Registration and Provider Instance Lifetime

The registration conditions of a provider instance and the ownership of the Framework root follow
[Location Runtime §2](01-location-runtime.en.md#2-roles-and-responsibilities--provider-vs-framework)
(the §8 rule that "a Redis-only combined class isn't provided" also comes from the same
principle). In a configuration where the Framework owns the instance lifetime, it disposes the
instance exactly once after ending all runtime and background operations that use the Store.

Multiple Store instances can share one physical connection. The responsibility for deciding when
to release the connection when each instance is disposed, and for preventing a duplicate release,
belongs to the provider implementation.

## 8. The Official Redis Provider

The official Redis extension package provides a `RedisRelocationStore` implementation matching
each language's naming convention. Its public options are limited to the connection, key
namespace, and operation timeout needed to create an instance. The operation timeout defaults to
5 seconds in every language.

**The Redis key and data type this section describes are the MUST-level public contract §2
previewed** — official Redis providers in different languages must use the same key format and
the same Redis data type to read payloads that another provider stored under the same reference.

The payload is stored as a Redis raw-bytes `STRING`. The Redis key is
`{prefix}:{zlink-relocation-v1}:blob:{reference}`, where `{prefix}` is the key namespace the
provider specifies at registration and `{reference}` is the §3 reference the Framework issues
before `Put`. This key format uses a separately versioned domain tag (`zlink-relocation-v1`),
independent of
[the Location Store's opaque record](02-location-store-redis.en.md#9-the-official-redis-provider--opaque-storage-format) —
so the two Stores' key spaces don't overlap even when they share the same Redis deployment. The
braces around `{zlink-relocation-v1}` are the same kind of Redis Cluster hashtag as the Location
Store's `{zlink-location-v3}` — the same design that pins the opaque record's
record/sequence-counter/index multi-key script to one hash slot also pins the whole relocation
blob domain to one hash slot, so that any multi-key operation within this domain stays atomic even
under Cluster.

`retention` is applied as an absolute expiry (`SET`'s `PXAT`, `PEXPIREAT`) from `nowMs`, read once with `TIME` in the
script, and the provider implements the §3 retention contract using this native Redis expiry feature. `Renew` sets a new
absolute expiry on the same key. The expiry check (`PEXPIRETIME ≤ nowMs`) and the result's StoreNow use the same `nowMs` —
a relative TTL (`PX`, `PEXPIRE`) is based on the script start time and can disagree with `TIME` at a millisecond boundary.

There's no backward-compatible path that reads a payload already stored in Redis under the old key
format and converts it to the new `zlink-relocation-v1` format. A deployment upgrading to this
format is a **clean break** — existing Redis state must be drained or its loss accepted.

Location Store and Relocation Store can use different key namespaces on the same Redis deployment,
or they can be placed on different deployments. The correctness of the public contract doesn't
depend on connection sharing or a Redis transaction spanning both Stores.

**Everything up to this point is the MUST-level public contract.** The following items are
implementation details the Redis provider is free to choose, and aren't part of the public
contract — if the document and the code disagree, the document conforms to the code.

- Additional data structures used for chunk storage (for example, an auxiliary key pointing at the
  leading index)
- Scripts and private serialization records
- Connection lease and cleanup index
- The internal method that runs retry and cleanup

**A Redis-specific Framework registration helper, or a combined class that implements Location
Store and Relocation Store together, isn't provided.** This is so the Redis implementation doesn't
create a shortcut that bypasses the principle of registering each of the two Stores exactly once
([Location Runtime §2](01-location-runtime.en.md#2-roles-and-responsibilities--provider-vs-framework)).

## 9. Verification Requirements

The following requirements are verified solely through the public surface — the return values of
the Relocation Store SPI's four operations and the key/storage format the official Redis provider
verifies with the store record golden fixture. Each item leads to one test.

**SPI (common to every provider)**

- Re-running `Put` with the same reference and same bytes returns `AlreadyStored`; storing
  different bytes returns `Conflict`.
- Supports the encoded blob contract of 64 MiB application data plus a 23-byte envelope, at most
  4,096 data chunks, and a 256 GiB whole payload.
- Restores a payload split across multiple chunks using the leading index's order and overall
  checksum, and treats the whole payload as `DataLost` if even one chunk is missing or its
  checksum differs.
- After not receiving a `Put` result, storage state can be reconstructed by a `Read` or by
  `Put` with the same input.
- The Redis operation timeout limits both connection acquisition and the actual command, and a
  write that completes after the timeout can be confirmed as `AlreadyStored` by retrying with the
  same reference and bytes.
- The bytes `Read` returns don't change while the consumer is using them.
- Re-running `Renew` and `Delete` doesn't change the payload, and expiry is computed with the
  provider clock.
- The payload isn't deleted before the Location Store commits the end of use for the published
  reference.
- A payload that failed before Location Store publication becomes an orphan-cleanup target after
  retention expiry.
- In `Put` and `Renew`, an expiry of provider current time plus retention equal to 9,223,372,036,854 succeeds, and one millisecond more returns an argument validation error without changing the payload or its expiry.
- Location Store and Relocation Store can each be registered on the same Redis and on different
  Redis configurations.
- The SPI has no operation for querying Actor/Spot move history.

**The official Redis provider's key/storage format**

- The Redis provider's public declaration has no relocation phase/manifest DTOs, or script and key
  layout types.
- A payload's Redis key follows the `{prefix}:{zlink-relocation-v1}:blob:{reference}` format and
  is stored as a raw-bytes `STRING` using `SET`'s `PXAT` (absolute expiry from the script's `TIME`) — this vector is provided
  by the store record golden fixture
  (`framework/runtime/wire/golden/store-record-v1.json`).
- An unrecognized payload format fails explicitly, and there's no backward-compatible path that
  reads the old key format and converts it to the new `zlink-relocation-v1` format.

---

[Location And Relocation Topic Table Of Contents](README.en.md) · [Spec Table Of Contents](../README.en.md) · [Previous: 02. Location Store (Redis)](02-location-store-redis.en.md) · [Next: 04. Complete Actor And Spot Relocation Flow](04-relocation-flow.en.md)
