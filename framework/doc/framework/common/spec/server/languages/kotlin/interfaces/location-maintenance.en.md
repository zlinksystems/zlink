# Kotlin Location/Relocation Public Interface

[Kotlin per-language interface list](README.en.md) ·
[Java Location/Relocation Contract](../../java/interfaces/location-maintenance.en.md)

Kotlin uses the Java runtime and provider SPI unchanged. It doesn't
define a separate Kotlin Store interface or abstract Store base class. A
provider implements Java's `ZLinkLocationStore` and registers it with
Java's `ZLinkFrameworkOptions.addLocationStore(...)`. The Store and its
primitives are taken from Java's opt-in
`systems.zlink:zlink-framework-provider-abstractions` artifact.

## Provider Contract

The following boundaries of the Java contract apply to Kotlin unchanged.

- The Location Store only provides opaque key/value read, atomic batch
 write including a version condition, and bounded snapshot scan.
- The key/version/cursor, value/batch/scan ranges, and provider-clock-
 based TTL semantics aren't changed.
- The state handoff payload of an Actor/Spot relocation isn't stored; it is transferred
 as chunks directly from source to target, and the result of a request completed after relocation is stored in the
 Location Store.
- The ownership and close order after Store registration are the same
 as the Java contract.

Writing a Kotlin provider also implements the Java `CompletionStage`
SPI. A separate `suspend` Store interface isn't duplicated. So coroutine
scheduling doesn't change the atomic commit boundary, cancellation
reconciliation, or return buffer lifetime.

Authority, owner lease, reservation, capacity, aggregate, fence, and
relocation phase are framework-private records. They aren't re-exposed
as a Kotlin public declaration or provider result type. The store's key
layout, private encoding, and retry also aren't made public.

## Coroutine Operational Query

The Kotlin package only provides a coroutine projection for the
operational query the application uses.

```kotlin
suspend fun ZLinkLocationRuntimeQuery.status(): ZLinkLocationRuntimeStatus

suspend fun ZLinkLocationRuntimeQuery.listTopology(
 filter: ZLinkLocationTopologyFilter,
 page: ZLinkPageRequest = ZLinkPageRequest.firstPage(),
): ZLinkLocationPage<ZLinkLocationTopologyEntry>

suspend fun ZLinkLocationRuntimeQuery.listServiceSummaries(
 filter: ZLinkLocationServiceSummaryFilter,
 page: ZLinkPageRequest = ZLinkPageRequest.firstPage(),
): ZLinkLocationPage<ZLinkLocationServiceSummary>

suspend fun ZLinkLocationRuntimeQuery.findActorLocation(
 actorId: String,
): ZLinkLocationObjectEntry?

suspend fun ZLinkLocationRuntimeQuery.findSpotLocation(
 spotId: String,
): ZLinkLocationObjectEntry?

suspend fun ZLinkLocationRuntimeQuery.listObjectLocations(
 filter: ZLinkLocationObjectFilter,
 page: ZLinkPageRequest = ZLinkPageRequest.firstPage(),
): ZLinkLocationPage<ZLinkLocationObjectEntry>

fun ZLinkLocationRuntimeQuery.topology(
 filter: ZLinkLocationTopologyFilter,
 pageSize: Int = 100,
): Flow<ZLinkLocationTopologyEntry>
```

The query projection keeps the bounded page and Java result type. An
lookup returns `null` for Missing, a `CREATING` entry for Creating, a `READY`
entry for Ready, and an `UNAVAILABLE` entry when the current owner is unavailable
after commit. Spot direct lookup treats User Spot and Instance Spot under the same
Spot-ID lookup contract. An object list requires kind, and takes stable type and
MeshName as optional filters. Its page size is `1..1000`, the encoded page is at
most 4 MiB, and the continuation token is an opaque value issued by the query. A
Store query failure is Java `ZLinkFrameworkErrorKind.UNAVAILABLE` and does not
return a partial page. Raw Spot/Actor authority rows, Store keys,
provider versions, and scan cursors aren't added to the application query result.

## In-Memory Location Store

A Kotlin application uses Java's `ZLinkInMemoryLocationStore` unchanged. The public surface is owned by the
[Java Location Public Interface](../../java/interfaces/location-maintenance.en.md#in-memory-location-store).

## etcd Extension

A Kotlin application uses Java's `ZLinkEtcdLocationStore` and its options class unchanged. A Kotlin-only registration
helper isn't provided. The public surface is owned by the
[Java Location Public Interface](../../java/interfaces/location-maintenance.en.md#etcd-extension).
