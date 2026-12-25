# Kotlin Public Interface Formal Contract

<!-- framework-adapter-nav:start -->
[Kotlin contract table of contents](../README.en.md) | [Language interface table of contents](../../README.en.md)
<!-- framework-adapter-nav:end -->
[Kotlin contract table of contents](../README.en.md) · [Java Interface](../../java/interfaces/README.en.md)

The Kotlin package shares the JVM service runtime with Java. The
documents below fix, per feature, the scope where Java types are used
as-is and the Kotlin-only coroutine/DSL signatures.

Kotlin codec extensions use the Java `ZLinkCodecRegistrar` without changing its contract.
The Kotlin DSL applies the same normalization to registrations: it removes leading and
trailing SP and TAB, converts ASCII uppercase letters to lowercase, and rejects parameters,
internal whitespace, and non-ASCII tokens. A wire value must already be a canonical
`type/subtype`, and Kotlin provides no separate fallback.

- [Common Runtime](common-runtime.en.md)
- [Configuration And Host](configuration-host.en.md)
- [Channel Messaging](channel-messaging.en.md)
- [Spot](spots.en.md)
- [Actor](actors.en.md)
- [STREAM Session](stream-session.en.md)
- [Location And Maintenance](location-maintenance.en.md)
- [Monitoring](monitoring.en.md)

## Public API Structure

A Kotlin application directly uses Java's lifecycle, termination,
factory relocation builder, and Location types. The Kotlin package
provides coroutine handlers, suspending calls, reified registration, and
a configuration DSL, and doesn't duplicate a runtime facade or state
type of the same meaning.

The Actor/Spot state-preservation adapter is also formally Java's
`ZLinkActorRelocationAdapter` and `ZLinkSpotRelocationAdapter`. Kotlin
projects `byte[]` as `ByteArray` and uses `CompletionStage` completion
unchanged, without defining a separate state DTO, state contract ID,
suspending adapter, or reified state-preservation policy. The Entry
Spot's coroutine lifecycle class doesn't add an infrastructure
membership relocation callback. Only the `SpotWide`
application-signaled boundary's completion is provided as an
`onRelocationReadyCompletedSuspending(...)` default no-op bridge.

A Channel extension only takes a process-local ChannelName, and an
optional overload that takes MeshName and
[ChannelName](../../../00-foundation/02-glossary.en.md#channelname) together isn't
added. Host `Relocate`/`Shutdown` uses Java's relocation mode/options/
result type unchanged, and doesn't provide a separate drain facade. The
Location Store's opaque key/value atomic batch contract is also owned
by the Java public interface.

Each feature document distinguishes the Kotlin source signature from the
generated JVM signature the application actually links against. Default
argument, suspend continuation, extension receiver, and generic bound
must correspond without loss between the two representations. The first
`String` argument of an extension that directly specifies a node is
[MeshName](../../../00-foundation/02-glossary.en.md#meshname), same as the Java
contract.

Public generation, revision, epoch, and sequence ordinal use the Java
contract's positive `Long` range unchanged. The valid range is
`1..Long.MAX_VALUE`, and at the maximum value it's treated as terminal
exhaustion, without wrap or value reuse. `0` is only used when the
relevant contract explicitly specifies it to represent a not-yet-determined
value.

## RouteMesh Object Runtime Baseline

The Kotlin per-language interface uses the same global ActorId/SpotId,
immutable `ActorRef`/`SpotRef`, ID-only regular messaging, and
-ref mutation/session bind as Java. Actor and User Spot's
create/get-or-create are single-use fluent operations. The
[Spot](../../../00-foundation/02-glossary.en.md#spot) manager is User-Spot-only and
doesn't provide an Instance Spot creation member. Cold activation of a
Missing [Instance Spot](../../../00-foundation/02-glossary.en.md#entry-user-instance-spot)
only starts when `instanceSpot()` or `instanceSpot(stableType)` is
specified on the Spot-dedicated send/request call. Without the marker,
it's not-found, and cold activation using only the marker auto-selects
the type only when the selected Mesh has one distinct serving Instance
type. Existing [authority](../../../00-foundation/02-glossary.en.md#authority) uses
the stored type regardless of the number of registered types. Mesh
object role is distinguished as None, Client, Server. Every server
factory configure callback selects exactly one relocation behavior. A
Kotlin extension doesn't abbreviate this contract or add a local
fallback.

The global ref's JSON fields are `actorId` or `spotId`,
`objectGeneration`, `meshName`, `nodeRid`. `objectGeneration` is a
decimal string, and an unknown field, duplicate field, missing required
field, or a value that's 0 or exceeds `Long.MAX_VALUE` is rejected.
String identity keeps the value and isn't normalized. The
following two shapes are allowed. `objectGeneration` is `"1"`..
`"9223372036854775807"` with no leading zero, and a JSON number token is
rejected.

```json
{"actorId":"actor-7","objectGeneration":"41","meshName":"game","nodeRid":"game-0123456789abcdef0123456789abcdef"}
```

```json
{"spotId":"room-7","objectGeneration":"42","meshName":"game","nodeRid":"game-0123456789abcdef0123456789abcdef"}
```

---
<!-- framework-adapter-nav:bottom:start -->
[Kotlin contract table of contents](../README.en.md) | [Language interface table of contents](../../README.en.md)
<!-- framework-adapter-nav:bottom:end -->
