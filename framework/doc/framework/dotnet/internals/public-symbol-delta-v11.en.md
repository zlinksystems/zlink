<!-- framework-adapter-nav:start -->
[Document List](../../../README.en.md) | [Runtime Lifecycle](../../common/spec/server/README.en.md)
<!-- framework-adapter-nav:end -->

# .NET v11 Public Boundary

[Exact Interface](../../common/spec/server/languages/dotnet/interfaces/README.en.md) ·
[Runtime Lifecycle](../../common/spec/server/README.en.md)

## 1. Purpose

This document classifies what remains in the `.NET` public boundary after moving the Core service
runtime into the Framework. The exact signatures and enum numbers are owned by the
[exact interface](../../common/spec/server/languages/dotnet/interfaces/README.en.md).

## 2. The Core Migration Boundary

The Framework uses only the bindings' public raw socket API. Core service objects, private members,
reflection, and native symbol bypass options are not exposed in the public API.

| Category | v11 Public Boundary |
|---|---|
| Application messaging | Channel, Spot, Actor, and STREAM's typed builder/handler |
| Object location | global `SpotId`, `ActorId`, and immutable `SpotRef`/`ActorRef` |
| Host lifecycle | `IZLinkFrameworkRuntime.RelocateAsync(...)`, `ShutdownAsync(...)`, and status/result |
| Provider SPI | `IZLinkLocationStore` |
| Redis extension | `ZLinkRedisLocationStore` |
| Internal only | authority record, reservation, recovery state machine, wire command, and raw socket |

An Actor/Spot application doesn't need to know about provider records or wire commands. A provider
also doesn't implement the Framework's private record types — it stores only the keys and opaque
bytes the Store SPI receives.

## 3. Relocation And Shutdown

`RelocateAsync(...)` moves a stateful workload and keeps the infrastructure in the `Relocated`
state. `ShutdownAsync(...)` shuts down the host without starting workload relocation. If continuity
is needed, the Application confirms relocation success and then calls shutdown separately.

There are two relocation modes.

| Mode | Target |
|---|---|
| `PlannedMaintenance` | an eligible node of the same application version |
| `RollingUpdate` | an eligible node of the exact application version specified in the option |

An Actor/Spot factory fixes a `DisableRelocation`, `RecreateOnRelocation`, or `PreserveStateWith`
policy. A `PreserveStateWith` adapter captures/restores only opaque `byte[]` application state.
Authority phase, participant metadata, accepted journal, queue, and timer restoration are the
Framework's internal responsibility.

## 4. The Store Boundary

The source runtime captures application state, the accepted journal, queue, and timers into one
payload, keeps it in memory, and sends it directly to the target. The target assembles and validates
the payload and completes Restore before it executes the Location Store CAS after validating the
pre-boundary relay batch and cutover. The target opens its queue and starts dispatch only after the
CAS succeeds.

## 5. Regression Tests

| Test Case | Pass Criteria |
|---|---|
| `FrameworkRuntimeContracts.Public_values_match_the_exact_contract` | The runtime/relocation enum numbers match the exact interface. |
| `FrameworkRuntimeContracts.Relocation_and_shutdown_are_separate_host_operations` | Relocation and shutdown are separate public operations. |
| `FrameworkRuntimeContracts.Retire_surface_is_not_public` | The old host maintenance method is not re-exposed in the public interface. |
| `ProviderStoreContracts.Location_provider_exposes_only_opaque_store_operations` | The Location provider implements only opaque Store operations. |
| `ScaffoldSmokeTests.PublicSurface_DoesNotExpose_BackendConcreteTypes` | The raw backend service objects are not exposed in the application public API. |

---
<!-- framework-adapter-nav:bottom:start -->
[Document List](../../../README.en.md) | [Runtime Lifecycle](../../common/spec/server/README.en.md)
<!-- framework-adapter-nav:bottom:end -->
