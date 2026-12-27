# 12. Operations — Runtime Metrics · Graceful Drain · Readiness

!!! info "What you get from this chapter"

    You can collect runtime metrics and connect readiness and drain to deployment procedures.
    Each language code tab shows the public runtime surface used in operations.

## 1. What It Provides

Once a service is in production, you need the following in addition to the event observation
covered in the `11. Monitoring` chapter.

1. **Metrics** — see numbers like CCU, queue depth, and request latency on a dashboard.
2. **Graceful drain** — clean up a node being taken down for a deployment or scale-in
   without dropping connected users.
3. **Readiness** — tell the deployment infrastructure "is this node allowed to accept new
   requests."

The framework provides the metric instruments and the drain procedure at host shutdown. The
app wires the meter name into its collection pipeline, and composes the readiness endpoint
the deployment environment calls out of the public runtime query API.
For large connection targets, also check the deployment host's file, socket, and port limits
([OS connection limits](#os-connection-limits)).

Terms that appear for the first time:

| Term | One-line explanation |
|---|---|
| Meter / instrument | A language-standard metric emission unit. counter, gauge, and histogram are instruments |
| OpenTelemetry (OTel) | The standard for collecting metrics/traces. Exported via Prometheus and other exporters |
| Relocate | The operation that moves a stateful object to a compatible target and puts the host into `Relocated` state |
| Shutdown | The operation that performs bounded cleanup of local resources with no new relocation |
| Readiness probe | The deployment infrastructure's status check asking "is it OK to accept new requests" |

## 2. Runtime Metrics

The Framework connects its instruments and message-flow records to each language's
collector. The application configures the providers and exporters; the Framework doesn't
include a scrape server.

=== "C#/.NET"

    ```csharp
    builder.Services.AddOpenTelemetry()
        .WithMetrics(metrics => metrics
            .AddMeter("zlink.framework")
            .AddPrometheusExporter());
    ```

=== "C++"

    ```cpp
    auto sdk = std::make_shared<opentelemetry::sdk::metrics::MeterProvider>();
    // Configure application-owned readers and exporters on sdk.
    app.use_metric_provider(
        opentelemetry::nostd::shared_ptr<opentelemetry::metrics::MeterProvider>(sdk));
    app.logging().use_file("zlink.log");
    auto &options = app.add_zlink_framework();
    options.configure_dispatch().message_flow(
        zlink::framework::message_flow_log_mode_t::normal);
    ```

=== "Java"

    ```java
    // The Spring Boot starter connects the application's MeterRegistry to Framework metrics.
    @EnableZLinkFramework
    @SpringBootApplication
    class Application {}
    ```

=== "Kotlin"

    ```kotlin
    // The Spring Boot starter connects the application's MeterRegistry to Framework metrics.
    @EnableZLinkFramework
    @SpringBootApplication
    class Application
    ```

=== "Node/TypeScript"

    ```typescript
    // Register SDK providers, configured with exporters, on the global OTel API.
    const meterProvider = new MeterProvider({ readers: [prometheusExporter] });
    ```


Collection names per language:

=== "C#/.NET"

    .NET uses meter `zlink.framework` and ActivitySource `Zlink.Framework`. Add
    `AddSource("Zlink.Framework")` to the OTel tracing setup. A .NET app that doesn't use OTel
    can subscribe to `zlink.framework` with `MeterListener`.

=== "C++"

    C++ connects a metric provider through `app_t::use_metric_provider(...)`. Message-flow
    records go to the application-configured logger; C++ has no OpenTelemetry `Tracer` source.

=== "Java"

    The Java/Kotlin Spring Boot starter connects the application's Micrometer `MeterRegistry` to
    the `zlink.*` instruments. Message-flow records use SLF4J category
    `systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer`; there is no OTel
    `Tracer`.

=== "Kotlin"

    The Java/Kotlin Spring Boot starter connects the application's Micrometer `MeterRegistry` to
    the `zlink.*` instruments. Message-flow records use SLF4J category
    `systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer`; there is no OTel
    `Tracer`.

=== "Node/TypeScript"

    Node.js registers SDK providers with `metrics.setGlobalMeterProvider(...)` and
    `trace.setGlobalTracerProvider(...)`. The Framework reads meter `zlink.framework` and tracer
    `@zlink-systems/framework`.

Choosing a dashboard and exporter is the app's job.

The catalog below lists the measurements and units for MeshNode, object/STREAM, and
location/fanout instruments. For detailed labels, units, and kinds, see
[Runtime Metrics](../../../common/spec/server/06-observability/02-runtime-metrics.en.md) and
[Complete Host Relocation Flow](../../../common/spec/server/05-location-relocation/05-host-relocation-flow.en.md#16-observability-information).

| Instrument | What it measures |
|---|---|
| `zlink.stream.connections.active` | Active STREAM connection count (CCU) |
| `zlink.stream.connections.opened` | Cumulative STREAM connections started |
| `zlink.stream.connections.closed` | Cumulative STREAM connections closed |
| `zlink.spot.count` | Active spot count |
| `zlink.actor.count` | Active Actor count |
| `zlink.relocation.started` | Cumulative Actor/User/Instance Spot relocations started |
| `zlink.relocation.completed` | Cumulative relocation terminal results |
| `zlink.relocation.duration` | Time from prepare to the terminal phase |
| `zlink.relocation.bytes` | Encoded size of the moved relocation payload |
| `zlink.instance_spot.activations` | Cumulative Instance Spot activation results |
| `zlink.instance_spot.activation.duration` | Time from first address resolution to Ready or terminal failure |
| `zlink.instance_spot.pending.messages` | Number of messages waiting at the activation barrier |
| `zlink.instance_spot.pending.bytes` | Payload bytes reserved at the activation barrier |
| `zlink.instance_spot.claim.conflicts` | Cumulative Instance location claim conflicts |
| `zlink.mesh_node.peers.configured` | Peer count present in the descriptor |
| `zlink.mesh_node.peers.connected` | Peer count with transport connected |
| `zlink.mesh_node.peers.ready` | Peer count that passed admission and handler readiness |
| `zlink.mesh_node.channels.ready_members` | Member count available for ChannelName select-one |
| `zlink.mesh_node.channel.selection_failures` | Count of times no member was available for select-one |
| `zlink.mesh_node.requests.inflight` | Requests currently waiting for a reply |
| `zlink.mesh_node.request.duration` | Time from request submit to terminal completion |
| `zlink.mesh_node.request.timeouts` | Cumulative request timeouts |
| `zlink.mesh_node.messages.dropped` | Cumulative one-way drops with a cause confirmed by the Framework |
| `zlink.fanout.published` | Cumulative classic fanout publishes |
| `zlink.fanout.received` | Cumulative classic fanout receives |
| `zlink.fanout.dropped` | Cumulative classic fanout drops with a cause confirmed by the Framework |
| `zlink.location.store.errors` | Cumulative Location Store read/write/lease failures |
| `zlink.location.owner_lease.renew.failures` | Cumulative owner lease renewal failures |
| `zlink.location.owner_lease.renew.lateness` | Owner lease renewal delay versus the scheduled time |
| `zlink.observability.events.overflow` | Cumulative monitoring/trace observer queue overflows |
| `zlink.host.state` | The current host Framework runtime state |
| `zlink.host.core_hwm.effective_budget` | Effective Core HWM byte budget fixed at startup |
| `zlink.host.core_hwm.applied` | Sum of ordinary directional queue HWMs, excluding the completion lane |
| `zlink.host.core_hwm.accounted` | Current or epoch-peak Core-accounted bytes (`state=current|peak`) |
| `zlink.host.core_hwm.completion_accounted` | Current or epoch-peak completion-accounted bytes (`state=current|peak`) |
| `zlink.host.core_hwm.blocked_ratio` | Core blocked ratio in parts per million |
| `zlink.host.application_job_queue.limit` | Effective number of jobs fixed at startup. The pressure thresholds are calculated from it, and `queued` can exceed it |
| `zlink.host.application_job_queue.jobs` | Reserved, queued, in-use, or peak permits (`state=reserved|queued|in_use|peak`) |
| `zlink.host.application_job_queue.capacity_waiters` | Sources that currently wait to receive because of the limit on job memory or on the combined number |
| `zlink.host.application_job_queue.capacity_waits` | Permit-capacity waits in the current measurement epoch |
| `zlink.host.application_job_queue.capacity_wait_duration` | Cumulative permit-capacity wait duration in the current epoch |
| `zlink.host.application_job_queue.pressure_state` | Current running · paused state (state) |
| `zlink.host.application_job_queue.pressure_transitions` | Transitions by destination state (state=running · paused) |
| `zlink.host.application_job_queue.pause_duration` | Current/cumulative pause seconds (state=current · cumulative) |
| `zlink.host.application_job_queue.flow_state_config_failures` | Failures to apply an absolute Core flow state |
| `zlink.host.relocation.duration` | Time from starting Host `Relocate` to the terminal result |
| `zlink.host.relocation.blocked` | Count of host `Relocate` calls that ended in `Blocked` |
| `zlink.host.shutdown.duration` | Time from starting Host `Shutdown` to the terminal result |
| `zlink.host.shutdown.forced` | Count of host `Shutdown` calls that ended via bounded teardown |

### 2.1 Capacity Snapshot and Measurement Reset

The host runtime's capacity snapshot exposes the Core HWM and Application Job Queue status
together. Use it to correlate the fixed startup configuration and effective limits with
current/peak accounted bytes, reserved/queued/in-use permits, and capacity waits. Read the
exact type and member names from the relevant
[per-language monitoring contract](../../../common/spec/server/languages/README.en.md).

Resetting measurements starts a new epoch without changing capacity. Current gauges and
configuration stay unchanged, including pressure state and current pause duration. Each peak
is rebased to its current value, and epoch waits, pressure transitions, cumulative pause
duration, and flow-state configuration failures become zero.
An event concurrent with reset belongs to exactly one epoch. Always-on metrics deliberately do
not timestamp every job or create a per-job queue-wait histogram;
record such distributions only inside a bounded performance fixture. The exact snapshot and
reset rules are in
[Runtime state query and operational diagnostics](../../../common/spec/server/06-observability/01-runtime-monitoring.en.md)
and the metric names, units, and labels are in
[Runtime metrics](../../../common/spec/server/06-observability/02-runtime-metrics.en.md).

## 3. Relocate — Moving to Another Host While Keeping State

`Relocate(...)` moves every User Spot, Instance Spot, and Actor alive on this host to another
Serving node. It's an operation that targets the whole host, and the call itself doesn't
terminate the host.

After the move the logical ids, the work not yet run and the timers remain, and only the
application state is carried over by the adapter registered on the factory. What survives, the order
the procedure runs in and how far it can be rolled back are covered by
[Relocation](37-relocation.en.md).

This section covers **the operator's side** — when it can be called, what is configured, and when it
is safe to terminate.

**When it cannot be called.** With no eligible destination it ends as blocked without changing this
host's state. While a move or a shutdown is already under way, a new call is not accepted.

### 3.1 The Unit That Moves

What is bundled into one unit is decided by the Spot kind and the execution mode —
[Relocation](37-relocation.en.md#4-the-unit-the-execution-mode-decides) covers that split. For
operations it matters for one reason. **The larger the bundle, the wider the range that pauses at
once.**

<iframe class="zlink-diagram" src="/common/diagrams/12-relocation-en.html" title="Relocation move unit per execution mode" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/12-relocation-en.html" target="_blank">↗ View larger</a></p>

A User Spot whose Actors move individually is a shell that carries no state itself, so its factory
can only use the policy that creates it fresh on the destination. Each member Actor's factory
decides its own policy separately.

### 3.2 Moving-State Transfer Settings

The moving state travels over the source–target mesh connection in chunks, and four server
settings keep it from crowding out ordinary messages on the same connection. The defaults
are fine to start with; the runtime never adjusts them on its own, so change them based on
what you observe in your deployment.

| Setting | Default | Purpose and tuning criterion |
| --- | --- | --- |
| `RelocationPayloadChunkLimit` | 256 KiB | Size of one chunk. Lower it if chunk transfers intrude on the latency target of ordinary messages sharing the connection |
| `RelocationInFlightPayloadBudget` | 16 MiB | Total relocation bytes that may be in flight at once on one peer connection. 0 disables it. Lower it if relocation transfers eat into ordinary message bandwidth; raise it if host move throughput is capped by this budget |
| `RelocationNodeInFlightPayloadBudget` | 0 (disabled) | Node-wide cap on concurrent transfers. Set it only when a node with many peer connections needs its total occupancy bounded |
| `RelocationCutoverWaitTimeout` | 1,000ms | How long the target waits for a cutover retransmission. If the `cutover_timeout` counter is nonzero, adjust it to your deployment's round-trip time |

When the budget is full, a new relocation unit waits before its seal, and the Actor/Spot
keeps processing messages normally while it waits — no payload size is ever too large to
start because of the budget. Internal protocol details such as the chunk format and
verification rules are covered by
[Relocation Flow](../../../common/spec/server/05-location-relocation/04-relocation-flow.en.md).

### 3.3 SafeToShutdown — When It's Safe to Terminate

`Relocated` means the source finished sending its cutovers, not that every caller caching
the old route now points at the new owner. The source runtime publishes the
`SafeToShutdown` state in its own runtime status once every unit's Message Follow can end
and the cutover retransmission window has closed. A deployment orchestrator should confirm
`Relocated`, then observe this state before calling `Shutdown` — terminating
before it's published is allowed, but the remaining follow routes disappear and requests
from callers still caching the old route can end in `Unavailable`. State queries and change
observation follow
[Runtime Status Queries And Operational Diagnostics](../../../common/spec/server/06-observability/01-runtime-monitoring.en.md).

The relocation window is observed as three separate segments — source stop (from seal to
cutover submission), target resume (from the target's owner confirmation to dispatch
opening), and route convergence (from cutover submission until the Message Follow route can
be removed). The number of fallbacks that proceeded unverified after waiting for a cutover
is published as the `cutover_timeout` counter. Metric names, units, and labels are owned by
[Runtime Metrics](../../../common/spec/server/06-observability/02-runtime-metrics.en.md).

## 4. Shutdown — Terminating Without Moving

`Shutdown(...)` terminates this host. Unlike §2, **it doesn't move state to another node.**

Calling it starts no new relocation; work already in progress either finishes within the
given deadline or is settled as a failure. It then notifies the Entry, User, and Instance
Spots' `OnClosing` with the `HostShutdown` reason, and once that callback finishes, cleans up
scope, authority, session, and topology resources. If no deadline is given, it's 30 seconds.

The state of any Spot cleaned up here doesn't survive. If your deployment automation needs to
keep state alive while taking a host down, call `Relocate(...)` before shutting down,
confirm the result is `Relocated`, and only then move on to this call (the example in §4).
When possible, also confirm the `SafeToShutdown` publication (§2.3).

A Spot's lifetime is independent of any request. A User/Instance Spot isn't closed just
because an ordinary request finished. Likewise, preparing a nonexistent Instance Spot never
starts from a separate address or manager create — only from attaching Instance intent to a
SpotId direct call ([Spot](21-spot.en.md) §5).

## 5. Wiring Operational Calls and Readiness

The two operations above don't happen automatically. The application calls them directly on
the framework runtime. This interface is a DI singleton that owns host maintenance.

The order used in deployment is "move first, and shut down only if it succeeded." Confirming
`Relocated` and then observing the `SafeToShutdown` publication (§2.3) before terminating
avoids failures for callers still caching the old route.

=== "C#/.NET"

    ```csharp
    var runtime = app.Services.GetRequiredService<IZLinkFrameworkRuntime>();
    var result = await runtime.RelocateAsync(
        new ZLinkFrameworkRelocationOptions
        {
            Mode = ZLinkFrameworkRelocationMode.RollingUpdate,
            // Uses only eligible nodes on the specified new version.
            TargetApplicationVersion = 12,
            Deadline = TimeSpan.FromSeconds(25)
        },
        cancellationToken: ct);

    if (result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated)
        await runtime.ShutdownAsync(TimeSpan.FromSeconds(10), ct);
    else
        Console.Error.WriteLine($"host relocation blocked: {result.Reason}");
    ```

=== "C++"

    ```cpp
    relocation_options_t relocation;
    relocation.mode = relocation_mode_t::rolling_update;
    // Uses only eligible nodes on the specified new version.
    relocation.target_application_version = 12;
    relocation.deadline = std::chrono::seconds (25);

    auto result = co_await runtime.relocate (relocation);
    if (result.outcome == relocation_outcome_t::relocated)
        co_await runtime.shutdown (std::chrono::seconds (10));
    else
        _logger.error ("host relocation blocked");
    ```

=== "Java"

    ```java
    ZLinkFrameworkRelocationResult result = runtime.relocate(
        new ZLinkFrameworkRelocationOptions(
            ZLinkFrameworkRelocationMode.ROLLING_UPDATE,
            // Uses only eligible nodes on the specified new version.
            12L,
            Duration.ofSeconds(25)))
        .toCompletableFuture().join();

    if (result.outcome() == ZLinkFrameworkRelocationOutcome.RELOCATED) {
        runtime.shutdown(Duration.ofSeconds(10)).toCompletableFuture().join();
    } else {
        logger.error("host relocation blocked: {}", result.reason());
    }
    ```

=== "Kotlin"

    ```kotlin
    val result = runtime.relocate(
        ZLinkFrameworkRelocationOptions(
            ZLinkFrameworkRelocationMode.ROLLING_UPDATE,
            // Uses only eligible nodes on the specified new version.
            12L,
            Duration.ofSeconds(25)))
        .await()

    if (result.outcome() == ZLinkFrameworkRelocationOutcome.RELOCATED) {
        runtime.shutdown(Duration.ofSeconds(10)).await()
    } else {
        logger.error("host relocation blocked: {}", result.reason())
    }
    ```

=== "Node/TypeScript"

    ```typescript
    const result = await runtime.relocate({
      mode: ZLinkFrameworkRelocationMode.RollingUpdate,
      // Uses only eligible nodes on the specified new version.
      targetApplicationVersion: 12n,
      deadlineMs: 25_000
    });

    if (result.outcome === ZLinkFrameworkRelocationOutcome.Relocated) {
      await runtime.shutdown({ deadlineMs: 10_000 });
    } else {
      logger.error(`host relocation blocked: ${result.reason}`);
    }
    ```


`PlannedMaintenance` uses only a target on the same application version as the source.
`RollingUpdate` requires a `TargetApplicationVersion` greater than the source's, and uses
only a target exactly at that version. If there's no eligible target, it waits until the
deadline and then returns `Blocked/TargetUnavailable`. Cancellation ends only that waiter —
a shared lifecycle operation that's already started keeps running.

A readiness endpoint combines the readiness of the host framework runtime with that of any
component runtime required by the application.

=== "C#/.NET"

    ```csharp
    app.MapGet("/healthz/ready", (IZLinkFrameworkRuntime runtime) =>
        runtime.Status.IsReady
            ? Results.Ok()
            : Results.StatusCode(StatusCodes.Status503ServiceUnavailable));
    ```

=== "C++"

    ```cpp
    // The readiness endpoint looks only at the host runtime's status.
    const bool ready = runtime.status ().is_ready;
    // Respond 503 if ready is false.
    ```

=== "Java"

    ```java
    // The readiness endpoint looks only at the host runtime's status.
    boolean ready = runtime.status().isReady();
    // Respond 503 if ready is false.
    ```

=== "Kotlin"

    ```kotlin
    // The readiness endpoint looks only at the host runtime's status.
    val ready = runtime.status().isReady
    // Respond 503 if ready is false.
    ```

=== "Node/TypeScript"

    ```typescript
    // The readiness endpoint looks only at the host runtime's status.
    const ready = runtime.status.isReady;
    // Respond 503 if ready is false.
    ```


In a Kubernetes deployment, the setup looks like this.

```yaml
# readiness probe → /healthz/ready — excluded from new-traffic targets the moment Draining starts
# preStop hook + terminationGracePeriodSeconds >= drain deadline — allows time for auto-drain to finish
```

### 5.1 Calling It Again or Overlapping Calls

Deployment automation retries on failure. So **what happens when you make the same call
twice** is defined by contract.

| Situation | Result |
| --- | --- |
| `Relocate` called again with the same mode while one is in flight | Shares the deadline with the first operation. The later call doesn't extend the deadline |
| `Relocate` called again with a different mode while one is in flight | `Blocked` with no wait — meaning an operation is already in progress |
| `Relocate` called again after `Blocked` | `Blocked` isn't stored, so it re-checks the host's condition from scratch. **This is the only result where retrying is meaningful** |
| `Relocate` called again after `Relocated` | Returns the original success result as-is. Doesn't move again |
| `Shutdown` called again while one is in flight | Shares the same operation and stores the terminal result |
| `Shutdown` called again after `Stopped` | Returns the stored result |
| `Relocate` called while starting up, or in an error/stopped state | `Blocked` without touching admission |

**A caller's cancellation ends only that call.** The shared operation itself isn't
cancelled.

**`Shutdown` is never blocked.** It proceeds even with no target or insufficient
capacity. So if `Shutdown` gets confirmed while something is waiting on
`Relocate`, the waiter ends in `Blocked` — this is why you must keep to the order "move
first, confirm success, then shut down."

If `Shutdown` doesn't finish within its deadline, it performs only bounded cleanup and ends
in a forced-termination result. A deadline overrun and a callback failure are distinguished
by different result values.

### 5.2 What Stays Alive During a Transition

`Relocating`, `Relocated`, and `Draining` aren't "accepting nothing" states. **Only starting
something new is blocked — what's already accepted is processed through to completion.**

| | `Relocating` | `Relocated` | `Draining` |
| --- | --- | --- | --- |
| Selection by channel name | Excluded from new selection. The existing owner path is kept | Excluded from new selection | New admission closed |
| A request that directly names a node | Accepted until the unit seals | Not accepted | Ends with the shutdown result |
| Spot/Actor creation and join | Rejected | Rejected | Rejected |
| STREAM | New binding excluded. An existing session is handled via a barrier | New binding excluded | New session not accepted |
| An already-accepted request | Ends **exactly once**, via reply, error, timeout, or shutdown | Same | Same |

**Monitoring or observer callbacks never hold up termination.** Even if code observing
status runs for a long time, maintenance never waits for it.

## 6. Location Readiness and Operational Queries

Operational code uses the location readiness API to check whether a needed peer is Ready.
It uses the location runtime query for overall status and paged topology.

=== "C#/.NET"

    ```csharp
    app.MapGet("/ops/location", async (
        IZLinkLocationReadiness readiness,
        IZLinkLocationRuntimeQuery query,
        CancellationToken ct) =>
    {
        var status = await query.GetStatusAsync(ct);
        var page = await query.ListTopologyAsync(
            new ZLinkLocationTopologyFilter(MeshName: "play"),
            new ZLinkPageRequest(PageSize: 100),
            ct);

        var objectPeerReady = await readiness.IsPeerReadyAsync(
            "play",
            ZLinkLocationRole.Spot,
            cancellationToken: ct);

        return Results.Ok(new
        {
            status.StoreHealthy,
            status.OwnerLeaseHealthy,
            objectPeerReady,
            topology = page.Items
        });
    });
    ```

=== "C++"

    ```cpp
    auto status = co_await query.get_status ();
    auto page = co_await query.list_topology (
      location_topology_filter_t{.mesh_name = "play"},
      location_page_request_t{.page_size = 100});

    auto object_peer_ready = co_await readiness.is_peer_ready ("play", location_role_t::spot);

    // Assemble status.store_healthy · status.owner_lease_healthy · object_peer_ready · page.items
    // into the operational endpoint's response.
    ```

=== "Java"

    ```java
    ZLinkLocationRuntimeStatus status = query.getStatus().toCompletableFuture().join();
    ZLinkLocationPage<ZLinkLocationTopologyEntry> page = query
        .listTopology(new ZLinkLocationTopologyFilter("play"), new ZLinkPageRequest(100))
        .toCompletableFuture().join();

    boolean objectPeerReady = readiness
        .isPeerReady("play", ZLinkLocationRole.SPOT, null)
        .toCompletableFuture().join();

    // Assemble status.storeHealthy() · status.ownerLeaseHealthy() · objectPeerReady · page.items()
    // into the operational endpoint's response.
    ```

=== "Kotlin"

    ```kotlin
    val status = query.getStatus().await()
    val page = query
        .listTopology(ZLinkLocationTopologyFilter("play"), ZLinkPageRequest(100))
        .await()

    val objectPeerReady = readiness.isPeerReady("play", ZLinkLocationRole.SPOT, null).await()

    // Assemble status.storeHealthy() · status.ownerLeaseHealthy() · objectPeerReady · page.items()
    // into the operational endpoint's response.
    ```

=== "Node/TypeScript"

    ```typescript
    const status = await query.getStatus();
    const page = await query.listTopology({ meshName: 'play' }, { pageSize: 100 });

    const objectPeerReady = await readiness.isPeerReady('play', ZLinkLocationRole.Spot);

    // Assemble status.storeHealthy · status.ownerLeaseHealthy · objectPeerReady · page.items
    // into the operational endpoint's response.
    ```


The operational query returns only health and topology intended for human inspection. Store keys,
authority versions, owner tokens, and relocation records are internal Framework information
and aren't returned. `NodeRid` is used only to map operational info back to the actual
transport node.

## 7. MeshNode Runtime Control and Observation

A MeshNode registered with `AddRouteMesh` is operated through two DI singletons.

**Runtime options.** Values that can be changed while serving are below. The remaining
socket options (HWM, timeout) are exclusive to `ConfigureRouterSocket()` before startup.

=== "C#/.NET"

    ```csharp
    var meshOptions = app.Services.GetRequiredService<IZLinkRouteMeshRuntimeOptions>();
    // Excludes it from new object placement
    meshOptions.Mesh("game.room").PlacementWeight = 0;
    // Excludes it from new channel select-one
    meshOptions.Channel("game.room").Weight = 0;
    ```

=== "C++"

    ```cpp
    // Excludes it from new object placement
    mesh_options.placement_weight (0);
    // Excludes it from new channel select-one
    mesh_options.channel ("game.room").weight (0);
    ```

=== "Java"

    ```java
    // Excludes it from new object placement
    meshOptions.mesh("game.room").setPlacementWeight(0);
    // Excludes it from new channel select-one
    meshOptions.channel("game.room").weight(0);
    ```

=== "Kotlin"

    ```kotlin
    // Excludes it from new object placement
    meshOptions.mesh("game.room").setPlacementWeight(0)
    // Excludes it from new channel select-one
    meshOptions.channel("game.room").weight(0)
    ```

=== "Node/TypeScript"

    ```typescript
    // Excludes it from new object placement
    meshOptions.mesh('game.room').placementWeight = 0;
    // Excludes it from new channel select-one
    meshOptions.channel('game.room').weight = 0;
    ```


The two weights are independent and take effect on new selections while running. Placement
weight is used only for Actor/Spot create and relocation target selection. Channel weight is
used only for selecting new select-one targets for that server membership. Looking up an
unregistered mesh or membership is a configuration error.

**Status query — RouteMesh runtime.** It provides one consistent snapshot and an ordered
component event stream for one mesh. Host termination is owned by the framework runtime.

=== "C#/.NET"

    ```csharp
    var meshRuntime = app.Services.GetRequiredService<IZLinkRouteMeshRuntime>();

    // The immutable current status of nodes/peers/channels
    var status = meshRuntime.GetStatus("game.room");
    var ready = status.IsReady;

    await foreach (var observed in meshRuntime.ObserveAsync("game.room", cancellationToken: ct))
    {
        // observed.Status carries state/peer transitions in Sequence order.
        // observed.Loss is how many this observer missed — see the shared rule in 11-monitoring §2.
    }
    ```

=== "C++"

    ```cpp
    // The immutable current status of nodes/peers/channels
    const auto snapshot = mesh_runtime.snapshot ("game.room");
    const bool ready = snapshot->is_ready;

    // State/peer transitions arrive in order. A slow observer is skipped past once it exceeds capacity.
    auto observation = mesh_runtime.observe (
      "game.room", 64,
      [] (const observed_status_t<mesh_node_snapshot_t> &observed) {
          record (observed.status);
          //  observed.loss is how many this observer missed.
      });
    ```

=== "Java"

    ```java
    // The immutable current status of nodes/peers/channels
    ZLinkMeshNodeSnapshot snapshot = meshRuntime.snapshot("game.room");
    boolean ready = meshRuntime.isReady("game.room");

    // The subscriber receives a ZLinkObservedStatus<ZLinkMeshNodeSnapshot>.
    // status() carries the transition, loss() the missed count — shared rule in the `11. Monitoring` chapter §2.
    meshRuntime.observe("game.room", 64).subscribe(subscriber);
    ```

=== "Kotlin"

    ```kotlin
    // The immutable current status of nodes/peers/channels
    val snapshot = meshRuntime.snapshot("game.room")
    val ready = meshRuntime.isReady("game.room")

    // The subscriber receives a ZLinkObservedStatus<ZLinkMeshNodeSnapshot>.
    // status() carries the transition, loss() the missed count — shared rule in the `11. Monitoring` chapter §2.
    meshRuntime.observe("game.room", 64).subscribe(subscriber)
    ```

=== "Node/TypeScript"

    ```typescript
    // The immutable current status of nodes/peers/channels
    const snapshot = meshRuntime.snapshot('game.room');
    const ready = meshRuntime.isReady('game.room');

    for await (const observed of meshRuntime.observe('game.room', 64, signal)) {
      // observed.status carries the transition, observed.loss the missed count —
      // see the shared rule in the `11. Monitoring` chapter §2.
    }
    ```


## 8. Host Lifecycle

The Framework runtime is tied to the host's start/stop as its **lifecycle service.** The
channel/SPOT/STREAM runtime is created based on the roles registered at startup, and cleaned
up at shutdown.

<iframe class="zlink-diagram" src="/common/diagrams/12-lifecycle-en.html" title="Host lifecycle — configure, serving, stopping" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/12-lifecycle-en.html" target="_blank">↗ View larger</a></p>

- **Configuration phase** — finish every declaration before `app.Run()`. A bad configuration
  is rejected as an exception at host startup.
- **Stopping** — once the host shutdown signal arrives, it goes down in the order hosted
  service `stop()` → channel/SPOT/STREAM runtime cleanup.
- Fold background work into the same lifecycle using the host's standard lifecycle service.

### 8.1 Observing Status

Host `Relocate`/`Shutdown` state transitions are observed through the framework runtime's
bounded status stream. The per-MeshName runtime provides a component snapshot, but doesn't
create a separate termination authority or partial-drain operation.

=== "C#/.NET"

    ```csharp
    var runtime = app.Services.GetRequiredService<IZLinkFrameworkRuntime>();

    await foreach (var observed in runtime.ObserveAsync(cancellationToken: ct))
    {
        // Records the whole-host state, effective intent, and terminal outcome in sequence order.
        var hostEvent = observed.Status;
        logger.LogInformation(
            "host lifecycle: {State} {Relocation} {Termination}",
            hostEvent.State,
            hostEvent.RelocationResult,
            hostEvent.TerminationResult);
    }
    ```

=== "C++"

    ```cpp
    // Records the whole-host state, effective intent, and terminal outcome in order.
    auto observation = runtime.observe (
      64, [&] (const observed_status_t<framework_runtime_status_t> &observed) {
          _logger.info ("host lifecycle state changed");
          //  observed.status is the state, observed.loss the missed count.
      });
    ```

=== "Java"

    ```java
    // Records the whole-host state, effective intent, and terminal outcome in sequence order.
    runtime.observe().subscribe(new Flow.Subscriber<ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus>>() {
        @Override
        public void onNext(ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus> observed) {
            ZLinkFrameworkRuntimeStatus status = observed.status();
            logger.info("host lifecycle: {} {} {}",
                status.state(), status.relocationResult(), status.terminationResult());
        }
        // onSubscribe, onError, onComplete omitted.
    });
    ```

=== "Kotlin"

    ```kotlin
    // Records the whole-host state, effective intent, and terminal outcome in sequence order.
    runtime.observe().asFlow().collect { observed ->
        val status = observed.status()
        logger.info("host lifecycle: {} {} {}",
            status.state(), status.relocationResult(), status.terminationResult())
    }
    ```

=== "Node/TypeScript"

    ```typescript
    for await (const observed of runtime.observe(signal)) {
      // Records the whole-host state, effective intent, and terminal outcome in sequence order.
      const status = observed.status;
      logger.log(
        `host lifecycle: ${status.state} ${status.relocationResult} ${status.terminationResult}`
      );
    }
    ```


Observe the host lifecycle states as-is (preparing, serving, relocating, relocated,
draining, stopped, error). The notation follows the language. The status's relocation/
termination results must match that operation's terminal result. To view it as numbers, use
the `zlink.host.*` instruments in [Runtime Metrics](#2-runtime-metrics).

#### 8.1.1 Waiting for Serving before accepting requests {#wait-for-serving}

Subscribe to runtime status and confirm `Serving` before accepting application requests. The first
status reflects the state at subscription time, so a runtime already in `Serving` requires no further
transition. A newer snapshot can supersede that first status. Check the readiness of any components
your application requires as described in [Wiring Operational Calls and Readiness](#5-wiring-operational-calls-and-readiness).

Finish the startup wait and end the observation once you confirm `Serving`. Keep request intake
disabled if you first see `Error` or `Stopped`, or if observation fails, is canceled, or ends before
you confirm readiness. Canceling observation leaves the runtime and other subscriptions running.

=== "C#/.NET"

    Compare `Status.State` from `ObserveAsync(cancellationToken)` with `ZLinkFrameworkRuntimeState.Serving`. Exit `await foreach` on success, or cancel the token to interrupt the wait. Treat an enumeration exception as a failed startup wait.

=== "C++"

    In the callback passed to `observe(capacity, observer)`, compare `status.state` with `framework_runtime_state_t::serving`. Release the returned observation handle when the wait ends.

=== "Java"

    Subscribe to the `Flow.Publisher` returned by `observe()`. In `onNext`, compare `status().state()` with `ZLinkFrameworkRuntimeState.SERVING`. Call `Flow.Subscription.cancel()` when confirmed or when canceling the wait. Treat `onError` or `onComplete` before `Serving` as a failed startup wait.

=== "Kotlin"

    From `observe().asFlow()`, compare `status().state()` with `ZLinkFrameworkRuntimeState.SERVING`. End collection when confirmed or when canceling the wait. Treat an exception during collection as a failed startup wait.

=== "Node/TypeScript"

    Compare `status.state` from `observe(signal)` with `ZLinkFrameworkRuntimeState.Serving`. Exit `for await` on success, or signal cancellation through `AbortSignal` to interrupt the wait. Treat rejection during async iteration as a failed startup wait.

### 8.2 Restarting with the same RoutingId

A server restarted immediately after forced termination with a fixed RoutingId can encounter the
previous process's active owner lease. Publishing the descriptor for the same MeshName and RoutingId
returns `REJECTED_CONFLICT` and fails host startup, so the host start call of every language ends
with a failure. Check the public runtime status after successful startup instead of treating an open
port as readiness.

Deployment should confirm the previous server's normal termination result before starting its
replacement. After forced termination, start a new process once the previous owner lease has expired.
The default owner lease TTL is 30 seconds and can be configured. After first observing the previous
lease invalid, the restarted node waits Location runtime §6.1's release wait (35 seconds by default)
and reclaims the same RID. The host start call finishes while runtime remains `Preparing` during the
wait. The node doesn't wait if the previous process shut down normally or if this is the first start
([MeshNode §3.3](../../../common/spec/server/03-spot-actor/03-mesh-node.en.md#33-fixed-rid)).
Starting while the previous lease remains valid after forced termination ends with a startup
error; supervisor restarts can succeed only after lease expiry. That lifecycle then waits again
until the release wait (35 seconds by default) passes. With defaults and normal clocks, termination
to `Serving` usually takes 60–65 seconds; observation delays or restarts can postpone it
([Location runtime §6.1](../../../common/spec/server/05-location-relocation/01-location-runtime.en.md#61-read-and-cas)).
Framework does not retry a valid-lease conflict or select another RoutingId within the same startup
operation. Also check that two processes are not using the same fixed RoutingId concurrently.

Normal shutdown cleans up the host's descriptors and owner lease. Forced termination may prevent
that cleanup, leaving the active claim until lease renewal stops and the lease expires. Check the
termination result to confirm that cleanup finished within the shutdown deadline. Process exit or a
shutdown call alone does not guarantee that an immediate restart can claim the same RoutingId.

### 8.3 Waking After Sleep or a Long Pause {#resume-after-pause}

This covers a whole process that stops and wakes up: a sleeping laptop, a paused virtual machine, a debugger breakpoint.
A host that uses a Location Store renews its registration periodically. With the defaults, when more than **8 seconds** pass
after the start of the previous renewal without the next one starting, the host does not simply carry on when it wakes up. Another
node may have re-created its Spots and Actors in the meantime. The time counts from the previous renewal, so a pause shorter than
8 seconds can also qualify.

1. It holds back new handler runs and renews its registration. For each connected node, it waits until the node answers or the
   connection closes. This check takes at most 15 seconds.
2. When its registration is valid and nothing else holds it back, it carries on with the Spots and Actors it still has.
3. If the registration expired or was replaced by another one, it **discards all of its Spots and Actors** and joins again. State
   held only in memory is lost. A registration stays valid for `OwnerLeaseTtl`, 30 seconds by default.
4. If the registration is valid and only one Spot or Actor moved to another node, it discards only that one.

A host that never paused does the same after a long loss of contact with both the Location Store and the other nodes. Where other
hosts can take over its Spots and Actors, it holds back new handler runs once 60 seconds (the default) have passed since the start
of its last successful renewal and no connected node has reported using the same Location Store. If there is still no such node for
the next 15 seconds, it discards everything, even though it could not confirm that its registration expired.

STREAM connections may drop as well. The client reconnects and logs in again. An app installed on a PC that sleeps should record
the state it cannot lose in its own storage, and read it back when it creates a Spot or an Actor. The exact rules are in
[Location runtime §5.1](../../../common/spec/server/05-location-relocation/01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin).

### 8.4 Operating System Connection Limits {#os-connection-limits}

Before deployment or load testing, check the operating system limits on the host, proxy, NAT gateway, and load generator. Include queued login connections in the concurrent connection target, and leave headroom for internal connections and other resources.

**Open files (`nofile`)** are file descriptors available to a process. Each concurrent STREAM client connection, internal mesh or Store socket, and log file consumes descriptors. The common Linux default soft limit of `1024` can be too low for services with many concurrent connections. Reaching a process limit produces `EMFILE`; reaching the system-wide file limit produces `ENFILE`. Add the target concurrent connections, internal sockets, log files, and other descriptors with headroom when setting the process limit. Also check the system-wide `fs.file-max` and the per-process ceiling `fs.nr_open`.

**Listen backlog** is the queue for TCP connections waiting to be accepted. A small backlog can delay or drop connections when many arrive in a short login burst. On Linux, check `net.core.somaxconn`, the cap for the completed connection queue, and `net.ipv4.tcp_max_syn_backlog`, which governs the SYN queue. The kernel cap also affects the backlog requested by the application.

**Ephemeral outbound ports** are used by each TCP connection from a source IP to a destination `IP:port`, consuming a `(source IP, source port, destination IP, destination port)` tuple. This includes server connections to other mesh nodes, the Location Store, authentication or DB backends, and connections from a proxy or load balancer to an application server. The OS ephemeral port range limits the number of simultaneous connections for one source IP and one destination `IP:port`. Example defaults are `32768..60999` on Linux (about 28,232 ports) and `49152..65535` for the Windows TCP dynamic range (16,384 ports). The number actually available at once may be lower than the full range. A load generator, L4/L7 proxy, or NAT gateway making tens of thousands of connections from one source IP to one server address and port can hit this limit first. For example, 50,000 concurrent connections may exceed what one source IP can provide even after expanding its ephemeral range; distribute connections across source IPs or destination server ports.

| Platform | Where to check or adjust |
|---|---|
| Linux | `ulimit -n`, systemd unit `LimitNOFILE=`, `/etc/security/limits.conf` for PAM sessions; `sysctl` values `fs.file-max`, `fs.nr_open`, `net.core.somaxconn`, `net.ipv4.tcp_max_syn_backlog`, and `net.ipv4.ip_local_port_range` |
| Windows | `netsh int ipv4 show dynamicport tcp` and `netsh int ipv4 set dynamicport tcp`; `MaxUserPort` and `TcpTimedWaitDelay` for legacy configurations; container-to-host port mappings |
| macOS | `launchctl limit maxfiles`, `ulimit -n`, `kern.ipc.somaxconn`, `net.inet.ip.portrange.first` and `net.inet.ip.portrange.last` |

For containers, check the process `nofile` ulimit, host-wide limits, and port mappings separately. The scope of a setting and whether a restart is required depend on the init system, container runtime, and OS version; verify the effective values in the deployment environment.

## 9. Related Documents

- Runnable verification examples for this chapter's contract: `13. Interface Catalog`
  chapter §7 — the verification class `FrameworkRuntimeContracts`
- The formal contract:
  [Complete Host Relocation Flow](../../../common/spec/server/05-location-relocation/05-host-relocation-flow.en.md) ·
  [Runtime Metrics](../../../common/spec/server/06-observability/02-runtime-metrics.en.md)
- Status observation and diagnostics: the `11. Monitoring` chapter
- The Spot where the application decides the relocation boundary:
  [06-spot §7](37-relocation.en.md#3-when-state-is-captured--the-factory-registration-decides)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>
