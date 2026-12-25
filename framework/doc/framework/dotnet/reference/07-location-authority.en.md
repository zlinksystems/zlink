# 07. Location authority

[Reference index](README.en.md)

This category covers Location Store registration, tuning `ZLinkLocationOptions`, and
the entry points `IZLinkLocationReadiness` and `IZLinkLocationRuntimeQuery` provide. The exact
signatures are owned by the
[Location configuration and operations exact interface](../../common/spec/server/languages/dotnet/interfaces/08-location-maintenance.en.md)
and the
[Official etcd Location Store exact interface](../../common/spec/server/languages/dotnet/interfaces/08-location-provider-etcd.en.md)
(both Korean-only).

---

## Location Store registration (configuration time)

A host that uses distributed discovery, Instance Spot cold activation, or Actor·Spot relocation
registers Store implementations at the root.

```csharp
services.AddZLinkFramework(options =>
{
    options.AddLocationStore(
        new ZLinkEtcdLocationStore(o =>
        {
            o.Endpoints.Add("http://127.0.0.1:2379");
            o.Namespace = "game";
        })); // registers a provider that stores small opaque location records
});
```

**Options.** The following modifiers attach to this call.

| Modifier | Default | Meaning |
| --- | --- | --- |
| `.AddLocationStore(IZLinkLocationStore)` | without it, distributed discovery·relocation is unavailable | one Store providing exact read, conditional atomic batch, and bounded snapshot scan |
| `ZLinkEtcdLocationOptions.Endpoints` | Required (at least one) | The etcd client addresses. All `http://` or all `https://` |
| `.Namespace` | Required | The name that separates records when several services share one store. 1 to 64 UTF-8 bytes |
| `.Tls`, `.Credentials` | None | The certificates and the etcd user authentication |
| `.OperationTimeout` | 5 seconds | The time limit of one operation |

**Completion.** Registers synchronously with no return value. Register exactly one
Store — registering a second one, or having none where one is needed, surfaces as
`ZLinkConfigurationException` during host startup validation. If an option violates its condition,
the constructor rejects it with `ArgumentException` before connecting to etcd.

**When to use it.** A node that only uses manual peers and needs no distributed location
capability can omit this entry and still start. Besides the official etcd provider, any other provider implementing
the same `IZLinkLocationStore` can also be
registered. After registration, the application does not call Store operations directly or
swap·dispose the Store.

---

## `ConfigureLocations()` (configuration time)

Tunes the owner lease, polling, route-cache, and message-follow windows.

```csharp
services.AddZLinkFramework(options =>
{
    ZLinkLocationOptions locations = options.ConfigureLocations();
    locations.OwnerLeaseTtl = TimeSpan.FromSeconds(20);
    locations.MessageFollowDuration = TimeSpan.FromSeconds(30);
});
```

**Options.** Commonly tuned values:

| Modifier | Default | Meaning |
| --- | --- | --- |
| `OwnerLeaseRenewInterval` / `OwnerLeaseTtl` / `OwnerLeaseFencingMargin` / `OwnerLeaseRenewTimeout` | 5s / 30s / 5s / 3s | the owner lease renewal interval and validity period. Must satisfy `max(OwnerLeaseRenewInterval, OwnerLeaseRenewTimeout) + OwnerLeaseRenewTimeout < OwnerLeaseTtl - OwnerLeaseFencingMargin` |
| `PollingInterval` | 1 second | the interval for checking Store state |
| `StoreFailureGrace` | 30 seconds | the grace period for tolerating Store failure |
| `RouteCacheMaxAge` / `MessageFollowDuration` | 15s / 30s | 0 turns the feature off. If both are positive, cache age must be at least 5 seconds less than Message Follow duration |

**Completion.** A synchronous setting. Lease·polling values of 0 or less, or violating the
inequality above, surface during host startup validation before socket bind.

Relocation has no separate participant, record, callback-concurrency, or in-flight-byte cap.
Target staging briefly acquires the host's shared Application Job Queue reservation before
receive, returns it after finite durable handoff, and later acquires live permits progressively
for runnable turns. Core memory accounting, frame-size, and Store limits still apply. See
[Relocation Flow §5.3](../../common/spec/server/05-location-relocation/04-relocation-flow.en.md#53-no-relocation-specific-capacity-limit).

**When to use it.** Adjust it only when the defaults do not fit the deployment environment
(network latency, Store response time).

---

## `IsPeerReadyAsync`

Checks whether a peer for a specific MeshName·role (optionally a specific node) is ready.

```csharp
bool ready = await locationReadiness.IsPeerReadyAsync(
    "play",
    ZLinkLocationRole.Spot,
    nodeRid: null,
    ct);
```

**Options.** The following modifier attaches to this call.

| Modifier | Default | Meaning |
| --- | --- | --- |
| `nodeRid` | `null` (checks against the whole role) | narrows the check to a specific node |

**Completion.** Returns a `bool`. It reports only readiness, with no separate failure kind.

**When to use it.** Use it for startup-order control or a health check that waits until a
specific role's peer is ready.

---

## `GetStatusAsync`

Checks the Location runtime's own state (Store connection, owner lease renewal).

```csharp
ZLinkLocationRuntimeStatus status = await locationQuery.GetStatusAsync(ct);
bool healthy = status.StoreHealthy && status.OwnerLeaseHealthy;
```

**Options.** This entry point has no modifiers — it only takes a `CancellationToken`.

**Completion.** Returns a `ZLinkLocationRuntimeStatus`. `StoreHealthy` and `OwnerLeaseHealthy`
report the Store connection and owner lease renewal state respectively, and
`LastRefreshAt`/`OwnerLeaseRenewedAt` give the last refresh time.

**When to use it.** Use it to diagnose the health of the Location infrastructure itself. For a
specific peer's readiness, use `IsPeerReadyAsync`.

---

## `ListTopologyAsync` / `ListServiceSummariesAsync`

Queries registered node topology or per-MeshName service summaries page by page.

```csharp
ZLinkLocationPage<ZLinkLocationTopologyEntry> page = await locationQuery.ListTopologyAsync(
    new ZLinkLocationTopologyFilter(MeshName: "play", State: ZLinkLocationTopologyState.Ready),
    new ZLinkPageRequest(PageSize: 200),
    ct);
```

**Options.** Both calls take the following modifiers.

| Modifier | Default | Meaning |
| --- | --- | --- |
| filter (`ZLinkLocationTopologyFilter`/`ZLinkLocationServiceSummaryFilter`) | everything (all fields `null`) | narrows results by MeshName·NodeRid·State |
| `page.PageSize` | 100 | range 1..1000 |
| `page.ContinuationToken` | `null` (first page) | the opaque token a previous response returned. The application does not interpret it or reuse it for a different query |

**Completion.** Returns a `ZLinkLocationPage<T>`. A `null` `ContinuationToken` means the last
page. It does not return internal information such as Store key·version, owner lease
generation, or descriptor payload.

**When to use it.** Use it in operational tooling to query registered nodes or service status in
a human-readable form. For real-time availability of a single MeshName·ChannelName, use the
topology-discovery category's status-query entry.

---

The full basis is the
[Location configuration and operations exact interface](../../common/spec/server/languages/dotnet/interfaces/08-location-maintenance.en.md) and the
[Official etcd Location Store exact interface](../../common/spec/server/languages/dotnet/interfaces/08-location-provider-etcd.en.md)
(both Korean-only).
