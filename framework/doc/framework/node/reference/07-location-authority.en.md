# 07. Location authority

[Reference index](README.en.md)

This category covers Location Store registration, `ZLinkLocationOptions` tuning, and
the entry points `ZLinkLocationReadiness` and `ZLinkLocationRuntimeQuery`
(`ZLINK_LOCATION_RUNTIME_QUERY`) provide. The exact signatures are owned by the
[Location Store provider exact interface](../../common/spec/server/languages/node/interfaces/08-location-maintenance.en.md),
the
[NestJS host adapter exact interface](../../common/spec/server/languages/node/interfaces/07-nestjs-host.en.md),
and the
[Location operational query and observability exact interface](../../common/spec/server/languages/node/interfaces/03-location-observability.en.md)
(Korean-only).

---

## Location Store registration (configuration time)

A host that uses distributed discovery, Instance Spot cold activation, or Actor/Spot relocation
registers a Store implementation at the root.

```ts
zlinkFramework()
  .addLocationStore(new ZLinkEtcdLocationStore({
    endpoints: ["http://127.0.0.1:2379"],
    namespace: "game",
  })); // registers a provider that stores small opaque location records
```

**Options.** This call carries the following modifiers.

| Modifier | Default | Meaning |
| --- | --- | --- |
| `.addLocationStore(store: ZLinkLocationStore)` | Without it, distributed discovery/relocation is unavailable | One Store providing exact read, conditional atomic write (`write`), and bounded prefix scan (`scan`) |
| `ZLinkEtcdLocationOptions.endpoints` | Required (at least one) | The etcd client addresses. All `http://` or all `https://` |
| `.namespace` | Required | The name that separates records when several services share one store. 1 to 64 UTF-8 bytes |
| `.tls`, `.credentials` | None | The certificates and the etcd user authentication |
| `.operationTimeoutMs` | 5000 | The time limit of one operation |

**Completion result.** Registers synchronously with no return value. Register exactly one
Store — registering a second one, or having none where one is needed, surfaces as a configuration
error in startup validation. If a Store has `dispose()`, the Framework first shuts down the
dependent runtime and then calls it exactly once.

**When to use.** A node that only uses manual peers and needs no distributed location feature can
start by omitting this entry. Besides the official etcd provider, another provider implementing
the same `ZLinkLocationStore` (depending only on the opt-in package
`@zlink-systems/framework-provider-abstractions`) can also be registered.

---

## `configureLocations()` (configuration time)

Tunes owner lease, polling, route-cache, and message-follow windows.

```ts
zlinkFramework().configureLocations()
  .ownerLeaseTtlMs(20_000)
  .messageFollowDurationMs(30_000);
```

**Options.** Commonly tuned values are as follows.

| Modifier | Default | Meaning |
| --- | --- | --- |
| `.ownerLeaseRenewIntervalMs(value)` / `.ownerLeaseTtlMs(value)` / `.ownerLeaseFencingMarginMs(value)` / `.ownerLeaseRenewTimeoutMs(value)` | 5000 / 15000 / 5000 / 3000 | The owner lease's renewal interval and TTL (ms). Must satisfy `max(renewInterval, renewTimeout) + renewTimeout < ttl - fencingMargin` |
| `.pollingIntervalMs(value)` | 1000 | The Store status-check interval |
| `.storeFailureGraceMs(value)` | 30000 | The grace period tolerating a Store failure |
| `.routeCacheMaxAgeMs(value)` / `.messageFollowDurationMs(value)` | 15000 / 30000 | `0` disables the feature. If both are positive, cache age must be at least 5 seconds smaller than message follow duration |

**Completion result.** Each modifier is a synchronous fluent call returning
`ZLinkLocationOptions`. If the lease/polling values are 0 or below, or violate the inequality
above, it surfaces in startup validation before socket bind.

Relocation has no separate participant, record, callback-concurrency, or in-flight-byte cap.
Target staging briefly acquires the host's shared Application Job Queue reservation before
receive, returns it after finite durable handoff, and later acquires live permits progressively
for runnable turns. Core memory accounting, frame-size, and Store limits still apply. See
[Relocation Flow §5.3](../../common/spec/server/05-location-relocation/04-relocation-flow.en.md#53-no-relocation-specific-capacity-limit).

**When to use.** Adjust this only when the defaults do not fit the deployment environment
(network latency, Store response time).

---

## `isPeerReady` (ZLinkLocationReadiness)

Checks whether a peer of a specific MeshName/role (optionally a specific node) is ready.

```ts
const ready = await locationReadiness.isPeerReady("play", ZLinkLocationRole.Spot);
```

**Options.** This call carries the following modifiers.

| Modifier | Default | Meaning |
| --- | --- | --- |
| `nodeRid` | Omitted (based on the entire role) | Narrows the check to a specific node |
| `signal` | None | Cancels only the waiter of this `Promise` |

**Completion result.** Returns `Promise<boolean>`. Reports only readiness, with no separate
failure kind.

**When to use.** Use this for startup ordering control or a health check that waits until a peer
of a specific role is ready.

---

## `getStatus` (ZLinkLocationRuntimeQuery)

Checks the Location runtime's own status (Store connection, owner lease renewal).

```ts
const status = await locationQuery.getStatus();
```

**Options.** This entry point only has an optional `signal`.

**Completion result.** Returns `ZLinkLocationRuntimeStatus`. It consists of fields indicating
Store connection and owner lease renewal status.

**When to use.** Use this to diagnose the health of the Location infrastructure itself. Use
`isPeerReady` to check whether a specific peer is ready.

---

## `listTopology` / `listServiceSummaries` (ZLinkLocationRuntimeQuery)

Queries registered node topology or per-MeshName service summaries, page by page.

```ts
const page = await locationQuery.listTopology(
  { meshName: "play", state: ZLinkLocationTopologyState.Ready },
  { pageSize: 200 },
);
```

**Options.** Both calls take the following modifiers.

| Modifier | Default | Meaning |
| --- | --- | --- |
| filter (`ZLinkLocationTopologyFilter`/`ZLinkLocationServiceSummaryFilter`) | Everything (every field omitted) | Narrows results by MeshName/NodeRid/State |
| `page.pageSize` | 100 | An integer in range 1..1000 |
| `page.continuationToken` | Omitted (first page) | The opaque token the previous response returned. The application does not interpret it directly or reuse it in a different query |

**Completion result.** Returns `ZLinkLocationPage<T>`. No continuation token means the last page.
Internal information such as Store key/version, owner lease generation, or the descriptor payload
is not returned.

**When to use.** Use this in an operational tool to query registered nodes or service status in a
human-readable form. Use the status-query entry in the topology-discovery category for
real-time availability of a single MeshName/ChannelName.

---

See the
[Location Store provider exact interface](../../common/spec/server/languages/node/interfaces/08-location-maintenance.en.md)
and the
[Location operational query and observability exact interface](../../common/spec/server/languages/node/interfaces/03-location-observability.en.md)
(Korean-only) for the full rationale.
