# Node.js Foundation Types And Configuration Public Interface

[Interface table of contents](README.en.md) · [Node.js contract table of contents](../README.en.md)

This document fixes the TypeScript declarations related to
foundation types and configuration that `@zlink-systems/framework` and
`@zlink-systems/nestjs` export in ZLink Framework. Behavioral meaning is
owned by the [common spec](../../../README.en.md) — this document
only defines names, generics, overloads, inheritance, members,
parameters, and return types.

## 1. Common Identifiers And Serialization Utility

```ts
export type ActorId = string;
export type SpotId = string;

export interface ActorRef {
 readonly actorId: ActorId;
 readonly objectGeneration: bigint;
 readonly meshName: string;
 readonly nodeRid: RoutingId;
}

export interface SpotRef {
 readonly spotId: SpotId;
 readonly objectGeneration: bigint;
 readonly meshName: string;
 readonly nodeRid: RoutingId;
}

export declare enum ZLinkObjectRole {
 None = "none",
 Client = "client",
 Server = "server"
}

export declare enum ZLinkUserSpotExecutionMode {
 SpotWide = "spot_wide",
 PerActor = "per_actor"
}

export declare enum ZLinkSpotRelocationCoordinationMode {
 FrameworkManaged = "framework_managed",
 ApplicationSignaled = "application_signaled"
}

export declare enum ZLinkCoreHwmProfile {
 Compact = "compact",
 LowLatency = "low_latency",
 Balanced = "balanced",
 Throughput = "throughput"
}

export declare enum ZLinkApplicationJobQueueProfile {
 Compact = "compact",
 LowLatency = "low_latency",
 Balanced = "balanced",
 Throughput = "throughput"
}

export declare enum ZLinkFrameworkErrorKind {
 NotFound = 0,
 AlreadyExists = 1,
 TypeMismatch = 2,
 NotConfigured = 3,
 Rejected = 4,
 Unavailable = 5,
 DeadlineExceeded = 6,
 ShuttingDown = 7,
 ProtocolError = 8,
 InvalidOperation = 9,
 DataLost = 10,
 InternalFailure = 11
}

export declare class ZLinkFrameworkException extends Error {
 readonly kind: ZLinkFrameworkErrorKind;
}

export declare function isZLinkMessage(value: unknown): value is ZLinkMessage;

export type ZLinkMessageFlowLogMode = "off" | "errors" | "normal" | "detailed";

export declare const MESSAGE_FLOW_MODE_RANK: Record<ZLinkMessageFlowLogMode, number>;

export type RoutingId = string;

export type Type<T = unknown> = new (...args: never[]) => T;
```

Before an ordinary multiplexed channel receive or claim, the Node runtime acquires one permit from
the host-wide Application Job Queue. The permit is held while the job is reserved or queued and is
returned at the user callback's actual first instruction; a running or awaited handler is not
counted. Only a terminal reply or error completion identifiable before ordinary receive may bypass
the permit. Other control and malformed input acquires and then releases one during processing.
Saturation waits cancellably without reject, drop, busy spin, or an unbounded side queue. Node adds
no language-specific fixed raw-receive reservation count.

## 2. Registration, Topology, And Relocation Builder

```ts
export interface ZLinkActorRelocationAdapter<TActor extends ZLinkActor> {
 capture(actor: TActor, signal: AbortSignal): Promise<Uint8Array>;
 restore(actor: TActor, payload: Uint8Array, signal: AbortSignal): Promise<void>;
}

export interface ZLinkSpotRelocationAdapter<TSpot extends ZLinkSpot | ZLinkInstanceSpot> {
 capture(spot: TSpot, signal: AbortSignal): Promise<Uint8Array>;
 restore(spot: TSpot, payload: Uint8Array, signal: AbortSignal): Promise<void>;
}

export interface ZLinkActorFactoryBuilder<TActor extends ZLinkActor> {
 disableRelocation(): void;
 recreateOnRelocation(): void;
 preserveStateWith(adapterType: Type<ZLinkActorRelocationAdapter<TActor>>): void;
}

export interface ZLinkUserSpotFactoryBuilder<TSpot extends ZLinkSpot> {
 stableTypeLimit(limit: number): this;
 executionMode(mode: ZLinkUserSpotExecutionMode): this;
 relocationCoordinationMode(mode: ZLinkSpotRelocationCoordinationMode): this;
 disableRelocation(): void;
 recreateOnRelocation(): void;
 preserveStateWith(adapterType: Type<ZLinkSpotRelocationAdapter<TSpot>>): void;
}

export interface ZLinkInstanceSpotFactoryBuilder<TSpot extends ZLinkInstanceSpot> {
 stableTypeLimit(limit: number): this;
 disableRelocation(): void;
 recreateOnRelocation(): void;
 preserveStateWith(adapterType: Type<ZLinkSpotRelocationAdapter<TSpot>>): void;
}

export interface ZLinkBoundSession {
 send(message: unknown): ZLinkBoundSessionSendCall;
 disconnect(signal?: AbortSignal): Promise<void>;
}

export interface ZLinkBoundSessionSendCall {
 metadata(key: string, value: string): this;
 submit(): Promise<void>;
}

export interface ZLinkChannelClient {
 sendToChannel(channelName: string, message: unknown): ZLinkSendCall;
 requestToChannel(channelName: string, request: unknown): ZLinkChannelRequestCall;
}

export interface ZLinkMeshPeerConnection {
 readonly endpoint: string;
 readonly expectedRoutingId?: RoutingId;
}

export interface ZLinkMeshPeerConnections {
 connect(endpoint: string): void;
 connect(expectedRoutingId: RoutingId, endpoint: string): void;
 disconnect(endpoint: string): void;
 listConnections(): readonly ZLinkMeshPeerConnection[];
}

export interface ZLinkMeshChannelBuilder {
 client(): ZLinkMeshChannelClientBuilder;
 server(): ZLinkMeshChannelServerBuilder;
}

export interface ZLinkMeshChannelClientBuilder {
}

export interface ZLinkMeshChannelServerBuilder {
 setWeight(weight: number): this;
 addHandlerGroup(groupName: string): this;
 addSendHandler<TMessage>(handlerType: Type<ZLinkSendHandler<TMessage>>): this;
 addRequestHandler<TRequest, TReply>(handlerType: Type<ZLinkRequestHandler<TRequest, TReply>>): this;
}

export interface ZLinkMeshNodeSocketConfig {
 sendHighWaterMark: bigint;
 receiveHighWaterMark: bigint;
 receiveTimeoutMs?: number;
}

export interface ZLinkMeshNodeBuilder {
 channel(channelName: string): ZLinkMeshChannelBuilder;
 listen(endpoint: string): this;
 listen(port?: number): this;
 setBindHost(bindHost: string): this;
 setAdvertiseHost(advertiseHost: string): this;
 routingId(routingId: RoutingId): this;
 setRoutingIdPrefix(prefix: string): this;
 setPlacementWeight(weight: number): this;
 setActorLimit(limit: number): this;
 setSpotLimit(limit: number): this;
 setActivationConcurrency(limit: number): this;
 setInstanceSpotIdleTimeout(timeoutMs: number): this;
 objects(): ZLinkMeshObjectRoleBuilder;
 configureRouterSocket(): ZLinkMeshNodeSocketConfig;
 peerConnections(): ZLinkMeshPeerConnections;
 setDefaultRequestTimeout(timeoutMs: number): this;
 addRouteSendHandler<TMessage>(handlerType: Type<ZLinkRouteSendHandler<TMessage>>): this;
 addRouteRequestHandler<TRequest, TReply>(handlerType: Type<ZLinkRouteRequestHandler<TRequest, TReply>>): this;
}

export interface ZLinkMeshObjectRoleBuilder {
 client(): ZLinkMeshObjectClientBuilder;
 server(): ZLinkMeshObjectServerBuilder;
}

export interface ZLinkMeshObjectClientBuilder {
}

export interface ZLinkMeshObjectServerBuilder {
 addEntrySpot<TEntrySpot extends ZLinkEntrySpot>(entrySpotType: Type<TEntrySpot>, actorType: string): this;
 addSpotFactory<TSpot extends ZLinkSpot>(
 spotType: string,
 implementation: Type<TSpot>,
 configure: (builder: ZLinkUserSpotFactoryBuilder<TSpot>) => void): this;
 addInstanceSpotFactory<TSpot extends ZLinkInstanceSpot>(
 instanceSpotType: string,
 implementation: Type<TSpot>,
 configure: (builder: ZLinkInstanceSpotFactoryBuilder<TSpot>) => void): this;
 addActorFactory<TActor extends ZLinkActor>(
 actorType: string,
 factoryType: Type<ZLinkActorFactory<TActor>>,
 configure: (builder: ZLinkActorFactoryBuilder<TActor>) => void): this;
}

export interface ZLinkNetworkOptions {
 bindHost: string;
 advertiseHost?: string;
}

export interface ZLinkClientServerChannelRoleBuilder {
 client(): ZLinkClientServerChannelClientBuilder;
 server(): ZLinkClientServerChannelServerBuilder;
}

export interface ZLinkClientServerChannelClientBuilder {
 connect(endpoint: string): this;
}

export interface ZLinkClientServerChannelServerBuilder {
 listen(port?: number): this;
 setBindHost(bindHost: string): this;
 setAdvertiseHost(advertiseHost: string): this;
 setWeight(weight: number): this;
 addHandlerGroup(groupName: string): this;
 addSendHandler<TMessage>(handlerType: Type<ZLinkSendHandler<TMessage>>): this;
 addRequestHandler<TRequest, TReply>(handlerType: Type<ZLinkRequestHandler<TRequest, TReply>>): this;
}

export interface ZLinkCodecExtension {
 register(codecs: ZLinkCodecRegistrar): void;
}

export interface ZLinkCodecRegistrar {
 addSerializer(contentType: string, serializer: ZLinkMessageSerializer): this;
 addSerializer(
 contentType: string,
 serializer: ZLinkMessageSerializer,
 canSerialize: (declaredType: Type) => boolean): this;
 addStreamCodec(contentType: string, codec: unknown): this;
}

export interface ZLinkCodecRegistryBuilder {
 use(extension: ZLinkCodecExtension): this;
}
```

The `actorType` of `addEntrySpot` is the Actor stable type that Entry Spot type accepts, named the same way as the `actorType` of `addActorFactory`. The TypeScript Actor type argument doesn't survive at run time, so Node.js learns the accepted type from this value. [Actor model §6.3](../../../03-spot-actor/04-actor-model.en.md#63-selecting-mesh-and-placement-target) owns new-Actor candidate selection.

The codec registrar's `contentType` takes a parameter-free ASCII `type/subtype`. At
startup, the registry removes leading and trailing SP and TAB and converts ASCII uppercase
letters to lowercase. The result is the canonical content type used as the registry key.
A parameter, whitespace inside the value, or a non-ASCII token is rejected with
`ZLinkConfigurationException`. If the same canonical content type is registered again,
the last registration replaces the earlier one.

A value received from the framework service wire must already be canonical. Another
representation completes with `ZLinkFrameworkErrorKind.ProtocolError`.

The two-argument `addSerializer(contentType, serializer)` registers a fallback serializer
that matches every declared message type. The three-argument overload passes the message
type declared at the send call site to `canSerialize`. If several registrations match, the
serializer registered later is used. If none matches, the JSON serializer is used. A member
such as `serializer.canSerialize(value)` that inspects a runtime value isn't part of this
contract. A serializer selected by type supplies that condition as the registrar's third
argument, `(declaredType) => boolean`.

The registry doesn't change after startup. Send-selection results are stored for up to 1,024
declared types. Reaching the limit doesn't evict existing entries. Each type first seen after
the limit is re-evaluated against the registration list on every send, and its result isn't
stored.

The receive path performs an serializer lookup using the canonical content type from
the wire. An unregistered or noncanonical value isn't reinterpreted as JSON and completes
with `ZLinkFrameworkErrorKind.ProtocolError`.

Entry Spot registration only takes the implementation type and the Actor stable
type that Entry Spot accepts. The Entry
Spot's `SpotId` is issued by the framework in the format
`<prefix>-entry-<lowercase-canonical-uuid-v4>`. An option for the
caller to specify a fixed `RoutingId` or `SpotId` isn't provided.

After `channel(channelName)`, exactly one of `client()` or `server()`
is called. The Client builder has no additional per-role setting, and
only the Server builder provides `setWeight(...)` and handler
registration. So an incorrect role configuration is blocked at the
TypeScript type stage instead of being deferred to runtime validation.
A MeshNode with no Server membership can also start. On
`addClientServerChannel(channelName)`, client starts send/request, and
server only performs processing of received send/request and reply. The
ClientServer builder can call one or both of `client()` and `server()`,
but each role is registered at most once. The two roles of the same
ChannelName share one topology through separate registrations under the
`(ChannelName, Role)` key, and duplicating the same role is a startup
error. The RouteMesh single-role-selection and
[ChannelName](../../../00-foundation/02-glossary.en.md#channelname) conflict rule
don't change.

An automatic [RouteMesh](../../../00-foundation/02-glossary.en.md#routemesh)
compares RID in canonical byte order, and only the
[MeshNode](../../../00-foundation/02-glossary.en.md#meshnode) with the smaller RID
connects to the counterpart endpoint. A manual topology can connect
from one or both sides depending on application endpoint configuration.
If bidirectional connection or automatic discovery contention/a stale snapshot produces two pipes
for the same RID, the common rule in
[channel topology](../../../02-channel-transport/01-channel-topology.en.md) applies.

A peer connection isn't needed only when both MeshNodes are Object
Client and neither has RouteMesh Channel Server membership. The same
applies when only Channel Client membership is registered. If either
side has Channel Server membership, including weight `0`, the
connection is made and liveness is kept. ClientServer and classic
fanout registration are separate physical topologies, so they aren't
included in this judgment.

A Client can use manual endpoint and location store
[automatic discovery](../../../00-foundation/02-glossary.en.md#automatic-discovery)
together. If the two sources point to the same
endpoint there is one connection
([ClientServer §3.1](../../../02-channel-transport/03-client-server-channel.en.md#31-only-the-client-starts-a-connection-to-the-server)). In both
automatic and manual, only Client connects to server — Server doesn't
look for a client endpoint or start an outbound connect.

If both Client and Server are registered on the same process, a local
Server that opened its listener is also a candidate on equal footing
with a remote Server. The same
[Ready](../../../00-foundation/02-glossary.en.md#ready) and weight
conditions apply — there's no local priority or remote
exclusion. Even when a local Server is selected, the actual transport
message is delivered from the Client DEALER to the Server ROUTER,
without bypassing codec, HWM, timeout, cancellation, correlation, or
terminal completion via a direct handler call.

The factory configure callback sets options and relocation policy on
one builder. The callback must call exactly one of
`disableRelocation()`, `recreateOnRelocation()`, `preserveStateWith(...)`.
Omitting it or calling more than one is a configuration error before
socket bind. The Actor builder only takes an Actor adapter, and the
User/Instance Spot builder only takes a Spot adapter.

`ZLinkUserSpotExecutionMode.PerActor` only allows
`recreateOnRelocation()`. Registering a different policy together is a
startup configuration error before socket bind. A PerActor Spot is a
stateless execution shell, and the Actor policy and adapter each handle
Actor state. Shared state and Spot-level schedules that must be kept
are placed in an external store the application owns, such as Redis or
a database. The target's runtime-private shell uses the same public
Spot ID and object generation, and isn't exposed to public lookup
before Spot authority. After the authority switch, `ToSpot`, Create,
and Join use the target, and `ToActor` uses the current owner per
Actor. A stale source route is relayed while preserving operation
identity, generation, deadline, correlation, and reply route. The
1-second window from Actor queue seal to target admission is an
operational goal — exceeding it doesn't cancel or roll back the
relocation.

If `relocationCoordinationMode` is omitted, it's `FrameworkManaged`.
`ApplicationSignaled` is only allowed with `SpotWide`, and registering
it together with `PerActor` is a startup configuration error before
socket bind. The Spot callback is optional, and treated as a no-op if
absent.

The adapter exchanges application state only as `Uint8Array` opaque
bytes, and doesn't use typed state, a separate contract identifier, or
a message wrapper. The framework only calls the adapter in
`preserveStateWith(...)`'s cross-node materialization. An Actor adapter
is used for maintenance handoff, remote User/Entry Spot join, and each
Actor participant of a whole User Spot relocation. A
[Spot](../../../00-foundation/02-glossary.en.md#spot) adapter is used for the Spot
root of a whole User Spot and cross-node User/Instance Spot
materialization. The adapter isn't called on a same-node join/
relocation, and a `DisableRelocation` cross-node operation is rejected
before `capture(...)`. A `RecreateOnRelocation` policy also doesn't
capture/restore the application payload.

The target finishes restore and accepted journal staging before the
owner commit, without running an application handler. After the owner
commit and lifecycle callback, the saved existing work is put on the
actual queue first, and the relocation temporary queue's work is moved
after that. Once temporary queue registration is removed and dispatch
is switched atomically, the target opens as `"ready"`. Source cleanup,
the `"completed"` record don't block the target's message processing. Infrastructure
relocation doesn't call the Entry Spot's join/leave callback. If the
target process terminates after `"ready"`, it's handled as ordinary
owner loss, and the previous relocation payload isn't automatically
replayed. A public phase API for manipulating this barrier isn't
provided.

A cutover-submit result alone does not reopen source dispatch after `RelayReady`. A
successful source `Preserve` fence resumes retained work at the source under
[common relocation §4.4](../../../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover). Target cutover verification and owner CAS follow [common relocation §4.4](../../../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).
`relocationCutoverWaitTimeoutMs` (default 1,000 ms) is the cutover-wait Warning threshold.

On a retry within the same source and target process, factory and
`restore(...)` can be called more than once. `capture(...)` can also be
repeated before the [authority](../../../00-foundation/02-glossary.en.md#authority)
commit. Only the current owner and attempt fence can commit completion
and open admission. Since the callback doesn't add a relocation ID,
application restore and capture must be retry-safe, and exactly-once
external side effect isn't guaranteed. If `capture(...)` throws or ends
with a rejected Promise, the relocation attempt isn't published, and
admission is restored after durable abort and source normalization. A
`restore(...)` failure discards the target staging and keeps the source
owner, and can be retried with the same payload on the same target
process. A different target isn't automatically selected. The
framework immediately copies the capture result, and passes an
independent `Uint8Array` per restore. If the adapter needs to keep the
payload after the async call, it must copy it directly.

The `Uint8Array` `capture(...)` returns has no relocation-adapter-specific
size cap, and a zero-length one is a valid application payload. The
framework doesn't record the payload in a store; it
splits the payload in source memory into chunks of at most
`relocationPayloadChunkLimitBytes` and sends them directly over the
source–target ordered mesh connection. If the JavaScript
runtime returns `null`, `undefined`, or a non-`Uint8Array` value, it's
treated as an adapter failure and isn't turned into an empty payload.
The framework copies the resolved array right after the callback
completes, so the adapter changing that array after completion doesn't
affect the stored payload. Each restore attempt receives a new
`Uint8Array` copy independent of the instance the factory newly
created. A failed instance's or a previous attempt's payload array
isn't reused in the next attempt.

If `capture(...)` or `restore(...)` ends with a throw, reject, or an
invalid return value before `RelayReady` reaches its accepted state, and
every allowed attempt is used up, it's classified as
`StateIncompatible`. If the framework cancels a callback due to the
operation deadline, `DeadlineExceeded` is used, and stale attempt
cancellation can't commit a terminal result. A source capture failure
releases the reversible seal after durable abort, and a target restore
failure discards the staging instance. Before every target fails, a
replacement can be attempted within the
[deadline](../../../00-foundation/02-glossary.en.md#deadline). Location Store,
authority CAS, recovery transport, and teardown failure aren't adapter
failures — they're classified as `StoreUnavailable`,
`RelocationFailed`, or `TeardownFailed` for that phase.

Actor maintenance on Entry Spot and a `PerActor` User Spot doesn't call
an application membership callback. It restores Actor state/queue/timer,
commits Authority/membership, and then starts target message
processing. [Session–Actor binding §8.2](../../../04-session/02-session-actor-binding.en.md#82-control-messages-42-43-44) owns relocation route updates for a bound Session. The `PerActor` Spot policy
only allows `RecreateOnRelocation` and doesn't register a Spot adapter.

Relocated terminal reply accounting uses internal command ID 46
`replyRelayAck`. This command only has a stable relocation ID,
operation ID, matching request-source fence (owner ID, lease generation,
node RID, node generation), and status — it doesn't carry payload or
metadata. A physical connection close isn't terminal evidence. Only the
matching request-source lease expiry stored in an ACK or accepted record
completes terminal accounting — there's no public ACK API.

`setInstanceSpotIdleTimeout(timeoutMs)` sets the reference time for
cleaning up an idle Instance Spot, in milliseconds. The default is `0`,
and `0` means no cleanup. The allowed range is `0` and positive values
— a negative value, a non-integer value, and a value outside the safe
integer range are startup configuration errors. The value is fixed
before the MeshNode lifecycle starts, and a runtime setter isn't
provided. It's a separate setting from the STREAM worker's
`idleTimeoutMs`, and they don't inherit each other's value. Only
Instance Spot is a cleanup target — Entry Spot and User Spot aren't
affected by this setting. The idle judgment condition, the delivery of
`ZLinkSpotCloseReason.IdleEvicted`, and the cold-activation rule after
cleanup are owned by
[Spot Model §6.2](../../../03-spot-actor/01-spot-model.en.md#62-cleaning-up-an-idle-instance-spot).

The fully encoded MeshNode descriptor the framework builds from every
registration must be at most 1 MiB. Spot type and stateful object
capability collection are each at most 1024. The runtime validates the
completed descriptor all at once before socket bind. Exceeding the
bound fails startup — it doesn't truncate/split the collection or
publish part of the [descriptor](../../../00-foundation/02-glossary.en.md#descriptor).

`configureNetwork()`'s default BindHost is `127.0.0.1`. If AdvertiseHost is omitted, the
default of [Network listener identity §2.1](../../../02-channel-transport/04-network-listener-identity.en.md#21-defaults) applies. If the automatic discovery listener's port is
omitted, or the listener call itself is omitted, port `0` is used. A
per-listener host setting takes priority over the root default.

A MeshNode's default object role is `ZLinkObjectRole.None`.
`objects().client()` provides a global Actor/Spot client and manager,
and `objects().server()` provides that capability plus factory/Entry
Spot hosting. Selecting the role twice, or registering a factory
outside the Server builder, is a startup configuration error. Client or
Server role needs a [Location Store](../../../00-foundation/02-glossary.en.md#location-store).

A RouteMesh Channel Server can also be registered on an Object Client.
An application Node direct handler can't be registered, and specifying
an Object Client RID as a Node direct target ends as `NotFound` without
switching to a different RID.

Every User/Instance Spot and Actor factory must specify a relocation
policy. Omission isn't interpreted as Disabled. If there's no
per-factory capacity, the MeshNode's object capacity is used. Placement
[weight](../../../00-foundation/02-glossary.en.md#weight) is an integer `0..10000`,
defaulting to `100`. RouteMesh Channel Server and ClientServer Server
weight also use the same range and default. An out-of-range value is
`InvalidOperation` in both startup config and runtime change. Weighted
selection computes the sum of candidate weight using at least a 64-bit
integer. Active limit is positive, and pending limit is at least 0.

## 3. Handler Decorator And Dispatch Option

```ts
export declare function ZLinkHandlerGroup(groupName: string): ClassDecorator;

export interface ZLinkLocationOptionValues {
 readonly ownerLeaseRenewIntervalMs: number;
 readonly ownerLeaseTtlMs: number;
 readonly ownerIsolationTimeoutMs?: number;
 readonly pollingIntervalMs: number;
 readonly storeFailureGraceMs: number;
 readonly ownerLeaseFencingMarginMs: number;
 readonly ownerLeaseRenewTimeoutMs: number;
}

export declare const zlinkDefaultLocationOptions: Readonly<ZLinkLocationOptionValues>;

export interface ZLinkFrameworkOptions {
 configureDispatch(): ZLinkDispatchOptionsBuilder;
 configureInboundDispatch(): ZLinkInboundDispatchOptions;
}

export interface ZLinkDiagnosticsOptions {
 messageFlow: ZLinkMessageFlowLogMode;
 sampleRate: number;
 includeMessageSizes: boolean;
}

export interface ZLinkDispatchOptions {
 readonly unhandled: ZLinkUnhandledDispatchOptions;
 readonly diagnostics: ZLinkDiagnosticsOptions;
}

export interface ZLinkDispatchOptionsBuilder {
 messageFlow(mode: ZLinkMessageFlowLogMode): this;
 traceSampleRate(rate: number): this;
 includeMessageSizes(include: boolean): this;
}

export interface ZLinkInboundDispatchOptions {
 coreHwmMemoryLimitBytes(value: bigint | undefined): this;
 coreHwmBudgetBytes(value: bigint | undefined): this;
 coreHwmProfile(value: ZLinkCoreHwmProfile): this;
 applicationJobQueueProfile(value: ZLinkApplicationJobQueueProfile): this;
 maxQueuedApplicationJobs(value: bigint | undefined): this;
 applicationJobQueuePauseThresholdPercent(value: number): this;
 applicationJobQueueResumeThresholdPercent(value: number): this;
}

```

`ownerLeaseTtlMs` defaults to 30 seconds (`30000` ms).
`ownerIsolationTimeoutMs` is the time until a host that can't reach the
Location Store and isn't connected to any other host closes new work. It is set only at startup. If
omitted, it is the owner lease TTL plus 30 seconds.
[Location runtime §5](../../../05-location-relocation/01-location-runtime.en.md#5-execution-right-and-new-work-during-a-store-outage)
defines the allowed range and the condition that hosts in the same namespace must meet together.

The four diagnostic levels respectively mean disabled diagnostics, errors
only, key transitions, and detailed diagnostics. The startup diagnostics level
defaults to `"errors"` when omitted. The diagnostics members of dispatch configuration only provide
level, sampling rate, and whether to include message size; it doesn't
take a file path, label, exporter lifecycle, or provider sink. The Framework
writes structured records to standard logger/trace/metric providers configured
by the application. A message-flow observer callback, runtime error sink, and
raw event DTO aren't the public contract. A provider call failure doesn't
change the original message operation's terminal result and is isolated as
separate diagnostics.

## Dispatch Capacity Calculation Inputs

Core and application-job-queue profiles are independent enums and calculations,
both defaulting to `Balanced`. The manual number of jobs is `1..2,147,483,647`; omission uses the
common startup CPU snapshot and 32/64/128/256 coefficients. Pressure thresholds default to pause
`80` and resume `60`; pause is an integer in `1..100`, resume is an integer in `0..99`, and resume
must be less than pause. Violating these bounds or their ordering, or overflowing capacity, is a
configuration error before socket bind, and runtime does not recompute the result.
