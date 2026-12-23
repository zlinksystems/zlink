# Node.js Channel, Request, And Routing Public Interface

[Interface table of contents](README.en.md) · [Node.js contract table of contents](../README.en.md)

This document fixes the TypeScript declarations related to
Channel, request, and routing that `@zlink-systems/framework` and
`@zlink-systems/nestjs` export in ZLink Framework. Behavioral meaning is
owned by the [common spec](../../../README.en.md) — this document
only defines names, generics, overloads, inheritance, members,
parameters, and return types.

**Node.js provides no synchronous blocking terminator.** The absence of `submit_sync` from every
call in this document is a rule, not an omission — the reason is owned by
[Submit And Completion §4.1](../../../01-execution/01-submit-and-completion.en.md#41-nodejs-provides-no-synchronous-blocking-terminator).
Node applications use the async terminator `submit(...)`, which returns a `Promise`.

A provider child context is created each time a Node direct/Channel
send/request and classic fanout subscription handler runs. The handler
and filter are each created once in the same context, and use the same
scoped dependency. If a classic fanout message matches multiple
subscription handlers, a separate child context is created per handler.
Nest provider scope or application provider registration can't change
this lifetime. Once dispatch finishes, the framework cleans up the
instances it created and the child context.

`ZLinkEncodedPayload.from(bytes)` and `data()` copy the bytes. `fromOwned(bytes)` retains the
supplied bytes, including their offset and length, without copying. The caller must not modify
the bytes after passing them in; doing so changes the payload contents. `view()` returns a
read-only view of the stored bytes without copying. The caller must not modify the returned view
or its backing buffer. `toBytes()` and `copy()` return copies.
A codec receiving `view()` must ensure that the application value it returns does not reference
the view or its backing buffer. [Payload Ownership And Codec §2](../../../01-execution/05-payload-ownership-and-codec.en.md#2-copies-that-can-be-eliminated)
owns the common rules for ownership transfer and accessor copies.

## 1. Entry Spot And Classic Fanout

```ts
export declare class ZLinkEncodedPayload {
 private readonly payload;
 private constructor();
 static from(bytes: Uint8Array): ZLinkEncodedPayload;
 static fromOwned(bytes: Uint8Array): ZLinkEncodedPayload;
 data(): Uint8Array;
 view(): Readonly<Uint8Array>;
 toBytes(): Uint8Array;
 copy(): ZLinkEncodedPayload;
 size(): number;
 isEmpty(): boolean;
 getString(encoding?: BufferEncoding): string;
 close(): void;
}

export interface ZLinkEndpointConnections {
 connect(endpoint: string): void;
 disconnect(endpoint: string): void;
 listConnections(): readonly string[];
}

export interface ZLinkEntrySpot<TActor extends ZLinkActor = ZLinkActor>
 extends ZLinkSpotActorMembershipLifecycle<TActor> {
 readonly context: ZLinkEntrySpotContext<TActor>;
 configure?(): void;
 onInitialize?(): Promise<void>;
 onClosing?(
 context: ZLinkSpotClosingContext,
 cleanupSignal: AbortSignal): Promise<void>;
 onCreateActor?(
 actor: TActor,
 createRequest: ZLinkMessage): Promise<ZLinkActorCreateResponse>;
}

export interface ZLinkEntrySpotActorRequestHandler<
 TEntrySpot extends ZLinkEntrySpot<TActor>,
 TActor extends ZLinkActor,
 TRequest,
 TReply> {
 handle(
 spot: TEntrySpot,
 actor: TActor,
 context: ZLinkMessageContext,
 request: TRequest): Promise<TReply>;
}

export interface ZLinkEntrySpotActorSendHandler<
 TEntrySpot extends ZLinkEntrySpot<TActor>,
 TActor extends ZLinkActor,
 TMessage> {
 handle(
 spot: TEntrySpot,
 actor: TActor,
 context: ZLinkMessageContext,
 message: TMessage): Promise<void>;
}

export interface ZLinkEntrySpotContext<TActor extends ZLinkActor = ZLinkActor, TEntrySpot extends ZLinkEntrySpot<TActor> = ZLinkEntrySpot<TActor>> extends ZLinkSpotCommonContext<TEntrySpot> {
 readonly handlers: ZLinkSpotHandlerRegistry;
 destroyActor(actor: TActor, signal?: AbortSignal): Promise<void>;
}

export interface ZLinkFanoutChannelBuilder {
 enablePublisher(endpoint: string): this;
 enablePublisher(port?: number): this;
 setBindHost(bindHost: string): this;
 setAdvertiseHost(advertiseHost: string): this;
 routingId(publisherRoutingId: RoutingId): this;
 setRoutingIdPrefix(prefix: string): this;
 setNoDrop(noDrop?: boolean): this;
 setSendTimeout(timeoutMs: number): this;
 enableSubscriber(): this;
 subscribe(topic: string): this;
 connect(endpoint: string): this;
 subscriberConnections(): ZLinkEndpointConnections;
}

export interface ZLinkFanoutClient {
 publish(channelName: string, event: unknown): ZLinkFanoutPublishCall;
 publish(channelName: string, topic: string, event: unknown): ZLinkFanoutPublishCall;
}

export interface ZLinkFanoutPublishCall {
 submit(signal?: AbortSignal): Promise<void>;
}
```

The Entry Spot ID is issued by the framework at MeshNode startup. The
application doesn't provide the Entry Spot ID as a configuration value.
Actor create finishes the selected owner
[MeshNode](../../../00-foundation/02-glossary.en.md#meshnode)'s Entry Spot
membership and Actor Ready barrier in the same lifecycle. Afterward, a
one-way business message is delivered directly to the Actor queue,
without going through the Entry Spot callback.

When maintenance materializes an Actor into a target Entry Spot,
Snapshot first finishes the Actor adapter's `restore(...)`, and Recreate
finishes factory materialization without payload restore. It restores
the queue/Actor timer, commits Location authority/Entry
[membership](../../../00-foundation/02-glossary.en.md#membership), and then starts
Actor message processing. [Session–Actor binding §8.2](../../../04-session/02-session-actor-binding.en.md#82-control-messages-42-43-44) owns relocation route updates for a bound Session.


Infrastructure relocation doesn't call target joined, source leave, or a
separate relocation callback. Only a regular same-node/remote User/
Entry Spot join uses the existing admission/joined callback and source
leave callback. Neither the `SpotWide` User Spot aggregate nor the
`PerActor` User Spot's Actor relocation calls a membership callback
either.

`ZLinkFanoutClient.publish(...)` provides both a call that uses the
typed event's packet name as topic, and a call that specifies
[topic](../../../00-foundation/02-glossary.en.md#topic) explicitly.
`ZLinkFanoutPublishCall.submit(...)` completes normally once the local
publisher transport accepts the event. It doesn't return subscriber
count or receipt completion. `ZLinkPublishCall` is Logical-Multicast-only
and isn't used for classic fanout. Even with 0 subscribers, it
completes normally once the publisher local queue accepts the event.

The publisher listener's advertised endpoint is queried with
`ZLinkFrameworkRuntime.getListenerStatus('fanout', channelName)`
([location and observability interfaces](03-location-observability.en.md)).

A topic passed to the overload that specifies topic, or registered with `subscribe`, that
[Channel messaging §7](../../../02-channel-transport/02-channel-messaging.en.md#7-the-boundary-with-classic-fanout-reserved-liveness-beacon-topic) forbids raises `ZLinkConfigurationException`. The overload that omits topic uses the
typed event's [packet name](../../../00-foundation/02-glossary.en.md#packet-name),
and the same rule applies to it.

A fanout publisher that registered a location store selects one of a
fixed Publisher RID or automatic allocation before startup, and
publishes a dedicated [descriptor](../../../00-foundation/02-glossary.en.md#descriptor).
A publisher with no Store can be used as a target with a manually
delivered listener endpoint, but doesn't perform RID allocation or
automatic discovery registration. `enableSubscriber()` with no argument
queries the [location store](../../../00-foundation/02-glossary.en.md#location-store)
for every valid publisher descriptor of the same ChannelName and
connects them all. The overload taking an endpoint configures a manual
subscriber that only uses the specified endpoint. Configuring both
subscriber modes on one channel fails startup. An automatic subscriber
needs a location store, but it isn't needed for a host that only uses a
manual publisher and manual subscriber. A publisher only publishes a
descriptor and doesn't start an outbound connect to a subscriber
endpoint. Only the subscriber connects to the publisher endpoint, and
an automatic subscriber creates one connection intent per Publisher RID
and lifecycle generation.

## 2. Metrics, Monitoring, And Packet

```ts
export interface ZLinkMetricAttributes {
 readonly [name: string]: string | number | boolean;
}

export interface ZLinkMetricHistogram {
 record(value: number, attributes?: ZLinkMetricAttributes): void;
}

export interface ZLinkMetricInstrument {
 add(value: number, attributes?: ZLinkMetricAttributes): void;
}

export interface ZLinkMetricsOptions {
 readonly meterProvider?: ZLinkMeterProvider;
}

export interface ZLinkOutboundRouteConfig {
 targetNodeRid: RoutingId;
 endpoint: string;
}

export declare function ZLinkPacket(packetName: string): ClassDecorator;
```

The Node runtime also records Instance Spot observations with
`ZLinkMeter`. The
[Instance Spot](../../../00-foundation/02-glossary.en.md#entry-user-instance-spot)
instrument name catalog used in this language is the following six
values, and the name/kind/unit and attribute restrictions are owned by
[runtime-metrics](../../../06-observability/02-runtime-metrics.en.md).

- `zlink.instance_spot.activations`
- `zlink.instance_spot.activation.duration`
- `zlink.instance_spot.pending.messages`
- `zlink.instance_spot.pending.bytes`
- `zlink.instance_spot.claim.conflicts`
- `zlink.instance_spot.takeovers`

A one-way placement/activation failure is recorded in
`zlink.mesh_node.messages.dropped` with `surface=instance_spot`
attached. The standard structured logger records
`eventId=zlink.message_flow`, the same surface, and `outcome=dropped`.
Only the bounded type registered at startup is
recorded in `instanceSpotType`, and
[Spot ID](../../../00-foundation/02-glossary.en.md#spot-id),
[owner](../../../00-foundation/02-glossary.en.md#owner) ID, and internal authority
fields aren't used as metric attributes. Reason and action use the closed
values from the message-flow tracing contract, but aren't exposed as a public
DTO or callback type.

### 2.1 The Message Class a Handler Receives

```ts
export type ZLinkMessageTypeResolver<T = unknown> = Type<T> | (() => Type<T>);
```

A TypeScript parameter annotation doesn't survive at runtime, so the
Framework doesn't use it to register the received type. A handler class
that takes a received message as an argument declares the received message
class with a static `messageType` (`ZLinkMessageTypeResolver`). This covers
Channel and RouteMesh send and request handlers; classic fanout publish
handlers; Spot, Entry Spot, and Instance Spot packet, request, and
subscription handlers; a Spot's Actor send and request handlers; and Actor
handlers, including the same handlers registered with Nest decorators and
builders. The function form is for when a circular
import requires reading the class later; the Framework calls it once at that
handler's first decode, keeps the result in the registration, and doesn't
call it again.

```ts
@ZLinkPacket('TableView')
export class TableView { tableId = ''; seats: string[] = []; }

export class TableViewHandler implements ZLinkSpotActorSendHandler<Room, Player, TableView> {
 static readonly messageType = TableView;
 async handle(spot: Room, actor: Player, context: ZLinkMessageContext, message: TableView): Promise<void> {
  await actor.context.boundSession.send(message).submit(); // Goes out as a TableView packet.
 }
}
```

- When registering the handler, the Framework keeps `messageType` in that
  handler's registration and passes the class to the common decode when it
  decodes a received payload. The default JSON codec builds the value once
  with that class's prototype without calling the constructor. A custom
  serializer receives the same class as its type argument.
- For a handler without `messageType`, the Framework applies no additional
  class materialization. The default JSON codec delivers an object payload as
  a structural object. Passing a value that can't provide a packet name
  unchanged to a typed send ends with `ZLinkConfigurationException`. A custom
  serializer still receives `Object` as its type argument, and its return
  value is passed through unchanged.
- The class is chosen per handler registration. A class isn't chosen
  process-wide from the packet name alone.
- A STREAM session handler receives a `ZLinkMessage` and picks the type with
  `decode(type)`, so it isn't covered by this rule.

The default JSON schema follows requiredness in the [common message contract §5](../../../00-foundation/05-message-model.en.md#5-the-framework-json-v1-typed-payload-profile).
The default codec doesn't call the constructor.

| TypeScript property | Handling when missing |
|---|---|
| A property without `?`, including definite-assignment `!` | Required; omission is rejected |
| A property with `?` | Optional; the structural value is delivered without that property |

Application code applies a property default to the structural value received by the handler when needed.

## 3. Location Peer And Logical Multicast

```ts
export declare function ZLinkPublish(packetName?: string): MethodDecorator;

export interface ZLinkPublishCall {
 metadata(key: string, value: string): this;
 metadata(metadata: ZLinkMessageMetadata): this;
 submit(signal?: AbortSignal): Promise<void>;
}

export interface ZLinkPublishMessageContext extends ZLinkMessageContext {
 readonly channelName: string;
 readonly topic: string;
 readonly source?: string;
}

export interface ZLinkFanoutHandler<TMessage> {
 handle(message: TMessage, context: ZLinkPublishMessageContext): Promise<void>;
}
```

The omitted `pageSize` is 100. An explicit value must be an integer in
range `1..1000`, and the continuation token is an opaque value only the
provider interprets.

## 4. Request And RouteMesh Client

```ts
export declare function ZLinkRequest(packetName?: string): MethodDecorator;

export interface ZLinkRequest<TReply> extends Promise<TReply> {
 readonly admitted: Promise<void>;
}

export interface ZLinkRequestCall {
 metadata(key: string, value: string): this;
 metadata(metadata: ZLinkMessageMetadata): this;
 timeout(timeoutMs: number): this;
 submit<TReply>(signal?: AbortSignal): ZLinkRequest<TReply>;
 submit<TReply>(replyType: Type<TReply>, signal?: AbortSignal): ZLinkRequest<TReply>;
}

export interface ZLinkChannelRequestCall {
 metadata(key: string, value: string): this;
 metadata(metadata: ZLinkMessageMetadata): this;
 timeout(timeoutMs: number): this;
 submit<TReply>(signal?: AbortSignal): ZLinkRequest<TReply>;
 submit<TReply>(replyType: Type<TReply>, signal?: AbortSignal): ZLinkRequest<TReply>;
 yield<TReply>(signal?: AbortSignal): Promise<TReply>;
 yield<TReply>(replyType: Type<TReply>, signal?: AbortSignal): Promise<TReply>;
}

export interface ZLinkRequestHandler<TRequest, TResponse> {
 handle(request: TRequest, context: ZLinkMessageContext): Promise<TResponse>;
}

export interface ZLinkRouteClient {
 sendToNode(meshName: string, targetNodeRid: RoutingId, message: unknown): ZLinkSendCall;
 requestToNode(meshName: string, targetNodeRid: RoutingId, request: unknown): ZLinkRequestCall;
 sendToChannel(channelName: string, message: unknown): ZLinkSendCall;
 requestToChannel(channelName: string, request: unknown): ZLinkChannelRequestCall;
 sendToSpot(spotId: SpotId, message: unknown): ZLinkSpotSendCall;
 requestToSpot(spotId: SpotId, request: unknown): ZLinkSpotRequestCall;
}

export interface ZLinkRouteConfig {
 channelName: string;
 endpoint: string;
}

export interface ZLinkRouteMeshRuntimeOptions {
 mesh(meshName: string): ZLinkMeshPlacementRuntimeOptions;
 channel(channelName: string): ZLinkMeshChannelRuntimeOptions;
}

export interface ZLinkMeshPlacementRuntimeOptions {
 placementWeight: number;
}

export interface ZLinkMeshChannelRuntimeOptions {
 weight: number;
}
```

The reply type of a request is written as a TypeScript generic (`submit<TReply>()`) or passed as the reply class in the first argument
(`submit(CreateGameReply)`). Generics vanish at run time, so a JSON reply is read without a class, but a protobuf reply has no field names
in its bytes and needs the class to decode. A protobuf reply received without a class (or with a class that is not a protobuf message class)
ends with `TypeMismatch` ([Framework error model §2](../../../00-foundation/07-framework-error-model.en.md#2-the-shared-errorkind)).
A first argument that is an `AbortSignal` is the signal.

In the following example, `client` is a `ZLinkRouteClient` obtained
through configuration or dependency injection. It starts a request with
[ChannelName](../../../00-foundation/02-glossary.en.md#channelname), and the
Promise `submit(...)` returns waits until the terminal reply.

```ts
const reply = await client
 .requestToChannel("checkout", request) // the framework selects one of the Server candidates.
 .timeout(5_000) // specifies this request operation's timeout in ms.
 .submit<CheckoutReply>(); // receives the terminal reply as CheckoutReply.
```

`ZLinkMeshNodeSocketConfig` doesn't provide a Framework-level message-size
setting for RouteMesh SS. A sender or receiver doesn't reject a message because
of a Framework-level complete-message cap. Transport and service-wire
representation bounds, HWM, and mailbox budgets remain separate resource and
wire guards.

## 5. Route Handler And One-Way Submit

```ts
export interface ZLinkRouteRequestHandler<TRequest, TReply> {
 handle(request: TRequest, context: ZLinkRouteMessageContext): Promise<TReply>;
}

export interface ZLinkRouteMessageContext extends ZLinkMessageContext {
 readonly meshName: string;
 readonly sourceNodeRid: RoutingId;
}

export interface ZLinkRouteSendHandler<TMessage> {
 handle(message: TMessage, context: ZLinkRouteMessageContext): Promise<void>;
}

export declare function ZLinkSend(packetName?: string): MethodDecorator;

export interface ZLinkSendCall {
 metadata(key: string, value: string): this;
 metadata(metadata: ZLinkMessageMetadata): this;
 submit(): Promise<void>;
}

export interface ZLinkSendHandler<TMessage> {
 handle(message: TMessage, context: ZLinkMessageContext): Promise<void>;
}
```

Every server one-way call's `submit()` and session Actor
`relay(...)` don't produce a normal-completion value. Normal completion
means the source-local queue the operation family defines accepted the
message. It doesn't wait for remote handler execution, subscriber
receipt, remote Spot queue admission, or application callback
completion. If queue capacity is insufficient, it waits for a capacity
signal and submits the message exactly once when room opens up. This wait
has no time limit and no `AbortSignal`
([Submit and completion §7](../../../01-execution/01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout)). `Backpressured` isn't
a public terminal result or an immediately raised application exception.
The Promise rejects with `Unavailable` on a route break and `ShuttingDown`
on runtime shutdown. Absence of an Actor/Spot/Mesh/session target uses
`NotFound`. The same operation isn't resubmitted after shutdown. An invalid
argument/handle/state and a duplicate submit are handled as exceptional
completion. A valid first terminator of a STREAM reply atomically claims
and consumes the one-shot reply token before starting transport. If two
calls created from the same token race, the one that fails the claim
doesn't attempt transport and ends with exceptional completion. Even if the
call that consumed the token ends with a failure, the token can't be used
again. An already-used token is also handled as exceptional completion. A
STREAM reply isn't given the client request timeout.

Only the [Classic fanout](../../../00-foundation/02-glossary.en.md#classic-fanout) publisher uses
`setSendTimeout(timeoutMs)`. Its value rules and default follow
[Submit and completion §7](../../../01-execution/01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout). The Node setting takes integer
milliseconds and reports a rejection with `ZLinkConfigurationException`.

[Interaction model §5](../../../00-foundation/04-interaction-model.en.md#5-spot-logical-multicast)
and [Cancellation and shutdown §4](../../../01-execution/03-cancellation-and-shutdown.en.md#4-logical-multicast-cancellation)
define Logical Multicast worker admission, commit, terminal, and retry.
Node.js calls it through `ZLinkPublishCall.submit(...)`.

## 6. Serializer And STREAM Session

```ts
export interface ZLinkSession {
 readonly context: ZLinkSessionContext;
 onConnected?(context: ZLinkSessionContext): Promise<void>;
 onDisconnected?(context: ZLinkSessionContext): Promise<void>;
 onActorBindingReplaced?(context: ZLinkSessionContext, actorId: ActorId): Promise<void>;
 onError?(context: ZLinkSessionContext, error: ZLinkStreamError): Promise<void>;
 onDispatch?(dispatch: ZLinkSessionDispatchContext, payload: ZLinkMessage): Promise<void>;
}

export interface ZLinkSessionActor {
 readonly actorId: ActorId;
 readonly ref: ActorRef;
 relay(payload: ZLinkMessage): Promise<void>;
 relay(dispatch: ZLinkSessionDispatchContext, payload: ZLinkMessage): Promise<void>;
 notifyDisconnected(signal?: AbortSignal): Promise<void>;
}

export interface ZLinkSessionActors {
 readonly bound: readonly ZLinkSessionActor[];
 bind(actor: ActorRef, signal?: AbortSignal): Promise<ZLinkSessionActor>;
 bindOrGet(actor: ActorRef, signal?: AbortSignal): Promise<ZLinkSessionActor>;
 find(actorId: ActorId): ZLinkSessionActor | undefined;
}

export interface ZLinkSessionClient {
 send(message: unknown): ZLinkSessionSendCall;
 reply(message: unknown): ZLinkSessionReplyCall;
}

export interface ZLinkSessionContext {
 readonly sessionId: string;
 readonly routingId?: RoutingId;
 readonly localAddr?: string;
 readonly remoteAddr?: string;
 readonly client: ZLinkSessionClient;
 readonly actors: ZLinkSessionActors;
 readonly handlers: ZLinkSessionHandlerRegistry;
 readonly connectTokens?: ZLinkConnectTokens;
 close(signal?: AbortSignal): Promise<void>;
}

export interface ZLinkConnectTokens {
 tryVerify(token: Uint8Array, clientId: bigint): ZLinkConnectTokenClaims | undefined;
}

export interface ZLinkConnectTokenClaims {
 readonly clientId: bigint;
 readonly spotAddress: string;
 readonly issuedAt: Date;
 readonly applicationData: Uint8Array;
}

export interface ZLinkSessionDispatchContext {
 readonly packetName: string;
 readonly metadata: ZLinkMessageMetadata;
 readonly canReply: boolean;
 readonly actor?: ZLinkSessionActor; // the current binding the packet's Actor slot points at; undefined when there is none
}

export interface ZLinkSessionFactory<TSession extends ZLinkSession = ZLinkSession> {
 create(context: ZLinkSessionContext): Promise<TSession>;
}

export interface ZLinkSessionHandlerRegistry {
 addHandler<THandler>(handlerType: Type<THandler>): this;
 tryHandle(dispatch: ZLinkSessionDispatchContext, payload: ZLinkMessage): Promise<boolean>;
}

export interface ZLinkSessionPacketHandler<TSessionContext, TMessage = ZLinkMessage> {
 handle(context: TSessionContext, dispatch: ZLinkSessionDispatchContext, message: TMessage): Promise<void>;
}

export interface ZLinkSessionReplyCall {
 compress(enabled?: boolean): this;
 submit(): Promise<void>;
}

export interface ZLinkSessionSendCall {
 metadata(key: string, value: string): this;
 metadata(metadata: ZLinkMessageMetadata): this;
 compress(enabled?: boolean): this;
 submit(): Promise<void>;
}
```

`ZLinkSessionContext.connectTokens` and `ZLinkConnectTokens.tryVerify` are the Node surface of the same contract as
[.NET `IZLinkConnectTokens.TryVerify`](../../dotnet/interfaces/07-stream-session.en.md). [Connect Token Verification](../../../04-session/04-connect-token.en.md) owns the verification rules, the five
results, and when a reservation is committed or released; this page does not repeat them. Only the Node differences are defined here.
Success returns the claims, and failure returns `undefined`. `clientId` and `protocolId` use `bigint` to preserve the full uint64 range.
`connectTokens` is an optional property, so existing structural implementations keep compiling. The session context that the Framework
creates always provides a verifier even when verification is not enabled, and that verifier always returns `undefined`. The values required when enabled (key, protocol ID, Spot address, authentication packet name) and the startup configuration errors are defined by the [.NET configuration interface](../../dotnet/interfaces/03-configuration-topology.en.md).

The promise returned by `ZLinkSessionContext.close()` resolves after the session has finished closing,
including the records the close produces ([Runtime metrics §2.1](../../../06-observability/02-runtime-metrics.en.md)).
When it is **called inside a handler turn of that session (including the connection callback), or inside asynchronous work started by such a turn**, the close finishes on the same session serial after
that turn, so waiting would wait for its own turn. In that case it only starts the close and resolves the promise
immediately (it does not reject — closing one's own session from a handler is a normal use). The close records are
written by the close work after that turn.

`onActorBindingReplaced(...)` is an optional callback run once on the previous session when the same
Actor is bound to a new session. Before the callback, the framework moves the session to closing and
rejects new inbound application dispatch. The application may notify the client through
`context.client.send(...)`, but does not call `context.close()`. After a successful or failed callback
terminal, the framework schedules a non-blocking timer and releases the turn immediately. The timer
revalidates the retired session identity and closes the connection at 100 ms; it never sleeps
or occupies a session serial lane or worker. The new bind does not wait for the callback or close.

After bind, relay/request relay and `notifyDisconnected(...)` use the
per-Actor stored route and don't query the Location Store per message. A
physical disconnect has the framework perform an automatic all-settled
notification to every current binding, running the Spot callback at
most once per specified binding identity. `notifyDisconnected(...)` is a
logical notification while the connection is kept, and waits for the
callback terminal. The binding callback runs at most once, then the
binding is committed as a tombstone and removed after terminal. The physical
STREAM connection and Actor/Spot membership are kept, and no new public Unbind
API is provided. Rebind doesn't reuse an old specified binding identity for another
Actor or generation. It registers the new identity first, then runs the old
callback at most once and tombstones the old binding. Callback failure is
recorded as diagnostics but doesn't remove the new binding or restore the old
one. `ZLinkSessionActor.ref` has type `ActorRef`.
[Session–Actor binding §8.2](../../../04-session/02-session-actor-binding.en.md#82-control-messages-42-43-44) owns relocation route updates for a bound Session.

`relay(...)` taking only payload is a one-way admission that completes
normally once the local relay queue accepts the operation. The overload
taking a dispatch context immediately transfers the explicit current
STREAM request reply capability to the runtime at call time. If
admission succeeds, the Actor typed reply completes the original STREAM
correlation terminal-once, and on admission failure the framework
completes the same correlation as a typed failure. The caller doesn't
perform a separate reply/retry. The one-way dispatch context has no
reply capability, so it only waits until local admission.

`yield(...)` declared on this document's request builder is only valid
when the caller owns the shared turn of a `SpotWide` User Spot or
Instance Spot. In a different execution context, it completes with
`invalidConfiguration`, without submitting the message or returning the
turn. `submit(...)` is the common `Async` semantics that keeps the
current turn.
