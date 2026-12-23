# Node.js Channel, request와 routing 공개 인터페이스

[인터페이스 목차](README.ko.md) · [Node.js 계약 목차](../README.ko.md)

이 문서는 ZLink Framework에서 `@zlink-systems/framework`와
`@zlink-systems/nestjs`가 내보내는 Channel, request와 routing 관련 정확한 TypeScript declaration을 고정한다.
동작 의미는 [공통 스펙](../../../README.ko.md)이 소유하며, 이 문서는 이름, generic, overload,
상속, member, parameter와 반환형만 정의한다.

**Node.js는 동기 blocking 종결자를 제공하지 않는다.** 이 문서의 어떤 call에도 `submit_sync`가
없는 것은 누락이 아니라 규정이다 — 근거와 이유는
[Submit과 완료 §4.1](../../../01-execution/01-submit-and-completion.ko.md#41-nodejs는-동기-blocking-종결자를-제공하지-않는다)이 소유한다.
Node application은 비동기 종결자 `submit(...)`(→ `Promise`)를 사용한다.

Node direct·Channel send/request와 classic fanout 구독 handler를 실행할 때마다 provider child
context를 하나 만든다. Handler와 filter는 같은 context에서 한 번씩 만들며 같은 scoped dependency를
사용한다. Classic fanout message가 여러 구독 handler와 일치하면 handler마다 별도 child context를
만든다. Nest provider scope나 Application provider 등록으로 이 수명을 바꿀 수 없다. Dispatch가 끝나면
Framework가 만든 instance와 child context를 정리한다.

`ZLinkEncodedPayload.from(bytes)`와 `data()`는 byte를 복사한다. `fromOwned(bytes)`는 전달받은
byte와 그 offset·length를 복사 없이 보관한다. 호출자는 전달한 뒤 원본 byte를 수정하지 않는다.
수정하면 payload의 내용도 바뀐다. `view()`는 보관 중인 byte를 복사 없이 돌려주는 읽기 전용
view다. 반환된 view와 그 backing buffer를 수정하지 않는다. `toBytes()`와 `copy()`는 복사본을 돌려준다.
`view()`를 받은 codec은 반환하는 application 값이 view나 그 backing buffer를 참조하지 않게 한다.
소유권 이전과 접근자 복사의 공통 규칙은 [Payload 소유권과 codec §2](../../../01-execution/05-payload-ownership-and-codec.ko.md#2-없앨-수-있는-복사)가 소유한다.

## 1. Entry Spot과 classic fanout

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

Entry Spot ID는 Framework가 MeshNode startup에서 발급한다. 애플리케이션은 Entry Spot ID를 구성값으로
제공하지 않는다. Actor create는 선택한 owner [MeshNode](../../../00-foundation/02-glossary.ko.md#meshnode)의 Entry Spot membership과 Actor Ready barrier를 같은
lifecycle에서 완료한다. 이후 one-way 업무 message는 Actor queue로 직접 전달되며 Entry Spot callback을
경유하지 않는다.

Maintenance가 Actor를 target Entry Spot에 materialize할 때 Snapshot은 Actor adapter
`restore(...)`를 먼저 완료하고 Recreate는 payload restore 없이 factory
materialization을 완료한다. Queue·Actor timer를 복원하고 Location authority·Entry
[membership](../../../00-foundation/02-glossary.ko.md#membership)을 commit한 뒤 Actor message 처리를
시작한다. Bound Session의 relocation route 갱신은 [Session–Actor binding §8.2](../../../04-session/02-session-actor-binding.ko.md#82-control-message-424344)가 소유한다.


Infrastructure relocation은 target joined, source leave 또는 별도 relocation
callback을 호출하지 않는다. 일반 same-node·remote User·Entry Spot join만 기존
admission·joined callback과 source leave callback을 사용한다. `SpotWide` User Spot
aggregate와 `PerActor` User Spot의 Actor relocation도 membership callback을
호출하지 않는다.

`ZLinkFanoutClient.publish(...)`는 typed event의 packet name을 topic으로 사용하는 호출과
[topic](../../../00-foundation/02-glossary.ko.md#topic)을 명시하는 호출을 함께 제공한다.
`ZLinkFanoutPublishCall.submit(...)`은 local publisher transport가 event를 수락하면 정상 완료한다.
Subscriber 수와 수신 완료는 반환하지 않는다. `ZLinkPublishCall`은 Logical Multicast 전용이며 classic
fanout에 사용하지 않는다. Subscriber가 0개여도 publisher local queue가 event를 수락하면 정상 완료한다.

Publisher listener의 advertised endpoint는 `ZLinkFrameworkRuntime.getListenerStatus('fanout', channelName)`으로
조회한다([Location·관측 인터페이스](03-location-observability.ko.md)).

Topic을 명시하는 overload에 전달하거나 `subscribe`에 등록하는 topic이
[Channel messaging §7](../../../02-channel-transport/02-channel-messaging.ko.md#7-classic-fanout과의-경계liveness-beacon-topic-예약)이 금지한 값이면 `ZLinkConfigurationException`을 발생시킨다. Topic을 생략한 overload는 typed event의 [packet name](../../../00-foundation/02-glossary.ko.md#packet-name)을
topic으로 사용하며 같은 규칙을 적용한다.

Location store를 등록한 fanout publisher는 고정 Publisher RID와 자동 할당 중 하나를 startup 전에
선택하고 전용 descriptor를 게시한다. Store가 없는 publisher는 listener endpoint를 수동으로 전달하는
대상으로 사용할 수 있지만 RID allocation과 automatic discovery 등록은 수행하지 않는다. 인자 없는
`enableSubscriber()`는 같은 ChannelName의 유효한 publisher [descriptor](../../../00-foundation/02-glossary.ko.md#descriptor)를 [location store](../../../00-foundation/02-glossary.ko.md#location-store)에서 조회해 모두
연결한다. Endpoint를 받는 overload는 명시한 endpoint만 사용하는 manual subscriber를 구성한다. 한
channel에서 두 subscriber mode를 함께 설정하면 startup이 실패한다. Automatic subscriber는 location
store가 필요하고, manual publisher와 manual subscriber만 사용하는 host에는 필요하지 않다.
Publisher는 descriptor만 게시하고 subscriber endpoint로 outbound connect를 시작하지 않는다. Subscriber만
publisher endpoint로 connect하며 automatic subscriber는 Publisher RID와 lifecycle generation마다 connection
intent 하나를 만든다.

## 2. Metrics, monitoring과 packet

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

Node runtime은 Instance Spot 관측값도 `ZLinkMeter`로 기록한다. 이 언어에서 사용하는 [Instance Spot](../../../00-foundation/02-glossary.ko.md#entry-spot-user-spot과-instance-spot)
계기 이름 카탈로그는 다음 여섯 값이며, 이름·종류·단위와 attribute 제한은
[runtime-metrics](../../../06-observability/02-runtime-metrics.ko.md)가 소유한다.

- `zlink.instance_spot.activations`
- `zlink.instance_spot.activation.duration`
- `zlink.instance_spot.pending.messages`
- `zlink.instance_spot.pending.bytes`
- `zlink.instance_spot.claim.conflicts`
- `zlink.instance_spot.takeovers`

One-way placement·activation 실패는 `zlink.mesh_node.messages.dropped`에
`surface=instance_spot`을 붙여 기록한다. 표준 structured logger에는 `eventId=zlink.message_flow`, 같은
surface와 `outcome=dropped`를 기록한다. `instanceSpotType`에는 startup에
등록한 bounded type만 기록하며 [Spot ID](../../../00-foundation/02-glossary.ko.md#spot-id), [owner](../../../00-foundation/02-glossary.ko.md#owner) ID와 internal authority fields는 metric attribute로 사용하지
않는다. Reason과 action은 message-flow tracing 계약의 닫힌 값으로 기록하지만 이를 public DTO나 callback
type으로 노출하지 않는다.

### 2.1 Handler가 받는 message 클래스

```ts
export type ZLinkMessageTypeResolver<T = unknown> = Type<T> | (() => Type<T>);
```

TypeScript의 인자 annotation은 runtime에 남지 않으므로 Framework는 이를 수신 형식 등록으로
쓰지 않는다. 수신 message를 인자로 받는 handler 클래스는 static `messageType`
(`ZLinkMessageTypeResolver`)로 수신 message 클래스를 선언한다. 대상은 Channel·RouteMesh의
send·request handler, classic fanout의 publish handler, Spot·Entry Spot·Instance Spot의
packet·request·subscription handler, Spot의 Actor send·request handler와 Actor handler이며,
Nest decorator와 builder로 등록한 같은 handler도 포함한다. 함수 형태는 순환 import 때문에 클래스를 나중에 읽어야 할 때 쓰며, Framework는 그 handler의 첫 decode에서
한 번 불러 결과를 등록에 두고 다시 부르지 않는다.

```ts
@ZLinkPacket('TableView')
export class TableView { tableId = ''; seats: string[] = []; }

export class TableViewHandler implements ZLinkSpotActorSendHandler<Room, Player, TableView> {
 static readonly messageType = TableView;
 async handle(spot: Room, actor: Player, context: ZLinkMessageContext, message: TableView): Promise<void> {
  await actor.context.boundSession.send(message).submit(); // TableView packet으로 나간다.
 }
}
```

- Framework는 handler를 등록할 때 `messageType`을 그 handler의 등록 정보에 보관하고, 수신
  payload를 decode할 때 그 클래스를 공통 decode에 넘긴다. 기본 JSON codec은 constructor를
  호출하지 않고 그 클래스의 prototype으로 값을 한 번 만든다. Custom serializer에는 같은 클래스를
  type 인자로 넘긴다.
- `messageType`이 없는 handler에는 추가 클래스 복원을 하지 않는다. 기본 JSON codec의 객체
  payload는 구조적 객체로 전달한다. Packet 이름을 제공하지 못하는 값을 typed send에 그대로
  넘기면 `ZLinkConfigurationException`으로 끝난다. Custom serializer에는 지금처럼 `Object`를
  type 인자로 넘기고 반환값을 그대로 전달한다.
- 클래스 선택은 handler 등록 단위로 한다. Packet 이름만으로 process 전체에서 클래스를 고르지
  않는다.
- STREAM session handler는 `ZLinkMessage`를 받고 `decode(type)`로 형식을 정하므로 이 규칙의
  대상이 아니다.

기본 JSON schema는 [공통 메시지 계약 §5](../../../00-foundation/05-message-model.ko.md#5-framework-json-v1-typed-payload-profile)의 required 판정을 따른다.
기본 codec은 constructor를 호출하지 않는다.

| TypeScript property | 누락 처리 |
|---|---|
| `?`가 없는 property. definite-assignment `!` 포함 | required; 누락 거부 |
| `?`가 있는 property | 선택; 구조적 값에서 property가 빠진 상태로 전달 |

Property 기본값을 적용해야 하면 handler가 받은 구조적 값에서 application이 처리한다.

## 3. Location peer와 Logical Multicast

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

생략한 `pageSize`는 100이다. 명시한 값은 `1..1000` 범위의 정수여야 하며 continuation token은 provider만
해석하는 opaque value다.

## 4. Request와 RouteMesh client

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

Request의 reply 타입은 TypeScript 제네릭(`submit<TReply>()`)으로 적거나 reply class를 첫 인자로 넘긴다(`submit(CreateGameReply)`).
제네릭은 실행 중에 사라지므로 JSON reply는 class 없이 읽지만, protobuf reply는 field 이름이 bytes에 없어 class가 있어야 decode한다.
class 없이(또는 protobuf message class가 아닌 것으로) protobuf reply를 받으면 `TypeMismatch`로 끝난다
([Framework 오류 모델 §2](../../../00-foundation/07-framework-error-model.ko.md#2-공통-errorkind)). 첫 인자가 `AbortSignal`이면 signal이다.

다음 예제에서 `client`는 구성이나 dependency injection으로 얻은 `ZLinkRouteClient`다. [ChannelName](../../../00-foundation/02-glossary.ko.md#channelname)으로
요청을 시작하며, `submit(...)`이 반환한 Promise는 terminal reply까지 기다린다.

```ts
const reply = await client
 .requestToChannel("checkout", request) // Server 후보 중 하나를 Framework가 선택한다.
 .timeout(5_000) // 이 request operation의 timeout을 ms 단위로 지정한다.
 .submit<CheckoutReply>(); // terminal reply를 CheckoutReply로 받는다.
```

`ZLinkMeshNodeSocketConfig`는 RouteMesh SS의 Framework-level message-size 설정을 제공하지 않는다.
Sender와 receiver는 Framework-level complete-message 상한으로 message를 거부하지 않는다. Transport와
service-wire 표현 한계, HWM과 mailbox budget은 별도 자원·wire guard로 유지한다.

## 5. Route handler와 one-way submit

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

모든 server one-way call의 `submit()`과 session Actor `relay(...)`는 정상 완료 값을 만들지 않는다.
정상 완료는 operation family가 정의한 source-local queue가 message를 수락했다는 뜻이다. Remote handler 실행,
subscriber 수신, remote Spot queue 수락과 application callback 완료는 기다리지 않는다. Queue capacity가
부족하면 capacity signal을 기다리고, 공간이 생기면 message를 정확히 한 번 제출한다. 이 대기에는 시간 상한과
`AbortSignal`이 없다([Submit과 완료 §7](../../../01-execution/01-submit-and-completion.ko.md#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)). `Backpressured`는 public terminal result나 즉시 발생하는
application exception이 아니다. Route 단절은 `Unavailable`, runtime 종료는 `ShuttingDown`으로 Promise를
reject한다. Actor·Spot·Mesh·session target 부재는 `NotFound`를 사용한다. Shutdown 뒤에 같은 operation을 다시
제출하지 않는다. 잘못된 argument·handle·state와 중복 submit은 exceptional completion으로
처리한다. STREAM reply의 유효한 첫 terminator는 transport를 시작하기 전에 one-shot reply token을 원자적으로
claim하고 소비한다. 같은 token에서 만든 두 call이 경쟁하면 claim에 실패한 call은 transport를 시도하지 않고
exceptional completion으로 끝난다. Token을 소비한 call이 실패로 끝나도 token을
다시 사용할 수 없다. 이미 사용한 token도 exceptional completion으로 처리한다. STREAM reply는 client request
timeout을 전달받지 않는다.

[Classic fanout](../../../00-foundation/02-glossary.ko.md#classic-fanout) publisher만 `setSendTimeout(timeoutMs)`를 사용한다. 값 규칙과
기본값은 [Submit과 완료 §7](../../../01-execution/01-submit-and-completion.ko.md#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)을 따른다. Node 설정은 정수 milliseconds를 받고, 거부는
`ZLinkConfigurationException`로 알린다.

Logical Multicast의 worker 수락, commit, terminal과 재시도 규칙은 [Interaction model §5](../../../00-foundation/04-interaction-model.ko.md#5-spot-logical-multicast)와 [Cancellation과 shutdown §4](../../../01-execution/03-cancellation-and-shutdown.ko.md#4-logical-multicast-cancellation)가 정한다.
Node.js는 `ZLinkPublishCall.submit(...)`으로 호출한다.

## 6. Serializer와 STREAM session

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
 readonly actor?: ZLinkSessionActor; // packet의 Actor slot이 가리키는 현재 binding. 없으면 undefined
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

`ZLinkSessionContext.connectTokens`와 `ZLinkConnectTokens.tryVerify`는 [.NET `IZLinkConnectTokens.TryVerify`](../../dotnet/interfaces/07-stream-session.ko.md)와
같은 계약의 Node 표면이다. 검증 규칙, 결과 5종, 예약의 확정·해제는 [접속 토큰 검증](../../../04-session/04-connect-token.ko.md)이 소유하고 여기서 되풀이하지 않는다.
Node 관례에 맞춘 차이만 정한다. 성공하면 claims를, 실패하면 `undefined`를 돌려준다. `clientId`와 `protocolId`는 uint64 전체
범위를 보존하려고 `bigint`를 쓴다. `connectTokens`는 선택 속성이라 기존 구조 타입 구현체가 깨지지 않으며, Framework가 만드는
세션 context는 검증을 켜지 않았어도 항상 검증기를 제공하고 그 검증기는 항상 `undefined`를 돌려준다. 켤 때의 필수 값(키·protocol ID·Spot 주소·인증 packet 이름)과 시작 시 설정 오류는 [.NET 설정 interface](../../dotnet/interfaces/03-configuration-topology.ko.md)가 정한다.

`ZLinkSessionContext.close()`가 돌려주는 promise는 session 종료가 끝난 뒤(종료가 만드는 기록 포함,
[Runtime metric §2.1](../../../06-observability/02-runtime-metrics.ko.md#21-metric을-언제-기록하는가)) resolve된다.
단 **그 session의 handler turn(연결 callback 포함) 안에서, 또는 그 turn이 시작한 비동기 작업 안에서 부르면** 종료는 그 turn 뒤 같은 session serial에서 끝나므로, 기다리면 자기
turn을 기다리게 된다. 그때는 종료를 시작만 하고 promise를 바로 resolve한다(오류로 거부하지 않는다 — handler 안에서
자기 session을 닫는 것은 정상적인 쓰임이다). 종료 기록은 그 turn 뒤 종료 작업에서 남는다.

`onActorBindingReplaced(...)`는 같은 Actor가 새 session에 bind된 경우 이전 session에서 한 번 실행되는 선택
callback이다. Framework는 callback 전에 session을 closing으로 바꿔 새로운 inbound application dispatch를
거부한다. Application은 `context.client.send(...)`로 client 안내를 보낼 수 있지만 `context.close()`를 호출하지
않는다. Callback이 성공 또는 실패로 terminal이 되면 Framework는 non-blocking timer를 예약하고 turn을 즉시
반환한다. Timer는 retired session identity를 다시 확인한 뒤 100 ms에 connection을 닫으며, `sleep`이나
session serial lane·worker 점유로 기다리지 않는다. 새 bind는 callback이나 close를 기다리지 않는다.

Bind 뒤 relay·request relay와 `notifyDisconnected(...)`는 Actor별 저장 route를 사용하며 message마다
Location Store를 조회하지 않는다. Physical disconnect는 Framework가 current binding 전체에 automatic
all-settled 통지를 수행하고 지정한 binding identity마다 Spot callback을 최대 한 번 실행한다.
`notifyDisconnected(...)`는 connection이 유지된 상태의 logical notification이며 callback terminal까지
기다린다. binding callback은 최대 한 번 실행하고 terminal 뒤 binding을 tombstone으로 확정하여
제거한다. Physical STREAM connection과 Actor·Spot membership은 유지하며 새 public Unbind API는 제공하지
않는다. Rebind는 이전 지정한 binding identity를 다른 Actor나 generation에 재사용하지 않는다. 새 identity를
먼저 등록한 뒤 이전 callback을 최대 한 번 실행하여 이전 binding을 tombstone으로 만든다. Callback 실패는
진단으로 기록하지만 새 binding을 제거하거나 이전 binding을 복원하지 않는다. `ZLinkSessionActor.ref`의 타입은 `ActorRef`다.
Bound Session의 relocation route 갱신은 [Session–Actor binding §8.2](../../../04-session/02-session-actor-binding.ko.md#82-control-message-424344)가 소유한다.

Payload만 받는 `relay(...)`는 local relay queue가 operation을 수락하면 정상 완료하는 one-way admission이다.
Dispatch context를 받는 overload는 explicit current STREAM request reply capability를 호출 즉시 runtime에
이전한다. Admission에 성공하면 Actor typed reply가 original STREAM correlation을 terminal-once로 완료하고
admission failure면 Framework가 같은 correlation을 typed failure로 완료한다. Caller는 별도 reply·retry를
하지 않는다. One-way dispatch context는 reply capability가 없으므로 local admission까지만 기다린다.

이 문서의 request builder에 선언된 `yield(...)`는 호출자가 `SpotWide` User Spot 또는 Instance Spot의
shared turn을 소유할 때만 유효하다. 다른 실행 문맥에서는 message를 제출하거나 turn을 반환하지 않고
`invalidConfiguration`으로 완료한다. `submit(...)`은 현재 turn을 유지하는 공통 `Async` 의미다.
