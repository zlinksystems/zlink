# Node.js STREAM, timer와 worker 공개 인터페이스

[인터페이스 목차](README.ko.md) · [Node.js 계약 목차](../README.ko.md)

이 문서는 ZLink Framework에서 `@zlink-systems/framework`와
`@zlink-systems/nestjs`가 내보내는 STREAM, timer와 worker 관련 정확한 TypeScript declaration을 고정한다.
동작 의미는 [공통 스펙](../../../README.ko.md)이 소유하며, 이 문서는 이름, generic, overload,
상속, member, parameter와 반환형만 정의한다.

## 1. Spot handler와 STREAM

```ts
export interface ZLinkSpotPublisherClient {
    publish(channelName: string, topic: string, event: unknown): ZLinkPublishCall;
}

export declare function ZLinkSpotRequest(packetName?: string): MethodDecorator;

export interface ZLinkSpotRequestHandler<TSpot, TRequest, TReply> {
    handle(spot: TSpot, request: TRequest, context: ZLinkMessageContext): Promise<TReply>;
}

export declare function ZLinkSpotSubscription(channelName: string, topic: string): MethodDecorator;

export interface ZLinkSpotSubscriptionHandler<TSpot, TEvent> {
    handle(spot: TSpot, event: TEvent, context: ZLinkPublishMessageContext): Promise<void>;
}

export interface ZLinkSpotTimerHandler<TSpot> {
    handle(spot: TSpot, tick: ZLinkTimerTick): Promise<void>;
}

export interface ZLinkStream {
    readonly sessionId: string;
    readonly routingId?: RoutingId;
    readonly localAddr?: string;
    readonly remoteAddr?: string;
    write(payload: ZLinkMessage, flags?: number): boolean;
    close(signal?: AbortSignal): Promise<void>;
}
```

## 2. STREAM node, compression과 timer

```ts
export interface ZLinkStreamCompressionBuilder {
    useDefault(): this;
    useLz4(): this;
    use(codec: ZLinkStreamCompressionCodec): this;
    disable(): this;
}

export interface ZLinkStreamCompressionCodec {
    compress(payload: Uint8Array): Uint8Array;
    decompress(payload: Uint8Array, maxDecompressedSize: number): Uint8Array;
}

export interface ZLinkStreamCompressionOptions {
    readonly disabled?: boolean;
    readonly codec?: ZLinkStreamCompressionCodec;
}

export interface ZLinkStreamError {
    readonly error: ZLinkStreamSessionError;
    readonly message?: string;
    readonly disconnectReason?: ZLinkDisconnectReason;
}

export declare enum ZLinkDisconnectReason {
    Unknown = 0,
    HandshakeFailed = 3,
    TransportError = 4,
    ContextTerminated = 5
}

export interface ZLinkConnectTokenVerificationOptions {
    readonly enabled?: boolean;
    readonly key?: Uint8Array;
    readonly previousKey?: Uint8Array;
    readonly protocolId?: bigint;
    readonly spotAddress?: string;
}

export interface ZLinkStreamNodeOptions {
    readonly connectTokenVerification?: ZLinkConnectTokenVerificationOptions;
    readonly authenticationPacketName?: string;
    readonly maxConcurrentAuthentications?: number;
    readonly authenticationRetryDelayMs?: number;
    readonly admissionQueueEnabled?: boolean;
    readonly admissionQueueKey?: string;
    readonly admissionQueuePreviousKey?: string;
    readonly admissionQueueMeshName?: string;
    readonly admissionGlobalLimit?: number;
    readonly heartbeatIntervalMs?: number;
    readonly heartbeatTimeoutMs?: number;
    readonly idleTimeoutMs?: number;
    readonly bind?: string;
    readonly bindHost?: string;
    readonly advertiseHost?: string;
    readonly port?: number;
    readonly maxMessageSize?: number;
    readonly actorDispatchEnabled?: boolean;
    readonly tlsServer?: ZLinkStreamTlsServerOptions;
    readonly session?: Type;
}

export interface ZLinkStreamNodeBuilder {
    bind(endpoint: string): this;
    bind(port?: number): this;
    setBindHost(bindHost: string): this;
    setAdvertiseHost(advertiseHost: string): this;
    configureSocket(): ZLinkStreamSocketConfig;
    enableActorDispatch(): this;
    setHeartbeat(intervalMs: number, timeoutMs: number): this;
    setIdleTimeout(timeoutMs: number): this;
    setAuthenticationAdmission(packetName: string, maxConcurrentAuthentications?: number, authenticationRetryDelayMs?: number): this;
    setAdmissionQueueEnabled(enabled: boolean): this;
    setAdmissionQueueKey(key: string): this;
    setAdmissionQueuePreviousKey(key: string): this;
    setAdmissionQueueMeshName(meshName: string): this;
    setAdmissionGlobalLimit(limit: number): this;
    setConnectTokenVerification(options: ZLinkConnectTokenVerificationOptions): this;
    setTlsServer(certificatePath: string, keyPath: string, requireClientCertificate?: boolean): this;
    registerSession<TSession extends ZLinkSession>(sessionType: Type<TSession> | Type<ZLinkSessionFactory<TSession>>): this;
}

export interface ZLinkStreamSocketConfig {
    maxMessageSize: number;
}

export declare function ZLinkStreamPacket(): MethodDecorator;

export declare function ZLinkStreamRaw(): MethodDecorator;

export declare enum ZLinkStreamSessionError {
    Internal = "internal",
    TransportError = "transportError"
}

export interface ZLinkTimer {
    readonly isDisposed: boolean;
    cancel(signal?: AbortSignal): Promise<void>;
    dispose(): Promise<void>;
}

export interface ZLinkTimerOptions {
    overrunPolicy?: ZLinkTimerOverrunPolicy;
    maxCatchUpTicks?: number;
    stopOnUnhandledException?: boolean;
}
```

Heartbeat interval·timeout과 idle timeout의 기본값, 검증과 유휴 종료 규칙은 [STREAM session §7](../../../04-session/01-stream-session.ko.md#7-오류-경계)이 정한다.

`configureSocket().maxMessageSize`의 기본값은 `64 KiB`다. 이 상한은 StreamNode가
Core STREAM에서 client→server로 받는 complete message에만 적용하며, 크기는 6-byte
prefix를 제외한 header와 payload의 합으로 계산한다. `0`은 Framework 상한을 사용하지
않도록 Core의 `-1`로 변환하고, 음수는 startup configuration error다. 상한을 넘은
message는 session handler에 일부도 전달하지 않고 server에서 `EMSGSIZE`와 진단 trace를
남긴 뒤 연결을 종료한다. raw client는 별도 wire error code를 받지 않고 연결 종료를
관찰한다. server→client outbound에는 이 Framework 상한을 적용하지 않는다.

## 3. Timer scheduling과 worker

```ts
export declare enum ZLinkTimerOverrunPolicy {
    SkipLateTicks = "skipLateTicks",
    CatchUpBounded = "catchUpBounded",
    DelayNextTick = "delayNextTick"
}

export interface ZLinkTimerTick {
    readonly name: string;
    readonly deliveryIndex: bigint;
    readonly scheduledIndex: bigint;
    readonly periodMs: number;
    readonly scheduledAt: Date;
    readonly startedAt: Date;
    readonly scheduledElapsedMs: number;
    readonly startedElapsedMs: number;
    readonly delayMs: number;
    readonly skippedTicks: bigint;
}

export declare enum ZLinkUnhandledDispatchAction {
    ReplyError = "replyError",
    LogAndDrop = "logAndDrop",
    Drop = "drop",
    Throw = "throw"
}

export interface ZLinkUnhandledDispatchOptions {
    request: ZLinkUnhandledDispatchAction;
    send: ZLinkUnhandledDispatchAction;
    publish: ZLinkUnhandledDispatchAction;
}

export interface ZLinkWorkerCall<T> {
    timeoutMs(durationMs: number): ZLinkWorkerCall<T>;
    submit(signal?: AbortSignal): Promise<T>;
    yield(signal?: AbortSignal): Promise<T>;
}

export interface ZLinkWorkerOptions {
    readonly minThreads: number;
    readonly maxThreads: number;
    readonly idleTimeoutMs: number;
}
```

Timer option을 생략하면 `overrunPolicy`는 `ZLinkTimerOverrunPolicy.SkipLateTicks`,
`maxCatchUpTicks`는 `1`이다. `maxCatchUpTicks`는
`overrunPolicy === ZLinkTimerOverrunPolicy.CatchUpBounded`일 때만 사용하고 정수
`1..2_147_483_647` 범위인지 검증한다. 다른 policy에서는 이 값을 사용하지 않으며 이 범위로 validation하지
않는다. 이 설명은 기존 optional property public surface를 바꾸지 않는다.

Request의 result-bearing `submit()`은 terminal reply가 나올 때까지 현재 owner turn을 유지한다.
Actor Join은 별도의 `defer()`로 등록하고 현재 handler가 정상 종료한 뒤 실행한다.
Worker call의 `submit()`도 Worker 결과가 나올 때까지 현재 turn을 유지한다. `yield()`는 `SpotWide` User Spot
또는 Instance Spot의 shared turn에서만 그 turn을
반환한다. 다른 실행 문맥에서는 worker를 제출하거나 turn을 반환하지 않고 `invalidConfiguration`으로
완료한다.

인증 입장 설정의 기본값과 검증은 [인증 입장 제한](../../../04-session/03-authentication-admission.ko.md)이 정한다.
