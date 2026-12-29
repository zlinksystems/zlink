import {
  Disposable,
  RequiredZlinkStreamConnectorOptions,
  ZlinkStreamCodec,
  ZlinkStreamConnectionState,
  ZlinkStreamConnectionStateChanged,
  ZlinkStreamConnector,
  ZlinkStreamConnectorOptions,
  ZlinkStreamDispatchMode,
  ZlinkStreamEncodedPayload,
  ZlinkStreamError,
  ZlinkStreamErrorCode,
  ZlinkStreamException,
  ZlinkStreamExpectNoneCall,
  zlinkStreamJsonCodec,
  ZlinkStreamMessage,
  ZlinkStreamRequestSendingContext,
  ZlinkStreamReplyReceivedContext,
  ZlinkStreamAdmissionWaitingContext,
  ZlinkStreamMessageKind,
  ZlinkStreamMetadata,
  ZlinkStreamMetadataMap,
  ZlinkStreamRequestCall,
  ZlinkStreamActor,
  ZlinkStreamSendCall,
  ZlinkStreamSequenceCall,
  ZlinkStreamWaitCall
} from '../Contracts';
import { utf8Encode } from '@zlink-systems/stream-wire';
import {
  ZlinkStreamRequestBuilder,
  ZlinkStreamSendBuilder,
  ZlinkStreamWaitBuilder
} from './Calls/ZlinkStreamCallBuilders';
import {
  ZlinkStreamExpectNoneBuilder,
  ZlinkStreamSequenceBuilder
} from './Calls/ZlinkStreamObservationBuilders';
import {
  ZLINK_STREAM_HEARTBEAT_PING,
  ZLINK_STREAM_HEARTBEAT_PONG,
  ZlinkStreamFrameProtocol
} from './Protocol/ZlinkStreamFrameProtocol';
import { validateName } from './Protocol/ZlinkStreamPacketNameValidator';
import { ADMISSION_ENQUEUE } from './Protocol/ZlinkStreamAdmissionQueue';
import { normalizeOptions } from './ZlinkStreamConnectorOptions';
import {
  connectorError,
  throwIfAborted,
  unwrapStreamError,
  currentRegistrations,
  registerHandler,
  type HandlerRegistration
} from './ZlinkStreamSupport';
import { ZlinkStreamPendingRequests } from './ZlinkStreamPendingRequests';
import { ZlinkStreamReceivedMessages } from './ZlinkStreamReceivedMessages';
import { ZlinkStreamFrameSender } from './ZlinkStreamFrameSender';
import { ZlinkStreamReceiveDispatcher } from './ZlinkStreamReceiveDispatcher';
import { ZlinkStreamConnectorLifecycle } from './ZlinkStreamConnectorLifecycle';
import { ZlinkStreamConnectorEvents } from './ZlinkStreamConnectorEvents';
import { BrowserStreamTransportFactory } from './Transport/BrowserWebSocketConnection';
import { DefaultZlinkStreamActor, ZlinkStreamActors } from './ZlinkStreamActors';

const admissionEnqueuePayload = { codec: ZlinkStreamCodec.Json, payload: utf8Encode('{}') };

export class DefaultZlinkStreamConnector implements ZlinkStreamConnector {
  static readonly heartbeatPingName = ZLINK_STREAM_HEARTBEAT_PING;
  static readonly heartbeatPongName = ZLINK_STREAM_HEARTBEAT_PONG;

  private readonly receivedMessages: ZlinkStreamReceivedMessages;
  private readonly lifecycle: ZlinkStreamConnectorLifecycle;
  private readonly events = new ZlinkStreamConnectorEvents((callback, callbacks) =>
    this.receivedMessages.enqueueCallback(callback, callbacks)
  );
  private correlationCounter = 0n;
  private readonly pendingRequests: ZlinkStreamPendingRequests;
  private readonly frameSender: ZlinkStreamFrameSender;
  private readonly receiveDispatcher: ZlinkStreamReceiveDispatcher;
  private readonly requestSendingHandlers = new Set<
    HandlerRegistration<(context: ZlinkStreamRequestSendingContext) => void>
  >();
  private readonly replyReceivedHandlers = new Set<
    HandlerRegistration<
      (context: ZlinkStreamReplyReceivedContext, signal?: AbortSignal) => Promise<void> | void
    >
  >();
  private readonly boundActors: ZlinkStreamActors;

  readonly options: RequiredZlinkStreamConnectorOptions;

  constructor(options: ZlinkStreamConnectorOptions) {
    this.options = normalizeOptions(options, new BrowserStreamTransportFactory());
    const protocol = new ZlinkStreamFrameProtocol(this.options);
    this.frameSender = new ZlinkStreamFrameSender(protocol);
    this.pendingRequests = new ZlinkStreamPendingRequests(
      async (seq, writeOptions) =>
        this.frameSender.send(
          this.lifecycle.connectionForSend(),
          ZlinkStreamMessageKind.Request,
          ADMISSION_ENQUEUE,
          admissionEnqueuePayload,
          ZlinkStreamMetadataMap.empty,
          false,
          seq,
          this.nextCorrelationId(),
          undefined,
          writeOptions
        ),
      () => this.events.publishAdmissionQueued(),
      (position) => this.events.publishAdmissionPosition(position)
    );
    this.receivedMessages = new ZlinkStreamReceivedMessages(
      this.events,
      this.options.dispatchMode === ZlinkStreamDispatchMode.Immediate
    );
    this.boundActors = new ZlinkStreamActors(this, this.receivedMessages, this.events);
    this.receiveDispatcher = new ZlinkStreamReceiveDispatcher(
      protocol,
      this.pendingRequests,
      this.receivedMessages,
      this.frameSender,
      this.events,
      this.boundActors,
      (reason) => this.lifecycle.serverClosing(reason)
    );
    this.lifecycle = new ZlinkStreamConnectorLifecycle(
      this.options,
      this.pendingRequests,
      this.frameSender,
      this.receiveDispatcher,
      this.receivedMessages,
      this.boundActors,
      this.events
    );
  }

  get isConnected(): boolean {
    return this.lifecycle.isConnected;
  }

  get closeReason() {
    return this.lifecycle.closeReason;
  }

  get state(): ZlinkStreamConnectionState {
    return this.lifecycle.state;
  }

  get pendingDispatchCount(): number {
    return this.receivedMessages.pendingCallbacks;
  }

  get actors(): readonly ZlinkStreamActor[] {
    return this.boundActors.snapshot;
  }

  actor(actorId: string): ZlinkStreamActor | undefined {
    return this.boundActors.find(actorId);
  }

  onActorBound(
    handler: (actor: ZlinkStreamActor, signal?: AbortSignal) => Promise<void> | void
  ): Disposable {
    return this.boundActors.onBound(handler);
  }

  onActorUnbound(
    handler: (actor: ZlinkStreamActor, signal?: AbortSignal) => Promise<void> | void
  ): Disposable {
    return this.boundActors.onUnbound(handler);
  }

  /**
   * Spec stream-connector 32 §10: how many packets carrying `name` arrived on
   * the current connection. Arrivals are what is counted, so a message a
   * handler dispatched or a wait surface consumed still counts, and `Manual`
   * and `Immediate` report the same number. Establishing a connection resets
   * the count to 0, a reconnect included.
   */
  receivedCount(name: string): number {
    validateName(name);
    return this.receivedMessages.receivedCount(name);
  }

  onErrorReceived(
    handler: (error: ZlinkStreamError, signal?: AbortSignal) => Promise<void> | void
  ): Disposable {
    return this.events.onError(handler);
  }

  onDisconnected(handler: (signal?: AbortSignal) => Promise<void> | void): Disposable {
    return this.events.onDisconnected(handler);
  }

  onConnectionStateChanged(
    handler: (
      change: ZlinkStreamConnectionStateChanged,
      signal?: AbortSignal
    ) => Promise<void> | void
  ): Disposable {
    return this.events.onStateChanged(handler);
  }

  onRequestSending(handler: (context: ZlinkStreamRequestSendingContext) => void): Disposable {
    return registerHandler(this.requestSendingHandlers, handler);
  }

  onAdmissionWaiting(
    handler: (
      context: ZlinkStreamAdmissionWaitingContext,
      signal?: AbortSignal
    ) => Promise<void> | void
  ): Disposable {
    return this.events.onAdmissionWaiting(handler);
  }

  onAdmissionQueued(handler: (signal?: AbortSignal) => Promise<void> | void): Disposable {
    return this.events.onAdmissionQueued(handler);
  }

  onAdmissionPosition(
    handler: (
      position: number,
      estimatedWaitMs: number,
      signal?: AbortSignal
    ) => Promise<void> | void
  ): Disposable {
    return this.events.onAdmissionPosition(handler);
  }

  onReplyReceived(
    handler: (
      context: ZlinkStreamReplyReceivedContext,
      signal?: AbortSignal
    ) => Promise<void> | void
  ): Disposable {
    return registerHandler(this.replyReceivedHandlers, handler);
  }

  async connect(signal?: AbortSignal): Promise<void> {
    await this.lifecycle.connect(signal);
  }

  async close(signal?: AbortSignal): Promise<void> {
    await this.lifecycle.close(signal);
  }

  async dispatch(signal?: AbortSignal): Promise<void> {
    await this.lifecycle.dispatch(signal);
  }

  send(payload: unknown, messageType?: Function): ZlinkStreamSendCall {
    const encoded = this.encodePayload(payload, messageType);
    return new ZlinkStreamSendBuilder(this, this.resolveNameOrDefault(encoded), encoded);
  }

  request(payload: unknown, messageType?: Function): ZlinkStreamRequestCall {
    const encoded = this.encodePayload(payload, messageType);
    return new ZlinkStreamRequestBuilder(
      this,
      this.resolveNameOrDefault(encoded),
      encoded,
      (callback) => this.receivedMessages.enqueueCallback(callback)
    );
  }

  on<TPayload = ZlinkStreamEncodedPayload>(
    nameOrType: string | Function,
    handler: (message: ZlinkStreamMessage<TPayload>, signal?: AbortSignal) => Promise<void> | void,
    messageType?: Function
  ): Disposable {
    const target = this.observedTarget(nameOrType);
    const encodedHandler = (
      message: ZlinkStreamMessage<ZlinkStreamEncodedPayload>,
      signal?: AbortSignal
    ) =>
      handler(
        {
          name: message.name,
          metadata: message.metadata,
          payload: this.decodePayload<TPayload>(message.payload, messageType ?? target.messageType),
          actorId: message.actorId
        },
        signal
      );
    return this.receivedMessages.on(target.name, encodedHandler);
  }

  sendForActor(
    actor: DefaultZlinkStreamActor,
    payload: unknown,
    messageType?: Function
  ): ZlinkStreamSendCall {
    const encoded = this.encodePayload(payload, messageType);
    return new ZlinkStreamSendBuilder(
      this,
      this.resolveNameOrDefault(encoded),
      encoded,
      actor.slot,
      () => actor.ensureBound()
    );
  }

  requestForActor(
    actor: DefaultZlinkStreamActor,
    payload: unknown,
    messageType?: Function
  ): ZlinkStreamRequestCall {
    const encoded = this.encodePayload(payload, messageType);
    return new ZlinkStreamRequestBuilder(
      this,
      this.resolveNameOrDefault(encoded),
      encoded,
      (callback) => this.receivedMessages.enqueueCallback(callback),
      actor.slot,
      () => actor.ensureBound()
    );
  }

  onActorMessage<TPayload>(
    actor: DefaultZlinkStreamActor,
    nameOrType: string | Function,
    handler: (message: ZlinkStreamMessage<TPayload>, signal?: AbortSignal) => Promise<void> | void,
    messageType?: Function
  ): Disposable {
    const target = this.observedTarget(nameOrType);
    const encodedHandler = (
      message: ZlinkStreamMessage<ZlinkStreamEncodedPayload>,
      signal?: AbortSignal
    ) =>
      handler(
        {
          name: message.name,
          metadata: message.metadata,
          payload: this.decodePayload<TPayload>(message.payload, messageType ?? target.messageType),
          actorId: message.actorId
        },
        signal
      );
    return this.receivedMessages.on(target.name, encodedHandler, actor);
  }

  waitFor<TPayload = ZlinkStreamEncodedPayload>(
    nameOrType: string | Function
  ): ZlinkStreamWaitCall<TPayload> {
    const target = this.observedTarget(nameOrType);
    return new ZlinkStreamWaitBuilder<TPayload>(this, target.name, target.messageType);
  }

  expectNone<TPayload = ZlinkStreamEncodedPayload>(
    nameOrType: string | Function
  ): ZlinkStreamExpectNoneCall<TPayload> {
    const target = this.observedTarget(nameOrType);
    return new ZlinkStreamExpectNoneBuilder<TPayload>(this, target.name, target.messageType);
  }

  waitForSequence<TPayload = ZlinkStreamEncodedPayload>(
    nameOrType: string | Function
  ): ZlinkStreamSequenceCall<TPayload> {
    const target = this.observedTarget(nameOrType);
    return new ZlinkStreamSequenceBuilder<TPayload>(this, target.name, target.messageType);
  }

  /**
   * Spec stream-connector 32 §10.1: each observed surface offers both ways of
   * naming a packet. A string is the name the caller states; a constructor
   * goes through the options' `nameResolver` — the same resolver `send` and
   * `request` use — and stays attached so decode receives that type.
   */
  private observedTarget(nameOrType: string | Function): {
    name: string;
    messageType?: Function;
  } {
    const messageType = typeof nameOrType === 'function' ? nameOrType : undefined;
    const name =
      typeof nameOrType === 'function' ? this.options.nameResolver.resolve(nameOrType) : nameOrType;
    if (typeof name !== 'string') {
      throw connectorError(
        ZlinkStreamErrorCode.ValidationFailed,
        'Packet name must be a string or a payload constructor.'
      );
    }
    validateName(name);
    return { name, messageType };
  }

  /**
   * Consumes the first message under `name` that `predicate` accepts, or
   * resolves `undefined` when `timeoutMs` elapses first.
   *
   * A timeout is not a failure here. Each wait surface decides what its own
   * timeout means — `waitFor` fails on it while `expectNone` succeeds — and
   * reports that decision as `ValidationFailed` (spec stream-connector 32
   * §10.1.1; .NET `ZlinkStreamReceivedMessages.WaitForAsync` parity). Losing
   * the connection the wait observes is the one ending decided here, because
   * the wait has no place left to observe: that is `Disconnected` for every
   * surface (§10.1.1).
   */
  waitForMessage<TPayload>(
    name: string,
    timeoutMs: number,
    predicate: (message: ZlinkStreamMessage<TPayload>) => boolean,
    signal?: AbortSignal,
    messageType?: Function
  ): Promise<ZlinkStreamMessage<TPayload> | undefined> {
    validateName(name);
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
      throw connectorError(
        ZlinkStreamErrorCode.ValidationFailed,
        'Timeout must be a non-negative finite number.'
      );
    }
    throwIfAborted(signal);
    return new Promise((resolve, reject) => {
      let done = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
      let disposable: Disposable | undefined;
      const onAbort = () =>
        finish(connectorError(ZlinkStreamErrorCode.Disconnected, 'Operation canceled.'));
      const finish = (error?: unknown, message?: ZlinkStreamMessage<TPayload>) => {
        if (done) {
          return;
        }
        done = true;
        signal?.removeEventListener('abort', onAbort);
        if (timer !== undefined) {
          clearTimeout(timer);
        }
        disposable?.dispose();
        if (error !== undefined) {
          reject(error);
        } else {
          resolve(message);
        }
      };
      const deadline = performance.now() + timeoutMs;
      timer = setTimeout(() => finish(), timeoutMs);
      signal?.addEventListener('abort', onAbort, { once: true });
      // Spec stream-connector 32 §7: a wait surface is not a registered
      // callback. It observes the packets the receive queue has not delivered
      // yet and consumes the one it matches, in both dispatch modes, so
      // `Manual` completes this wait without a dispatch pump.
      disposable = this.receivedMessages.observe(
        name,
        (message) => {
          if (done) {
            return false;
          }
          try {
            const decoded = {
              name: message.name,
              metadata: message.metadata,
              payload: this.decodePayload<TPayload>(message.payload, messageType, true),
              actorId: message.actorId
            };
            if (!predicate(decoded)) {
              return false;
            }
            finish(undefined, decoded);
          } catch (cause) {
            finish(cause);
          }
          return true;
        },
        () =>
          finish(
            connectorError(
              ZlinkStreamErrorCode.Disconnected,
              `The connection this wait for '${name}' observed has ended.`
            )
          ),
        () => {
          if (performance.now() >= deadline) finish();
          return done;
        }
      );
    });
  }

  private encodePayload(payload: unknown, messageType?: Function): ZlinkStreamEncodedPayload {
    if (isEncodedPayload(payload)) {
      return payload;
    }
    const codec = this.options.codec ?? zlinkStreamJsonCodec;
    try {
      return codec.encode(payload, messageType);
    } catch (cause) {
      if (
        cause instanceof ZlinkStreamException &&
        cause.error.code === ZlinkStreamErrorCode.ValidationFailed
      ) {
        throw cause;
      }
      throw connectorError(
        ZlinkStreamErrorCode.ValidationFailed,
        cause instanceof Error ? cause.message : String(cause),
        cause
      );
    }
  }

  private decodePayload<TPayload>(
    payload: ZlinkStreamEncodedPayload,
    messageType?: Function,
    decodeUnconfiguredJson = false
  ): TPayload {
    if (this.options.codec !== undefined) {
      return this.options.codec.decode<TPayload>(payload, messageType);
    }
    if (
      decodeUnconfiguredJson ? payload.codec === ZlinkStreamCodec.Json : messageType !== undefined
    ) {
      return zlinkStreamJsonCodec.decode<TPayload>(payload, messageType);
    }
    return payload as TPayload;
  }

  async sendEncoded(
    kind: ZlinkStreamMessageKind,
    name: string,
    payload: ZlinkStreamEncodedPayload,
    metadata: ZlinkStreamMetadata,
    compress: boolean,
    requestSeq: bigint | undefined,
    signal?: AbortSignal,
    correlationId?: string,
    actorSlot?: number
  ): Promise<void> {
    await this.frameSender.send(
      this.lifecycle.connectionForSend(),
      kind,
      name,
      payload,
      metadata,
      compress,
      requestSeq,
      correlationId,
      actorSlot,
      { signal }
    );
  }

  /**
   * One-way unreliable send (stream-connector spec §5.1): the frame is built once as `Unreliable`
   * (kind 6) and accepted into the connection's latest-per-channel queue. An Actor slot uses only
   * the generation the server announced; without one the send is `ValidationFailed` (§5.6).
   */
  sendUnreliableEncoded(
    name: string,
    payload: ZlinkStreamEncodedPayload,
    metadata: ZlinkStreamMetadata,
    compress: boolean,
    channel: number,
    signal?: AbortSignal,
    actorSlot?: number
  ): void {
    throwIfAborted(signal);
    if (compress) {
      throw connectorError(
        ZlinkStreamErrorCode.ValidationFailed,
        'An unreliable message must not be compressed.'
      );
    }
    const connection = this.lifecycle.connectionForSend();
    let bindingGeneration = 0;
    if (actorSlot !== undefined) {
      const generation = this.boundActors.findSlot(actorSlot)?.bindingGeneration;
      if (generation === undefined) {
        throw connectorError(
          ZlinkStreamErrorCode.ValidationFailed,
          'The Actor is no longer bound or its binding generation has not arrived.'
        );
      }
      bindingGeneration = generation;
    }
    this.frameSender.sendUnreliable(
      connection,
      name,
      payload,
      metadata,
      actorSlot,
      channel,
      bindingGeneration
    );
  }

  /**
   * Per-connector monotonic correlation id (hex). The client generates it on each request
   * and the server echoes it back on the reply.
   */
  private nextCorrelationId(): string {
    this.correlationCounter += 1n;
    return this.correlationCounter.toString(16);
  }

  async requestEncoded(
    name: string,
    payload: ZlinkStreamEncodedPayload,
    metadata: ZlinkStreamMetadata,
    compress: boolean,
    timeoutMs: number,
    signal?: AbortSignal,
    actorSlot?: number
  ): Promise<ZlinkStreamEncodedPayload> {
    const startedAt = performance.now();
    const actorId =
      actorSlot === undefined ? undefined : this.boundActors.resolve(actorSlot).actorId;
    let requestMetadata = metadata;
    const sendingContext: ZlinkStreamRequestSendingContext = {
      requestPacketName: name,
      actorId,
      setMetadata(key, value) {
        requestMetadata = requestMetadata.with(key, value);
      }
    };
    try {
      throwIfAborted(signal);
      for (const { handler } of currentRegistrations(this.requestSendingHandlers)) {
        try {
          handler(sendingContext);
        } catch (cause) {
          this.events.publishError(
            {
              code: ZlinkStreamErrorCode.UserCallbackFailed,
              message: 'Request sending hook failed.',
              cause
            },
            signal
          );
        }
      }
      const connection = this.lifecycle.connectionForSend();
      const correlationId = this.nextCorrelationId();
      const reply = await this.pendingRequests.submit({
        packetName: name,
        timeoutMs,
        maxAdmissionWaitMs: this.options.maxAdmissionWaitMs,
        signal,
        send: this.frameSender.createRequestSender(
          connection,
          name,
          payload,
          requestMetadata,
          compress,
          correlationId,
          actorSlot
        ),
        onAdmissionWaiting: (retryAfterMs) =>
          this.events.publishAdmissionWaiting(
            actorId === undefined
              ? { requestPacketName: name, retryAfterMs }
              : { requestPacketName: name, actorId, retryAfterMs },
            signal
          )
      });
      this.publishReplyReceived(
        {
          requestPacketName: name,
          actorId,
          succeeded: true,
          reply: { ...reply, actorId },
          elapsed: performance.now() - startedAt
        },
        signal
      );
      return reply.payload;
    } catch (error) {
      // Spec stream-connector 32 §5.7: the reply received hook reports the
      // result the connector decided, so a request the caller canceled skips it.
      if (signal?.aborted === true) throw error;
      this.publishReplyReceived(
        {
          requestPacketName: name,
          actorId,
          succeeded: false,
          error: unwrapStreamError(error),
          elapsed: performance.now() - startedAt
        },
        signal
      );
      throw error;
    }
  }

  private publishReplyReceived(
    context: ZlinkStreamReplyReceivedContext,
    signal?: AbortSignal
  ): void {
    if (this.replyReceivedHandlers.size === 0) return;
    this.receivedMessages.enqueueCallback(
      () => {
        for (const { handler } of currentRegistrations(this.replyReceivedHandlers)) {
          this.events.runUserCallback(
            () => handler(context, signal),
            'Reply received hook failed.',
            signal
          );
        }
      },
      () => this.replyReceivedHandlers.size
    );
  }

  private resolveNameOrDefault(payload: ZlinkStreamEncodedPayload): string | undefined {
    if (payload.messageType === undefined) {
      return undefined;
    }
    return this.options.nameResolver.resolve(payload.messageType);
  }
}

function isEncodedPayload(value: unknown): value is ZlinkStreamEncodedPayload {
  if (value === null || typeof value !== 'object') {
    return false;
  }
  const candidate = value as Partial<ZlinkStreamEncodedPayload>;
  return typeof candidate.codec === 'number' && candidate.payload instanceof Uint8Array;
}
