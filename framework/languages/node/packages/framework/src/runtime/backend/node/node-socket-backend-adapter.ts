import type { OperationObserver } from '../../foundation/operation-registry';
import { RequestRuntime } from '../../foundation/request-runtime';
import type { PendingOperation } from '../../foundation/operation-registry';
import { ZLINK_DEFAULT_PUBLIC_WEIGHT } from '../../../contracts/Configuration/RegistrationBuilderPolicy';
import type { Socket } from '@zlink-systems/zlink';
import type { Message } from '../../../contracts/Common/Message';
import type { ZLinkBackendObject } from '../contracts';
import { ZLinkBufferMessage } from '../runtime-message';
import {
  closeBindingHandle,
  isContextTerminatedError,
  isRouteRecvRetryable,
  submitBindingRequest,
  submitBindingRawRequest,
  submitBindingSend,
  closeBindingReply,
  submitBindingPublish,
  submitBindingReply,
  submitBindingAsyncSend,
  submitBindingSyncSend,
  toNativeMessageLike,
  toNativeRoutingId,
  translateBindingResultError,
  zlink,
  type ZLinkBindingModule,
  type ZLinkBindingRequestOperation,
  type ZLinkBindingPublishOperation,
  type ZLinkBindingReplyOperation,
  type ZLinkBindingAsyncSendOperation
} from './node-backend-adapter-support';
import { ZLinkNodeEventLoopPoller } from './node-event-loop-poller';
import { disconnectSocketPeer } from '../socket-peer-disconnect';
export { disconnectSocketPeer } from '../socket-peer-disconnect';

const eventLoopPollers = new WeakMap<object, ZLinkNodeEventLoopPoller>();

/**
 * Per-message snapshot copied out of a socket's reusable native `Received`.
 * Never reused across receives so asynchronous handlers keep their own payload
 * and replyToken untouched when later messages arrive on the same socket.
 */
class NodeBackendReceivedRecord {
  readonly routingId: unknown;
  readonly routeGeneration: bigint;
  readonly replyToken: unknown | null;
  readonly payload: Buffer | undefined;
  private _parts: readonly Message[] | undefined;

  constructor(received: InstanceType<ZLinkBindingModule['Received']>) {
    this.routingId = received.routingId;
    this.routeGeneration = received.routeGeneration;
    this.replyToken = received.replyToken;
    const rawParts = received.parts;
    if (rawParts.length === 1) {
      this.payload = ZLinkBufferMessage.retainPayload(rawParts[0]!);
      this._parts = undefined;
    } else {
      this.payload = undefined;
      const retained = new Array<Message>(rawParts.length);
      for (let index = 0; index < rawParts.length; index += 1) {
        retained[index] = ZLinkBufferMessage.fromOwned(
          ZLinkBufferMessage.retainPayload(rawParts[index]!)
        );
      }
      this._parts = retained;
    }
  }

  get parts(): readonly Message[] {
    this._parts ??= this.payload === undefined ? [] : [ZLinkBufferMessage.fromOwned(this.payload)];
    return this._parts;
  }

  close(): void {
    // Payload Buffers retain JS-owned storage; the socket owns its reusable Received.
  }
}

export function wrapSocket<T extends { close(): void }>(
  nativeInstance: T,
  pollCompletion?: boolean,
  pollConnect = false
): T & ZLinkBackendObject {
  const socket = nativeInstance as T & {
    options?: {
      probe?: boolean;
      handover?: boolean;
      peerWeight?: number;
      sendHwm?: number;
      recvHwm?: number;
      recvTimeout?: number;
      sendTimeout?: number;
      noDrop?: boolean;
      linger?: number;
      immediate?: boolean;
      tcpKeepalive?: number;
      tcpKeepaliveIdle?: number;
      tcpKeepaliveInterval?: number;
      tcpKeepaliveCount?: number;
      tcpMaxrt?: number;
      maxMsgSize?: bigint;
      lastEndpoint?: string;
    };
  };
  if (socket.options !== undefined) socket.options.linger = 0;
  const hasRequest = typeof (nativeInstance as { request?: unknown }).request === 'function';
  const hasRoutedPeer =
    hasRequest && typeof (nativeInstance as { reply?: unknown }).reply === 'function';
  const hasStream = typeof (nativeInstance as { recvPacket?: unknown }).recvPacket === 'function';
  const eventLoopPoller =
    pollCompletion === undefined
      ? undefined
      : new ZLinkNodeEventLoopPoller(
          nativeInstance as unknown as Socket,
          pollCompletion,
          () => {},
          false,
          pollConnect
        );
  const requests = new RequestRuntime();
  let reusableReceived: InstanceType<ZLinkBindingModule['Received']> | undefined;
  const closeReusableReceived = (): void => {
    if (reusableReceived !== undefined) {
      const current = reusableReceived;
      reusableReceived = undefined;
      current.close();
    }
  };
  const submitSocketRequest = (
    operation: ZLinkBindingRequestOperation,
    payload: unknown,
    timeoutMs: number | undefined,
    recordReceived: (() => void) | undefined,
    onAdmitted: (() => void) | undefined,
    requestOperation: PendingOperation<unknown> | undefined,
    receiver: OperationObserver<unknown, unknown> | undefined
  ): Promise<readonly unknown[]> => {
    const pending = requests.begin(timeoutMs, undefined, requestOperation);
    if (receiver !== undefined) {
      submitBindingRequest(
        operation,
        payload,
        timeoutMs,
        recordReceived,
        onAdmitted,
        pending,
        receiver
      );
      return pending.promise as Promise<readonly unknown[]>;
    }
    try {
      submitBindingRequest(operation, payload, timeoutMs, recordReceived, onAdmitted, pending, {
        operationCompleted: (_id, parts) => {
          if (!pending.reply(parts))
            closeBindingReply(parts as readonly import('@zlink-systems/zlink').Message[]);
        },
        operationFailed: (_id, error) => pending.replyFailure(error)
      });
    } catch (error) {
      pending.replyFailure(error);
    }
    return pending.promise as Promise<readonly unknown[]>;
  };
  const adapter = {
    nativeInstance,
    setEventLoopHandler(handler: (receiveReady: boolean, connectReady: boolean) => void): void {
      eventLoopPoller?.setReadableHandler((receiveReady, _routeReady, connectReady) => {
        handler(receiveReady, connectReady);
      });
    },
    setWritableHandler(handler: (() => void) | undefined): void {
      eventLoopPoller?.setWritableHandler(handler);
    },
    retainReply(parts: readonly unknown[]): readonly unknown[] {
      return parts.map((part) =>
        zlink.Message.from(toNativeMessageLike(part) as Parameters<typeof zlink.Message.from>[0])
      );
    },
    connectionAttemptsSnapshot(): readonly {
      readonly endpoint: string;
      readonly state: number;
      readonly intentId?: bigint;
    }[] {
      return (
        nativeInstance as T & {
          connectionAttemptsSnapshot(): readonly {
            readonly endpoint: string;
            readonly state: number;
            readonly intentId?: bigint;
          }[];
        }
      ).connectionAttemptsSnapshot();
    },
    async dispose(): Promise<void> {
      requests.close();
      eventLoopPoller?.dispose();
      closeReusableReceived();
      closeBindingHandle(nativeInstance);
    },
    close(): void {
      eventLoopPoller?.dispose();
      closeReusableReceived();
      nativeInstance.close();
    },
    bind(endpoint: string): void {
      (nativeInstance as T & { bind(endpoint: string): void }).bind(endpoint);
    },
    unbind(endpoint: string): void {
      (nativeInstance as T & { unbind(endpoint: string): void }).unbind(endpoint);
    },
    connect(endpoint: string): void {
      (nativeInstance as T & { connect(endpoint: string): void }).connect(endpoint);
    },
    disconnect(endpoint: string): void {
      (nativeInstance as T & { disconnect(endpoint: string): void }).disconnect(endpoint);
    },
    setChannelName(channelName: string): void {
      const setChannelName = (nativeInstance as T & { setChannelName?: (value: string) => void })
        .setChannelName;
      setChannelName?.call(nativeInstance, channelName);
    },
    setProbe(enabled: boolean): void {
      requireSocketOptions(socket).probe = enabled;
    },
    setTlsServer(cert: string, key: string, requireClientCert?: boolean): void {
      (
        nativeInstance as T & {
          setTlsServer(cert: string, key: string, requireClientCert?: boolean): void;
        }
      ).setTlsServer(cert, key, requireClientCert);
    },
    setSubscription(topic: string): void {
      (nativeInstance as T & { setSubscription(topic: string): void }).setSubscription(topic);
    },
    unsetSubscription(topic: string): void {
      (nativeInstance as T & { unsetSubscription(topic: string): void }).unsetSubscription(topic);
    },
    subscribe(result: unknown, flags?: number): boolean {
      return Boolean(
        (
          nativeInstance as T & {
            subscribe(result: unknown, flags?: number): boolean;
          }
        ).subscribe(result, flags)
      );
    },
    get lastEndpoint(): string | undefined {
      return socket.options?.lastEndpoint;
    },
    setRoutingId(routingId: unknown): void {
      (nativeInstance as T & { setRoutingId(value: unknown): void }).setRoutingId(
        toNativeRoutingId(routingId)
      );
    },
    get lingerMs(): number {
      return requireSocketOptions(socket).linger!;
    },
    set lingerMs(value: number) {
      requireSocketOptions(socket).linger = value;
    },
    get immediate(): boolean {
      return requireSocketOptions(socket).immediate ?? false;
    },
    set immediate(value: boolean) {
      requireSocketOptions(socket).immediate = value;
    },
    get tcpKeepalive(): number {
      return requireSocketOptions(socket).tcpKeepalive ?? -1;
    },
    set tcpKeepalive(value: number) {
      requireSocketOptions(socket).tcpKeepalive = value;
    },
    get tcpKeepaliveIdle(): number {
      return requireSocketOptions(socket).tcpKeepaliveIdle ?? -1;
    },
    set tcpKeepaliveIdle(value: number) {
      requireSocketOptions(socket).tcpKeepaliveIdle = value;
    },
    get tcpKeepaliveInterval(): number {
      return requireSocketOptions(socket).tcpKeepaliveInterval ?? -1;
    },
    set tcpKeepaliveInterval(value: number) {
      requireSocketOptions(socket).tcpKeepaliveInterval = value;
    },
    get tcpKeepaliveCount(): number {
      return requireSocketOptions(socket).tcpKeepaliveCount ?? -1;
    },
    set tcpKeepaliveCount(value: number) {
      requireSocketOptions(socket).tcpKeepaliveCount = value;
    },
    get tcpMaxrt(): number {
      return requireSocketOptions(socket).tcpMaxrt ?? 0;
    },
    set tcpMaxrt(value: number) {
      requireSocketOptions(socket).tcpMaxrt = value;
    },
    get handover(): boolean {
      return requireSocketOptions(socket).handover ?? false;
    },
    set handover(value: boolean) {
      requireSocketOptions(socket).handover = value;
    },
    get peerWeight(): number {
      return socket.options?.peerWeight ?? ZLINK_DEFAULT_PUBLIC_WEIGHT;
    },
    set peerWeight(value: number) {
      requireSocketOptions(socket).peerWeight = value;
    },
    get sendHighWaterMark(): number {
      return Number(socket.options?.sendHwm ?? 0n);
    },
    set sendHighWaterMark(value: number) {
      requireSocketOptions(socket).sendHwm = value;
    },
    get sendTimeout(): number {
      return requireSocketOptions(socket).sendTimeout ?? 0;
    },
    set sendTimeout(value: number) {
      requireSocketOptions(socket).sendTimeout = value;
    },
    get noDrop(): boolean {
      return socket.options?.noDrop ?? false;
    },
    set noDrop(value: boolean) {
      requireSocketOptions(socket).noDrop = value;
    },
    get receiveHighWaterMark(): number {
      return Number(socket.options?.recvHwm ?? 0n);
    },
    set receiveHighWaterMark(value: number) {
      requireSocketOptions(socket).recvHwm = value;
    },
    get receiveTimeoutMs(): number {
      return socket.options?.recvTimeout ?? 0;
    },
    set receiveTimeoutMs(value: number) {
      requireSocketOptions(socket).recvTimeout = value;
    },
    get sendTimeoutMs(): number {
      return socket.options?.sendTimeout ?? 0;
    },
    set sendTimeoutMs(value: number) {
      requireSocketOptions(socket).sendTimeout = value;
    },
    get maxMessageSize(): number {
      return Number(socket.options?.maxMsgSize ?? 0n);
    },
    set maxMessageSize(value: number) {
      requireSocketOptions(socket).maxMsgSize = BigInt(value);
    },
    send(...args: unknown[]): unknown {
      if (hasStream) {
        const [routingId, payload] = args as [unknown, unknown];
        const operation = (
          nativeInstance as T & {
            send(routingId: unknown): ZLinkBindingAsyncSendOperation;
          }
        ).send(toNativeRoutingId(routingId));
        submitBindingSyncSend(operation, payload);
        return true;
      }
      if (hasRoutedPeer) {
        const [routingId, payload] = args as [unknown, unknown];
        return submitBindingAsyncSend(
          (nativeInstance as T & { send(routingId: unknown): ZLinkBindingAsyncSendOperation }).send(
            toNativeRoutingId(routingId)
          ),
          payload
        );
      }
      const [payload, flags] = args as [unknown, number | undefined];
      if (hasRequest) {
        return submitBindingAsyncSend(
          (nativeInstance as T & { send(): ZLinkBindingAsyncSendOperation }).send(),
          payload
        );
      }
      const operation = (
        nativeInstance as T & {
          send(): ZLinkBindingAsyncSendOperation;
        }
      ).send();
      if ((flags ?? zlink.SendFlags.None) === zlink.SendFlags.DontWait) {
        submitBindingSyncSend(operation, payload);
        return true;
      }
      return submitBindingAsyncSend(operation, payload);
    },
    submit(routingId: unknown, payload: unknown): Promise<void> {
      if (!hasStream) throw new TypeError('Async stream send requires a STREAM socket.');
      return submitBindingAsyncSend(
        (nativeInstance as T & { send(routingId: unknown): ZLinkBindingAsyncSendOperation }).send(
          toNativeRoutingId(routingId)
        ),
        payload
      );
    },
    submitSend(payload: unknown): import('../raw-binding-port').ZLinkRawSendSubmission {
      if (!hasRequest || hasRoutedPeer) {
        throw new TypeError('Direct submitSend requires a DEALER socket.');
      }
      return submitBindingSend(
        (nativeInstance as T & { send(): ZLinkBindingAsyncSendOperation }).send(),
        payload
      );
    },
    submitRequest(
      payload: unknown,
      timeoutMs: number | undefined,
      deadlineMs?: number
    ): import('@zlink-systems/zlink').RequestSubmission {
      if (!hasRequest || hasRoutedPeer) {
        throw new TypeError('Direct submitRequest requires a DEALER socket.');
      }
      return submitBindingRawRequest(
        (nativeInstance as T & { request(): ZLinkBindingRequestOperation }).request(),
        payload,
        timeoutMs,
        deadlineMs
      );
    },
    request(...args: unknown[]): unknown {
      if (hasRoutedPeer) {
        const [routingId, payload, timeoutMs, onAdmitted, requestOperation, receiver] = args as [
          unknown,
          unknown,
          number | undefined,
          (() => void) | undefined,
          PendingOperation<unknown> | undefined,
          OperationObserver<unknown, unknown> | undefined
        ];
        return submitSocketRequest(
          (
            nativeInstance as T & { request(routingId: unknown): ZLinkBindingRequestOperation }
          ).request(toNativeRoutingId(routingId)),
          payload,
          timeoutMs,
          undefined,
          onAdmitted,
          requestOperation,
          receiver
        );
      }
      if (hasRequest) {
        const [payload, timeoutMs, onAdmitted, requestOperation, receiver] = args as [
          unknown,
          number | undefined,
          (() => void) | undefined,
          PendingOperation<unknown> | undefined,
          OperationObserver<unknown, unknown> | undefined
        ];
        return submitSocketRequest(
          (nativeInstance as T & { request(): ZLinkBindingRequestOperation }).request(),
          payload,
          timeoutMs,
          undefined,
          onAdmitted,
          requestOperation,
          receiver
        );
      }
      throw new TypeError('Backend request requires a DEALER or ROUTER socket.');
    },
    reply(...args: unknown[]): unknown {
      const [routingId, replyToken, payload] = args as [unknown, unknown, unknown];
      const operation = (
        nativeInstance as T & {
          reply(routingId: unknown, replyToken: unknown): ZLinkBindingReplyOperation;
        }
      ).reply(toNativeRoutingId(routingId), replyToken);
      return args.length < 3 ? operation : submitBindingReply(operation, payload);
    },
    recv(flags?: number): unknown {
      reusableReceived ??= new zlink.Received();
      let ok = false;
      try {
        ok = (
          nativeInstance as T & {
            recv(result: unknown, flags?: number): boolean;
          }
        ).recv(reusableReceived, flags);
      } catch (error) {
        if (isRouteRecvRetryable(error)) {
          return undefined;
        }
        throw error;
      }
      if (!ok) {
        return undefined;
      }
      return new NodeBackendReceivedRecord(reusableReceived);
    },
    configureUdp(
      key: Uint8Array,
      previous: Uint8Array | undefined,
      protocol: bigint,
      address: string
    ): void {
      const stream = nativeInstance as T & {
        configureUdp?: (
          key: Uint8Array,
          previous: Uint8Array | undefined,
          protocol: bigint,
          address: string
        ) => void;
      };
      if (stream.configureUdp === undefined)
        throw new Error('The installed ZLink binding does not support STREAM UDP.');
      stream.configureUdp(key, previous, protocol, address);
    },
    sendUnreliable(
      rid: unknown,
      channel: number,
      generation: number,
      headerLength: number,
      body: Uint8Array
    ): boolean {
      const stream = nativeInstance as T & {
        sendUnreliable?: (
          rid: unknown,
          channel: number,
          generation: number,
          headerLength: number,
          body: Uint8Array
        ) => boolean;
      };
      if (stream.sendUnreliable === undefined) {
        throw new Error('The installed ZLink binding does not support STREAM unreliable send.');
      }
      try {
        return stream.sendUnreliable(
          toNativeRoutingId(rid),
          channel,
          generation,
          headerLength,
          body
        );
      } catch (error) {
        throw translateBindingResultError(error, 'submit');
      }
    },
    recvPacket(packet: unknown, flags?: number): boolean {
      if (!hasStream) throw new TypeError('Packet receive requires a STREAM socket.');
      try {
        return (
          nativeInstance as T & {
            recvPacket(result: unknown, flags?: number): boolean;
          }
        ).recvPacket(packet, flags);
      } catch (error) {
        if (isRouteRecvRetryable(error)) return false;
        throw error;
      }
    },
    publish(...args: unknown[]): unknown {
      if (args.length >= 2) {
        const [topic, payload] = args as [string, unknown];
        submitBindingPublish(
          (nativeInstance as T & { publish(topic: string): ZLinkBindingPublishOperation }).publish(
            topic
          ),
          payload
        );
        return;
      }
      throw new TypeError('Backend publish requires a topic and payload.');
    },
    async sendToSpot(
      targetRid: unknown,
      targetSpot: unknown,
      payload: unknown,
      _flags?: number
    ): Promise<void> {
      const operation = (
        nativeInstance as T & {
          sendToSpot(targetRid: unknown, targetSpot: unknown): ZLinkBindingAsyncSendOperation;
        }
      ).sendToSpot(toNativeRoutingId(targetRid), toNativeRoutingId(targetSpot));
      await submitBindingAsyncSend(operation, payload);
    },
    requestToSpot(
      targetRid: unknown,
      targetSpot: unknown,
      payload: unknown,
      timeoutMs?: number,
      onAdmitted?: () => void,
      requestOperation?: PendingOperation<unknown>,
      receiver?: OperationObserver<unknown, unknown>
    ): Promise<readonly unknown[]> {
      return submitSocketRequest(
        (
          nativeInstance as T & {
            requestToSpot(targetRid: unknown, targetSpot: unknown): ZLinkBindingRequestOperation;
          }
        ).requestToSpot(toNativeRoutingId(targetRid), toNativeRoutingId(targetSpot)),
        payload,
        timeoutMs,
        undefined,
        onAdmitted,
        requestOperation,
        receiver
      );
    },
    disconnectPeer(routingId: unknown): void {
      disconnectSocketPeer(
        nativeInstance as T & { disconnectRid(value: unknown): void },
        toNativeRoutingId(routingId)
      );
    },
    async bindActor(
      _sessionRid: unknown,
      _actor: unknown,
      _timeoutMs: number,
      _signal?: AbortSignal
    ): Promise<void> {
      throw new Error(
        'Session Actor dispatch requires enableActorDispatch() and a Framework MeshNode service route.'
      );
    },
    async unbindActor(
      _sessionRid: unknown,
      _actorId: string,
      _timeoutMs: number,
      _signal?: AbortSignal
    ): Promise<void> {
      throw new Error(
        'Session Actor dispatch requires enableActorDispatch() and a Framework MeshNode service route.'
      );
    },
    sendBoundActor(
      _sessionRid: unknown,
      _actorId: string,
      _parts: readonly unknown[],
      _flags: number
    ): boolean {
      return false;
    }
  };
  if (eventLoopPoller !== undefined) eventLoopPollers.set(adapter, eventLoopPoller);
  return adapter as unknown as T & ZLinkBackendObject;
}

export function nodeEventLoopPollerOf(socket: object): ZLinkNodeEventLoopPoller {
  const poller = eventLoopPollers.get(socket);
  if (poller === undefined) {
    throw new TypeError('Node backend socket does not own an event-loop poller.');
  }
  return poller;
}

function requireSocketOptions<TOptions>(socket: { readonly options?: TOptions }): TOptions {
  if (socket.options === undefined) {
    throw new TypeError('Binding socket does not expose options.');
  }
  return socket.options;
}

export function isEndpointCloseIgnorableError(error: unknown): boolean {
  return (
    isContextTerminatedError(error) ||
    (error instanceof Error &&
      'code' in error &&
      ((error as { code: unknown }).code === zlink.ConnectResult.InternalError ||
        (error as { code: unknown }).code === zlink.ConnectResult.NotFound))
  );
}
