import { RequestRuntime } from '../../foundation/request-runtime';
import type { NodeRequestProgress, OperationHandle } from '../../foundation/operation-registry';
import { remainingRequestTimeout } from '../../messaging/request-deadline';
import {
  Message,
  Received,
  RecvFlags,
  RoutingId as BindingRoutingId,
  createContext,
  createDealerSocket,
  createRouterSocket,
  ReceiveFlowState,
  type Context,
  type DealerSocket,
  type MonitorEvent,
  type MonitorSocket,
  type ReplyOperation,
  type ReplyToken,
  type ReplySubmitOperation,
  type RequestOperation,
  type RequestSubmitOperation,
  type RouterSocket,
  type Socket
} from '@zlink-systems/zlink';
import {
  toNativeMessageLike,
  translateBindingResultError,
  submitBindingAsyncSend,
  submitBindingSend,
  withdrawWithOperation
} from './node-backend-adapter-support';
import { decodeRoutingIdBytes, routingIdKey } from '../../routing-id';
import { disconnectSocketPeer, isEndpointCloseIgnorableError } from './node-socket-backend-adapter';
import { SubmitResult } from '../runtime-values';
import { ZLinkNodeEventLoopPoller } from './node-event-loop-poller';
import { ZLinkBufferMessage } from '../runtime-message';
import type {
  ZLinkRawBindingPort,
  ZLinkRawRequestOperation,
  ZLinkRawDealerPort,
  ZLinkRawHostPort,
  ZLinkRawMonitorPort,
  ZLinkRawMonitorRecord,
  ZLinkRawReceivedRecord,
  ZLinkRawRecordPart,
  ZLinkRawRouterPort,
  ZLinkRawRouterRoute,
  ZLinkRawSocketPort
} from '../raw-binding-port';

interface ZLinkNodeRawRouterSocketOptions {
  readonly sendHighWaterMark?: number;
  readonly receiveHighWaterMark?: number;
  readonly receiveTimeoutMs?: number;
}

export type {
  ZLinkRawBindingPort,
  ZLinkRawDealerPort,
  ZLinkRawHostPort,
  ZLinkRawMonitorPort,
  ZLinkRawMonitorRecord,
  ZLinkRawReceivedRecord,
  ZLinkRawRecordPart,
  ZLinkRawRouterPort,
  ZLinkRawRouterRoute,
  ZLinkRawSocketPort
} from '../raw-binding-port';

export class ZLinkNodeRawBindingPort implements ZLinkRawBindingPort {
  constructor(
    private readonly sharedContext?: Context,
    private readonly routerSocketOptions?: ZLinkNodeRawRouterSocketOptions
  ) {}

  createHost(): ZLinkRawHostPort {
    return new NodeRawHostPort(
      this.sharedContext ?? createContext(),
      this.sharedContext === undefined,
      this.routerSocketOptions
    );
  }
}

class NodeRawHostPort implements ZLinkRawHostPort {
  private readonly resources: Array<{ close(): void }> = [];
  private state: 'open' | 'stopping' | 'closed' = 'open';

  constructor(
    private readonly context: Context,
    private readonly ownsContext: boolean,
    private readonly routerSocketOptions?: ZLinkNodeRawRouterSocketOptions
  ) {}

  createRouter(): ZLinkRawRouterPort {
    this.requireOpen();
    return this.own(
      new NodeRawRouterPort(createRouterSocket(this.context), this.routerSocketOptions)
    );
  }

  createDealer(): ZLinkRawDealerPort {
    this.requireOpen();
    return this.own(new NodeRawDealerPort(createDealerSocket(this.context)));
  }

  shutdown(): void {
    if (this.state !== 'open') return;
    this.state = 'stopping';
    if (this.ownsContext) this.context.shutdown();
  }

  close(): void {
    if (this.state === 'closed') return;
    this.state = 'stopping';
    const failures: unknown[] = [];
    for (const resource of [...this.resources].reverse()) {
      try {
        resource.close();
        this.resources.splice(this.resources.indexOf(resource), 1);
      } catch (error) {
        failures.push(error);
      }
    }
    if (this.ownsContext && failures.length === 0) {
      try {
        this.context.close();
      } catch (error) {
        failures.push(error);
      }
    }
    if (failures.length > 0) {
      throw new AggregateError(failures, 'Raw binding host cleanup failed.');
    }
    this.state = 'closed';
  }

  private own<T extends { close(): void }>(resource: T): T {
    this.resources.push(resource);
    return resource;
  }

  private requireOpen(): void {
    if (this.state !== 'open') {
      throw new Error('Raw binding host no longer accepts new resources.');
    }
  }
}

abstract class NodeRawSocketPort<TSocket extends Socket> implements ZLinkRawSocketPort {
  protected readonly requests = new RequestRuntime();
  protected readonly received = new Received();
  private readonly endpoints = new Set<string>();
  private readonly monitors = new Set<NodeRawMonitorPort>();
  private readonly eventLoopPoller: ZLinkNodeEventLoopPoller;
  private closed = false;

  protected constructor(
    protected readonly socket: TSocket,
    pollRoute = false
  ) {
    this.eventLoopPoller = new ZLinkNodeEventLoopPoller(socket, true, () => {}, pollRoute);
  }

  setReadableHandler(
    handler: (receiveReady: boolean, routeReady: boolean, connectReady: boolean) => void
  ): void {
    this.requireOpen();
    this.eventLoopPoller.setReadableHandler(handler);
  }

  bind(endpoint: string): void {
    this.requireOpen();
    this.socket.bind(endpoint);
    this.endpoints.add(`bind\0${endpoint}`);
  }

  unbind(endpoint: string): void {
    this.requireOpen();
    this.socket.unbind(endpoint);
    this.endpoints.delete(`bind\0${endpoint}`);
  }

  connect(endpoint: string): void {
    this.requireOpen();
    connectable(this.socket).connect(endpoint);
    this.endpoints.add(`connect\0${endpoint}`);
  }

  disconnect(endpoint: string): void {
    this.requireOpen();
    connectable(this.socket).disconnect(endpoint);
    this.endpoints.delete(`connect\0${endpoint}`);
  }

  monitor(): ZLinkRawMonitorPort {
    this.requireOpen();
    const nativeMonitor = this.socket.monitorOpen();
    const port = new NodeRawMonitorPort(nativeMonitor, () => this.monitors.delete(port));
    this.monitors.add(port);
    return port;
  }

  protected shouldSkipEndpointDisconnectOnClose(): boolean {
    return false;
  }

  close(): void {
    this.requests.close();
    if (this.closed) return;
    const failures: unknown[] = [];
    try {
      this.eventLoopPoller.dispose();
    } catch (error) {
      failures.push(error);
    }
    for (const monitor of [...this.monitors].reverse()) {
      try {
        monitor.close();
      } catch (error) {
        failures.push(error);
      }
    }
    if (!this.shouldSkipEndpointDisconnectOnClose()) {
      for (const value of [...this.endpoints].reverse()) {
        const separator = value.indexOf('\0');
        const kind = value.slice(0, separator);
        const endpoint = value.slice(separator + 1);
        try {
          if (kind === 'bind') this.socket.unbind(endpoint);
          else connectable(this.socket).disconnect(endpoint);
        } catch (error) {
          if (isEndpointCloseIgnorableError(error)) continue;
          failures.push(error);
        }
      }
    }
    if (failures.length > 0) {
      throw new AggregateError(failures, 'Raw socket cleanup failed.');
    }
    this.endpoints.clear();
    try {
      this.received.close();
      this.socket.close();
    } catch (error) {
      throw new AggregateError([error], 'Raw socket cleanup failed.');
    }
    this.closed = true;
  }

  protected requireOpen(): void {
    if (this.closed) throw new Error('Raw socket is closed.');
  }
}

class NodeRawRouterPort extends NodeRawSocketPort<RouterSocket> implements ZLinkRawRouterPort {
  private nextIncomingRequestSequence = 1n;
  private readonly routingIds = new Map<string, BindingRoutingId>();
  private readonly nextRequestSequence = () => {
    const current = this.nextIncomingRequestSequence;
    this.nextIncomingRequestSequence =
      current === BigInt(Number.MAX_SAFE_INTEGER) ? 1n : current + 1n;
    return current;
  };
  private readonly replyParts = (
    targetRid: BindingRoutingId,
    replyToken: ReplyToken,
    parts: readonly (ZLinkRawRecordPart | string)[]
  ) => {
    // The receive record keeps the binding RoutingId it was delivered with,
    // so the reply addresses that route without rebuilding the identity.
    appendReplyParts(this.socket.reply(targetRid, replyToken), parts).submit();
  };

  private preparedRoutingId(routingId: string | Uint8Array): BindingRoutingId {
    if (typeof routingId === 'string') {
      let prepared = this.routingIds.get(routingId);
      if (prepared === undefined)
        this.routingIds.set(routingId, (prepared = bindingRoutingId(routingId)));
      return prepared;
    }
    if (routingId instanceof Uint8Array) return bindingRoutingId(routingId);
    const key = routingIdKey(routingId as unknown as string);
    let prepared = this.routingIds.get(key);
    if (prepared === undefined) this.routingIds.set(key, (prepared = bindingRoutingId(routingId)));
    return prepared;
  }

  override close(): void {
    try {
      super.close();
    } finally {
      this.routingIds.clear();
    }
  }

  setReceiveFlowState(state: 'running' | 'paused'): void {
    this.requireOpen();
    this.socket.setReceiveFlowState(
      state === 'paused' ? ReceiveFlowState.PAUSED : ReceiveFlowState.RUNNING
    );
  }

  disconnectRid(routingId: string): void {
    this.requireOpen();
    disconnectSocketPeer(this.socket, this.preparedRoutingId(routingId));
  }

  private lingerMs = 0;

  setLingerMs(lingerMs: number): void {
    const normalized = !Number.isFinite(lingerMs) || lingerMs < 1 ? 0 : Math.floor(lingerMs);
    if (this.lingerMs === normalized) return;
    this.lingerMs = normalized;
    this.socket.options.linger = normalized;
  }

  protected override shouldSkipEndpointDisconnectOnClose(): boolean {
    return this.lingerMs > 0;
  }

  constructor(socket: RouterSocket, options?: ZLinkNodeRawRouterSocketOptions) {
    super(socket, true);
    socket.options.linger = 0;
    socket.options.handover = true;
    socket.options.mandatory = true;
    socket.options.probe = true;
    if (options?.sendHighWaterMark !== undefined) {
      socket.options.sendHwm = BigInt(options.sendHighWaterMark);
    }
    if (options?.receiveHighWaterMark !== undefined) {
      socket.options.recvHwm = BigInt(options.receiveHighWaterMark);
    }
    if (options?.receiveTimeoutMs !== undefined) {
      socket.options.recvTimeout = options.receiveTimeoutMs;
    }
  }

  localEndpoint(): string {
    this.requireOpen();
    return this.socket.options.lastEndpoint;
  }

  setRoutingId(routingId: string): void {
    this.requireOpen();
    this.socket.setRoutingId(this.preparedRoutingId(routingId));
  }

  connectToRoutingId(routingId: string, endpoint: string): void {
    this.requireOpen();
    this.socket.options.setConnectRoutingId(this.preparedRoutingId(routingId));
    this.connect(endpoint);
  }

  send(targetRid: string, parts: readonly ZLinkRawRecordPart[]): Promise<void> {
    this.requireOpen();
    requireParts(parts);
    return submitBindingAsyncSend(this.socket.send(this.preparedRoutingId(targetRid)), parts);
  }

  submitSend(targetRid: string, parts: readonly ZLinkRawRecordPart[]) {
    this.requireOpen();
    requireParts(parts);
    return submitBindingSend(this.socket.send(this.preparedRoutingId(targetRid)), parts);
  }

  request<T>(
    targetRid: string,
    parts: readonly ZLinkRawRecordPart[],
    timeoutMs: number,
    onReply: (parts: readonly Buffer[]) => T,
    onFailed: (error: unknown) => T,
    recordReceived?: () => void,
    onAdmitted?: () => void,
    existing?: ZLinkRawRequestOperation
  ): Promise<T> {
    if (existing !== undefined) {
      this.requireOpen();
      const submission = submitRawRequest(
        appendRequestParts(this.socket.request(this.preparedRoutingId(targetRid)), parts).timeout(
          remainingRequestTimeout('Request', existing.deadlineMs) ?? timeoutMs
        )
      );
      const progress = existing.nodeRequestStartedMs === undefined ? undefined : existing;
      if (progress !== undefined) progress.bindingSubmittedMs = performance.now();
      return requestReply(
        submission,
        existing,
        onReply,
        onFailed,
        recordReceived,
        onAdmitted,
        progress
      );
    }
    return this.requests.observe<readonly Buffer[], T>(
      timeoutMs,
      (entry, receiver) => {
        this.requireOpen();
        const submission = submitRawRequest(
          appendRequestParts(this.socket.request(this.preparedRoutingId(targetRid)), parts).timeout(
            remainingRequestTimeout('Request', entry.deadlineMs) ?? timeoutMs
          )
        );
        void requestReply(
          submission,
          entry,
          (value) => {
            receiver.operationCompleted(entry.id, value, undefined);
          },
          (error) => {
            receiver.operationFailed(entry.id, error, undefined);
          },
          recordReceived,
          onAdmitted
        );
      },
      onReply,
      onFailed
    );
  }

  connectionAttemptsSnapshot() {
    this.requireOpen();
    return this.socket.connectionAttemptsSnapshot();
  }

  routesSnapshot(): readonly ZLinkRawRouterRoute[] {
    this.requireOpen();
    return this.socket.routesSnapshot().map((route) => ({
      routingId: decodeRoutingIdBytes(route.routingId.toBytes(), () => route.routingId.toString()),
      routeGeneration: route.routeGeneration
    }));
  }

  receive(dontWait = false): ZLinkRawReceivedRecord | undefined {
    this.requireOpen();
    return receiveRecord(
      this.socket,
      this.received,
      dontWait,
      this.nextRequestSequence,
      this.replyParts
    );
  }
}

class NodeRawDealerPort extends NodeRawSocketPort<DealerSocket> implements ZLinkRawDealerPort {
  constructor(socket: DealerSocket) {
    super(socket);
  }

  setRoutingId(routingId: string): void {
    this.requireOpen();
    this.socket.setRoutingId(bindingRoutingId(routingId));
  }

  send(parts: readonly ZLinkRawRecordPart[]): Promise<void> {
    this.requireOpen();
    requireParts(parts);
    return submitBindingAsyncSend(this.socket.send(), parts);
  }

  request(
    parts: readonly ZLinkRawRecordPart[],
    timeoutMs: number,
    onAdmitted?: () => void
  ): Promise<readonly Buffer[]> {
    return this.requests.observe<readonly Buffer[]>(
      timeoutMs,
      (entry, receiver) => {
        this.requireOpen();
        const submission = submitRawRequest(
          appendRequestParts(this.socket.request(), parts).timeout(
            remainingRequestTimeout('Request', entry.deadlineMs) ?? timeoutMs
          )
        );
        void requestReply(
          submission,
          entry,
          (value) => {
            receiver.operationCompleted(entry.id, value, undefined);
          },
          (error) => {
            receiver.operationFailed(entry.id, error, undefined);
          },
          undefined,
          onAdmitted
        );
      },
      (value) => value,
      rethrowCompletion
    );
  }

  receive(dontWait = false): ZLinkRawReceivedRecord | undefined {
    this.requireOpen();
    return receiveRecord(this.socket, this.received, dontWait);
  }
}

class NodeRawMonitorPort implements ZLinkRawMonitorPort {
  private closed = false;

  constructor(
    private readonly monitor: MonitorSocket,
    private readonly release: () => void
  ) {}

  statusReady(): boolean {
    if (this.closed) throw new Error('Raw monitor is closed.');
    return this.monitor.status().isReady();
  }

  drain(handler: (event: ZLinkRawMonitorRecord) => void): number {
    if (this.closed) throw new Error('Raw monitor is closed.');
    let count = 0;
    for (;;) {
      const event = this.monitor.recv(RecvFlags.DontWait);
      if (event === null) return count;
      handler(copyMonitorEvent(event));
      count += 1;
    }
  }

  close(): void {
    if (this.closed) return;
    this.monitor.close();
    this.closed = true;
    this.release();
  }
}

function appendRequestParts(
  operation: RequestOperation,
  parts: readonly ZLinkRawRecordPart[]
): RequestSubmitOperation {
  requireParts(parts);
  let next = operation.message(toNativeMessageLike(parts[0]) as never);
  for (let index = 1; index < parts.length; index += 1) {
    next = next.message(toNativeMessageLike(parts[index]) as never);
  }
  return next;
}

function appendReplyParts(
  operation: ReplyOperation,
  parts: readonly (ZLinkRawRecordPart | string)[]
): ReplySubmitOperation {
  requireParts(parts);
  let next = operation.message(toNativeMessageLike(parts[0]) as never);
  for (let index = 1; index < parts.length; index += 1) {
    next = next.message(toNativeMessageLike(parts[index]) as never);
  }
  return next;
}

function requireParts<T>(parts: readonly T[]): [T, ...T[]] {
  if (parts.length === 0)
    throw new TypeError('Raw multipart operation requires at least one part.');
  return parts as [T, ...T[]];
}

type RawReceivedReply = (
  targetRid: BindingRoutingId,
  replyToken: ReplyToken,
  parts: readonly (ZLinkRawRecordPart | string)[]
) => void;

const EMPTY_SOURCE_ROUTE = Buffer.alloc(0);

/**
 * One received binding record. The payload Buffers are the binding's own
 * `data()` storage, retained under the runtime payload policy. The socket owns
 * the reusable binding envelope; snapshots survive its next receive or close.
 */
class NodeRawReceivedRecord implements ZLinkRawReceivedRecord {
  readonly sourceRid: string;
  readonly sourceRoute: Uint8Array;
  readonly routeGeneration: bigint;
  readonly requestSeq?: bigint;
  readonly reply?: (parts: readonly (ZLinkRawRecordPart | string)[]) => void;
  readonly parts: readonly Buffer[];

  constructor(
    received: Received,
    nextRequestSequence: (() => bigint) | undefined,
    reply: RawReceivedReply | undefined
  ) {
    const routingId = received.routingId;
    const sourceRoute = routingId?.toBytes() ?? EMPTY_SOURCE_ROUTE;
    this.sourceRoute = sourceRoute;
    this.sourceRid =
      routingId === null ? '' : decodeRoutingIdBytes(sourceRoute, () => routingId.toString());
    this.routeGeneration = received.routeGeneration;
    const replyToken = received.replyToken;
    if (replyToken !== null) {
      this.requestSeq = nextRequestSequence?.();
      if (reply === undefined) {
        const operation = received.reply();
        this.reply = (parts) => appendReplyParts(operation, parts).submit();
      } else {
        const target = routingId ?? bindingRoutingId(EMPTY_SOURCE_ROUTE);
        this.reply = (parts) => reply(target, replyToken, parts);
      }
    }
    const parts = received.parts;
    const retained = new Array<Buffer>(parts.length);
    for (let index = 0; index < parts.length; index++)
      retained[index] = ZLinkBufferMessage.retainPayload(parts[index]!);
    this.parts = retained;
  }

  close(): void {
    // Reading each binding payload above retained JS-owned storage and released
    // its native frame. The socket clears its reusable envelope; these record
    // snapshots need no native cleanup.
  }
}

function receiveRecord(
  socket: Pick<RouterSocket | DealerSocket, 'recv'>,
  received: Received,
  dontWait: boolean,
  nextRequestSequence?: () => bigint,
  reply?: RawReceivedReply
): ZLinkRawReceivedRecord | undefined {
  if (!socket.recv(received, dontWait ? RecvFlags.DontWait : RecvFlags.None)) {
    return undefined;
  }
  try {
    return new NodeRawReceivedRecord(received, nextRequestSequence, reply);
  } catch (error) {
    received.close();
    throw error;
  }
}

/**
 * Continues once on the binding reply. Admission that completed at submit is
 * confirmed in this turn; a backpressured submission waits for room until its
 * operation ends. A submission that fails before admission fails both stages,
 * so only the reply reports it.
 */
function requestReply<T>(
  submission: ReturnType<RequestSubmitOperation['submit']>,
  operation: Pick<OperationHandle<unknown>, 'withdraw'>,
  onReply: (parts: readonly Buffer[]) => T,
  onFailed: (error: unknown) => T,
  recordReceived: (() => void) | undefined,
  onAdmitted: (() => void) | undefined,
  progress?: NodeRequestProgress
): Promise<T> {
  const result = observeRequestReply(submission.reply, onReply, onFailed, recordReceived);
  if (submission.result === SubmitResult.Backpressured) {
    withdrawWithOperation(submission, operation);
    void submission.admitted.then(
      () => notifyRequestAdmitted(onAdmitted, onFailed, progress),
      () => {}
    );
  } else {
    notifyRequestAdmitted(onAdmitted, onFailed, progress);
  }
  return result;
}

function notifyRequestAdmitted(
  onAdmitted: (() => void) | undefined,
  onFailed: (error: unknown) => unknown,
  progress: NodeRequestProgress | undefined
): void {
  if (progress !== undefined) progress.bindingAdmittedMs = performance.now();
  try {
    onAdmitted?.();
  } catch (error) {
    onFailed(translateBindingResultError(error, 'completion'));
  }
}

/** Consumes the binding reply and notifies its terminal in this continuation. */
function observeRequestReply<T>(
  reply: Promise<readonly Message[]>,
  onReply: (parts: readonly Buffer[]) => T,
  onFailed: (error: unknown) => T,
  recordReceived?: () => void
): Promise<T> {
  return reply.then(
    (replies) => {
      try {
        return onReply(retainAndClose(replies, recordReceived));
      } catch (error) {
        return onFailed(translateBindingResultError(error, 'completion'));
      }
    },
    (error) => onFailed(translateBindingResultError(error, 'completion'))
  );
}

function rethrowCompletion(error: unknown): never {
  throw error;
}

function retainAndClose(
  messages: readonly Message[],
  recordReceived?: () => void
): readonly Buffer[] {
  try {
    recordReceived?.();
    const retained = new Array<Buffer>(messages.length);
    for (let index = 0; index < messages.length; index++)
      retained[index] = ZLinkBufferMessage.retainPayload(messages[index]!);
    return retained;
  } finally {
    for (let index = 0; index < messages.length; index++) messages[index]!.close();
  }
}

function bindingRoutingId(routingId: string | Uint8Array): BindingRoutingId {
  if (typeof routingId === 'string' || routingId instanceof Uint8Array) {
    return BindingRoutingId.from(routingId);
  }
  const value: unknown = routingId;
  if (value instanceof BindingRoutingId) return value;
  const candidate = value as { toBytes?: () => Uint8Array; toHex?: () => string } | null;
  if (typeof candidate?.toBytes === 'function') {
    return BindingRoutingId.from(candidate.toBytes());
  }
  if (typeof candidate?.toHex === 'function') {
    return BindingRoutingId.fromHex(candidate.toHex());
  }
  return BindingRoutingId.from(routingId);
}

function connectable(socket: Socket): {
  connect(endpoint: string): void;
  disconnect(endpoint: string): void;
} {
  if (!('connect' in socket) || !('disconnect' in socket)) {
    throw new TypeError('Raw socket is not connectable.');
  }
  return socket as Socket & {
    connect(endpoint: string): void;
    disconnect(endpoint: string): void;
  };
}

function copyMonitorEvent(event: MonitorEvent): ZLinkRawMonitorRecord {
  return {
    event: event.event,
    value: event.value,
    ...(event.routingId === null ? {} : { routingId: event.routingId.toString() }),
    localAddress: event.localAddr,
    remoteAddress: event.remoteAddr,
    connectionId: event.connectionId,
    transportLane: event.transportLane,
    flags: event.flags
  };
}

function submitRawRequest(
  operation: RequestSubmitOperation
): ReturnType<RequestSubmitOperation['submit']> {
  try {
    return operation.submit();
  } catch (error) {
    throw translateBindingResultError(error, 'submit');
  }
}
