// SPDX-License-Identifier: Elastic-2.0

import { logs, SeverityNumber } from '@opentelemetry/api-logs';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import { awaitWithAbort } from '../abort';
import {
  SubmitResult,
  type ZLinkBackendMessageLike as MessageLike
} from '../backend/runtime-values';
import { ZLinkConfigurationException } from '../configuration';
import { TELEMETRY_INSTRUMENTATION_NAME } from '../diagnostics/message-flow-record';
import { isMessageSizeExceededSubmitFailure } from '../messaging/submission-result';
import {
  FRAMEWORK_ERROR_REPLY_METADATA,
  encodeChannelErrorReplyParts,
  type ZLinkChannelEnvelopeHeader
} from './channel-envelope';
import { appendParts, type ZLinkMultipartReplyOperation } from './channel-multipart';
import type { ZLinkDispatchErrorReporter } from './dispatch-error-reporter';

const RETRY_INTERVAL_MS = 5;
/** How far apart the clocks of the two hosts may be. */
const DEADLINE_CLOCK_MARGIN_MS = 2_000;
/** A connection that takes no reply for this long is ended. */
const STALLED_CONNECTION_MS = 60_000;
const RFC3339 = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)$/i;

export interface ClientServerReplyRouter {
  reply(routingId: unknown, replyToken: unknown): ZLinkMultipartReplyOperation;
  /** Moves the parts to storage that repeated submits share instead of copying. */
  retainReply?(parts: readonly MessageLike[]): readonly MessageLike[];
  setWritableHandler?(handler: (() => void) | undefined): void;
  /** Returns false when the RID already has another connection or none. */
  disconnectRoute?(routingId: unknown, routeGeneration: bigint | undefined): boolean;
}

/** Where a reply goes, and what is needed to answer the same request with an error. */
export interface ClientServerReplyRequest {
  readonly router: ClientServerReplyRouter;
  readonly routingId: unknown;
  readonly replyToken: unknown;
  readonly routeGeneration: bigint | undefined;
  readonly header: ZLinkChannelEnvelopeHeader;
  readonly receivedAt: Date;
  /** Monotonic time of the same moment as `receivedAt`. */
  readonly receivedAtMs: number;
}

/** Counts the bytes of waiting replies as job memory. */
export interface ClientServerReplyMemory {
  addReplyMemory(payloadBytes: number): void;
  releaseReplyMemory(payloadBytes: number): void;
}

/** A reply whose end the queue decides after `submit` returned. */
export class ZLinkWaitingReply {
  /** The caller sets it; it runs when Core takes the reply that the caller submitted. */
  onSent: (() => void) | undefined;
  /** The queue recorded the end of this reply itself. */
  recorded = false;
  replaced = false;
  /** What job memory holds for this reply; undefined while it does not wait. */
  countedBytes: number | undefined;
  next: ZLinkWaitingReply | undefined;
  readonly expiresAtMs: number;
  // A waiting reply must not keep the request payload that its dispatch holds.
  readonly router: ClientServerReplyRouter;
  readonly routingId: unknown;
  readonly replyToken: unknown;
  readonly header: ZLinkChannelEnvelopeHeader;

  constructor(
    request: ClientServerReplyRequest,
    public parts: readonly MessageLike[]
  ) {
    this.router = request.router;
    this.routingId = request.routingId;
    this.replyToken = request.replyToken;
    this.header = request.header;
    this.expiresAtMs = expiresAtMs(request);
  }
}

/** Runs `record` once Core has the reply: now, or when the waiting reply is sent. */
export function whenReplySent(
  written: ZLinkWaitingReply | void | undefined,
  record: () => void
): void {
  if (written instanceof ZLinkWaitingReply) written.onSent = record;
  else record();
}

class WaitingConnection {
  head: ZLinkWaitingReply | undefined;
  tail: ZLinkWaitingReply | undefined;
  count = 0;
  nextExpiryMs = Infinity;
  /** When the first reply began to wait or, after that, the last one left. */
  stalledSinceMs = performance.now();

  readonly router: ClientServerReplyRouter;
  readonly routingId: unknown;
  readonly routeGeneration: bigint | undefined;

  constructor(request: ClientServerReplyRequest) {
    this.router = request.router;
    this.routingId = request.routingId;
    this.routeGeneration = request.routeGeneration;
  }
}

/**
 * Replies of one ClientServer Server that Core had no room for, in order for
 * each Client connection. The event loop never waits for room: a reply is
 * submitted again when the ROUTER becomes writable or every 5 ms, and nothing
 * is scheduled while no reply waits. The receive loop does not take part, so
 * replies leave while receiving is stopped.
 */
export class ClientServerReplyQueue {
  private readonly connections = new Map<string, WaitingConnection>();
  private router: ClientServerReplyRouter | undefined;
  private timer: ReturnType<typeof setTimeout> | undefined;
  private progressed = false;
  private writableWatched = false;
  private closed = false;
  private emptyWaiters: Array<() => void> = [];

  constructor(
    private readonly channelName: string,
    private readonly dispatchErrors: ZLinkDispatchErrorReporter,
    private readonly memory?: ClientServerReplyMemory
  ) {}

  /**
   * Returns undefined when Core took the reply. Throws only when the submit
   * failed before Core gave a result.
   */
  submit(
    request: ClientServerReplyRequest,
    parts: readonly MessageLike[]
  ): ZLinkWaitingReply | undefined {
    if (this.closed) {
      const reply = new ZLinkWaitingReply(request, parts);
      this.drop(reply, ZLinkRuntimeDispatchErrorReason.Shutdown);
      return reply;
    }
    const key = this.connections.size === 0 ? undefined : connectionKey(request);
    let connection = key === undefined ? undefined : this.connections.get(key);
    let reply: ZLinkWaitingReply | undefined;
    if (connection === undefined) {
      try {
        submitReply(request, parts);
        return undefined;
      } catch (error) {
        if (submitFailureResult(error) === undefined) throw error;
        reply = new ZLinkWaitingReply(request, parts);
        if (this.settleRefused(reply, error)) return reply;
      }
      connection = new WaitingConnection(request);
    }
    reply ??= new ZLinkWaitingReply(request, parts);
    if (!reply.replaced) {
      if (performance.now() >= reply.expiresAtMs) this.replaceExpired(reply);
      else reply.parts = reply.router.retainReply?.(parts) ?? parts;
    }
    if (connection.head === undefined)
      this.connections.set(key ?? connectionKey(request), connection);
    this.append(connection, reply);
    return reply;
  }

  /** Rejects when `signal` ends the wait before the last reply has left. */
  whenEmpty(signal?: AbortSignal): Promise<void> {
    if (this.connections.size === 0) return Promise.resolve();
    return awaitWithAbort(new Promise<void>((resolve) => this.emptyWaiters.push(resolve)), signal);
  }

  /** Drops every waiting reply and every reply that comes later. */
  close(): void {
    this.closed = true;
    for (const connection of this.connections.values())
      this.dropAll(connection, ZLinkRuntimeDispatchErrorReason.Shutdown);
    this.connections.clear();
    this.schedule();
  }

  private append(connection: WaitingConnection, reply: ZLinkWaitingReply): void {
    if (connection.tail === undefined) connection.head = reply;
    else connection.tail.next = reply;
    connection.tail = reply;
    connection.count += 1;
    this.countBytes(reply, partsBytes(reply.parts));
    if (!reply.replaced && reply.expiresAtMs < connection.nextExpiryMs)
      connection.nextExpiryMs = reply.expiresAtMs;
    if (this.router !== undefined) return;
    this.router = reply.router;
    this.progressed = true;
    this.syncWritableWatch(true);
    this.schedule();
  }

  private readonly onWritable = (): void => {
    // Another connection can hold the signal up, so a round without progress waits for the timer.
    if (this.progressed) this.retry();
  };

  private readonly retry = (): void => {
    const nowMs = performance.now();
    this.progressed = false;
    for (const [key, connection] of this.connections) {
      if (nowMs >= connection.nextExpiryMs) this.replaceExpiredReplies(connection, nowMs);
      // Replies that arrive during this round wait for the next one.
      for (let left = connection.count; left > 0; left -= 1) {
        const reply = connection.head!;
        if (!reply.replaced && performance.now() >= reply.expiresAtMs) this.replaceExpired(reply);
        if (!this.settle(reply)) break;
        connection.head = reply.next;
        connection.count -= 1;
        this.countBytes(reply, undefined);
        connection.stalledSinceMs = performance.now();
        this.progressed = true;
      }
      if (
        connection.head !== undefined &&
        nowMs - connection.stalledSinceMs >= STALLED_CONNECTION_MS
      )
        this.endStalled(connection);
      if (connection.head === undefined) this.connections.delete(key);
    }
    this.schedule();
  };

  private schedule(): void {
    clearTimeout(this.timer);
    this.timer = undefined;
    const watchWritable = this.connections.size > 0 && this.progressed;
    this.syncWritableWatch(watchWritable);
    if (this.connections.size > 0) {
      this.timer = setTimeout(this.retry, RETRY_INTERVAL_MS);
      return;
    }
    this.router = undefined;
    const waiters = this.emptyWaiters;
    this.emptyWaiters = [];
    for (const resolve of waiters) resolve();
  }

  private syncWritableWatch(watchWritable: boolean): void {
    if (watchWritable === this.writableWatched) return;
    this.writableWatched = watchWritable;
    this.router?.setWritableHandler?.(watchWritable ? this.onWritable : undefined);
  }

  /** Submits once. Returns false when the reply stays where it is. */
  private settle(reply: ZLinkWaitingReply): boolean {
    try {
      submitReply(reply, reply.parts);
    } catch (error) {
      return this.settleRefused(reply, error);
    }
    if (!reply.recorded) reply.onSent?.();
    return true;
  }

  private settleRefused(reply: ZLinkWaitingReply, error: unknown): boolean {
    switch (submitFailureResult(error)) {
      case SubmitResult.Backpressured:
        return false;
      case SubmitResult.Terminated:
        this.drop(reply, ZLinkRuntimeDispatchErrorReason.Shutdown, error);
        return true;
      case SubmitResult.NotConnected:
      case SubmitResult.NotFound:
        this.drop(reply, ZLinkRuntimeDispatchErrorReason.StaleTarget, error);
        return true;
    }
    if (reply.replaced) return false;
    this.replaceRejected(reply, error);
    return this.settle(reply);
  }

  /** Core ends the reply tokens of a connection only together with the connection. */
  private endStalled(connection: WaitingConnection): void {
    const { router, routingId, routeGeneration } = connection;
    let ended: boolean;
    try {
      ended = router.disconnectRoute?.(routingId, routeGeneration) ?? false;
    } catch {
      // The connection may still be there. Its replies stay, and the next round tries again.
      return;
    }
    if (ended) this.logStalled(connection);
    this.dropAll(connection, ZLinkRuntimeDispatchErrorReason.StaleTarget);
  }

  private logStalled(connection: WaitingConnection): void {
    try {
      logs.getLogger(TELEMETRY_INSTRUMENTATION_NAME).emit({
        eventName: 'zlink.runtime.client_server.reply_wait_stalled',
        timestamp: new Date(),
        severityNumber: SeverityNumber.ERROR,
        severityText: 'ERROR',
        body: `ClientServer server '${this.channelName}' ended a client connection that took no reply for ${STALLED_CONNECTION_MS / 1000} seconds.`,
        attributes: {
          server_channel: this.channelName,
          client_rid: String(connection.routingId),
          waiting_replies: connection.count
        }
      });
    } catch {
      // A log provider that throws must not keep the replies from being settled.
    }
  }

  private dropAll(connection: WaitingConnection, reason: ZLinkRuntimeDispatchErrorReason): void {
    for (let reply = connection.head; reply !== undefined; reply = reply.next) {
      this.drop(reply, reason);
      this.countBytes(reply, undefined);
    }
    connection.head = undefined;
  }

  private replaceExpiredReplies(connection: WaitingConnection, nowMs: number): void {
    connection.nextExpiryMs = Infinity;
    for (let reply = connection.head; reply !== undefined; reply = reply.next) {
      if (reply.replaced) continue;
      if (nowMs >= reply.expiresAtMs) this.replaceExpired(reply);
      else if (reply.expiresAtMs < connection.nextExpiryMs)
        connection.nextExpiryMs = reply.expiresAtMs;
    }
  }

  private replaceExpired(reply: ZLinkWaitingReply): void {
    const error = new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.DeadlineExceeded,
      `Channel '${this.channelName}' reply had no room to leave before the request deadline.`
    );
    this.replace(reply, error);
    this.record(
      reply,
      ZLinkRuntimeDispatchErrorReason.Backpressure,
      ZLinkRuntimeDispatchErrorAction.ReplyError,
      error
    );
  }

  private replaceRejected(reply: ZLinkWaitingReply, cause: unknown): void {
    const { result, nativeErrno } = cause as { result?: number; nativeErrno?: number };
    const tooLarge =
      result !== undefined && isMessageSizeExceededSubmitFailure(result, nativeErrno);
    this.replace(
      reply,
      new ZLinkFrameworkException(
        tooLarge ? ZLinkFrameworkErrorKind.Rejected : ZLinkFrameworkErrorKind.InternalFailure,
        tooLarge
          ? `Channel '${this.channelName}' reply exceeded the client maximum message size.`
          : `Channel '${this.channelName}' reply was not accepted.`,
        cause
      )
    );
    this.record(
      reply,
      ZLinkRuntimeDispatchErrorReason.ReplyPathMissing,
      ZLinkRuntimeDispatchErrorAction.ReplyError,
      cause
    );
  }

  /** A reply without an answer would leave its token in Core until the connection ends. */
  private replace(reply: ZLinkWaitingReply, error: ZLinkFrameworkException): void {
    const replaced = reply.parts;
    reply.parts = encodeChannelErrorReplyParts(
      reply.header,
      error,
      FRAMEWORK_ERROR_REPLY_METADATA,
      'record'
    );
    reply.replaced = true;
    closeParts(replaced);
    if (reply.countedBytes !== undefined) this.countBytes(reply, partsBytes(reply.parts));
  }

  private countBytes(reply: ZLinkWaitingReply, bytes: number | undefined): void {
    const counted = reply.countedBytes;
    reply.countedBytes = bytes;
    if (bytes !== undefined) this.memory?.addReplyMemory(bytes);
    if (counted !== undefined) this.memory?.releaseReplyMemory(counted);
  }

  private drop(
    reply: ZLinkWaitingReply,
    reason: ZLinkRuntimeDispatchErrorReason,
    error?: unknown
  ): void {
    closeParts(reply.parts);
    this.record(reply, reason, ZLinkRuntimeDispatchErrorAction.Drop, error);
  }

  private record(
    reply: ZLinkWaitingReply,
    reason: ZLinkRuntimeDispatchErrorReason,
    action: ZLinkRuntimeDispatchErrorAction,
    error?: unknown
  ): void {
    reply.recorded = true;
    this.dispatchErrors.report({
      surface: ZLinkDispatchErrorSurface.Channel,
      messageKind: ZLinkDispatchMessageKind.Request,
      reason,
      action,
      channelName: this.channelName,
      channelRouteKind: 'client_server',
      packetName: reply.header.messageName,
      correlationId: reply.header.correlationId ?? undefined,
      flowId: reply.header.flowId,
      flowOrigin: reply.header.flowOrigin,
      error
    });
  }
}

function submitReply(
  target: Pick<ClientServerReplyRequest, 'router' | 'routingId' | 'replyToken'>,
  parts: readonly MessageLike[]
): void {
  const operation = target.router.reply(target.routingId, target.replyToken);
  const complete =
    parts.length === 1 ? operation.message(parts[0]!) : appendParts(operation, parts);
  if (complete.submit() === false) {
    throw new ZLinkConfigurationException('Channel reply was not accepted by Core.');
  }
}

/** The same RID with another route generation is another connection. */
function connectionKey(request: ClientServerReplyRequest): string {
  return `${String(request.routeGeneration)}:${String(request.routingId)}`;
}

/** A deadline that had passed when the request arrived says only that the clocks differ. */
function expiresAtMs(request: ClientServerReplyRequest): number {
  const { deadline } = request.header;
  if (deadline === null || !RFC3339.test(deadline)) return Infinity;
  const remainingMs = Date.parse(deadline) - request.receivedAt.getTime();
  return remainingMs > 0 ? request.receivedAtMs + remainingMs + DEADLINE_CLOCK_MARGIN_MS : Infinity;
}

function submitFailureResult(error: unknown): number | undefined {
  const result = (error as { readonly result?: unknown } | null | undefined)?.result;
  return typeof result === 'number' ? result : undefined;
}

function partsBytes(parts: readonly MessageLike[]): number {
  let bytes = 0;
  for (const part of parts) {
    if (typeof part === 'string') bytes += Buffer.byteLength(part);
    else bytes += 'byteLength' in part ? part.byteLength : part.size();
  }
  return bytes;
}

function closeParts(parts: readonly MessageLike[]): void {
  for (const part of parts) {
    if (typeof part === 'object' && 'close' in part) part.close();
  }
}
