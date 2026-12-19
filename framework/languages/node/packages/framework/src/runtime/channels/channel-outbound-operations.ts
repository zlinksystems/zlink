import type { Type } from '../../contracts/Common/CoreTypes';
import { RequestRuntime } from '../foundation/request-runtime';
import type { PendingOperation } from '../foundation/operation-registry';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind,
  requestResultToPublicErrorKind
} from '../framework-errors-internal';
import { remainingRequestTimeout } from '../messaging/request-deadline';
import {
  RequestResult,
  SubmitResult,
  isZLinkBackendResultError
} from '../backend/runtime-values';
import type { Message } from '../../contracts/Common/Message';
import {
  ZLinkSubmitStatus,
  classifySubmitResult,
  submitToRequestResult,
  submittedResult,
  type ZLinkSubmitResult
} from '../messaging/submission-result';
import {
  identityRequestReply,
  rejectZLinkRequestReply,
  type ZLinkRequestResult
} from '../messaging/request-result';
import {
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome,
  type ZLinkRuntimeMessageFlowResult,
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import { throwIfAborted } from '../abort';
import {
  closeMessages,
  decodeChannelReply,
  encodeChannelEnvelopeParts,
  encodeChannelEnvelopePartsAtDeadline,
  encodeChannelRecordMessageAtDeadline,
  newChannelCorrelationId,
  type ZLinkChannelEnvelopeCodecRegistry,
  ZLinkChannelMessageKind
} from './channel-envelope';
import {
  bindingRequestReply,
  translateBindingResultError
} from '../backend/node/node-backend-adapter-support';
import { requirePublicFanoutTopic } from './fanout-service-wire';
import { ZLinkChannelDispatchServices } from './channel-dispatch-services';
import { codecsForFrameworkPacket } from './channel-framework-packets';
import { ZLinkChannelSocketRegistry } from './channel-socket-registry';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import { ZLinkRouteDisconnectedError } from './route-disconnected-error';
import { currentFlowContext, runWithFlow, runWithOutboundFlow } from '../diagnostics/flow-context';

const EMPTY_OUTBOUND_METADATA: ReadonlyMap<string, string> = new Map();
const ignoreLateReplyError = (): void => {};

export class ZLinkChannelOutboundOperations {
  private readonly pendingRequests = new Map<string, number>();
  constructor(
    private readonly sockets: ZLinkChannelSocketRegistry,
    private readonly codecs: ZLinkChannelEnvelopeCodecRegistry,
    private readonly dispatchServices: ZLinkChannelDispatchServices,
    private readonly requests = new RequestRuntime()
  ) {}

  pendingRequestCount(channelName: string): number {
    return this.pendingRequests.get(channelName) ?? 0;
  }

  send(
    channelName: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): ZLinkSubmitResult | Promise<ZLinkSubmitResult> {
    // Call-scoped flow (spec 27 §4): the envelope encoder and the trace
    // points below share one ambient flow that does not outlive this call.
    try {
      return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
        this.sendScoped(channelName, packetName, message, metadata)
      );
    } catch (error) {
      return Promise.reject(error);
    }
  }

  private sendScoped(
    channelName: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): ZLinkSubmitResult | Promise<ZLinkSubmitResult> {
    const dealer = this.sockets.clientDealerForOutbound(channelName);
    const flowEnabled = this.dispatchServices.flowCreationEnabled();
    const allocator = dealerRecordAllocator(dealer);
    const payload =
      allocator !== undefined
        ? (encodeChannelRecordMessageAtDeadline(
            ZLinkChannelMessageKind.Command,
            channelName,
            packetName,
            message,
            undefined,
            undefined,
            this.codecs,
            undefined,
            flowEnabled,
            metadata,
            allocator
          ) as Message)
        : (encodeChannelEnvelopeParts(
            ZLinkChannelMessageKind.Command,
            channelName,
            packetName,
            message,
            undefined,
            undefined,
            this.codecs,
            undefined,
            flowEnabled,
            metadata,
            false
          ) as readonly Message[]);
    if (dealer.submitSend !== undefined) {
      let submission: import('../backend/raw-binding-port').ZLinkRawSendSubmission;
      try {
        submission = dealer.submitSend(payload);
      } catch (error) {
        if (!(isZLinkBackendResultError(error) && error.phase === 'completion')) {
          closeOutboundPayload(payload);
        }
        if (isZLinkBackendResultError(error) && error.operation === 'submit') {
          return classifySubmitResult(
            error.result,
            'One-way send',
            error.phase,
            error,
            error.nativeErrno
          );
        }
        throw error;
      }
      if (submission.result !== SubmitResult.Backpressured) {
        this.traceSend(channelName, packetName, undefined);
        return submittedResult;
      }
      const flow = flowEnabled ? currentFlowContext() : undefined;
      return submission.admitted.then(
        () => {
          if (flow !== undefined) runWithFlow(flow, () => this.traceSend(channelName, packetName, undefined));
          else this.traceSend(channelName, packetName, undefined);
          return submittedResult;
        },
        (error: unknown) => {
          if (isZLinkBackendResultError(error) && error.operation === 'submit') {
            return classifySubmitResult(
              error.result,
              'One-way send',
              error.phase,
              error,
              error.nativeErrno
            );
          }
          throw error;
        }
      );
    }
    return this.sendAsyncFallback(channelName, packetName, dealer, payload);
  }

  private async sendAsyncFallback(
    channelName: string,
    packetName: string | undefined,
    dealer: ReturnType<ZLinkChannelSocketRegistry['clientDealerForOutbound']>,
    payload: Message | readonly Message[]
  ): Promise<ZLinkSubmitResult> {
    try {
      await dealer.send(payload);
    } catch (error) {
      if (!(isZLinkBackendResultError(error) && error.phase === 'completion')) {
        closeOutboundPayload(payload);
      }
      if (isZLinkBackendResultError(error) && error.operation === 'submit') {
        return classifySubmitResult(
          error.result,
          'One-way send',
          error.phase,
          error,
          error.nativeErrno
        );
      }
      throw error;
    }
    this.traceSend(channelName, packetName, undefined);
    return submittedResult;
  }

  private traceSend(
    channelName: string,
    packetName: string | undefined,
    serverRid: string | undefined
  ): void {
    this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.Sent)?.trace({
      surface: ZLinkDispatchErrorSurface.Channel,
      messageKind: ZLinkDispatchMessageKind.Send,
      channelName,
      channelRouteKind: 'client_server',
      serverRid,
      packetName,
      correlationId: undefined
    });
  }

  /**
   * ClientServer request fast path (spec 01-submit-and-completion.ko.md §10.1:476-482):
   * an immediately accepted (`SubmitResult.Ok`) request registers nothing in
   * `RequestRuntime` / `OperationRegistry` and creates no timer or AbortController.
   * Only `SubmitResult.Backpressured` registers a single `RequestRuntime` entry
   * bounded by the original absolute deadline.
   */
  requestResult<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    existing?: PendingOperation<unknown>,
    replyType?: Type<TReply>
  ): ZLinkRequestResult<TReply> {
    return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
      this.requestResultScoped<TReply>(
        channelName,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        existing,
        replyType
      )
    );
  }

  private requestResultScoped<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    existing?: PendingOperation<unknown>,
    replyType?: Type<TReply>
  ): ZLinkRequestResult<TReply> {
    let correlationId: string | undefined;
    const flowEnabled = this.dispatchServices.flowCreationEnabled();
    const ambientFlow = flowEnabled ? currentFlowContext() : undefined;
    const traceTerminal = (result: ZLinkRuntimeMessageFlowResult): void => {
      const emit = (): void => {
        this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.ReplyReceived, result)?.trace({
          surface: ZLinkDispatchErrorSurface.Channel,
          messageKind: ZLinkDispatchMessageKind.Request,
          channelName,
          channelRouteKind: 'client_server',
          serverRid: undefined,
          packetName,
          correlationId,
          result
        });
      };
      if (ambientFlow !== undefined) runWithFlow(ambientFlow, emit);
      else emit();
    };
    try {
      signal?.throwIfAborted();
      const dealer = this.sockets.clientDealerForOutbound(channelName);
      if (dealer.submitRequest !== undefined && existing === undefined) {
        const deadlineMs = timeoutMs === undefined ? undefined : performance.now() + timeoutMs;
        const deadlineUnixMs = timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
        correlationId = newChannelCorrelationId();
        const allocator = dealerRecordAllocator(dealer);
        const payload =
          allocator !== undefined
            ? (encodeChannelRecordMessageAtDeadline(
                ZLinkChannelMessageKind.Request,
                channelName,
                packetName,
                request,
                deadlineUnixMs,
                undefined,
                this.codecs,
                correlationId,
                flowEnabled,
                metadata ?? EMPTY_OUTBOUND_METADATA,
                allocator
              ) as Message)
            : (encodeChannelEnvelopePartsAtDeadline(
                ZLinkChannelMessageKind.Request,
                channelName,
                packetName,
                request,
                deadlineUnixMs,
                undefined,
                this.codecs,
                correlationId,
                flowEnabled,
                metadata,
                false
              ) as readonly Message[]);
        this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.Sent)?.trace({
          surface: ZLinkDispatchErrorSurface.Channel,
          messageKind: ZLinkDispatchMessageKind.Request,
          channelName,
          channelRouteKind: 'client_server',
          serverRid: undefined,
          packetName,
          correlationId
        });
        let submission: import('../backend/contracts').ZLinkBackendRequestSubmission;
        try {
          submission = dealer.submitRequest(payload, timeoutMs);
        } catch (error) {
          closeOutboundPayload(payload);
          throw mapClientServerRequestError(channelName, error, signal);
        }
        if (submission.result !== SubmitResult.Backpressured) {
          // Immediate Ok: zero OperationRegistry registration, zero timer, zero AbortController.
          onAdmitted?.();
          const decodedReply = submission.reply.then(
            (replyParts) => {
              try {
                const value = decodeChannelReply<TReply>(
                  replyParts,
                  this.codecs,
                  replyType,
                  undefined,
                  true
                );
                traceTerminal('succeeded');
                return value;
              } catch (error) {
                if (!isRemoteChannelErrorReply(error))
                  traceTerminal(requestTerminalResult(error, signal));
                throw error;
              } finally {
                closeMessages(replyParts);
              }
            },
            (error: unknown) => {
              const mapped = mapClientServerRequestError(channelName, error, signal);
              if (!isRemoteChannelErrorReply(mapped))
                traceTerminal(requestTerminalResult(mapped, signal));
              throw mapped;
            }
          );
          const pending =
            signal === undefined ? decodedReply : raceWithAbortSignal(decodedReply, signal);
          return {
            immediatelyAdmitted: true,
            pending,
            decode: identityRequestReply<TReply>,
            mapFailure: identityRequestReply
          };
        }
        // Backpressured slow path: register one logical entry bounded by the original deadline.
        const remaining = remainingRequestTimeout(`Channel request '${channelName}'`, deadlineMs);
        const operation = this.requests.begin(remaining, signal, undefined, undefined, replyType);
        const pending = this.requests.run<TReply>(
          operation,
          (receiver) => {
            this.measureRequest(channelName, operation);
            operation.mapCaller(
              (value) => {
                traceTerminal('succeeded');
                return value;
              },
              (error) => {
                if (!isRemoteChannelErrorReply(error))
                  traceTerminal(requestTerminalResult(error, signal));
                throw error;
              }
            );
            bindingRequestReply(
              submission as unknown as import('@zlink-systems/zlink').RequestSubmission,
              receiver,
              operation,
              undefined,
              onAdmitted
            );
          },
          (raw) => {
            const replyParts = raw as readonly Message[];
            try {
              return decodeChannelReply<TReply>(
                replyParts,
                this.codecs,
                operation.replyType,
                undefined,
                true
              );
            } finally {
              closeMessages(replyParts);
            }
          },
          (error) => mapClientServerRequestError(channelName, error, signal)
        );
        return {
          pending,
          decode: identityRequestReply<TReply>,
          mapFailure: identityRequestReply,
          operation: operation as PendingOperation<TReply>
        };
      }

      // Fallback path for test/custom dealers without direct submitRequest or explicit existing operation.
      const operation = this.requests.begin(timeoutMs, signal, existing, undefined, replyType);
      const pending = this.requestScopedWithOperation<TReply>(
        channelName,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        operation,
        traceTerminal,
        (cid) => {
          correlationId = cid;
        }
      );
      return {
        pending,
        decode: identityRequestReply<TReply>,
        mapFailure: identityRequestReply,
        operation: operation as PendingOperation<TReply>
      };
    } catch (error) {
      if (!isRemoteChannelErrorReply(error)) traceTerminal(requestTerminalResult(error, signal));
      return rejectZLinkRequestReply(error);
    }
  }

  request<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>
  ): Promise<TReply> {
    return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
      this.requestScoped<TReply>(
        channelName,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        requestOperation
      )
    );
  }

  private requestScoped<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    existing?: PendingOperation<unknown>
  ): Promise<TReply> {
    let correlationId: string | undefined;
    const traceTerminal = (result: ZLinkRuntimeMessageFlowResult): void => {
      this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.ReplyReceived, result)?.trace({
        surface: ZLinkDispatchErrorSurface.Channel,
        messageKind: ZLinkDispatchMessageKind.Request,
        channelName,
        channelRouteKind: 'client_server',
        serverRid: undefined,
        packetName,
        correlationId,
        result
      });
    };
    try {
      signal?.throwIfAborted();
      const operation = this.requests.begin(timeoutMs, signal, existing);
      return this.requestScopedWithOperation<TReply>(
        channelName,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        operation,
        traceTerminal,
        (cid) => {
          correlationId = cid;
        }
      );
    } catch (error) {
      if (!isRemoteChannelErrorReply(error)) traceTerminal(requestTerminalResult(error, signal));
      return Promise.reject(error);
    }
  }

  private requestScopedWithOperation<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    metadata: ReadonlyMap<string, string> | undefined,
    onAdmitted: (() => void) | undefined,
    operation: PendingOperation<unknown>,
    traceTerminal: (result: ZLinkRuntimeMessageFlowResult) => void,
    setCorrelationId: (cid: string) => void
  ): Promise<TReply> {
    return this.requests.run<TReply>(
      operation,
      (receiver) => {
        this.measureRequest(channelName, operation);
        operation.mapCaller(
          (value) => {
            traceTerminal('succeeded');
            return value;
          },
          (error) => {
            if (!isRemoteChannelErrorReply(error))
              traceTerminal(requestTerminalResult(error, signal));
            throw error;
          }
        );

        const requestOperation = operation;
        const deadlineMs = requestOperation.deadlineMs;
        const deadlineUnixMs = timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
        const dealer = this.sockets.clientDealerForOutbound(channelName);
        const correlationId = newChannelCorrelationId();
        setCorrelationId(correlationId);
        const parts = encodeChannelEnvelopePartsAtDeadline(
          ZLinkChannelMessageKind.Request,
          channelName,
          packetName,
          request,
          deadlineUnixMs,
          undefined,
          this.codecs,
          correlationId,
          this.dispatchServices.flowCreationEnabled(),
          metadata,
          dealer.allocateRecord
        ) as readonly Message[];
        this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.Sent)?.trace({
          surface: ZLinkDispatchErrorSurface.Channel,
          messageKind: ZLinkDispatchMessageKind.Request,
          channelName,
          channelRouteKind: 'client_server',
          serverRid: undefined,
          packetName,
          correlationId
        });
        try {
          dealer.request(
            parts,
            remainingRequestTimeout(`Channel request '${channelName}'`, deadlineMs),
            onAdmitted,
            requestOperation,
            receiver
          );
        } catch (error) {
          closeMessages(parts);
          throw error;
        }
      },
      (raw) => {
        const replyParts = raw as readonly Message[];
        try {
          return decodeChannelReply<TReply>(
            replyParts,
            this.codecs,
            operation.replyType,
            undefined,
            true
          );
        } finally {
          closeMessages(replyParts);
        }
      },
      (error) => mapClientServerRequestError(channelName, error, signal)
    );
  }

  tryPublish(
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: unknown,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): ZLinkSubmitResult {
    return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
      this.tryPublishScoped(channelName, topic, packetName, event, metadata)
    );
  }

  private tryPublishScoped(
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: unknown,
    metadata: ReadonlyMap<string, string>
  ): ZLinkSubmitResult {
    requirePublicFanoutTopic(topic);
    const publisher = this.sockets['publisher'](channelName);
    const parts = encodeChannelEnvelopeParts(
      ZLinkChannelMessageKind.Publish,
      channelName,
      packetName,
      event,
      undefined,
      topic,
      this.codecs,
      undefined,
      // Spec 27 §5: every Classic-fanout branch carries the origin flow pair
      // while tracing is enabled; Off suppresses envelope flow fields (§4).
      this.dispatchServices.flowCreationEnabled(),
      metadata
    ) as readonly Message[];
    publisher.publish(topic, parts);
    return publishResult(ZLinkSubmitStatus.Submitted);
  }

  publish(
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: unknown,
    signal?: AbortSignal,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): Promise<ZLinkSubmitResult> {
    return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
      this.publishScoped(channelName, topic, packetName, event, signal, metadata)
    );
  }

  private async publishScoped(
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: unknown,
    signal?: AbortSignal,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): Promise<ZLinkSubmitResult> {
    throwIfAborted(signal);
    requirePublicFanoutTopic(topic);
    const publisher = this.sockets['publisher'](channelName);
    const parts = encodeChannelEnvelopeParts(
      ZLinkChannelMessageKind.Publish,
      channelName,
      packetName,
      event,
      undefined,
      topic,
      this.codecs,
      undefined,
      // Spec 27 §5: every Classic-fanout branch carries the origin flow pair
      // while tracing is enabled; Off suppresses envelope flow fields (§4).
      this.dispatchServices.flowCreationEnabled(),
      metadata
    ) as readonly Message[];
    throwIfAborted(signal);
    publisher.publish(topic, parts);
    return publishResult(ZLinkSubmitStatus.Submitted);
  }

  routeSubmit(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): Promise<ZLinkSubmitResult> {
    return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
      this.routeSubmitScoped(routerChannelId, targetNodeRid, packetName, message, metadata)
    );
  }

  private async routeSubmitScoped(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): Promise<ZLinkSubmitResult> {
    const router = this.sockets.routeRouter(routerChannelId);
    const parts = encodeChannelEnvelopeParts(
      ZLinkChannelMessageKind.Command,
      routerChannelId,
      packetName,
      message,
      undefined,
      undefined,
      codecsForFrameworkPacket(packetName, this.codecs),
      undefined,
      this.dispatchServices.flowCreationEnabled(),
      metadata
    ) as readonly Message[];
    try {
      await router.send(targetNodeRid, parts);
    } catch (error) {
      if (isZLinkBackendResultError(error) && error.operation === 'submit') {
        return classifySubmitResult(
          error.result,
          'One-way send',
          error.phase,
          error,
          error.nativeErrno
        );
      }
      throw error;
    }
    this.traceRouteSend(routerChannelId, targetNodeRid, packetName);
    return { status: ZLinkSubmitStatus.Submitted };
  }

  private traceRouteSend(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined
  ): void {
    this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.Sent)?.trace({
      surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
      messageKind: ZLinkDispatchMessageKind.Send,
      channelName: routerChannelId,
      packetName,
      correlationId: undefined,
      targetRid: targetNodeRid
    });
  }

  routeRequest<TReply>(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>
  ): Promise<TReply> {
    return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
      this.routeRequestScoped<TReply>(
        routerChannelId,
        targetNodeRid,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        requestOperation
      )
    );
  }

  private routeRequestScoped<TReply>(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    existing?: PendingOperation<unknown>
  ): Promise<TReply> {
    let correlationId: string | undefined;
    const traceTerminal = (result: ZLinkRuntimeMessageFlowResult): void => {
      this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.ReplyReceived, result)?.trace({
        surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
        messageKind: ZLinkDispatchMessageKind.Request,
        channelName: routerChannelId,
        channelRouteKind: 'route_mesh',
        packetName,
        correlationId,
        targetRid: targetNodeRid,
        result
      });
    };
    try {
      signal?.throwIfAborted();
      const operation = this.requests.begin(timeoutMs, signal, existing);
      const reply = this.requests.run<TReply>(
        operation,
        (receiver) => {
          this.measureRequest(routerChannelId, operation);
          operation.mapCaller(
            (value) => {
              traceTerminal('succeeded');
              return value;
            },
            (error) => {
              if (!isRemoteChannelErrorReply(error))
                traceTerminal(requestTerminalResult(error, signal));
              throw error;
            }
          );

          const requestOperation = operation;
          const router = this.sockets.routeRouter(routerChannelId);
          if (this.sockets.routeMemberStatus(routerChannelId, targetNodeRid) === 'missing') {
            throw createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.RequestTargetNotFound,
              `Route channel '${routerChannelId}' has no member '${targetNodeRid}'.`
            );
          }
          correlationId = newChannelCorrelationId();
          const parts = encodeChannelEnvelopeParts(
            ZLinkChannelMessageKind.Request,
            routerChannelId,
            packetName,
            request,
            timeoutMs,
            undefined,
            codecsForFrameworkPacket(packetName, this.codecs),
            correlationId,
            this.dispatchServices.flowCreationEnabled(),
            metadata
          ) as readonly Message[];
          this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.Sent)?.trace({
            surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
            messageKind: ZLinkDispatchMessageKind.Request,
            channelName: routerChannelId,
            channelRouteKind: 'route_mesh',
            packetName,
            correlationId,
            targetRid: targetNodeRid
          });
          router.request(targetNodeRid, parts, timeoutMs, onAdmitted, requestOperation, receiver);
        },
        (raw) => {
          const replyParts = raw as readonly Message[];
          try {
            return decodeChannelReply<TReply>(replyParts, this.codecs, operation.replyType);
          } finally {
            closeMessages(replyParts);
          }
        },
        (error) => {
          if (
            this.sockets.routeMemberStatus(routerChannelId, targetNodeRid) === 'disconnected' &&
            (isSubmitDeadline(error) || error instanceof ZLinkRouteDisconnectedError)
          ) {
            return createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.RouteNotConnected,
              `Route channel '${routerChannelId}' member '${targetNodeRid}' is not connected.`,
              true,
              error
            );
          }
          return error;
        }
      );
      return reply;
    } catch (error) {
      if (!isRemoteChannelErrorReply(error)) traceTerminal(requestTerminalResult(error, signal));
      return Promise.reject(error);
    }
  }

  private measureRequest(channel: string, operation: PendingOperation<unknown>): void {
    this.pendingRequests.set(channel, this.pendingRequestCount(channel) + 1);
    const complete = (): void => {
      const remaining = this.pendingRequestCount(channel) - 1;
      if (remaining === 0) this.pendingRequests.delete(channel);
      else this.pendingRequests.set(channel, remaining);
    };
    operation.mapCaller(
      (value) => {
        complete();
        return value;
      },
      (error) => {
        complete();
        throw error;
      }
    );
  }
}

function isSubmitDeadline(error: unknown): boolean {
  return (
    error instanceof ZLinkFrameworkException &&
    internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.DeadlineExceeded
  );
}

function publishResult(status: ZLinkSubmitStatus): ZLinkSubmitResult {
  return { status };
}

export function requestTerminalResult(
  error: unknown,
  signal: AbortSignal | undefined
): ZLinkRuntimeMessageFlowResult {
  if (signal?.aborted === true) return 'cancelled';
  if (error instanceof ZLinkFrameworkException) {
    if (error.kind === ZLinkFrameworkErrorKind.ShuttingDown) return 'shutdown';
  }
  return 'failed';
}

export function isRemoteChannelErrorReply(error: unknown): boolean {
  return (
    error instanceof ZLinkFrameworkException &&
    'origin' in error &&
    (error as { readonly origin?: unknown }).origin !== undefined
  );
}

function dealerRecordAllocator(
  dealer: ReturnType<ZLinkChannelSocketRegistry['clientDealerForOutbound']>
): ((byteLength: number) => Message) | undefined {
  return (dealer as { readonly allocateRecord?: (byteLength: number) => Message }).allocateRecord;
}

function closeOutboundPayload(payload: Message | readonly Message[]): void {
  if (Array.isArray(payload)) {
    closeMessages(payload);
  } else {
    (payload as Message).close();
  }
}

function mapClientServerRequestError(
  channelName: string,
  error: unknown,
  signal: AbortSignal | undefined
): unknown {
  const translated = translateBindingResultError(error);
  if (signal?.aborted !== true && isZLinkBackendResultError(translated)) {
    const terminal =
      translated.operation === 'request'
        ? translated.result
        : submitToRequestResult(translated.result, translated.phase, translated.nativeErrno);
    // Spec 03-client-server-channel.ko.md:505,563: an in-flight ClientServer
    // request whose selected Server disconnects finishes with Unavailable.
    const publicKind =
      terminal === RequestResult.NotFound
        ? ZLinkFrameworkErrorKind.Unavailable
        : requestResultToPublicErrorKind(terminal);
    return new ZLinkFrameworkException(
      publicKind,
      `Channel '${channelName}' request failed with result ${translated.result}.`,
      translated
    );
  }
  return translated;
}

function raceWithAbortSignal<TReply>(
  decodedReply: Promise<TReply>,
  signal: AbortSignal
): Promise<TReply> {
  if (signal.aborted) {
    void decodedReply.catch(ignoreLateReplyError);
    return Promise.reject(signal.reason);
  }
  return new Promise<TReply>((resolve, reject) => {
    const onAbort = (): void => {
      void decodedReply.catch(ignoreLateReplyError);
      reject(signal.reason);
    };
    signal.addEventListener('abort', onAbort, { once: true });
    decodedReply.then(
      (value) => {
        signal.removeEventListener('abort', onAbort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener('abort', onAbort);
        reject(error);
      }
    );
  });
}
