import type { Type } from '../../contracts/Common/CoreTypes';
import { RequestRuntime } from '../foundation/request-runtime';
import type { OperationObserver, PendingOperation } from '../foundation/operation-registry';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind,
  requestResultToPublicErrorKind
} from '../framework-errors-internal';
import { remainingRequestTimeout } from '../messaging/request-deadline';
import { RequestResult, SubmitResult, isZLinkBackendResultError } from '../backend/runtime-values';
import type { Message } from '../../contracts/Common/Message';
import {
  ZLinkSubmitStatus,
  classifySubmitResult,
  isMessageSizeExceededSubmitFailure,
  submitToRequestResult,
  submittedResult,
  type ZLinkSubmitResult
} from '../messaging/submission-result';
import {
  completedRequestAdmission,
  identityRequestReply,
  ignoreRequestAdmissionFailure,
  rejectZLinkRequestReply,
  type ZLinkRequestAdmission,
  type ZLinkRequestResult
} from '../messaging/request-result';
import {
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome,
  type ZLinkRuntimeMessageFlowResult,
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import { createAbortError, throwIfAborted } from '../abort';
import {
  closeMessages,
  decodeChannelReply,
  encodeChannelEnvelopeParts,
  encodeChannelRecordBufferAtDeadline,
  newChannelCorrelationId,
  type ZLinkChannelEnvelopeCodecRegistry,
  ZLinkChannelMessageKind
} from './channel-envelope';
import {
  translateBindingResultError,
  withdrawWithOperation
} from '../backend/node/node-backend-adapter-support';
import { requirePublicFanoutTopic } from './fanout-service-wire';
import { ZLinkChannelDispatchServices } from './channel-dispatch-services';
import { ZLinkChannelSocketRegistry } from './channel-socket-registry';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import { ZLinkRouteDisconnectedError } from './route-disconnected-error';
import { isEncoderPayloadFailure, type ZLinkOutboundCall } from '../diagnostics/encode-failure';
import { currentFlowContext, runWithFlow, runWithOutboundFlow } from '../diagnostics/flow-context';

const EMPTY_OUTBOUND_METADATA: ReadonlyMap<string, string> = new Map();
const ignoreLateReplyError = (): void => {};
const OUTBOUND_ENVELOPE_KINDS = Object.freeze({
  [ZLinkDispatchMessageKind.Request]: ZLinkChannelMessageKind.Request,
  [ZLinkDispatchMessageKind.Send]: ZLinkChannelMessageKind.Command,
  [ZLinkDispatchMessageKind.Publish]: ZLinkChannelMessageKind.Publish
});

interface ClientServerDrainWaiter {
  drainChannel: ClientServerDrainChannelState | undefined;
  drainPrev?: ClientServerDrainWaiter;
  drainNext?: ClientServerDrainWaiter;
  onNoServingServer(): void;
}

interface ClientServerDrainChannelState {
  readonly channelName: string;
  readonly signalState: ClientServerDrainSignalState;
  waitersHead: ClientServerDrainWaiter | undefined;
  waitersTail: ClientServerDrainWaiter | undefined;
  waiterCount: number;
  observation?: ReturnType<ZLinkChannelSocketRegistry['clientServerMonitoringSource']>;
  checking: boolean;
  revision: number;
}

interface ClientServerDrainSignalState {
  readonly signal: AbortSignal;
  readonly channels: Map<string, ClientServerDrainChannelState>;
  readonly onAbort: () => void;
}

export class ZLinkChannelOutboundOperations {
  private readonly pendingCounters = new Map<string, { count: number }>();
  private readonly clientServerDrainStates = new Map<AbortSignal, ClientServerDrainSignalState>();
  private cachedDrainSignal: AbortSignal | undefined;
  private cachedDrainChannelName: string | undefined;
  private cachedDrainChannel: ClientServerDrainChannelState | undefined;
  constructor(
    private readonly sockets: ZLinkChannelSocketRegistry,
    private readonly codecs: ZLinkChannelEnvelopeCodecRegistry,
    private readonly dispatchServices: ZLinkChannelDispatchServices,
    private readonly requests = new RequestRuntime(),
    private readonly outboundDrainingSignal?: () => AbortSignal
  ) {}

  private pendingCounter(channelName: string): { count: number } {
    let counter = this.pendingCounters.get(channelName);
    if (counter === undefined) {
      counter = { count: 0 };
      this.pendingCounters.set(channelName, counter);
    }
    return counter;
  }

  pendingRequestCount(channelName: string): number {
    return this.pendingCounters.get(channelName)?.count ?? 0;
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
      const flowEnabled = this.dispatchServices.flowCreationEnabled();
      if (!flowEnabled) {
        return this.sendScoped(channelName, packetName, message, metadata, false);
      }
      return runWithOutboundFlow(true, () =>
        this.sendScoped(channelName, packetName, message, metadata, true)
      );
    } catch (error) {
      return Promise.reject(error);
    }
  }

  private sendScoped(
    channelName: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string>,
    flowEnabled: boolean
  ): ZLinkSubmitResult | Promise<ZLinkSubmitResult> {
    const dealer = this.sockets.clientDealerForOutbound(channelName);
    const payload = this.encodeClientServerRecord(
      ZLinkDispatchMessageKind.Send,
      channelName,
      packetName,
      message,
      metadata,
      undefined,
      undefined,
      flowEnabled
    );
    let submission: import('../backend/raw-binding-port').ZLinkRawSendSubmission;
    try {
      submission = dealer.submitSend(payload);
    } catch (error) {
      if (isZLinkBackendResultError(error) && error.operation === 'submit') {
        return classifyClientServerSubmitFailure(error, 'One-way send');
      }
      throw error;
    }
    if (submission.result !== SubmitResult.Backpressured) {
      this.traceSend(channelName, packetName, undefined);
      return submittedResult;
    }
    const flow = flowEnabled ? currentFlowContext() : undefined;
    let withdrawnForDrain = false;
    const stopWatching = this.watchClientServerDrain(
      channelName,
      this.outboundDrainingSignal?.(),
      submission.admitted,
      () => {
        withdrawnForDrain = submission.withdraw?.() === true;
      }
    );
    return submission.admitted.then(
      () => {
        stopWatching();
        if (flow !== undefined)
          runWithFlow(flow, () => this.traceSend(channelName, packetName, undefined));
        else this.traceSend(channelName, packetName, undefined);
        return submittedResult;
      },
      (error: unknown) => {
        stopWatching();
        if (withdrawnForDrain) throw this.drainingShutdownError();
        if (isZLinkBackendResultError(error) && error.operation === 'submit') {
          return classifyClientServerSubmitFailure(error, 'One-way send');
        }
        throw error;
      }
    );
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

  /** @internal */
  drainingSignal(): AbortSignal | undefined {
    return this.outboundDrainingSignal?.();
  }

  /** @internal */
  attachClientServerDrainWaiter(
    channelName: string,
    signal: AbortSignal | undefined,
    waiter: ClientServerDrainWaiter
  ): void {
    if (signal === undefined) return;
    let channel: ClientServerDrainChannelState | undefined;
    let signalState: ClientServerDrainSignalState;
    if (
      this.cachedDrainChannel !== undefined &&
      this.cachedDrainSignal === signal &&
      this.cachedDrainChannelName === channelName
    ) {
      channel = this.cachedDrainChannel;
      signalState = channel.signalState;
    } else {
      let existingSignalState = this.clientServerDrainStates.get(signal);
      if (existingSignalState === undefined) {
        const channels = new Map<string, ClientServerDrainChannelState>();
        const created: ClientServerDrainSignalState = {
          signal,
          channels,
          onAbort: () => {
            for (const ch of channels.values()) this.startClientServerDrainObservation(ch);
            if (
              channels.size === 0 &&
              this.clientServerDrainStates.get(signal)?.channels === channels
            ) {
              this.clientServerDrainStates.delete(signal);
              if (this.cachedDrainSignal === signal) {
                this.cachedDrainSignal = undefined;
                this.cachedDrainChannelName = undefined;
                this.cachedDrainChannel = undefined;
              }
            }
          }
        };
        existingSignalState = created;
        this.clientServerDrainStates.set(signal, created);
        if (!signal.aborted) signal.addEventListener('abort', created.onAbort, { once: true });
      }
      signalState = existingSignalState;
      channel = signalState.channels.get(channelName);
      if (channel === undefined) {
        channel = {
          channelName,
          signalState,
          waitersHead: undefined,
          waitersTail: undefined,
          waiterCount: 0,
          checking: false,
          revision: 0
        };
        signalState.channels.set(channelName, channel);
      }
      this.cachedDrainSignal = signal;
      this.cachedDrainChannelName = channelName;
      this.cachedDrainChannel = channel;
    }
    if (waiter.drainChannel === channel) {
      if (signal.aborted) signalState.onAbort();
      return;
    }
    if (waiter.drainChannel !== undefined) {
      this.disposeClientServerDrainWaiter(waiter);
    }
    waiter.drainChannel = channel;
    const tail = channel.waitersTail;
    if (tail === undefined) {
      channel.waitersHead = waiter;
    } else {
      tail.drainNext = waiter;
      waiter.drainPrev = tail;
    }
    channel.waitersTail = waiter;
    channel.waiterCount += 1;
    if (signal.aborted) signalState.onAbort();
  }

  private unlinkClientServerDrainWaiter(
    channel: ClientServerDrainChannelState,
    waiter: ClientServerDrainWaiter
  ): boolean {
    if (waiter.drainChannel !== channel) return false;
    waiter.drainChannel = undefined;
    const prev = waiter.drainPrev;
    const next = waiter.drainNext;
    waiter.drainPrev = undefined;
    waiter.drainNext = undefined;
    if (prev !== undefined) prev.drainNext = next;
    else channel.waitersHead = next;
    if (next !== undefined) next.drainPrev = prev;
    else channel.waitersTail = prev;
    channel.waiterCount -= 1;
    return true;
  }

  /** @internal */
  disposeClientServerDrainWaiter(waiter: ClientServerDrainWaiter | undefined): void {
    if (waiter === undefined) return;
    const channelState = waiter.drainChannel;
    if (channelState === undefined) return;
    if (!this.unlinkClientServerDrainWaiter(channelState, waiter)) return;
    if (channelState.waiterCount === 0) this.disposeClientServerDrainChannel(channelState);
  }

  private watchClientServerDrain(
    channelName: string,
    signal: AbortSignal | undefined,
    admitted: Promise<unknown>,
    onNoServingServer: () => void
  ): () => void {
    if (signal === undefined) return () => {};
    const waiter: ClientServerDrainWaiter = {
      drainChannel: undefined,
      drainPrev: undefined,
      drainNext: undefined,
      onNoServingServer
    };
    this.attachClientServerDrainWaiter(channelName, signal, waiter);
    const dispose = (): void => this.disposeClientServerDrainWaiter(waiter);
    void admitted.then(dispose, dispose);
    return dispose;
  }

  private startClientServerDrainObservation(channel: ClientServerDrainChannelState): void {
    if (channel.waiterCount === 0) return;
    if (channel.observation === undefined) {
      const observation = this.sockets.clientServerMonitoringSource(channel.channelName);
      channel.observation = observation;
      observation.onChange(() => this.checkClientServerDrain(channel));
    }
    this.checkClientServerDrain(channel);
  }

  private checkClientServerDrain(channel: ClientServerDrainChannelState): void {
    if (channel.waiterCount === 0 || channel.observation === undefined) return;
    if (channel.checking) {
      channel.revision += 1;
      return;
    }
    channel.checking = true;
    try {
      for (;;) {
        const seen = channel.revision;
        const targets = this.sockets.clientServerActiveTargets(channel.channelName);
        if (channel.waiterCount === 0) return;
        if (channel.revision !== seen) continue;
        const hasServingServer = targets.some(
          (target) => target.state === 'serving' && target.weight > 0
        );
        if (!hasServingServer) {
          const waiters: ClientServerDrainWaiter[] = [];
          for (let w = channel.waitersHead; w !== undefined; w = w.drainNext) {
            waiters.push(w);
          }
          for (let i = 0; i < waiters.length; i++) {
            const waiter = waiters[i]!;
            if (!this.unlinkClientServerDrainWaiter(channel, waiter)) continue;
            if (channel.waiterCount === 0) this.disposeClientServerDrainChannel(channel);
            waiter.onNoServingServer();
          }
          if (channel.revision !== seen) continue;
          if (channel.waiterCount === 0) this.disposeClientServerDrainChannel(channel);
          return;
        }
        return;
      }
    } finally {
      channel.checking = false;
    }
  }

  private disposeClientServerDrainObservation(channel: ClientServerDrainChannelState): void {
    const observation = channel.observation;
    if (observation === undefined) return;
    channel.observation = undefined;
    void observation.dispose();
  }

  private disposeClientServerDrainChannel(channel: ClientServerDrainChannelState): void {
    this.disposeClientServerDrainObservation(channel);
    channel.signalState.channels.delete(channel.channelName);
    if (this.cachedDrainChannel === channel) {
      this.cachedDrainSignal = undefined;
      this.cachedDrainChannelName = undefined;
      this.cachedDrainChannel = undefined;
    }
    if (channel.signalState.channels.size > 0 || !channel.signalState.signal.aborted) return;
    channel.signalState.signal.removeEventListener('abort', channel.signalState.onAbort);
    this.clientServerDrainStates.delete(channel.signalState.signal);
    if (this.cachedDrainSignal === channel.signalState.signal) {
      this.cachedDrainSignal = undefined;
      this.cachedDrainChannelName = undefined;
      this.cachedDrainChannel = undefined;
    }
  }

  /** @internal */
  drainingShutdownError(): ZLinkFrameworkException {
    return new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.ShuttingDown,
      'Host is draining outbound calls.'
    );
  }

  /** @internal */
  traceClientServerTerminal(
    channelName: string,
    packetName: string | undefined,
    correlationId: string | undefined,
    ambientFlow: ReturnType<typeof currentFlowContext>,
    result: ZLinkRuntimeMessageFlowResult
  ): void {
    if (ambientFlow === undefined) {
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
      return;
    }
    runWithFlow(ambientFlow, () => {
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
    const flowEnabled = this.dispatchServices.flowCreationEnabled();
    if (!flowEnabled) {
      return this.requestResultScoped<TReply>(
        channelName,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        existing,
        replyType,
        false
      );
    }
    return runWithOutboundFlow(true, () =>
      this.requestResultScoped<TReply>(
        channelName,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        existing,
        replyType,
        true
      )
    );
  }

  private requestResultScoped<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    metadata: ReadonlyMap<string, string> | undefined,
    onAdmitted: (() => void) | undefined,
    existing: PendingOperation<unknown> | undefined,
    replyType: Type<TReply> | undefined,
    flowEnabled: boolean
  ): ZLinkRequestResult<TReply> {
    let correlationId: string | undefined;
    let encoding = false;
    const ambientFlow = flowEnabled ? currentFlowContext() : undefined;
    try {
      if (signal?.aborted === true) {
        throw signal.reason ?? createAbortError();
      }
      const dealer = this.sockets.clientDealerForOutbound(channelName);
      const deadlineMs =
        existing !== undefined
          ? existing.deadlineMs
          : timeoutMs === undefined
            ? undefined
            : performance.now() + timeoutMs;
      const deadlineUnixMs = timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
      correlationId = newChannelCorrelationId();
      encoding = true;
      const payload = this.encodeClientServerRecord(
        ZLinkDispatchMessageKind.Request,
        channelName,
        packetName,
        request,
        metadata ?? EMPTY_OUTBOUND_METADATA,
        deadlineUnixMs,
        correlationId,
        flowEnabled
      );
      encoding = false;
      this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.Sent)?.trace({
        surface: ZLinkDispatchErrorSurface.Channel,
        messageKind: ZLinkDispatchMessageKind.Request,
        channelName,
        channelRouteKind: 'client_server',
        serverRid: undefined,
        packetName,
        correlationId
      });
      const submitTimeoutMs = remainingRequestTimeout(
        `Channel request '${channelName}'`,
        deadlineMs
      );
      // The user codec can cancel the request while it encodes.
      if (isSignalAborted(signal)) throw signal!.reason ?? createAbortError();
      let submission: import('../backend/contracts').ZLinkBackendRequestSubmission;
      try {
        submission = dealer.submitRequest(payload, submitTimeoutMs, deadlineMs);
      } catch (error) {
        throw mapClientServerRequestError(channelName, error, signal);
      }
      if (submission.result !== SubmitResult.Backpressured && existing === undefined) {
        // Immediate Ok: zero OperationRegistry registration, zero timer, zero AbortController.
        try {
          onAdmitted?.();
        } catch (error) {
          consumeAbandonedSubmission(submission);
          throw error;
        }
        if (isSignalAborted(signal)) {
          consumeAbandonedSubmission(submission);
          throw signal!.reason ?? createAbortError();
        }
        const counter = this.pendingCounter(channelName);
        counter.count += 1;
        const { sentRequests } = this.requests.registry;
        sentRequests.begin();
        let callerSettled = false;
        const finishPending = (): boolean => {
          if (callerSettled) return false;
          callerSettled = true;
          counter.count -= 1;
          sentRequests.end();
          return true;
        };
        const decodedReply = submission.reply.then(
          (replyParts) => {
            if (!finishPending()) {
              closeMessages(replyParts);
              return undefined as unknown as TReply;
            }
            try {
              const value = decodeChannelReply<TReply>(
                replyParts,
                this.codecs,
                replyType,
                undefined,
                true
              );
              this.traceClientServerTerminal(
                channelName,
                packetName,
                correlationId,
                ambientFlow,
                'succeeded'
              );
              return value;
            } catch (error) {
              if (!isRemoteChannelErrorReply(error))
                this.traceClientServerTerminal(
                  channelName,
                  packetName,
                  correlationId,
                  ambientFlow,
                  requestTerminalResult(error, signal)
                );
              throw error;
            } finally {
              closeMessages(replyParts);
            }
          },
          (error: unknown) => {
            if (!finishPending()) {
              return undefined as unknown as TReply;
            }
            const mapped = mapClientServerRequestError(channelName, error, signal);
            if (!isRemoteChannelErrorReply(mapped))
              this.traceClientServerTerminal(
                channelName,
                packetName,
                correlationId,
                ambientFlow,
                requestTerminalResult(mapped, signal)
              );
            throw mapped;
          }
        );
        const pending =
          signal === undefined
            ? decodedReply
            : raceWithAbortSignal(decodedReply, signal, () => {
                if (finishPending()) {
                  this.traceClientServerTerminal(
                    channelName,
                    packetName,
                    correlationId,
                    ambientFlow,
                    'cancelled'
                  );
                }
              });
        return {
          immediatelyAdmitted: true,
          pending,
          decode: identityRequestReply<TReply>,
          mapFailure: identityRequestReply
        };
      }
      // Backpressured slow path (or caller-supplied existing operation in tests):
      // register one logical entry bounded by the original deadline and track
      // lifecycle, admission, drain observation, and abort in one state object.
      const operation = this.requests.begin<TReply>(
        timeoutMs,
        undefined,
        existing,
        deadlineMs,
        replyType
      );
      let admission: ZLinkRequestAdmission | undefined;
      if (existing === undefined || operation.isPending()) {
        const state = new BackpressuredClientServerRequest<TReply>(
          this,
          operation,
          this.pendingCounter(channelName),
          this.codecs,
          channelName,
          packetName,
          correlationId,
          ambientFlow,
          signal,
          onAdmitted
        );
        state.start(
          submission as unknown as import('@zlink-systems/zlink').RequestSubmission,
          existing === undefined,
          existing !== undefined
        );
        admission = state;
      }
      return {
        pending: operation.promise,
        decode: identityRequestReply<TReply>,
        mapFailure: identityRequestReply,
        operation,
        ...(admission === undefined ? {} : { admission })
      };
    } catch (error) {
      // A payload that could not be encoded has its `encode_error` record only.
      if (!(encoding && isEncoderPayloadFailure(error)) && !isRemoteChannelErrorReply(error))
        this.traceClientServerTerminal(
          channelName,
          packetName,
          correlationId,
          ambientFlow,
          requestTerminalResult(error, signal)
        );
      if (existing !== undefined && existing.isPending()) {
        const pending = this.requests.run<TReply>(
          existing,
          () => {
            throw error;
          },
          (raw) => raw as TReply,
          identityRequestReply
        );
        return {
          pending,
          decode: identityRequestReply<TReply>,
          mapFailure: identityRequestReply,
          operation: existing as PendingOperation<TReply>
        };
      }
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
    return this.requestResult<TReply>(
      channelName,
      packetName,
      request,
      timeoutMs,
      signal,
      metadata,
      onAdmitted,
      requestOperation
    ).pending as Promise<TReply>;
  }

  tryPublish(
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: unknown,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): ZLinkSubmitResult {
    if (!this.dispatchServices.flowCreationEnabled()) {
      return this.tryPublishScoped(channelName, topic, packetName, event, metadata);
    }
    return runWithOutboundFlow(true, () =>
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
    const parts = this.encodeEnvelope(
      ZLinkDispatchMessageKind.Publish,
      channelName,
      packetName,
      event,
      metadata,
      topic
    );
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
    if (!this.dispatchServices.flowCreationEnabled()) {
      return this.publishScoped(channelName, topic, packetName, event, signal, metadata);
    }
    return runWithOutboundFlow(true, () =>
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
    const parts = this.encodeEnvelope(
      ZLinkDispatchMessageKind.Publish,
      channelName,
      packetName,
      event,
      metadata,
      topic
    );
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
    if (!this.dispatchServices.flowCreationEnabled()) {
      return this.routeSubmitScoped(routerChannelId, targetNodeRid, packetName, message, metadata);
    }
    return runWithOutboundFlow(true, () =>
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
    const parts = this.encodeEnvelope(
      ZLinkDispatchMessageKind.Send,
      routerChannelId,
      packetName,
      message,
      metadata,
      undefined,
      targetNodeRid
    );
    try {
      await router.send(targetNodeRid, parts);
    } catch (error) {
      if (isZLinkBackendResultError(error) && error.operation === 'submit') {
        return classifySubmitResult(error.result, 'One-way send', error.phase, error);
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
    if (!this.dispatchServices.flowCreationEnabled()) {
      return this.routeRequestScoped<TReply>(
        routerChannelId,
        targetNodeRid,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        requestOperation
      );
    }
    return runWithOutboundFlow(true, () =>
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
      if (signal?.aborted === true) {
        throw signal.reason ?? createAbortError();
      }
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
              if (operation.payloadEncodeFailed !== true && !isRemoteChannelErrorReply(error))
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
          const parts = this.encodeEnvelope(
            ZLinkDispatchMessageKind.Request,
            routerChannelId,
            packetName,
            request,
            metadata,
            undefined,
            targetNodeRid,
            timeoutMs,
            correlationId,
            operation
          );
          this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.Sent)?.trace({
            surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
            messageKind: ZLinkDispatchMessageKind.Request,
            channelName: routerChannelId,
            channelRouteKind: 'route_mesh',
            packetName,
            correlationId,
            targetRid: targetNodeRid
          });
          // The user codec can cancel the request while it encodes.
          if (!requestOperation.isPending()) return;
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

  private encodeClientServerRecord(
    messageKind: ZLinkDispatchMessageKind.Request | ZLinkDispatchMessageKind.Send,
    channelName: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string>,
    deadlineUnixMs?: number,
    correlationId?: string,
    flowEnabled = this.dispatchServices.flowCreationEnabled()
  ): Buffer {
    try {
      return encodeChannelRecordBufferAtDeadline(
        messageKind === ZLinkDispatchMessageKind.Request
          ? ZLinkChannelMessageKind.Request
          : ZLinkChannelMessageKind.Command,
        channelName,
        packetName,
        message,
        deadlineUnixMs,
        undefined,
        this.codecs,
        correlationId,
        flowEnabled,
        metadata
      );
    } catch (error) {
      this.dispatchServices
        .outboundDispatchErrors()
        .reportEncodeFailure(error, message, packetName, {
          surface: ZLinkDispatchErrorSurface.Channel,
          messageKind,
          channelName,
          correlationId
        });
      throw error;
    }
  }

  /** Encodes a Classic fanout publish (`topic`) or a message to one route member. */
  private encodeEnvelope(
    messageKind:
      | ZLinkDispatchMessageKind.Request
      | ZLinkDispatchMessageKind.Send
      | ZLinkDispatchMessageKind.Publish,
    channelName: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string> | undefined,
    topic?: string,
    targetRid?: string,
    timeoutMs?: number,
    correlationId?: string,
    call?: ZLinkOutboundCall
  ): readonly Message[] {
    try {
      return encodeChannelEnvelopeParts(
        OUTBOUND_ENVELOPE_KINDS[messageKind],
        channelName,
        packetName,
        message,
        timeoutMs,
        topic,
        this.codecs,
        correlationId,
        // Spec 27 §5: every Classic-fanout branch carries the origin flow pair
        // while tracing is enabled; Off suppresses envelope flow fields (§4).
        this.dispatchServices.flowCreationEnabled(),
        metadata
      ) as readonly Message[];
    } catch (error) {
      // The reporter gives a publish the Classic fanout surface.
      this.dispatchServices.outboundDispatchErrors().reportEncodeFailure(
        error,
        message,
        packetName,
        {
          surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
          messageKind,
          channelName,
          topic,
          targetRid,
          correlationId
        },
        call
      );
      throw error;
    }
  }

  private measureRequest(channel: string, operation: PendingOperation<unknown>): void {
    const counter = this.pendingCounter(channel);
    counter.count += 1;
    let completed = false;
    const complete = (): void => {
      if (completed) return;
      completed = true;
      counter.count -= 1;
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

const enum BackpressuredRequestState {
  WaitingAdmission = 0,
  DrainDeferred = 1,
  Admitted = 2,
  Settled = 3
}

const enum AdmissionOutcome {
  Pending = 0,
  Confirmed = 1,
  Failed = 2
}

/**
 * Single state object for a backpressured (or externally-owned) ClientServer
 * request. Consolidates four roles without per-request wrapper closures:
 * 1. OperationObserver — receives registry-owned terminal failures (timeout,
 *    shutdown, abort, drain, reply/admission errors) and runs cleanup once.
 * 2. ZLinkRequestAdmission — backs the public `request.admitted` getter lazily.
 * 3. ClientServerDrainWaiter — participates directly in the channel drain set.
 * 4. EventListenerObject — listens to caller `AbortSignal` without allocating
 *    an intermediate `AbortController`.
 */
class BackpressuredClientServerRequest<TReply>
  implements
    OperationObserver<TReply, unknown>,
    ZLinkRequestAdmission,
    ClientServerDrainWaiter,
    EventListenerObject
{
  private state = BackpressuredRequestState.WaitingAdmission;
  private pendingDecremented = false;
  private signalAttached = false;
  private useUpstreamMapper = false;
  private drainFailure: ZLinkFrameworkException | undefined;
  private admissionOutcome = AdmissionOutcome.Pending;
  private admissionFailure: unknown;
  private admittedPromise: Promise<void> | undefined;
  private resolveAdmission: (() => void) | undefined;
  private rejectAdmission: ((error: unknown) => void) | undefined;

  /** Role 3 (DrainWaiter): active channel bucket while waiting for admission. */
  drainChannel: ClientServerDrainChannelState | undefined;
  drainPrev: ClientServerDrainWaiter | undefined;
  drainNext: ClientServerDrainWaiter | undefined;

  constructor(
    private readonly outbound: ZLinkChannelOutboundOperations,
    private readonly operation: PendingOperation<TReply>,
    private readonly counter: { count: number },
    private readonly codecs: ZLinkChannelEnvelopeCodecRegistry,
    private readonly channelName: string,
    private readonly packetName: string | undefined,
    private readonly correlationId: string | undefined,
    private readonly ambientFlow: ReturnType<typeof currentFlowContext>,
    private readonly signal: AbortSignal | undefined,
    private readonly onAdmitted: (() => void) | undefined
  ) {}

  /** Wires registry observation, abort listener, reply reaction, and admission/drain tracking. */
  start(
    submission: import('@zlink-systems/zlink').RequestSubmission,
    attachSignal: boolean,
    hasUpstreamMapper = false
  ): void {
    this.counter.count += 1;
    this.useUpstreamMapper = hasUpstreamMapper;
    if (hasUpstreamMapper) {
      this.operation.mapCaller(
        (value) => {
          this.transitionSettled();
          this.outbound.traceClientServerTerminal(
            this.channelName,
            this.packetName,
            this.correlationId,
            this.ambientFlow,
            'succeeded'
          );
          this.confirm();
          return value;
        },
        (error) => {
          this.transitionSettled();
          this.fail(error);
          if (!isRemoteChannelErrorReply(error)) {
            this.outbound.traceClientServerTerminal(
              this.channelName,
              this.packetName,
              this.correlationId,
              this.ambientFlow,
              requestTerminalResult(error, this.signal)
            );
          }
          throw error;
        }
      );
    } else {
      this.operation.setObserver(this);
    }
    void submission.reply.then(
      (replyParts) => this.handleReply(replyParts as unknown as readonly Message[]),
      (error) => this.handleReplyError(error)
    );
    if (submission.result === SubmitResult.Backpressured) {
      withdrawWithOperation(submission, this.operation);
      void submission.admitted.then(
        () => this.handleAdmitted(),
        (error) => this.handleAdmittedError(error)
      );
      if (this.attachAbortSignal(attachSignal)) return;
      const drainSignal = this.outbound.drainingSignal();
      this.outbound.attachClientServerDrainWaiter(this.channelName, drainSignal, this);
      if (drainSignal?.aborted === true && !this.operation.isPending()) {
        this.outbound.disposeClientServerDrainWaiter(this);
      }
      return;
    }
    if (this.attachAbortSignal(attachSignal)) return;
    this.state = BackpressuredRequestState.Admitted;
    try {
      this.onAdmitted?.();
    } catch (error) {
      this.operation.fail(mapClientServerRequestError(this.channelName, error, this.signal));
      return;
    }
    if (!this.isSettled()) this.confirm();
  }

  // --- Centralized state & resource transitions ---

  private isSettled(): boolean {
    return this.state === BackpressuredRequestState.Settled;
  }

  private transitionSettled(): void {
    this.state = BackpressuredRequestState.Settled;
    if (!this.pendingDecremented) {
      this.pendingDecremented = true;
      this.counter.count -= 1;
    }
    this.outbound.disposeClientServerDrainWaiter(this);
    if (this.signalAttached) {
      this.signalAttached = false;
      this.signal?.removeEventListener('abort', this);
    }
  }

  // --- Role 1: OperationObserver & reply/admission lifecycle ---

  operationCompleted(): void {}

  operationFailed(_id: bigint, reason: unknown): void {
    this.transitionSettled();
    this.fail(reason);
    if (!isRemoteChannelErrorReply(reason)) {
      try {
        this.outbound.traceClientServerTerminal(
          this.channelName,
          this.packetName,
          this.correlationId,
          this.ambientFlow,
          requestTerminalResult(reason, this.signal)
        );
      } catch (traceError) {
        this.fail(traceError);
        this.operation.rejectCaller(traceError);
      }
    }
  }

  /**
   * Sole entry point for `replyParts`. Because `submission.reply` resolves at
   * most once and both branches close `replyParts` unconditionally, every
   * reply buffer is closed exactly once.
   */
  private handleReply(replyParts: readonly Message[]): void {
    let decoded: TReply;
    try {
      decoded = decodeChannelReply<TReply>(
        replyParts,
        this.codecs,
        this.operation.replyType,
        undefined,
        true
      );
    } catch (error) {
      if (!this.isSettled()) this.operation.fail(error);
      return;
    } finally {
      closeMessages(replyParts);
    }
    if (this.isSettled() || (this.useUpstreamMapper && !this.operation.isPending())) return;
    if (this.useUpstreamMapper) {
      this.operation.complete(decoded);
      return;
    }
    this.transitionSettled();
    try {
      this.outbound.traceClientServerTerminal(
        this.channelName,
        this.packetName,
        this.correlationId,
        this.ambientFlow,
        'succeeded'
      );
    } catch (traceError) {
      this.fail(traceError);
      this.operation.takeFailure(traceError);
      return;
    }
    this.confirm();
    this.operation.complete(decoded);
  }

  private handleReplyError(error: unknown): void {
    if (this.state === BackpressuredRequestState.Settled) return;
    this.operation.fail(
      mapClientServerRequestError(this.channelName, translateBindingResultError(error), this.signal)
    );
  }

  private handleAdmitted(): void {
    this.outbound.disposeClientServerDrainWaiter(this);
    this.operation.withdraw = undefined;
    if (this.state === BackpressuredRequestState.Settled) {
      try {
        this.onAdmitted?.();
      } catch {
        // Already settled before admitted microtask ran.
      }
      return;
    }
    const deferredDrainFailure =
      this.state === BackpressuredRequestState.DrainDeferred ? this.drainFailure : undefined;
    try {
      this.onAdmitted?.();
    } catch (error) {
      this.operation.fail(mapClientServerRequestError(this.channelName, error, this.signal));
      return;
    }
    if (this.isSettled()) return;
    this.confirm();
    if (deferredDrainFailure !== undefined) {
      this.operation.fail(deferredDrainFailure);
      return;
    }
    this.state = BackpressuredRequestState.Admitted;
  }

  private handleAdmittedError(error: unknown): void {
    this.outbound.disposeClientServerDrainWaiter(this);
    this.operation.withdraw = undefined;
    if (this.state === BackpressuredRequestState.Settled) return;
    this.operation.fail(
      mapClientServerRequestError(
        this.channelName,
        translateBindingResultError(error, 'completion'),
        this.signal
      )
    );
  }

  // --- Role 2: ZLinkRequestAdmission (lazy `request.admitted` backing) ---

  confirm(): void {
    if (this.admissionOutcome !== AdmissionOutcome.Pending) return;
    this.admissionOutcome = AdmissionOutcome.Confirmed;
    this.admittedPromise ??= completedRequestAdmission;
    const resolve = this.resolveAdmission;
    this.resolveAdmission = undefined;
    this.rejectAdmission = undefined;
    resolve?.();
  }

  fail(error: unknown): void {
    if (this.admissionOutcome !== AdmissionOutcome.Pending) return;
    this.admissionOutcome = AdmissionOutcome.Failed;
    this.admissionFailure = error;
    if (this.rejectAdmission !== undefined) {
      const reject = this.rejectAdmission;
      this.resolveAdmission = undefined;
      this.rejectAdmission = undefined;
      void this.admittedPromise!.catch(ignoreRequestAdmissionFailure);
      reject(error);
    }
  }

  observe(): Promise<void> {
    if (this.admittedPromise === undefined) {
      if (this.admissionOutcome === AdmissionOutcome.Confirmed) {
        this.admittedPromise = completedRequestAdmission;
      } else if (this.admissionOutcome === AdmissionOutcome.Failed) {
        this.admittedPromise = Promise.reject(this.admissionFailure);
        void this.admittedPromise.catch(ignoreRequestAdmissionFailure);
      } else {
        this.admittedPromise = new Promise<void>((resolve, reject) => {
          this.resolveAdmission = resolve;
          this.rejectAdmission = reject;
        });
      }
    }
    return this.admittedPromise;
  }

  // --- Role 3: ClientServerDrainWaiter ---

  onNoServingServer(): void {
    if (this.state !== BackpressuredRequestState.WaitingAdmission) return;
    const failure = this.outbound.drainingShutdownError();
    if (this.operation.withdraw?.() === true) {
      this.operation.fail(failure);
      return;
    }
    this.drainFailure = failure;
    this.state = BackpressuredRequestState.DrainDeferred;
  }

  // --- Role 4: EventListenerObject (caller AbortSignal) ---

  private attachAbortSignal(attachSignal: boolean): boolean {
    if (!attachSignal || this.signal === undefined) return false;
    if (this.signal.aborted) {
      this.handleEvent();
      return true;
    }
    this.signalAttached = true;
    this.signal.addEventListener('abort', this, { once: true });
    return false;
  }

  handleEvent(): void {
    this.signalAttached = false;
    if (this.state === BackpressuredRequestState.Settled) return;
    this.operation.fail(this.signal?.reason ?? createAbortError());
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

function classifyClientServerSubmitFailure(
  error: import('../backend/runtime-values').ZLinkBackendResultError,
  operation: string
): ZLinkSubmitResult {
  if (isMessageSizeExceededSubmitFailure(error.result, error.nativeErrno)) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.Rejected,
      `${operation} failed because the message exceeded the receiver max message size.`,
      error
    );
  }
  return classifySubmitResult(error.result, operation, error.phase, error);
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
        : isMessageSizeExceededSubmitFailure(translated.result, translated.nativeErrno)
          ? RequestResult.Rejected
          : submitToRequestResult(translated.result, translated.phase);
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

function isSignalAborted(signal: AbortSignal | undefined): boolean {
  return signal?.aborted === true;
}

function consumeAbandonedSubmission(
  submission: import('../backend/contracts').ZLinkBackendRequestSubmission
): void {
  void submission.admitted.catch(ignoreLateReplyError);
  void submission.reply.then((replyParts) => {
    closeMessages(replyParts);
  }, ignoreLateReplyError);
}

function raceWithAbortSignal<TReply>(
  decodedReply: Promise<TReply>,
  signal: AbortSignal,
  onCancelled: () => void
): Promise<TReply> {
  if (signal.aborted) {
    onCancelled();
    void decodedReply.catch(ignoreLateReplyError);
    return Promise.reject(signal.reason ?? createAbortError());
  }
  return new Promise<TReply>((resolve, reject) => {
    const onAbort = (): void => {
      onCancelled();
      void decodedReply.catch(ignoreLateReplyError);
      reject(signal.reason ?? createAbortError());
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
