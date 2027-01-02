import type { RunningApplication } from '../host/shutdown-observation';
import type { ZLinkHandlerMessageType } from '../../contracts/Common/HandlerMessageType';
import type { ZLinkMeshDispatchAdmission } from '../admission';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind
} from '../framework-errors-internal';
import { isPromiseLike } from '../abort';
import type { ZLinkBackendMessageLike as MessageLike } from '../backend/runtime-values';
import type {
  ZLinkMessageContext,
  ZLinkHandlerFilter,
  ZLinkHandlerFilterContext,
  ZLinkUnhandledDispatchOptions,
  ZLinkFlowOrigin
} from '../../contracts';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkHandlerDispatchKind,
  ZLinkUnhandledDispatchAction
} from '../../contracts';
import {
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome,
  ZLinkRuntimeDispatchErrorAction as ZLinkDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason as ZLinkDispatchErrorReason,
  ZLinkDispatchMessageKind,
  ZLinkDispatchErrorSurface
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import { invokeZLinkHandlerFilters } from '../handlers';
import {
  decodeChannelPayload,
  type ZLinkChannelEnvelope,
  type ZLinkChannelEnvelopeCodecRegistry,
  type ZLinkChannelPayloadDecoder
} from './channel-envelope';
import type { ZLinkMalformedChannelHeaderInfo } from './channel-envelope-inspection';
import { whenReplySent, ZLinkWaitingReply } from './client-server-reply-queue';
import type { ZLinkDispatchErrorReporter } from './dispatch-error-reporter';
import { createInboundFlow, runWithFlow } from '../diagnostics/flow-context';
import type { ApplicationJobPermitPort } from '../application-jobs/contracts';
import {
  releaseApplicationJobPermitBeforeHandler,
  writeApplicationJobErrorReply
} from '../application-jobs/application-job-queue-scope';
import { resolveMessageTypeForDecode } from '../../contracts/Common/HandlerMessageType';

export interface ZLinkChannelDispatchPipelineOptions {
  readonly dispatchErrors: ZLinkDispatchErrorReporter;
  readonly surface: ZLinkDispatchErrorSurface;
  readonly channelName: string;
  readonly filters?: readonly ZLinkHandlerFilter[];
  readonly unhandled?: ZLinkUnhandledDispatchOptions;
}

export interface ZLinkChannelDispatchFields {
  started?: number;
  previous?: ZLinkChannelDispatchFields;
  next?: ZLinkChannelDispatchFields;
  readonly messageKind: ZLinkDispatchMessageKind;
  readonly packetName: string;
  readonly correlationId?: string;
  readonly topic?: string;
  readonly sourceRid?: string;
  readonly flowId?: string;
  readonly flowOrigin?: ZLinkFlowOrigin;
}

interface ZLinkChannelDispatchHandler<TContext extends ZLinkMessageContext, TResult> {
  handle(payload: unknown, context: TContext): Promise<TResult> | TResult;
}

export interface ZLinkOneWayDispatch<TContext extends ZLinkMessageContext> {
  readonly fields: ZLinkChannelDispatchFields;
  readonly envelope: ZLinkChannelEnvelope;
  readonly codecs?: ZLinkChannelEnvelopeCodecRegistry;
  readonly handler?: ZLinkChannelDispatchHandler<TContext, void>;
  readonly messageType?: ZLinkHandlerMessageType;
  readonly decodePayload?: ZLinkChannelPayloadDecoder;
  readonly context: TContext;
  readonly signal?: AbortSignal;
  readonly permit?: ApplicationJobPermitPort;
}

/** A waiting reply is not part of the handler's turn, so nothing here waits for it. */
type ZLinkReplyWrite = void | Promise<void> | ZLinkWaitingReply | undefined;

export interface ZLinkRequestDispatch<TContext extends ZLinkMessageContext> {
  readonly fields: ZLinkChannelDispatchFields;
  readonly envelope: ZLinkChannelEnvelope;
  readonly codecs?: ZLinkChannelEnvelopeCodecRegistry;
  readonly handler?: ZLinkChannelDispatchHandler<TContext, unknown>;
  readonly messageType?: ZLinkHandlerMessageType;
  readonly decodePayload?: ZLinkChannelPayloadDecoder;
  readonly context: TContext;
  readonly signal?: AbortSignal;
  readonly permit?: ApplicationJobPermitPort;
  readonly missingHandlerMessage: string;
  /** Encodes the reply without using the request's reply token. */
  readonly encodeReply: (reply: unknown) => readonly MessageLike[];
  readonly submitReply: (parts: readonly MessageLike[]) => ZLinkReplyWrite;
  readonly writeError: (error: unknown) => ZLinkReplyWrite;
}

export class ZLinkChannelDispatchPipeline {
  private first?: ZLinkChannelDispatchFields;

  collectRunning(items: RunningApplication[]): void {
    for (let call = this.first; call !== undefined; call = call.next) {
      items.push({ owner: 'host', kind: 'handler', name: call.packetName, started: call.started! });
    }
  }

  private retain(call: ZLinkChannelDispatchFields): void {
    call.next = this.first;
    if (this.first !== undefined) this.first.previous = call;
    this.first = call;
  }

  private release(call: ZLinkChannelDispatchFields): void {
    if (call.previous !== undefined) call.previous.next = call.next;
    else this.first = call.next;
    if (call.next !== undefined) call.next.previous = call.previous;
    call.next = call.previous = undefined;
  }

  readonly filters: readonly ZLinkHandlerFilter[];
  private readonly unhandled: ZLinkUnhandledDispatchOptions;

  constructor(readonly options: ZLinkChannelDispatchPipelineOptions) {
    this.filters = options.filters ?? [];
    this.unhandled = options.unhandled ?? DEFAULT_UNHANDLED_DISPATCH;
  }

  /**
   * Runs the handler in the caller's execution turn. A synchronous handler
   * completes here; an asynchronous handler adds exactly one continuation
   * for its terminal trace or error record.
   */
  dispatchOneWay<TContext extends ZLinkMessageContext>(
    dispatch: ZLinkOneWayDispatch<TContext>,
    admit?: ZLinkMeshDispatchAdmission
  ): void | Promise<void> {
    if (admit !== undefined) {
      dispatch.fields.started = 0;
      return admit(this.dispatchOneWay, this.failOneWay, this, dispatch);
    }
    this.trace(ZLinkMessageFlowOutcome.Received, dispatch.fields);
    this.trace(ZLinkMessageFlowOutcome.Admitted, dispatch.fields);
    if (dispatch.handler === undefined) return this.dispatchMissingOneWay(dispatch.fields);
    if (dispatch.fields.started !== undefined) dispatch.fields.started = performance.now();
    let invocation: unknown;
    try {
      invocation = this.invokeInFlow(dispatch, dispatch.handler);
    } catch (error) {
      this.failOneWay(error, dispatch);
      return;
    }
    if (!isPromiseLike(invocation)) {
      this.completeOneWay(dispatch.fields, invocation);
      return;
    }
    {
      // Keep captures block-scoped so synchronous dispatch allocates no V8 context.
      const pipeline = this;
      const record = dispatch;
      if (record.fields.started !== undefined) this.retain(record.fields);
      return Promise.resolve(invocation).then(
        (value) => {
          if (record.fields.started !== undefined) pipeline.release(record.fields);
          return pipeline.completeOneWay(record.fields, value);
        },
        (error: unknown) => {
          if (record.fields.started !== undefined) pipeline.release(record.fields);
          return pipeline.failOneWay(error, record);
        }
      );
    }
  }

  private async dispatchMissingOneWay(fields: ZLinkChannelDispatchFields): Promise<void> {
    const action =
      fields.messageKind === ZLinkDispatchMessageKind.Publish
        ? this.unhandled.publish
        : this.unhandled.send;
    this.report(fields, ZLinkDispatchErrorReason.HandlerMissing, ZLinkDispatchErrorAction.Drop);
    this.applyOneWayUnhandled(action, fields);
  }

  private completeOneWay(fields: ZLinkChannelDispatchFields, invocation: unknown): void {
    if (invocation !== HANDLER_FILTER_REJECTED) {
      this.trace(ZLinkMessageFlowOutcome.Completed, fields);
    }
  }

  private failOneWay(error: unknown, dispatch: ZLinkOneWayDispatch<ZLinkMessageContext>): void {
    const fields = dispatch.fields;
    this.report(fields, this.failureReason(error), ZLinkDispatchErrorAction.Drop, error);
  }

  /**
   * Runs the handler in the caller's execution turn and writes its reply in
   * the same turn when the handler completes synchronously. An asynchronous
   * handler adds exactly one continuation that writes the reply.
   */
  dispatchRequest<TContext extends ZLinkMessageContext>(
    dispatch: ZLinkRequestDispatch<TContext>,
    admit?: ZLinkMeshDispatchAdmission
  ): void | Promise<void> {
    if (admit !== undefined) {
      dispatch.fields.started = 0;
      return admit(this.dispatchRequest, this.failRequest, this, dispatch);
    }
    this.trace(ZLinkMessageFlowOutcome.Received, dispatch.fields);
    this.trace(ZLinkMessageFlowOutcome.Admitted, dispatch.fields);
    if (dispatch.handler === undefined) return this.dispatchMissingRequest(dispatch);
    if (dispatch.fields.started !== undefined) dispatch.fields.started = performance.now();
    let invocation: unknown;
    try {
      invocation = this.invokeInFlow(dispatch, dispatch.handler);
    } catch (error) {
      return this.failRequest(error, dispatch);
    }
    if (!isPromiseLike(invocation)) return this.completeRequest(dispatch, invocation);
    {
      const pipeline = this;
      const record = dispatch;
      if (record.fields.started !== undefined) this.retain(record.fields);
      return Promise.resolve(invocation).then(
        (value) => {
          if (record.fields.started !== undefined) pipeline.release(record.fields);
          return pipeline.completeRequest(record, value);
        },
        (error: unknown) => {
          if (record.fields.started !== undefined) pipeline.release(record.fields);
          return pipeline.failRequest(error, record);
        }
      );
    }
  }

  private async dispatchMissingRequest<TContext extends ZLinkMessageContext>(
    dispatch: ZLinkRequestDispatch<TContext>
  ): Promise<void> {
    const missing = createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.HandlerNotFound,
      dispatch.missingHandlerMessage
    );
    const { fields } = dispatch;
    if (this.unhandled.request === ZLinkUnhandledDispatchAction.ReplyError) {
      whenReplySent(
        await writeApplicationJobErrorReply(() => dispatch.writeError(missing), dispatch.permit),
        () =>
        this.report(
          fields,
          ZLinkDispatchErrorReason.HandlerMissing,
          ZLinkDispatchErrorAction.ReplyError
        )
      );
      return;
    }
    this.report(fields, ZLinkDispatchErrorReason.HandlerMissing, ZLinkDispatchErrorAction.Drop);
    if (this.unhandled.request === ZLinkUnhandledDispatchAction.Throw) {
      throw missing;
    }
  }

  invokeInFlow<TContext extends ZLinkMessageContext, TResult>(
    dispatch: ZLinkOneWayDispatch<TContext> | ZLinkRequestDispatch<TContext>,
    handler: ZLinkChannelDispatchHandler<TContext, TResult>
  ): unknown {
    const flow = createInboundFlow(
      dispatch.fields.flowId,
      dispatch.fields.flowOrigin,
      this.options.dispatchErrors.flow.flowCreationEnabled(),
      undefined
    );
    return flow === undefined
      ? this.invoke(dispatch, handler)
      : runWithFlow(flow, this.invoke.bind(this, dispatch, handler));
  }

  private completeRequest<TContext extends ZLinkMessageContext>(
    dispatch: ZLinkRequestDispatch<TContext>,
    invocation: unknown
  ): void | Promise<void> {
    if (invocation === HANDLER_FILTER_REJECTED) {
      return this.failRequest(
        createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RequestRejected,
          `A handler filter rejected '${this.options.channelName}:${dispatch.fields.packetName}'.`
        ),
        dispatch
      );
    }
    let parts: readonly MessageLike[];
    try {
      parts = dispatch.encodeReply(invocation);
    } catch (error) {
      // Nothing was submitted, so the request still owns its reply token.
      return this.failRequest(error, dispatch);
    }
    let written: ZLinkReplyWrite;
    try {
      written = dispatch.submitReply(parts);
    } catch (error) {
      this.replyPathMissing(dispatch.fields, error);
      return;
    }
    if (written === undefined) {
      this.trace(ZLinkMessageFlowOutcome.Replied, dispatch.fields);
      return;
    }
    if (written instanceof ZLinkWaitingReply) {
      this.traceWhenSent(written, dispatch.fields);
      return;
    }
    {
      const pipeline = this;
      const record = dispatch;
      if (record.fields.started !== undefined) this.retain(record.fields);
      return written.then(
        () => pipeline.trace(ZLinkMessageFlowOutcome.Replied, record.fields),
        (error: unknown) => pipeline.replyPathMissing(record.fields, error)
      );
    }
  }

  /** Keeps the fields only, so a waiting reply does not hold the request payload. */
  private traceWhenSent(written: ZLinkWaitingReply, fields: ZLinkChannelDispatchFields): void {
    whenReplySent(written, () => this.trace(ZLinkMessageFlowOutcome.Replied, fields));
  }

  private replyPathMissing(fields: ZLinkChannelDispatchFields, error: unknown): void {
    // Spec 26 §3.1: a failed reply write means the reply delivery path is
    // gone; `unexpected_reply` names a surplus/late reply instead.
    this.report(
      fields,
      ZLinkDispatchErrorReason.ReplyPathMissing,
      ZLinkDispatchErrorAction.Drop,
      error
    );
  }

  private async failRequest<TContext extends ZLinkMessageContext>(
    error: unknown,
    dispatch: ZLinkRequestDispatch<TContext>
  ): Promise<void> {
    const { fields } = dispatch;
    let written: ZLinkWaitingReply | void | undefined;
    try {
      written = await writeApplicationJobErrorReply(
        () => dispatch.writeError(error),
        dispatch.permit
      );
    } catch (replyError) {
      this.replyPathMissing(fields, replyError);
      return;
    }
    whenReplySent(written, () =>
      this.report(fields, this.failureReason(error), ZLinkDispatchErrorAction.ReplyError, error)
    );
  }

  dropMissingReplyPath(fields: ZLinkChannelDispatchFields): void {
    this.report(fields, ZLinkDispatchErrorReason.ReplyPathMissing, ZLinkDispatchErrorAction.Drop);
  }

  /**
   * Terminal handling for an envelope that failed structural decoding.
   * Requests receive a protocol error reply plus a
   * `zlink.dispatch_error(invalid_frame/reply_error)` record; one-way frames
   * are dropped with `invalid_frame/drop`. Identifiers are used only when
   * they could be read from the invalid frame (spec 27 §7 — never fabricated).
   */
  async dispatchMalformed(input: {
    readonly info: ZLinkMalformedChannelHeaderInfo;
    readonly error: unknown;
    /** The transport exposed a reply path (e.g. a request sequence). */
    readonly transportRequest: boolean;
    readonly sourceRid?: string;
    readonly writeProtocolError?: (
      error: ZLinkFrameworkException
    ) => Promise<ZLinkWaitingReply | void | undefined>;
    readonly permit?: ApplicationJobPermitPort;
  }): Promise<void> {
    const { info } = input;
    const isRequest = input.transportRequest;
    let written: ZLinkWaitingReply | void | undefined;
    let action = ZLinkDispatchErrorAction.Drop;
    if (isRequest && input.writeProtocolError !== undefined && info.correlationId !== undefined) {
      const writeProtocolError = input.writeProtocolError;
      const protocolError = new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.ProtocolError,
        `Channel '${this.options.channelName}' received a malformed envelope.`
      );
      try {
        written = await writeApplicationJobErrorReply(
          () => writeProtocolError(protocolError),
          input.permit
        );
        action = ZLinkDispatchErrorAction.ReplyError;
      } catch {
        // The reply path failed; the record below downgrades to a drop.
      }
    }
    const { sourceRid, error } = input;
    whenReplySent(written, () =>
      this.options.dispatchErrors.report({
        surface: this.options.surface,
        messageKind: isRequest ? ZLinkDispatchMessageKind.Request : ZLinkDispatchMessageKind.Send,
        reason: ZLinkDispatchErrorReason.InvalidFrame,
        action,
        packetName: info.messageName,
        channelName: this.options.channelName,
        sourceRid,
        correlationId: info.correlationId,
        flowId: info.flowId,
        flowOrigin: info.flowOrigin,
        error
      })
    );
  }

  invoke<TContext extends ZLinkMessageContext, TResult>(
    dispatch: ZLinkOneWayDispatch<TContext> | ZLinkRequestDispatch<TContext>,
    handler: ZLinkChannelDispatchHandler<TContext, TResult>
  ):
    | TResult
    | undefined
    | typeof HANDLER_FILTER_REJECTED
    | Promise<TResult | undefined | typeof HANDLER_FILTER_REJECTED> {
    const { context, fields } = dispatch;
    if (this.filters.length === 0) {
      const payload = decodeDispatchPayload(dispatch);
      this.trace(ZLinkMessageFlowOutcome.Dispatched, fields);
      releaseApplicationJobPermitBeforeHandler(dispatch.permit);
      return handler.handle(payload, context);
    }
    return this.invokeFiltered(dispatch, handler);
  }

  private async invokeFiltered<TContext extends ZLinkMessageContext, TResult>(
    dispatch: ZLinkOneWayDispatch<TContext> | ZLinkRequestDispatch<TContext>,
    handler: ZLinkChannelDispatchHandler<TContext, TResult>
  ): Promise<TResult | undefined | typeof HANDLER_FILTER_REJECTED> {
    const { context, fields, signal } = dispatch;
    let value: TResult | undefined;
    const handlerInvoked = await invokeZLinkHandlerFilters(
      this.filters,
      this.createFilterContext(context, fields),
      async () => {
        // Filters must admit the handler turn before payload decode.
        const payload = decodeDispatchPayload(dispatch);
        this.trace(ZLinkMessageFlowOutcome.Dispatched, fields);
        releaseApplicationJobPermitBeforeHandler(dispatch.permit);
        value = await handler.handle(payload, context);
      },
      signal
    );
    return handlerInvoked ? value : HANDLER_FILTER_REJECTED;
  }

  private createFilterContext(
    context: ZLinkMessageContext,
    fields: ZLinkChannelDispatchFields
  ): ZLinkHandlerFilterContext {
    const dispatchKind = this.dispatchKind(context, fields);
    return {
      meshName:
        dispatchKind === ZLinkHandlerDispatchKind.ClassicFanout ? undefined : context.meshName,
      channelName: context.channelName,
      packetName: context.packetName,
      contentType: context.contentType,
      metadata: context.metadata,
      correlationId: context.correlationId,
      receivedAt: context.receivedAt,
      dispatchKind
    };
  }

  private dispatchKind(
    context: ZLinkMessageContext,
    fields: ZLinkChannelDispatchFields
  ): ZLinkHandlerDispatchKind {
    if (fields.messageKind === ZLinkDispatchMessageKind.Publish) {
      return ZLinkHandlerDispatchKind.ClassicFanout;
    }
    const nodeDirect =
      this.options.surface === ZLinkDispatchErrorSurface.RouteMeshChannel &&
      context.channelName === undefined;
    if (fields.messageKind === ZLinkDispatchMessageKind.Request) {
      return nodeDirect
        ? ZLinkHandlerDispatchKind.NodeDirectRequest
        : ZLinkHandlerDispatchKind.ChannelRequest;
    }
    return nodeDirect
      ? ZLinkHandlerDispatchKind.NodeDirectSend
      : ZLinkHandlerDispatchKind.ChannelSend;
  }

  private report(
    fields: ZLinkChannelDispatchFields,
    reason: ZLinkDispatchErrorReason,
    action: ZLinkDispatchErrorAction,
    error?: unknown
  ): void {
    const classicFanout = fields.messageKind === ZLinkDispatchMessageKind.Publish;
    this.options.dispatchErrors.report({
      surface: classicFanout ? ZLinkDispatchErrorSurface.ClassicFanout : this.options.surface,
      messageKind: classicFanout ? ZLinkDispatchMessageKind.Send : fields.messageKind,
      reason,
      action,
      packetName: fields.packetName,
      channelName: this.options.channelName,
      topic: fields.topic,
      sourceRid: fields.sourceRid,
      correlationId: fields.correlationId,
      flowId: fields.flowId,
      flowOrigin: fields.flowOrigin,
      error
    });
  }

  trace(outcome: ZLinkMessageFlowOutcome, fields: ZLinkChannelDispatchFields): void {
    if (fields.messageKind === ZLinkDispatchMessageKind.Publish) return;
    const flow = this.options.dispatchErrors.flow;
    const tracePoint = flow.begin(outcome, undefined, fields.flowId);
    if (tracePoint === undefined) return;
    tracePoint.trace({
      outcome,
      surface: this.options.surface,
      messageKind: fields.messageKind,
      packetName: fields.packetName,
      channelName: this.options.channelName,
      topic: fields.topic,
      sourceRid: fields.sourceRid,
      correlationId: fields.correlationId,
      flowId: fields.flowId,
      flowOrigin: fields.flowOrigin
    });
  }

  private failureReason(error: unknown): ZLinkDispatchErrorReason {
    return error instanceof ZLinkFrameworkException &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.PayloadDecodeFailed
      ? ZLinkDispatchErrorReason.PayloadDecodeFailed
      : ZLinkDispatchErrorReason.HandlerException;
  }

  private applyOneWayUnhandled(
    action: ZLinkUnhandledDispatchAction,
    fields: ZLinkChannelDispatchFields
  ): void {
    if (action === ZLinkUnhandledDispatchAction.Throw) {
      throw new Error(
        `No ${fields.messageKind} handler is registered for '${this.options.channelName}:${fields.packetName}'.`
      );
    }
  }
}

const HANDLER_FILTER_REJECTED = Symbol('handler-filter-rejected');

const DEFAULT_UNHANDLED_DISPATCH: ZLinkUnhandledDispatchOptions = {
  request: ZLinkUnhandledDispatchAction.ReplyError,
  send: ZLinkUnhandledDispatchAction.LogAndDrop,
  publish: ZLinkUnhandledDispatchAction.LogAndDrop
};

function decodeDispatchPayload(
  dispatch: Pick<
    ZLinkOneWayDispatch<ZLinkMessageContext>,
    'decodePayload' | 'envelope' | 'codecs' | 'messageType'
  >
): unknown {
  return dispatch.decodePayload === undefined
    ? decodeChannelPayload(
        dispatch.envelope,
        dispatch.codecs,
        resolveMessageTypeForDecode(dispatch.messageType)
      )
    : dispatch.decodePayload(dispatch.envelope);
}
