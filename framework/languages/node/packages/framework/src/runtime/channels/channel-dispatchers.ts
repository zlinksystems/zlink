import { logs, SeverityNumber } from '@opentelemetry/api-logs';
import { TELEMETRY_INSTRUMENTATION_NAME } from '../diagnostics/message-flow-record';
import { SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE } from '../foundation/service-wire-constants';
import type { ZLinkHandlerMessageType } from '../../contracts/Common/HandlerMessageType';
import type { ZLinkMeshDispatchAdmission } from '../admission';
import type {
  RoutingId,
  ZLinkMessageContext,
  ZLinkHandlerFilter,
  ZLinkPublishMessageContext,
  ZLinkRouteMessageContext,
  ZLinkUnhandledDispatchOptions
} from '../../contracts';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  zlinkMessageMetadata
} from '../../contracts';
import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import type { Message } from '../../contracts/Common/Message';
import {
  SubmitResult,
  isZLinkBackendResultError,
  type ZLinkBackendMessageLike as MessageLike
} from '../backend/runtime-values';
import { isMessageSizeExceededSubmitFailure } from '../messaging/submission-result';
import { ReceiveKind, type ReceiveRecord } from '../foundation/service-runtime-contracts';
import { ZLinkConfigurationException, type ZLinkRouteChannelOptions } from '../configuration';
import type { ZLinkBackendSpotRouteBridge } from '../backend/contracts';
import type { ZLinkRuntimeMetrics } from '../diagnostics';
import {
  ZLINK_FRAMEWORK_ORIGIN_METADATA_KEY,
  ZLINK_FRAMEWORK_ORIGIN_METADATA_VALUE,
  decodeChannelEnvelope,
  encodeChannelErrorReplyParts,
  encodeChannelReplyParts,
  prepareChannelPayloadDecoder,
  type ZLinkChannelPayloadDecoder,
  type ZLinkChannelEnvelopeCodecRegistry,
  ZLinkChannelMessageKind,
  type ZLinkChannelEnvelopeHeader
} from './channel-envelope';

const FRAMEWORK_ERROR_REPLY_METADATA: Readonly<Record<string, string>> = Object.freeze({
  [ZLINK_FRAMEWORK_ORIGIN_METADATA_KEY]: ZLINK_FRAMEWORK_ORIGIN_METADATA_VALUE
});
import { ZLinkDispatchErrorReporter } from './dispatch-error-reporter';
import {
  inspectMalformedChannelHeader,
  malformedProtocolErrorRequestHeader,
  tryDecodeChannelHeader
} from './channel-envelope-inspection';
import {
  appendParts,
  type ZLinkMultipartAsyncSubmitOperation,
  type ZLinkMultipartOperation,
  type ZLinkMultipartReplyOperation
} from './channel-multipart';
import { codecsForFrameworkPacket } from './channel-framework-packets';
import {
  ZLinkChannelDispatchPipeline,
  type ZLinkChannelDispatchFields,
  type ZLinkOneWayDispatch,
  type ZLinkRequestDispatch
} from './channel-dispatch-pipeline';

export interface ZLinkChannelRequestDispatcherOptions {
  readonly meshName?: string;
  readonly channelName: string;
  readonly receivedAtClock?: () => Date;
  /**
   * Mesh channels use the routed message context so a handler can associate
   * a report with the node that sent it.
   */
  readonly routeMesh?: boolean;
  readonly codecs?: ZLinkChannelEnvelopeCodecRegistry;
  readonly dispatchErrors: ZLinkDispatchErrorReporter;
  readonly handlers: ReadonlyMap<
    string,
    Pick<ZLinkRequestDispatch<ZLinkMessageContext>, 'handler' | 'messageType'>
  >;
  readonly sendHandlers?: ReadonlyMap<
    string,
    Pick<ZLinkOneWayDispatch<ZLinkMessageContext>, 'handler' | 'messageType'>
  >;
  readonly filters?: readonly ZLinkHandlerFilter[];
  readonly unhandled?: ZLinkUnhandledDispatchOptions;
  readonly isAcceptingWork?: () => boolean;
  readonly rejectionErrorKind?: () => ZLinkFrameworkErrorKind;
  readonly peerAddress?: (routingId: unknown) => string | undefined;
  readonly beforeReply?: () => void;
}

type PreparedHandler<T> = T & { readonly decodePayload: ZLinkChannelPayloadDecoder };

function prepareHandlers<T extends { readonly messageType?: ZLinkHandlerMessageType }>(
  handlers: ReadonlyMap<string, T>,
  codecs: ZLinkChannelEnvelopeCodecRegistry | undefined
): ReadonlyMap<string, PreparedHandler<T>> {
  const prepared = new Map<string, PreparedHandler<T>>();
  for (const [name, handler] of handlers) {
    prepared.set(name, {
      ...handler,
      decodePayload: prepareChannelPayloadDecoder(name, codecs, handler.messageType)
    });
  }
  return prepared;
}

export interface ZLinkChannelRequestHandler {
  handle(payload: unknown, context: ZLinkMessageContext): Promise<unknown> | unknown;
}

export interface ZLinkChannelSendHandler {
  handle(payload: unknown, context: ZLinkMessageContext): Promise<void> | void;
}

export interface ZLinkRouteHandlerRegistration {
  readonly messageType?: ZLinkHandlerMessageType;
  readonly kind: 'send' | 'request';
  readonly packetName: string;
  readonly handler: ZLinkRouteRuntimeSendHandler | ZLinkRouteRuntimeRequestHandler;
}

export interface ZLinkRouteRuntimeSendHandler {
  handle(payload: unknown, context: ZLinkRouteMessageContext): Promise<void> | void;
}

export interface ZLinkRouteRuntimeRequestHandler {
  handle(payload: unknown, context: ZLinkRouteMessageContext): Promise<unknown> | unknown;
}

export class ZLinkChannelRequestDispatcher {
  private readonly pipeline: ZLinkChannelDispatchPipeline;

  private readonly handlers;
  private readonly sendHandlers;

  constructor(private readonly options: ZLinkChannelRequestDispatcherOptions) {
    this.handlers = prepareHandlers(options.handlers, options.codecs);
    this.sendHandlers =
      options.sendHandlers === undefined
        ? undefined
        : prepareHandlers(options.sendHandlers, options.codecs);
    this.pipeline = new ZLinkChannelDispatchPipeline({
      dispatchErrors: options.dispatchErrors,
      surface: ZLinkDispatchErrorSurface.Channel,
      channelName: options.channelName,
      filters: options.filters,
      unhandled: options.unhandled
    });
  }

  /** Spec 27 §4: with tracing Off, inbound flow fields are neither validated nor carried forward. */
  flowEnabled(): boolean {
    return this.options.dispatchErrors.flow.flowCreationEnabled();
  }

  dispatch(
    received: {
      parts: readonly Message[];
      payload?: Buffer;
      routingId: unknown;
      spotId?: unknown;
      replyToken: unknown | null;
      send?: () => ZLinkMultipartOperation<ZLinkMultipartAsyncSubmitOperation>;
    },
    router: {
      reply(routingId: unknown, replyToken: unknown): ZLinkMultipartReplyOperation;
    },
    signal?: AbortSignal,
    decodedHeader?: ZLinkChannelEnvelopeHeader,
    receivedAt: Date = this.options.receivedAtClock?.() ?? new Date(),
    arrivalRejectionKind?: ZLinkFrameworkErrorKind | null
  ): boolean | void | Promise<boolean | void> {
    if (received.spotId !== null && received.spotId !== undefined) {
      if (received.send === undefined) {
        throw new ZLinkConfigurationException(
          'Routed SPOT packet is missing a local SPOT delivery context.'
        );
      }
      return appendParts(received.send(), received.parts)
        .submit()
        .admitted.then(() => true);
    }
    let envelope: ReturnType<typeof decodeChannelEnvelope>;
    try {
      envelope = decodeChannelEnvelope(
        received.parts,
        decodedHeader,
        this.flowEnabled(),
        true,
        received.payload
      );
    } catch (error) {
      const replyToken = received.replyToken;
      const info = inspectMalformedChannelHeader(
        received.parts,
        this.flowEnabled(),
        true,
        received.payload
      );
      return this.pipeline.dispatchMalformed({
        info,
        error,
        transportRequest: replyToken != null,
        writeProtocolError:
          replyToken === null
            ? undefined
            : async (protocolError) => {
                const parts = encodeChannelErrorReplyParts(
                  malformedProtocolErrorRequestHeader(this.options.channelName, info),
                  protocolError,
                  undefined,
                  'record'
                );
                this.submitReplyParts(router, received.routingId, replyToken, parts, signal);
              }
      });
    }
    const packetName = envelope.packetName;
    if (packetName === undefined) {
      throw new ZLinkConfigurationException('Channel packet is missing packetName.');
    }
    const correlationId = envelope.header.correlationId ?? undefined;
    if (envelope.header.channelName !== this.options.channelName) {
      const senderRid =
        received.routingId === undefined || received.routingId === null
          ? 'unknown'
          : String(received.routingId);
      const senderAddress = this.options.peerAddress?.(received.routingId) ?? 'unknown';
      logs.getLogger(TELEMETRY_INSTRUMENTATION_NAME).emit({
        eventName: 'zlink.runtime.client_server.wrong_channel',
        timestamp: new Date(),
        severityNumber: SeverityNumber.ERROR,
        severityText: 'ERROR',
        body: `ClientServer server '${this.options.channelName}' received a message for channel '${envelope.header.channelName}'.`,
        attributes: {
          server_channel: this.options.channelName,
          message_channel: envelope.header.channelName,
          sender_rid: senderRid,
          sender_address: senderAddress
        }
      });
      this.rejectProtocolOnRoute(
        envelope.header,
        packetName,
        correlationId,
        received.routingId,
        received.replyToken,
        router,
        signal,
        `Channel server '${this.options.channelName}' received a message for channel '${envelope.header.channelName}'.`,
        false
      );
      return;
    }
    const rejectionKind =
      arrivalRejectionKind !== undefined
        ? (arrivalRejectionKind ?? undefined)
        : this.options.isAcceptingWork !== undefined && !this.options.isAcceptingWork()
          ? (this.options.rejectionErrorKind?.() ?? ZLinkFrameworkErrorKind.Rejected)
          : undefined;
    if (rejectionKind !== undefined) {
      const kind = rejectionKind;
      if (envelope.header.kind === ZLinkChannelMessageKind.Request) {
        const rejection = new ZLinkFrameworkException(
          kind,
          `Channel '${this.options.channelName}' server is not accepting new requests.`
        );
        if (received.replyToken !== null && correlationId !== undefined) {
          const errorParts = encodeChannelErrorReplyParts(
            envelope.header,
            rejection,
            FRAMEWORK_ERROR_REPLY_METADATA,
            'record'
          );
          try {
            this.submitReplyParts(
              router,
              received.routingId,
              received.replyToken,
              errorParts,
              signal
            );
            this.options.dispatchErrors.report({
              surface: ZLinkDispatchErrorSurface.Channel,
              messageKind: ZLinkDispatchMessageKind.Request,
              reason: ZLinkRuntimeDispatchErrorReason.Shutdown,
              action: ZLinkRuntimeDispatchErrorAction.ReplyError,
              channelName: this.options.channelName,
              channelRouteKind: 'client_server',
              packetName,
              correlationId,
              flowId: envelope.header.flowId,
              flowOrigin: envelope.header.flowOrigin,
              error: rejection
            });
          } catch (replyError) {
            this.options.dispatchErrors.report({
              surface: ZLinkDispatchErrorSurface.Channel,
              messageKind: ZLinkDispatchMessageKind.Request,
              reason: ZLinkRuntimeDispatchErrorReason.ReplyPathMissing,
              action: ZLinkRuntimeDispatchErrorAction.Drop,
              channelName: this.options.channelName,
              channelRouteKind: 'client_server',
              packetName,
              correlationId,
              flowId: envelope.header.flowId,
              flowOrigin: envelope.header.flowOrigin,
              error: replyError
            });
          }
        } else {
          this.options.dispatchErrors.report({
            surface: ZLinkDispatchErrorSurface.Channel,
            messageKind: ZLinkDispatchMessageKind.Request,
            reason: ZLinkRuntimeDispatchErrorReason.ReplyPathMissing,
            action: ZLinkRuntimeDispatchErrorAction.Drop,
            channelName: this.options.channelName,
            channelRouteKind: 'client_server',
            packetName,
            correlationId,
            flowId: envelope.header.flowId,
            flowOrigin: envelope.header.flowOrigin,
            error: rejection
          });
        }
        return;
      }
      if (envelope.header.kind === ZLinkChannelMessageKind.Command) {
        this.options.dispatchErrors.report({
          surface: ZLinkDispatchErrorSurface.Channel,
          messageKind: ZLinkDispatchMessageKind.Send,
          reason: ZLinkRuntimeDispatchErrorReason.Shutdown,
          action: ZLinkRuntimeDispatchErrorAction.Drop,
          channelName: this.options.channelName,
          channelRouteKind: 'client_server',
          packetName,
          correlationId,
          flowId: envelope.header.flowId,
          flowOrigin: envelope.header.flowOrigin
        });
        return;
      }
    }
    if (envelope.header.kind === ZLinkChannelMessageKind.Command) {
      const fields: ZLinkChannelDispatchFields = {
        messageKind: ZLinkDispatchMessageKind.Send,
        packetName,
        correlationId,
        flowId: envelope.header.flowId,
        flowOrigin: envelope.header.flowOrigin
      };
      const handler = this.sendHandlers?.get(packetName);
      const context: ZLinkMessageContext = {
        meshName: this.options.meshName,
        channelName: this.options.channelName,
        contentType: envelope.header.contentType,
        packetName,
        metadata: zlinkMessageMetadata(envelope.header.metadata),
        correlationId,
        receivedAt
      };
      return this.pipeline.dispatchOneWay({
        fields,
        envelope,
        handler: handler?.handler,
        decodePayload: handler?.decodePayload,
        context,
        signal
      });
    }
    if (envelope.header.kind !== ZLinkChannelMessageKind.Request) {
      this.rejectProtocolOnRoute(
        envelope.header,
        packetName,
        correlationId,
        received.routingId,
        received.replyToken,
        router,
        signal,
        `Channel server '${this.options.channelName}' received unexpected message kind '${envelope.header.kind}'.`
      );
      return;
    }
    const requestFields: ZLinkChannelDispatchFields = {
      messageKind: ZLinkDispatchMessageKind.Request,
      packetName,
      correlationId,
      flowId: envelope.header.flowId,
      flowOrigin: envelope.header.flowOrigin
    };
    if (received.replyToken === null) {
      this.pipeline.dropMissingReplyPath(requestFields);
      return;
    }

    const context: ZLinkMessageContext = {
      meshName: this.options.meshName,
      channelName: this.options.channelName,
      contentType: envelope.header.contentType,
      packetName,
      metadata: zlinkMessageMetadata(envelope.header.metadata),
      correlationId,
      receivedAt
    };
    return this.pipeline.dispatchRequest(
      new ZLinkChannelRequestDispatch(
        requestFields,
        envelope,
        this.options.codecs,
        this.handlers.get(packetName),
        context,
        signal,
        this,
        router,
        received.routingId,
        received.replyToken,
        this.options.channelName
      )
    );
  }

  dispatchMesh(
    record: ReceiveRecord,
    signal?: AbortSignal,
    admit?: ZLinkMeshDispatchAdmission
  ): void | Promise<void> {
    if (record.parts.length === 0 || record.parts[0].data().length === 0) {
      return;
    }
    let envelope: ReturnType<typeof decodeChannelEnvelope>;
    try {
      envelope = decodeChannelEnvelope(record.parts, undefined, this.flowEnabled());
    } catch (error) {
      const info = inspectMalformedChannelHeader(record.parts, this.flowEnabled());
      return this.pipeline.dispatchMalformed({
        info,
        error,
        transportRequest: isMeshRequest(record),
        sourceRid: record.sourceNodeRid == null ? undefined : String(record.sourceNodeRid),
        writeProtocolError: async (protocolError) => {
          requireMeshReplyAccepted(
            record.reply(
              encodeChannelErrorReplyParts(
                malformedProtocolErrorRequestHeader(this.options.channelName, info),
                protocolError
              )
            )
          );
        }
      });
    }
    const packetName = envelope.packetName;
    if (packetName === undefined) {
      throw new ZLinkConfigurationException('Channel packet is missing packetName.');
    }
    const correlationId = envelope.header.correlationId ?? undefined;
    if (envelope.header.kind === ZLinkChannelMessageKind.Command) {
      const handler = this.sendHandlers?.get(packetName);
      return this.pipeline.dispatchOneWay(
        {
          fields: {
            messageKind: ZLinkDispatchMessageKind.Send,
            packetName,
            correlationId,
            flowId: envelope.header.flowId,
            flowOrigin: envelope.header.flowOrigin
          },
          envelope,
          handler: handler?.handler,
          decodePayload: handler?.decodePayload,
          context: this.createMeshContext(envelope, record.sourceNodeRid, record.receivedAt),
          signal
        },
        admit
      );
    }
    if (envelope.header.kind !== ZLinkChannelMessageKind.Request) {
      return;
    }
    const fields: ZLinkChannelDispatchFields = {
      messageKind: ZLinkDispatchMessageKind.Request,
      packetName,
      correlationId,
      flowId: envelope.header.flowId,
      flowOrigin: envelope.header.flowOrigin
    };
    return this.pipeline.dispatchRequest(
      new ZLinkMeshRequestDispatch(
        fields,
        envelope,
        this.options.codecs,
        this.handlers.get(packetName),
        this.createMeshContext(envelope, record.sourceNodeRid, record.receivedAt),
        signal,
        record,
        'channel',
        this.options.channelName
      ),
      admit
    );
  }

  private rejectProtocolOnRoute(
    header: ZLinkChannelEnvelopeHeader,
    packetName: string,
    correlationId: string | undefined,
    routingId: unknown,
    replyToken: unknown | null,
    router: {
      reply(routingId: unknown, replyToken: unknown): ZLinkMultipartReplyOperation;
    },
    signal: AbortSignal | undefined,
    message: string,
    reportDispatchError = true
  ): void {
    const protocolError = new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.ProtocolError,
      message
    );
    const messageKind =
      replyToken !== null
        ? ZLinkDispatchMessageKind.Request
        : header.kind === ZLinkChannelMessageKind.Command
          ? ZLinkDispatchMessageKind.Send
          : header.kind === ZLinkChannelMessageKind.Publish
            ? ZLinkDispatchMessageKind.Publish
            : header.kind === ZLinkChannelMessageKind.Response
              ? ZLinkDispatchMessageKind.Response
              : ZLinkDispatchMessageKind.Error;
    if (replyToken !== null && correlationId !== undefined) {
      const errorParts = encodeChannelErrorReplyParts(
        header,
        protocolError,
        FRAMEWORK_ERROR_REPLY_METADATA,
        'record'
      );
      try {
        this.submitReplyParts(router, routingId, replyToken, errorParts, signal);
        if (reportDispatchError) {
          this.options.dispatchErrors.report({
            surface: ZLinkDispatchErrorSurface.Channel,
            messageKind,
            reason: ZLinkRuntimeDispatchErrorReason.InvalidFrame,
            action: ZLinkRuntimeDispatchErrorAction.ReplyError,
            channelName: this.options.channelName,
            channelRouteKind: 'client_server',
            packetName,
            correlationId,
            flowId: header.flowId,
            flowOrigin: header.flowOrigin,
            error: protocolError
          });
        }
      } catch (replyError) {
        if (reportDispatchError) {
          this.options.dispatchErrors.report({
            surface: ZLinkDispatchErrorSurface.Channel,
            messageKind,
            reason: ZLinkRuntimeDispatchErrorReason.ReplyPathMissing,
            action: ZLinkRuntimeDispatchErrorAction.Drop,
            channelName: this.options.channelName,
            channelRouteKind: 'client_server',
            packetName,
            correlationId,
            flowId: header.flowId,
            flowOrigin: header.flowOrigin,
            error: replyError
          });
        }
      }
      return;
    }
    if (reportDispatchError) {
      this.options.dispatchErrors.report({
        surface: ZLinkDispatchErrorSurface.Channel,
        messageKind,
        reason: ZLinkRuntimeDispatchErrorReason.InvalidFrame,
        action: ZLinkRuntimeDispatchErrorAction.Drop,
        channelName: this.options.channelName,
        channelRouteKind: 'client_server',
        packetName,
        correlationId,
        flowId: header.flowId,
        flowOrigin: header.flowOrigin,
        error: protocolError
      });
    }
  }

  submitReplyParts(
    router: { reply(routingId: unknown, replyToken: unknown): ZLinkMultipartReplyOperation },
    routingId: unknown,
    replyToken: unknown,
    parts: readonly MessageLike[],
    signal?: AbortSignal
  ): void {
    const op =
      parts.length === 1
        ? router.reply(routingId, replyToken).message(parts[0]!)
        : appendParts(router.reply(routingId, replyToken), parts);
    this.submitReply(op, signal);
  }

  private submitReply(operation: ZLinkMultipartReplyOperation, signal?: AbortSignal): void {
    void signal;
    this.options.beforeReply?.();
    if (operation.submit() === false) {
      throw new ZLinkConfigurationException('Channel reply was not accepted by Core.');
    }
  }

  private createMeshContext(
    envelope: ReturnType<typeof decodeChannelEnvelope>,
    sourceNodeRid: unknown,
    receivedAt?: Date
  ): ZLinkMessageContext {
    const base = {
      meshName: this.options.meshName,
      channelName: this.options.channelName,
      contentType: envelope.header.contentType,
      packetName: envelope.packetName!,
      metadata: zlinkMessageMetadata(envelope.header.metadata),
      correlationId: envelope.header.correlationId ?? undefined,
      receivedAt: receivedAt ?? this.options.receivedAtClock?.() ?? new Date()
    };
    if (this.options.routeMesh !== true) {
      return base;
    }
    return {
      ...base,
      meshName: this.options.meshName!,
      sourceNodeRid: String(sourceNodeRid ?? '')
    } as ZLinkRouteMessageContext;
  }
}

/**
 * One ClientServer request handed to the dispatch pipeline. Reply writers are
 * prototype methods instead of per-message closures, and missing-handler text
 * is allocated only when no handler is registered.
 */
class ZLinkChannelRequestDispatch implements ZLinkRequestDispatch<ZLinkMessageContext> {
  constructor(
    readonly fields: ZLinkChannelDispatchFields,
    readonly envelope: ReturnType<typeof decodeChannelEnvelope>,
    readonly codecs: ZLinkChannelEnvelopeCodecRegistry | undefined,
    private readonly registration:
      PreparedHandler<Pick<ZLinkRequestDispatch<ZLinkMessageContext>, 'handler'>> | undefined,
    readonly context: ZLinkMessageContext,
    readonly signal: AbortSignal | undefined,
    private readonly dispatcher: ZLinkChannelRequestDispatcher,
    private readonly router: {
      reply(routingId: unknown, replyToken: unknown): ZLinkMultipartReplyOperation;
    },
    private readonly routingId: unknown,
    private readonly replyToken: unknown,
    private readonly channelName: string
  ) {}

  get handler(): ZLinkRequestDispatch<ZLinkMessageContext>['handler'] {
    return this.registration?.handler;
  }

  get decodePayload(): ZLinkChannelPayloadDecoder | undefined {
    return this.registration?.decodePayload;
  }

  get missingHandlerMessage(): string {
    return `No channel request handler is registered for '${this.channelName}:${this.fields.packetName}'.`;
  }

  encodeReply(reply: unknown): readonly MessageLike[] {
    return encodeChannelReplyParts(this.envelope.header, reply, this.codecs, 'record');
  }

  submitReply(parts: readonly MessageLike[]): void {
    try {
      this.dispatcher.submitReplyParts(
        this.router,
        this.routingId,
        this.replyToken,
        parts,
        this.signal
      );
    } catch (error) {
      if (
        isZLinkBackendResultError(error) &&
        error.operation === 'submit' &&
        isMessageSizeExceededSubmitFailure(error.result, error.nativeErrno)
      ) {
        const errorParts = encodeChannelErrorReplyParts(
          this.envelope.header,
          new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Rejected,
            `Channel '${this.channelName}' reply exceeded the client maximum message size.`,
            error
          ),
          FRAMEWORK_ERROR_REPLY_METADATA,
          'record'
        );
        this.dispatcher.submitReplyParts(
          this.router,
          this.routingId,
          this.replyToken,
          errorParts,
          this.signal
        );
        return;
      }
      throw error;
    }
  }

  writeError(error: unknown): void {
    const parts = encodeChannelErrorReplyParts(this.envelope.header, error, undefined, 'record');
    this.dispatcher.submitReplyParts(
      this.router,
      this.routingId,
      this.replyToken,
      parts,
      this.signal
    );
  }
}

/**
 * One mesh request handed to the dispatch pipeline. The reply writers are
 * methods over the received record instead of per-message closures, and the
 * missing-handler text is built only when no handler exists.
 */
class ZLinkMeshRequestDispatch<
  TContext extends ZLinkMessageContext
> implements ZLinkRequestDispatch<TContext> {
  constructor(
    readonly fields: ZLinkChannelDispatchFields,
    readonly envelope: ReturnType<typeof decodeChannelEnvelope>,
    readonly codecs: ZLinkChannelEnvelopeCodecRegistry | undefined,
    private readonly registration:
      PreparedHandler<Pick<ZLinkRequestDispatch<TContext>, 'handler'>> | undefined,
    readonly context: TContext,
    readonly signal: AbortSignal | undefined,
    private readonly record: ReceiveRecord,
    private readonly handlerSurface: 'channel' | 'routed',
    private readonly channelName: string
  ) {}

  get handler(): ZLinkRequestDispatch<TContext>['handler'] {
    return this.registration?.handler;
  }

  get decodePayload(): ZLinkChannelPayloadDecoder | undefined {
    return this.registration?.decodePayload;
  }

  get missingHandlerMessage(): string {
    return `No ${this.handlerSurface} request handler is registered for '${this.channelName}:${this.fields.packetName}'.`;
  }

  encodeReply(reply: unknown): readonly MessageLike[] {
    return encodeChannelReplyParts(
      this.envelope.header,
      reply,
      this.codecs,
      this.record.contentType === SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
    );
  }

  submitReply(parts: readonly MessageLike[]): void {
    requireMeshReplyAccepted(this.record.reply(parts));
  }

  writeError(error: unknown): void {
    requireMeshReplyAccepted(
      this.record.reply(
        encodeChannelErrorReplyParts(
          this.envelope.header,
          error,
          undefined,
          this.record.contentType === SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
        )
      )
    );
  }
}

/** One request received on a route channel and handed to the dispatch pipeline. */
class ZLinkRoutedRequestDispatch implements ZLinkRequestDispatch<ZLinkRouteMessageContext> {
  constructor(
    readonly fields: ZLinkChannelDispatchFields,
    readonly envelope: ReturnType<typeof decodeChannelEnvelope>,
    readonly codecs: ZLinkChannelEnvelopeCodecRegistry | undefined,
    private readonly registration:
      PreparedHandler<Pick<ZLinkRequestDispatch<ZLinkRouteMessageContext>, 'handler'>> | undefined,
    readonly context: ZLinkRouteMessageContext,
    readonly signal: AbortSignal | undefined,
    private readonly router: ZLinkRoutedReplyRouter,
    private readonly routingId: unknown,
    private readonly replyToken: unknown,
    private readonly routerChannelId: string
  ) {}

  get handler(): ZLinkRequestDispatch<ZLinkRouteMessageContext>['handler'] {
    return this.registration?.handler;
  }

  get decodePayload(): ZLinkChannelPayloadDecoder | undefined {
    return this.registration?.decodePayload;
  }

  get missingHandlerMessage(): string {
    return `No routed request handler is registered for '${this.routerChannelId}:${this.fields.packetName}'.`;
  }

  encodeReply(reply: unknown): readonly MessageLike[] {
    return encodeChannelReplyParts(this.envelope.header, reply, this.codecs);
  }

  submitReply(parts: readonly MessageLike[]): void {
    submitRoutedReply(this.router, this.routingId, this.replyToken, parts);
  }

  writeError(error: unknown): void {
    this.submitReply(encodeChannelErrorReplyParts(this.envelope.header, error));
  }
}

interface ZLinkRoutedReplyRouter {
  reply(routingId: unknown, replyToken: unknown): ZLinkMultipartReplyOperation;
}

function submitRoutedReply(
  router: ZLinkRoutedReplyRouter,
  routingId: unknown,
  replyToken: unknown,
  parts: readonly MessageLike[]
): void {
  if (appendParts(router.reply(routingId, replyToken), parts).submit() === false) {
    throw new ZLinkConfigurationException('Route reply was not accepted by Core.');
  }
}

function requireMeshReplyAccepted(result: number): void {
  if (result !== SubmitResult.Ok) {
    throw new ZLinkConfigurationException(
      `MeshNode channel reply was not accepted (submit result ${result}).`
    );
  }
}

export interface ZLinkChannelPublishDispatcherOptions {
  readonly meshName?: string;
  readonly channelName: string;
  readonly receivedAtClock?: () => Date;
  readonly codecs?: ZLinkChannelEnvelopeCodecRegistry;
  readonly dispatchErrors: ZLinkDispatchErrorReporter;
  readonly handlers: ReadonlyMap<
    string,
    Pick<ZLinkOneWayDispatch<ZLinkPublishMessageContext>, 'handler' | 'messageType'>
  >;
  readonly filters?: readonly ZLinkHandlerFilter[];
  readonly unhandled?: ZLinkUnhandledDispatchOptions;
  readonly metrics?: ZLinkRuntimeMetrics;
}

export interface ZLinkRuntimePublishHandler {
  handle(payload: unknown, context: ZLinkPublishMessageContext): Promise<void> | void;
}

export class ZLinkChannelPublishDispatcher {
  private readonly pipeline: ZLinkChannelDispatchPipeline;

  private readonly handlers;

  constructor(private readonly options: ZLinkChannelPublishDispatcherOptions) {
    this.handlers = prepareHandlers(options.handlers, options.codecs);
    this.pipeline = new ZLinkChannelDispatchPipeline({
      dispatchErrors: options.dispatchErrors,
      surface: ZLinkDispatchErrorSurface.Channel,
      channelName: options.channelName,
      filters: options.filters,
      unhandled: options.unhandled
    });
  }

  async dispatch(
    topicMessage: { readonly topic: string; readonly parts: readonly Message[] },
    signal?: AbortSignal,
    decodedHeader?: ZLinkChannelEnvelopeHeader,
    receivedAt: Date = this.options.receivedAtClock?.() ?? new Date()
  ): Promise<void> {
    if (topicMessage.parts.length === 0 || topicMessage.parts[0].data().length === 0) {
      return;
    }
    let envelope: ReturnType<typeof decodeChannelEnvelope>;
    try {
      envelope = decodeChannelEnvelope(
        topicMessage.parts,
        decodedHeader,
        this.options.dispatchErrors.flow.flowCreationEnabled()
      );
    } catch (error) {
      // Malformed one-way envelope: drop with invalid_frame/drop.
      await this.pipeline.dispatchMalformed({
        info: inspectMalformedChannelHeader(
          topicMessage.parts,
          this.options.dispatchErrors.flow.flowCreationEnabled()
        ),
        error,
        transportRequest: false
      });
      return;
    }
    if (envelope.header.kind !== ZLinkChannelMessageKind.Publish) {
      return;
    }
    const packetName = envelope.packetName;
    if (packetName === undefined) {
      throw new ZLinkConfigurationException('Fanout publish message is missing packetName.');
    }
    const publishTopic = envelope.header.topic ?? topicMessage.topic;
    const publishSource = envelope.header.source ?? undefined;
    const publishCorr = envelope.header.correlationId ?? undefined;
    const fields: ZLinkChannelDispatchFields = {
      messageKind: ZLinkDispatchMessageKind.Publish,
      packetName,
      topic: publishTopic,
      sourceRid: publishSource,
      correlationId: publishCorr,
      flowId: envelope.header.flowId,
      flowOrigin: envelope.header.flowOrigin
    };
    const handler = this.handlers.get(packetName);
    const context: ZLinkPublishMessageContext = {
      meshName: this.options.meshName,
      channelName: this.options.channelName,
      packetName,
      contentType: envelope.header.contentType,
      topic: publishTopic,
      source: publishSource,
      metadata: zlinkMessageMetadata(envelope.header.metadata),
      correlationId: publishCorr,
      receivedAt
    };
    await this.pipeline.dispatchOneWay({
      fields,
      envelope,
      handler: handler?.handler,
      decodePayload: handler?.decodePayload,
      context,
      signal
    });
  }
}

export interface ZLinkRoutePacketDispatcherOptions {
  readonly routerChannelId: string;
  readonly receivedAtClock?: () => Date;
  readonly codecs?: ZLinkChannelEnvelopeCodecRegistry;
  readonly dispatchErrors: ZLinkDispatchErrorReporter;
  readonly handlers: readonly ZLinkRouteHandlerRegistration[];
  readonly filters?: readonly ZLinkHandlerFilter[];
  readonly unhandled?: ZLinkUnhandledDispatchOptions;
  readonly spotRouteBridge?: ZLinkBackendSpotRouteBridge;
}

export function collectRouteChannelHandlers(
  routeChannel: ZLinkRouteChannelOptions
): ZLinkRouteHandlerRegistration[] {
  return [
    ...(routeChannel.handlers ?? []),
    ...(routeChannel.sendHandlers ?? []).map((registration): ZLinkRouteHandlerRegistration => ({
      kind: 'send',
      ...registration
    })),
    ...(routeChannel.requestHandlers ?? []).map((registration): ZLinkRouteHandlerRegistration => ({
      kind: 'request',
      ...registration
    }))
  ];
}

export class ZLinkRoutePacketDispatcher {
  private readonly sendHandlers = new Map<
    string,
    PreparedHandler<Pick<ZLinkOneWayDispatch<ZLinkRouteMessageContext>, 'handler'>>
  >();
  private readonly requestHandlers = new Map<
    string,
    PreparedHandler<Pick<ZLinkRequestDispatch<ZLinkRouteMessageContext>, 'handler'>>
  >();
  private readonly codecs?: ZLinkChannelEnvelopeCodecRegistry;
  private readonly receivedAtClock: () => Date;
  private readonly pipeline: ZLinkChannelDispatchPipeline;

  constructor(options: ZLinkRoutePacketDispatcherOptions) {
    this.routerChannelId = options.routerChannelId;
    this.codecs = options.codecs;
    this.receivedAtClock = options.receivedAtClock ?? (() => new Date());
    this.dispatchErrors = options.dispatchErrors;
    this.pipeline = new ZLinkChannelDispatchPipeline({
      dispatchErrors: options.dispatchErrors,
      surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
      channelName: options.routerChannelId,
      filters: options.filters,
      unhandled: options.unhandled
    });
    this.spotRouteBridge = options.spotRouteBridge;
    for (const handler of options.handlers) {
      const target = handler.kind === 'send' ? this.sendHandlers : this.requestHandlers;
      if (target.has(handler.packetName)) {
        throw new ZLinkConfigurationException(
          `Duplicate routed handler '${options.routerChannelId}:${handler.kind}:${handler.packetName}'.`
        );
      }
      target.set(handler.packetName, {
        handler: handler.handler,
        decodePayload: prepareChannelPayloadDecoder(
          handler.packetName,
          codecsForFrameworkPacket(handler.packetName, this.codecs),
          handler.messageType
        )
      } as never);
    }
  }

  private readonly routerChannelId: string;
  private readonly spotRouteBridge?: ZLinkBackendSpotRouteBridge;
  private readonly dispatchErrors: ZLinkDispatchErrorReporter;

  /** Spec 27 §4: with tracing Off, inbound flow fields are neither validated nor carried forward. */
  flowEnabled(): boolean {
    return this.dispatchErrors.flow.flowCreationEnabled();
  }

  dispatchInfrastructure(received: {
    parts: readonly Message[];
    routingId: unknown;
    spotId?: unknown;
    replyToken: unknown | null;
    send?: () => ZLinkMultipartOperation<ZLinkMultipartAsyncSubmitOperation>;
  }): boolean | Promise<void> {
    const channelHeader = tryDecodeChannelHeader(received.parts, this.flowEnabled());
    if (
      this.spotRouteBridge !== undefined &&
      channelHeader === undefined &&
      this.spotRouteBridge.handleRouterReceived(
        this.routerChannelId,
        received.routingId as RoutingId,
        0n,
        received.parts
      )
    ) {
      return true;
    }
    if (received.spotId !== null && received.spotId !== undefined) {
      if (received.send === undefined) {
        throw new ZLinkConfigurationException(
          'Routed SPOT packet is missing a local SPOT delivery context.'
        );
      }
      return appendParts(received.send(), received.parts).submit().admitted;
    }
    return false;
  }

  async dispatch(
    received: {
      parts: readonly Message[];
      payload?: Buffer;
      routingId: unknown;
      spotId?: unknown;
      replyToken: unknown | null;
      send?: () => ZLinkMultipartOperation<ZLinkMultipartAsyncSubmitOperation>;
    },
    router: ZLinkRoutedReplyRouter,
    signal?: AbortSignal,
    decodedHeader?: ZLinkChannelEnvelopeHeader,
    infrastructureChecked = false,
    receivedAt: Date = this.receivedAtClock()
  ): Promise<boolean | void> {
    const channelHeader =
      decodedHeader ?? tryDecodeChannelHeader(received.parts, this.flowEnabled());
    if (!infrastructureChecked) {
      const infrastructure = this.dispatchInfrastructure(received);
      if (infrastructure !== false) {
        if (infrastructure !== true) await infrastructure;
        return true;
      }
    }
    if (received.parts.length === 0 || received.parts[0].data().length === 0) {
      return;
    }
    let envelope: ReturnType<typeof decodeChannelEnvelope>;
    try {
      envelope = decodeChannelEnvelope(received.parts, channelHeader, this.flowEnabled());
    } catch (error) {
      const replyToken = received.replyToken;
      const info = inspectMalformedChannelHeader(received.parts, this.flowEnabled());
      await this.pipeline.dispatchMalformed({
        info,
        error,
        transportRequest: replyToken != null,
        sourceRid: String(received.routingId),
        writeProtocolError:
          replyToken === null
            ? undefined
            : async (protocolError) => {
                submitRoutedReply(
                  router,
                  received.routingId,
                  replyToken,
                  encodeChannelErrorReplyParts(
                    malformedProtocolErrorRequestHeader(this.routerChannelId, info),
                    protocolError
                  )
                );
              }
      });
      return;
    }
    const packetName = envelope.packetName;
    if (packetName === undefined) {
      throw new ZLinkConfigurationException('Route packet is missing packetName.');
    }

    const routeCorr = envelope.header.correlationId ?? undefined;
    const routeSource = String(received.routingId);
    if (envelope.header.kind === ZLinkChannelMessageKind.Command) {
      const fields: ZLinkChannelDispatchFields = {
        messageKind: ZLinkDispatchMessageKind.Send,
        packetName,
        sourceRid: routeSource,
        correlationId: routeCorr,
        flowId: envelope.header.flowId,
        flowOrigin: envelope.header.flowOrigin
      };
      const handler = this.sendHandlers.get(packetName);
      await this.pipeline.dispatchOneWay({
        fields,
        envelope,
        handler: handler?.handler,
        decodePayload: handler?.decodePayload,
        context: this.createRouteContext(envelope, received.routingId, receivedAt),
        signal
      });
      return;
    }

    if (envelope.header.kind !== ZLinkChannelMessageKind.Request) {
      return;
    }

    if (received.replyToken === null) {
      this.pipeline.dropMissingReplyPath({
        messageKind: ZLinkDispatchMessageKind.Request,
        packetName,
        sourceRid: routeSource,
        correlationId: routeCorr,
        flowId: envelope.header.flowId,
        flowOrigin: envelope.header.flowOrigin
      });
      return;
    }

    const requestFields: ZLinkChannelDispatchFields = {
      messageKind: ZLinkDispatchMessageKind.Request,
      packetName,
      sourceRid: routeSource,
      correlationId: routeCorr,
      flowId: envelope.header.flowId,
      flowOrigin: envelope.header.flowOrigin
    };
    await this.pipeline.dispatchRequest(
      new ZLinkRoutedRequestDispatch(
        requestFields,
        envelope,
        codecsForFrameworkPacket(packetName, this.codecs),
        this.requestHandlers.get(packetName),
        this.createRouteContext(envelope, received.routingId, receivedAt),
        signal,
        router,
        received.routingId,
        received.replyToken,
        this.routerChannelId
      )
    );
  }

  dispatchMesh(
    record: ReceiveRecord,
    signal?: AbortSignal,
    admit?: ZLinkMeshDispatchAdmission
  ): void | Promise<void> {
    if (record.parts.length === 0 || record.parts[0].data().length === 0) {
      return;
    }
    let envelope: ReturnType<typeof decodeChannelEnvelope>;
    try {
      envelope = decodeChannelEnvelope(record.parts, undefined, this.flowEnabled());
    } catch (error) {
      const info = inspectMalformedChannelHeader(record.parts, this.flowEnabled());
      return this.pipeline.dispatchMalformed({
        info,
        error,
        transportRequest: isMeshRequest(record),
        sourceRid: record.sourceNodeRid == null ? undefined : String(record.sourceNodeRid),
        writeProtocolError: async (protocolError) => {
          requireMeshReplyAccepted(
            record.reply(
              encodeChannelErrorReplyParts(
                malformedProtocolErrorRequestHeader(this.routerChannelId, info),
                protocolError
              )
            )
          );
        }
      });
    }
    const packetName = envelope.packetName;
    if (packetName === undefined) {
      throw new ZLinkConfigurationException('Route packet is missing packetName.');
    }
    const sourceNodeRid = String(record.sourceNodeRid ?? '');
    const correlationId = envelope.header.correlationId ?? undefined;
    if (envelope.header.kind === ZLinkChannelMessageKind.Command) {
      return this.dispatchMeshCommand(
        envelope,
        packetName,
        sourceNodeRid,
        record.sourceNodeRid,
        signal,
        admit,
        record.receivedAt ?? this.receivedAtClock()
      );
    }
    if (envelope.header.kind !== ZLinkChannelMessageKind.Request) {
      return;
    }
    const fields: ZLinkChannelDispatchFields = {
      messageKind: ZLinkDispatchMessageKind.Request,
      packetName,
      sourceRid: sourceNodeRid,
      correlationId,
      flowId: envelope.header.flowId,
      flowOrigin: envelope.header.flowOrigin
    };
    return this.pipeline.dispatchRequest(
      new ZLinkMeshRequestDispatch(
        fields,
        envelope,
        codecsForFrameworkPacket(packetName, this.codecs),
        this.requestHandlers.get(packetName),
        this.createRouteContext(envelope, record.sourceNodeRid, record.receivedAt),
        signal,
        record,
        'routed',
        this.routerChannelId
      ),
      admit
    );
  }

  async dispatchLocalCommand(
    parts: readonly Message[],
    sourceNodeRid: RoutingId,
    signal?: AbortSignal
  ): Promise<void> {
    const receivedAt = this.receivedAtClock();
    if (parts.length === 0 || parts[0].data().length === 0) return;
    let envelope: ReturnType<typeof decodeChannelEnvelope>;
    try {
      envelope = decodeChannelEnvelope(parts, undefined, this.flowEnabled());
    } catch (error) {
      // Malformed one-way envelope: drop with invalid_frame/drop.
      await this.pipeline.dispatchMalformed({
        info: inspectMalformedChannelHeader(parts, this.flowEnabled()),
        error,
        transportRequest: false,
        sourceRid: String(sourceNodeRid)
      });
      return;
    }
    if (envelope.header.kind !== ZLinkChannelMessageKind.Command) {
      throw new ZLinkConfigurationException(
        'Local node-direct dispatch requires a command packet.'
      );
    }
    const packetName = envelope.packetName;
    if (packetName === undefined) {
      throw new ZLinkConfigurationException('Route packet is missing packetName.');
    }
    await this.dispatchMeshCommand(
      envelope,
      packetName,
      String(sourceNodeRid),
      sourceNodeRid,
      signal,
      undefined,
      receivedAt
    );
  }

  private dispatchMeshCommand(
    envelope: ReturnType<typeof decodeChannelEnvelope>,
    packetName: string,
    sourceRid: string,
    sourceNodeRid: unknown,
    signal?: AbortSignal,
    admit?: ZLinkMeshDispatchAdmission,
    receivedAt: Date = this.receivedAtClock()
  ): void | Promise<void> {
    const handler = this.sendHandlers.get(packetName);
    return this.pipeline.dispatchOneWay(
      {
        fields: {
          messageKind: ZLinkDispatchMessageKind.Send,
          packetName,
          sourceRid,
          correlationId: envelope.header.correlationId ?? undefined,
          flowId: envelope.header.flowId,
          flowOrigin: envelope.header.flowOrigin
        },
        envelope,
        handler: handler?.handler,
        decodePayload: handler?.decodePayload,
        context: this.createRouteContext(envelope, sourceNodeRid, receivedAt),
        signal
      },
      admit
    );
  }

  private createRouteContext(
    envelope: ReturnType<typeof decodeChannelEnvelope>,
    sourceRid: unknown,
    receivedAt: Date = this.receivedAtClock()
  ): ZLinkRouteMessageContext {
    const sourceNodeRid = String(sourceRid ?? '');
    return {
      meshName: this.routerChannelId,
      packetName: envelope.packetName!,
      contentType: envelope.header.contentType,
      sourceNodeRid,
      metadata: zlinkMessageMetadata(envelope.header.metadata),
      correlationId: envelope.header.correlationId ?? undefined,
      receivedAt
    };
  }
}

function isMeshRequest(record: ReceiveRecord): boolean {
  return record.kind === ReceiveKind.NodeRequest || record.kind === ReceiveKind.ChannelRequest;
}
