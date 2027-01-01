import {
  type Type,
  type ZLinkMessageSerializer,
  type ZLinkSpot,
  type ZLinkSpotPacketHandler,
  type ZLinkSpotRequestHandler,
  zlinkMessageMetadata
} from '../../contracts';

import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import {
  ZLinkRuntimeDispatchErrorAction as ZLinkDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason as ZLinkDispatchErrorReason,
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import {
  ZLINK_REMOTE_BOUND_SESSION_ERROR_PACKET,
  ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET,
  ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET
} from '../actors';
import { heldRequestDeadline, expiredWhileHeld } from './held-request-deadline';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import type { ZLinkApplicationWorkClaim } from '../admission';
import { releaseApplicationJobPermitBeforeHandler } from '../application-jobs/application-job-queue-scope';
import type { ZLinkBackendReceived as BackendReceived } from '../backend/runtime-values';
import type { ZLinkDispatchErrorReporter } from '../channels';
import {
  decodeChannelEnvelope,
  decodeChannelPayload,
  encodeChannelErrorReplyParts,
  encodeChannelReplyParts,
  isValidChannelCorrelationId,
  ZLINK_FRAMEWORK_ORIGIN_METADATA_KEY,
  ZLINK_FRAMEWORK_ORIGIN_METADATA_VALUE,
  ZLinkChannelMessageKind,
  type ZLinkChannelEnvelopeCodecRegistry,
  type ZLinkChannelEnvelopeHeader
} from '../channels/channel-envelope';
import { SPOT_DIRECT_ENVELOPE } from '../channels/spot-direct-envelope';
import { createInboundFlow, runWithFlow } from '../diagnostics/flow-context';
import { validateJsonDecodeType } from '../messaging/payload-codec';
import { resolveLifecycleHandler } from '../handlers/handler-instance-scope';
import type { ZLinkSpotHandlerRegistration } from './spot-handler-registry';
import { resolveMessageTypeForDecode } from '../../contracts/Common/HandlerMessageType';
import { REMOTE_ACTOR_JOIN_PACKET } from './spot-remote-codec';
import { appendRouteReplyParts, hasReplyToken, submitRouteReply } from './spot-route-replies';
import { runSpotHandlerWithDeferredJoins } from '../actors/actor-join-deferred-scope';
import { reportSpotPacketFailure } from './spot-packet-terminal';
import type { ZLinkSpotSerialTurnExecutor } from './spot-serial-turn-executor';

interface ZLinkSpotRoutePacketDispatchOptions {
  readonly packetHandlers: ReadonlyMap<string, readonly ZLinkSpotHandlerRegistration[]>;
  readonly nativeSpotId: string;
  readonly serial: ZLinkSpotSerialTurnExecutor;
  readonly getTarget: () => ZLinkSpot;
  readonly providerResolver?: ZLinkProviderResolver;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
  readonly admission?: import('../admission').ZLinkRuntimeAdmissionGate;
  readonly claimApplicationWork?: () => ZLinkApplicationWorkClaim;
}

/** D5: reply metadata attached only to framework-self-generated errors. */
const FRAMEWORK_ORIGIN_REPLY_METADATA: Readonly<Record<string, string>> = Object.freeze({
  [ZLINK_FRAMEWORK_ORIGIN_METADATA_KEY]: ZLINK_FRAMEWORK_ORIGIN_METADATA_VALUE
});

interface ZLinkSpotDirectEnvelope extends ZLinkChannelEnvelopeHeader {
  readonly kind: ZLinkChannelMessageKind.Request | ZLinkChannelMessageKind.Command;
  readonly payload: unknown;
}

export class ZLinkSpotRoutePacketDispatch {
  constructor(private readonly options: ZLinkSpotRoutePacketDispatchOptions) {}

  async dispatch(received: BackendReceived): Promise<boolean> {
    const receivedAt = new Date();
    const directEnvelope = decodeSpotDirectEnvelope(received.parts);
    if (directEnvelope !== undefined) {
      await this.dispatchSpotDirectEnvelope(received, directEnvelope, receivedAt);
      return true;
    }
    let envelope: ReturnType<typeof decodeChannelEnvelope>;
    try {
      envelope = decodeChannelEnvelope(
        received.parts,
        undefined,
        this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true
      );
    } catch {
      return false;
    }
    if (
      envelope.header.kind !== ZLinkChannelMessageKind.Request &&
      envelope.header.kind !== ZLinkChannelMessageKind.Command
    ) {
      return false;
    }
    if (
      envelope.packetName === REMOTE_ACTOR_JOIN_PACKET ||
      envelope.packetName === ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET ||
      envelope.packetName === ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET ||
      envelope.packetName === ZLINK_REMOTE_BOUND_SESSION_ERROR_PACKET
    ) {
      return false;
    }
    const registrations = this.options.packetHandlers.get(envelope.packetName ?? '');
    const replyable = hasReplyToken(received.replyToken);
    const action = replyable ? ZLinkDispatchErrorAction.ReplyError : ZLinkDispatchErrorAction.Drop;
    if (registrations === undefined || registrations.length === 0) {
      this.options.dispatchErrors?.report({
        surface: ZLinkDispatchErrorSurface.SpotRoute,
        messageKind: replyable ? ZLinkDispatchMessageKind.Request : ZLinkDispatchMessageKind.Send,
        reason: ZLinkDispatchErrorReason.HandlerMissing,
        action,
        packetName: envelope.packetName,
        channelName: envelope.header.channelName,
        spotId: this.options.nativeSpotId,
        sourceRid: received.routingId === null ? undefined : String(received.routingId),
        correlationId: envelope.header.correlationId ?? undefined,
        flowId: envelope.header.flowId,
        flowOrigin: envelope.header.flowOrigin
      });
      if (replyable) {
        // D5: this error is generated by the framework itself, so the reply
        // carries the framework-origin marker (never set for application
        // handler failures).
        submitRouteReply(
          appendRouteReplyParts(
            received.reply(),
            encodeChannelErrorReplyParts(
              envelope.header,
              `SPOT route handler not found: ${envelope.packetName}`,
              FRAMEWORK_ORIGIN_REPLY_METADATA
            )
          )
        );
      }
      return true;
    }
    const inboundFlow = createInboundFlow(
      envelope.header.flowId,
      envelope.header.flowOrigin,
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true,
      undefined
    );
    const context = {
      channelName: envelope.header.channelName,
      contentType: envelope.header.contentType,
      packetName: envelope.packetName!,
      metadata: zlinkMessageMetadata(envelope.header.metadata),
      correlationId: envelope.header.correlationId ?? undefined,
      receivedAt
    };
    const deadline =
      envelope.header.kind === ZLinkChannelMessageKind.Request
        ? heldRequestDeadline(envelope.header.deadline, receivedAt)
        : undefined;
    const failure: { expiry?: ReturnType<typeof createInternalFrameworkException> } = {};
    let reply: ReturnType<typeof encodeChannelReplyParts> | undefined;
    try {
      const applicationClaim = this.options.claimApplicationWork?.();
      try {
        await runWithFlow(inboundFlow, () =>
          this.options.serial.execute(async () => {
            if (expiredWhileHeld(deadline, this.options.admission)) {
              failure.expiry = createInternalFrameworkException(
                ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
                'Spot request expired while execution was paused.'
              );
              throw failure.expiry;
            }
            const spot = this.options.getTarget();
            // Keep the wire payload raw until this Spot has acquired its
            // execution authority. A rejected or superseded work item must not
            // pay the deserialization cost.
            const payload = decodeChannelPayload(
              envelope,
              this.channelCodecs(),
              resolveMessageTypeForDecode(registrations[0]?.messageType)
            );
            for (const [index, registration] of registrations.entries()) {
              const handler = await resolveLifecycleHandler(
                spot,
                registration.handlerType as Type<
                  | ZLinkSpotPacketHandler<ZLinkSpot, unknown>
                  | ZLinkSpotRequestHandler<ZLinkSpot, unknown, unknown>
                >,
                this.options.providerResolver
              );
              releaseApplicationJobPermitBeforeHandler();
              await runSpotHandlerWithDeferredJoins(
                spot,
                () => handler.handle(spot, payload, context),
                (response) => {
                  if (replyable && index === registrations.length - 1) {
                    reply = encodeChannelReplyParts(
                      envelope.header,
                      response,
                      this.channelCodecs()
                    );
                  }
                },
                () => {
                  if (reply !== undefined) {
                    submitRouteReply(appendRouteReplyParts(received.reply(), reply));
                  }
                }
              );
            }
          })
        );
      } finally {
        applicationClaim?.close();
      }
      return true;
    } catch (error) {
      const reason = reportSpotPacketFailure(
        this.options.dispatchErrors,
        {
          surface: ZLinkDispatchErrorSurface.SpotRoute,
          messageKind: replyable ? ZLinkDispatchMessageKind.Request : ZLinkDispatchMessageKind.Send,
          action,
          packetName: envelope.packetName,
          channelName: context.channelName,
          spotId: this.options.nativeSpotId,
          sourceRid: received.routingId === null ? undefined : String(received.routingId),
          correlationId: context.correlationId,
          flowId: inboundFlow?.flowId,
          flowOrigin: inboundFlow?.flowOrigin
        },
        error
      );
      if (reply !== undefined) throw error;
      if (replyable) {
        // Only pre-handler framework failures carry the origin marker.
        submitRouteReply(
          appendRouteReplyParts(
            received.reply(),
            encodeChannelErrorReplyParts(
              envelope.header,
              error,
              (failure.expiry !== undefined && error === failure.expiry) ||
                reason === ZLinkDispatchErrorReason.PayloadDecodeFailed
                ? FRAMEWORK_ORIGIN_REPLY_METADATA
                : undefined
            )
          )
        );
      }
      return true;
    }
  }

  private async dispatchSpotDirectEnvelope(
    received: BackendReceived,
    envelope: ZLinkSpotDirectEnvelope,
    receivedAt: Date
  ): Promise<void> {
    const replyable =
      envelope.kind === ZLinkChannelMessageKind.Request && hasReplyToken(received.replyToken);
    const messageKind = replyable
      ? ZLinkDispatchMessageKind.Request
      : ZLinkDispatchMessageKind.Send;
    const action = replyable ? ZLinkDispatchErrorAction.ReplyError : ZLinkDispatchErrorAction.Drop;
    const registrations = this.options.packetHandlers.get(envelope.messageName);
    if (registrations === undefined || registrations.length === 0) {
      this.options.dispatchErrors?.report({
        surface: ZLinkDispatchErrorSurface.SpotRoute,
        messageKind,
        reason: ZLinkDispatchErrorReason.HandlerMissing,
        action,
        packetName: envelope.messageName,
        channelName: envelope.channelName,
        correlationId: envelope.correlationId ?? undefined
      });
      if (replyable) {
        submitRouteReply(
          appendRouteReplyParts(
            received.reply(),
            encodeChannelErrorReplyParts(
              envelope,
              `SPOT route handler not found: ${envelope.messageName}`,
              FRAMEWORK_ORIGIN_REPLY_METADATA
            )
          )
        );
      }
      return;
    }
    const inboundFlow = createInboundFlow(
      undefined,
      undefined,
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true,
      undefined
    );
    const deadline =
      envelope.kind === ZLinkChannelMessageKind.Request
        ? heldRequestDeadline(envelope.deadline, receivedAt)
        : undefined;
    const failure: { expiry?: ReturnType<typeof createInternalFrameworkException> } = {};
    let reply: ReturnType<typeof encodeChannelReplyParts> | undefined;
    try {
      await runWithFlow(inboundFlow, () =>
        this.options.serial.execute(async () => {
          if (expiredWhileHeld(deadline, this.options.admission)) {
            failure.expiry = createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
              'Spot request expired while execution was paused.'
            );
            throw failure.expiry;
          }
          const spot = this.options.getTarget();
          for (const [index, registration] of registrations.entries()) {
            validateJsonDecodeType(resolveMessageTypeForDecode(registration.messageType));
            const handler = await resolveLifecycleHandler(
              spot,
              registration.handlerType as Type<
                | ZLinkSpotPacketHandler<ZLinkSpot, unknown>
                | ZLinkSpotRequestHandler<ZLinkSpot, unknown, unknown>
              >,
              this.options.providerResolver
            );
            const handlerContext = {
              channelName: envelope.channelName,
              packetName: envelope.messageName,
              metadata: zlinkMessageMetadata(envelope.metadata),
              correlationId: envelope.correlationId ?? undefined,
              receivedAt
            };
            releaseApplicationJobPermitBeforeHandler();
            await runSpotHandlerWithDeferredJoins(
              spot,
              () => handler.handle(spot, envelope.payload, handlerContext),
              (response) => {
                if (replyable && index === registrations.length - 1) {
                  reply = encodeChannelReplyParts(envelope, response, this.channelCodecs());
                }
              },
              () => {
                if (reply !== undefined) {
                  submitRouteReply(appendRouteReplyParts(received.reply(), reply));
                }
              }
            );
          }
        })
      );
    } catch (error) {
      reportSpotPacketFailure(
        this.options.dispatchErrors,
        {
          surface: ZLinkDispatchErrorSurface.SpotRoute,
          messageKind,
          action,
          packetName: envelope.messageName,
          channelName: envelope.channelName,
          correlationId: envelope.correlationId ?? undefined,
          spotId: this.options.nativeSpotId,
          sourceRid: received.routingId === null ? undefined : String(received.routingId),
          flowId: inboundFlow?.flowId,
          flowOrigin: inboundFlow?.flowOrigin
        },
        error
      );
      if (reply !== undefined) throw error;
      if (replyable) {
        submitRouteReply(
          appendRouteReplyParts(
            received.reply(),
            encodeChannelErrorReplyParts(
              envelope,
              error,
              failure.expiry !== undefined && error === failure.expiry
                ? FRAMEWORK_ORIGIN_REPLY_METADATA
                : undefined
            )
          )
        );
        return;
      }
      throw error;
    }
  }

  private channelCodecs(): ZLinkChannelEnvelopeCodecRegistry | undefined {
    return this.options.messageSerializers === undefined
      ? undefined
      : { serializers: this.options.messageSerializers };
  }
}

function decodeSpotDirectEnvelope(parts: readonly Message[]): ZLinkSpotDirectEnvelope | undefined {
  if (parts.length !== 1) {
    return undefined;
  }
  try {
    const decoded = JSON.parse(parts[0].data().toString()) as {
      readonly marker?: unknown;
      readonly deadline?: unknown;
      readonly kind?: unknown;
      readonly channelName?: unknown;
      readonly packetName?: unknown;
      readonly correlationId?: unknown;
      readonly payload?: unknown;
      readonly metadata?: unknown;
    };
    if (
      decoded.marker !== SPOT_DIRECT_ENVELOPE ||
      (decoded.kind !== ZLinkChannelMessageKind.Request &&
        decoded.kind !== ZLinkChannelMessageKind.Command) ||
      typeof decoded.channelName !== 'string'
    ) {
      return undefined;
    }
    const correlationId = typeof decoded.correlationId === 'string' ? decoded.correlationId : null;
    if (
      decoded.kind === ZLinkChannelMessageKind.Request &&
      (correlationId === null || !isValidChannelCorrelationId(correlationId))
    ) {
      return undefined;
    }
    const metadata = decoded.metadata ?? {};
    if (
      typeof metadata !== 'object' ||
      Array.isArray(metadata) ||
      !Object.values(metadata).every((value) => typeof value === 'string')
    ) {
      return undefined;
    }
    return {
      kind: decoded.kind,
      channelName: decoded.channelName,
      messageName: typeof decoded.packetName === 'string' ? decoded.packetName : '',
      contentType: ZlinkStreamContentType.Json,
      correlationId,
      deadline: typeof decoded.deadline === 'string' ? decoded.deadline : null,
      topic: null,
      payload: decoded.payload,
      metadata: metadata as Readonly<Record<string, string>>
    };
  } catch {
    return undefined;
  }
}
