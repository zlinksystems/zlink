import {
  isZLinkMessage,
  type Type,
  type ZLinkMessageSerializer,
  type ZLinkSpot,
  type ZLinkSpotPacketHandler,
  type ZLinkSpotRequestHandler,
  zlinkMessageMetadata
} from '../../contracts';

import { readZLinkMessageDeclaredType } from '../../contracts/Common/ZLinkMessage';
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
  ZLINK_REMOTE_ACTOR_PACKET_RELAY_PACKET,
  ZLINK_REMOTE_BOUND_SESSION_ERROR_PACKET,
  ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET,
  ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET
} from '../actors';
import type { ZLinkApplicationWorkClaim } from '../admission';
import { releaseApplicationJobPermitBeforeHandler } from '../application-jobs/application-job-queue-scope';
import { ZLinkBufferMessage as RuntimeMessage } from '../backend/runtime-message';
import type { ZLinkBackendReceived as BackendReceived } from '../backend/runtime-values';
import type { ZLinkDispatchErrorReporter } from '../channels';
import {
  decodeChannelEnvelope,
  decodeChannelPayload,
  encodeChannelErrorReplyParts,
  encodeChannelReplyParts,
  ZLINK_FRAMEWORK_ORIGIN_METADATA_KEY,
  ZLINK_FRAMEWORK_ORIGIN_METADATA_VALUE,
  ZLinkChannelMessageKind,
  type ZLinkChannelEnvelopeCodecRegistry
} from '../channels/channel-envelope';
import { SPOT_DIRECT_ENVELOPE } from '../channels/spot-direct-envelope';
import { createInboundFlow, runWithFlow } from '../diagnostics/flow-context';
import { zlinkMetadataByteLength, zlinkSerialWorkOptions } from '../execution/serial-work-size';
import { resolveLifecycleHandler } from '../handlers/handler-instance-scope';
import { selectSerializerWithContentType } from '../messaging/payload-codec';
import { FRAMEWORK_PROTOBUF_CONTENT_TYPE } from '../messaging/protobuf-payload-codec';
import type { ZLinkSpotHandlerRegistration } from './spot-handler-registry';
import { resolveMessageTypeForDecode } from '../../contracts/Common/HandlerMessageType';
import { REMOTE_ACTOR_JOIN_PACKET } from './spot-remote-codec';
import { appendRouteReplyParts, hasReplyToken, submitRouteReply } from './spot-route-replies';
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
  readonly claimApplicationWork?: () => ZLinkApplicationWorkClaim;
}

/** D5: reply metadata attached only to framework-self-generated errors. */
const FRAMEWORK_ORIGIN_REPLY_METADATA: Readonly<Record<string, string>> = Object.freeze({
  [ZLINK_FRAMEWORK_ORIGIN_METADATA_KEY]: ZLINK_FRAMEWORK_ORIGIN_METADATA_VALUE
});

interface ZLinkSpotDirectEnvelope {
  readonly kind: ZLinkChannelMessageKind.Request | ZLinkChannelMessageKind.Command;
  readonly channelName: string;
  readonly packetName?: string;
  readonly correlationId?: string;
  readonly payload: unknown;
  readonly metadata: Readonly<Record<string, string>>;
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
      envelope.packetName === ZLINK_REMOTE_ACTOR_PACKET_RELAY_PACKET ||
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
    try {
      let response: unknown;
      const applicationClaim = this.options.claimApplicationWork?.();
      try {
        await runWithFlow(inboundFlow, () =>
          this.options.serial.execute(
            async () => {
              const spot = this.options.getTarget();
              // Keep the wire payload raw until this Spot has acquired its
              // execution authority. A rejected or superseded work item must not
              // pay the deserialization cost.
              const payload = decodeChannelPayload(
                envelope,
                this.channelCodecs(),
                resolveMessageTypeForDecode(registrations[0]?.messageType)
              );
              for (const registration of registrations) {
                const handler = await resolveLifecycleHandler(
                  spot,
                  registration.handlerType as Type<
                    | ZLinkSpotPacketHandler<ZLinkSpot, unknown>
                    | ZLinkSpotRequestHandler<ZLinkSpot, unknown, unknown>
                  >,
                  this.options.providerResolver
                );
                releaseApplicationJobPermitBeforeHandler();
                response = await handler.handle(spot, payload, context);
              }
            },
            zlinkSerialWorkOptions(
              envelope.payload.byteLength,
              zlinkMetadataByteLength(envelope.header.metadata)
            )
          )
        );
      } finally {
        applicationClaim?.close();
      }
      if (replyable) {
        submitRouteReply(
          appendRouteReplyParts(
            received.reply(),
            encodeChannelReplyParts(envelope.header, response)
          )
        );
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
      if (replyable) {
        // D5: only a decode failure created by the framework's own payload
        // decoding carries the framework-origin marker; application handler
        // failures never do.
        submitRouteReply(
          appendRouteReplyParts(
            received.reply(),
            encodeChannelErrorReplyParts(
              envelope.header,
              error,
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
    const registrations = this.options.packetHandlers.get(envelope.packetName ?? '');
    if (registrations === undefined || registrations.length === 0) {
      this.options.dispatchErrors?.report({
        surface: ZLinkDispatchErrorSurface.SpotRoute,
        messageKind,
        reason: ZLinkDispatchErrorReason.HandlerMissing,
        action,
        packetName: envelope.packetName,
        channelName: envelope.channelName
      });
      if (replyable) {
        submitRouteReply(
          received
            .reply()
            .message(
              encodeSpotDirectReply(
                false,
                undefined,
                `SPOT route handler not found: ${envelope.packetName}`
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
    try {
      let response: unknown;
      await runWithFlow(inboundFlow, () =>
        this.options.serial.execute(
          async () => {
            const spot = this.options.getTarget();
            for (const registration of registrations) {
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
                packetName: envelope.packetName!,
                metadata: zlinkMessageMetadata(envelope.metadata),
                correlationId: envelope.correlationId,
                receivedAt
              };
              releaseApplicationJobPermitBeforeHandler();
              response = await handler.handle(spot, envelope.payload, handlerContext);
            }
          },
          zlinkSerialWorkOptions(
            received.parts[0]?.size() ?? 0,
            zlinkMetadataByteLength(envelope.metadata)
          )
        )
      );
      if (replyable) {
        const codecs = this.channelCodecs();
        const declaredType = isZLinkMessage(response)
          ? readZLinkMessageDeclaredType(response)
          : undefined;
        const codec = selectSerializerWithContentType(response, codecs, declaredType);
        if (
          envelope.correlationId !== undefined &&
          codec?.contentType === FRAMEWORK_PROTOBUF_CONTENT_TYPE
        ) {
          submitRouteReply(
            appendRouteReplyParts(
              received.reply(),
              encodeChannelReplyParts(
                {
                  kind: envelope.kind,
                  channelName: envelope.channelName,
                  messageName: envelope.packetName!,
                  contentType: ZlinkStreamContentType.Json,
                  correlationId: envelope.correlationId,
                  deadline: null,
                  topic: null,
                  metadata: envelope.metadata
                },
                response,
                codecs
              )
            )
          );
        } else {
          submitRouteReply(received.reply().message(encodeSpotDirectReply(true, response)));
        }
      }
    } catch (error) {
      reportSpotPacketFailure(
        this.options.dispatchErrors,
        {
          surface: ZLinkDispatchErrorSurface.SpotRoute,
          messageKind,
          action,
          packetName: envelope.packetName,
          channelName: envelope.channelName,
          spotId: this.options.nativeSpotId,
          sourceRid: received.routingId === null ? undefined : String(received.routingId),
          flowId: inboundFlow?.flowId,
          flowOrigin: inboundFlow?.flowOrigin
        },
        error
      );
      if (replyable) {
        submitRouteReply(
          received
            .reply()
            .message(
              encodeSpotDirectReply(
                false,
                undefined,
                error instanceof Error ? error.message : String(error)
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
      packetName: typeof decoded.packetName === 'string' ? decoded.packetName : undefined,
      correlationId: typeof decoded.correlationId === 'string' ? decoded.correlationId : undefined,
      payload: decoded.payload,
      metadata: metadata as Readonly<Record<string, string>>
    };
  } catch {
    return undefined;
  }
}

function encodeSpotDirectReply(ok: boolean, response?: unknown, error?: string): Message {
  return RuntimeMessage.fromOwned(
    Buffer.from(
      JSON.stringify({
        marker: SPOT_DIRECT_ENVELOPE,
        ok,
        response,
        error
      })
    )
  );
}
