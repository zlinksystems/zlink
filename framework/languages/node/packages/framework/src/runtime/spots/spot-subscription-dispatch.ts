import { runSpotHandlerWithDeferredJoins } from '../actors/actor-join-deferred-scope';
import {
  projectServiceMetadata,
  type ServiceMetadataWire
} from '../foundation/service-metadata-codec';
import type {
  RoutingId,
  Type,
  ZLinkMessageSerializer,
  ZLinkSpot,
  ZLinkSpotSubscriptionHandler
} from '../../contracts';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import { ZLinkFrameworkException } from '../../contracts';
import {
  ZLinkRuntimeDispatchErrorAction as ZLinkDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason as ZLinkDispatchErrorReason,
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkBackendSpot, ZLinkBackendTopicMessage } from '../backend/contracts';
import type { ZLinkDispatchErrorReporter } from '../channels';
import {
  decodeChannelEnvelope,
  decodeChannelPayload,
  ZLinkChannelMessageKind,
  type ZLinkChannelEnvelopeCodecRegistry
} from '../channels/channel-envelope';
import { createInboundFlow, runWithFlow } from '../diagnostics/flow-context';
import { resolveLifecycleHandler } from '../handlers/handler-instance-scope';
import type { ZLinkSpotHandlerRegistration } from './spot-handler-registry';
import { resolveMessageTypeForDecode } from '../../contracts/Common/HandlerMessageType';
import { ZLINK_RECV_DONT_WAIT } from './spot-native-flags';
import type {
  ServiceSpotPublishTurn,
  ServiceSpotTargetAdmission
} from '../foundation/service-stateful-runtime';
import type { ZLinkSpotSerialTurnExecutor } from './spot-serial-turn-executor';
import {
  ZLinkFrameworkInternalErrorKind,
  internalFrameworkErrorKind
} from '../framework-errors-internal';

interface ZLinkSpotSubscriptionDispatchOptions {
  readonly nativeSpot: ZLinkBackendSpot;
  readonly createTopicMessage: () => ZLinkBackendTopicMessage;
  readonly serial: ZLinkSpotSerialTurnExecutor;
  readonly getTarget: () => ZLinkSpot;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly providerResolver?: ZLinkProviderResolver;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
  readonly waitIdle: () => Promise<void>;
}

export class ZLinkSpotSubscriptionDispatch {
  private draining = false;
  private redrainRequested = false;
  private readonly handlers = new Map<string, ZLinkSpotHandlerRegistration[]>();

  constructor(private readonly options: ZLinkSpotSubscriptionDispatchOptions) {}

  private channelCodecs(): ZLinkChannelEnvelopeCodecRegistry | undefined {
    return this.options.messageSerializers === undefined
      ? undefined
      : { serializers: this.options.messageSerializers };
  }

  configure(registrations: readonly ZLinkSpotHandlerRegistration[]): void {
    for (const registration of registrations) {
      if (
        registration.kind !== 'subscribe' ||
        registration.channelName === undefined ||
        registration.topic === undefined
      ) {
        continue;
      }
      const key = subscriptionKey(registration.channelName, registration.topic);
      const existing = this.handlers.get(key) ?? [];
      existing.push(registration);
      this.handlers.set(key, existing);
    }
  }

  /** From here the mesh matches this Spot to the topics its handlers subscribe to. */
  open(): void {
    for (const key of this.handlers.keys())
      this.options.nativeSpot.setSubscription(...subscriptionOf(key));
  }

  close(): void {
    for (const key of this.handlers.keys())
      this.options.nativeSpot.unsetSubscription(...subscriptionOf(key));
  }

  async drain(): Promise<void> {
    if (this.draining) {
      this.redrainRequested = true;
      return;
    }
    this.draining = true;
    try {
      do {
        this.redrainRequested = false;
        await this.drainAvailable();
      } while (this.redrainWasRequested());
    } finally {
      this.draining = false;
    }
  }

  private redrainWasRequested(): boolean {
    return this.redrainRequested;
  }

  async dispatchRecord(
    topic: string,
    parts: readonly Message[],
    sourceRid: RoutingId | null,
    applicationMetadata?: ServiceMetadataWire | null,
    relocationAdmission?: ServiceSpotTargetAdmission,
    turn?: ServiceSpotPublishTurn
  ): Promise<void> {
    await this.dispatch({
      topic,
      parts,
      routingId: sourceRid,
      applicationMetadata,
      relocationAdmission,
      turn
    });
  }

  private async drainAvailable(): Promise<void> {
    let message = this.options.createTopicMessage();
    try {
      for (;;) {
        if (!this.options.nativeSpot.subscribe(message, ZLINK_RECV_DONT_WAIT)) {
          message.close();
          await this.options.waitIdle();
          return;
        }
        try {
          await this.dispatch(message);
        } finally {
          message.close();
        }
        message = this.options.createTopicMessage();
      }
    } finally {
      message.close();
    }
  }

  private async dispatch(message: {
    readonly topic: string;
    readonly parts: readonly Message[];
    readonly applicationMetadata?: ServiceMetadataWire | null;
    readonly routingId: RoutingId | unknown | null;
    readonly relocationAdmission?: ServiceSpotTargetAdmission;
    readonly turn?: ServiceSpotPublishTurn;
  }): Promise<void> {
    const receivedAt = new Date();
    let envelope: ReturnType<typeof decodeChannelEnvelope> | undefined;
    let decodeError: unknown;
    if (message.parts.length === 2) {
      try {
        envelope = decodeChannelEnvelope(
          message.parts,
          undefined,
          this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true
        );
      } catch (error) {
        decodeError = error;
      }
    }
    if (envelope === undefined) {
      this.options.dispatchErrors?.report({
        surface: ZLinkDispatchErrorSurface.SpotSubscription,
        messageKind: ZLinkDispatchMessageKind.Send,
        reason: ZLinkDispatchErrorReason.InvalidFrame,
        action: ZLinkDispatchErrorAction.Drop,
        topic: message.topic,
        sourceRid: message.routingId === null ? undefined : String(message.routingId),
        error: decodeError
      });
      return;
    }
    if (envelope.header.kind !== ZLinkChannelMessageKind.Publish) {
      this.options.dispatchErrors?.report({
        surface: ZLinkDispatchErrorSurface.SpotSubscription,
        messageKind: ZLinkDispatchMessageKind.Send,
        reason: ZLinkDispatchErrorReason.InvalidFrame,
        action: ZLinkDispatchErrorAction.Drop,
        packetName: envelope.packetName,
        channelName: envelope.header.channelName,
        topic: message.topic,
        sourceRid: message.routingId === null ? undefined : String(message.routingId),
        correlationId: envelope.header.correlationId ?? undefined
      });
      return;
    }
    const registrations = this.handlers.get(
      subscriptionKey(envelope.header.channelName, message.topic)
    );
    if (registrations === undefined || registrations.length === 0) {
      this.options.dispatchErrors?.report({
        surface: ZLinkDispatchErrorSurface.SpotSubscription,
        messageKind: ZLinkDispatchMessageKind.Send,
        reason: ZLinkDispatchErrorReason.HandlerMissing,
        action: ZLinkDispatchErrorAction.Drop,
        packetName: envelope.packetName,
        channelName: envelope.header.channelName,
        topic: message.topic,
        sourceRid: message.routingId === null ? undefined : String(message.routingId),
        correlationId: envelope.header.correlationId ?? undefined
      });
      return;
    }
    const metadata = projectServiceMetadata(message.applicationMetadata);
    const spot = this.options.getTarget();
    const subSource = message.routingId === null ? undefined : String(message.routingId);
    const inboundFlow = createInboundFlow(
      envelope.header.flowId,
      envelope.header.flowOrigin,
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true,
      undefined
    );
    const { serial } = this.options;
    const { relocationAdmission, turn } = message;
    try {
      // A relocation that sealed the Spot carries this publish.
      if (turn?.pending === false) return;
      const runHandlers = () =>
        runWithFlow(inboundFlow, async () => {
          if (turn?.take() === false) return;
          // Payload deserialization belongs to the Spot serial turn. Queue
          // admission and execution authority therefore precede this work.
          for (const registration of registrations) {
            const event = decodeChannelPayload(
              envelope,
              this.channelCodecs(),
              resolveMessageTypeForDecode(registration.messageType)
            );
            const handler = await resolveLifecycleHandler(
              spot,
              registration.handlerType as Type<ZLinkSpotSubscriptionHandler<ZLinkSpot, unknown>>,
              this.options.providerResolver
            );
            try {
              await runSpotHandlerWithDeferredJoins(spot, () =>
                handler.handle(spot, event, {
                  channelName: envelope.header.channelName,
                  contentType: envelope.header.contentType,
                  packetName: envelope.packetName!,
                  topic: message.topic,
                  source: subSource,
                  metadata,
                  correlationId: envelope.header.correlationId ?? undefined,
                  receivedAt
                })
              );
            } catch (error) {
              this.options.dispatchErrors?.report({
                surface: ZLinkDispatchErrorSurface.SpotSubscription,
                messageKind: ZLinkDispatchMessageKind.Send,
                reason: ZLinkDispatchErrorReason.HandlerException,
                action: ZLinkDispatchErrorAction.Drop,
                packetName: envelope.packetName,
                channelName: envelope.header.channelName,
                topic: message.topic,
                sourceRid: message.routingId === null ? undefined : String(message.routingId),
                correlationId: envelope.header.correlationId ?? undefined,
                error
              });
              throw error;
            }
          }
        });
      await (relocationAdmission === undefined
        ? serial.post(runHandlers)
        : serial.executeRelocationRequest(runHandlers, undefined, relocationAdmission));
    } catch (error) {
      if (
        error instanceof ZLinkFrameworkException &&
        internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.PayloadDecodeFailed
      ) {
        this.options.dispatchErrors?.report({
          surface: ZLinkDispatchErrorSurface.SpotSubscription,
          messageKind: ZLinkDispatchMessageKind.Send,
          reason: ZLinkDispatchErrorReason.PayloadDecodeFailed,
          action: ZLinkDispatchErrorAction.Drop,
          packetName: envelope.packetName,
          channelName: envelope.header.channelName,
          topic: message.topic,
          sourceRid: message.routingId === null ? undefined : String(message.routingId),
          correlationId: envelope.header.correlationId ?? undefined,
          error
        });
      }
      throw error;
    }
  }
}

function subscriptionKey(channelName: string, topic: string): string {
  return `${channelName}\u0000${topic}`;
}

function subscriptionOf(key: string): [channelName: string, topic: string] {
  const separator = key.indexOf('\u0000');
  return [key.slice(0, separator), key.slice(separator + 1)];
}
