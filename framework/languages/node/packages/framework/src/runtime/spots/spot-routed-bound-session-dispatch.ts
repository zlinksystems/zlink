import type { ZLinkBackendReceived as BackendReceived } from '../backend/runtime-values';
import type { ActorRef } from '../../contracts';
import type { ZLinkChannelEnvelopeCodecRegistry } from '../channels/channel-envelope';
import {
  decodeRemoteBoundSessionError,
  decodeRemoteBoundSessionResponse,
  decodeRemoteBoundSessionSend
} from './spot-remote-route-codec';
import { hasReplyToken, submitRoutePayloadReply, submitRouteReply } from './spot-route-replies';
import type { ZLinkSpotBoundSessionRuntime } from './spot-runtime-ports';
import { createInboundFlow, runWithFlow } from '../diagnostics/flow-context';
import type { ZLinkDispatchErrorReporter } from '../channels';

interface ZLinkSpotRoutedBoundSessionDispatchOptions {
  readonly channelCodecs: () => ZLinkChannelEnvelopeCodecRegistry | undefined;
  readonly routedBoundSessionReceiver?: (
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    actorRef?: ActorRef,
    actorPacketTarget?: unknown,
    signal?: AbortSignal
  ) => Promise<void>;
  readonly routedBoundSessionResponseReceiver?: ZLinkSpotBoundSessionRuntime['receiveRoutedBoundSessionResponse'];
  readonly routedBoundSessionErrorReceiver?: (
    actorId: string,
    packetName: string,
    requestSeq: bigint,
    error: unknown,
    metadata: ReadonlyMap<string, string>,
    actorPacketTarget?: unknown,
    signal?: AbortSignal
  ) => Promise<void>;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
}

export class ZLinkSpotRoutedBoundSessionDispatch {
  constructor(private readonly options: ZLinkSpotRoutedBoundSessionDispatchOptions) {}

  async dispatch(received: BackendReceived): Promise<boolean> {
    const boundSessionSend = decodeRemoteBoundSessionSend(
      received.parts,
      this.options.channelCodecs(),
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true
    );
    if (boundSessionSend !== undefined) {
      await runWithFlow(
        createInboundFlow(
          boundSessionSend.flowId ?? boundSessionSend.envelope?.header.flowId,
          boundSessionSend.flowOrigin ?? boundSessionSend.envelope?.header.flowOrigin,
          this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true,
          undefined
        ),
        () =>
          this.options.routedBoundSessionReceiver?.(
            boundSessionSend.actorId,
            boundSessionSend.message,
            boundSessionSend.packetName,
            boundSessionSend.metadata,
            boundSessionSend.actorRef,
            boundSessionSend.actorPacketTarget
          )
      );
      if (hasReplyToken(received.replyToken)) {
        submitRoutePayloadReply(received, boundSessionSend.envelope, { ok: true });
      }
      return true;
    }

    const boundSessionResponse = decodeRemoteBoundSessionResponse(
      received.parts,
      this.options.channelCodecs(),
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true
    );
    if (boundSessionResponse !== undefined) {
      await this.options.routedBoundSessionResponseReceiver?.(boundSessionResponse);
      this.replyOk(received);
      return true;
    }

    const boundSessionError = decodeRemoteBoundSessionError(
      received.parts,
      this.options.channelCodecs(),
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true
    );
    if (boundSessionError !== undefined) {
      await this.options.routedBoundSessionErrorReceiver?.(
        boundSessionError.actorId,
        boundSessionError.packetName,
        boundSessionError.requestSeq,
        boundSessionError.error,
        boundSessionError.metadata,
        boundSessionError.actorPacketTarget
      );
      this.replyOk(received);
      return true;
    }

    return false;
  }

  private replyOk(received: BackendReceived): void {
    if (!hasReplyToken(received.replyToken)) {
      return;
    }
    submitRouteReply(received.reply().message(Buffer.from(JSON.stringify({ ok: true }))));
  }
}
