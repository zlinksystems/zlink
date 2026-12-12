import type { ZLinkBackendReceived as BackendReceived } from '../backend/runtime-values';
import type { ZLinkChannelEnvelopeCodecRegistry } from '../channels/channel-envelope';
import {
  decodeRemoteBoundSessionError,
  decodeRemoteBoundSessionResponse
} from './spot-remote-route-codec';
import { hasReplyToken, submitRouteReply } from './spot-route-replies';
import type { ZLinkActorResponseOptions } from './spot-actor-packet-dispatch';
import type { ZLinkDispatchErrorReporter } from '../channels';

interface ZLinkSpotRoutedBoundSessionDispatchOptions {
  readonly channelCodecs: () => ZLinkChannelEnvelopeCodecRegistry | undefined;
  readonly routedBoundSessionResponseReceiver?: (
    actorId: string,
    packetName: string,
    requestSeq: bigint,
    message: unknown,
    replyOptions: ZLinkActorResponseOptions,
    actorPacketTarget?: unknown,
    signal?: AbortSignal
  ) => Promise<void>;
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
    const boundSessionResponse = decodeRemoteBoundSessionResponse(
      received.parts,
      this.options.channelCodecs(),
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true
    );
    if (boundSessionResponse !== undefined) {
      await this.options.routedBoundSessionResponseReceiver?.(
        boundSessionResponse.actorId,
        boundSessionResponse.packetName,
        boundSessionResponse.requestSeq,
        boundSessionResponse.message,
        {
          metadata: boundSessionResponse.metadata,
          compressPayload: boundSessionResponse.compressPayload
        },
        boundSessionResponse.actorPacketTarget
      );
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
