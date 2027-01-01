import { RequestRuntime } from '../foundation/request-runtime';
import type { PendingOperation, OperationObserver } from '../foundation/operation-registry';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkBackendSpot } from '../backend/contracts';
import type { ZLinkSpotRouteTarget } from '../spots/spot-routing-internal';
import { throwIfAborted } from '../abort';
import {
  closeMessages,
  decodeChannelReply,
  ZLinkChannelMessageKind,
  type ZLinkChannelEnvelopeCodecRegistry
} from './channel-envelope';
import type { ZLinkDispatchErrorReporter } from './dispatch-error-reporter';
import { encodeSpotDirectEnvelope } from './spot-direct-envelope';
import { reportSpotEncodeFailure } from './spot-encode-failure';

export class ZLinkSourceSpotRouter {
  constructor(
    private readonly defaultRequestTimeoutMs: number,
    private readonly requests = new RequestRuntime(),
    private readonly dispatchErrors?: () => ZLinkDispatchErrorReporter
  ) {}

  request<TReply>(
    sourceSpot: ZLinkBackendSpot,
    target: ZLinkSpotRouteTarget,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    onAdmitted?: () => void,
    existing?: PendingOperation<unknown>,
    destination?: OperationObserver<unknown, unknown>,
    codecs?: ZLinkChannelEnvelopeCodecRegistry
  ): Promise<TReply> {
    let parts: readonly Message[];
    const operation = this.requests.begin(
      timeoutMs ?? this.defaultRequestTimeoutMs,
      signal,
      existing
    );
    return this.requests.run<TReply>(
      operation,
      (receiver) => {
        throwIfAborted(signal);
        parts = this.encode(
          ZLinkChannelMessageKind.Request,
          target,
          packetName,
          request,
          undefined,
          codecs,
          operation.deadlineMs === undefined
            ? Date.now() + (timeoutMs ?? this.defaultRequestTimeoutMs)
            : Date.now() + Math.max(0, Math.ceil(operation.deadlineMs - performance.now()))
        );
        sourceSpot.requestToSpot(
          target.targetNodeRid,
          target.spotId,
          parts,
          timeoutMs ?? this.defaultRequestTimeoutMs,
          onAdmitted,
          operation,
          receiver
        );
      },
      (value) => {
        const replyParts = value as readonly Message[];
        try {
          return decodeChannelReply<TReply>(replyParts, codecs, operation.replyType);
        } finally {
          closeMessages(replyParts);
          closeMessages(parts);
        }
      },
      (error) => error,
      destination
    );
  }
  async send(
    sourceSpot: ZLinkBackendSpot,
    target: ZLinkSpotRouteTarget,
    packetName: string | undefined,
    message: unknown,
    metadata?: ReadonlyMap<string, string>,
    codecs?: ZLinkChannelEnvelopeCodecRegistry
  ): Promise<void> {
    const parts = this.encode(
      ZLinkChannelMessageKind.Command,
      target,
      packetName,
      message,
      metadata,
      codecs
    );
    try {
      await sourceSpot.sendToSpot(target.targetNodeRid, target.spotId, parts);
    } finally {
      closeMessages(parts);
    }
  }

  private encode(
    kind: ZLinkChannelMessageKind.Request | ZLinkChannelMessageKind.Command,
    target: ZLinkSpotRouteTarget,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string> | undefined,
    codecs: ZLinkChannelEnvelopeCodecRegistry | undefined,
    deadlineUnixMs?: number
  ): readonly Message[] {
    try {
      return encodeSpotDirectEnvelope(
        kind,
        target.routerChannelId,
        packetName,
        message,
        metadata,
        codecs,
        deadlineUnixMs
      ) as readonly Message[];
    } catch (error) {
      reportSpotEncodeFailure(this.dispatchErrors?.(), error, kind, target, packetName, message);
      throw error;
    }
  }

  async requestRaw(
    sourceSpot: ZLinkBackendSpot,
    target: ZLinkSpotRouteTarget,
    request: Message,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    onAdmitted?: () => void,
    existing?: PendingOperation<unknown>
  ): Promise<readonly Message[]> {
    const operation = this.requests.begin(
      timeoutMs ?? this.defaultRequestTimeoutMs,
      signal,
      existing
    );
    return this.requests.run<readonly Message[]>(
      operation,
      (receiver) => {
        throwIfAborted(signal);
        sourceSpot.requestToSpot(
          target.targetNodeRid,
          target.spotId,
          request,
          timeoutMs ?? this.defaultRequestTimeoutMs,
          onAdmitted,
          operation,
          receiver
        );
      },
      (value) => {
        const replyParts = value as readonly Message[];
        if (!operation.isPending()) closeMessages(replyParts);
        return replyParts;
      },
      (error) => error
    );
  }
}
