import {
  ZlinkStreamCodec,
  ZlinkStreamErrorCode,
  ZlinkStreamMessageKind,
  ZlinkStreamMetadata,
  ZlinkStreamMetadataMap
} from '../../Contracts';
import { ZlinkStreamHeaderFlags } from '../../Contracts/ZlinkStreamEnums';
import { decodeStreamWireHeader, encodeStreamWireHeader } from '@zlink-systems/stream-wire';
import { connectorError } from '../ZlinkStreamSupport';
import { validateName } from './ZlinkStreamPacketNameValidator';
import { ZlinkStreamMetadataCodec } from './ZlinkStreamMetadataCodec';
import {
  ADMISSION_ENQUEUE,
  ADMISSION_POSITION,
  ADMISSION_TICKET
} from './ZlinkStreamAdmissionQueue';

export interface ZlinkStreamHeader {
  readonly kind: ZlinkStreamMessageKind;
  readonly codec: ZlinkStreamCodec;
  readonly flags: ZlinkStreamHeaderFlags;
  readonly requestSeq?: bigint;
  readonly name: string;
  readonly metadata: ZlinkStreamMetadata;
  readonly correlationId?: string;
  readonly actorSlot?: number;
  /** `Unreliable` (kind 6) only. */
  readonly channel?: number;
  readonly bindingGeneration?: number;
}

export class ZlinkStreamHeaderCodec {
  static encodeRetryHeader(firstRequestHeader: Uint8Array, requestSeq: bigint): Uint8Array {
    const header = firstRequestHeader.slice();
    // The Request sequence follows the one-byte marker, kind, codec and flags (§4.2).
    // Retain the encoded metadata and packet name byte for byte.
    new DataView(header.buffer).setBigUint64(4, requestSeq);
    return header;
  }

  static encode(header: ZlinkStreamHeader): Uint8Array {
    const reply = isReplyKind(header.kind);
    if (!reply) {
      validateName(
        header.name,
        header.kind === ZlinkStreamMessageKind.Control ||
          (header.kind === ZlinkStreamMessageKind.Request && header.name === ADMISSION_ENQUEUE)
      );
    }
    validateEncodeFlags(header.flags);
    validateHeaderSemantics(header);
    ZlinkStreamMetadataCodec.size(header.metadata);
    try {
      return encodeStreamWireHeader({
        kind: header.kind,
        codec: header.codec,
        flags: header.flags,
        requestSeq: header.requestSeq,
        name: header.name,
        metadata: header.metadata.values,
        correlationId: header.correlationId,
        actorSlot: header.actorSlot,
        channel: header.channel,
        bindingGeneration: header.bindingGeneration
      });
    } catch (cause) {
      throw connectorError(
        ZlinkStreamErrorCode.ValidationFailed,
        streamWireErrorMessage(cause),
        cause
      );
    }
  }

  static decode(header: Uint8Array): ZlinkStreamHeader {
    let decoded: ZlinkStreamHeader;
    try {
      const wire = decodeStreamWireHeader(header, undefined, false);
      const metadata =
        wire.metadata.size === 0
          ? ZlinkStreamMetadataMap.empty
          : ZlinkStreamMetadataMap.from(wire.metadata);
      decoded = {
        kind: wire.kind as ZlinkStreamMessageKind,
        codec: wire.codec as ZlinkStreamCodec,
        flags: wire.flags as ZlinkStreamHeaderFlags,
        requestSeq: wire.requestSeq,
        name: wire.name,
        metadata,
        correlationId: wire.correlationId,
        actorSlot: wire.actorSlot,
        channel: wire.channel,
        bindingGeneration: wire.bindingGeneration
      };
      if (!isReplyKind(decoded.kind)) {
        validateName(
          decoded.name,
          decoded.kind === ZlinkStreamMessageKind.Control ||
            decoded.kind === ZlinkStreamMessageKind.Unreliable ||
            (decoded.kind === ZlinkStreamMessageKind.Send &&
              (decoded.name === ADMISSION_POSITION || decoded.name === ADMISSION_TICKET))
        );
      }
      validateHeaderSemantics(decoded);
    } catch (cause) {
      throw connectorError(
        ZlinkStreamErrorCode.FrameDecodeFailed,
        streamWireErrorMessage(cause),
        cause
      );
    }
    return decoded;
  }
}

function isReplyKind(kind: ZlinkStreamMessageKind): boolean {
  return kind === ZlinkStreamMessageKind.Response || kind === ZlinkStreamMessageKind.Error;
}

function streamWireErrorMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : 'Stream header is invalid.';
}

export function buildHeader(
  kind: ZlinkStreamMessageKind,
  name: string,
  codec: ZlinkStreamCodec,
  metadata: ZlinkStreamMetadata,
  compress: boolean,
  requestSeq: bigint | undefined,
  correlationId?: string,
  actorSlot?: number,
  unreliable?: ZlinkStreamUnreliableFields
): ZlinkStreamHeader {
  let flags = ZlinkStreamHeaderFlags.None;
  if (requestSeq !== undefined) {
    flags |= ZlinkStreamHeaderFlags.HasRequestSeq;
  }
  if (metadata.count > 0) {
    flags |= ZlinkStreamHeaderFlags.HasMetadata;
  }
  if (compress) {
    flags |= ZlinkStreamHeaderFlags.PayloadCompressed;
  }
  if (correlationId !== undefined && correlationId.length > 0) {
    flags |= ZlinkStreamHeaderFlags.HasCorrelationId;
  }
  if (actorSlot !== undefined) flags |= ZlinkStreamHeaderFlags.HasActorSlot;
  return {
    kind,
    codec,
    flags,
    requestSeq,
    name,
    metadata,
    correlationId,
    actorSlot,
    channel: unreliable?.channel,
    bindingGeneration: unreliable?.bindingGeneration
  };
}

/** Channel and binding generation of an `Unreliable` (kind 6) header (spec 32 §4.2). */
export interface ZlinkStreamUnreliableFields {
  readonly channel: number;
  readonly bindingGeneration: number;
}

function validateHeaderSemantics(header: ZlinkStreamHeader): void {
  const hasRequestSeq =
    header.requestSeq !== undefined || (header.flags & ZlinkStreamHeaderFlags.HasRequestSeq) !== 0;
  if (header.kind === ZlinkStreamMessageKind.Send && hasRequestSeq) {
    throw connectorError(
      ZlinkStreamErrorCode.FrameDecodeFailed,
      'Send packet must not contain a request sequence.'
    );
  }
  if (
    (header.kind === ZlinkStreamMessageKind.Request ||
      header.kind === ZlinkStreamMessageKind.Response) &&
    !hasRequestSeq
  ) {
    throw connectorError(
      ZlinkStreamErrorCode.FrameDecodeFailed,
      'Request and response packets must contain a request sequence.'
    );
  }
  if (header.kind === ZlinkStreamMessageKind.Error && header.codec !== ZlinkStreamCodec.Json) {
    throw connectorError(
      ZlinkStreamErrorCode.FrameDecodeFailed,
      'Error packet must use the JSON codec.'
    );
  }
}

function validateEncodeFlags(flags: ZlinkStreamHeaderFlags): void {
  const known =
    ZlinkStreamHeaderFlags.HasRequestSeq |
    ZlinkStreamHeaderFlags.HasMetadata |
    ZlinkStreamHeaderFlags.PayloadCompressed |
    ZlinkStreamHeaderFlags.HasCorrelationId |
    ZlinkStreamHeaderFlags.HasFlowId |
    ZlinkStreamHeaderFlags.HasActorSlot;
  if ((flags & ~known) !== 0) {
    throw connectorError(ZlinkStreamErrorCode.FrameDecodeFailed, 'Unknown stream header flag.');
  }
}
