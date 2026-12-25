import type {
  ZLinkMessageSerializer,
  ZLinkStreamCompressionCodec,
  ZLinkStreamCompressionOptions
} from '../../contracts';
import { findStreamCodecForContentType, lz4PickledLength } from '@zlink-systems/stream-wire';
import type { Message } from '../../contracts/Common/Message';
import { isZLinkMessage, readZLinkMessageDeclaredType } from '../../contracts/Common/ZLinkMessage';
import { borrowEncodedPayload } from '../../contracts/Common/encoded-payload-storage';
import { ZLinkBufferMessage as ZLinkBindingMessage } from '../backend/runtime-message';
import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import type { ZLinkDispatchErrorReporter } from '../channels';
import { markPayloadEncodeFailure } from '../diagnostics/encode-failure';
import { currentOrCreateFlow } from '../diagnostics/flow-context';
import { stringifyFrameworkJsonV1 } from '../messaging/framework-json-v1';
import { ZLinkEncodedActorReply } from '../messaging/encoded-actor-reply';
import { selectSerializerWithContentType } from '../messaging/payload-codec';
import { readZLinkPacketJsonContract } from '../../contracts/Handlers/Attributes';
import {
  createStreamReplyHeader,
  encodeStreamFrame,
  lz4Pickle,
  lz4Unpickle,
  streamWireHeader,
  type ZLinkUnencodedStreamFrame,
  utf8Decode,
  utf8Encode,
  ZLinkStreamCodec,
  type ZLinkStreamFrameHeader,
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind,
  type ZLinkStreamReplyMessageKind
} from './protocol';

export interface ZLinkStreamFramePayloadCodec {
  encode(
    payload: unknown,
    context?:
      | {
          readonly messageType?: Function;
          readonly packetName?: string;
          readonly direction: 'Request' | 'Response' | 'Error' | 'Send';
        }
      | Function
  ): {
    readonly codec: ZLinkStreamCodec;
    readonly payload: Uint8Array;
  };
}

export interface ZLinkStreamFrameMessageFactoryOptions {
  readonly messageFactory?: ZLinkStreamFrameMessageFactorySource;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly streamPayloadCodec?: ZLinkStreamFramePayloadCodec;
  readonly streamCompression?: ZLinkStreamCompressionOptions;
  readonly flowCreationEnabled?: () => boolean;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
}

export interface ZLinkStreamFrameMessageFactorySource {
  createTextMessage(payload: string): Message;
  createBinaryMessage?(payload: Uint8Array): Message;
}

export class ZLinkStreamFrameMessageFactory {
  private readonly compressionCodec: ZLinkStreamCompressionCodec | undefined;

  constructor(private readonly options: ZLinkStreamFrameMessageFactoryOptions) {
    this.compressionCodec = resolveStreamCompressionCodec(options.streamCompression);
  }

  createTextMessage(payload: string): Message {
    return this.requireMessageFactory().createTextMessage(payload);
  }

  createBinaryMessage(payload: Uint8Array): Message {
    const factory = this.requireMessageFactory();
    if (factory.createBinaryMessage !== undefined) {
      return factory.createBinaryMessage(payload);
    }
    return factory.createTextMessage(utf8Decode(payload));
  }

  createJsonFrameMessage(
    kind: ZLinkStreamMessageKind,
    packetName: string,
    metadata: ReadonlyMap<string, string>,
    compressed: boolean,
    requestSeq: bigint | undefined,
    payload: unknown,
    correlationId?: string,
    actorSlot?: number,
    streamSessionId?: string,
    actorId?: string
  ): Message {
    const flow = this.outboundFlow();
    return this.createJsonFrameMessageWithHeader(
      payload,
      compressed,
      packetName,
      streamDirection(kind),
      (codec, flags) => ({
        kind,
        codec,
        flags,
        requestSeq,
        name:
          kind === ZLinkStreamMessageKind.Response || kind === ZLinkStreamMessageKind.Error
            ? ''
            : packetName,
        metadata,
        correlationId,
        flowId: flow?.flowId,
        flowOrigin: flow?.flowOrigin,
        actorSlot
      }),
      streamSessionId,
      actorId
    );
  }

  createJsonSendFrame(
    packetName: string,
    metadata: ReadonlyMap<string, string>,
    payload: unknown,
    streamSessionId?: string,
    actorId?: string
  ): ZLinkUnencodedStreamFrame {
    const flow = this.outboundFlow();
    const encoded = this.encodePayload(payload, packetName, 'Send', streamSessionId, actorId);
    return {
      header: streamWireHeader({
        kind: ZLinkStreamMessageKind.Send,
        codec: encoded.codec,
        flags: ZLinkStreamHeaderFlags.None,
        name: packetName,
        metadata,
        flowId: flow?.flowId,
        flowOrigin: flow?.flowOrigin
      }),
      payload: encoded.payload
    };
  }

  private outboundFlow(): ReturnType<typeof currentOrCreateFlow> | undefined {
    return (this.options.flowCreationEnabled?.() ?? true)
      ? currentOrCreateFlow('Application')
      : undefined;
  }

  createJsonReplyFrameMessage(
    requestHeader: ZLinkStreamFrameHeader,
    kind: ZLinkStreamReplyMessageKind,
    metadata: ReadonlyMap<string, string>,
    compressed: boolean,
    payload: unknown
  ): Message {
    return this.createJsonFrameMessageWithHeader(
      payload,
      compressed,
      requestHeader.name,
      streamDirection(kind),
      (codec, flags) =>
        createStreamReplyHeader(
          requestHeader,
          kind,
          codec,
          flags,
          metadata,
          this.options.flowCreationEnabled?.() ?? true
        )
    );
  }

  private createJsonFrameMessageWithHeader(
    payload: unknown,
    compressed: boolean,
    packetName: string,
    direction: 'Request' | 'Response' | 'Error' | 'Send',
    createHeader: (
      codec: ZLinkStreamCodec,
      flags: ZLinkStreamHeaderFlags
    ) => ZLinkStreamFrameHeader,
    streamSessionId?: string,
    actorId?: string
  ): Message {
    const encoded = this.encodePayload(payload, packetName, direction, streamSessionId, actorId);
    let body = encoded.payload;
    if (compressed) {
      body = compressStreamPayload(body, this.compressionCodec);
    }
    const flags = compressed
      ? ZLinkStreamHeaderFlags.PayloadCompressed
      : ZLinkStreamHeaderFlags.None;
    const frame = encodeStreamFrame(createHeader(encoded.codec, flags), body);
    return this.createOwnedFrameMessage(frame);
  }

  /**
   * Wraps a freshly encoded, unaliased frame. `createBinaryMessage` must copy
   * because callers may pass live buffers, but the frames built here are
   * never retained by the encoder, so the default path skips that copy.
   */
  private createOwnedFrameMessage(frame: Uint8Array): Message {
    const factory = this.options.messageFactory;
    if (factory !== undefined) {
      return factory.createBinaryMessage !== undefined
        ? factory.createBinaryMessage(frame)
        : factory.createTextMessage(utf8Decode(frame));
    }
    return ZLinkBindingMessage.fromOwned(
      Buffer.from(frame.buffer, frame.byteOffset, frame.byteLength)
    );
  }

  private encodePayload(
    payload: unknown,
    packetName: string,
    direction: 'Request' | 'Response' | 'Error' | 'Send',
    streamSessionId?: string,
    actorId?: string
  ): { readonly codec: ZLinkStreamCodec; readonly payload: Uint8Array } {
    try {
      return this.serializePayload(payload, packetName, direction);
    } catch (error) {
      // A reply that cannot be encoded ends as a handler failure of its request.
      if (direction === 'Send') {
        this.options.dispatchErrors?.reportEncodeFailure(
          markPayloadEncodeFailure(error),
          payload,
          packetName,
          {
            surface: ZLinkDispatchErrorSurface.StreamSession,
            messageKind: ZLinkDispatchMessageKind.Send,
            streamSessionId,
            actorId
          }
        );
      }
      throw error;
    }
  }

  private serializePayload(
    payload: unknown,
    packetName: string,
    direction: 'Request' | 'Response' | 'Error' | 'Send'
  ): { readonly codec: ZLinkStreamCodec; readonly payload: Uint8Array } {
    if (payload instanceof ZLinkEncodedActorReply) return payload;
    if (direction === 'Response' || direction === 'Send') {
      const typedMessage = isZLinkMessage(payload) && !payload.isEncoded() ? payload : undefined;
      const value = typedMessage === undefined ? payload : typedMessage.decode();
      const selected = selectSerializerWithContentType(
        value,
        this.options.messageSerializers,
        typedMessage === undefined ? undefined : readZLinkMessageDeclaredType(typedMessage)
      );
      if (selected !== undefined) {
        const codec = findStreamCodecForContentType(selected.contentType);
        if (codec !== undefined) {
          const encoded = selected.serializer.serialize(value);
          return { codec, payload: borrowEncodedPayload(encoded) ?? encoded.data() };
        }
      }
    }
    const streamCodec = this.options.streamPayloadCodec;
    if (direction !== 'Error' && streamCodec !== undefined) {
      return streamCodec.encode(payload, { packetName, direction });
    }
    return {
      codec: ZLinkStreamCodec.Json,
      payload: utf8Encode(
        stringifyFrameworkJsonV1(
          payload,
          direction === 'Error'
            ? undefined
            : readZLinkPacketJsonContract(packetName)?.[
                direction === 'Response' ? 'reply' : 'payload'
              ]
        )
      )
    };
  }

  private requireMessageFactory(): ZLinkStreamFrameMessageFactorySource {
    return this.options.messageFactory ?? defaultStreamMessageFactory;
  }
}

function streamDirection(kind: ZLinkStreamMessageKind): 'Request' | 'Response' | 'Error' | 'Send' {
  switch (kind) {
    case ZLinkStreamMessageKind.Request:
      return 'Request';
    case ZLinkStreamMessageKind.Response:
      return 'Response';
    case ZLinkStreamMessageKind.Error:
      return 'Error';
    default:
      return 'Send';
  }
}

/**
 * A compressed STREAM payload decompresses to more than the node's MaxMessageSize. It is handled
 * like an uncompressed message over the limit: the connection is closed and nothing is delivered.
 */
export class ZLinkStreamMessageTooLargeError extends Error {
  constructor() {
    super('EMSGSIZE: decompressed STREAM payload exceeds MaxMessageSize.');
    this.name = 'ZLinkStreamMessageTooLargeError';
  }
}

export const zlinkStreamLz4CompressionCodec: ZLinkStreamCompressionCodec = {
  compress(payload: Uint8Array): Uint8Array {
    return lz4Pickle(payload);
  },
  decompress(payload: Uint8Array, maxDecompressedSize: number): Uint8Array {
    if (lz4PickledLength(payload) > maxDecompressedSize) {
      throw new ZLinkStreamMessageTooLargeError();
    }
    return lz4Unpickle(payload, maxDecompressedSize);
  }
};

export function resolveStreamCompressionCodec(
  options: ZLinkStreamCompressionOptions | undefined
): ZLinkStreamCompressionCodec | undefined {
  if (options?.disabled === true) {
    return undefined;
  }
  return options?.codec ?? zlinkStreamLz4CompressionCodec;
}

function compressStreamPayload(
  payload: Uint8Array,
  codec: ZLinkStreamCompressionCodec | undefined
): Uint8Array {
  if (codec === undefined) {
    throw new Error('Compression codec is not configured.');
  }
  try {
    return codec.compress(payload);
  } catch (error) {
    throw new Error(
      `Compression failed: ${error instanceof Error ? error.message : String(error)}`
    );
  }
}

export function decompressStreamPayload(
  payload: Uint8Array,
  codec: ZLinkStreamCompressionCodec | undefined,
  maxMessageSize: number
): Uint8Array {
  // Core uses -1 and the Framework 0 for "no STREAM cap".
  const maxDecompressedSize = maxMessageSize > 0 ? maxMessageSize : Infinity;
  if (codec === undefined) {
    throw new Error('Compression codec is not configured.');
  }
  let decompressed: Uint8Array;
  try {
    decompressed = codec.decompress(payload, maxDecompressedSize);
  } catch (error) {
    if (error instanceof ZLinkStreamMessageTooLargeError) throw error;
    throw new Error(
      `Decompression failed: ${error instanceof Error ? error.message : String(error)}`
    );
  }
  if (decompressed.length > maxDecompressedSize) {
    throw new ZLinkStreamMessageTooLargeError();
  }
  return decompressed;
}

const defaultStreamMessageFactory: ZLinkStreamFrameMessageFactorySource = {
  createTextMessage(payload: string): Message {
    return ZLinkBindingMessage.fromOwned(Buffer.from(payload));
  },
  createBinaryMessage(payload: Uint8Array): Message {
    return ZLinkBindingMessage.fromOwned(Buffer.from(payload));
  }
};
