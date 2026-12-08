import {
  type ZlinkStreamCompressionCodec,
  ZlinkStreamCompression,
  ZlinkStreamErrorCode,
  ZlinkStreamException
} from '../../../Contracts';
import { ZlinkStreamHeaderFlags } from '../../../Contracts/ZlinkStreamEnums';
import type { ZlinkStreamHeader } from '../../../Contracts/ZlinkStreamModels';
import { lz4PickleUncompressed, lz4UnpicklePayload } from '@zlink-systems/stream-wire';
import { connectorError } from '../../ZlinkStreamSupport';

export const zlinkStreamLz4CompressionCodec: ZlinkStreamCompressionCodec = {
  compress(payload) {
    return lz4PickleUncompressed(payload);
  },
  decompress(payload) {
    // Spec stream-connector 32 §4.7: the connector puts no size limit on a message.
    return lz4UnpicklePayload(payload, Infinity);
  }
};

export function compressPayload(
  payload: Uint8Array,
  compression: ZlinkStreamCompression,
  compressionCodec: ZlinkStreamCompressionCodec | undefined
): Uint8Array {
  const codec = resolveCompressionCodec(compression, compressionCodec);
  if (codec === undefined) {
    throw connectorError(
      ZlinkStreamErrorCode.CompressionFailed,
      'Compression codec is not configured.'
    );
  }

  try {
    return codec.compress(payload);
  } catch (cause) {
    throw connectorError(ZlinkStreamErrorCode.CompressionFailed, 'Compression failed.', cause);
  }
}

export function decompressIfNeeded(
  header: ZlinkStreamHeader,
  payload: Uint8Array,
  compression: ZlinkStreamCompression,
  compressionCodec: ZlinkStreamCompressionCodec | undefined
): Uint8Array {
  if ((header.flags & ZlinkStreamHeaderFlags.PayloadCompressed) === 0) {
    return payload;
  }
  const codec = resolveCompressionCodec(compression, compressionCodec);
  if (codec === undefined) {
    throw connectorError(
      ZlinkStreamErrorCode.DecompressionFailed,
      'Compression codec is not configured.'
    );
  }

  try {
    return codec.decompress(payload);
  } catch (cause) {
    if (cause instanceof ZlinkStreamException) throw cause;
    throw connectorError(ZlinkStreamErrorCode.DecompressionFailed, 'Decompression failed.', cause);
  }
}

function resolveCompressionCodec(
  compression: ZlinkStreamCompression,
  compressionCodec: ZlinkStreamCompressionCodec | undefined
): ZlinkStreamCompressionCodec | undefined {
  if (compression === ZlinkStreamCompression.None) {
    return undefined;
  }
  return compressionCodec ?? zlinkStreamLz4CompressionCodec;
}
