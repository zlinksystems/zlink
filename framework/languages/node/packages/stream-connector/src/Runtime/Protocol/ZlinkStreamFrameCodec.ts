import {
  decodeStreamWireFrame,
  encodeStreamWireFrame,
  splitStreamWireFrames
} from '@zlink-systems/stream-wire';
import { ZlinkStreamErrorCode } from '../../Contracts';
import { connectorError } from '../ZlinkStreamSupport';

export class ZlinkStreamFrameCodec {
  static encode(header: Uint8Array, payload: Uint8Array): Uint8Array {
    try {
      return encodeStreamWireFrame(header, payload);
    } catch (cause) {
      throw connectorError(
        ZlinkStreamErrorCode.ValidationFailed,
        'Frame cannot be encoded.',
        cause
      );
    }
  }

  static decode(frame: Uint8Array): { header: Uint8Array; payload: Uint8Array } {
    try {
      return decodeStreamWireFrame(frame);
    } catch (cause) {
      throw connectorError(
        ZlinkStreamErrorCode.FrameDecodeFailed,
        'Frame length does not match prefix.',
        cause
      );
    }
  }
}

export function splitZlinkStreamFrames(chunk: Uint8Array): readonly Uint8Array[] {
  try {
    return splitStreamWireFrames(chunk);
  } catch (cause) {
    throw connectorError(
      ZlinkStreamErrorCode.FrameDecodeFailed,
      cause instanceof Error ? cause.message : 'Frame length does not match prefix.'
    );
  }
}
