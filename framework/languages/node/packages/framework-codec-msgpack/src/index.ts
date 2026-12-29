import * as msgpack from '@msgpack/msgpack';
import {
  type ZlinkStreamEncodedPayload,
  type ZlinkStreamPayloadCodec
} from '@zlink-systems/stream-connector';
import { ZlinkStreamCodec, ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import {
  protobufMessageTypes,
  rejectProtobufAt,
  rejectProtobufDecode
} from '@zlink-systems/stream-wire/internal/json';

export const ZLINK_MESSAGEPACK_CONTENT_TYPE = ZlinkStreamContentType.MessagePack;
export const zlinkStreamMessagePackCodecName = 'messagepack';

export const zlinkStreamMessagePackCodec: ZlinkStreamPayloadCodec = {
  encode: toMsgPack,
  decode<T>(payload: ZlinkStreamEncodedPayload, messageType?: Function): T {
    return decodeMsgPack<T>(payload, messageType ?? payload.messageType);
  }
};

// The library's global useBigInt64 option would write safe 33–53 bit numbers as
// floats. Keep the normal number encoder and insert only bigint values at the
// positions supplied by the extension API. Positions belong to one encode call.
type IntegerPositions = number[];

const smallInteger = new msgpack.Encoder({ initialBufferSize: 9 });
const largeInteger = new msgpack.Encoder({ initialBufferSize: 9, useBigInt64: true });

function integerBytes(value: bigint): Uint8Array {
  if (value < -(1n << 63n) || value >= 1n << 64n) {
    throw new RangeError('MessagePack integer outside the 64-bit range');
  }
  return Number.isSafeInteger(Number(value))
    ? smallInteger.encodeSharedRef(Number(value))
    : largeInteger.encodeSharedRef(value);
}

/** The encoder asks its extension codec about every object it reaches (framework API §12). */
class ProtobufRefusingExtensionCodec extends msgpack.ExtensionCodec<IntegerPositions> {
  override tryToEncode(value: unknown, context: IntegerPositions): msgpack.ExtData | null {
    if (typeof value === 'bigint') {
      return new msgpack.ExtData(0, (dataPosition) => {
        context.push(dataPosition);
        return integerBytes(value);
      });
    }
    rejectProtobufAt(value, 'MessagePack codec');
    return super.tryToEncode(value, context);
  }
}

const extensionCodec = new ProtobufRefusingExtensionCodec();

export function toMsgPack<T>(value: T, messageType?: Function): ZlinkStreamEncodedPayload {
  return {
    codec: ZlinkStreamCodec.MessagePack,
    payload: encodeMessagePack(value),
    messageType: messageType ?? inferMessageType(value)
  };
}

export function fromMsgPack<T>(payload: ZlinkStreamEncodedPayload): T {
  return decodeMsgPack<T>(payload, payload.messageType);
}

function decodeMsgPack<T>(payload: ZlinkStreamEncodedPayload, messageType?: Function): T {
  ensureMessagePack(payload);
  rejectProtobufDecode(
    protobufMessageTypes.ofDeclaredType(messageType),
    'MessagePack codec',
    'MessagePack'
  );
  return decodeMessagePack(payload.payload) as T;
}

export function encodeMessagePack(value: unknown): Uint8Array {
  const positions: IntegerPositions = [];
  const bytes = msgpack.encode(value, { extensionCodec, context: positions });
  if (positions.length === 0) return bytes;

  // A position callback uses ext32 (tag, four length bytes and type). Remove
  // those headers in one pass. No other extension or binary data is scanned.
  const header = 6;
  let removed = 0;
  for (let i = 0; i < positions.length; i++) {
    const start = positions[i];
    if (bytes[start - header] !== 0xc9) throw new Error('Unexpected MessagePack extension header');
    const end = i + 1 < positions.length ? positions[i + 1] - header : bytes.length;
    removed += header;
    bytes.copyWithin(start - removed, start, end);
  }
  return bytes.subarray(0, bytes.length - removed);
}

// A Decoder retains its input. Reuse it only for small buffers, never for a
// view into a large backing store.
const smallDecoder = new msgpack.Decoder({ useBigInt64: true });

export function decodeMessagePack(value: Uint8Array): unknown {
  // Only uint64 and int64 can require bigint. A matching byte inside a
  // string or binary value is harmless and never changes its contents.
  const decoded =
    value.buffer.byteLength <= 65536
      ? smallDecoder.decode(value)
      : msgpack.decode(value, { useBigInt64: true });
  if (!value.includes(0xcf) && !value.includes(0xd3)) return decoded;
  if (typeof decoded === 'bigint') return narrowInteger(decoded);

  const pending: Record<string, unknown>[] = [];
  function visit(item: unknown) {
    if (item !== null && typeof item === 'object' && !(item instanceof Uint8Array)) {
      pending.push(item as Record<string, unknown>);
    }
  }
  visit(decoded);
  while (pending.length > 0) {
    const container = pending.pop()!;
    if (Array.isArray(container)) {
      for (let i = 0; i < container.length; i++) {
        const item: unknown = container[i];
        if (typeof item === 'bigint') container[i] = narrowInteger(item);
        else visit(item);
      }
      continue;
    }
    for (const key of Object.keys(container)) {
      const item = container[key];
      if (typeof item === 'bigint') container[key] = narrowInteger(item);
      else visit(item);
    }
  }
  return decoded;
}

function narrowInteger(value: bigint): number | bigint {
  const number = Number(value);
  return Number.isSafeInteger(number) ? number : value;
}

function ensureMessagePack(payload: ZlinkStreamEncodedPayload): void {
  if (payload.codec !== ZlinkStreamCodec.MessagePack) {
    throw new Error(`Stream payload codec is ${payload.codec}, not MessagePack.`);
  }
}

function inferMessageType(value: unknown): Function | undefined {
  if (value === null || value === undefined) {
    return undefined;
  }
  const constructor = Object.getPrototypeOf(value)?.constructor;
  return constructor === Object ? undefined : constructor;
}
