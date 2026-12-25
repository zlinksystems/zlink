import * as msgpack from '@msgpack/msgpack';
import {
  type ZlinkStreamEncodedPayload,
  type ZlinkStreamPayloadCodec
} from '@zlink-systems/stream-connector';
import { ZlinkStreamCodec, ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import {
  protobufMessageTypes,
  rejectProtobufDecode,
  rejectProtobufEncode
} from '@zlink-systems/stream-wire/internal/json';

export const ZLINK_MESSAGEPACK_CONTENT_TYPE = ZlinkStreamContentType.MessagePack;
export const zlinkStreamMessagePackCodecName = 'messagepack';

export const zlinkStreamMessagePackCodec: ZlinkStreamPayloadCodec = {
  encode: toMsgPack,
  decode<T>(payload: ZlinkStreamEncodedPayload, messageType?: Function): T {
    return decodeMsgPack<T>(payload, messageType ?? payload.messageType);
  }
};

/** The encoder asks its extension codec about every object it reaches (framework API §12). */
class ProtobufRefusingExtensionCodec extends msgpack.ExtensionCodec {
  override tryToEncode(value: unknown, context: undefined): msgpack.ExtData | null {
    rejectProtobufEncode(protobufMessageTypes.ofValue(value), 'MessagePack codec');
    return super.tryToEncode(value, context);
  }
}

const encodeOptions = { extensionCodec: new ProtobufRefusingExtensionCodec() };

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
  return msgpack.encode(value, encodeOptions);
}

export function decodeMessagePack(value: Uint8Array): unknown {
  return msgpack.decode(value);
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
