import {
  ZLinkEncodedPayload,
  type Type,
  type ZLinkCodecExtension,
  type ZLinkCodecRegistrar,
  type ZLinkMessageSerializer
} from '@zlink-systems/framework';
import type { ZlinkStreamPayloadCodec } from '@zlink-systems/stream-connector';
import {
  protobufMessageTypes,
  rejectProtobufDecode
} from '@zlink-systems/stream-wire/internal/json';
import {
  decodeMessagePack,
  encodeMessagePack,
  ZLINK_MESSAGEPACK_CONTENT_TYPE,
  zlinkStreamMessagePackCodec
} from './index';

export { ZLINK_MESSAGEPACK_CONTENT_TYPE } from './index';

export type ZLinkMessagePackCodecExtension = ZLinkCodecExtension & ZlinkStreamPayloadCodec;

export function zlinkMessagePackCodec(): ZLinkMessagePackCodecExtension {
  return {
    register(codecs: ZLinkCodecRegistrar): void {
      codecs.addSerializer(ZLINK_MESSAGEPACK_CONTENT_TYPE, createMessagePackSerializer());
      codecs.addStreamCodec(ZLINK_MESSAGEPACK_CONTENT_TYPE, this);
    },
    encode: zlinkStreamMessagePackCodec.encode,
    decode: zlinkStreamMessagePackCodec.decode
  };
}

export function createMessagePackSerializer(): ZLinkMessageSerializer {
  return {
    serialize<T>(value: T): ZLinkEncodedPayload {
      return ZLinkEncodedPayload.fromOwned(encodeMessagePack(value));
    },
    deserialize<T>(payload: ZLinkEncodedPayload, type: Type<T>): T {
      rejectProtobufDecode(
        protobufMessageTypes.ofDeclaredType(type),
        'MessagePack codec',
        'MessagePack'
      );
      return decodeMessagePack(payload.data()) as T;
    }
  };
}
