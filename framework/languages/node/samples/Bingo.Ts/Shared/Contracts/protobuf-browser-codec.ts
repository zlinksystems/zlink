import { fromProto, toProto, type ProtobufType } from '@zlink-systems/framework-codec-protobuf';
import type { ZlinkStreamPayloadCodec } from '@zlink-systems/stream-connector';

export const bingoProtobuf: ZlinkStreamPayloadCodec = {
  encode(value, messageType) {
    const type = (messageType ?? value?.constructor) as Function & ProtobufType<unknown>;
    return toProto(value, type, type);
  },
  decode<T>(payload, messageType?: Function): T {
    // The connector's wait API delivers the encoded notification without a reply type.
    return messageType === undefined
      ? (payload as T)
      : fromProto(payload, messageType as Function & ProtobufType<T>);
  }
};
