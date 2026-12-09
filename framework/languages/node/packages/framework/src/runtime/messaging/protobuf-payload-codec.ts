import { Type as ProtobufReflectionType } from 'protobufjs';
import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import { ZLinkEncodedPayload } from '../../contracts/Common/ZLinkEncodedPayload';
import type { Type } from '../../contracts/Common/CoreTypes';
import type { ZLinkMessageSerializer } from '../../contracts/Codecs/ZLinkMessageSerializer';

type ProtobufMessageConstructor = Function & {
  encode(value: unknown): { finish(): Uint8Array };
  decode(bytes: Uint8Array): unknown;
  verify?: (value: unknown) => string | null;
  fromObject?: (value: unknown) => unknown;
  toObject?: (value: unknown, options?: unknown) => unknown;
};

export const FRAMEWORK_PROTOBUF_CONTENT_TYPE = ZlinkStreamContentType.Protobuf;

export const frameworkProtobufMessageSerializer: ZLinkMessageSerializer = {
  serialize<T>(value: T): ZLinkEncodedPayload {
    const type = protobufMessageTypeOf(value);
    if (type === undefined) {
      throw new TypeError('The payload is not an instance of a protobufjs generated message class.');
    }
    return ZLinkEncodedPayload.fromOwned(type.encode(value).finish());
  },
  deserialize<T>(payload: ZLinkEncodedPayload, type: Type<T>): T {
    const protobufType = protobufMessageTypeFromDeclaredType(type);
    if (protobufType === undefined) {
      throw new TypeError('The declared payload type is not a protobufjs generated message class.');
    }
    const bytes = payload.view();
    return protobufType.decode(Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)) as T;
  }
};

export function isProtobufjsGeneratedMessageType(type: Type): boolean {
  return protobufMessageTypeFromDeclaredType(type) !== undefined;
}

function protobufMessageTypeOf(value: unknown): ProtobufMessageConstructor | undefined {
  if (value === null || typeof value !== 'object') return undefined;
  const constructor = (value as { constructor?: unknown }).constructor;
  const type = protobufMessageTypeFromDeclaredType(constructor);
  return type !== undefined && value instanceof (constructor as Function) ? type : undefined;
}

function protobufMessageTypeFromDeclaredType(type: unknown): ProtobufMessageConstructor | undefined {
  if (type instanceof ProtobufReflectionType) {
    const constructor = (type as ProtobufReflectionType & { ctor?: unknown }).ctor;
    return isGeneratedConstructor(constructor) ? constructor : undefined;
  }
  return isGeneratedConstructor(type) ? type : undefined;
}

function isGeneratedConstructor(value: unknown): value is ProtobufMessageConstructor {
  if (typeof value !== 'function') return false;
  const candidate = value as Partial<ProtobufMessageConstructor>;
  // protobufjs static code generation emits the complete message helper set.
  // Reflection types are checked separately above and supply their resolved ctor.
  return (
    Object.prototype.hasOwnProperty.call(value, 'encode') &&
    Object.prototype.hasOwnProperty.call(value, 'decode') &&
    Object.prototype.hasOwnProperty.call(value, 'verify') &&
    Object.prototype.hasOwnProperty.call(value, 'fromObject') &&
    Object.prototype.hasOwnProperty.call(value, 'toObject') &&
    typeof candidate.encode === 'function' &&
    typeof candidate.decode === 'function' &&
    typeof candidate.verify === 'function' &&
    typeof candidate.fromObject === 'function' &&
    typeof candidate.toObject === 'function'
  );
}
