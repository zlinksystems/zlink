import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import { ZLinkEncodedPayload } from '../../contracts/Common/ZLinkEncodedPayload';
import type { Type } from '../../contracts/Common/CoreTypes';
import type { ZLinkMessageSerializer } from '../../contracts/Codecs/ZLinkMessageSerializer';

type ProtobufMessageConstructor = Function & {
  $type?: ProtobufReflectionTypeLike;
  encode(value: unknown): { finish(): Uint8Array };
  decode(bytes: Uint8Array): unknown;
};

type ProtobufReflectionTypeLike = {
  fields: Record<string, unknown>;
  ctor?: unknown;
  encode?: unknown;
  decode?: unknown;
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
  if (isReflectionTypeLike(type)) {
    const constructor = type.ctor;
    return isGeneratedConstructor(constructor, type) ? constructor : undefined;
  }
  return isGeneratedConstructor(type) ? type : undefined;
}

function isReflectionTypeLike(value: unknown): value is ProtobufReflectionTypeLike & { ctor: unknown } {
  if (value === null || typeof value !== 'object') return false;
  const candidate = value as Partial<ProtobufReflectionTypeLike>;
  return (
    typeof candidate.fields === 'object' &&
    typeof candidate.ctor === 'function' &&
    typeof candidate.encode === 'function' &&
    typeof candidate.decode === 'function'
  );
}

function isGeneratedConstructor(
  value: unknown,
  expectedType?: ProtobufReflectionTypeLike
): value is ProtobufMessageConstructor {
  if (typeof value !== 'function') return false;
  const candidate = value as Partial<ProtobufMessageConstructor>;
  const prototype = (value as { prototype?: unknown }).prototype;
  const generatedType = candidate.$type;
  const linkedReflectionType =
    isReflectionTypeLike(generatedType) &&
    generatedType.ctor === value &&
    (expectedType === undefined || generatedType === expectedType) &&
    prototype !== null &&
    typeof prototype === 'object' &&
    Object.prototype.hasOwnProperty.call(prototype, '$type') &&
    (prototype as { $type?: unknown }).$type === generatedType;
  return (
    Object.prototype.hasOwnProperty.call(value, 'encode') &&
    Object.prototype.hasOwnProperty.call(value, 'decode') &&
    typeof candidate.encode === 'function' &&
    typeof candidate.decode === 'function' &&
    (linkedReflectionType || (expectedType === undefined && hasProtobufWriterEncodeShape(candidate.encode)))
  );
}

function hasProtobufWriterEncodeShape(encode: Function): boolean {
  const cached = protobufWriterEncodeShapes.get(encode);
  if (cached !== undefined) return cached;
  // pbjs static-module output has no $type marker. Inspect its generated
  // function without invoking application code or allocating a Writer.
  const source = Function.prototype.toString.call(encode);
  const matches = (
    /\b\$?\w*Writer\.create\s*\(/.test(source) &&
    /\bwriter\.(?:uint32|fork|raw)\s*\(/.test(source) &&
    /\breturn\s+writer\s*;/.test(source)
  );
  protobufWriterEncodeShapes.set(encode, matches);
  return matches;
}

const protobufWriterEncodeShapes = new WeakMap<Function, boolean>();
