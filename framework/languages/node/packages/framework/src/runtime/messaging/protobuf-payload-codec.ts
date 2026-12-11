import { logs, SeverityNumber } from '@opentelemetry/api-logs';
import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import { ZLinkEncodedPayload } from '../../contracts/Common/ZLinkEncodedPayload';
import type { Type } from '../../contracts/Common/CoreTypes';
import type { ZLinkMessageSerializer } from '../../contracts/Codecs/ZLinkMessageSerializer';
import { TELEMETRY_INSTRUMENTATION_NAME } from '../diagnostics/message-flow-record';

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

const logger = logs.getLogger(TELEMETRY_INSTRUMENTATION_NAME);
// The registry's bounded selection cache stores the selected codec. Keep the
// probe result weakly by constructor so encoding, decoding, and other registry
// instances reuse it even for types beyond the selection cache's limit.
const staticProtobufTypes = new WeakMap<Function, boolean | 'probing'>();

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
    const decoded = protobufType.decode(Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength));
    return ownDecodedBytes(decoded, bytes.buffer) as T;
  }
};

// protobufjs may return views of the reader buffer for bytes fields. Keep the
// decoded message shape and copy only the ranges that still borrow the input.
function ownDecodedBytes(value: unknown, input: ArrayBufferLike): unknown {
  if (value instanceof Uint8Array) {
    if (value.buffer !== input) return value;
    const owned = Buffer.allocUnsafeSlow(value.byteLength);
    owned.set(value);
    return owned;
  }
  if (value !== null && typeof value === 'object') {
    const fields = value as Record<string, unknown>;
    for (const name of Object.getOwnPropertyNames(fields)) {
      const field = fields[name];
      const owned = ownDecodedBytes(field, input);
      if (!Object.is(owned, field)) fields[name] = owned;
    }
  }
  return value;
}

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
  if (typeof candidate.encode !== 'function' || typeof candidate.decode !== 'function') return false;
  const ownsCodecMethods =
    Object.prototype.hasOwnProperty.call(value, 'encode') &&
    Object.prototype.hasOwnProperty.call(value, 'decode');
  if (linkedReflectionType) return ownsCodecMethods;
  if (expectedType !== undefined) return false;
  return probeStaticProtobufType(value, ownsCodecMethods ? candidate.encode : undefined, prototype);
}

function probeStaticProtobufType(
  constructor: Function,
  encode: ProtobufMessageConstructor['encode'] | undefined,
  prototype: unknown
): boolean {
  const cached = staticProtobufTypes.get(constructor);
  if (cached === true || cached === false) return cached;
  if (cached === 'probing') {
    throw new TypeError('Protobuf Writer detection cannot re-enter for the same class.');
  }

  let matches = false;
  let reason = 'invalid_writer';
  staticProtobufTypes.set(constructor, 'probing');
  try {
    if (encode !== undefined && prototype !== null && typeof prototype === 'object') {
      const writer: unknown = encode.call(constructor, Object.create(prototype));
      if (writer !== null && typeof writer === 'object') {
        const candidate = writer as Record<string, unknown>;
        matches =
          typeof candidate.finish === 'function' &&
          typeof candidate.uint32 === 'function' &&
          typeof candidate.fork === 'function' &&
          typeof candidate.ldelim === 'function';
      }
    } else {
      reason = 'unsupported_class';
    }
  } catch {
    reason = 'encode_probe_threw';
  }
  staticProtobufTypes.set(constructor, matches);
  if (!matches) {
    logger.emit({
      eventName: 'zlink.runtime.codec.protobuf_detection_failed',
      severityNumber: SeverityNumber.WARN,
      severityText: 'WARN',
      body: 'The built-in Protobuf codec did not recognize a class with static encode and decode methods.',
      attributes: { declared_type: constructor.name, reason }
    });
  }
  return matches;
}
