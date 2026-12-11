import { logs, SeverityNumber } from '@opentelemetry/api-logs';
import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import { Reader, Type as ProtobufReflectionType } from 'protobufjs/light';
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
  fieldsArray: readonly ProtobufReflectionFieldLike[];
  ctor: Function;
  encode?: unknown;
  decode?: unknown;
};

type ProtobufReflectionFieldLike = {
  name: string;
  type: string;
  map?: boolean;
  repeated: boolean;
  resolvedType?: unknown;
  resolve(): ProtobufReflectionFieldLike;
};

type ByteField = {
  name: string;
  map: boolean;
  repeated: boolean;
  children?: readonly ByteField[];
};

const logger = logs.getLogger(TELEMETRY_INSTRUMENTATION_NAME);
// Keep reflection byte paths and static Writer probe results across registries.
const protobufTypes = new WeakMap<Function, readonly ByteField[] | boolean | 'probing'>();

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
    const input = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const cached = protobufTypes.get(protobufType);
    if (
      cached === true ||
      Reader.discardUnknown === false ||
      (cached === undefined && !(protobufType.$type instanceof ProtobufReflectionType))
    ) {
      // Static modules have no field schema and another protobufjs installation
      // controls its own unknown-field policy. Retained unknown fields also have
      // no schema path. BufferReader takes all of these ranges through subarray.
      input.subarray = copyWireSlice;
      return protobufType.decode(input) as T;
    }
    const decoded = protobufType.decode(input);
    const fields = typeof cached === 'object' ? cached : planByteFields(protobufType.$type!);
    if (fields.length !== 0) ownDecodedBytes(decoded as Record<string, unknown>, fields, input.buffer);
    return decoded as T;
  }
};

function planByteFields(root: ProtobufReflectionTypeLike): readonly ByteField[] {
  const plans = new Map<Function, ByteField[]>();
  const parents = new Map<readonly ByteField[], ByteField[][]>();
  const reachesBytes = new Set<readonly ByteField[]>();

  function visit(type: ProtobufReflectionTypeLike): readonly ByteField[] {
    const cached = protobufTypes.get(type.ctor);
    if (typeof cached === 'object') return cached;
    const pending = plans.get(type.ctor);
    if (pending !== undefined) return pending;

    const fields: ByteField[] = [];
    plans.set(type.ctor, fields);
    for (const field of type.fieldsArray) {
      const isBytes = field.type === 'bytes';
      const resolved = isBytes ? undefined : field.resolve().resolvedType;
      const messageType = isReflectionTypeLike(resolved) ? resolved : undefined;
      if (!isBytes && messageType === undefined) continue;
      const shape = { name: field.name, map: field.map === true, repeated: field.repeated };
      if (messageType === undefined) {
        fields.push(shape);
        reachesBytes.add(fields);
        continue;
      }
      const cachedChildren = protobufTypes.get(messageType.ctor);
      const children = typeof cachedChildren === 'object' ? cachedChildren : visit(messageType);
      fields.push({ ...shape, children });
      if (typeof cachedChildren === 'object' && children.length !== 0) reachesBytes.add(children);
      const incoming = parents.get(children);
      if (incoming === undefined) parents.set(children, [fields]);
      else incoming.push(fields);
    }
    return fields;
  }

  const rootFields = visit(root);
  // Mark paths backwards from bytes leaves so cycles without bytes are pruned.
  for (const fields of reachesBytes) {
    for (const parent of parents.get(fields) ?? []) reachesBytes.add(parent);
  }
  for (const [constructor, fields] of plans) {
    let count = 0;
    for (const field of fields) {
      if (field.children === undefined || reachesBytes.has(field.children)) fields[count++] = field;
    }
    fields.length = count;
    protobufTypes.set(constructor, fields);
  }
  return rootFields;
}

function ownDecodedBytes(message: Record<string, unknown>, fields: readonly ByteField[], input: ArrayBufferLike): void {
  for (const { name, map, repeated, children } of fields) {
    if (!Object.prototype.hasOwnProperty.call(message, name)) continue;
    const value = message[name];
    if (value == null) continue;
    if (map) {
      const entries = value as Record<string, unknown>;
      for (const key in entries) {
        if (Object.prototype.hasOwnProperty.call(entries, key)) {
          ownByteField(entries, key, children, input);
        }
      }
    } else if (repeated) {
      const entries = value as unknown[];
      for (let index = 0; index < entries.length; index++) {
        ownByteField(entries, index, children, input);
      }
    } else {
      ownByteField(message, name, children, input);
    }
  }
}

function ownByteField(
  container: Record<string, unknown> | unknown[],
  key: string | number,
  children: readonly ByteField[] | undefined,
  input: ArrayBufferLike
): void {
  const fields = container as Record<string | number, unknown>;
  const value = fields[key];
  if (children !== undefined) {
    if (value != null) ownDecodedBytes(value as Record<string, unknown>, children, input);
  } else if (value instanceof Uint8Array && value.buffer === input) {
    fields[key] = copyBytes(value);
  }
}

function copyWireSlice(this: Buffer, start?: number, end?: number): Buffer {
  return copyBytes(Buffer.prototype.subarray.call(this, start, end));
}

function copyBytes(value: Uint8Array): Buffer {
  const owned = Buffer.allocUnsafeSlow(value.byteLength);
  owned.set(value);
  return owned;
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

function isReflectionTypeLike(value: unknown): value is ProtobufReflectionTypeLike {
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
  const cached = protobufTypes.get(constructor);
  if (cached === true || cached === false) return cached;
  if (cached === 'probing') {
    throw new TypeError('Protobuf Writer detection cannot re-enter for the same class.');
  }

  let matches = false;
  let reason = 'invalid_writer';
  protobufTypes.set(constructor, 'probing');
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
  protobufTypes.set(constructor, matches);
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
