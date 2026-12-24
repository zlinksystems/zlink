import { logs, SeverityNumber } from '@opentelemetry/api-logs';
import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import {
  createProtobufMessageTypes,
  isProtobufReflectionTypeLike,
  type ProtobufReflectionTypeLike
} from '@zlink-systems/stream-wire/internal/json';
import { Reader, Type as ProtobufReflectionType } from 'protobufjs/light';
import { ZLinkEncodedPayload } from '../../contracts/Common/ZLinkEncodedPayload';
import type { Type } from '../../contracts/Common/CoreTypes';
import type { ZLinkMessageSerializer } from '../../contracts/Codecs/ZLinkMessageSerializer';
import { TELEMETRY_INSTRUMENTATION_NAME } from '../diagnostics/message-flow-record';

type ByteField = {
  name: string;
  map: boolean;
  repeated: boolean;
  children?: readonly ByteField[];
};

const logger = logs.getLogger(TELEMETRY_INSTRUMENTATION_NAME);
// Keep reflection byte paths across registries.
const byteFieldPlans = new WeakMap<Function, readonly ByteField[]>();

/** The generated message classes that this Framework process recognizes. */
export const frameworkProtobufMessageTypes = createProtobufMessageTypes((constructor, reason) => {
  logger.emit({
    eventName: 'zlink.runtime.codec.protobuf_detection_failed',
    severityNumber: SeverityNumber.WARN,
    severityText: 'WARN',
    body: 'The built-in Protobuf codec did not recognize a class with static encode and decode methods.',
    attributes: { declared_type: constructor.name, reason }
  });
});

export const FRAMEWORK_PROTOBUF_CONTENT_TYPE = ZlinkStreamContentType.Protobuf;

export const frameworkProtobufMessageSerializer: ZLinkMessageSerializer = {
  serialize<T>(value: T): ZLinkEncodedPayload {
    const type = frameworkProtobufMessageTypes.ofValue(value);
    if (type === undefined) {
      throw new TypeError(
        'The payload is not an instance of a protobufjs generated message class.'
      );
    }
    return ZLinkEncodedPayload.fromOwned(type.encode(value).finish());
  },
  deserialize<T>(payload: ZLinkEncodedPayload, type: Type<T>): T {
    const protobufType = frameworkProtobufMessageTypes.ofDeclaredType(type);
    if (protobufType === undefined) {
      throw new TypeError('The declared payload type is not a protobufjs generated message class.');
    }
    const bytes = payload.view();
    const reflectionType = protobufType.$type;
    if (
      Reader.discardUnknown === false ||
      reflectionType?.ctor !== protobufType ||
      !(reflectionType instanceof ProtobufReflectionType)
    ) {
      // Static modules have no field schema, and another protobufjs installation
      // controls its own unknown-field policy. An owned input also covers retained
      // unknown fields, which have no schema path.
      return protobufType.decode(copyBytes(bytes)) as T;
    }
    const input = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const decoded = protobufType.decode(input);
    const fields = byteFieldPlans.get(protobufType) ?? planByteFields(reflectionType);
    if (fields.length !== 0)
      ownDecodedBytes(decoded as Record<string, unknown>, fields, input.buffer);
    return decoded as T;
  }
};

function planByteFields(root: ProtobufReflectionTypeLike): readonly ByteField[] {
  const plans = new Map<Function, ByteField[]>();
  const parents = new Map<readonly ByteField[], ByteField[][]>();
  const reachesBytes = new Set<readonly ByteField[]>();

  function visit(type: ProtobufReflectionTypeLike): readonly ByteField[] {
    const cached = byteFieldPlans.get(type.ctor);
    if (cached !== undefined) return cached;
    const pending = plans.get(type.ctor);
    if (pending !== undefined) return pending;

    const fields: ByteField[] = [];
    plans.set(type.ctor, fields);
    for (const field of type.fieldsArray) {
      const isBytes = field.type === 'bytes';
      const resolved = isBytes ? undefined : field.resolve().resolvedType;
      const messageType = isProtobufReflectionTypeLike(resolved) ? resolved : undefined;
      if (!isBytes && messageType === undefined) continue;
      const shape = { name: field.name, map: field.map === true, repeated: field.repeated };
      if (messageType === undefined) {
        fields.push(shape);
        reachesBytes.add(fields);
        continue;
      }
      const cachedChildren = byteFieldPlans.get(messageType.ctor);
      const children = cachedChildren ?? visit(messageType);
      fields.push({ ...shape, children });
      if (cachedChildren !== undefined && children.length !== 0) reachesBytes.add(children);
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
    byteFieldPlans.set(constructor, fields);
  }
  return rootFields;
}

function ownDecodedBytes(
  message: Record<string, unknown>,
  fields: readonly ByteField[],
  input: ArrayBufferLike
): void {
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

function copyBytes(value: Uint8Array): Buffer {
  const owned = Buffer.allocUnsafeSlow(value.byteLength);
  owned.set(value);
  return owned;
}

export function isProtobufjsGeneratedMessageType(type: Type): boolean {
  return frameworkProtobufMessageTypes.ofDeclaredType(type) !== undefined;
}
