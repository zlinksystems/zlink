export type ProtobufMessageConstructor = Function & {
  $type?: ProtobufReflectionTypeLike;
  getTypeUrl?(prefix: string): string;
  encode(value: unknown): { finish(): Uint8Array };
  decode(bytes: Uint8Array): unknown;
};

export type ProtobufReflectionTypeLike = {
  fields: Record<string, unknown>;
  fieldsArray: readonly ProtobufReflectionFieldLike[];
  ctor: Function;
  fullName?: string;
  encode?: unknown;
  decode?: unknown;
};

export type ProtobufReflectionFieldLike = {
  name: string;
  type: string;
  map?: boolean;
  repeated: boolean;
  resolvedType?: unknown;
  resolve(): ProtobufReflectionFieldLike;
};

/** Recognizes the message classes that protobufjs generates (framework API §12). */
export interface ProtobufMessageTypes {
  ofValue(value: unknown): ProtobufMessageConstructor | undefined;
  ofDeclaredType(type: unknown): ProtobufMessageConstructor | undefined;
}

/** @internal The platform setup point decides how a failed Writer probe is reported. */
export function createProtobufMessageTypes(
  onProbeFailed?: (constructor: Function, reason: string) => void
): ProtobufMessageTypes {
  const probed = new WeakMap<Function, boolean | 'probing'>();

  function ofValue(value: unknown): ProtobufMessageConstructor | undefined {
    if (value === null || typeof value !== 'object') return undefined;
    const constructor = (value as { constructor?: unknown }).constructor;
    if (constructor === Object || constructor === Array) return undefined;
    const type = ofDeclaredType(constructor);
    return type !== undefined && value instanceof (constructor as Function) ? type : undefined;
  }

  function ofDeclaredType(type: unknown): ProtobufMessageConstructor | undefined {
    if (isProtobufReflectionTypeLike(type)) {
      const constructor = type.ctor;
      return isGeneratedConstructor(constructor, type) ? constructor : undefined;
    }
    return isGeneratedConstructor(type) ? type : undefined;
  }

  function isGeneratedConstructor(
    value: unknown,
    expectedType?: ProtobufReflectionTypeLike
  ): value is ProtobufMessageConstructor {
    if (typeof value !== 'function') return false;
    const candidate = value as Partial<ProtobufMessageConstructor>;
    if (typeof candidate.encode !== 'function' || typeof candidate.decode !== 'function')
      return false;
    const prototype = (value as { prototype?: unknown }).prototype;
    const generatedType = candidate.$type;
    const linkedReflectionType =
      isProtobufReflectionTypeLike(generatedType) &&
      generatedType.ctor === value &&
      (expectedType === undefined || generatedType === expectedType) &&
      prototype !== null &&
      typeof prototype === 'object' &&
      Object.prototype.hasOwnProperty.call(prototype, '$type') &&
      (prototype as { $type?: unknown }).$type === generatedType;
    const ownsCodecMethods =
      Object.prototype.hasOwnProperty.call(value, 'encode') &&
      Object.prototype.hasOwnProperty.call(value, 'decode');
    if (linkedReflectionType) return ownsCodecMethods;
    if (expectedType !== undefined) return false;
    return probeStaticType(value, ownsCodecMethods ? candidate.encode : undefined, prototype);
  }

  function probeStaticType(
    constructor: Function,
    encode: ProtobufMessageConstructor['encode'] | undefined,
    prototype: unknown
  ): boolean {
    const cached = probed.get(constructor);
    if (cached === true || cached === false) return cached;
    if (cached === 'probing') {
      throw new TypeError('Protobuf Writer detection cannot re-enter for the same class.');
    }

    let matches = false;
    let reason = 'invalid_writer';
    probed.set(constructor, 'probing');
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
    probed.set(constructor, matches);
    if (!matches) onProbeFailed?.(constructor, reason);
    return matches;
  }

  return { ofValue, ofDeclaredType };
}

/** The classes the portable JSON codec recognizes. */
export const protobufMessageTypes = createProtobufMessageTypes();

export function isProtobufReflectionTypeLike(value: unknown): value is ProtobufReflectionTypeLike {
  if (value === null || typeof value !== 'object') return false;
  const candidate = value as Partial<ProtobufReflectionTypeLike>;
  return (
    typeof candidate.fields === 'object' &&
    typeof candidate.ctor === 'function' &&
    typeof candidate.encode === 'function' &&
    typeof candidate.decode === 'function'
  );
}

/** Fails when `ofValue` found a message in a value to encode. */
export function rejectProtobufEncode(
  type: ProtobufMessageConstructor | undefined,
  codec = 'framework-json-v1'
): void {
  if (type === undefined) return;
  throw new TypeError(
    `${codec} does not accept Protobuf message '${protobufMessageName(type)}'. ` +
      'If it is inside another value, send it as the message itself. ' +
      'If it is the whole value, send it with the Protobuf codec.'
  );
}

/** Fails when a value is a Protobuf message or a Map/Set holding one. */
export function rejectProtobufAt(
  value: unknown,
  codec = 'framework-json-v1',
  types: ProtobufMessageTypes = protobufMessageTypes
): void {
  if (value === null || typeof value !== 'object') return;
  const constructor = (value as { constructor?: unknown }).constructor;
  if (constructor === Object || constructor === Array) return;
  rejectProtobufEncode(types.ofValue(value), codec);
  if (value instanceof Map || value instanceof Set) {
    rejectProtobufInside(value, codec, types);
  }
}

/** Fails when a Protobuf message sits inside a value, including Map keys/values and Set items. */
export function rejectProtobufInside(
  value: unknown,
  codec = 'framework-json-v1',
  types: ProtobufMessageTypes = protobufMessageTypes,
  seen: Set<object> = new Set()
): void {
  if (value === null || typeof value !== 'object' || ArrayBuffer.isView(value)) return;
  if (seen.has(value)) return;
  seen.add(value);
  if (value instanceof Map) {
    for (const [key, item] of value) {
      rejectProtobufInsideItem(key, codec, types, seen);
      rejectProtobufInsideItem(item, codec, types, seen);
    }
    return;
  }
  if (value instanceof Set) {
    for (const item of value) {
      rejectProtobufInsideItem(item, codec, types, seen);
    }
    return;
  }
  for (const item of Object.values(value)) {
    rejectProtobufInsideItem(item, codec, types, seen);
  }
}

function rejectProtobufInsideItem(
  item: unknown,
  codec: string,
  types: ProtobufMessageTypes,
  seen: Set<object>
): void {
  rejectProtobufEncode(types.ofValue(item), codec);
  rejectProtobufInside(item, codec, types, seen);
}

/** Fails when `ofDeclaredType` found a message class to decode into. */
export function rejectProtobufDecode(
  type: ProtobufMessageConstructor | undefined,
  codec = 'framework-json-v1',
  format = 'JSON'
): void {
  if (type === undefined) return;
  throw new TypeError(
    `${codec} cannot decode Protobuf message '${protobufMessageName(type)}'. ` +
      `The payload or reply arrived as ${format}; ` +
      'its sender must send the message itself with the Protobuf codec.'
  );
}

function protobufMessageName(type: ProtobufMessageConstructor): string {
  // A reflection class has no function name and a minified static class has a short one.
  const name = type.$type?.fullName ?? type.getTypeUrl?.('') ?? type.name;
  return name.replace(/^[./]/u, '');
}
