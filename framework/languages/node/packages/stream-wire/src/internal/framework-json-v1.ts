import { isPrototypeKey, type ZLinkJsonSchema } from './json-contract';
import {
  protobufMessageTypes,
  rejectProtobufAt,
  rejectProtobufEncode,
  type ProtobufMessageTypes
} from './protobuf-message-type';

export const FRAMEWORK_JSON_V1_PROFILE = 'framework-json-v1';

const SIGNED_64_MIN = -(1n << 63n);
const UNSIGNED_64_MAX = (1n << 64n) - 1n;

type JsonReplacer = (this: unknown, key: string, value: unknown) => unknown;

export interface FrameworkJsonParseOptions {
  readonly rejectPropertyName?: (name: string) => boolean;
  readonly onDuplicateProperty?: (name: string, path: readonly string[]) => void;
}

interface JsonValuePolicy {
  readonly encodeBytes: (bytes: Uint8Array) => string;
  readonly protobufTypes: ProtobufMessageTypes;
}

interface JsonPrimitiveBrands {
  isNumberObject(value: object): boolean;
  isStringObject(value: object): boolean;
  isBooleanObject(value: object): boolean;
  isBoxedPrimitive?(value: unknown): boolean;
  isProxy?(value: unknown): boolean;
}

const booleanValueOf = Boolean.prototype.valueOf;
const apply = Reflect.apply;
const hasOwn = Object.prototype.hasOwnProperty;
const MAX_PLAIN_JSON_DEPTH = 32;

export const stringifyFrameworkJsonV1 = createFrameworkJsonV1Stringifier(encodeBase64);

/** @internal Configures platform-specific primitives while keeping JSON policy shared. */
export function createFrameworkJsonV1Stringifier(
  encodeBytes: (bytes: Uint8Array) => string,
  primitiveBrands?: JsonPrimitiveBrands,
  protobufTypes: ProtobufMessageTypes = protobufMessageTypes
) {
  const policy: JsonValuePolicy = { encodeBytes, protobufTypes };

  // The shared codec also runs in browser bundles, so the platform setup point
  // supplies Node's wrapper brand checks only to the Node framework stringifier.
  // JSON.stringify has already called toJSON. Read the raw source from the
  // holder, including the root wrapper, before applying the shared policy.
  function frameworkJsonV1Replacer(
    this: Record<string, unknown>,
    key: string,
    item: unknown
  ): unknown {
    return frameworkJsonV1Value(this[key], item, policy);
  }

  return function stringifyFrameworkJsonV1(
    value: unknown,
    schema?: ZLinkJsonSchema,
    replacer?: JsonReplacer
  ): string {
    if (value === undefined || typeof value === 'function' || typeof value === 'symbol') {
      throw new TypeError('framework-json-v1 payload is not a JSON value.');
    }
    if (schema !== undefined) {
      return primitiveBrands === undefined
        ? stringifyAndValidate(value, schema, policy, replacer, frameworkJsonV1Replacer)
        : stringifyWithSchema(value, schema, policy, replacer, primitiveBrands);
    }
    return stringifyProjectedJson(value, policy, replacer, frameworkJsonV1Replacer);
  };
}

function stringifyProjectedJson(
  value: unknown,
  policy: JsonValuePolicy,
  replacer: JsonReplacer | undefined,
  defaultReplacer: (key: string, value: unknown) => unknown
): string {
  if (replacer !== undefined) return stringifyWithReplacer(value, replacer, policy);
  return JSON.stringify(value, defaultReplacer);
}

function rejectCustomToJson(obj: object, key: string): void {
  const toJson = (obj as { readonly toJSON?: unknown }).toJSON;
  if (typeof toJson === 'function') {
    toJson.call(obj, key);
    throw new TypeError('framework-json-v1 does not implicitly invoke custom toJSON methods.');
  }
}

function stringifyAndValidate(
  value: unknown,
  schema: ZLinkJsonSchema,
  policy: JsonValuePolicy,
  replacer: JsonReplacer | undefined,
  defaultReplacer: (key: string, value: unknown) => unknown
): string {
  const encoded = stringifyProjectedJson(value, policy, replacer, defaultReplacer);
  visitJsonWireValue(JSON.parse(encoded), schema, '$');
  return encoded;
}

// Keep custom callback captures off the default encoding path.
function stringifyWithReplacer(
  value: unknown,
  replacer: JsonReplacer,
  policy: JsonValuePolicy
): string {
  return JSON.stringify(value, function (key, item) {
    const transformed = applyReplacer(this, key, item, replacer, policy);
    return frameworkJsonV1Value(transformed, transformed, policy);
  });
}

// JSON.stringify calls toJSON before the replacer. When the replacer returns that
// result unchanged, only the holder still has the Protobuf message it came from.
function applyReplacer(
  holder: Record<string, unknown>,
  key: string,
  item: unknown,
  replacer: JsonReplacer,
  policy: JsonValuePolicy
): unknown {
  const transformed = replacer.call(holder, key, item);
  if (transformed === item && typeof item === 'object' && item !== null) {
    rejectProtobufEncode(policy.protobufTypes.ofValue(holder[key]));
  }
  return transformed;
}

type JsonWireSchema = Exclude<ZLinkJsonSchema, { type: 'nullable' }>;

type JsonContainerSchema = Extract<ZLinkJsonSchema, { type: 'object' | 'record' | 'array' }>;

interface JsonEncodeFrame {
  readonly holder: object;
  readonly parent: JsonEncodeFrame | undefined;
  readonly schema: JsonContainerSchema | undefined;
  readonly path: string;
  readonly seen: Set<string> | undefined;
  error: unknown;
}

function stringifyWithSchema(
  value: unknown,
  schema: ZLinkJsonSchema,
  policy: JsonValuePolicy,
  replacer: JsonReplacer | undefined,
  primitiveBrands: JsonPrimitiveBrands
): string {
  let frame: JsonEncodeFrame | undefined;
  let error: unknown;

  function finishFrame(current: JsonEncodeFrame): JsonEncodeFrame | undefined {
    // The old object validator reported missing required keys before checking
    // emitted values. Stringify can only tell us which keys survived on exit.
    if (current.schema?.type === 'object') {
      for (const name of current.schema.required) {
        if (!current.seen!.has(name)) {
          current.error = requiredPropertyError(current.path, name);
          break;
        }
      }
    }
    const parent = current.parent;
    if (parent === undefined) error = current.error;
    else parent.error ??= current.error;
    return parent;
  }

  const encoded = JSON.stringify(value, function (key, item: unknown) {
    const transformed =
      replacer === undefined ? item : applyReplacer(this, key, item, replacer, policy);
    const source = replacer === undefined ? this[key] : transformed;
    const projected = unboxJsonPrimitive(
      frameworkJsonV1Value(source, transformed, policy),
      primitiveBrands
    );
    while (frame !== undefined && frame.holder !== this) frame = finishFrame(frame);

    const raw = isRawJson?.(projected) === true;
    const omitted =
      projected === undefined || typeof projected === 'function' || typeof projected === 'symbol';
    const holderSchema = frame?.schema;
    let expected: ZLinkJsonSchema | undefined;
    let path = '$';
    let failure: unknown;
    let container: JsonContainerSchema | undefined;

    if (frame === undefined) {
      expected = schema;
    } else if (frame.error === undefined || holderSchema?.type === 'object') {
      switch (holderSchema?.type) {
        case 'array':
          path = `${frame.path}[${key}]`;
          expected = holderSchema.items;
          break;
        case 'record':
          if (!omitted) {
            path = `${frame.path}.${key}`;
            expected = holderSchema.values;
          }
          break;
        case 'object':
          if (!omitted) {
            frame.seen!.add(key);
            if (frame.error === undefined) {
              path = `${frame.path}.${key}`;
              const property: unknown = Object.prototype.hasOwnProperty.call(
                holderSchema.properties,
                key
              )
                ? holderSchema.properties[key]
                : undefined;
              expected = property as ZLinkJsonSchema | undefined;
              if (property === undefined && holderSchema.additionalProperties === false) {
                failure = additionalPropertyError(path);
              }
            }
          }
          break;
      }
    }

    if (expected !== undefined) {
      const wireValue = raw
        ? readRawJsonScalar(projected.rawJSON)
        : jsonWireValue(projected, omitted);
      try {
        while (expected.type === 'nullable' && wireValue !== null) expected = expected.value;
        if (expected.type !== 'nullable') validateJsonWireValue(wireValue, expected, path);
        if (expected.type === 'array' || expected.type === 'record' || expected.type === 'object') {
          container = expected;
        }
      } catch (cause) {
        failure = cause;
      }
    }

    // Keep stringify failures ahead of schema failures, including inside
    // unknown properties. Only schema diagnostics are deferred.
    if (typeof projected === 'object' && projected !== null && !raw) {
      frame = {
        holder: projected,
        parent: frame,
        schema: container,
        path,
        seen: container?.type === 'object' ? new Set<string>() : undefined,
        error: failure
      };
    } else if (frame === undefined) {
      error = failure;
    } else {
      frame.error ??= failure;
    }
    return projected;
  }) as string | undefined;

  if (encoded === undefined) throw new SyntaxError('"undefined" is not valid JSON');
  while (frame !== undefined) frame = finishFrame(frame);
  if (error !== undefined) throw error;
  return encoded;
}

const isRawJson = (
  JSON as typeof JSON & {
    isRawJSON?: (value: unknown) => value is { rawJSON: string };
  }
).isRawJSON;

function unboxJsonPrimitive(value: unknown, primitiveBrands: JsonPrimitiveBrands): unknown {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return value;
  if (primitiveBrands.isNumberObject(value)) return +(value as unknown as number);
  if (primitiveBrands.isStringObject(value)) return String(value);
  if (primitiveBrands.isBooleanObject(value)) return apply(booleanValueOf, value, []);
  return value;
}

function jsonWireValue(value: unknown, omitted: boolean): unknown {
  return omitted || (typeof value === 'number' && !Number.isFinite(value)) ? null : value;
}

function readRawJsonScalar(text: string): unknown {
  // The native raw JSON constructor has already checked the scalar syntax.
  switch (text[0]) {
    case '"':
      return JSON.parse(text);
    case 'n':
      return null;
    case 't':
      return true;
    case 'f':
      return false;
    default:
      return Number(text);
  }
}

function frameworkJsonV1Value(source: unknown, item: unknown, policy: JsonValuePolicy): unknown {
  if (typeof source === 'number' && !Number.isFinite(source)) {
    throw new TypeError('framework-json-v1 only accepts finite JSON numbers.');
  }
  if (typeof source === 'bigint') {
    if (source < SIGNED_64_MIN || source > UNSIGNED_64_MAX) {
      throw new RangeError('framework-json-v1 64-bit integer is outside the supported range.');
    }
    return source.toString(10);
  }
  if (source instanceof Uint8Array) {
    return policy.encodeBytes(source);
  }
  if (source instanceof Date) {
    throw new TypeError('framework-json-v1 does not implicitly encode Date values.');
  }
  if (typeof source === 'object' && source !== null) {
    rejectProtobufAt(source, FRAMEWORK_JSON_V1_PROFILE, policy.protobufTypes);
    if (typeof (source as { readonly toJSON?: unknown }).toJSON === 'function') {
      throw new TypeError('framework-json-v1 does not implicitly invoke custom toJSON methods.');
    }
  }
  return item;
}

const DEFAULT_PARSE_OPTIONS = Object.freeze({});

const COMPACT_LENGTH_UNKNOWN = -1;
// Synchronous counter populated by minCompactLength when it visits the whole tree.
let lastCompactKeyCount = 0;

export function parseFrameworkJsonV1(
  text: string,
  options: FrameworkJsonParseOptions = DEFAULT_PARSE_OPTIONS,
  schema?: ZLinkJsonSchema,
  reviver?: (this: unknown, key: string, value: unknown) => unknown,
  decodeBytes: (value: string) => Uint8Array = decodeBase64
): unknown {
  if (text.charCodeAt(0) === 0xfeff) {
    throw new SyntaxError('framework-json-v1 does not allow a UTF-8 BOM.');
  }
  let fastParsed: unknown;
  let fastOk = false;
  if (
    reviver === undefined &&
    typeof text === 'string' &&
    options.onDuplicateProperty === undefined &&
    (options.rejectPropertyName === undefined || options.rejectPropertyName === isPrototypeKey)
  ) {
    try {
      const value: unknown = JSON.parse(text);
      const checkProto = options.rejectPropertyName === isPrototypeKey;
      // Every surviving JSON token consumes at least its compact unescaped length in text.
      // Matching text.length proves zero duplicates, zero escapes, zero forbidden keys, and
      // finite numbers without re-scanning text or any string contents.
      lastCompactKeyCount = 0;
      const compactLen = minCompactLength(value, checkProto);
      if (compactLen === text.length) {
        fastParsed = value;
        fastOk = true;
      } else if (compactLen !== Number.NEGATIVE_INFINITY) {
        const firstColon = text.indexOf(':');
        if (firstColon === -1) {
          const parsedKeys =
            compactLen >= 0
              ? lastCompactKeyCount
              : countParsedKeys(value, options.rejectPropertyName);
          if (parsedKeys === 0) {
            fastParsed = value;
            fastOk = true;
          }
        } else {
          const firstEscape = text.indexOf('\\');
          if (firstEscape === -1) {
            // Without escapes, every ':' in valid JSON is either a member separator or
            // verbatim inside a string. Any duplicate drops at least one key and never
            // increases surviving string colons, so equality proves no duplicates exist.
            if (countParsedColons(value, checkProto) === countColons(text, firstColon)) {
              fastParsed = value;
              fastOk = true;
            }
          } else {
            const keyCount = countJsonKeys(text, firstEscape);
            // A duplicate, even an escaped alias, removes at least one key from the
            // parsed tree. Non-finite numbers and rejected property names return
            // -Infinity so they fall back to the wire-order scanner below.
            const parsedKeys =
              compactLen >= 0
                ? lastCompactKeyCount
                : countParsedKeys(value, options.rejectPropertyName);
            if (parsedKeys === keyCount) {
              fastParsed = value;
              fastOk = true;
            }
          }
        }
      }
    } catch (error) {
      if (!(
        error instanceof SyntaxError ||
        error instanceof TypeError ||
        error instanceof RangeError
      ))
        throw error;
    }
    // Replay malformed or ambiguous input in wire order so the earliest failure wins.
  }
  if (fastOk) {
    return schema === undefined
      ? fastParsed
      : visitJsonWireValue(fastParsed, schema, '$', decodeBytes, true);
  }
  new JsonPropertyScanner(text, options).scan(schema);
  const parsed = JSON.parse(text, reviver);
  return schema === undefined
    ? parsed
    : visitJsonWireValue(parsed, schema, '$', decodeBytes, reviver === undefined);
}

function minCompactNumberLength(value: number): number {
  if (!Number.isFinite(value)) return Number.NEGATIVE_INFINITY;
  if (Number.isInteger(value)) {
    if (value >= 0) {
      if (value < 10) return 1;
      if (value < 100) return 2;
      if (value < 1000) return 3;
      if (value < 1_000_000_000 && value % 10 !== 0) {
        if (value < 10_000) return 4;
        if (value < 100_000) return 5;
        if (value < 1_000_000) return 6;
        if (value < 10_000_000) return 7;
        if (value < 100_000_000) return 8;
        return 9;
      }
      return COMPACT_LENGTH_UNKNOWN;
    }
    if (value > -10) return 2;
    if (value > -100) return 3;
    if (value > -1000) return 4;
    if (value > -1_000_000_000 && value % 10 !== 0) {
      if (value > -10_000) return 5;
      if (value > -100_000) return 6;
      if (value > -1_000_000) return 7;
      if (value > -10_000_000) return 8;
      if (value > -100_000_000) return 9;
      return 10;
    }
  }
  return COMPACT_LENGTH_UNKNOWN;
}

function minCompactLength(value: unknown, checkProto: boolean): number {
  if (value === null) return 4;
  const type = typeof value;
  if (type === 'string') return (value as string).length + 2;
  if (type === 'number') return minCompactNumberLength(value as number);
  if (type === 'boolean') return value === true ? 4 : 5;
  if (type !== 'object') return COMPACT_LENGTH_UNKNOWN;
  if (Array.isArray(value)) {
    const len = value.length;
    if (len === 0) return 2;
    let total = len + 1;
    for (let i = 0; i < len; i++) {
      const item = value[i];
      if (item === null) {
        total += 4;
      } else {
        const itemType = typeof item;
        if (itemType === 'string') {
          total += (item as string).length + 2;
        } else if (itemType === 'number') {
          const n = minCompactNumberLength(item as number);
          if (n < 0) return n;
          total += n;
        } else if (itemType === 'boolean') {
          total += item === true ? 4 : 5;
        } else if (itemType === 'object') {
          const sub = minCompactLength(item, checkProto);
          if (sub < 0) return sub;
          total += sub;
        } else {
          return COMPACT_LENGTH_UNKNOWN;
        }
      }
    }
    return total;
  }
  const record = value as Record<string, unknown>;
  let total = 2;
  let count = 0;
  for (const name in record) {
    if (!hasOwn.call(record, name)) continue;
    if (checkProto && (name === '__proto__' || name === 'prototype' || name === 'constructor')) {
      return Number.NEGATIVE_INFINITY;
    }
    count++;
    lastCompactKeyCount++;
    total += name.length + 3;
    const item = record[name];
    if (item === null) {
      total += 4;
    } else {
      const itemType = typeof item;
      if (itemType === 'string') {
        total += (item as string).length + 2;
      } else if (itemType === 'number') {
        const n = minCompactNumberLength(item as number);
        if (n < 0) return n;
        total += n;
      } else if (itemType === 'boolean') {
        total += item === true ? 4 : 5;
      } else if (itemType === 'object') {
        const sub = minCompactLength(item, checkProto);
        if (sub < 0) return sub;
        total += sub;
      } else {
        return COMPACT_LENGTH_UNKNOWN;
      }
    }
  }
  if (count > 1) total += count - 1;
  return total;
}

function countColons(text: string, startIndex: number): number {
  let count = 0;
  let pos = startIndex;
  while (pos !== -1) {
    count++;
    pos = text.indexOf(':', pos + 1);
  }
  return count;
}

function countParsedColons(value: unknown, checkProto: boolean): number {
  if (value === null) return 0;
  const type = typeof value;
  if (type === 'string') {
    const pos = (value as string).indexOf(':');
    return pos === -1 ? 0 : countColons(value as string, pos);
  }
  if (type === 'number') return Number.isFinite(value) ? 0 : Number.NEGATIVE_INFINITY;
  if (type !== 'object') return 0;
  let count = 0;
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      const item = value[i];
      const itemType = typeof item;
      if (itemType === 'string') {
        const pos = (item as string).indexOf(':');
        if (pos !== -1) count += countColons(item as string, pos);
      } else if (itemType === 'number') {
        if (!Number.isFinite(item)) return Number.NEGATIVE_INFINITY;
      } else if (itemType === 'object' && item !== null) {
        const sub = countParsedColons(item, checkProto);
        if (sub < 0) return sub;
        count += sub;
      }
    }
    return count;
  }
  const record = value as Record<string, unknown>;
  for (const name in record) {
    if (!hasOwn.call(record, name)) continue;
    if (checkProto && (name === '__proto__' || name === 'prototype' || name === 'constructor')) {
      return Number.NEGATIVE_INFINITY;
    }
    count++;
    const keyColon = name.indexOf(':');
    if (keyColon !== -1) count += countColons(name, keyColon);
    const item = record[name];
    const itemType = typeof item;
    if (itemType === 'string') {
      const pos = (item as string).indexOf(':');
      if (pos !== -1) count += countColons(item as string, pos);
    } else if (itemType === 'number') {
      if (!Number.isFinite(item)) return Number.NEGATIVE_INFINITY;
    } else if (itemType === 'object' && item !== null) {
      const sub = countParsedColons(item, checkProto);
      if (sub < 0) return sub;
      count += sub;
    }
  }
  return count;
}

function countJsonKeys(text: string, firstEscape: number): number {
  let nextEscape = firstEscape;
  const len = text.length;
  let keys = 0;
  let pos = text.indexOf('"');
  while (pos !== -1) {
    // In valid JSON, escapes appear only inside strings and nextEscape moves past each string, so pos < nextEscape always holds.
    let end = text.indexOf('"', pos + 1);
    if (nextEscape !== -1 && end > nextEscape) {
      let i = nextEscape;
      end = len;
      while (i < len) {
        const ch = text.charCodeAt(i++);
        if (ch === 0x5c) i++;
        else if (ch === 0x22) {
          end = i - 1;
          break;
        }
      }
      nextEscape = text.indexOf('\\', end + 1);
    }
    let next = end + 1;
    let code = text.charCodeAt(next);
    if (code === 0x3a) {
      keys++;
    } else if (code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d) {
      do {
        code = text.charCodeAt(++next);
      } while (code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d);
      if (code === 0x3a) keys++;
    }
    pos = text.indexOf('"', next);
  }
  return keys;
}

function countParsedKeys(value: unknown, reject?: (name: string) => boolean): number {
  if (value === null) return 0;
  const type = typeof value;
  if (type === 'number') return Number.isFinite(value) ? 0 : Number.NEGATIVE_INFINITY;
  if (type !== 'object') return 0;
  let count = 0;
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      const sub = countParsedKeys(value[i], reject);
      if (sub < 0) return sub;
      count += sub;
    }
    return count;
  }
  const record = value as Record<string, unknown>;
  for (const name in record) {
    if (!hasOwn.call(record, name)) continue;
    if (reject !== undefined && reject(name)) return Number.NEGATIVE_INFINITY;
    count++;
    const sub = countParsedKeys(record[name], reject);
    if (sub < 0) return sub;
    count += sub;
  }
  return count;
}

//  Sticky pattern shared across scans; matching happens synchronously so the
//  mutable lastIndex never crosses calls.
const NUMBER_TOKEN_PATTERN = /-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/uy;

const BASE64_PATTERN = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/u;
const INT32_MIN = -2_147_483_648;
const INT32_MAX = 2_147_483_647;
const UINT32_MAX = 4_294_967_295;

function formatWirePath(path: string, segment?: string | number): string {
  if (segment === undefined) return path;
  return typeof segment === 'number' ? `${path}[${segment}]` : `${path}.${segment}`;
}

function validateJsonWireValue(
  value: unknown,
  schema: JsonWireSchema,
  path: string,
  segment?: string | number
): unknown {
  switch (schema.type) {
    case 'boolean':
      if (typeof value !== 'boolean') schemaFailure(formatWirePath(path, segment), 'a boolean');
      return value;
    case 'string':
      if (typeof value !== 'string') schemaFailure(formatWirePath(path, segment), 'a string');
      return value;
    case 'number':
      if (typeof value !== 'number' || !Number.isFinite(value))
        schemaFailure(formatWirePath(path, segment), 'a finite number');
      return value;
    case 'int32':
      if (
        !Number.isInteger(value) ||
        (value as number) < INT32_MIN ||
        (value as number) > INT32_MAX
      ) {
        schemaFailure(formatWirePath(path, segment), 'an int32 JSON number');
      }
      return value;
    case 'uint32':
      if (!Number.isInteger(value) || (value as number) < 0 || (value as number) > UINT32_MAX) {
        schemaFailure(formatWirePath(path, segment), 'a uint32 JSON number');
      }
      return value;
    case 'int64':
      return validateDecimalInteger(value, formatWirePath(path, segment), true);
    case 'uint64':
      return validateDecimalInteger(value, formatWirePath(path, segment), false);
    case 'bytes': {
      if (typeof value !== 'string' || !BASE64_PATTERN.test(value)) {
        schemaFailure(formatWirePath(path, segment), 'padded RFC 4648 base64');
      }
      if (!hasCanonicalBase64Padding(value as string))
        schemaFailure(formatWirePath(path, segment), 'canonical padded RFC 4648 base64');
      return value;
    }
    case 'enum':
      if (typeof value !== 'string' || !schema.names.includes(value)) {
        schemaFailure(formatWirePath(path, segment), `one of ${schema.names.join(', ')}`);
      }
      return value;
    case 'array':
      if (!Array.isArray(value)) schemaFailure(formatWirePath(path, segment), 'an array');
      return value;
    case 'record':
    case 'object':
      if (!isJsonObject(value)) schemaFailure(formatWirePath(path, segment), 'an object');
      return value;
  }
}

function visitJsonWireValue(
  value: unknown,
  schema: ZLinkJsonSchema,
  path: string,
  decodeBytes?: (value: string) => Uint8Array,
  inPlace = false,
  segment?: string | number
): unknown {
  if (schema.type === 'nullable') {
    return value === null
      ? null
      : visitJsonWireValue(value, schema.value, path, decodeBytes, inPlace, segment);
  }
  const validated = validateJsonWireValue(value, schema, path, segment);
  switch (schema.type) {
    case 'bytes':
      // The selected decoder returns fresh storage owned by this value.
      return decodeBytes === undefined ? value : decodeBytes(validated as string);
    case 'int64':
    case 'uint64':
      return decodeBytes === undefined ? value : validated;
    case 'array': {
      const items = value as unknown[];
      const currentPath = formatWirePath(path, segment);
      if (inPlace) {
        for (let index = 0; index < items.length; index++) {
          const item = items[index];
          const visited = visitJsonWireValue(
            item,
            schema.items,
            currentPath,
            decodeBytes,
            true,
            index
          );
          if (visited !== item) items[index] = visited;
        }
        return items;
      }
      const result = new Array<unknown>(items.length);
      for (let index = 0; index < items.length; index++) {
        result[index] = visitJsonWireValue(
          items[index],
          schema.items,
          currentPath,
          decodeBytes,
          false,
          index
        );
      }
      return result;
    }
    case 'record': {
      const input = value as Record<string, unknown>;
      const currentPath = formatWirePath(path, segment);
      // Preserve copy-assignment semantics when an own __proto__ key is present.
      if (inPlace && !hasOwn.call(input, '__proto__')) {
        for (const name in input) {
          if (!hasOwn.call(input, name)) continue;
          const item = input[name];
          const visited = visitJsonWireValue(
            item,
            schema.values,
            currentPath,
            decodeBytes,
            true,
            name
          );
          if (visited !== item) input[name] = visited;
        }
        return input;
      }
      const result: Record<string, unknown> = {};
      for (const name in input) {
        if (!hasOwn.call(input, name)) continue;
        result[name] = visitJsonWireValue(
          input[name],
          schema.values,
          currentPath,
          decodeBytes,
          false,
          name
        );
      }
      return result;
    }
    case 'object': {
      const input = value as Record<string, unknown>;
      const currentPath = formatWirePath(path, segment);
      const properties = schema.properties;
      const required = schema.required;
      for (let index = 0; index < required.length; index++) {
        const name = required[index]!;
        if (!hasOwn.call(input, name)) {
          throw requiredPropertyError(currentPath, name);
        }
      }
      // Preserve copy-assignment semantics when an own __proto__ key is present.
      if (inPlace && !hasOwn.call(input, '__proto__')) {
        let result: Record<string, unknown> | undefined;
        for (const name in input) {
          if (!hasOwn.call(input, name)) continue;
          const hasPropertySchema = hasOwn.call(properties, name);
          const propertySchema: unknown = hasPropertySchema ? properties[name] : undefined;
          if (!hasPropertySchema || propertySchema === undefined) {
            if (schema.additionalProperties === false) {
              throw additionalPropertyError(`${currentPath}.${name}`);
            }
            if (result === undefined) {
              result = {};
              for (const prev in input) {
                if (prev === name) break;
                if (hasOwn.call(input, prev) && hasOwn.call(properties, prev)) {
                  result[prev] = input[prev];
                }
              }
            }
            continue;
          }
          const orig = input[name];
          const visited = visitJsonWireValue(
            orig,
            propertySchema as ZLinkJsonSchema,
            currentPath,
            decodeBytes,
            true,
            name
          );
          if (result !== undefined) {
            result[name] = visited;
          } else if (visited !== orig) {
            input[name] = visited;
          }
        }
        return result ?? input;
      }
      const result: Record<string, unknown> = {};
      for (const name in input) {
        if (!hasOwn.call(input, name)) continue;
        const hasPropertySchema = hasOwn.call(properties, name);
        const propertySchema: unknown = hasPropertySchema ? properties[name] : undefined;
        if (!hasPropertySchema || propertySchema === undefined) {
          if (schema.additionalProperties === false) {
            throw additionalPropertyError(`${currentPath}.${name}`);
          }
          continue;
        }
        result[name] = visitJsonWireValue(
          input[name],
          propertySchema as ZLinkJsonSchema,
          currentPath,
          decodeBytes,
          false,
          name
        );
      }
      return result;
    }
    default:
      return validated;
  }
}

function requiredPropertyError(path: string, name: string): TypeError {
  return new TypeError(`framework-json-v1 required property '${path}.${name}' is missing.`);
}

function additionalPropertyError(path: string): TypeError {
  return new TypeError(`framework-json-v1 property '${path}' is not allowed.`);
}

function validateDecimalInteger(value: unknown, path: string, signed: boolean): bigint {
  if (typeof value !== 'string' || !/^(?:0|[1-9][0-9]*|-[1-9][0-9]*)$/u.test(value)) {
    schemaFailure(
      path,
      signed ? 'a canonical int64 decimal string' : 'a canonical uint64 decimal string'
    );
  }
  const parsed = BigInt(value as string);
  const minimum = signed ? SIGNED_64_MIN : 0n;
  const maximum = signed ? (1n << 63n) - 1n : UNSIGNED_64_MAX;
  if (parsed < minimum || parsed > maximum)
    schemaFailure(path, signed ? 'an int64 value' : 'a uint64 value');
  return parsed;
}

function isJsonObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function schemaFailure(path: string, expected: string): never {
  throw new TypeError(`framework-json-v1 value '${path}' must be ${expected}.`);
}

interface KnownProperty {
  readonly schema: ZLinkJsonSchema;
  readonly mask: number;
}

const propertyPlans = new WeakMap<object, ReadonlyMap<string, KnownProperty>>();

function knownProperties(
  properties: Readonly<Record<string, ZLinkJsonSchema>>
): ReadonlyMap<string, KnownProperty> {
  const cached = propertyPlans.get(properties);
  if (cached !== undefined) return cached;
  const plan = new Map<string, KnownProperty>();
  let index = 0;
  for (const [name, schema] of Object.entries(properties)) {
    plan.set(name, { schema, mask: index >= 32 ? 0 : 1 << index });
    index++;
  }
  if (Object.isFrozen(properties)) propertyPlans.set(properties, plan);
  return plan;
}

class JsonPropertyScanner {
  private index = 0;
  private readonly firstEscape: number;

  constructor(
    private readonly text: string,
    private readonly options: FrameworkJsonParseOptions
  ) {
    const escape = text.indexOf('\\');
    this.firstEscape = escape === -1 ? text.length : escape;
  }

  scan(schema?: ZLinkJsonSchema): void {
    this.scanValue(this.options.onDuplicateProperty === undefined ? undefined : [], schema);
    this.skipWhitespace();
    if (this.index !== this.text.length) this.fail('trailing data');
  }

  private scanValue(path: readonly string[] | undefined, schema?: ZLinkJsonSchema): void {
    this.skipWhitespace();
    const token = this.text[this.index];
    if (token === '{' || token === '[') {
      while (schema?.type === 'nullable') schema = schema.value;
      return token === '{'
        ? this.scanObject(path, schema)
        : this.scanArray(path, schema?.type === 'array' ? schema.items : undefined);
    }
    if (token === '"') {
      this.scanString(false);
      return;
    }
    if (token === 't') return this.scanLiteral('true');
    if (token === 'f') return this.scanLiteral('false');
    if (token === 'n') return this.scanLiteral('null');
    this.scanNumber();
  }

  private scanObject(path: readonly string[] | undefined, schema?: ZLinkJsonSchema): void {
    this.index++;
    this.skipWhitespace();
    if (this.text[this.index] === '}') {
      this.index++;
      return;
    }
    const plan = schema?.type === 'object' ? knownProperties(schema.properties) : undefined;
    const recordValue = schema?.type === 'record' ? schema.values : undefined;
    let seen = 0;
    let other: Set<string> | undefined;
    for (;;) {
      if (this.text[this.index] !== '"') this.fail('object property name');
      const property = this.scanString(true)!;
      const known = plan?.get(property);
      const mask = known?.mask ?? 0;
      let duplicate: boolean;
      if (mask === 0) {
        other ??= new Set();
        duplicate = other.has(property);
        other.add(property);
      } else {
        duplicate = (seen & mask) !== 0;
        seen |= mask;
      }
      if (duplicate) {
        if (this.options.onDuplicateProperty !== undefined) {
          this.options.onDuplicateProperty(property, path ?? []);
        } else {
          throw new SyntaxError(`framework-json-v1 duplicate property '${property}'.`);
        }
      }
      if (this.options.rejectPropertyName?.(property) === true) {
        throw new SyntaxError(`framework-json-v1 property '${property}' is not allowed.`);
      }
      const childSchema = known?.schema ?? recordValue;
      this.skipWhitespace();
      if (this.text[this.index] !== ':') this.fail("':' after object property");
      this.index++;
      this.scanValue(path === undefined ? undefined : [...path, property!], childSchema);
      this.skipWhitespace();
      const delimiter = this.text[this.index++];
      if (delimiter === '}') return;
      if (delimiter !== ',') this.fail("',' or '}' after object property");
      this.skipWhitespace();
    }
  }

  private scanArray(path: readonly string[] | undefined, itemSchema?: ZLinkJsonSchema): void {
    this.index++;
    this.skipWhitespace();
    if (this.text[this.index] === ']') {
      this.index++;
      return;
    }
    for (;;) {
      this.scanValue(path === undefined ? undefined : [...path, '[]'], itemSchema);
      this.skipWhitespace();
      const delimiter = this.text[this.index++];
      if (delimiter === ']') return;
      if (delimiter !== ',') this.fail("',' or ']' after array item");
    }
  }

  private scanString(readProperty: boolean): string | undefined {
    const text = this.text;
    const start = this.index;
    let index = start + 1;
    //  Before the first backslash of the document every token ends at the
    //  next quote, so native search finds it; later tokens walk the escapes.
    const end = text.indexOf('"', index);
    if (end !== -1 && end < this.firstEscape) {
      this.index = end + 1;
      return readProperty ? text.slice(index, end) : undefined;
    }
    let sawEscape = false;
    for (;;) {
      if (index >= text.length) {
        this.index = index;
        this.fail('unterminated string');
      }
      const character = text[index++];
      if (character === '"') {
        this.index = index;
        if (sawEscape) return JSON.parse(text.slice(start, index)) as string;
        return readProperty ? text.slice(start + 1, index - 1) : undefined;
      }
      if (character === '\\') {
        sawEscape = true;
        if (index >= text.length) {
          this.index = index;
          this.fail('unterminated escape');
        }
        if (text[index++] === 'u') index += 4;
      }
    }
  }

  private scanLiteral(value: 'true' | 'false' | 'null'): void {
    if (!this.text.startsWith(value, this.index)) this.fail(value);
    this.index += value.length;
  }

  private scanNumber(): void {
    NUMBER_TOKEN_PATTERN.lastIndex = this.index;
    const match = NUMBER_TOKEN_PATTERN.exec(this.text);
    if (match === null) this.fail('JSON value');
    if (!Number.isFinite(Number(match[0]))) {
      throw new TypeError('framework-json-v1 only accepts finite JSON numbers.');
    }
    this.index += match[0].length;
  }

  private skipWhitespace(): void {
    for (;;) {
      const code = this.text.charCodeAt(this.index);
      if (code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d) {
        this.index += 1;
        continue;
      }
      return;
    }
  }

  private fail(expected: string): never {
    throw new SyntaxError(`framework-json-v1 expected ${expected} at offset ${this.index}.`);
  }
}

const BASE64_STRING_CHUNK_BYTES = 8192;
const BASE64_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';

/**
 * Padded RFC 4648 text that matches BASE64_PATTERN is canonical exactly when
 * the bits after the last encoded byte are zero: the low four bits of the
 * symbol before `==`, or the low two bits of the symbol before `=`. Checking
 * those bits replaces re-encoding the decoded bytes for comparison.
 */
function hasCanonicalBase64Padding(value: string): boolean {
  if (value.endsWith('=='))
    return (BASE64_ALPHABET.indexOf(value.charAt(value.length - 3)) & 0x0f) === 0;
  if (value.endsWith('='))
    return (BASE64_ALPHABET.indexOf(value.charAt(value.length - 2)) & 0x03) === 0;
  return true;
}

function encodeBase64(bytes: Uint8Array): string {
  let binary = '';
  for (let offset = 0; offset < bytes.length; offset += BASE64_STRING_CHUNK_BYTES) {
    binary += String.fromCharCode(...bytes.subarray(offset, offset + BASE64_STRING_CHUNK_BYTES));
  }
  return btoa(binary);
}

function decodeBase64(value: string): Uint8Array {
  const binary = atob(value);
  const bytes = new Uint8Array(binary.length);
  for (let index = 0; index < binary.length; index++) bytes[index] = binary.charCodeAt(index);
  return bytes;
}

export interface JsonUtf8BufferOps<TBuffer extends Uint8Array = Uint8Array> {
  allocUnsafe(size: number): TBuffer;
  copy(
    source: TBuffer,
    target: TBuffer,
    targetStart: number,
    sourceStart: number,
    sourceEnd: number
  ): void;
  writeUtf8(target: TBuffer, value: string, offset: number, maxLength: number): number;
  byteLengthUtf8(value: string): number;
}

export interface FrameworkJsonV1Utf8Encoder<TBuffer extends Uint8Array = Uint8Array> {
  encode(value: unknown, schema?: ZLinkJsonSchema, replacer?: JsonReplacer): TBuffer;
  withBorrowed<TResult>(
    value: unknown,
    schema: ZLinkJsonSchema | undefined,
    fn: (bytes: Uint8Array) => TResult
  ): TResult;
}

interface Utf8WriteState<TBuffer extends Uint8Array> {
  buf: TBuffer;
  words: Int32Array | undefined;
  pos: number;
  ancestors: object[];
}

function makeWordsView(buf: Uint8Array): Int32Array | undefined {
  return (buf.byteOffset & 3) === 0
    ? new Int32Array(buf.buffer, buf.byteOffset, buf.byteLength >>> 2)
    : undefined;
}

/** @internal Creates a single-pass UTF-8 encoder that writes framework-json-v1 bytes directly. */
export function createFrameworkJsonV1Utf8Encoder<TBuffer extends Uint8Array>(
  encodeBytes: (bytes: Uint8Array) => string,
  utf8: JsonUtf8BufferOps<TBuffer>,
  primitiveBrands?: JsonPrimitiveBrands,
  protobufTypes: ProtobufMessageTypes = protobufMessageTypes
): FrameworkJsonV1Utf8Encoder<TBuffer> {
  const UTF8_SCRATCH_INITIAL_BYTES = 65_536;
  const UTF8_SCRATCH_MAX_RETAINED_BYTES = 1_048_576;
  const UTF8_DIRECT_SPECULATIVE_LIMIT = 16_384;
  const asciiEscapeTable = new Uint8Array(128);
  for (let code = 0; code < 0x20; code++) {
    asciiEscapeTable[code] = 1;
  }
  asciiEscapeTable[0x22] = 1;
  asciiEscapeTable[0x5c] = 1;

  const policy: JsonValuePolicy = { encodeBytes, protobufTypes };
  const stringify = createFrameworkJsonV1Stringifier(encodeBytes, primitiveBrands, protobufTypes);
  const initialScratch = utf8.allocUnsafe(UTF8_SCRATCH_INITIAL_BYTES);
  const sharedState: Utf8WriteState<TBuffer> = {
    buf: initialScratch,
    words: makeWordsView(initialScratch),
    pos: 0,
    ancestors: []
  };
  let scratchBusy = false;

  function frameworkJsonV1Replacer(
    this: Record<string, unknown>,
    key: string,
    item: unknown
  ): unknown {
    return frameworkJsonV1Value(this[key], item, policy);
  }

  function ensure(state: Utf8WriteState<TBuffer>, need: number): void {
    const required = state.pos + need;
    if (required <= state.buf.length) return;
    let nextLength = state.buf.length * 2;
    while (nextLength < required) {
      nextLength *= 2;
    }
    const grown = utf8.allocUnsafe(nextLength);
    utf8.copy(state.buf, grown, 0, 0, state.pos);
    state.buf = grown;
    state.words = makeWordsView(grown);
  }

  function writeRawStringUtf8(state: Utf8WriteState<TBuffer>, text: string): void {
    const byteLength = utf8.byteLengthUtf8(text);
    ensure(state, byteLength);
    state.pos += utf8.writeUtf8(state.buf, text, state.pos, byteLength);
  }

  function writeAscii(state: Utf8WriteState<TBuffer>, text: string): void {
    const len = text.length;
    if (state.pos + len > state.buf.length) ensure(state, len);
    const buf = state.buf;
    let pos = state.pos;
    for (let i = 0; i < len; i++) {
      buf[pos++] = text.charCodeAt(i);
    }
    state.pos = pos;
  }

  function writeTrue(state: Utf8WriteState<TBuffer>): void {
    if (state.pos + 4 > state.buf.length) ensure(state, 4);
    const buf = state.buf;
    let pos = state.pos;
    buf[pos++] = 0x74;
    buf[pos++] = 0x72;
    buf[pos++] = 0x75;
    buf[pos++] = 0x65;
    state.pos = pos;
  }

  function writeFalse(state: Utf8WriteState<TBuffer>): void {
    if (state.pos + 5 > state.buf.length) ensure(state, 5);
    const buf = state.buf;
    let pos = state.pos;
    buf[pos++] = 0x66;
    buf[pos++] = 0x61;
    buf[pos++] = 0x6c;
    buf[pos++] = 0x73;
    buf[pos++] = 0x65;
    state.pos = pos;
  }

  function writeNull(state: Utf8WriteState<TBuffer>): void {
    if (state.pos + 4 > state.buf.length) ensure(state, 4);
    const buf = state.buf;
    let pos = state.pos;
    buf[pos++] = 0x6e;
    buf[pos++] = 0x75;
    buf[pos++] = 0x6c;
    buf[pos++] = 0x6c;
    state.pos = pos;
  }

  // Only valid when every byte in buf[start..end) is guaranteed to be 0x00..0x7F.
  function isCleanAsciiBytes(
    buf: Uint8Array,
    words: Int32Array | undefined,
    start: number,
    end: number
  ): boolean {
    if (words === undefined || end - start < 16) {
      for (let i = start; i < end; i++) {
        if (asciiEscapeTable[buf[i]!] !== 0) return false;
      }
      return true;
    }
    let i = start;
    const alignedStart = (start + 3) & ~3;
    for (; i < alignedStart; i++) {
      if (asciiEscapeTable[buf[i]!] !== 0) return false;
    }
    let wi = i >>> 2;
    const wEnd = end >>> 2;
    let bad = 0;
    for (; wi < wEnd; wi++) {
      const w = words[wi]!;
      const q = w ^ 0x22222222;
      const s = w ^ 0x5c5c5c5c;
      bad |= (w - 0x20202020) | (q - 0x01010101) | (s - 0x01010101);
    }
    if ((bad & 0x80808080) !== 0) return false;
    for (i = wEnd << 2; i < end; i++) {
      if (asciiEscapeTable[buf[i]!] !== 0) return false;
    }
    return true;
  }

  function writeJsonStringUtf8(state: Utf8WriteState<TBuffer>, value: string): void {
    const len = value.length;
    if (len < 48) {
      if (state.pos + len + 2 > state.buf.length) ensure(state, len + 2);
      const buf = state.buf;
      const start = state.pos;
      let pos = start;
      buf[pos++] = 0x22;
      for (let i = 0; i < len; i++) {
        const ch = value.charCodeAt(i);
        if (ch < 0x80 && asciiEscapeTable[ch] === 0) {
          buf[pos++] = ch;
        } else {
          state.pos = start;
          writeRawStringUtf8(state, JSON.stringify(value));
          return;
        }
      }
      buf[pos++] = 0x22;
      state.pos = pos;
      return;
    }
    const start = state.pos;
    if (len > UTF8_DIRECT_SPECULATIVE_LIMIT) {
      if (utf8.byteLengthUtf8(value) === len) {
        if (state.pos + len + 2 > state.buf.length) ensure(state, len + 2);
        const buf = state.buf;
        const contentStart = start + 1;
        buf[start] = 0x22;
        utf8.writeUtf8(buf, value, contentStart, len);
        const end = contentStart + len;
        if (isCleanAsciiBytes(buf, state.words, contentStart, end)) {
          buf[end] = 0x22;
          state.pos = end + 1;
          return;
        }
      }
      state.pos = start;
      writeRawStringUtf8(state, JSON.stringify(value));
      return;
    }
    if (state.pos + len * 3 + 2 > state.buf.length) ensure(state, len * 3 + 2);
    const buf = state.buf;
    const contentStart = start + 1;
    buf[start] = 0x22;
    const written = utf8.writeUtf8(buf, value, contentStart, len * 3);
    if (written === len) {
      // UTF-8 writes 1 byte per code unit iff every code unit is 0x00..0x7F
      // (no non-ASCII characters and no lone surrogates).
      const end = contentStart + len;
      if (isCleanAsciiBytes(buf, state.words, contentStart, end)) {
        buf[end] = 0x22;
        state.pos = end + 1;
        return;
      }
    }
    state.pos = start;
    writeRawStringUtf8(state, JSON.stringify(value));
  }

  function writeJsonKeyUtf8(state: Utf8WriteState<TBuffer>, key: string, withComma: boolean): void {
    const len = key.length;
    if (len < 48) {
      if (state.pos + len + 4 > state.buf.length) ensure(state, len + 4);
      const buf = state.buf;
      const start = state.pos;
      let pos = start;
      if (withComma) buf[pos++] = 0x2c;
      const quoteStart = pos;
      buf[pos++] = 0x22;
      for (let i = 0; i < len; i++) {
        const ch = key.charCodeAt(i);
        if (ch < 0x80 && asciiEscapeTable[ch] === 0) {
          buf[pos++] = ch;
        } else {
          state.pos = quoteStart;
          writeRawStringUtf8(state, JSON.stringify(key));
          if (state.pos + 1 > state.buf.length) ensure(state, 1);
          state.buf[state.pos++] = 0x3a;
          return;
        }
      }
      buf[pos++] = 0x22;
      buf[pos++] = 0x3a;
      state.pos = pos;
      return;
    }
    if (withComma) {
      if (state.pos + 1 > state.buf.length) ensure(state, 1);
      state.buf[state.pos++] = 0x2c;
    }
    writeJsonStringUtf8(state, key);
    if (state.pos + 1 > state.buf.length) ensure(state, 1);
    state.buf[state.pos++] = 0x3a;
  }

  function writeProjectedValueUtf8(
    state: Utf8WriteState<TBuffer>,
    value: unknown,
    key: string,
    ancestors: object[]
  ): boolean {
    const type = typeof value;
    if (type === 'string') {
      writeJsonStringUtf8(state, value as string);
      return true;
    }
    if (type === 'number') {
      if (!Number.isFinite(value)) {
        throw new TypeError('framework-json-v1 only accepts finite JSON numbers.');
      }
      writeAscii(state, '' + (value as number));
      return true;
    }
    if (type === 'boolean') {
      if (value === true) writeTrue(state);
      else writeFalse(state);
      return true;
    }
    if (value === null) {
      writeNull(state);
      return true;
    }
    if (type === 'bigint') {
      const big = value as bigint;
      if (big < SIGNED_64_MIN || big > UNSIGNED_64_MAX) {
        throw new RangeError('framework-json-v1 64-bit integer is outside the supported range.');
      }
      const digits = big.toString(10);
      if (state.pos + digits.length + 2 > state.buf.length) ensure(state, digits.length + 2);
      const buf = state.buf;
      let pos = state.pos;
      buf[pos++] = 0x22;
      for (let i = 0; i < digits.length; i++) {
        buf[pos++] = digits.charCodeAt(i);
      }
      buf[pos++] = 0x22;
      state.pos = pos;
      return true;
    }
    if (type === 'function') {
      const toJson = (value as { readonly toJSON?: unknown }).toJSON;
      if (typeof toJson === 'function') {
        return writeProjectedValueUtf8(state, toJson.call(value, key), key, ancestors);
      }
      return false;
    }
    if (type !== 'object') return false;

    const obj = value as object;
    if (primitiveBrands!.isProxy!(obj) || primitiveBrands!.isBoxedPrimitive!(obj)) {
      const fallback = JSON.stringify(obj, frameworkJsonV1Replacer) as string | undefined;
      if (fallback === undefined) return false;
      writeRawStringUtf8(state, fallback);
      return true;
    }
    if (obj instanceof Uint8Array) {
      if (hasOwn.call(obj, 'toJSON')) {
        const toJson = (obj as { readonly toJSON?: unknown }).toJSON;
        if (typeof toJson === 'function') toJson.call(obj, key);
      }
      writeJsonStringUtf8(state, policy.encodeBytes(obj));
      return true;
    }
    if (obj instanceof Date) {
      throw new TypeError('framework-json-v1 does not implicitly encode Date values.');
    }
    if (isRawJson !== undefined && isRawJson(obj)) {
      writeRawStringUtf8(state, obj.rawJSON);
      return true;
    }
    for (let i = 0; i < ancestors.length; i++) {
      if (ancestors[i] === obj) throw new TypeError('Converting circular structure to JSON');
    }
    if (ancestors.length >= MAX_PLAIN_JSON_DEPTH) {
      const fallback = JSON.stringify(obj, frameworkJsonV1Replacer) as string | undefined;
      if (fallback === undefined) return false;
      writeRawStringUtf8(state, fallback);
      return true;
    }

    const proto: unknown = Object.getPrototypeOf(obj);
    if (Array.isArray(obj)) {
      if (proto !== Array.prototype || 'toJSON' in Array.prototype || hasOwn.call(obj, 'toJSON')) {
        rejectCustomToJson(obj, key);
      }
      ancestors.push(obj);
      const len = obj.length;
      if (state.pos + 1 > state.buf.length) ensure(state, 1);
      state.buf[state.pos++] = 0x5b;
      for (let i = 0; i < len; i++) {
        if (i > 0) {
          if (state.pos + 1 > state.buf.length) ensure(state, 1);
          state.buf[state.pos++] = 0x2c;
        }
        const item: unknown = obj[i];
        const t = typeof item;
        if (t === 'number') {
          if (!Number.isFinite(item)) {
            throw new TypeError('framework-json-v1 only accepts finite JSON numbers.');
          }
          writeAscii(state, '' + (item as number));
        } else if (t === 'string') {
          writeJsonStringUtf8(state, item as string);
        } else if (t === 'boolean') {
          if (item === true) writeTrue(state);
          else writeFalse(state);
        } else if (item === null || t === 'undefined' || t === 'symbol') {
          writeNull(state);
        } else if (!writeProjectedValueUtf8(state, item, '' + i, ancestors)) {
          writeNull(state);
        }
      }
      ancestors.pop();
      if (state.pos + 1 > state.buf.length) ensure(state, 1);
      state.buf[state.pos++] = 0x5d;
      return true;
    }

    if (proto !== Object.prototype && proto !== null) {
      rejectProtobufAt(obj, FRAMEWORK_JSON_V1_PROFILE, policy.protobufTypes);
    }
    if (
      proto === Object.prototype
        ? 'toJSON' in Object.prototype || hasOwn.call(obj, 'toJSON')
        : proto !== null || hasOwn.call(obj, 'toJSON')
    ) {
      rejectCustomToJson(obj, key);
    }

    const keys = Object.keys(obj);
    ancestors.push(obj);
    const record = obj as Record<string, unknown>;
    if (state.pos + 1 > state.buf.length) ensure(state, 1);
    state.buf[state.pos++] = 0x7b;
    let first = true;
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i]!;
      const item = record[k];
      const t = typeof item;
      if (t === 'undefined' || t === 'symbol') continue;
      if (t === 'string') {
        writeJsonKeyUtf8(state, k, !first);
        first = false;
        writeJsonStringUtf8(state, item as string);
      } else if (t === 'number') {
        if (!Number.isFinite(item)) {
          throw new TypeError('framework-json-v1 only accepts finite JSON numbers.');
        }
        writeJsonKeyUtf8(state, k, !first);
        first = false;
        writeAscii(state, '' + (item as number));
      } else if (t === 'boolean') {
        writeJsonKeyUtf8(state, k, !first);
        first = false;
        if (item === true) writeTrue(state);
        else writeFalse(state);
      } else if (item === null) {
        writeJsonKeyUtf8(state, k, !first);
        first = false;
        writeNull(state);
      } else {
        const mark = state.pos;
        writeJsonKeyUtf8(state, k, !first);
        if (writeProjectedValueUtf8(state, item, k, ancestors)) {
          first = false;
        } else {
          state.pos = mark;
        }
      }
    }
    ancestors.pop();
    if (state.pos + 1 > state.buf.length) ensure(state, 1);
    state.buf[state.pos++] = 0x7d;
    return true;
  }

  function encodeIntoState(
    state: Utf8WriteState<TBuffer>,
    value: unknown,
    schema?: ZLinkJsonSchema,
    replacer?: JsonReplacer
  ): void {
    if (value === undefined || typeof value === 'function' || typeof value === 'symbol') {
      throw new TypeError('framework-json-v1 payload is not a JSON value.');
    }
    if (
      schema !== undefined ||
      replacer !== undefined ||
      primitiveBrands?.isProxy === undefined ||
      primitiveBrands.isBoxedPrimitive === undefined
    ) {
      writeRawStringUtf8(state, stringify(value, schema, replacer));
      return;
    }
    if (!writeProjectedValueUtf8(state, value, '', state.ancestors)) {
      throw new TypeError('framework-json-v1 payload is not a JSON value.');
    }
  }

  function acquireState(): Utf8WriteState<TBuffer> {
    if (!scratchBusy) {
      scratchBusy = true;
      sharedState.pos = 0;
      sharedState.ancestors.length = 0;
      return sharedState;
    }
    const buf = utf8.allocUnsafe(4096);
    return { buf, words: makeWordsView(buf), pos: 0, ancestors: [] };
  }

  function releaseState(state: Utf8WriteState<TBuffer>): void {
    if (state !== sharedState) return;
    state.ancestors.length = 0;
    if (state.buf.length > UTF8_SCRATCH_MAX_RETAINED_BYTES) {
      const fresh = utf8.allocUnsafe(UTF8_SCRATCH_INITIAL_BYTES);
      state.buf = fresh;
      state.words = makeWordsView(fresh);
    }
    scratchBusy = false;
  }

  function encode(value: unknown, schema?: ZLinkJsonSchema, replacer?: JsonReplacer): TBuffer {
    const state = acquireState();
    try {
      encodeIntoState(state, value, schema, replacer);
      const owned = utf8.allocUnsafe(state.pos);
      utf8.copy(state.buf, owned, 0, 0, state.pos);
      return owned;
    } finally {
      releaseState(state);
    }
  }

  function withBorrowed<TResult>(
    value: unknown,
    schema: ZLinkJsonSchema | undefined,
    fn: (bytes: Uint8Array) => TResult
  ): TResult {
    const state = acquireState();
    try {
      encodeIntoState(state, value, schema);
      return fn(state.buf.subarray(0, state.pos));
    } finally {
      releaseState(state);
    }
  }

  return { encode, withBorrowed };
}
