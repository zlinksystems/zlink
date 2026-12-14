import type { ZLinkJsonSchema } from './json-contract';

export const FRAMEWORK_JSON_V1_PROFILE = 'framework-json-v1';

const SIGNED_64_MIN = -(1n << 63n);
const UNSIGNED_64_MAX = (1n << 64n) - 1n;

type JsonReplacer = (this: unknown, key: string, value: unknown) => unknown;

export interface FrameworkJsonParseOptions {
  readonly rejectPropertyName?: (name: string) => boolean;
  readonly onDuplicateProperty?: (name: string, path: readonly string[]) => void;
}

interface JsonPrimitiveBrands {
  isNumberObject(value: object): boolean;
  isStringObject(value: object): boolean;
  isBooleanObject(value: object): boolean;
}

const booleanValueOf = Boolean.prototype.valueOf;
const apply = Reflect.apply;

export const stringifyFrameworkJsonV1 = createFrameworkJsonV1Stringifier(encodeBase64);

/** @internal Configures platform-specific primitives while keeping JSON policy shared. */
export function createFrameworkJsonV1Stringifier(
  encodeBytes: (bytes: Uint8Array) => string,
  primitiveBrands?: JsonPrimitiveBrands
) {
  // The shared codec also runs in browser bundles, so the platform setup point
  // supplies Node's wrapper brand checks only to the Node framework stringifier.
  // JSON.stringify has already called toJSON. Read the raw source from the
  // holder, including the root wrapper, before applying the shared policy.
  function frameworkJsonV1Replacer(
    this: Record<string, unknown>,
    key: string,
    item: unknown
  ): unknown {
    return frameworkJsonV1Value(this[key], item, encodeBytes);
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
        ? stringifyAndValidate(value, schema, encodeBytes, replacer, frameworkJsonV1Replacer)
        : stringifyWithSchema(value, schema, encodeBytes, replacer, primitiveBrands);
    }
    return stringifyProjectedJson(value, encodeBytes, replacer, frameworkJsonV1Replacer);
  };
}

function stringifyProjectedJson(
  value: unknown,
  encodeBytes: (bytes: Uint8Array) => string,
  replacer: JsonReplacer | undefined,
  defaultReplacer: (key: string, value: unknown) => unknown
): string {
  return replacer === undefined
    ? JSON.stringify(value, defaultReplacer)
    : stringifyWithReplacer(value, replacer, encodeBytes);
}

function stringifyAndValidate(
  value: unknown,
  schema: ZLinkJsonSchema,
  encodeBytes: (bytes: Uint8Array) => string,
  replacer: JsonReplacer | undefined,
  defaultReplacer: (key: string, value: unknown) => unknown
): string {
  const encoded = stringifyProjectedJson(value, encodeBytes, replacer, defaultReplacer);
  visitJsonWireValue(JSON.parse(encoded), schema, '$');
  return encoded;
}

// Keep custom callback captures off the default encoding path.
function stringifyWithReplacer(
  value: unknown,
  replacer: JsonReplacer,
  encodeBytes: (bytes: Uint8Array) => string
): string {
  return JSON.stringify(value, function (key, item) {
    const transformed = replacer.call(this, key, item);
    return frameworkJsonV1Value(transformed, transformed, encodeBytes);
  });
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
  encodeBytes: (bytes: Uint8Array) => string,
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
    const transformed = replacer === undefined ? item : replacer.call(this, key, item);
    const source = replacer === undefined ? this[key] : transformed;
    const projected = unboxJsonPrimitive(
      frameworkJsonV1Value(source, transformed, encodeBytes),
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

function frameworkJsonV1Value(
  source: unknown,
  item: unknown,
  encodeBytes: (bytes: Uint8Array) => string
): unknown {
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
    return encodeBytes(source);
  }
  if (source instanceof Date) {
    throw new TypeError('framework-json-v1 does not implicitly encode Date values.');
  }
  if (
    typeof source === 'object' &&
    source !== null &&
    typeof (source as { readonly toJSON?: unknown }).toJSON === 'function'
  ) {
    throw new TypeError('framework-json-v1 does not implicitly invoke custom toJSON methods.');
  }
  return item;
}

export function parseFrameworkJsonV1(
  text: string,
  options: FrameworkJsonParseOptions = {},
  schema?: ZLinkJsonSchema,
  reviver?: (this: unknown, key: string, value: unknown) => unknown,
  decodeBytes: (value: string) => Uint8Array = decodeBase64
): unknown {
  if (text.charCodeAt(0) === 0xfeff) {
    throw new SyntaxError('framework-json-v1 does not allow a UTF-8 BOM.');
  }
  // Native revivers can observe the exact scalar source and mutate their holder.
  const useNativeReviver = typeof reviver === 'function';
  const escapeFree = text.indexOf('\\') === -1;
  const useNativeParse = escapeFree || useNativeReviver;
  const value = new FrameworkJsonParser(text, options, !useNativeParse, escapeFree).parse();
  const parsed = useNativeParse ? JSON.parse(text, reviver) : value;
  return schema === undefined
    ? parsed
    : visitJsonWireValue(parsed, schema, '$', decodeBytes, useNativeReviver);
}

// Token matches are synchronous and set lastIndex before each use.
// Group plain characters to reduce regexp loop overhead on long strings.
const PLAIN_STRING_CHARACTER = /[^"\\\x00-\x1f]/.source;
const PLAIN_STRING_RUN = new RegExp(
  '(?:' + PLAIN_STRING_CHARACTER.repeat(4) + ')*' + PLAIN_STRING_CHARACTER + '{0,3}',
  'y'
);
const HEX_ESCAPE = /[0-9a-fA-F]{4}/y;
const JSON_ESCAPE_NAMES = '"\\/bfnrt';
const JSON_ESCAPE_VALUES = '"\\/\b\f\n\r\t';
const NUMBER_TOKEN_PATTERN = /-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/uy;

const BASE64_PATTERN = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/u;
const INT32_MIN = -2_147_483_648;
const INT32_MAX = 2_147_483_647;
const UINT32_MAX = 4_294_967_295;

function validateJsonWireValue(value: unknown, schema: JsonWireSchema, path: string): unknown {
  switch (schema.type) {
    case 'boolean':
      if (typeof value !== 'boolean') schemaFailure(path, 'a boolean');
      return value;
    case 'string':
      if (typeof value !== 'string') schemaFailure(path, 'a string');
      return value;
    case 'number':
      if (typeof value !== 'number' || !Number.isFinite(value))
        schemaFailure(path, 'a finite number');
      return value;
    case 'int32':
      if (
        !Number.isInteger(value) ||
        (value as number) < INT32_MIN ||
        (value as number) > INT32_MAX
      ) {
        schemaFailure(path, 'an int32 JSON number');
      }
      return value;
    case 'uint32':
      if (!Number.isInteger(value) || (value as number) < 0 || (value as number) > UINT32_MAX) {
        schemaFailure(path, 'a uint32 JSON number');
      }
      return value;
    case 'int64':
      return validateDecimalInteger(value, path, true);
    case 'uint64':
      return validateDecimalInteger(value, path, false);
    case 'bytes': {
      if (typeof value !== 'string' || !BASE64_PATTERN.test(value)) {
        schemaFailure(path, 'padded RFC 4648 base64');
      }
      if (!hasCanonicalBase64Padding(value as string))
        schemaFailure(path, 'canonical padded RFC 4648 base64');
      return value;
    }
    case 'enum':
      if (typeof value !== 'string' || !schema.names.includes(value)) {
        schemaFailure(path, `one of ${schema.names.join(', ')}`);
      }
      return value;
    case 'array':
      if (!Array.isArray(value)) schemaFailure(path, 'an array');
      return value;
    case 'record':
    case 'object':
      if (!isJsonObject(value)) schemaFailure(path, 'an object');
      return value;
  }
}

function visitJsonWireValue(
  value: unknown,
  schema: ZLinkJsonSchema,
  path: string,
  decodeBytes?: (value: string) => Uint8Array,
  snapshotEntries = false
): unknown {
  if (schema.type === 'nullable') {
    return value === null
      ? null
      : visitJsonWireValue(value, schema.value, path, decodeBytes, snapshotEntries);
  }
  const validated = validateJsonWireValue(value, schema, path);
  switch (schema.type) {
    case 'bytes':
      // The selected decoder returns fresh storage owned by this value.
      return decodeBytes === undefined ? value : decodeBytes(validated as string);
    case 'int64':
    case 'uint64':
      return decodeBytes === undefined ? value : validated;
    case 'array':
      return (value as unknown[]).map((item, index) =>
        visitJsonWireValue(item, schema.items, `${path}[${index}]`, decodeBytes, snapshotEntries)
      );
    case 'record': {
      const result: Record<string, unknown> = {};
      for (const [name, item] of Object.entries(value as Record<string, unknown>)) {
        result[name] = visitJsonWireValue(
          item,
          schema.values,
          `${path}.${name}`,
          decodeBytes,
          snapshotEntries
        );
      }
      return result;
    }
    case 'object': {
      const input = value as Record<string, unknown>;
      const properties = schema.properties;
      const required = schema.required;
      for (let index = 0; index < required.length; index++) {
        const name = required[index]!;
        if (!Object.prototype.hasOwnProperty.call(input, name)) {
          throw requiredPropertyError(path, name);
        }
      }
      const result: Record<string, unknown> = {};
      // Parsed objects have own data properties. A reviver can return getters
      // or proxies, so read their enumerable values before validating any of them.
      const fields = snapshotEntries ? Object.entries(input) : Object.keys(input);
      for (let index = 0; index < fields.length; index++) {
        const field = fields[index]!;
        const name = typeof field === 'string' ? field : field[0];
        const hasPropertySchema = Object.prototype.hasOwnProperty.call(properties, name);
        const propertySchema: unknown = hasPropertySchema ? properties[name] : undefined;
        if (!hasPropertySchema || propertySchema === undefined) {
          if (schema.additionalProperties === false) {
            throw additionalPropertyError(`${path}.${name}`);
          }
          continue;
        }
        result[name] = visitJsonWireValue(
          typeof field === 'string' ? input[name] : field[1],
          propertySchema as ZLinkJsonSchema,
          `${path}.${name}`,
          decodeBytes,
          snapshotEntries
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

class FrameworkJsonParser {
  private index = 0;
  private rawStringControl = false;

  constructor(
    private readonly text: string,
    private readonly options: FrameworkJsonParseOptions,
    private readonly materialize: boolean,
    private readonly escapeFree: boolean
  ) {}

  parse(): unknown {
    const value = this.readValue(this.options.onDuplicateProperty === undefined ? undefined : []);
    this.skipWhitespace();
    if (this.index !== this.text.length) this.fail('trailing data');
    // The scanner used to defer unescaped controls in otherwise plain strings
    // until after the property callbacks and structural checks had run.
    if (this.rawStringControl) return JSON.parse(this.text);
    return value;
  }

  private readValue(path: readonly string[] | undefined): unknown {
    this.skipWhitespace();
    const token = this.text[this.index];
    switch (token) {
      case '{':
        return this.readObject(path);
      case '[':
        return this.readArray(path);
      case '"':
        return this.readString(this.materialize);
      case 't':
        this.readLiteral('true');
        return true;
      case 'f':
        this.readLiteral('false');
        return false;
      case 'n':
        this.readLiteral('null');
        return null;
      default:
        return this.readNumber();
    }
  }

  private readObject(path: readonly string[] | undefined): unknown {
    // Each own property records its name for duplicate detection.
    const result: Record<string, unknown> | undefined = this.materialize ? {} : undefined;
    const names = result === undefined ? new Set<string>() : undefined;
    this.index++;
    this.skipWhitespace();
    if (this.text[this.index] === '}') {
      this.index++;
      return result;
    }
    for (;;) {
      if (this.text[this.index] !== '"') this.fail('object property name');
      const property = this.readString(true)!;
      const duplicate =
        names === undefined
          ? Object.prototype.hasOwnProperty.call(result, property)
          : names.has(property);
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
      if (this.text[this.index] !== ':') this.skipWhitespace();
      if (this.text[this.index] !== ':') this.fail("':' after object property");
      this.index++;
      const item = this.readValue(path === undefined ? undefined : [...path, property]);
      // JSON.parse creates own data properties even for inherited names.
      if (names !== undefined) {
        names.add(property);
      } else if (property in Object.prototype) {
        Object.defineProperty(result!, property, {
          value: item,
          writable: true,
          enumerable: true,
          configurable: true
        });
      } else {
        result![property] = item;
      }
      const next = this.text[this.index];
      if (next !== '}' && next !== ',') this.skipWhitespace();
      const delimiter = this.text[this.index++];
      if (delimiter === '}') return result;
      if (delimiter !== ',') this.fail("',' or '}' after object property");
      if (this.text[this.index] !== '"') this.skipWhitespace();
    }
  }

  private readArray(path: readonly string[] | undefined): unknown {
    const result: unknown[] | undefined = this.materialize ? [] : undefined;
    this.index++;
    this.skipWhitespace();
    if (this.text[this.index] === ']') {
      this.index++;
      return result;
    }
    for (;;) {
      const item = this.readValue(path === undefined ? undefined : [...path, '[]']);
      result?.push(item);
      this.skipWhitespace();
      const delimiter = this.text[this.index++];
      if (delimiter === ']') return result;
      if (delimiter !== ',') this.fail("',' or ']' after array item");
    }
  }

  private readString(materialize: boolean): string | undefined {
    const text = this.text;
    const start = this.index;
    if (this.escapeFree) {
      // The native parse checks raw controls after property callbacks and structural validation.
      const quote = text.indexOf('"', start + 1);
      if (quote === -1) {
        this.index = text.length;
        this.fail('unterminated string');
      }
      this.index = quote + 1;
      return materialize ? text.slice(start + 1, quote) : undefined;
    }
    PLAIN_STRING_RUN.lastIndex = start + 1;
    PLAIN_STRING_RUN.test(text);
    let end = PLAIN_STRING_RUN.lastIndex;
    if (text[end] === '"') {
      this.index = end + 1;
      return materialize ? text.slice(start + 1, end) : undefined;
    }

    let chunkStart = start + 1;
    let value = '';
    let sawEscape = false;
    let rawControl = false;
    let invalidEscape = false;
    for (;;) {
      if (end >= text.length) {
        this.index = end;
        this.fail('unterminated string');
      }
      const character = text[end]!;
      if (character === '"') {
        this.index = end + 1;
        // Retain native diagnostics for malformed escaped strings at the same
        // point as the old token check, before the next property callback.
        if (invalidEscape || (rawControl && sawEscape)) {
          return JSON.parse(text.slice(start, this.index)) as string;
        }
        this.rawStringControl ||= rawControl;
        return materialize ? value + text.slice(chunkStart, end) : undefined;
      }
      if (character === '\\') {
        sawEscape = true;
        const escape = text.charAt(end + 1);
        if (escape === '') {
          this.index = end + 1;
          this.fail('unterminated escape');
        }
        if (materialize) value += text.slice(chunkStart, end);
        end += 2;
        if (escape === 'u') {
          HEX_ESCAPE.lastIndex = end;
          if (!HEX_ESCAPE.test(text)) invalidEscape = true;
          else if (materialize)
            value += String.fromCharCode(Number.parseInt(text.slice(end, end + 4), 16));
          end += 4;
        } else {
          const decoded = JSON_ESCAPE_NAMES.indexOf(escape);
          if (decoded === -1) invalidEscape = true;
          else if (materialize) value += JSON_ESCAPE_VALUES[decoded];
        }
        chunkStart = end;
      } else {
        rawControl = true;
        end++;
      }
      if (end >= text.length) continue;
      PLAIN_STRING_RUN.lastIndex = end;
      PLAIN_STRING_RUN.test(text);
      end = PLAIN_STRING_RUN.lastIndex;
    }
  }

  private readLiteral(value: 'true' | 'false' | 'null'): void {
    if (!this.text.startsWith(value, this.index)) this.fail(value);
    this.index += value.length;
  }

  private readNumber(): number {
    // A digit followed by a closing delimiter is already a complete finite token.
    const digit = this.text.charCodeAt(this.index) - 0x30;
    const next = this.text[this.index + 1];
    if (digit >= 0 && digit <= 9 && (next === ',' || next === '}' || next === ']')) {
      this.index++;
      return digit;
    }
    NUMBER_TOKEN_PATTERN.lastIndex = this.index;
    const match = NUMBER_TOKEN_PATTERN.exec(this.text);
    if (match === null) this.fail('JSON value');
    const value = Number(match[0]);
    if (!Number.isFinite(value)) {
      throw new TypeError('framework-json-v1 only accepts finite JSON numbers.');
    }
    this.index += match[0].length;
    return value;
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
