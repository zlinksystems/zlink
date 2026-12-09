import type { ZLinkJsonSchema } from './json-contract';

export const FRAMEWORK_JSON_V1_PROFILE = 'framework-json-v1';

const SIGNED_64_MIN = -(1n << 63n);
const UNSIGNED_64_MAX = (1n << 64n) - 1n;

export interface FrameworkJsonParseOptions {
  readonly rejectPropertyName?: (name: string) => boolean;
  readonly onDuplicateProperty?: (name: string, path: readonly string[]) => void;
}

export const stringifyFrameworkJsonV1 = createFrameworkJsonV1Stringifier(encodeBase64);

/** @internal Configures byte conversion once while keeping JSON policy shared. */
export function createFrameworkJsonV1Stringifier(encodeBytes: (bytes: Uint8Array) => string) {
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
    replacer?: (this: unknown, key: string, value: unknown) => unknown
  ): string {
    if (value === undefined || typeof value === 'function' || typeof value === 'symbol') {
      throw new TypeError('framework-json-v1 payload is not a JSON value.');
    }
    const encoded =
      replacer === undefined
        ? JSON.stringify(value, frameworkJsonV1Replacer)
        : stringifyWithReplacer(value, replacer, encodeBytes);
    if (schema !== undefined) {
      validateFrameworkJsonV1Value(JSON.parse(encoded), schema, '$', false);
    }
    return encoded;
  };
}

// Keep custom callback captures off the default encoding path.
function stringifyWithReplacer(
  value: unknown,
  replacer: (this: unknown, key: string, value: unknown) => unknown,
  encodeBytes: (bytes: Uint8Array) => string
): string {
  return JSON.stringify(value, function (key, item) {
    const transformed = replacer.call(this, key, item);
    return frameworkJsonV1Value(transformed, transformed, encodeBytes);
  });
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
  new JsonPropertyScanner(text, options).scan(schema);
  const parsed = JSON.parse(text, reviver);
  return schema === undefined
    ? parsed
    : validateFrameworkJsonV1Value(parsed, schema, '$', true, decodeBytes);
}

//  Sticky pattern shared across scans; matching happens synchronously so the
//  mutable lastIndex never crosses calls.
const NUMBER_TOKEN_PATTERN = /-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/uy;

const BASE64_PATTERN = /^[A-Za-z0-9+/]*={0,2}$/u;
const INT32_MIN = -2_147_483_648;
const INT32_MAX = 2_147_483_647;
const UINT32_MAX = 4_294_967_295;

function validateFrameworkJsonV1Value(
  value: unknown,
  schema: ZLinkJsonSchema,
  path: string,
  decode: boolean,
  decodeBytes: (value: string) => Uint8Array = decodeBase64
): unknown {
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
      return validateDecimalInteger(value, path, true, decode);
    case 'uint64':
      return validateDecimalInteger(value, path, false, decode);
    case 'bytes': {
      if (
        typeof value !== 'string' ||
        value.length % 4 !== 0 ||
        !BASE64_PATTERN.test(value)
      ) {
        schemaFailure(path, 'padded RFC 4648 base64');
      }
      if (!hasCanonicalBase64Padding(value as string))
        schemaFailure(path, 'canonical padded RFC 4648 base64');
      // The selected decoder returns fresh storage owned by this value.
      return decode ? decodeBytes(value as string) : value;
    }
    case 'enum':
      if (typeof value !== 'string' || !schema.names.includes(value)) {
        schemaFailure(path, `one of ${schema.names.join(', ')}`);
      }
      return value;
    case 'nullable':
      return value === null
        ? null
        : validateFrameworkJsonV1Value(value, schema.value, path, decode, decodeBytes);
    case 'array': {
      if (!Array.isArray(value)) schemaFailure(path, 'an array');
      const validateItem = (item: unknown, index: number) =>
        validateFrameworkJsonV1Value(item, schema.items, `${path}[${index}]`, decode, decodeBytes);
      const items = value as unknown[];
      if (decode) return items.map(validateItem);
      items.forEach(validateItem);
      return value;
    }
    case 'record': {
      if (!isJsonObject(value)) schemaFailure(path, 'an object');
      const result: Record<string, unknown> | undefined = decode ? {} : undefined;
      for (const [name, item] of Object.entries(value as Record<string, unknown>)) {
        const checkedItem = validateFrameworkJsonV1Value(
          item,
          schema.values,
          `${path}.${name}`,
          decode,
          decodeBytes
        );
        if (result !== undefined) result[name] = checkedItem;
      }
      return result ?? value;
    }
    case 'object': {
      if (!isJsonObject(value)) schemaFailure(path, 'an object');
      const input = value as Record<string, unknown>;
      const { properties, required } = schema;
      for (let index = 0; index < required.length; index++) {
        const name = required[index]!;
        if (!Object.prototype.hasOwnProperty.call(input, name)) {
          throw new TypeError(`framework-json-v1 required property '${path}.${name}' is missing.`);
        }
      }
      const result: Record<string, unknown> | undefined = decode ? {} : undefined;
      // Decode can receive reviver objects; keep eager reads there and avoid
      // allocating entry pairs while validating the plain encoded JSON value.
      const entries = decode ? Object.entries(input) : Object.keys(input);
      for (let index = 0; index < entries.length; index++) {
        const entry = entries[index]!;
        const isKey = typeof entry === 'string';
        const name = isKey ? entry : entry[0];
        const propertySchema: unknown = properties[name];
        if (propertySchema === undefined) {
          if (schema.additionalProperties === false) {
            throw new TypeError(`framework-json-v1 property '${path}.${name}' is not allowed.`);
          }
          continue;
        }
        const checkedItem = validateFrameworkJsonV1Value(
          isKey ? input[name] : entry[1],
          propertySchema as ZLinkJsonSchema,
          `${path}.${name}`,
          decode,
          decodeBytes
        );
        if (result !== undefined) result[name] = checkedItem;
      }
      return result ?? value;
    }
  }
}

function validateDecimalInteger(
  value: unknown,
  path: string,
  signed: boolean,
  decode: boolean
): unknown {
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
  return decode ? parsed : value;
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
      this.skipWhitespace();
      if (this.text[this.index] !== ':') this.fail("':' after object property");
      this.index++;
      this.scanValue(
        path === undefined ? undefined : [...path, property],
        known?.schema ?? recordValue
      );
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
