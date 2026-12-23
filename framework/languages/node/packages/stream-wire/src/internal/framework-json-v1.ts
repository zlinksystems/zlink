import type { ZLinkJsonSchema } from './json-contract';

export const FRAMEWORK_JSON_V1_PROFILE = 'framework-json-v1';

const SIGNED_64_MIN = -(1n << 63n);
const UNSIGNED_64_MAX = (1n << 64n) - 1n;

type JsonReplacer = (this: unknown, key: string, value: unknown) => unknown;
type JsonReviver = (this: unknown, key: string, value: unknown) => unknown;

export interface FrameworkJsonParseOptions {
  readonly rejectPropertyName?: (name: string) => boolean;
}

interface JsonPrimitiveBrands {
  /** False only when none of the checks below can be true; they may be costly for other objects. */
  isBoxedPrimitive(value: object): boolean;
  isNumberObject(value: object): boolean;
  isStringObject(value: object): boolean;
  isBooleanObject(value: object): boolean;
}

const booleanValueOf = Boolean.prototype.valueOf;
const apply = Reflect.apply;
const numberValueOf = Number.prototype.valueOf;
const stringValueOf = String.prototype.valueOf;
const objectToString = Object.prototype.toString;
const browserPrimitiveBrands: JsonPrimitiveBrands = {
  // Without a toStringTag the tag comes from the internal slot, in every realm. An object that has
  // one could hide its slot, so it goes on to the valueOf checks, which throw for other objects.
  isBoxedPrimitive: (value) => {
    if (Symbol.toStringTag in value) return true;
    const tag = apply(objectToString, value, []) as string;
    return tag === '[object Number]' || tag === '[object String]' || tag === '[object Boolean]';
  },
  isNumberObject: (value) => {
    try {
      apply(numberValueOf, value, []);
      return true;
    } catch {
      return false;
    }
  },
  isStringObject: (value) => {
    try {
      apply(stringValueOf, value, []);
      return true;
    } catch {
      return false;
    }
  },
  isBooleanObject: (value) => {
    try {
      apply(booleanValueOf, value, []);
      return true;
    } catch {
      return false;
    }
  }
};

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
      return stringifyWithSchema(
        value,
        schema,
        encodeBytes,
        replacer,
        primitiveBrands ?? browserPrimitiveBrands
      );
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

function stringifyWithSchema(
  value: unknown,
  schema: ZLinkJsonSchema,
  encodeBytes: (bytes: Uint8Array) => string,
  replacer: JsonReplacer | undefined,
  primitiveBrands: JsonPrimitiveBrands
): string {
  const root: Record<string, unknown> = { '': value };
  // Containers being visited; keys[i] is the key read from ancestors[i].
  const ancestors: object[] = [];
  const keys: string[] = [];
  let error: TypeError | undefined;

  // Path of the value read from the innermost container, or of that container without a key.
  function path(key?: string): string {
    let result = '$';
    for (let index = 0; index < ancestors.length; index++) {
      const name = index < keys.length ? keys[index]! : key;
      if (name !== undefined) result += Array.isArray(ancestors[index]) ? `[${name}]` : `.${name}`;
    }
    return result;
  }

  function visit(
    holder: Record<string, unknown>,
    key: string,
    expected?: ZLinkJsonSchema
  ): unknown {
    // Serialization failures take precedence over schema failures. Within an
    // object, a missing required property takes precedence over its other
    // schema failures. Defer only schema failures until traversal finishes.
    const isRoot = holder === root;
    const source = holder[key];
    let item = source;
    if (
      source !== null &&
      (typeof source === 'object' || typeof source === 'function' || typeof source === 'bigint') &&
      // Bytes are encoded from the source, so an array from their toJSON matters only to a replacer.
      (replacer !== undefined || !(source instanceof Uint8Array))
    ) {
      const toJSON = (source as { toJSON?: unknown }).toJSON;
      if (typeof toJSON === 'function') item = toJSON.call(source, key);
    }
    const transformed = replacer === undefined ? item : replacer.call(holder, key, item);
    const projected = unboxJsonPrimitive(
      frameworkJsonV1Value(replacer === undefined ? source : transformed, transformed, encodeBytes),
      primitiveBrands
    );
    const raw = isRawJson?.(projected) === true;
    const omitted =
      projected === undefined || typeof projected === 'function' || typeof projected === 'symbol';
    const wireValue = raw
      ? readRawJsonScalar(projected.rawJSON)
      : jsonWireValue(projected, omitted);

    let current = omitted && !isRoot && !Array.isArray(holder) ? undefined : expected;
    if (current !== undefined) {
      while (current.type === 'nullable' && wireValue !== null) current = current.value;
      if (current.type !== 'nullable') {
        const failure = checkJsonWireValue(wireValue, current);
        if (failure !== undefined && error === undefined) {
          const description =
            failure === ENUM_WIRE_FAILURE
              ? `one of ${(current as Extract<JsonWireSchema, { type: 'enum' }>).names.join(', ')}`
              : failure;
          error = new TypeError(
            `framework-json-v1 value '${isRoot ? '$' : path(key)}' must be ${description}.`
          );
        }
      }
    }
    if (raw || projected === null || typeof projected !== 'object') return projected;
    if (ancestors.includes(projected)) {
      // This is already a serialization failure; native stringify supplies its
      // exact circular-structure diagnostic on the original input.
      JSON.stringify(value, (_key, item: unknown) =>
        typeof item === 'bigint' ? item.toString(10) : item
      );
      throw new TypeError('Converting circular structure to JSON');
    }

    ancestors.push(projected);
    if (!isRoot) keys.push(key);
    const priorError = error;
    error = undefined;
    let copy: unknown;
    if (Array.isArray(projected)) {
      const array: unknown[] = new Array(projected.length);
      const itemSchema = current?.type === 'array' ? current.items : undefined;
      for (let index = 0; index < projected.length; index++) {
        const name = String(index);
        array[index] = visit(projected as unknown as Record<string, unknown>, name, itemSchema);
      }
      copy = array;
    } else {
      const object: Record<string, unknown> = {};
      const objectSchema = current?.type === 'object' ? current : undefined;
      const recordSchema = current?.type === 'record' ? current.values : undefined;
      for (const name in projected) {
        if (!Object.prototype.hasOwnProperty.call(projected, name)) continue;
        const propertySchema =
          objectSchema === undefined ||
          !Object.prototype.hasOwnProperty.call(objectSchema.properties, name)
            ? undefined
            : objectSchema.properties[name];
        const next = visit(
          projected as Record<string, unknown>,
          name,
          propertySchema ?? recordSchema
        );
        if (next !== undefined && typeof next !== 'function' && typeof next !== 'symbol') {
          if (name === '__proto__') {
            Object.defineProperty(object, name, {
              value: next,
              enumerable: true,
              configurable: true,
              writable: true
            });
          } else {
            object[name] = next;
          }
          if (
            objectSchema?.additionalProperties === false &&
            propertySchema === undefined &&
            error === undefined
          ) {
            error = additionalPropertyError(path(name));
          }
        }
      }
      if (objectSchema !== undefined) {
        for (const name of objectSchema.required) {
          if (!Object.prototype.hasOwnProperty.call(object, name)) {
            error = requiredPropertyError(path(), name);
            break;
          }
        }
      }
      copy = object;
    }
    ancestors.pop();
    if (!isRoot) keys.pop();
    error = priorError ?? error;
    return copy;
  }

  const prepared = visit(root, '', schema);
  const encoded = JSON.stringify(prepared) as string | undefined;
  if (encoded === undefined) throw new SyntaxError('"undefined" is not valid JSON');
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
  if (!primitiveBrands.isBoxedPrimitive(value)) return value;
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
  reviver?: JsonReviver,
  decodeBytes: (value: string) => Uint8Array = decodeBase64
): unknown {
  if (charCodeAt(text, 0) === 0xfeff) {
    throw new SyntaxError('framework-json-v1 does not allow a UTF-8 BOM.');
  }
  const decoder = new JsonDecoder(text, options, decodeBytes);
  const value =
    typeof reviver === 'function' ? decoder.decodeRevived(reviver, schema) : decoder.decode(schema);
  // Thrown outside the decoder: the stack trace of an error keeps the receiver of every frame, and
  // the decoder holds the text.
  if (decoder.failure !== undefined) throw decoder.failure.errorAt(`$${decoder.failure.path}`);
  return value;
}

const BASE64_PATTERN = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/u;
const INT32_MIN = -2_147_483_648;
const INT32_MAX = 2_147_483_647;
const UINT32_MAX = 4_294_967_295;
const DECIMAL_INTEGER_PATTERN = /^(?:0|[1-9][0-9]*|-[1-9][0-9]*)$/u;
const ENUM_WIRE_FAILURE = Symbol('enum-wire-failure');

type JsonWireFailure = string | typeof ENUM_WIRE_FAILURE;

function checkJsonWireValue(value: unknown, schema: JsonWireSchema): JsonWireFailure | undefined {
  switch (schema.type) {
    case 'boolean':
      return typeof value === 'boolean' ? undefined : 'a boolean';
    case 'string':
      return typeof value === 'string' ? undefined : 'a string';
    case 'number':
      return typeof value === 'number' && Number.isFinite(value) ? undefined : 'a finite number';
    case 'int32':
      return Number.isInteger(value) &&
        (value as number) >= INT32_MIN &&
        (value as number) <= INT32_MAX
        ? undefined
        : 'an int32 JSON number';
    case 'uint32':
      return Number.isInteger(value) && (value as number) >= 0 && (value as number) <= UINT32_MAX
        ? undefined
        : 'a uint32 JSON number';
    case 'int64':
      return checkDecimalInteger(value, true);
    case 'uint64':
      return checkDecimalInteger(value, false);
    case 'bytes':
      if (typeof value !== 'string' || !BASE64_PATTERN.test(value)) {
        return 'padded RFC 4648 base64';
      }
      return hasCanonicalBase64Padding(value) ? undefined : 'canonical padded RFC 4648 base64';
    case 'enum':
      return typeof value === 'string' && schema.names.includes(value)
        ? undefined
        : ENUM_WIRE_FAILURE;
    case 'array':
      return Array.isArray(value) ? undefined : 'an array';
    case 'record':
    case 'object':
      return isJsonObject(value) ? undefined : 'an object';
  }
}

function checkDecimalInteger(value: unknown, signed: boolean): string | undefined {
  if (typeof value !== 'string' || !DECIMAL_INTEGER_PATTERN.test(value)) {
    return signed ? 'a canonical int64 decimal string' : 'a canonical uint64 decimal string';
  }
  // Up to 18 characters every value is in range, so only its sign matters.
  if (value.length <= 18 && (signed || !value.startsWith('-'))) return undefined;
  const parsed = BigInt(value);
  const minimum = signed ? SIGNED_64_MIN : 0n;
  const maximum = signed ? (1n << 63n) - 1n : UNSIGNED_64_MAX;
  if (parsed < minimum || parsed > maximum) {
    return signed ? 'an int64 value' : 'a uint64 value';
  }
  return undefined;
}

function requiredPropertyError(path: string, name: string): TypeError {
  return new TypeError(`framework-json-v1 required property '${path}.${name}' is missing.`);
}

function additionalPropertyError(path: string): TypeError {
  return new TypeError(`framework-json-v1 property '${path}' is not allowed.`);
}

function isJsonObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

const hasOwn = Object.prototype.hasOwnProperty;

// Bound once: a class that extends String, such as one in @redis/client, turns String.prototype into
// a slow dictionary in V8, and then every text.method() is a full property lookup. The decoder calls
// these for each character or token, so it never goes through the prototype.
const charCodeAt = bindStringMethod(String.prototype.charCodeAt);
const indexOf = bindStringMethod(String.prototype.indexOf);
const slice = bindStringMethod(String.prototype.slice);
const startsWith = bindStringMethod(String.prototype.startsWith);

function bindStringMethod<TArgs extends unknown[], TResult>(
  method: (this: string, ...args: TArgs) => TResult
): (text: string, ...args: TArgs) => TResult {
  return Function.prototype.call.bind(method) as (text: string, ...args: TArgs) => TResult;
}

type JsonObjectSchema = Extract<JsonWireSchema, { type: 'object' }>;

function withoutNullable(schema: ZLinkJsonSchema): JsonWireSchema;
function withoutNullable(schema: ZLinkJsonSchema | undefined): JsonWireSchema | undefined;
function withoutNullable(schema: ZLinkJsonSchema | undefined): JsonWireSchema | undefined {
  while (schema?.type === 'nullable') schema = schema.value;
  return schema;
}

function itemSchema(schema: ZLinkJsonSchema | undefined): ZLinkJsonSchema | undefined {
  const expected = withoutNullable(schema);
  return expected?.type === 'array' ? expected.items : undefined;
}

/** Schema of a property, or undefined if the schema does not describe that name. */
function propertySchema(
  schema: JsonWireSchema | undefined,
  name: string
): ZLinkJsonSchema | undefined {
  if (schema?.type === 'record') return schema.values;
  return schema?.type === 'object' && hasOwn.call(schema.properties, name)
    ? schema.properties[name]
    : undefined;
}

/** Defines an own property for every name; assigning '__proto__' would change the prototype. */
function setJsonProperty(object: Record<string, unknown>, name: string, value: unknown): void {
  if (name === '__proto__') {
    Object.defineProperty(object, name, {
      value,
      enumerable: true,
      configurable: true,
      writable: true
    });
  } else {
    object[name] = value;
  }
}

/** Set of names without a prototype, so that every name is only a key. */
type NameRecord = Record<string, true>;

class SchemaFailure {
  constructor(
    readonly errorAt: (path: string) => TypeError,
    /** Path from the value being read to the failing value; it grows while the decoder returns. */
    public path = ''
  ) {}
}

function pathSegment(key: string | number): string {
  return typeof key === 'number' ? `[${key}]` : `.${key}`;
}

function undeclaredFailure(schema: JsonObjectSchema, name: string): SchemaFailure | undefined {
  return schema.additionalProperties === false
    ? new SchemaFailure(additionalPropertyError, pathSegment(name))
    : undefined;
}

const END_OF_TEXT = -1;
const QUOTE = 0x22;
const COMMA = 0x2c;
const MINUS = 0x2d;
const COLON = 0x3a;
const OPEN_BRACKET = 0x5b;
const BACKSLASH = 0x5c;
const CLOSE_BRACKET = 0x5d;
const OPEN_BRACE = 0x7b;
const CLOSE_BRACE = 0x7d;

// A value up to this length may be a slice, which engines copy. They may represent a longer slice as
// a view that keeps the whole text alive, so JSON.parse makes the copy of a longer value.
const COPIED_SLICE_LENGTH = 12;
// Up to this many digits the digits and the power of ten are both exact, so one division rounds the
// decimal correctly.
const EXACT_DECIMAL_DIGITS = 15;

/**
 * Reads a text once. The place that reads a token also decides its grammar, duplicate names, value
 * and schema. The object being built is the record of the names already seen.
 *
 * A text that is not valid JSON fails with that error even if an earlier value does not match the
 * schema, so a schema failure waits in `failure` until the whole text has been read.
 */
class JsonDecoder {
  private index = 0;
  /** Failure of the value just read, or of the first failing value inside it. */
  failure: SchemaFailure | undefined;
  /** Offset of the first string with an unescaped control character. */
  private controlCharacterOffset: number | undefined;

  constructor(
    private readonly text: string,
    private readonly options: FrameworkJsonParseOptions,
    private readonly decodeBytes: (value: string) => Uint8Array
  ) {}

  decode(schema?: ZLinkJsonSchema): unknown {
    const value = this.readValue(schema);
    this.nextToken();
    if (this.index !== this.text.length) this.fail('trailing data');
    if (this.controlCharacterOffset !== undefined) {
      this.fail('escaped control characters in the string', this.controlCharacterOffset);
    }
    return value;
  }

  /** A reviver receives wire values and may replace them, so the schema applies to its result. */
  decodeRevived(reviver: JsonReviver, schema?: ZLinkJsonSchema): unknown {
    const value = revive({ '': this.decode() }, '', reviver);
    return schema === undefined ? value : this.applySchema(value, schema);
  }

  private readValue(schema: ZLinkJsonSchema | undefined): unknown {
    let value: unknown;
    switch (this.nextToken()) {
      case QUOTE:
        value = this.readString();
        break;
      case OPEN_BRACE:
        value = this.readObject(withoutNullable(schema));
        break;
      case OPEN_BRACKET:
        value = this.readArray(itemSchema(schema));
        break;
      case 0x74 /* t */:
        this.readLiteral('true');
        value = true;
        break;
      case 0x66 /* f */:
        this.readLiteral('false');
        value = false;
        break;
      case 0x6e /* n */:
        this.readLiteral('null');
        value = null;
        break;
      default:
        value = this.readNumber();
    }
    return schema === undefined ? value : this.convert(value, schema);
  }

  /** Checks and converts one value whose items or properties have already been converted. */
  private convert(value: unknown, schema: ZLinkJsonSchema): unknown {
    if (value === null && schema.type === 'nullable') return null;
    const expected = withoutNullable(schema);
    const failure = checkJsonWireValue(value, expected);
    if (failure !== undefined) {
      // Only the first failure of a text is thrown, so the names are joined only for that one.
      this.failure = new SchemaFailure((path) => {
        const description =
          failure === ENUM_WIRE_FAILURE
            ? `one of ${(expected as Extract<JsonWireSchema, { type: 'enum' }>).names.join(', ')}`
            : failure;
        return new TypeError(`framework-json-v1 value '${path}' must be ${description}.`);
      });
      return value;
    }
    switch (expected.type) {
      case 'bytes':
        // The selected decoder returns fresh storage owned by this value.
        return this.decodeBytes(value as string);
      case 'int64':
      case 'uint64':
        return BigInt(value as string);
      default:
        return value;
    }
  }

  private readObject(schema: JsonWireSchema | undefined): Record<string, unknown> {
    const object: Record<string, unknown> = {};
    // Names the schema does not declare. Their values are dropped, so `object` does not record them.
    let undeclared: NameRecord | undefined;
    let failure: SchemaFailure | undefined;
    this.index++;
    if (this.nextToken() === CLOSE_BRACE) {
      this.index++;
    } else {
      do {
        if (this.nextToken() !== QUOTE) this.fail('object property name');
        const name = this.readPlainString();
        if (hasOwn.call(object, name) || undeclared?.[name] === true) {
          throw new SyntaxError(`framework-json-v1 duplicate property '${name}'.`);
        }
        if (this.options.rejectPropertyName?.(name) === true) {
          throw new SyntaxError(`framework-json-v1 property '${name}' is not allowed.`);
        }
        if (this.nextToken() !== COLON) this.fail("':' after object property");
        this.index++;
        const expected = propertySchema(schema, name);
        const value = this.readValue(expected);
        if (expected === undefined && schema?.type === 'object') {
          undeclared ??= Object.create(null) as NameRecord;
          undeclared[name] = true;
          failure ??= undeclaredFailure(schema, name);
        } else {
          setJsonProperty(object, name, value);
          if (this.failure !== undefined) failure = this.firstFailure(failure, name);
        }
      } while (this.hasNext(CLOSE_BRACE, "',' or '}' after object property"));
      this.failure = failure;
    }
    if (schema?.type === 'object') this.checkRequired(schema, object, undeclared);
    return object;
  }

  private readArray(items: ZLinkJsonSchema | undefined): unknown[] {
    const array: unknown[] = [];
    let failure: SchemaFailure | undefined;
    this.index++;
    if (this.nextToken() === CLOSE_BRACKET) {
      this.index++;
    } else {
      do {
        array.push(this.readValue(items));
        if (this.failure !== undefined) failure = this.firstFailure(failure, array.length - 1);
      } while (this.hasNext(CLOSE_BRACKET, "',' or ']' after array item"));
      this.failure = failure;
    }
    return array;
  }

  private firstFailure(first: SchemaFailure | undefined, key: string | number): SchemaFailure {
    const failure = this.takeFailure(key);
    return first ?? failure;
  }

  /** Moves the failure of the value under an array index or a property name to its container. */
  private takeFailure(key: string | number): SchemaFailure {
    const failure = this.failure!;
    this.failure = undefined;
    failure.path = pathSegment(key) + failure.path;
    return failure;
  }

  /** A missing required property is reported before the other failures of the same object. */
  private checkRequired(schema: JsonObjectSchema, object: object, undeclared?: NameRecord): void {
    const required = schema.required;
    for (let index = 0; index < required.length; index++) {
      const name = required[index]!;
      if (hasOwn.call(object, name) || undeclared?.[name] === true) continue;
      this.failure = new SchemaFailure((path) => requiredPropertyError(path, name));
      return;
    }
  }

  /** Applies the schema to a value a reviver returned; `convert` decides each value as usual. */
  private applySchema(value: unknown, schema: ZLinkJsonSchema): unknown {
    const expected = withoutNullable(schema);
    let failure: SchemaFailure | undefined;
    let converted = value;
    if (expected.type === 'array' && Array.isArray(value)) {
      converted = value.map((item: unknown, index) => {
        const result = this.applySchema(item, expected.items);
        if (this.failure !== undefined) failure = this.firstFailure(failure, index);
        return result;
      });
      this.failure = failure;
    } else if ((expected.type === 'object' || expected.type === 'record') && isJsonObject(value)) {
      const object: Record<string, unknown> = {};
      for (const name in value) {
        if (!hasOwn.call(value, name)) continue;
        const property = propertySchema(expected, name);
        if (property !== undefined) {
          setJsonProperty(object, name, this.applySchema(value[name], property));
          if (this.failure !== undefined) failure = this.firstFailure(failure, name);
        } else if (expected.type === 'object') {
          failure ??= undeclaredFailure(expected, name);
        }
      }
      this.failure = failure;
      if (expected.type === 'object') this.checkRequired(expected, value);
      converted = object;
    }
    return this.convert(converted, schema);
  }

  /** Looks for the closing quote first, because walking into a long string is wasted work. */
  private readString(): string {
    const end = indexOf(this.text, '"', this.index + 1);
    return end - this.index > COPIED_SLICE_LENGTH + 1 ? this.parseString() : this.readPlainString();
  }

  /**
   * A string without a backslash or a control character is its own value. A property name is read
   * here whatever its length: the object keeps its own copy of the name, not this slice.
   */
  private readPlainString(): string {
    const text = this.text;
    const start = this.index + 1;
    for (let index = start; index < text.length; index++) {
      const code = charCodeAt(text, index);
      if (code === QUOTE) {
        this.index = index + 1;
        return slice(text, start, index);
      }
      if (code < 0x20 || code === BACKSLASH) break;
    }
    return this.parseString();
  }

  /** JSON.parse decides every other string, and only that token. */
  private parseString(): string {
    const text = this.text;
    const start = this.index;
    let end = indexOf(text, '"', start + 1);
    while (end !== -1 && isEscaped(text, end)) end = indexOf(text, '"', end + 1);
    if (end === -1) this.fail('unterminated string', text.length);
    this.index = end + 1;
    const token = slice(text, start, end + 1);
    // The text is rejected anyway, so one text costs at most one JSON.parse error of this kind.
    if (this.controlCharacterOffset !== undefined && !token.includes('\\')) {
      return slice(token, 1, -1);
    }
    try {
      return JSON.parse(token) as string;
    } catch {
      if (token.includes('\\')) this.fail('valid escapes in the string', start);
      // Only a control character is left. It is reported after the text, so that the property
      // callback still receives the name.
      this.controlCharacterOffset = start;
      return slice(token, 1, -1);
    }
  }

  private readLiteral(literal: string): void {
    if (!startsWith(this.text, literal, this.index)) this.fail(literal);
    this.index += literal.length;
  }

  private readNumber(): number {
    const text = this.text;
    const start = this.index;
    const negative = charCodeAt(text, start) === MINUS;
    let index = negative ? start + 1 : start;
    let code = charCodeAt(text, index);
    if (!isDigit(code)) this.fail('JSON value');
    const digitsStart = index;
    let digits = code - 0x30;
    let scale = 1;
    code = charCodeAt(text, ++index);
    if (digits !== 0) {
      while (isDigit(code)) {
        digits = digits * 10 + (code - 0x30);
        code = charCodeAt(text, ++index);
      }
    }
    // A dot or an exponent without a digit is not part of the number; the caller rejects it.
    if (code === 0x2e /* . */ && isDigit(charCodeAt(text, index + 1))) {
      code = charCodeAt(text, ++index);
      do {
        digits = digits * 10 + (code - 0x30);
        scale *= 10;
        code = charCodeAt(text, ++index);
      } while (isDigit(code));
    }
    const digitsEnd = index;
    if (code === 0x65 /* e */ || code === 0x45 /* E */) {
      const sign = charCodeAt(text, index + 1);
      const exponent = sign === 0x2b /* + */ || sign === MINUS ? index + 2 : index + 1;
      if (isDigit(charCodeAt(text, exponent))) {
        index = exponent + 1;
        while (isDigit(charCodeAt(text, index))) index++;
      }
    }
    this.index = index;
    if (index === digitsEnd && index - digitsStart <= EXACT_DECIMAL_DIGITS) {
      return (negative ? -digits : digits) / scale;
    }
    const value = Number(slice(text, start, index));
    if (!Number.isFinite(value)) {
      throw new TypeError('framework-json-v1 only accepts finite JSON numbers.');
    }
    return value;
  }

  /** Consumes the delimiter after an item. */
  private hasNext(close: number, expected: string): boolean {
    const code = this.nextToken();
    if (code !== COMMA && code !== close) this.fail(expected);
    this.index++;
    return code === COMMA;
  }

  /**
   * Skips whitespace and returns the code of the next token's first character. It never reads past
   * the end: after one such read V8 stops inlining charCodeAt here.
   */
  private nextToken(): number {
    while (this.index < this.text.length) {
      const code = charCodeAt(this.text, this.index);
      if (code !== 0x20 && code !== 0x0a && code !== 0x0d && code !== 0x09) return code;
      this.index++;
    }
    return END_OF_TEXT;
  }

  private fail(expected: string, offset = this.index): never {
    throw new SyntaxError(`framework-json-v1 expected ${expected} at offset ${offset}.`);
  }
}

function isDigit(code: number): boolean {
  return code >= 0x30 && code <= 0x39;
}

/** An odd number of backslashes before the quote escapes it. */
function isEscaped(text: string, quote: number): boolean {
  let index = quote;
  while (charCodeAt(text, index - 1) === BACKSLASH) index--;
  return (quote - index) % 2 === 1;
}

/** Calls the reviver in the order and with the holders of ECMAScript InternalizeJSONProperty. */
function revive(holder: object, key: string, reviver: JsonReviver): unknown {
  const value: unknown = Reflect.get(holder, key);
  if ((typeof value === 'object' && value !== null) || typeof value === 'function') {
    const names = Array.isArray(value)
      ? Array.from({ length: value.length }, (_, index) => String(index))
      : Object.keys(value);
    for (const name of names) {
      const item = revive(value, name, reviver);
      if (item === undefined) {
        Reflect.deleteProperty(value, name);
      } else {
        Reflect.defineProperty(value, name, {
          value: item,
          enumerable: true,
          configurable: true,
          writable: true
        });
      }
    }
  }
  return reviver.call(holder, key, value);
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
