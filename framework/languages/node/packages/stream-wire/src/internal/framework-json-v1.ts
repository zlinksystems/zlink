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

const NEEDS_REPLACER_FALLBACK = Symbol('needs-replacer-fallback');
const MAX_FAST_PROJECT_DEPTH = 64;

function hasCallableToJsonOnFunction(value: unknown): boolean {
  return (
    typeof value === 'function' &&
    typeof (value as { readonly toJSON?: unknown }).toJSON === 'function'
  );
}

function projectForStringifyWithSchema(
  value: unknown,
  schema: ZLinkJsonSchema,
  encodeBytes: (bytes: Uint8Array) => string,
  primitiveBrands: JsonPrimitiveBrands,
  depth: number
): unknown {
  if (
    depth > MAX_FAST_PROJECT_DEPTH ||
    isRawJson?.(value) === true ||
    hasCallableToJsonOnFunction(value)
  ) {
    return NEEDS_REPLACER_FALLBACK;
  }
  const projected = unboxJsonPrimitive(
    frameworkJsonV1Value(value, value, encodeBytes),
    primitiveBrands
  );
  const omitted =
    projected === undefined || typeof projected === 'function' || typeof projected === 'symbol';
  let expected: ZLinkJsonSchema = schema;
  const wireValue = jsonWireValue(projected, omitted);
  while (expected.type === 'nullable' && wireValue !== null) expected = expected.value;
  if (expected.type === 'nullable') return projected;
  if (!isValidJsonWireValue(wireValue, expected)) return NEEDS_REPLACER_FALLBACK;
  switch (expected.type) {
    case 'array': {
      const input = projected as unknown[];
      let copy: unknown[] | undefined;
      for (let index = 0; index < input.length; index++) {
        const rawItem = input[index];
        const nextItem = projectForStringifyWithSchema(
          rawItem,
          expected.items,
          encodeBytes,
          primitiveBrands,
          depth + 1
        );
        if (nextItem === NEEDS_REPLACER_FALLBACK) return NEEDS_REPLACER_FALLBACK;
        if (nextItem !== rawItem) {
          copy ??= input.slice();
          copy[index] = nextItem;
        }
      }
      return copy ?? input;
    }
    case 'record': {
      const input = projected as Record<string, unknown>;
      let copy: Record<string, unknown> | undefined;
      for (const name in input) {
        if (!Object.prototype.hasOwnProperty.call(input, name)) continue;
        const rawItem = input[name];
        if (hasCallableToJsonOnFunction(rawItem)) return NEEDS_REPLACER_FALLBACK;
        if (rawItem === undefined || typeof rawItem === 'function' || typeof rawItem === 'symbol') {
          continue;
        }
        const nextItem = projectForStringifyWithSchema(
          rawItem,
          expected.values,
          encodeBytes,
          primitiveBrands,
          depth + 1
        );
        if (nextItem === NEEDS_REPLACER_FALLBACK) return NEEDS_REPLACER_FALLBACK;
        if (nextItem !== rawItem) {
          copy ??= { ...input };
          copy[name] = nextItem;
        }
      }
      return copy ?? input;
    }
    case 'object': {
      const input = projected as Record<string, unknown>;
      const properties = expected.properties;
      const required = expected.required;
      let copy: Record<string, unknown> | undefined;
      for (let index = 0; index < required.length; index++) {
        const name = required[index]!;
        if (!Object.prototype.propertyIsEnumerable.call(input, name)) {
          return NEEDS_REPLACER_FALLBACK;
        }
      }
      for (const name in input) {
        if (!Object.prototype.hasOwnProperty.call(input, name)) continue;
        const rawItem = input[name];
        if (hasCallableToJsonOnFunction(rawItem)) return NEEDS_REPLACER_FALLBACK;
        if (rawItem === undefined || typeof rawItem === 'function' || typeof rawItem === 'symbol') {
          if (required.includes(name)) return NEEDS_REPLACER_FALLBACK;
          continue;
        }
        const hasPropertySchema = Object.prototype.hasOwnProperty.call(properties, name);
        const propertySchema: unknown = hasPropertySchema ? properties[name] : undefined;
        if (!hasPropertySchema || propertySchema === undefined) {
          if (expected.additionalProperties === false) {
            return NEEDS_REPLACER_FALLBACK;
          }
          const nextUnknown = projectWithoutSchema(
            rawItem,
            encodeBytes,
            primitiveBrands,
            depth + 1
          );
          if (nextUnknown === NEEDS_REPLACER_FALLBACK) return NEEDS_REPLACER_FALLBACK;
          if (nextUnknown !== rawItem) {
            copy ??= { ...input };
            copy[name] = nextUnknown;
          }
          continue;
        }
        const nextItem = projectForStringifyWithSchema(
          rawItem,
          propertySchema as ZLinkJsonSchema,
          encodeBytes,
          primitiveBrands,
          depth + 1
        );
        if (nextItem === NEEDS_REPLACER_FALLBACK) return NEEDS_REPLACER_FALLBACK;
        if (nextItem !== rawItem) {
          copy ??= { ...input };
          copy[name] = nextItem;
        }
      }
      return copy ?? input;
    }
    default:
      return projected;
  }
}

function projectWithoutSchema(
  value: unknown,
  encodeBytes: (bytes: Uint8Array) => string,
  primitiveBrands: JsonPrimitiveBrands,
  depth: number
): unknown {
  if (
    depth > MAX_FAST_PROJECT_DEPTH ||
    isRawJson?.(value) === true ||
    hasCallableToJsonOnFunction(value)
  ) {
    return NEEDS_REPLACER_FALLBACK;
  }
  const projected = unboxJsonPrimitive(
    frameworkJsonV1Value(value, value, encodeBytes),
    primitiveBrands
  );
  if (projected === null || typeof projected !== 'object') return projected;
  if (Array.isArray(projected)) {
    let copy: unknown[] | undefined;
    for (let index = 0; index < projected.length; index++) {
      const rawItem = projected[index];
      const nextItem = projectWithoutSchema(rawItem, encodeBytes, primitiveBrands, depth + 1);
      if (nextItem === NEEDS_REPLACER_FALLBACK) return NEEDS_REPLACER_FALLBACK;
      if (nextItem !== rawItem) {
        copy ??= projected.slice();
        copy[index] = nextItem;
      }
    }
    return copy ?? projected;
  }
  const input = projected as Record<string, unknown>;
  let copy: Record<string, unknown> | undefined;
  for (const name in input) {
    if (!Object.prototype.hasOwnProperty.call(input, name)) continue;
    const rawItem = input[name];
    if (hasCallableToJsonOnFunction(rawItem)) return NEEDS_REPLACER_FALLBACK;
    if (rawItem === undefined || typeof rawItem === 'function' || typeof rawItem === 'symbol') {
      continue;
    }
    const nextItem = projectWithoutSchema(rawItem, encodeBytes, primitiveBrands, depth + 1);
    if (nextItem === NEEDS_REPLACER_FALLBACK) return NEEDS_REPLACER_FALLBACK;
    if (nextItem !== rawItem) {
      copy ??= { ...input };
      copy[name] = nextItem;
    }
  }
  return copy ?? input;
}

function stringifyWithSchema(
  value: unknown,
  schema: ZLinkJsonSchema,
  encodeBytes: (bytes: Uint8Array) => string,
  replacer: JsonReplacer | undefined,
  primitiveBrands: JsonPrimitiveBrands
): string {
  if (replacer === undefined) {
    const prepared = projectForStringifyWithSchema(value, schema, encodeBytes, primitiveBrands, 0);
    if (prepared !== NEEDS_REPLACER_FALLBACK) {
      const encoded = JSON.stringify(prepared) as string | undefined;
      if (encoded === undefined) throw new SyntaxError('"undefined" is not valid JSON');
      return encoded;
    }
  }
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
  new JsonPropertyScanner(text, options).scan(schema);
  const parsed = JSON.parse(text, reviver);
  return schema === undefined ? parsed : visitJsonWireValue(parsed, schema, '$', decodeBytes);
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
  const parsed = BigInt(value);
  const minimum = signed ? SIGNED_64_MIN : 0n;
  const maximum = signed ? (1n << 63n) - 1n : UNSIGNED_64_MAX;
  if (parsed < minimum || parsed > maximum) {
    return signed ? 'an int64 value' : 'a uint64 value';
  }
  return undefined;
}

function isValidJsonWireValue(value: unknown, schema: JsonWireSchema): boolean {
  return checkJsonWireValue(value, schema) === undefined;
}

function validateJsonWireValue(value: unknown, schema: JsonWireSchema, path: string): void {
  const failure = checkJsonWireValue(value, schema);
  if (failure !== undefined) {
    schemaFailure(
      path,
      failure === ENUM_WIRE_FAILURE
        ? `one of ${(schema as Extract<JsonWireSchema, { type: 'enum' }>).names.join(', ')}`
        : failure
    );
  }
}

function visitJsonWireValue(
  value: unknown,
  schema: ZLinkJsonSchema,
  path: string,
  decodeBytes?: (value: string) => Uint8Array
): unknown {
  if (schema.type === 'nullable') {
    return value === null ? null : visitJsonWireValue(value, schema.value, path, decodeBytes);
  }
  validateJsonWireValue(value, schema, path);
  switch (schema.type) {
    case 'bytes':
      // The selected decoder returns fresh storage owned by this value.
      return decodeBytes === undefined ? value : decodeBytes(value as string);
    case 'int64':
    case 'uint64':
      return decodeBytes === undefined ? value : BigInt(value as string);
    case 'array':
      return (value as unknown[]).map((item, index) =>
        visitJsonWireValue(item, schema.items, `${path}[${index}]`, decodeBytes)
      );
    case 'record': {
      const input = value as Record<string, unknown>;
      const result: Record<string, unknown> = {};
      for (const name in input) {
        if (!Object.prototype.hasOwnProperty.call(input, name)) continue;
        result[name] = visitJsonWireValue(
          input[name],
          schema.values,
          `${path}.${name}`,
          decodeBytes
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
      for (const name in input) {
        if (!Object.prototype.hasOwnProperty.call(input, name)) continue;
        const hasPropertySchema = Object.prototype.hasOwnProperty.call(properties, name);
        const propertySchema: unknown = hasPropertySchema ? properties[name] : undefined;
        if (!hasPropertySchema || propertySchema === undefined) {
          if (schema.additionalProperties === false) {
            throw additionalPropertyError(`${path}.${name}`);
          }
          continue;
        }
        result[name] = visitJsonWireValue(
          input[name],
          propertySchema as ZLinkJsonSchema,
          `${path}.${name}`,
          decodeBytes
        );
      }
      return result;
    }
    default:
      return value;
  }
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

const MAX_SCANNER_KEY_SET_POOL = 64;
const scannerKeySetPool: Set<string>[] = [];

function acquireScannerKeySet(): Set<string> {
  return scannerKeySetPool.pop() ?? new Set<string>();
}

function releaseScannerKeySet(set: Set<string>): void {
  set.clear();
  if (scannerKeySetPool.length < MAX_SCANNER_KEY_SET_POOL) {
    scannerKeySetPool.push(set);
  }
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
    try {
      for (;;) {
        if (this.text[this.index] !== '"') this.fail('object property name');
        const property = this.scanString(true)!;
        const known = plan?.get(property);
        const mask = known?.mask ?? 0;
        let duplicate: boolean;
        if (mask === 0) {
          other ??= acquireScannerKeySet();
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
    } finally {
      if (other !== undefined) releaseScannerKeySet(other);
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
    const text = this.text;
    const len = text.length;
    const start = this.index;
    let index = start;
    if (text.charCodeAt(index) === 0x2d /* - */) index++;
    if (index >= len) this.fail('JSON value');
    let code = text.charCodeAt(index);
    if (code === 0x30 /* 0 */) {
      index++;
    } else if (code >= 0x31 /* 1 */ && code <= 0x39 /* 9 */) {
      index++;
      while (index < len) {
        code = text.charCodeAt(index);
        if (code < 0x30 || code > 0x39) break;
        index++;
      }
    } else {
      this.fail('JSON value');
    }
    const intEnd = index;
    if (index < len && text.charCodeAt(index) === 0x2e /* . */) {
      const dotIndex = index;
      index++;
      while (index < len) {
        code = text.charCodeAt(index);
        if (code < 0x30 || code > 0x39) break;
        index++;
      }
      if (index === dotIndex + 1) index = dotIndex;
    }
    let hasExponent = false;
    if (index < len) {
      code = text.charCodeAt(index);
      if (code === 0x65 /* e */ || code === 0x45 /* E */) {
        const expMarkerIndex = index;
        index++;
        if (index < len) {
          code = text.charCodeAt(index);
          if (code === 0x2b /* + */ || code === 0x2d /* - */) index++;
        }
        const expDigitsStart = index;
        while (index < len) {
          code = text.charCodeAt(index);
          if (code < 0x30 || code > 0x39) break;
          index++;
        }
        if (index === expDigitsStart) {
          index = expMarkerIndex;
        } else {
          hasExponent = true;
        }
      }
    }
    if (hasExponent || intEnd - start >= 308) {
      if (!Number.isFinite(Number(text.slice(start, index)))) {
        throw new TypeError('framework-json-v1 only accepts finite JSON numbers.');
      }
    }
    this.index = index;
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
