const assert = require('node:assert/strict');
const test = require('node:test');

const nodeJson = require('../../packages/framework/dist/runtime/messaging/framework-json-v1');
const wireJson = require('../../packages/stream-wire/dist/internal/framework-json-v1');

function captureOutcome(fn) {
  try {
    return { ok: true, value: fn() };
  } catch (error) {
    return {
      ok: false,
      name: error?.constructor?.name ?? typeof error,
      message: error instanceof Error ? error.message : String(error)
    };
  }
}

test('schema projection emits the value read and validated once', () => {
  const int32 = { type: 'int32' };
  const cases = [
    {
      schema: {
        type: 'object',
        properties: { a: int32 },
        required: ['a'],
        additionalProperties: false
      },
      make: (value) => value,
      expected: '{"a":1}'
    },
    {
      schema: { type: 'array', items: int32 },
      make: (value) => [value],
      expected: '[{"a":1}]',
      nested: true
    },
    { schema: { type: 'record', values: int32 }, make: (value) => value, expected: '{"a":1}' },
    {
      schema: { type: 'object', properties: {}, required: [], additionalProperties: true },
      make: (value) => value,
      expected: '{"a":1}'
    }
  ];
  for (const vector of cases) {
    let reads = 0;
    const value = {};
    Object.defineProperty(value, 'a', {
      enumerable: true,
      get() {
        return ++reads === 1 ? 1 : 'x';
      }
    });
    const schema = vector.nested
      ? {
          type: 'array',
          items: {
            type: 'object',
            properties: { a: int32 },
            required: ['a'],
            additionalProperties: false
          }
        }
      : vector.schema;
    assert.equal(nodeJson.stringifyFrameworkJsonV1(vector.make(value), schema), vector.expected);
    assert.equal(reads, 1);
  }
  let reads = 0;
  const array = [0];
  Object.defineProperty(array, 0, {
    enumerable: true,
    get() {
      return ++reads === 1 ? 1 : 'x';
    }
  });
  assert.equal(nodeJson.stringifyFrameworkJsonV1(array, { type: 'array', items: int32 }), '[1]');
  assert.equal(reads, 1);
});

test('own __proto__ key retains legacy output', () => {
  const value = Object.create(null);
  Object.defineProperty(value, '__proto__', { enumerable: true, value: 1 });
  const schema = { type: 'record', values: { type: 'int32' } };
  assert.equal(nodeJson.stringifyFrameworkJsonV1(value, schema), '{"__proto__":1}');
});

test('schema encoding matches the a657162d9e outcomes across all vectors', () => {
  const nullableInt32 = { type: 'nullable', value: { type: 'int32' } };
  const deepNullableInt64 = {
    type: 'nullable',
    value: { type: 'nullable', value: { type: 'nullable', value: { type: 'int64' } } }
  };
  const nestedItemSchema = {
    type: 'object',
    properties: {
      id: { type: 'uint64' },
      tag: { type: 'enum', names: ['Alpha', 'Beta'] },
      payload: { type: 'bytes' },
      note: { type: 'nullable', value: { type: 'string' } }
    },
    required: ['id', 'tag', 'payload', 'note'],
    additionalProperties: false
  };
  const complexRootSchema = {
    type: 'object',
    properties: {
      title: { type: 'string' },
      count: { type: 'int32' },
      ratio: { type: 'number' },
      ok: { type: 'boolean' },
      items: { type: 'array', items: nestedItemSchema },
      metrics: { type: 'record', values: { type: 'int64' } },
      chain: {
        type: 'nullable',
        value: {
          type: 'object',
          properties: {
            list: {
              type: 'nullable',
              value: {
                type: 'array',
                items: {
                  type: 'nullable',
                  value: { type: 'bytes' }
                }
              }
            }
          },
          required: ['list'],
          additionalProperties: false
        }
      }
    },
    required: ['title', 'count', 'ratio', 'ok', 'items', 'metrics', 'chain'],
    additionalProperties: false
  };

  const strictPairSchema = {
    type: 'object',
    properties: {
      a: { type: 'int32' },
      b: { type: 'string' }
    },
    required: ['a', 'b'],
    additionalProperties: false
  };

  const openPairSchema = {
    type: 'object',
    properties: {
      a: { type: 'int32' },
      opt: { type: 'string' }
    },
    required: ['a'],
    additionalProperties: true
  };

  const backing = Buffer.from([0xde, 0xad, 0x01, 0x02, 0xff, 0xbe, 0xef]);
  const subarrayBytes = new Uint8Array(backing.buffer, backing.byteOffset + 2, 3);

  const nonEnumerableMissingRequired = { a: 7 };
  Object.defineProperty(nonEnumerableMissingRequired, 'b', {
    value: 'hidden',
    enumerable: false
  });

  const circularInAllowedExtra = { a: 1 };
  circularInAllowedExtra.self = circularInAllowedExtra;

  const circularBeforeSchemaError = { a: 'wrong-type' };
  circularBeforeSchemaError.self = circularBeforeSchemaError;

  const fnWithToJson = Object.assign(() => {}, {
    toJSON() {
      return 42;
    }
  });

  const ownProtoTranslated = Object.defineProperty({ a: 1 }, '__proto__', {
    value: { nested: 9n, raw: Uint8Array.of(3, 4) },
    enumerable: true,
    configurable: true,
    writable: true
  });

  const sparseNullableArray = [1, , 3];

  const vectors = [
    // 1. Empty objects & empty arrays
    {
      label: 'empty strict object',
      schema: { type: 'object', properties: {}, required: [], additionalProperties: false },
      make: () => ({})
    },
    {
      label: 'empty open object with optional field omitted',
      schema: {
        type: 'object',
        properties: { opt: { type: 'string' } },
        required: [],
        additionalProperties: true
      },
      make: () => ({})
    },
    {
      label: 'empty record',
      schema: { type: 'record', values: { type: 'int32' } },
      make: () => ({})
    },
    {
      label: 'empty array',
      schema: { type: 'array', items: { type: 'int32' } },
      make: () => []
    },

    // 2. Nested object / array / record
    {
      label: 'deeply nested valid object, array, record, and nullable chain',
      schema: complexRootSchema,
      make: () => ({
        title: 'hello',
        count: -42,
        ratio: 3.125,
        ok: true,
        items: [
          {
            id: 0n,
            tag: 'Alpha',
            payload: new Uint8Array(0),
            note: null
          },
          {
            id: 18446744073709551615n,
            tag: 'Beta',
            payload: subarrayBytes,
            note: '세계'
          }
        ],
        metrics: {
          min: -9223372036854775808n,
          max: 9223372036854775807n,
          skippedUndefined: undefined,
          skippedFn: () => {},
          skippedSym: Symbol('ignore')
        },
        chain: {
          list: [null, Buffer.from([7, 8, 9]), undefined]
        }
      })
    },
    {
      label: 'nested invalid enum inside array item',
      schema: complexRootSchema,
      make: () => ({
        title: 'hello',
        count: 1,
        ratio: 0.5,
        ok: false,
        items: [{ id: 1n, tag: 'Gamma', payload: Uint8Array.of(1), note: null }],
        metrics: {},
        chain: null
      })
    },

    // 3. additionalProperties allowed vs rejected
    {
      label:
        'additionalProperties true projects nested bigint, bytes, boxed primitives, and array undefined',
      schema: openPairSchema,
      make: () => ({
        a: 10,
        extraObj: {
          big: -99n,
          bytes: Uint8Array.of(1, 2),
          buf: Buffer.from([3, 4, 5]),
          boxedN: new Number(12),
          boxedS: new String('wrapped'),
          boxedB: new Boolean(false),
          omitU: undefined,
          omitF: () => {},
          omitS: Symbol('s'),
          arr: [1n, undefined, () => {}, Symbol('x'), new String('in-arr')]
        }
      })
    },
    {
      label: 'additionalProperties true preserves own __proto__ property with nested projections',
      schema: openPairSchema,
      make: () => ownProtoTranslated
    },
    {
      label: 'additionalProperties false rejects unknown property',
      schema: strictPairSchema,
      make: () => ({ a: 1, b: 'ok', extra: 123 })
    },
    {
      label:
        'additionalProperties false ignores unknown property whose value is undefined, function, or symbol',
      schema: strictPairSchema,
      make: () => ({
        a: 1,
        b: 'ok',
        extraUndef: undefined,
        extraFn: () => {},
        extraSym: Symbol('extra')
      })
    },
    {
      label:
        'additionalProperties false keeps Date stringify error ahead of disallowed property schema error',
      schema: strictPairSchema,
      make: () => ({ a: 1, b: 'ok', extra: new Date(0) })
    },
    {
      label:
        'additionalProperties false keeps nested non-finite stringify error ahead of disallowed property error',
      schema: strictPairSchema,
      make: () => ({ a: 1, b: 'ok', extra: { deep: Number.NaN } })
    },

    // 4. Missing required properties & precedence
    {
      label: 'missing required property when key is absent',
      schema: strictPairSchema,
      make: () => ({ a: 1 })
    },
    {
      label: 'missing required property when value is undefined',
      schema: strictPairSchema,
      make: () => ({ a: 1, b: undefined })
    },
    {
      label: 'missing required property when value is function or symbol',
      schema: strictPairSchema,
      make: () => ({ a: 1, b: Symbol('missing') })
    },
    {
      label: 'missing required property when key is non-enumerable own property',
      schema: strictPairSchema,
      make: () => nonEnumerableMissingRequired
    },
    {
      label: 'missing required property with undefined value overrides earlier sibling type error',
      schema: strictPairSchema,
      make: () => ({ a: 'not-an-int', b: undefined })
    },
    {
      label: 'stringify Date error overrides missing required property error',
      schema: strictPairSchema,
      make: () => ({ b: new Date(0) })
    },
    {
      label:
        'stringify non-finite error after undefined required key overrides missing required error',
      schema: strictPairSchema,
      make: () => ({ a: undefined, b: 'ok', extra: Number.POSITIVE_INFINITY })
    },

    // 5. undefined / function / symbol / hole inside arrays
    {
      label: 'array with undefined, function, symbol, and null under nullable item schema',
      schema: { type: 'array', items: nullableInt32 },
      make: () => [1, undefined, () => {}, Symbol('elem'), null, -2]
    },
    {
      label: 'sparse array under nullable item schema',
      schema: { type: 'array', items: nullableInt32 },
      make: () => sparseNullableArray
    },
    {
      label: 'array with undefined under non-nullable item schema fails at element index',
      schema: { type: 'array', items: { type: 'int32' } },
      make: () => [1, undefined, 3]
    },

    // 6. Nullable chains
    {
      label: 'triple nullable chain accepts null',
      schema: deepNullableInt64,
      make: () => null
    },
    {
      label: 'triple nullable chain projects bigint',
      schema: deepNullableInt64,
      make: () => -1234567890123456789n
    },
    {
      label: 'triple nullable chain rejects wrong non-null scalar',
      schema: deepNullableInt64,
      make: () => true
    },

    // 7. Uint8Array & Buffer
    {
      label: 'bytes schema accepts Uint8Array, Buffer, subarray, and canonical base64 string',
      schema: {
        type: 'array',
        items: { type: 'bytes' }
      },
      make: () => [
        new Uint8Array(0),
        Uint8Array.of(1),
        Uint8Array.of(1, 2),
        Buffer.from([1, 2, 3, 4]),
        subarrayBytes,
        'AQID'
      ]
    },
    {
      label: 'bytes schema rejects non-canonical padding bits',
      schema: { type: 'bytes' },
      make: () => 'AQJ='
    },

    // 8. bigint boundaries & out-of-range
    {
      label: 'bigint int64 and uint64 boundary values',
      schema: {
        type: 'object',
        properties: {
          iMin: { type: 'int64' },
          iMax: { type: 'int64' },
          uMin: { type: 'uint64' },
          uMax: { type: 'uint64' }
        },
        required: ['iMin', 'iMax', 'uMin', 'uMax'],
        additionalProperties: false
      },
      make: () => ({
        iMin: -(1n << 63n),
        iMax: (1n << 63n) - 1n,
        uMin: 0n,
        uMax: (1n << 64n) - 1n
      })
    },
    {
      label: 'bigint uint64 max rejected by int64 schema',
      schema: { type: 'int64' },
      make: () => (1n << 64n) - 1n
    },
    {
      label: 'bigint negative rejected by uint64 schema',
      schema: { type: 'uint64' },
      make: () => -1n
    },
    {
      label: 'bigint above uint64 max throws RangeError',
      schema: { type: 'uint64' },
      make: () => 1n << 64n
    },
    {
      label: 'bigint below int64 min throws RangeError',
      schema: { type: 'int64' },
      make: () => -(1n << 63n) - 1n
    },

    // 9. Date / toJSON / non-finite / function.toJSON / circular
    {
      label: 'Date rejected in typed string field',
      schema: {
        type: 'object',
        properties: { at: { type: 'string' } },
        required: ['at'],
        additionalProperties: false
      },
      make: () => ({ at: new Date(0) })
    },
    {
      label: 'custom toJSON object rejected in typed field',
      schema: {
        type: 'object',
        properties: { val: { type: 'string' } },
        required: ['val'],
        additionalProperties: false
      },
      make: () => ({
        val: {
          toJSON() {
            return 'serialized';
          }
        }
      })
    },
    {
      label: 'function with custom toJSON follows JSON.stringify and schema validation (accepted)',
      schema: {
        type: 'object',
        properties: { fn: { type: 'int32' } },
        required: ['fn'],
        additionalProperties: false
      },
      make: () => ({ fn: fnWithToJson })
    },
    {
      label: 'function with custom toJSON follows JSON.stringify and schema validation (rejected)',
      schema: {
        type: 'object',
        properties: { fn: { type: 'string' } },
        required: ['fn'],
        additionalProperties: false
      },
      make: () => ({ fn: fnWithToJson })
    },
    {
      label:
        'circular structure in allowed additional property throws TypeError instead of stack overflow',
      schema: openPairSchema,
      make: () => circularInAllowedExtra
    },
    {
      label: 'circular structure throws TypeError ahead of sibling schema error',
      schema: openPairSchema,
      make: () => circularBeforeSchemaError
    },

    // 10. Boxed Number, String, Boolean
    {
      label: 'boxed Number, String, and Boolean unbox across object, array, and record',
      schema: {
        type: 'object',
        properties: {
          n: { type: 'int32' },
          negZero: { type: 'number' },
          s: { type: 'string' },
          bFalse: { type: 'boolean' },
          bTrue: { type: 'boolean' },
          arr: { type: 'array', items: { type: 'boolean' } },
          rec: { type: 'record', values: { type: 'string' } }
        },
        required: ['n', 'negZero', 's', 'bFalse', 'bTrue', 'arr', 'rec'],
        additionalProperties: false
      },
      make: () => ({
        n: new Number(17),
        negZero: new Number(-0),
        s: new String('boxed-str'),
        bFalse: new Boolean(false),
        bTrue: new Boolean(true),
        arr: [new Boolean(true), new Boolean(false)],
        rec: { k: new String('v') }
      })
    },
    {
      label:
        'boxed NaN serializes as null under nullable number and fails under non-nullable number',
      schema: {
        type: 'object',
        properties: {
          okNull: { type: 'nullable', value: { type: 'number' } }
        },
        required: ['okNull'],
        additionalProperties: false
      },
      make: () => ({ okNull: new Number(Number.NaN) })
    },
    {
      label: 'boxed NaN rejected under non-nullable number',
      schema: { type: 'number' },
      make: () => new Number(Number.NaN)
    },

    // 11. Unicode & escape-requiring strings
    {
      label:
        'Unicode, control characters, quotes, backslashes, and lone surrogates in keys and values',
      schema: {
        type: 'record',
        values: { type: 'string' }
      },
      make: () => ({
        'quote"key\\slash': 'line1\nline2\r\t\b\f\u0000\u001f"\\/',
        한글키: '한글 값 과 😃 이모지 é',
        separators: '\u2028\u2029',
        loneSurrogate: '\ud800'
      })
    },

    // 12. Key ordering (insertion order, integer indices, copy-on-write projections, omitted keys)
    {
      label: 'key order preserved across mixed integer keys, projected fields, and omitted fields',
      schema: {
        type: 'object',
        properties: {
          z: { type: 'int64' },
          a: { type: 'string' },
          m: { type: 'bytes' },
          opt: { type: 'string' },
          2: { type: 'int32' },
          0: { type: 'int32' },
          10: { type: 'int32' }
        },
        required: ['z', 'a', 'm', '2', '0', '10'],
        additionalProperties: true
      },
      make: () => ({
        z: 99n,
        10: 10,
        skip1: undefined,
        a: 'alpha',
        2: 2,
        skip2: () => {},
        opt: undefined,
        m: Uint8Array.of(9, 8),
        0: 0,
        extraTail: new Boolean(true)
      })
    }
  ];

  const expectedOutcomes = [
    {
      ok: true,
      value: '{}'
    },
    {
      ok: true,
      value: '{}'
    },
    {
      ok: true,
      value: '{}'
    },
    {
      ok: true,
      value: '[]'
    },
    {
      ok: true,
      value:
        '{"title":"hello","count":-42,"ratio":3.125,"ok":true,"items":[{"id":"0","tag":"Alpha","payload":"","note":null},{"id":"18446744073709551615","tag":"Beta","payload":"AQL/","note":"세계"}],"metrics":{"min":"-9223372036854775808","max":"9223372036854775807"},"chain":{"list":[null,"BwgJ",null]}}'
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 value '$.items[0].tag' must be one of Alpha, Beta."
    },
    {
      ok: true,
      value:
        '{"a":10,"extraObj":{"big":"-99","bytes":"AQI=","buf":"AwQF","boxedN":12,"boxedS":"wrapped","boxedB":false,"arr":["1",null,null,null,"in-arr"]}}'
    },
    {
      ok: true,
      value: '{"a":1,"__proto__":{"nested":"9","raw":"AwQ="}}'
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 property '$.extra' is not allowed."
    },
    {
      ok: true,
      value: '{"a":1,"b":"ok"}'
    },
    {
      ok: false,
      name: 'TypeError',
      message: 'framework-json-v1 does not implicitly encode Date values.'
    },
    {
      ok: false,
      name: 'TypeError',
      message: 'framework-json-v1 only accepts finite JSON numbers.'
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 required property '$.b' is missing."
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 required property '$.b' is missing."
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 required property '$.b' is missing."
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 required property '$.b' is missing."
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 required property '$.b' is missing."
    },
    {
      ok: false,
      name: 'TypeError',
      message: 'framework-json-v1 does not implicitly encode Date values.'
    },
    {
      ok: false,
      name: 'TypeError',
      message: 'framework-json-v1 only accepts finite JSON numbers.'
    },
    {
      ok: true,
      value: '[1,null,null,null,null,-2]'
    },
    {
      ok: true,
      value: '[1,null,3]'
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 value '$[1]' must be an int32 JSON number."
    },
    {
      ok: true,
      value: 'null'
    },
    {
      ok: true,
      value: '"-1234567890123456789"'
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 value '$' must be a canonical int64 decimal string."
    },
    {
      ok: true,
      value: '["","AQ==","AQI=","AQIDBA==","AQL/","AQID"]'
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 value '$' must be canonical padded RFC 4648 base64."
    },
    {
      ok: true,
      value:
        '{"iMin":"-9223372036854775808","iMax":"9223372036854775807","uMin":"0","uMax":"18446744073709551615"}'
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 value '$' must be an int64 value."
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 value '$' must be a uint64 value."
    },
    {
      ok: false,
      name: 'RangeError',
      message: 'framework-json-v1 64-bit integer is outside the supported range.'
    },
    {
      ok: false,
      name: 'RangeError',
      message: 'framework-json-v1 64-bit integer is outside the supported range.'
    },
    {
      ok: false,
      name: 'TypeError',
      message: 'framework-json-v1 does not implicitly encode Date values.'
    },
    {
      ok: false,
      name: 'TypeError',
      message: 'framework-json-v1 does not implicitly invoke custom toJSON methods.'
    },
    {
      ok: true,
      value: '{"fn":42}'
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 value '$.fn' must be a string."
    },
    {
      ok: false,
      name: 'TypeError',
      message:
        "Converting circular structure to JSON\n    --> starting at object with constructor 'Object'\n    --- property 'self' closes the circle"
    },
    {
      ok: false,
      name: 'TypeError',
      message:
        "Converting circular structure to JSON\n    --> starting at object with constructor 'Object'\n    --- property 'self' closes the circle"
    },
    {
      ok: true,
      value:
        '{"n":17,"negZero":0,"s":"boxed-str","bFalse":false,"bTrue":true,"arr":[true,false],"rec":{"k":"v"}}'
    },
    {
      ok: true,
      value: '{"okNull":null}'
    },
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 value '$' must be a finite number."
    },
    {
      ok: true,
      value:
        '{"quote\\"key\\\\slash":"line1\\nline2\\r\\t\\b\\f\\u0000\\u001f\\"\\\\/","한글키":"한글 값 과 😃 이모지 é","separators":"  ","loneSurrogate":"\\ud800"}'
    },
    {
      ok: true,
      value: '{"0":0,"2":2,"10":10,"z":"99","a":"alpha","m":"CQg=","extraTail":true}'
    }
  ];
  assert.equal(vectors.length, expectedOutcomes.length);
  for (let index = 0; index < vectors.length; index++) {
    const vector = vectors[index];
    assert.deepEqual(
      captureOutcome(() => nodeJson.stringifyFrameworkJsonV1(vector.make(), vector.schema)),
      expectedOutcomes[index],
      vector.label
    );
  }
});

test('schema encoding reads changing getters once, including own __proto__', () => {
  let reads = 0;
  const value = Object.create(null);
  Object.defineProperty(value, '__proto__', { enumerable: true, value: 0 });
  Object.defineProperty(value, 'x', {
    enumerable: true,
    get() {
      reads++;
      return reads === 1 ? 1 : new Date(0);
    }
  });
  assert.equal(
    nodeJson.stringifyFrameworkJsonV1(value, { type: 'record', values: { type: 'int32' } }),
    '{"__proto__":0,"x":1}'
  );
  assert.equal(reads, 1);
});

test('schema encoding calls replacer with the original holder and key order', () => {
  const value = { a: 1, b: 2, c: 3 };
  const calls = [];
  const schema = {
    type: 'object',
    properties: { a: { type: 'int32' }, b: { type: 'int32' } },
    required: ['a'],
    additionalProperties: false
  };
  const encoded = nodeJson.stringifyFrameworkJsonV1(value, schema, function (key, item) {
    calls.push([key, this === value]);
    return key === 'a' ? item + 4 : key === 'c' ? undefined : item;
  });
  assert.equal(encoded, '{"a":5,"b":2}');
  assert.deepEqual(calls, [
    ['', false],
    ['a', true],
    ['b', true],
    ['c', true]
  ]);
  assert.deepEqual(
    captureOutcome(() =>
      nodeJson.stringifyFrameworkJsonV1(value, schema, () => {
        throw new RangeError('replacer failed');
      })
    ),
    { ok: false, name: 'RangeError', message: 'replacer failed' }
  );
});

test('schema encoding keeps serialization failures ahead of missing and type errors', () => {
  const schema = {
    type: 'object',
    properties: { a: { type: 'int32' }, b: { type: 'string' } },
    required: ['a', 'b'],
    additionalProperties: false
  };
  assert.deepEqual(
    captureOutcome(() =>
      nodeJson.stringifyFrameworkJsonV1({ a: 'wrong', extra: new Date(0) }, schema)
    ),
    {
      ok: false,
      name: 'TypeError',
      message: 'framework-json-v1 does not implicitly encode Date values.'
    }
  );
  assert.deepEqual(
    captureOutcome(() => nodeJson.stringifyFrameworkJsonV1({ a: 'wrong' }, schema)),
    {
      ok: false,
      name: 'TypeError',
      message: "framework-json-v1 required property '$.b' is missing."
    }
  );
});

test('schema errors name bracketed and empty property names like any other property', () => {
  const int32 = { type: 'int32' };
  const record = { type: 'record', values: int32 };
  const nested = { type: 'record', values: record };
  const message = (path) =>
    `framework-json-v1 value '${path}' must be an int32 JSON number.`;
  const vectors = [
    [{ '[0': { b: 'x' } }, nested, message('$.[0.b')],
    [{ '': 'x' }, record, message('$.')],
    [{ '': { '': 'x' } }, nested, message('$..')],
    [[{ a: 'x' }], { type: 'array', items: record }, message('$[0].a')]
  ];
  for (const [value, schema, expected] of vectors) {
    assert.throws(() => nodeJson.stringifyFrameworkJsonV1(value, schema), new TypeError(expected));
  }
  assert.equal(nodeJson.stringifyFrameworkJsonV1({ a: { '': undefined } }, nested), '{"a":{}}');
});

test('the browser stringifier unboxes primitives of every realm and leaves plain objects alone', () => {
  const vm = require('node:vm');
  const number = { type: 'number' };
  const string = { type: 'string' };
  const boolean = { type: 'boolean' };
  const tagged = Object.assign(new Number(4), { [Symbol.toStringTag]: 'Other' });
  const vectors = [
    [new Number(1), number, '1'],
    [vm.runInNewContext('new Number(2)'), number, '2'],
    [vm.runInNewContext("new String('s')"), string, '"s"'],
    [vm.runInNewContext('new Boolean(false)'), boolean, 'false'],
    [tagged, number, '4']
  ];
  for (const [value, schema, expected] of vectors) {
    assert.equal(wireJson.stringifyFrameworkJsonV1(value, schema), expected);
  }
  const record = { type: 'record', values: { type: 'int32' } };
  const lookalike = { [Symbol.toStringTag]: 'Number', a: 1 };
  assert.equal(wireJson.stringifyFrameworkJsonV1(lookalike, record), '{"a":1}');

  // Plain objects are the common case: none of the throwing valueOf checks may run for them.
  const valueOf = Number.prototype.valueOf;
  let calls = 0;
  const source = require('node:fs').readFileSync(
    require.resolve('../../packages/stream-wire/dist/internal/framework-json-v1'),
    'utf8'
  );
  const loaded = { exports: {} };
  try {
    Number.prototype.valueOf = function () {
      calls++;
      return valueOf.call(this);
    };
    new Function('exports', 'require', 'module', source)(loaded.exports, require, loaded);
  } finally {
    Number.prototype.valueOf = valueOf;
  }
  const items = { type: 'array', items: record };
  assert.equal(loaded.exports.stringifyFrameworkJsonV1([{ a: 1 }, { a: 2 }], items), '[{"a":1},{"a":2}]');
  assert.equal(calls, 0);
  loaded.exports.stringifyFrameworkJsonV1(new Number(3), number);
  assert.equal(calls, 1);
});

test('64-bit decimals keep their range and sign rules at every length', () => {
  const check = (type, text) => {
    try {
      return wireJson.stringifyFrameworkJsonV1(text, { type }) === JSON.stringify(text);
    } catch (error) {
      assert.ok(error instanceof TypeError);
      return false;
    }
  };
  for (const text of ['0', '7', '999999999999999999', '9223372036854775807']) {
    assert.equal(check('int64', text), true, text);
    assert.equal(check('uint64', text), true, text);
  }
  assert.equal(check('uint64', '18446744073709551615'), true);
  assert.equal(check('uint64', '18446744073709551616'), false);
  assert.equal(check('uint64', '-1'), false);
  assert.equal(check('int64', '-9223372036854775808'), true);
  assert.equal(check('int64', '-9223372036854775809'), false);
  assert.equal(check('int64', '9223372036854775808'), false);
});

test('bytes are encoded without calling Buffer.toJSON unless a replacer observes it', () => {
  const bytes = Buffer.from([1, 2, 3]);
  let calls = 0;
  bytes.toJSON = () => {
    calls++;
    return 'seen';
  };
  const schema = { type: 'array', items: { type: 'bytes' } };
  assert.equal(nodeJson.stringifyFrameworkJsonV1([bytes], schema), '["AQID"]');
  assert.equal(calls, 0);
});

test('schema encoding retains function toJSON and raw JSON behavior', () => {
  const fn = Object.assign(() => {}, { toJSON: () => 7 });
  assert.equal(
    nodeJson.stringifyFrameworkJsonV1(
      { fn },
      {
        type: 'object',
        properties: { fn: { type: 'int32' } },
        required: ['fn']
      }
    ),
    '{"fn":7}'
  );
  if (typeof JSON.rawJSON === 'function') {
    assert.equal(
      nodeJson.stringifyFrameworkJsonV1(
        { x: JSON.rawJSON('9') },
        {
          type: 'object',
          properties: { x: { type: 'int32' } },
          required: ['x']
        }
      ),
      '{"x":9}'
    );
  }
});

test('schema encoding calls toJSON before the user replacer', () => {
  const calls = [];
  const value = {
    x: {
      toJSON(key) {
        calls.push(`toJSON:${key}`);
        return 5;
      }
    }
  };
  const schema = {
    type: 'object',
    properties: { x: { type: 'int32' } },
    required: ['x']
  };
  assert.equal(
    nodeJson.stringifyFrameworkJsonV1(value, schema, function (key, item) {
      calls.push(`replacer:${key}`);
      return item;
    }),
    '{"x":5}'
  );
  assert.deepEqual(calls, ['replacer:', 'toJSON:x', 'replacer:x']);
});

test('schema encoding reports RangeError for very deep values', () => {
  let value = 0;
  for (let i = 0; i < 20000; i++) value = { child: value };
  assert.equal(
    captureOutcome(() =>
      nodeJson.stringifyFrameworkJsonV1(value, {
        type: 'object',
        properties: {},
        required: [],
        additionalProperties: true
      })
    ).name,
    'RangeError'
  );
});

test('circular structure keeps the native message after an encoded bigint', () => {
  const value = { a: 1n };
  value.self = value;
  const schema = {
    type: 'object',
    properties: { a: { type: 'int64' } },
    required: ['a'],
    additionalProperties: true
  };
  const outcome = captureOutcome(() => nodeJson.stringifyFrameworkJsonV1(value, schema));
  assert.deepEqual(outcome, {
    ok: false,
    name: 'TypeError',
    message:
      "Converting circular structure to JSON\n    --> starting at object with constructor 'Object'\n    --- property 'self' closes the circle"
  });
});

// Reference oracle replicating the exact baseline sticky regex scanner + JSON.parse pipeline
// from c0d85aca7c (`/-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/uy`).
const LEGACY_NUMBER_TOKEN_PATTERN = /-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/uy;

function legacyRegexParseSingleNumber(text) {
  let index = 0;
  while (
    index < text.length &&
    (text.charCodeAt(index) === 0x20 ||
      text.charCodeAt(index) === 0x09 ||
      text.charCodeAt(index) === 0x0a ||
      text.charCodeAt(index) === 0x0d)
  ) {
    index++;
  }
  LEGACY_NUMBER_TOKEN_PATTERN.lastIndex = index;
  const match = LEGACY_NUMBER_TOKEN_PATTERN.exec(text);
  if (match === null) {
    throw new SyntaxError(`framework-json-v1 expected JSON value at offset ${index}.`);
  }
  if (!Number.isFinite(Number(match[0]))) {
    throw new TypeError('framework-json-v1 only accepts finite JSON numbers.');
  }
  index += match[0].length;
  while (
    index < text.length &&
    (text.charCodeAt(index) === 0x20 ||
      text.charCodeAt(index) === 0x09 ||
      text.charCodeAt(index) === 0x0a ||
      text.charCodeAt(index) === 0x0d)
  ) {
    index++;
  }
  if (index !== text.length) {
    throw new SyntaxError(`framework-json-v1 expected trailing data at offset ${index}.`);
  }
  return JSON.parse(text);
}

function legacyRegexParseObjectNumber(token) {
  const text = `{"n":${token}}`;
  let index = 5;
  LEGACY_NUMBER_TOKEN_PATTERN.lastIndex = index;
  const match = LEGACY_NUMBER_TOKEN_PATTERN.exec(text);
  if (match === null) {
    throw new SyntaxError(`framework-json-v1 expected JSON value at offset ${index}.`);
  }
  if (!Number.isFinite(Number(match[0]))) {
    throw new TypeError('framework-json-v1 only accepts finite JSON numbers.');
  }
  index += match[0].length;
  const delimiter = text[index++];
  if (delimiter !== '}') {
    if (delimiter !== ',') {
      throw new SyntaxError(
        `framework-json-v1 expected ',' or '}' after object property at offset ${index}.`
      );
    }
    throw new SyntaxError(`framework-json-v1 expected object property name at offset ${index}.`);
  }
  if (index !== text.length) {
    throw new SyntaxError(`framework-json-v1 expected trailing data at offset ${index}.`);
  }
  return JSON.parse(text);
}

test('scanNumber matches legacy NUMBER_TOKEN_PATTERN acceptance, rejection, error kind, message, and finiteness', () => {
  const numberVectors = [
    ['zero', '0', { accept: true }],
    ['negative zero', '-0', { accept: true, negZero: true }],
    ['leading zero 01', '01', { accept: false, error: 'SyntaxError' }],
    ['negative leading zero -01', '-01', { accept: false, error: 'SyntaxError' }],
    ['trailing dot 1.', '1.', { accept: false, error: 'SyntaxError' }],
    ['leading dot .5', '.5', { accept: false, error: 'SyntaxError' }],
    ['negative leading dot -.5', '-.5', { accept: false, error: 'SyntaxError' }],
    ['leading plus +1', '+1', { accept: false, error: 'SyntaxError' }],
    ['incomplete exponent 1e', '1e', { accept: false, error: 'SyntaxError' }],
    ['incomplete signed exponent 1e+', '1e+', { accept: false, error: 'SyntaxError' }],
    ['incomplete negative exponent 1e-', '1e-', { accept: false, error: 'SyntaxError' }],
    ['dot followed by exponent 1.e5', '1.e5', { accept: false, error: 'SyntaxError' }],
    ['fractional incomplete exponent 1.25e', '1.25e', { accept: false, error: 'SyntaxError' }],
    ['uppercase negative exponent 1E-5', '1E-5', { accept: true }],
    ['lowercase positive exponent 1e+5', '1e+5', { accept: true }],
    ['bare minus -', '-', { accept: false, error: 'SyntaxError' }],
    ['309-digit integer overflow (9*309)', '9'.repeat(309), { accept: false, error: 'TypeError' }],
    [
      '309-digit negative integer overflow',
      `-${'9'.repeat(309)}`,
      { accept: false, error: 'TypeError' }
    ],
    [
      '309-digit integer above MAX_VALUE (2e308)',
      `2${'0'.repeat(308)}`,
      { accept: false, error: 'TypeError' }
    ],
    ['309-digit integer below MAX_VALUE (1e308)', `1${'0'.repeat(308)}`, { accept: true }],
    ['308-digit integer (9*308)', '9'.repeat(308), { accept: true }],
    ['308-digit negative integer (-9*308)', `-${'9'.repeat(308)}`, { accept: true }],
    ['1e308 finite boundary', '1e308', { accept: true }],
    ['MAX_VALUE finite boundary', '1.7976931348623157e308', { accept: true }],
    ['1e309 overflow', '1e309', { accept: false, error: 'TypeError' }],
    ['-1e309 overflow', '-1e309', { accept: false, error: 'TypeError' }],
    ['large fractional part', `0.${'0'.repeat(500)}1`, { accept: true }],
    [
      '307-digit int with large fractional part',
      `${'9'.repeat(307)}.${'9'.repeat(500)}`,
      { accept: true }
    ],
    [
      '309-digit int at MAX_VALUE rounding finite with large fractional part',
      `17976931348623158${'0'.repeat(292)}.${'9'.repeat(200)}`,
      { accept: true }
    ],
    [
      '309-digit int above MAX_VALUE midpoint overflowing with fractional part',
      `17976931348623159${'0'.repeat(292)}.${'9'.repeat(200)}`,
      { accept: false, error: 'TypeError' }
    ]
  ];

  const mismatches = [];
  for (const [label, token, expected] of numberVectors) {
    // 1. Top-level number token vs legacy regex oracle
    const actualTop = captureOutcome(() => wireJson.parseFrameworkJsonV1(token));
    const legacyTop = captureOutcome(() => legacyRegexParseSingleNumber(token));
    try {
      assert.deepEqual(actualTop, legacyTop);
    } catch {
      mismatches.push({ label, context: 'top-level', actual: actualTop, legacy: legacyTop });
    }
    if (expected.accept) {
      if (!actualTop.ok) {
        mismatches.push({ label, context: 'accept-check', actual: actualTop, expected });
      } else if (expected.negZero && !Object.is(actualTop.value, -0)) {
        mismatches.push({ label, context: 'negZero', actual: actualTop.value });
      }
    } else if (actualTop.ok || actualTop.name !== expected.error) {
      mismatches.push({ label, context: 'reject-check', actual: actualTop, expected });
    }

    // 2. Inside object & array containers
    const actualObj = captureOutcome(() => wireJson.parseFrameworkJsonV1(`{"n":${token}}`));
    const legacyObj = captureOutcome(() => legacyRegexParseObjectNumber(token));
    try {
      assert.deepEqual(actualObj, legacyObj);
    } catch {
      mismatches.push({ label, context: 'object-prop', actual: actualObj, legacy: legacyObj });
    }
    for (const wrapped of [`{"n":${token}}`, `[${token},1]`]) {
      const actualWrapped = captureOutcome(() => wireJson.parseFrameworkJsonV1(wrapped));
      const nodeWrapped = captureOutcome(() => nodeJson.parseFrameworkJsonV1(wrapped));
      try {
        assert.deepEqual(actualWrapped, nodeWrapped);
      } catch {
        mismatches.push({ label, context: wrapped, actual: actualWrapped, node: nodeWrapped });
      }
      if (actualWrapped.ok !== expected.accept) {
        mismatches.push({ label, context: `accept:${wrapped}`, actual: actualWrapped, expected });
      } else if (!expected.accept && actualWrapped.name !== expected.error) {
        mismatches.push({ label, context: `error:${wrapped}`, actual: actualWrapped, expected });
      }
    }
  }
  assert.deepEqual(mismatches, []);
});

test('scanner key Set handling isolates deep nesting, consecutive parses, and post-exception reuse', () => {
  // 1. Deep nesting within a single scan sharing identical property names at every depth
  const deepText = JSON.stringify({
    shared: {
      shared: {
        shared: {
          shared: { leaf: 1, sibling: 2 },
          sibling: 3
        },
        sibling: 4
      },
      sibling: 5
    },
    sibling: 6
  });
  const deepParsed = wireJson.parseFrameworkJsonV1(deepText);
  assert.equal(deepParsed.shared.shared.shared.shared.leaf, 1);
  assert.equal(deepParsed.sibling, 6);

  // Outer duplicate detected after inner nested objects tracked their own names
  assert.throws(
    () =>
      wireJson.parseFrameworkJsonV1(
        '{"dup":{"dup":{"dup":1,"other":2},"other":3},"mid":{"dup":4},"dup":5}'
      ),
    new SyntaxError("framework-json-v1 duplicate property 'dup'.")
  );

  // Inner duplicate detected with exact path via onDuplicateProperty
  const observedDuplicates = [];
  wireJson.parseFrameworkJsonV1('{"a":{"b":[{"c":1,"c":2}]}}', {
    onDuplicateProperty(name, path) {
      observedDuplicates.push({ name, path });
    }
  });
  assert.deepEqual(observedDuplicates, [{ name: 'c', path: ['a', 'b', '[]'] }]);

  // Schema with >32 properties (indices 32+ have mask === 0 and use the name Set)
  const manyProperties = {};
  const manyPayloadEntries = [];
  for (let i = 0; i < 40; i++) {
    manyProperties[`p${i}`] = { type: 'int32' };
    manyPayloadEntries.push(`"p${i}":${i}`);
  }
  const manySchema = Object.freeze({
    type: 'object',
    properties: Object.freeze(manyProperties),
    required: [],
    additionalProperties: false
  });
  const validManyJson = `{${manyPayloadEntries.join(',')}}`;
  assert.equal(wireJson.parseFrameworkJsonV1(validManyJson, {}, manySchema).p39, 39);
  assert.throws(
    () =>
      wireJson.parseFrameworkJsonV1(`{${manyPayloadEntries.join(',')},"p35":99}`, {}, manySchema),
    new SyntaxError("framework-json-v1 duplicate property 'p35'.")
  );

  // 2. Consecutive parses never see names of an earlier parse
  for (let round = 0; round < 5; round++) {
    const parsed = wireJson.parseFrameworkJsonV1(
      `{"alpha":${round},"beta":"ok","\\u0067amma":[true,false]}`
    );
    assert.deepEqual(parsed, { alpha: round, beta: 'ok', gamma: [true, false] });
  }
  assert.throws(
    () => wireJson.parseFrameworkJsonV1('{"alpha":1,"beta":2,"\\u0061lpha":3}'),
    new SyntaxError("framework-json-v1 duplicate property 'alpha'.")
  );

  // 3. Post-exception reuse: keys added before a throw must never leak into the next parse
  assert.throws(
    () => wireJson.parseFrameworkJsonV1('{"poisonDup":1,"keep":2,"poisonDup":3}'),
    SyntaxError
  );
  assert.throws(() => wireJson.parseFrameworkJsonV1('{"poisonInf":1e309}'), TypeError);
  assert.throws(() => wireJson.parseFrameworkJsonV1('{"poisonSyntax":invalid}'), SyntaxError);
  assert.throws(
    () =>
      wireJson.parseFrameworkJsonV1('{"poisonCallback":1,"next":2}', {
        rejectPropertyName(name) {
          if (name === 'poisonCallback') {
            // Re-entrant parse during callback before throwing
            assert.deepEqual(wireJson.parseFrameworkJsonV1('{"reentrant":true}'), {
              reentrant: true
            });
            return true;
          }
          return false;
        }
      }),
    new SyntaxError("framework-json-v1 property 'poisonCallback' is not allowed.")
  );

  // Every key that was live when an exception unwound scanObject must succeed cleanly now
  assert.deepEqual(
    wireJson.parseFrameworkJsonV1(
      '{"poisonDup":10,"keep":20,"poisonInf":30,"poisonSyntax":40,"poisonCallback":50}'
    ),
    {
      poisonDup: 10,
      keep: 20,
      poisonInf: 30,
      poisonSyntax: 40,
      poisonCallback: 50
    }
  );
});
