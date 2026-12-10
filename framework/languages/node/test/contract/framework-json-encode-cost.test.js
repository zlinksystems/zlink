const assert = require('node:assert/strict');
const test = require('node:test');
const expectedParseCalls = process.getBuiltinModule?.('node:util')?.types === undefined ? 1 : 0;
const {
  stringifyFrameworkJsonV1
} = require('../../packages/framework/dist/runtime/messaging/framework-json-v1');

const smallProperties = {
  id: { type: 'int64' },
  active: { type: 'boolean' }
};
const small = { id: 9n, active: true };
const rowProperties = {
  id: { type: 'uint64' },
  score: { type: 'int32' },
  label: { type: 'string' },
  active: { type: 'boolean' },
  state: { type: 'enum', names: ['Ready'] },
  data: { type: 'bytes' },
  note: { type: 'nullable', value: { type: 'string' } },
  samples: { type: 'array', items: { type: 'number' } },
  flags: { type: 'record', values: { type: 'boolean' } }
};
const rows = Array.from({ length: 256 }, (_, index) => ({
  id: BigInt(index),
  score: -index,
  label: '한글 "row"',
  active: index % 2 === 0,
  state: 'Ready',
  data: Uint8Array.of(1, 2),
  note: null,
  samples: [0.25, -1.5],
  flags: { visible: true }
}));
const mixedProperties = {
  rows: {
    type: 'array',
    items: { type: 'object', properties: rowProperties, required: Object.keys(rowProperties) }
  },
  padding: { type: 'string' }
};
const mixed = { rows, padding: '' };
mixed.padding = 'x'.repeat(65_536 - Buffer.byteLength(stringifyFrameworkJsonV1(mixed)));

test('typed encode does not read Symbol.toStringTag from a Proxy DTO', () => {
  const value = new Proxy({ n: 3 }, {
    get(target, key, receiver) {
      if (key === Symbol.toStringTag || key === Symbol.toPrimitive || key === 'valueOf') {
        throw new RangeError(`unexpected wrapper lookup: ${String(key)}`);
      }
      return Reflect.get(target, key, receiver);
    }
  });
  const schema = {
    type: 'object',
    properties: { n: { type: 'int32' } },
    required: ['n'],
    additionalProperties: false
  };

  assert.equal(stringifyFrameworkJsonV1(value, schema), '{"n":3}');
  value.n = 4;
  assert.equal(stringifyFrameworkJsonV1(value, schema), '{"n":4}');
});

for (const [label, value, properties, size] of [
  ['small DTO', small, smallProperties, 24],
  ['64 KiB mixed DTO', mixed, mixedProperties, 65_536]
]) {
  test(`typed encode calls JSON.parse ${expectedParseCalls} time(s) for a ${label}`, (t) => {
    const schema = { type: 'object', properties, required: Object.keys(properties) };
    const nativeParse = JSON.parse;
    const parse = t.mock.method(JSON, 'parse', (...args) => nativeParse(...args));
    let encoded;
    try {
      encoded = stringifyFrameworkJsonV1(value, schema);
    } finally {
      t.mock.restoreAll();
    }

    assert.equal(Buffer.byteLength(encoded), size);
    const calls = parse.mock.callCount();
    t.diagnostic(`JSON.parse calls per typed encode: ${calls}`);
    assert.equal(calls, expectedParseCalls);
  });
}
