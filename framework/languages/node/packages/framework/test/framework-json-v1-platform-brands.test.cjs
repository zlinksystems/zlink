const assert = require('node:assert/strict');
const test = require('node:test');
const {
  stringifyFrameworkJsonV1: stringifyNode
} = require('../dist/runtime/messaging/framework-json-v1');
const { stringifyFrameworkJsonV1: stringifyWire } = require('@zlink-systems/stream-wire/internal/json');

const objectSchema = { type: 'object', properties: {}, required: [], additionalProperties: false };

const cases = [
  ['Number wrapper', new Number(3), { type: 'number' }],
  ['String wrapper', new String('text'), { type: 'string' }],
  ['Boolean wrapper', new Boolean(false), { type: 'boolean' }],
  ['Number wrapper with changed toStringTag', Object.assign(new Number(4), {
    [Symbol.toStringTag]: 'Other'
  }), { type: 'number' }],
  ['Number wrapper with changed prototype', Object.setPrototypeOf(
    new Number(5),
    { valueOf: () => 6, toString: () => '6' }
  ), { type: 'number' }],
  ['plain object with forged toStringTag', { [Symbol.toStringTag]: 'Number' }, objectSchema]
];

for (const [label, value, itemSchema] of cases) {
  test(`${label} serializes like JSON.stringify in Node and stream-wire`, () => {
    const input = [value];
    const schema = { type: 'array', items: itemSchema };
    const expected = Buffer.from(JSON.stringify(input));
    assert.deepEqual(Buffer.from(stringifyNode(input, schema)), expected);
    assert.deepEqual(Buffer.from(stringifyWire(input, schema)), expected);
  });
}

test('Node framework stringifier uses the brands schema path; stream-wire validates parsed JSON', (t) => {
  const nativeParse = JSON.parse;
  const parse = t.mock.method(JSON, 'parse', (...args) => nativeParse(...args));
  const value = [new Number(3)];
  const schema = { type: 'array', items: { type: 'number' } };
  stringifyNode(value, schema);
  assert.equal(parse.mock.callCount(), 0);
  stringifyWire(value, schema);
  assert.equal(parse.mock.callCount(), 1);
});
