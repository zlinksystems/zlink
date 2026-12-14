const assert = require('node:assert/strict');
const test = require('node:test');
const frameworkJson = require('../../packages/stream-wire/dist/internal/framework-json-v1');

// A String wrapper counts indexed JavaScript reads. Native searches, regular
// expressions and slices run without reading individual wrapper properties.
function parseCountingCharacterReads(text) {
  let reads = 0;
  const source = new String(text);
  const counted = new Proxy(source, {
    get(target, key) {
      if (typeof key === 'string' && /^[0-9]+$/u.test(key)) reads += 1;
      const value = Reflect.get(target, key);
      return typeof value === 'function' ? value.bind(target) : value;
    }
  });
  const value = frameworkJson.parseFrameworkJsonV1(counted);
  return { value, reads };
}

test('an escape-free string value costs the scan no per-character reads', () => {
  const short = parseCountingCharacterReads(JSON.stringify({ body: 'x'.repeat(1024) }));
  const long = parseCountingCharacterReads(JSON.stringify({ body: 'x'.repeat(4096) }));

  assert.deepEqual(short.value, { body: 'x'.repeat(1024) });
  assert.deepEqual(long.value, { body: 'x'.repeat(4096) });
  // Only structural tokens are read one by one, so value length does not matter.
  assert.equal(long.reads, short.reads);
});

test('escaped strings are decoded without affecting later tokens', () => {
  const escaped = parseCountingCharacterReads('{"a":"x","b":"\\"q\\"","c":"\\u0061"}');

  assert.deepEqual(escaped.value, { a: 'x', b: '"q"', c: 'a' });
  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"a":"x","b":"\\"","\\u0062":1}'),
    /duplicate property 'b'/
  );
  assert.throws(() => frameworkJson.parseFrameworkJsonV1('{"a":"x","b":"\\u"}'), SyntaxError);
});

test('object keys need no separate duplicate-name Set, including escaped names', (t) => {
  const schema = {
    type: 'object',
    required: ['items'],
    properties: {
      items: {
        type: 'array',
        items: {
          type: 'nullable',
          value: { type: 'object', required: ['id'], properties: { id: { type: 'int32' } } }
        }
      }
    }
  };
  const OriginalSet = Set;
  let allocations = 0;
  t.mock.method(
    globalThis,
    'Set',
    class extends OriginalSet {
      constructor(...args) {
        super(...args);
        allocations++;
      }
    }
  );
  const value = frameworkJson.parseFrameworkJsonV1(
    '{"items":[{"\\u0069d":1},null,{"id":2}]}',
    {},
    schema
  );
  const untyped = frameworkJson.parseFrameworkJsonV1('{"items":[{"\\u0069d":1},null,{"id":2}]}');
  assert.equal(allocations, 0);
  assert.deepEqual(value, { items: [{ id: 1 }, null, { id: 2 }] });
  assert.deepEqual(untyped, value);
  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"items":[{"id":1,"\\u0069d":2}]}', {}, schema),
    /duplicate property 'id'/
  );
  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"items":[{"id":1,"x":1,"\\u0078":2}]}', {}, schema),
    /duplicate property 'x'/
  );
});

test('typed decoding builds values during the property scan', (t) => {
  const schema = {
    type: 'object',
    required: ['body', 'seq'],
    properties: { body: { type: 'bytes' }, seq: { type: 'uint64' } }
  };
  const parse = t.mock.method(JSON, 'parse');
  const received = frameworkJson.parseFrameworkJsonV1(
    '{"body":"\\u0041A==","seq":"18446744073709551615","extra":[-0,true,null]}',
    {},
    schema
  );
  const calls = parse.mock.callCount();
  parse.mock.restore();

  assert.equal(calls, 0);
  assert.deepEqual(received, { body: Uint8Array.of(0), seq: 18446744073709551615n });
});

test('schema decoding reads reviver-provided getters before validating the object', () => {
  const schema = {
    type: 'object',
    required: ['nested'],
    properties: {
      nested: {
        type: 'object',
        required: ['count'],
        properties: { count: { type: 'int32' } }
      }
    }
  };
  let read = false;

  assert.throws(
    () =>
      frameworkJson.parseFrameworkJsonV1('{"nested":{}}', {}, schema, (key, value) =>
        key === 'nested'
          ? {
              count: 'invalid',
              get extra() {
                read = true;
                return null;
              }
            }
          : value
      ),
    /value '\$\.nested\.count' must be an int32 JSON number/
  );
  assert.equal(read, true);
});
