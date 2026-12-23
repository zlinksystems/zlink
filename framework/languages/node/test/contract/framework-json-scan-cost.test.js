const assert = require('node:assert/strict');
const test = require('node:test');
const frameworkJson = require('../../packages/stream-wire/dist/internal/framework-json-v1');

// The decoder reads a text once (spec Payload ownership §6). JSON.parse may decide a single string
// token, but it never receives the text again.
function decodeRecordingJsonParse(t, text, ...args) {
  const parse = t.mock.method(JSON, 'parse');
  try {
    const value = frameworkJson.parseFrameworkJsonV1(text, ...args);
    return { value, parsed: parse.mock.calls.map((call) => call.arguments[0]) };
  } finally {
    parse.mock.restore();
  }
}

test('decoding hands no text to JSON.parse a second time', (t) => {
  const long = 'x'.repeat(64);
  const text = `{"id":"7","bodyOfTheLongMessage":"${long}","note":"a\\nb","items":[1,-2.5,1e3,true,null]}`;
  const schema = {
    type: 'object',
    required: ['id'],
    properties: {
      id: { type: 'int64' },
      bodyOfTheLongMessage: { type: 'string' },
      note: { type: 'string' }
    }
  };
  const wire = {
    id: '7',
    bodyOfTheLongMessage: long,
    note: 'a\nb',
    items: [1, -2.5, 1000, true, null]
  };
  const tokens = [`"${long}"`, '"a\\nb"'];

  const plain = decodeRecordingJsonParse(t, text);
  assert.deepEqual(plain.value, wire);
  assert.deepEqual(plain.parsed, tokens);

  const typed = decodeRecordingJsonParse(t, text, {}, schema);
  assert.deepEqual(typed.value, { id: 7n, bodyOfTheLongMessage: long, note: 'a\nb' });
  assert.deepEqual(typed.parsed, tokens);

  const revived = decodeRecordingJsonParse(t, text, {}, undefined, (_key, value) => value);
  assert.deepEqual(revived.value, wire);
  assert.deepEqual(revived.parsed, tokens);
});

test('a text costs at most one JSON.parse error for unescaped control characters', (t) => {
  const parse = t.mock.method(JSON, 'parse');
  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1(`[${Array(50).fill('"\n"').join(',')}]`),
    SyntaxError
  );
  assert.equal(parse.mock.callCount(), 1);
});

// The decoder binds String.prototype.charCodeAt when its module loads.
function loadDecoder(t, charCodeAt) {
  const path = require.resolve('../../packages/stream-wire/dist/internal/framework-json-v1');
  const cached = require.cache[path];
  delete require.cache[path];
  const mock = t.mock.method(String.prototype, 'charCodeAt', charCodeAt);
  try {
    return require(path);
  } finally {
    mock.mock.restore();
    require.cache[path] = cached;
  }
}

test('a long string value costs no per-character reads', (t) => {
  const native = String.prototype.charCodeAt;
  let reads = 0;
  const { parseFrameworkJsonV1 } = loadDecoder(t, function (index) {
    reads++;
    return native.call(this, index);
  });
  const readsOf = (length) => {
    const body = 'x'.repeat(length);
    const text = JSON.stringify({ body });
    reads = 0;
    assert.deepEqual(parseFrameworkJsonV1(text), { body });
    return reads;
  };

  // Only structural tokens and names are read one by one, so value length does not matter.
  assert.ok(readsOf(1024) > 0);
  assert.equal(readsOf(4096), readsOf(1024));
});

test('decoding looks up no String.prototype method that runs for each character or token', (t) => {
  const mocks = ['charCodeAt', 'indexOf', 'slice', 'startsWith'].map((name) =>
    t.mock.method(String.prototype, name)
  );
  const value = frameworkJson.parseFrameworkJsonV1(
    '{"id":12345,"ok":true,"name":"short","text":"longer than one short string","exp":1e3}'
  );
  const lookups = mocks.map((method) => method.mock.callCount());
  for (const method of mocks) method.mock.restore();
  assert.deepEqual(value, {
    id: 12345,
    ok: true,
    name: 'short',
    text: 'longer than one short string',
    exp: 1000
  });
  assert.deepEqual(lookups, [0, 0, 0, 0]);
});

test('values that do not match an enum join its names once, for the reported failure', () => {
  const names = ['first', 'second'];
  const schema = { type: 'array', items: { type: 'enum', names } };
  let joins = 0;
  names.join = (separator) => {
    joins++;
    return Array.prototype.join.call(names, separator);
  };

  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1(JSON.stringify(Array(50).fill('other')), {}, schema),
    new TypeError("framework-json-v1 value '$[0]' must be one of first, second.")
  );
  assert.equal(joins, 1);
});

test('strings with escapes keep their value and their name', () => {
  assert.deepEqual(frameworkJson.parseFrameworkJsonV1('{"a":"x","b":"\\"q\\"","c":"\\u0061"}'), {
    a: 'x',
    b: '"q"',
    c: 'a'
  });
  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"a":"x","b":"\\"","\\u0062":1}'),
    /duplicate property 'b'/
  );
  assert.throws(() => frameworkJson.parseFrameworkJsonV1('{"a":"x","b":"\\u"}'), SyntaxError);
});

test('declared properties need no name collection besides the object being built', (t) => {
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
  // The decoder records names in an object without a prototype, and only names that are not declared.
  const create = t.mock.method(Object, 'create');
  const value = frameworkJson.parseFrameworkJsonV1(
    '{"items":[{"\\u0069d":1},null,{"id":2}]}',
    {},
    schema
  );
  assert.equal(create.mock.callCount(), 0);
  frameworkJson.parseFrameworkJsonV1('{"items":[{"id":1,"x":1,"y":2}]}', {}, schema);
  assert.equal(create.mock.callCount(), 1);
  create.mock.restore();
  assert.deepEqual(value, { items: [{ id: 1 }, null, { id: 2 }] });
  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"items":[{"id":1,"\\u0069d":2}]}', {}, schema),
    /duplicate property 'id'/
  );
  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"items":[{"id":1,"x":1,"\\u0078":2}]}', {}, schema),
    /duplicate property 'x'/
  );
});
