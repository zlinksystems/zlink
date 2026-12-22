const assert = require('node:assert/strict');
const test = require('node:test');
const frameworkJson = require('../../packages/stream-wire/dist/internal/framework-json-v1');

test('escaped property aliases still participate in duplicate detection', () => {
  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"name":1,"\\u006eame":2}'),
    /duplicate property 'name'/
  );
});

test('an invalid escaped value stops scanning before the next property callback', () => {
  const rejectedNames = [];

  assert.throws(
    () =>
      frameworkJson.parseFrameworkJsonV1('{"first":"bad\\x","second":2}', {
        rejectPropertyName: (name) => (rejectedNames.push(name), false)
      }),
    SyntaxError
  );
  assert.deepEqual(rejectedNames, ['first']);
});

test('raw control characters in property names reach the property callback before native rejection', () => {
  const rejectedNames = [];

  assert.throws(
    () =>
      frameworkJson.parseFrameworkJsonV1('{"bad\nname":1}', {
        rejectPropertyName: (name) => (rejectedNames.push(name), false)
      }),
    SyntaxError
  );
  assert.deepEqual(rejectedNames, ['bad\nname']);
});

test('string delimiter search remains correct during a recursive property callback', () => {
  const rejectedNames = [];
  const result = frameworkJson.parseFrameworkJsonV1('{"outer":"prefix","tail":["a","b"]}', {
    rejectPropertyName: (name) => {
      rejectedNames.push(name);
      if (name === 'outer') {
        assert.deepEqual(frameworkJson.parseFrameworkJsonV1('{"nested":"inside"}'), {
          nested: 'inside'
        });
      }
      return false;
    }
  });

  assert.deepEqual(result, { outer: 'prefix', tail: ['a', 'b'] });
  assert.deepEqual(rejectedNames, ['outer', 'tail']);
});

test('unterminated strings retain the scanner end offset', () => {
  const text = '{"key":"unfinished';

  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1(text),
    new SyntaxError(`framework-json-v1 expected unterminated string at offset ${text.length}.`)
  );
});

test('native parsing preserves Unicode, negative zero, and reviver behavior', () => {
  const reviverCalls = [];
  const result = frameworkJson.parseFrameworkJsonV1(
    '{"text":"\\uD83D\\uDE03","negativeZero":-0,"nested":{"value":"é"}}',
    {},
    undefined,
    function (key, value) {
      reviverCalls.push(key);
      return key === 'value' ? `${value}!` : value;
    }
  );

  assert.deepEqual(result, {
    text: '😃',
    negativeZero: -0,
    nested: { value: 'é!' }
  });
  assert.ok(Object.is(result.negativeZero, -0));
  assert.deepEqual(reviverCalls, ['text', 'negativeZero', 'value', 'nested', '']);
});

test('a duplicate name is rejected whatever whitespace or escape surrounds it', () => {
  for (const text of ['{"a" :1,"b":2,"b":3}', '{ "b"\n:\t2 , "\\u0062" : 3 }', '{"0":1,"0":2}']) {
    assert.throws(
      () => frameworkJson.parseFrameworkJsonV1(text),
      /duplicate property '[b0]'/,
      text
    );
  }
});

test('a name the schema does not declare is dropped but still counts as a duplicate', () => {
  const schema = { type: 'object', required: [], properties: { a: { type: 'int32' } } };

  for (const name of ['other', '__proto__', 'constructor', 'aNameLongerThanTwelve']) {
    assert.deepEqual(frameworkJson.parseFrameworkJsonV1(`{"${name}":[1],"a":2}`, {}, schema), {
      a: 2
    });
    assert.throws(
      () => frameworkJson.parseFrameworkJsonV1(`{"${name}":1,"a":2,"${name}":3}`, {}, schema),
      new SyntaxError(`framework-json-v1 duplicate property '${name}'.`)
    );
  }
});

test('__proto__ and constructor become own properties and keep the prototype', () => {
  const text = '{"__proto__":{"x":1},"constructor":{"x":2}}';
  const item = { type: 'object', required: ['x'], properties: { x: { type: 'int32' } } };
  const declared = {
    type: 'object',
    required: ['__proto__', 'constructor'],
    properties: JSON.parse(
      `{"__proto__":${JSON.stringify(item)},"constructor":${JSON.stringify(item)}}`
    )
  };
  const identity = (_key, value) => value;
  for (const schema of [undefined, { type: 'record', values: item }, declared]) {
    for (const reviver of [undefined, identity]) {
      const value = frameworkJson.parseFrameworkJsonV1(text, {}, schema, reviver);
      assert.equal(Object.getPrototypeOf(value), Object.prototype);
      assert.deepEqual(Object.entries(value), [
        ['__proto__', { x: 1 }],
        ['constructor', { x: 2 }]
      ]);
    }
  }
  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"__proto__":1,"__proto__":2}'),
    /duplicate property '__proto__'/
  );
});

test('numbers around the limit of exact digits have the value JSON.parse gives them', () => {
  for (const text of [
    '99999999999999.9',
    '999999999999999',
    '9999999999999999',
    '9007199254740993',
    '9007199254740993.3',
    '0.1234567890123',
    '0.12345678901234567',
    '0.1234567890123456789',
    '-0.000000000000123',
    '123456789.123456789'
  ]) {
    assert.ok(Object.is(frameworkJson.parseFrameworkJsonV1(text), JSON.parse(text)), text);
  }
});

test('a lone surrogate is kept and an unescaped control character is rejected', () => {
  assert.equal(frameworkJson.parseFrameworkJsonV1('"\\ud800"'), '\ud800');
  assert.equal(frameworkJson.parseFrameworkJsonV1('"\ud800"'), '\ud800');
  for (const text of ['"a\nb"', `{"a":"${'x'.repeat(40)}\u0000"}`, '["\u001f"]', '{"a\tb":1}']) {
    assert.throws(() => frameworkJson.parseFrameworkJsonV1(text), SyntaxError);
  }
  assert.equal(frameworkJson.parseFrameworkJsonV1('"a\u007f\u2028"'), 'a\u007f\u2028');
});

test('an invalid text is reported before a value that does not match the schema', () => {
  const schema = { type: 'object', required: ['a'], properties: { a: { type: 'int32' } } };

  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"a":"x","b":}', {}, schema),
    SyntaxError
  );
  assert.throws(() => frameworkJson.parseFrameworkJsonV1('{"a":"x"', {}, schema), SyntaxError);
  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"a":"x"}', {}, schema),
    new TypeError("framework-json-v1 value '$.a' must be an int32 JSON number.")
  );
});

test('a syntax error names the offset of the wrong character', () => {
  for (const [text, expected, offset] of [
    ['{"a":1 x}', "',' or '}' after object property", 7],
    ['[1 x]', "',' or ']' after array item", 3],
    ['{"a":1', "',' or '}' after object property", 6],
    ['{"a" 1}', "':' after object property", 5],
    ['{"a":1,}', 'object property name', 7],
    ['[1,]', 'JSON value', 3],
    ['{} x', 'trailing data', 3]
  ]) {
    assert.throws(
      () => frameworkJson.parseFrameworkJsonV1(text),
      new SyntaxError(`framework-json-v1 expected ${expected} at offset ${offset}.`),
      text
    );
  }
});

test('a reviver sees wire values and the schema applies to what it returns', () => {
  const schema = {
    type: 'object',
    required: ['id', 'items'],
    properties: { id: { type: 'int64' }, items: { type: 'array', items: { type: 'int32' } } }
  };
  const seen = [];
  const decode = (text) =>
    frameworkJson.parseFrameworkJsonV1(text, {}, schema, function (key, value) {
      seen.push([key, value, Array.isArray(this)]);
      return key === 'id' ? `${value}0` : value;
    });

  assert.deepEqual(decode('{"id":"7","items":[1],"extra":null}'), { id: 70n, items: [1] });
  assert.deepEqual(seen.slice(0, 2), [
    ['id', '7', false],
    ['0', 1, true]
  ]);
  assert.throws(() => decode('{"id":"x","items":[1]}'), /'\$\.id' must be a canonical int64/);
  assert.throws(() => decode('{"id":"1"}'), /required property '\$\.items' is missing/);
});

test('a text nested 1000 levels deep decodes with and without a schema', () => {
  const schema = { type: 'object', required: [], properties: {} };
  schema.properties.a = { type: 'nullable', value: schema };
  const text = `${'{"a":'.repeat(1000)}null${'}'.repeat(1000)}`;

  for (const expected of [undefined, schema]) {
    let depth = 0;
    let value = frameworkJson.parseFrameworkJsonV1(text, {}, expected);
    for (; value !== null; value = value.a) depth++;
    assert.equal(depth, 1000);
  }
});

// The additional-property rejection, not any other error (for example a wrong module path).
function notAllowed(name) {
  return {
    name: 'TypeError',
    message: new RegExp(`property '[^']*\\.${name}' is not allowed\\.$`)
  };
}

test('additionalProperties false rejects inherited Object.prototype names', () => {
  const schema = { type: 'object', properties: {}, required: [], additionalProperties: false };

  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"constructor":1}', {}, schema),
    notAllowed('constructor')
  );
  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"__proto__":{}}', {}, schema),
    notAllowed('__proto__')
  );
});

test('additionalProperties false rejects inherited Object.prototype names when stringifying', () => {
  const schema = { type: 'object', properties: {}, required: [], additionalProperties: false };

  // The Framework stringifier supplies Node primitive brands and takes the schema-walking path.
  const frameworkStringifier = require('../../packages/framework/dist/runtime/messaging/framework-json-v1');
  assert.throws(
    () => frameworkStringifier.stringifyFrameworkJsonV1({ constructor: 1 }, schema),
    notAllowed('constructor')
  );
});
