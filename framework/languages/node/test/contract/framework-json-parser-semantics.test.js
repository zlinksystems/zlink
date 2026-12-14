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
      frameworkJson.parseFrameworkJsonV1(
        '{"first":"bad\\x","second":2}',
        { rejectPropertyName: (name) => (rejectedNames.push(name), false) }
      ),
    SyntaxError
  );
  assert.deepEqual(rejectedNames, ['first']);
});

test('escaped __proto__ materializes as an own property without changing the prototype', () => {
  // The backslash selects the escaped-document value-building path.
  const result = frameworkJson.parseFrameworkJsonV1('{"\\u005f_proto__":1,"k":"\\n"}');

  assert.equal(Object.hasOwn(result, '__proto__'), true);
  assert.equal(result.__proto__, 1);
  assert.equal(Object.getPrototypeOf(result), Object.prototype);
  assert.equal(result.k, '\n');
});

test('a raw control character is rejected even after an escaped string', () => {
  // The escaped newline selects the escaped-document value-building path.
  assert.throws(() => frameworkJson.parseFrameworkJsonV1('{"a":"\\n","b":"x\u0001"}'), SyntaxError);
});

test('escaped strings preserve lone surrogates and reject mixed raw controls', () => {
  // Both documents contain a backslash and select the escaped-document value-building path.
  const loneSurrogate = frameworkJson.parseFrameworkJsonV1('{"a":"\\uD800"}');
  assert.equal(loneSurrogate.a.length, 1);
  assert.equal(loneSurrogate.a.charCodeAt(0), 0xd800);
  assert.throws(
    () => frameworkJson.parseFrameworkJsonV1('{"a":"\\n and raw \u0001"}'),
    SyntaxError
  );
});

test('escaped-document typed DTO preserves negative zero', () => {
  // The newline escape selects the escaped-document value-building path.
  const schema = {
    type: 'object',
    properties: { a: { type: 'string' }, n: { type: 'number' } },
    required: ['a', 'n'],
    additionalProperties: false
  };
  const result = frameworkJson.parseFrameworkJsonV1('{"a":"\\n","n":-0}', {}, schema);

  assert.ok(Object.is(result.n, -0));
});

test('additionalProperties false rejects inherited Object.prototype names', () => {
  const schema = { type: 'object', properties: {}, required: [], additionalProperties: false };

  assert.throws(() => frameworkJson.parseFrameworkJsonV1('{"constructor":1}', {}, schema));
  assert.throws(() => frameworkJson.parseFrameworkJsonV1('{"__proto__":{}}', {}, schema));
});

test('additionalProperties false rejects inherited Object.prototype names when stringifying', () => {
  const schema = { type: 'object', properties: {}, required: [], additionalProperties: false };

  // A payload object with an own `constructor` key must not match Object.prototype.constructor.
  // The Framework stringifier supplies Node primitive brands and takes the schema-walking path.
  const frameworkStringifier = require('../../packages/framework/dist/runtime/messaging/framework-json-v1');
  assert.throws(() => frameworkStringifier.stringifyFrameworkJsonV1({ constructor: 1 }, schema));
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

// The additional-property rejection, not any other error (for example a wrong module path).
function notAllowed(name) {
  return { name: 'TypeError', message: new RegExp(`property '[^']*\\.${name}' is not allowed\\.$`) };
}

test('additionalProperties false rejects inherited Object.prototype names', () => {
  const schema = { type: 'object', properties: {}, required: [], additionalProperties: false };

  assert.throws(() => frameworkJson.parseFrameworkJsonV1('{"constructor":1}', {}, schema), notAllowed('constructor'));
  assert.throws(() => frameworkJson.parseFrameworkJsonV1('{"__proto__":{}}', {}, schema), notAllowed('__proto__'));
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
