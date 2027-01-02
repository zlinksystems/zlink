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

const {
  CHANNEL_JSON_PARSE_OPTIONS,
  decodeFrameworkPayloadMessage
} = require('../../packages/framework/dist/runtime/messaging/payload-codec');

test('escaped aliases, nested duplicates and invalid data keep the first wire error', () => {
  const cases = [
    ['{"":1,"":2}', SyntaxError, "duplicate property ''."],
    ['{"a":1,"\\u0061":2}', SyntaxError, "duplicate property 'a'."],
    ['{"root":{"key":true,"key":null}}', SyntaxError, "duplicate property 'key'."],
    ['[{"a":1,"a":2}]', SyntaxError, "duplicate property 'a'."],
    ['{"__proto__":1}', SyntaxError, "property '__proto__' is not allowed."],
    ['{"x":[1e999]}', TypeError, 'only accepts finite JSON numbers.'],
    ['{"a":1,"a":2,"x":1e999}', SyntaxError, "duplicate property 'a'."],
    ['{"prototype":1,"x":2e999}', SyntaxError, "property 'prototype' is not allowed."],
    ['{"x":2e999,"prototype":1}', TypeError, 'only accepts finite JSON numbers.'],
    ['{"constructor":false,"a":1,"a":2}', SyntaxError, "property 'constructor' is not allowed."],
    ['{"x":1,"x":2,}', SyntaxError, "duplicate property 'x'."],
    ['{"bad":,}', SyntaxError, 'expected JSON value at offset 7.'],
    ['{"a":[1,2}', SyntaxError, "expected ',' or ']' after array item at offset 10."]
  ];
  for (const [text, type, detail] of cases) {
    assert.throws(() => frameworkJson.parseFrameworkJsonV1(text, CHANNEL_JSON_PARSE_OPTIONS), {
      name: type.name,
      message: 'framework-json-v1 ' + detail
    });
  }
});

test('different objects may reuse keys and array positions are not properties', () => {
  for (const text of [
    '{"a":{},"b":[{"a":1},{"a":2}]}',
    '[[],{},{"x":null}]',
    '{"":0,"1":2,"\\u0061":3}'
  ]) {
    assert.deepEqual(
      frameworkJson.parseFrameworkJsonV1(text, CHANNEL_JSON_PARSE_OPTIONS),
      JSON.parse(text)
    );
  }
});

test('ordinary payload, channel reply, stream and one-way channel all count parsed keys', (t) => {
  const channel = require('../../packages/framework/dist/runtime/channels/channel-envelope');
  const connector = require('../../packages/stream-connector/dist');
  const message = { countKeysProbe: 42 };
  const bytes = Buffer.from(JSON.stringify(message));
  const command = Buffer.from(channel.encodeChannelRecordBufferAtDeadline(
    3,
    'orders',
    'note',
    message,
    undefined,
    undefined,
    undefined,
    undefined,
    false,
    new Map()
  ));
  const request = Buffer.from(channel.encodeChannelRecordBufferAtDeadline(
    1,
    'orders',
    'note',
    message,
    Date.now() + 10000,
    undefined,
    undefined,
    '1'.repeat(32),
    false,
    new Map()
  ));
  const header = channel.decodeChannelEnvelope([], undefined, false, true, request).header;
  const reply = channel.encodeChannelReplyParts(header, message, undefined, 'record-buffer');
  const OriginalSet = Set;
  let setAllocations = 0;
  // A value comparison alone cannot tell if a caller still takes the Set-based scanner.
  t.mock.method(
    globalThis,
    'Set',
    class extends OriginalSet {
      constructor(...args) {
        super(...args);
        setAllocations++;
      }
    }
  );
  for (const receive of [
    () => decodeFrameworkPayloadMessage(bytes),
    () => channel.decodeChannelReply([reply], undefined, undefined, 'note', true),
    () => connector.fromJson({ codec: connector.ZlinkStreamCodec.Json, payload: bytes }),
    () =>
      channel.decodeChannelPayload(
        channel.decodeChannelEnvelope([], undefined, false, true, command)
      )
  ]) {
    const before = setAllocations;
    const decoded = receive();
    assert.equal(setAllocations, before);
    assert.deepEqual(decoded, message);
  }
});

test('the stream connector rejects invalid UTF-8 before counting JSON keys', () => {
  const connector = require('../../packages/stream-connector/dist');
  assert.throws(
    () =>
      connector.fromJson({
        codec: connector.ZlinkStreamCodec.Json,
        payload: Uint8Array.of(0x7b, 0x22, 0xc3, 0x28, 0x22, 0x3a, 0x31, 0x7d)
      }),
    { name: 'TypeError', message: 'The encoded data was not valid for encoding utf-8' }
  );
});
