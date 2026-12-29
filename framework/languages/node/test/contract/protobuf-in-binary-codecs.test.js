'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const plainMsgpack = require('@msgpack/msgpack');
const protobufjs = require('protobufjs');
const connector = require('../../packages/stream-connector/dist');
const msgpack = require('../../packages/framework-codec-msgpack/dist');
const protobuf = require('../../packages/framework-codec-protobuf/dist');
const {
  createMessagePackSerializer
} = require('../../packages/framework-codec-msgpack/dist/server/framework.cjs');
const { createPbjsFixture } = require('./helpers/pbjs-fixture');

const { root } = protobufjs.parse(`
  syntax = "proto3";
  message Kept { repeated uint32 ids = 1; string text = 2; }
  message Note { string text = 1; }
  message Outer { Kept body = 1; repeated Kept items = 2; map<string, Kept> named = 3; }
`);
const Kept = root.lookupType('Kept').ctor;
const Note = root.lookupType('Note').ctor;
const Outer = root.lookupType('Outer').ctor;
const fields = { ids: [1, 2], text: 'kept' };

class Carrier {
  constructor(body) {
    this.text = 'carrier';
    this.body = body;
  }
}

const inside = {
  field: (message) => ({ body: message }),
  'class field': (message) => new Carrier(message),
  'list value': (message) => [message],
  'list field': (message) => ({ items: [null, message] }),
  map: (message) => ({ items: { key: message } }),
  'Map value': (message) => ({ items: new Map([['key', message]]) }),
  'Map key': (message) => ({ items: new Map([[message, 'value']]) }),
  'Set value': (message) => ({ items: new Set([message]) }),
  'object inside Map': (message) => ({ items: new Map([['key', { body: message }]]) }),
  'Map field': (message) => ({ items: Object.assign(new Map(), { body: message }) }),
  'Set field': (message) => ({ items: Object.assign(new Set(), { body: message }) }),
  'two levels deep': (message) => ({ outer: { inner: { body: message } } })
};
const anywhere = { 'value itself': (message) => message, ...inside };

function refusedEncode(codec) {
  return new RegExp(
    `^${codec} does not accept Protobuf message '(?:zlink\\.codec\\.generated\\.)?Kept'\\. ` +
      'If it is inside another value, send it as the message itself\\. ' +
      'If it is the whole value, send it with the Protobuf codec\\.$',
    'u'
  );
}
const messagePackRefusal = refusedEncode('MessagePack codec');
const protobufRefusal = refusedEncode('Protobuf Stream codec');
const messagePackDecodeRefusal =
  /^MessagePack codec cannot decode Protobuf message 'Kept'\. The payload or reply arrived as MessagePack; its sender must send the message itself with the Protobuf codec\.$/u;

function assertRefused(action, message, label) {
  assert.throws(
    action,
    (error) => {
      assert.ok(error instanceof TypeError, label);
      assert.match(error.message, message, label);
      return true;
    },
    label
  );
}

function generatedClasses(t) {
  const generate = createPbjsFixture(t);
  const staticKept = (name, options) => require(generate(name, options)).zlink.codec.generated.Kept;
  return {
    reflection: Kept,
    'static with toJSON': staticKept('binary-kept.js', []),
    'static without toJSON': staticKept('binary-kept-no-convert.js', ['--no-convert'])
  };
}

test('MessagePack refuses every generated class in every position', (t) => {
  const encoders = {
    'stream codec': (value) => msgpack.zlinkStreamMessagePackCodec.encode(value),
    'server serializer': (value) => createMessagePackSerializer().serialize(value)
  };
  for (const [className, Message] of Object.entries(generatedClasses(t))) {
    for (const [shape, wrap] of Object.entries(anywhere)) {
      for (const [encoder, encode] of Object.entries(encoders)) {
        assertRefused(
          () => encode(wrap(new Message(fields))),
          messagePackRefusal,
          `${className} / ${shape} / ${encoder}`
        );
      }
    }
  }
});

test('MessagePack refuses to decode into a generated class', () => {
  const payload = plainMsgpack.encode(fields);
  const encoded = { codec: connector.ZlinkStreamCodec.MessagePack, payload };
  const serializer = createMessagePackSerializer();
  for (const decode of [
    () => msgpack.zlinkStreamMessagePackCodec.decode(encoded, Kept),
    () => msgpack.fromMsgPack({ ...encoded, messageType: Kept }),
    () => serializer.deserialize(serializer.serialize(fields), Kept)
  ]) {
    assertRefused(decode, messagePackDecodeRefusal);
  }
});

test('MessagePack values without a Protobuf message keep their bytes', () => {
  const cyclicMap = new Map();
  cyclicMap.set(cyclicMap, cyclicMap);
  const cyclicSet = new Set();
  cyclicSet.add(cyclicSet);
  const values = [
    null,
    'text',
    7,
    [1, null, 'two'],
    fields,
    new Carrier({ nested: [fields] }),
    { at: new Date(1000), bytes: Uint8Array.of(1, 2, 3) },
    new Map([['key', 'value']]),
    new Set(['value']),
    { map: new Map([['key', { nested: 1 }]]), set: new Set([1, 2]) },
    cyclicMap,
    cyclicSet
  ];
  const serializer = createMessagePackSerializer();
  for (const value of values) {
    const expected = plainMsgpack.encode(value);
    assert.deepEqual([...msgpack.toMsgPack(value).payload], [...expected]);
    assert.deepEqual([...serializer.serialize(value).data()], [...expected]);
    assert.deepEqual(msgpack.fromMsgPack(msgpack.toMsgPack(value)), plainMsgpack.decode(expected));
  }
  const decoded = msgpack.zlinkStreamMessagePackCodec.decode(msgpack.toMsgPack(fields), Carrier);
  assert.deepEqual(decoded, fields);
});

test('the Protobuf Stream codec refuses a generated class inside another value', (t) => {
  const codec = protobuf.createZlinkStreamProtobufCodec(Note);
  const encoders = {
    codec: (value) => codec.encode(value),
    toProto: (value) => protobuf.toProto(value, Note)
  };
  for (const [className, Message] of Object.entries(generatedClasses(t))) {
    for (const [shape, wrap] of Object.entries(inside)) {
      for (const [encoder, encode] of Object.entries(encoders)) {
        assertRefused(
          () => encode(wrap(new Message(fields))),
          protobufRefusal,
          `${className} / ${shape} / ${encoder}`
        );
      }
    }
  }
});

test('a message that is the whole value keeps its Protobuf bytes and its own messages', () => {
  const codec = protobuf.createZlinkStreamProtobufCodec(Note);
  const outer = new Outer({
    body: new Kept(fields),
    items: [new Kept(fields)],
    named: { key: new Kept(fields) }
  });
  for (const [message, Message] of [
    [new Kept(fields), Kept],
    [outer, Outer]
  ]) {
    const bytes = Message.encode(message).finish();
    assert.deepEqual([...codec.encode(message).payload], [...bytes]);
    assert.deepEqual([...codec.encode(message, Message).payload], [...bytes]);
    // A reflection type is not the constructor of its messages.
    assert.deepEqual([...protobuf.toProto(message, Message.$type).payload], [...bytes]);
    assert.deepEqual(codec.decode(codec.encode(message), Message), Message.decode(bytes));
  }
});

test('a value of the type that encodes it keeps the messages that type writes', () => {
  class Own {
    constructor(body) {
      this.body = body;
    }
    static encode(value) {
      return Kept.encode(value.body);
    }
    static decode(bytes) {
      return new Own(Kept.decode(bytes));
    }
  }
  const own = new Own(new Kept(fields));
  const expected = [...Kept.encode(fields).finish()];
  assert.deepEqual([...protobuf.toProto(own, Own).payload], expected);
  const codec = protobuf.createZlinkStreamProtobufCodec(Note);
  assert.deepEqual([...codec.encode(own).payload], expected);
});

test('the Protobuf codec accepts a matching plain object and rejects malformed payloads', () => {
  const codec = protobuf.createZlinkStreamProtobufCodec(Note);
  const plain = { text: 'plain' };
  const encoded = codec.encode(plain);
  assert.deepEqual([...encoded.payload], [...Note.encode(plain).finish()]);
  assert.deepEqual(codec.decode(encoded, Note), new Note(plain));

  const reflectionCodec = protobuf.createZlinkStreamProtobufCodec(Kept.$type);
  assert.doesNotThrow(() => reflectionCodec.encode({}), 'reflection type accepts defaults');
  assert.doesNotThrow(
    () => reflectionCodec.encode({ text: 'choice' }),
    'reflection type accepts valid oneof value'
  );
  assert.throws(() => reflectionCodec.encode({ text: 7 }), TypeError, 'reflection type verifies values');
  assert.throws(
    () => reflectionCodec.encode({ extra: undefined }),
    TypeError,
    'reflection type rejects undeclared fields'
  );

  for (const value of [
    null,
    undefined,
    'text',
    { text: 123 },
    { constructor: Note, text: 123 },
    new Map([['key', 'value']]),
    new Set(['value'])
  ]) {
    assert.throws(() => codec.encode(value), TypeError);
  }
  assert.throws(() => codec.encode(new Kept(fields), Note), TypeError);
  assert.throws(() => codec.decode(codec.encode(new Note({ text: 'ok' })), String), TypeError);
});

test('static Protobuf classes accept matching plain objects and reject malformed payloads', (t) => {
  const generate = createPbjsFixture(t);
  for (const [filename, options] of [
    ['static-kept.js', []],
    ['static-kept-no-convert.js', ['--no-convert']]
  ]) {
    const Message = require(generate(filename, options)).zlink.codec.generated.Kept;
    const codec = protobuf.createZlinkStreamProtobufCodec(Message);
    const plain = { ids: [1, 2], text: 'kept' };
    const encoded = codec.encode(plain);
    assert.deepEqual(
      codec.decode(encoded, Message),
      Message.decode(Message.encode(plain).finish()),
      filename
    );

    if (typeof Message.verify === 'function') {
      assert.equal(Message.verify({}), null, `${filename} accepts an empty object`);
    }
    if (typeof Message.fromObject === 'function') {
      assert.deepEqual(Object.keys(Message.fromObject({ extra: undefined })), ['ids']);
    }

    for (const value of [
      { ids: ['wrong'], text: 'kept' },
      { ids: [1, 2], text: 3 },
      { ...plain, constructor: Message },
      { ...plain, extra: undefined },
    ]) {
      assert.throws(() => codec.encode(value), TypeError, filename);
    }
    assert.doesNotThrow(() => codec.encode({}), filename);
  }
});

test('static Protobuf classes accept empty/default messages and enforce declared oneof fields', (t) => {
  const generate = createPbjsFixture(t);
  for (const [filename, options, verifiesValues] of [
    ['static-message.js', [], true],
    ['static-message-no-verify.js', ['--no-verify'], false]
  ]) {
    const generated = require(generate(filename, options)).zlink.codec.generated;
    const codec = protobuf.createZlinkStreamProtobufCodec(generated.Ping);
    assert.doesNotThrow(() => codec.encode({}), `${filename} accepts empty Ping`);
    assert.doesNotThrow(
      () => protobuf.createZlinkStreamProtobufCodec(generated.Defaults).encode({}),
      `${filename} accepts default-valued message`
    );
    assert.doesNotThrow(
      () => protobuf.createZlinkStreamProtobufCodec(generated.Kept).encode({ text: 'choice' }),
      `${filename} accepts a valid oneof value`
    );
    const oneof = protobuf.createZlinkStreamProtobufCodec(generated.Kept);
    if (verifiesValues) {
      assert.throws(() => oneof.encode({ text: 7 }), TypeError, `${filename} rejects invalid oneof value`);
    } else {
      assert.doesNotThrow(
        () => oneof.encode({ text: 7 }),
        `${filename} only checks declared fields without verify`
      );
    }
    assert.throws(
      () => oneof.encode({ text: 'choice', extra: undefined }),
      TypeError,
      `${filename} rejects undeclared fields`
    );
  }
});

test('Protobuf codec types must expose both encode and decode', () => {
  const codec = protobuf.createZlinkStreamProtobufCodec(Note);
  class EncodeOnly {
    static encode(value) {
      return Note.encode(value);
    }
  }
  class DecodeOnly {
    static decode(bytes) {
      return Note.decode(bytes);
    }
  }

  assert.throws(() => protobuf.toProto(new EncodeOnly(), EncodeOnly), TypeError);
  assert.throws(() => codec.encode(new Note({ text: 'ok' }), EncodeOnly), TypeError);
  assert.throws(() => codec.encode(new EncodeOnly()), TypeError);
  assert.throws(
    () => protobuf.fromProto(codec.encode(new Note({ text: 'ok' })), DecodeOnly),
    TypeError
  );
});

test('connector maps built-in and envelope codec failures to ValidationFailed before write', async () => {
  const frames = [];
  const client = connector.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://127.0.0.1:19000',
    codec: {
      encode() {
        throw new TypeError('envelope rejected');
      },
      decode() {
        throw new TypeError('unreachable');
      }
    },
    transportFactory: {
      async connect() {
        return {
          async write(frame) {
            frames.push(frame);
          },
          async read() {},
          async close() {}
        };
      }
    }
  });
  try {
    await client.connect();
    for (const operation of ['send', 'request']) {
      assert.throws(
        () => client[operation]({ text: 'invalid' }),
        (failure) =>
          failure instanceof connector.ZlinkStreamException &&
          failure.error.code === connector.ZlinkStreamErrorCode.ValidationFailed
      );
    }
    assert.equal(frames.length, 0);
  } finally {
    await client.close();
  }
});

test('connector preserves ValidationFailed codec exceptions and maps other codes', async () => {
  const makeClient = (failure) =>
    connector.zlinkStreamConnectorFactory.create({
      endpoint: 'ws://127.0.0.1:19000',
      codec: {
        encode() {
          throw failure;
        },
        decode() {
          throw failure;
        }
      },
      transportFactory: {
        async connect() {
          return { async write() {}, async read() {}, async close() {} };
        }
      }
    });
  const validationFailure = new connector.ZlinkStreamException({
    code: connector.ZlinkStreamErrorCode.ValidationFailed,
    message: 'already validation failed'
  });
  const otherFailure = new connector.ZlinkStreamException({
    code: connector.ZlinkStreamErrorCode.Disconnected,
    message: 'codec disconnected'
  });

  const validationClient = makeClient(validationFailure);
  const otherClient = makeClient(otherFailure);
  try {
    await validationClient.connect();
    await otherClient.connect();
    assert.throws(
      () => validationClient.send({}),
      (failure) => failure === validationFailure
    );
    assert.throws(
      () => otherClient.send({}),
      (failure) =>
        failure instanceof connector.ZlinkStreamException &&
        failure !== otherFailure &&
        failure.error.code === connector.ZlinkStreamErrorCode.ValidationFailed &&
        failure.error.cause === otherFailure
    );
  } finally {
    await validationClient.close();
    await otherClient.close();
  }
});

test('a failed Protobuf encode leaves the connector ready for a valid message', async () => {
  const frames = [];
  const client = connector.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://127.0.0.1:19000',
    codec: protobuf.createZlinkStreamProtobufCodec(Note),
    nameResolver: { resolve: () => 'note' },
    transportFactory: {
      async connect() {
        return {
          async write(frame) {
            frames.push(frame);
          },
          async read() {},
          async close() {}
        };
      }
    }
  });
  try {
    await client.connect();
    assert.throws(
      () => client.send({ text: 123 }),
      (failure) =>
        failure instanceof connector.ZlinkStreamException &&
        failure.error.code === connector.ZlinkStreamErrorCode.ValidationFailed
    );
    assert.equal(frames.length, 0);
    await client.send(new Note({ text: 'valid' })).submit();
    assert.equal(frames.length, 1);
  } finally {
    await client.close();
  }
});

for (const [name, codec, refusal] of [
  ['MessagePack', msgpack.zlinkStreamMessagePackCodec, messagePackRefusal],
  ['Protobuf', protobuf.createZlinkStreamProtobufCodec(Note), protobufRefusal]
]) {
  test(`Connector send and request with the ${name} codec fail with the refusal and write nothing`, async () => {
    const frames = [];
    const client = connector.zlinkStreamConnectorFactory.create({
      endpoint: 'ws://127.0.0.1:19000',
      codec,
      transportFactory: {
        async connect() {
          return {
            async write(frame) {
              frames.push(frame);
            },
            async read() {},
            async close() {}
          };
        }
      }
    });
    try {
      await client.connect();
      for (const wrap of Object.values(inside)) {
        for (const operation of ['send', 'request']) {
          assert.throws(
            () => client[operation](wrap(new Kept(fields))),
            (failure) =>
              failure instanceof connector.ZlinkStreamException &&
              failure.error.code === connector.ZlinkStreamErrorCode.ValidationFailed &&
              refusal.test(failure.error.message)
          );
        }
      }
      assert.equal(frames.length, 0);
    } finally {
      await client.close();
    }
  });
}
