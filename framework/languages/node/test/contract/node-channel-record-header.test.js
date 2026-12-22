'use strict';
// SPDX-License-Identifier: Elastic-2.0

const assert = require('node:assert/strict');
const test = require('node:test');
const path = require('node:path');
const protobuf = require('protobufjs-alt');
const { schemaPath } = require('../../scripts/wire-paths');
const { buildCases } = require('../helpers/channel-header-wire-cases');
const { decodeChannelHeader, encodeChannelHeader } = require('./helpers/protobuf-channel-header');

const golden = require('../fixtures/channel-header-wire-golden.json');
const dist = path.resolve(__dirname, '../../packages/framework/dist');
const envelope = require(`${dist}/runtime/channels/channel-envelope`);

// Built from the .proto alone, without the generated codec the runtime uses.
const ChannelHeader = protobuf
  .loadSync(schemaPath('channel-header-v1.proto'))
  .lookupType('zlink.framework.channel.v1.ChannelHeader');

const REQUEST = 1;
const COMMAND = 3;
const CORRELATION = '00112233445566778899aabbccddeeff';
const DEADLINE = Date.parse('2026-09-10T00:00:00.005Z');
const SEND = { kind: COMMAND, deadline: undefined, correlationId: undefined };

function record(payload, overrides = {}) {
  const input = {
    kind: REQUEST,
    channelName: 'echo',
    packetName: 'Echo',
    deadline: DEADLINE,
    topic: undefined,
    correlationId: CORRELATION,
    metadata: new Map(),
    ...overrides
  };
  return envelope.encodeChannelRecordBufferAtDeadline(
    input.kind,
    input.channelName,
    input.packetName,
    payload,
    input.deadline,
    input.topic,
    undefined,
    input.correlationId,
    false,
    input.metadata
  );
}

function split(bytes) {
  assert.equal(bytes[0], 2);
  const headEnd = 5 + bytes.readUInt32BE(1);
  return { head: bytes.subarray(5, headEnd), payload: bytes.subarray(headEnd) };
}

// Reads the bytes alone: the runtime decoder may answer from its prefix cache.
function decode(bytes) {
  return decodeChannelHeader(split(bytes).head);
}

function replyRequest() {
  return {
    kind: REQUEST,
    channelName: 'echo',
    messageName: 'Echo',
    contentType: 'application/json',
    correlationId: CORRELATION,
    deadline: null,
    topic: null,
    metadata: {}
  };
}

test('ClientServer records carry the origin/main header and payload bytes', () => {
  const actual = buildCases(dist, 'record');
  assert.equal(actual.cases.length, golden.cases.length);
  for (const [index, expected] of golden.cases.entries()) {
    const got = actual.cases[index];
    assert.equal(got.name, expected.name);
    assert.equal(got.header, expected.header, `${expected.name}: header bytes`);
    assert.equal(got.frame, expected.frame, `${expected.name}: payload bytes`);
  }
});

test('the direct record buffer equals the record part for request and send', () => {
  for (const input of [{ kind: REQUEST, deadline: DEADLINE, correlationId: CORRELATION }, SEND]) {
    for (const payload of [{ body: '한글' }, Buffer.from('bytes'), '']) {
      const [part] = envelope.encodeChannelEnvelopePartsAtDeadline(
        input.kind,
        'echo',
        'Echo',
        payload,
        input.deadline,
        undefined,
        undefined,
        input.correlationId,
        false,
        new Map(),
        'record'
      );
      assert.deepEqual(record(payload, input), part);
    }
  }
});

for (const size of [0, 1]) {
  test(`a ${size}-byte payload follows headers of every length`, () => {
    const payload = Buffer.alloc(size, 0x7a);
    for (const length of [1, 39, 40, 42, 43, 127, 128, 200, 400]) {
      for (const text of ['n'.repeat(length), '가'.repeat(length)]) {
        const metadata = length <= 100 ? [{ key: 'k', value: text }] : [];
        const actual = split(
          record(payload, {
            channelName: text,
            packetName: text,
            topic: text,
            metadata: new Map(metadata.map(({ key, value }) => [key, value]))
          })
        );
        const expected = encodeChannelHeader({
          kind: REQUEST,
          channelName: text,
          messageName: text,
          contentType: 'application/octet-stream',
          correlationId: CORRELATION,
          deadline: '2026-09-10T00:00:00.005Z',
          topic: text,
          metadata
        });
        assert.deepEqual(actual.head, Buffer.from(expected), `${length} characters`);
        assert.deepEqual(actual.payload, payload, `${length} characters`);
      }
    }
  });
}

test('a send from inside payload data() keeps both records independent', () => {
  const send = () =>
    record(Buffer.from('inner'), { ...SEND, channelName: 'inner', packetName: 'Inner' });
  const outerOptions = { topic: 'outer-topic', metadata: new Map([['tenant', 'north']]) };
  const innerAlone = send();
  const outerAlone = record(Buffer.from('outer'), outerOptions);
  let inner;
  const reentrant = {
    data() {
      inner = send();
      return Buffer.from('outer');
    }
  };
  const outer = record(reentrant, outerOptions);
  assert.deepEqual(inner, innerAlone);
  assert.deepEqual(outer, outerAlone);
});

for (const length of [39, 40]) {
  test(`a ${length}-character text with an unpaired surrogate stays valid UTF-8`, () => {
    const text = `${'e'.repeat(length - 1)}\ud83d`;
    const replaced = `${'e'.repeat(length - 1)}\ufffd`;
    const [reply] = envelope.encodeChannelErrorReplyParts(
      replyRequest(),
      new Error(text),
      undefined,
      'record'
    );
    assert.equal(decode(reply).errorMessage, replaced);
    assert.equal(decode(record(Buffer.alloc(0), { channelName: text })).channelName, replaced);
  });
}

for (const [name, error, expected] of [
  ['a null message', Object.assign(new Error('replaced'), { message: null }), undefined],
  ['an undefined message', Object.assign(new Error('replaced'), { message: undefined }), undefined],
  ['an empty message', new Error(''), ''],
  ['a number message', Object.assign(new Error('replaced'), { message: 42 }), '42'],
  ['a thrown null', null, 'null']
]) {
  test(`an error reply for ${name} carries error_message ${JSON.stringify(expected)}`, () => {
    const parts = envelope.encodeChannelErrorReplyParts(replyRequest(), error, undefined, 'record');
    const header = ChannelHeader.decode(split(parts[0]).head);
    assert.equal(header.errorCode, 'internal_failure');
    assert.equal(Object.hasOwn(header, 'errorMessage'), expected !== undefined);
    if (expected !== undefined) assert.equal(header.errorMessage, expected);
  });
}

test('an error message getter is read once', () => {
  let reads = 0;
  const error = new Error('replaced');
  Object.defineProperty(error, 'message', { get: () => `read ${(reads += 1)}` });
  const [reply] = envelope.encodeChannelErrorReplyParts(replyRequest(), error, undefined, 'record');
  assert.equal(decode(reply).errorMessage, 'read 1');
  assert.equal(reads, 1);
});

test('a large record with long metadata is allocated once, at its exact size', (t) => {
  const payload = Buffer.alloc(64 * 1024, 0x70);
  const metadata = [
    { key: 'a', value: 'x'.repeat(300) },
    { key: 'b', value: '가'.repeat(60) }
  ];
  const largeAllocations = [];
  const { allocUnsafe } = Buffer;
  t.mock.method(Buffer, 'allocUnsafe', (size) => {
    if (size >= payload.length) largeAllocations.push(size);
    return allocUnsafe(size);
  });
  const bytes = record(payload, {
    metadata: new Map(metadata.map(({ key, value }) => [key, value]))
  });
  t.mock.restoreAll();
  const actual = split(bytes);
  const expected = ChannelHeader.encode({
    kind: REQUEST,
    channelName: 'echo',
    messageName: 'Echo',
    contentType: 'application/octet-stream',
    correlationId: CORRELATION,
    deadline: '2026-09-10T00:00:00.005Z',
    metadata
  }).finish();
  assert.deepEqual(actual.head, Buffer.from(expected));
  assert.deepEqual(actual.payload, payload);
  assert.deepEqual(largeAllocations, [bytes.byteLength]);
  assert.equal(bytes.buffer.byteLength, bytes.byteLength);
});

test('a failed encode leaves nothing in the next record', () => {
  const next = () => record(Buffer.from('next'), SEND);
  const expected = next();
  assert.throws(
    () => record(Buffer.from('b'), { metadata: new Map([['k', 'v'.repeat(1100)]]) }),
    /exceeds the 1024-byte limit/
  );
  assert.deepEqual(next(), expected);
  const failingData = {
    data() {
      throw new Error('data failed');
    }
  };
  assert.throws(() => record(failingData, { topic: 'left-over' }), /data failed/);
  assert.deepEqual(next(), expected);
});

test('an encoder failure inside an open field leaves the shared writer empty', (t) => {
  const { Writer } = require('protobufjs/minimal');
  const next = () => record(Buffer.from('next'));
  const nextMultipart = () =>
    envelope.encodeChannelEnvelopePartsAtDeadline(
      REQUEST,
      'echo',
      'Echo',
      'text',
      DEADLINE,
      undefined,
      undefined,
      CORRELATION,
      false,
      new Map([['k', 'v']]),
      true
    )[0];
  const expected = next();
  const expectedMultipart = Buffer.from(nextMultipart());
  const openFields = [];
  const { fork } = Writer.prototype;
  t.mock.method(Writer.prototype, 'fork', function () {
    openFields.push(this.states?.length ?? 0);
    return fork.call(this);
  });
  // string() opens the topic field before the native write rejects the number.
  const fail = () => assert.throws(() => record(Buffer.from('b'), { topic: 42 }), TypeError);
  for (const [encode, bytes] of [
    [next, expected],
    [nextMultipart, expectedMultipart]
  ]) {
    fail();
    openFields.length = 0;
    assert.deepEqual(encode(), bytes);
    // A field left open by the failure stays below every later one: balanced writes hide it.
    assert.equal(openFields[0], 0);
  }
});

test('a returned record never changes when later records are encoded', () => {
  const sent = [];
  for (const length of [1, 200, 3, 400, 40]) {
    const bytes = record('p'.repeat(length % 7), { topic: 't'.repeat(length) });
    sent.push([bytes, Buffer.from(bytes)]);
    envelope.encodeChannelEnvelopePartsAtDeadline(
      REQUEST,
      'other',
      'Other',
      'text',
      DEADLINE,
      undefined,
      undefined,
      CORRELATION,
      false
    );
  }
  for (const [bytes, copy] of sent) assert.deepEqual(bytes, copy);
});

// A class that extends String puts String.prototype in V8's dictionary mode, where every
// charCodeAt lookup of a per-character loop is a generic load (@redis/client declares one).
test('request, send and reply headers are written without a per-character loop', (t) => {
  const encodeAll = () => {
    record(Buffer.from('request'));
    record(Buffer.from('send'), SEND);
    envelope.encodeChannelReplyParts(replyRequest(), Buffer.from('reply'), undefined, 'record');
  };
  encodeAll();
  let calls = 0;
  const original = String.prototype.charCodeAt;
  t.mock.method(String.prototype, 'charCodeAt', function (index) {
    calls += 1;
    return original.call(this, index);
  });
  encodeAll();
  assert.equal(calls, 0);
});
