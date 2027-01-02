'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const path = require('node:path');
const { buildCases, decodeHeader } = require('../helpers/channel-header-wire-cases');

// test/fixtures/channel-header-wire-golden.json was captured from the origin/main
// build with test/helpers/channel-header-wire-cases.js. Never regenerate it from
// the code under test. The unmarked application-error case may differ only in
// errorMessage; all other header fields and every application frame stay equal.
const golden = require('../fixtures/channel-header-wire-golden.json');
const serviceGolden = require('../fixtures/service-record-v2-protoc.json');
const dist = path.resolve(__dirname, '../../packages/framework/dist');
const envelope = require(`${dist}/runtime/channels/channel-envelope`);
const wire = require(`${dist}/runtime/foundation/service-wire-m6a-codec`);
const actual = buildCases(dist);

test('channel headers and internal application frames match origin/main', () => {
  assert.equal(actual.cases.length, golden.cases.length);
  for (let index = 0; index < golden.cases.length; index += 1) {
    const expected = golden.cases[index];
    const got = actual.cases[index];
    assert.equal(got.name, expected.name);
    if (expected.name === 'error-reply-no-metadata-no-flow') {
      const expectedFrame = wire.decodeApplicationPayload(Buffer.from(expected.frame, 'hex'));
      const actualFrame = wire.decodeApplicationPayload(Buffer.from(got.frame, 'hex'));
      assert.equal(actualFrame.packetName, expectedFrame.packetName);
      assert.equal(actualFrame.contentType, expectedFrame.contentType);
      const expectedParts = wire.decodeMultipartParts(expectedFrame.payload, (part) => part);
      const actualParts = wire.decodeMultipartParts(actualFrame.payload, (part) => part);
      assert.equal(actualParts.length, expectedParts.length);
      const expectedHeader = decodeHeader(envelope, expectedParts[0]);
      const actualHeader = decodeHeader(envelope, actualParts[0]);
      assert.equal(actualHeader.errorMessage, 'The request failed.');
      assert.deepEqual(
        { ...actualHeader, errorMessage: expectedHeader.errorMessage },
        expectedHeader,
        `${expected.name}: fields other than the application error message`
      );
      for (let partIndex = 1; partIndex < expectedParts.length; partIndex += 1) {
        assert.deepEqual(
          actualParts[partIndex],
          expectedParts[partIndex],
          `${expected.name}: multipart part ${partIndex}`
        );
      }
    } else {
      assert.equal(got.header, expected.header, `${expected.name}: channel header bytes`);
      assert.equal(got.frame, expected.frame, `${expected.name}: application frame bytes`);
    }
  }
});

test('RouteMesh request and terminal header bytes match the v2 wire format', () => {
  const { encodeServiceRecord } = require(`${dist}/runtime/foundation/service-wire-protobuf`);
  const { encodeStatefulReply } = require(`${dist}/runtime/foundation/service-stateful-wire-codec`);
  const correlation = 0x0102030405060708n;
  const request = encodeServiceRecord('nodeRequest', {
    correlation,
    payloadDescriptor: { packetName: 'multipart', contentType: 'x' }
  });
  assert.equal(request.toString('hex'), serviceGolden.opaqueCorrelationRequest);
  assert.equal(
    encodeStatefulReply(correlation, 0, 0).toString('hex'),
    serviceGolden.opaqueCorrelationReply
  );
});

test('direct service multipart writes match every stored channel wire case', () => {
  assert.deepEqual(buildCases(dist, true, true), buildCases(dist, false, true));
});

test('multipart application frames equal origin/main across packet-name changes', () => {
  assert.deepEqual(actual.frames, golden.frames);
});

test('golden headers decode to the same fields in any visit order', () => {
  const orders = [
    golden.cases.map((_, index) => index),
    golden.cases.map((_, index) => golden.cases.length - 1 - index),
    golden.cases.map((_, index) => (index * 7) % golden.cases.length),
    golden.cases.flatMap((_, index) => [index, index, 0])
  ];
  for (const order of orders) {
    for (const index of order) {
      const expected = golden.cases[index];
      const decoded = decodeHeader(envelope, Buffer.from(expected.header, 'hex'));
      assert.equal(JSON.stringify(decoded), expected.decoded, expected.name);
    }
  }
});

test('a header that starts with a known prefix but continues differently still decodes fully', () => {
  const base = Buffer.from(
    golden.cases.find((entry) => entry.name === 'request-deadline-flow').header,
    'hex'
  );
  const decodeAgain = () => decodeHeader(envelope, base);
  decodeAgain();
  // A repeated channelName field after the prefix overrides it, as in a full decode.
  const override = Buffer.concat([base, Buffer.from([0x12, 0x03, 0x6f, 0x74, 0x68])]);
  assert.equal(decodeHeader(envelope, override).channelName, 'oth');
  assert.equal(decodeAgain().channelName, 'echo');
  // A truncated header is malformed whether or not its prefix is known.
  assert.throws(() => decodeHeader(envelope, base.subarray(0, base.length - 3)), /malformed/);
  assert.equal(decodeAgain().channelName, 'echo');
});

test('service multipart keeps the generated header in scratch until the final frame write', (t) => {
  const { Writer } = require('protobufjs/minimal');
  const wire = require(`${dist}/runtime/foundation/service-wire-m6a-codec`);
  const encode = (forService) =>
    envelope.encodeChannelEnvelopePartsAtDeadline(
      1,
      'echo',
      'Echo',
      { body: '한글' },
      1000,
      undefined,
      undefined,
      'c',
      false,
      undefined,
      forService
    );
  const expected = wire.encodeMultipartPayload(encode(false));
  const original = Writer.prototype.finish;
  let ownedHeaderBuffers = 0;
  t.mock.method(Writer.prototype, 'finish', function (shared) {
    if (shared !== true) ownedHeaderBuffers++;
    return original.call(this, shared);
  });
  const parts = encode(true);
  // A second encode must be free to reuse framework-owned scratch.
  envelope.encodeChannelEnvelopePartsAtDeadline(
    1,
    'echo',
    'Echo',
    { body: 'other' },
    2000,
    undefined,
    undefined,
    'other',
    false
  );
  assert.equal(ownedHeaderBuffers, 1);
  const actual = wire.borrowPackedMultipartApplicationFrame(parts);
  assert.equal(ownedHeaderBuffers, 1);
  assert.deepEqual(actual, expected);
});

test('encodeChannelRecordBufferAtDeadline matches protobuf record bytes across payloads, sizes, and re-entrant codecs', () => {
  const { runWithFlow } = require(`${dist}/runtime/diagnostics/flow-context`);
  const { encodedPayloadFromOwned } = require(`${dist}/runtime/messaging/payload-codec`);
  const emptyMeta = new Map();
  const payloadSamples = [
    { label: '한글😀', lone: '\ud800\udfff', ctrl: '\x00\n\t"\\' },
    { large: 'A'.repeat(80_000), note: 'exceeds 64KiB transient record scratch' }
  ];

  for (const sample of payloadSamples) {
    for (const flowEnabled of [false, true]) {
      const recordBuf = Buffer.from(
        envelope.encodeChannelRecordBufferAtDeadline(
          1,
          'echo',
          'Echo',
          sample,
          1_700_000_000_000,
          undefined,
          undefined,
          'corr-1',
          flowEnabled,
          emptyMeta
        )
      );
      const parts = envelope.encodeChannelEnvelopePartsAtDeadline(
        1,
        'echo',
        'Echo',
        sample,
        1_700_000_000_000,
        undefined,
        undefined,
        'corr-1',
        flowEnabled,
        emptyMeta,
        false
      );
      const headerLen = recordBuf.readUInt32BE(1);
      const recordHeader = recordBuf.subarray(5, 5 + headerLen);
      const recordBody = recordBuf.subarray(5 + headerLen);
      assert.equal(recordBuf[0], 2);
      if (!flowEnabled) {
        assert.deepEqual(recordHeader, parts[0]);
      } else {
        const decodedRecord = decodeHeader(envelope, recordHeader);
        const decodedParts = decodeHeader(envelope, parts[0]);
        assert.equal(decodedRecord.channelName, decodedParts.channelName);
        assert.equal(decodedRecord.messageName, decodedParts.messageName);
        assert.equal(decodedRecord.correlationId, decodedParts.correlationId);
        assert.equal(decodedRecord.deadline, decodedParts.deadline);
        assert.equal(decodedRecord.flowOrigin, decodedParts.flowOrigin);
        assert.match(
          decodedRecord.flowId,
          /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/
        );
      }
      assert.deepEqual(recordBody, parts[1]);
    }
  }

  // Non-ASCII flowId falls back to protobuf encoder and stays byte-identical
  runWithFlow({ flowId: '흐름-한글', flowOrigin: 'Application' }, () => {
    const recordBuf = Buffer.from(
      envelope.encodeChannelRecordBufferAtDeadline(
        1,
        'echo',
        'Echo',
        { ok: true },
        1_700_000_000_000,
        undefined,
        undefined,
        'corr-2',
        true,
        emptyMeta
      )
    );
    const parts = envelope.encodeChannelEnvelopePartsAtDeadline(
      1,
      'echo',
      'Echo',
      { ok: true },
      1_700_000_000_000,
      undefined,
      undefined,
      'corr-2',
      true,
      emptyMeta,
      false
    );
    const headerLen = recordBuf.readUInt32BE(1);
    assert.deepEqual(recordBuf.subarray(5, 5 + headerLen), parts[0]);
    assert.deepEqual(recordBuf.subarray(5 + headerLen), parts[1]);
  });

  // Re-entrant user codec invoking encodeChannelRecordBufferAtDeadline mid-encode
  let innerRecordCopy;
  const reentrantCodecs = {
    serializers: new Map([
      [
        'application/x-custom',
        {
          serialize(value) {
            if (value.outer) {
              innerRecordCopy = Buffer.from(
                envelope.encodeChannelRecordBufferAtDeadline(
                  1,
                  'inner',
                  'Inner',
                  { nested: '한글😀' },
                  1_700_000_000_500,
                  undefined,
                  undefined,
                  'corr-inner',
                  false,
                  emptyMeta
                )
              );
            }
            return encodedPayloadFromOwned(Buffer.from(JSON.stringify(value), 'utf8'));
          },
          deserialize() {
            throw new Error('unused');
          }
        }
      ]
    ])
  };
  const outerRecord = Buffer.from(
    envelope.encodeChannelRecordBufferAtDeadline(
      1,
      'outer',
      'Outer',
      { outer: true, text: '바깥' },
      1_700_000_001_000,
      undefined,
      reentrantCodecs,
      'corr-outer',
      false,
      emptyMeta
    )
  );
  const innerHeaderLen = innerRecordCopy.readUInt32BE(1);
  assert.equal(
    decodeHeader(envelope, innerRecordCopy.subarray(5, 5 + innerHeaderLen)).channelName,
    'inner'
  );
  assert.deepEqual(
    innerRecordCopy.subarray(5 + innerHeaderLen),
    Buffer.from(JSON.stringify({ nested: '한글😀' }), 'utf8')
  );
  const outerHeaderLen = outerRecord.readUInt32BE(1);
  assert.equal(
    decodeHeader(envelope, outerRecord.subarray(5, 5 + outerHeaderLen)).channelName,
    'outer'
  );
  assert.deepEqual(
    outerRecord.subarray(5 + outerHeaderLen),
    Buffer.from(JSON.stringify({ outer: true, text: '바깥' }), 'utf8')
  );
});
