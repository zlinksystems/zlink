'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  encodeMessagePack,
  decodeMessagePack
} = require('../../packages/framework-codec-msgpack/dist');
const { vectors } = require('../../../../test/fixtures/typed-msgpack-payloads.json');
const boundaries = require('../../../../test/fixtures/typed-msgpack-boundaries.json');

function checkWire(hex, expected) {
  const wire = Uint8Array.from(Buffer.from(hex, 'hex'));
  assert.deepEqual(decodeMessagePack(wire), expected);
  assert.deepEqual(encodeMessagePack(expected), wire);
}

test('MessagePack shared payload', () => {
  const { hex, expected } = vectors['all-types'];
  checkWire(hex, {
    ...expected,
    bin: Uint8Array.from(Buffer.from(expected.bin, 'hex')),
    i64min: BigInt(expected.i64min),
    i64max: BigInt(expected.i64max),
    safeEdge: Number(expected.safeEdge),
    safeOutside: BigInt(expected.safeOutside),
    negativeSafeEdge: Number(expected.negativeSafeEdge),
    negativeSafeOutside: BigInt(expected.negativeSafeOutside)
  });
});

test('MessagePack shared boundaries', () => {
  for (const { hex, expected } of Object.values(boundaries)) checkWire(hex, expected);
});

test('MessagePack integer widths and range across entry points', async () => {
  const {
    createMessagePackSerializer
  } = require('../../packages/framework-codec-msgpack/dist/server/framework.cjs');
  const server = createMessagePackSerializer();
  const browser = await import('../../packages/framework-codec-msgpack/dist/browser/index.mjs');
  const values = boundaries.integers.expected;
  const input = {
    small: values.map(BigInt),
    safe: [Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER],
    large: [-9223372036854775808n, 18446744073709551615n],
    bin: Uint8Array.of(0xcf, 0xd3)
  };
  const expected = { ...input, small: values };
  const wire = server.serialize(input);
  assert.deepEqual(server.deserialize(wire, Object), expected);
  const packet = browser.toMsgPack(input);
  assert.deepEqual(packet.payload, wire.data());
  assert.deepEqual(browser.fromMsgPack(packet), expected);
  assert.deepEqual(
    encodeMessagePack(input.small),
    Uint8Array.from(Buffer.from(boundaries.integers.hex, 'hex'))
  );
  assert.equal(
    decodeMessagePack(Buffer.from(vectors['positive-signed-int64'].hex, 'hex')),
    5000000000
  );
  for (const invalid of [-9223372036854775809n, 18446744073709551616n]) {
    assert.throws(() => server.serialize([invalid]), RangeError);
    assert.throws(() => browser.toMsgPack({ invalid }), RangeError);
  }
});
