const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { test } = require('node:test');
const { decodeActorCompletion } = require('../packages/framework/dist/runtime/actors/actor-client');
const { ZLinkBufferMessage } = require('../packages/framework/dist/runtime/backend/runtime-message');
const { RequestResult } = require('../packages/framework/dist/runtime/backend/runtime-values');
const {
  decodeStreamFrame, decodeStreamHeader, encodeStreamFrame, lz4Pickle, lz4Unpickle,
  ZLinkStreamHeaderFlags
} = require('../packages/framework/dist/runtime/streams/protocol');

const expected = { value: 'a'.repeat(256) };
const plain = readFileSync('default.bin');
const frame = decodeStreamFrame(plain);
const header = decodeStreamHeader(frame.header);
const bit = ZLinkStreamHeaderFlags.PayloadCompressed;

for (const [name, bytes, compressed] of [
  ['default', plain, false],
  ['forced', readFileSync('forced.bin'), true],
  ['node', encodeStreamFrame({ ...header, flags: header.flags | bit }, lz4Pickle(frame.payload)), true]
]) {
  test(name, { timeout: 5000 }, () => {
    const { header, payload } = decodeStreamFrame(bytes);
    const flags = decodeStreamHeader(header).flags;
    console.log(name, flags, Buffer.from(payload).subarray(0, 12).toString('hex'));
    assert.equal(Boolean(flags & bit), compressed);
    if (compressed) assert.deepEqual(Buffer.from(lz4Unpickle(payload, 4096)), Buffer.from(frame.payload));
    const actual = decodeActorCompletion({
      terminalResult: RequestResult.Ok,
      parts: [ZLinkBufferMessage.from(bytes)]
    });
    assert.deepEqual(actual, expected);
  });
}
