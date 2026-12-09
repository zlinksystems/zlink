// SPDX-License-Identifier: MPL-2.0
'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const path = require('node:path');
const gamePayload = require('./game-payload');
const rawJson = require('./raw-json-wire');
const {
  stringifyFrameworkJsonV1
} = require('../../../../languages/node/packages/framework/dist/runtime/messaging/framework-json-v1');
const { REQUEST_ENVELOPE, RESPONSE_ENVELOPE } = rawJson;
const { encodeFrameworkPayloadMessage, decodeFrameworkPayloadMessage } = require(
  path.join(
    __dirname,
    '../../../../languages/node/packages/framework/dist/runtime/messaging/payload-codec'
  )
);

for (const payloadSize of [1024, 4096, 65536]) {
  test(`raw JSON and framework typed JSON match game fixture at ${payloadSize}`, () => {
    assert.equal(JSON.parse(REQUEST_ENVELOPE).messageName, 'BenchGameMessage');
    assert.equal(JSON.parse(RESPONSE_ENVELOPE).messageName, 'BenchGameMessage');
    const golden = gamePayload.fixture.golden[String(payloadSize)];
    const value = gamePayload.createGameMessage(
      payloadSize,
      golden.run,
      golden.phase,
      golden.seq,
      '700000000000000000'
    );
    const expected = Buffer.from(golden.json, 'utf8');

    const rawEncoded = rawJson.encodeGameMessage(value);
    try {
      assert.deepEqual(
        Buffer.from(rawEncoded.data()),
        expected,
        'Framework schema codec output bytes'
      );
      const rawDecoded = rawJson.decodeGameMessage(expected);
      assert.equal(rawDecoded.run, 1000000123n);
      assert.equal(rawDecoded.phase, 1n);
      assert.equal(rawDecoded.seq, 1000000000000456n);
      assert.equal(
        stringifyFrameworkJsonV1(rawDecoded, gamePayload.gameJsonContract.payload),
        golden.json
      );
    } finally {
      rawEncoded.close();
    }

    const frameworkEncoded = encodeFrameworkPayloadMessage(value, undefined, 'BenchGameMessage');
    try {
      assert.deepEqual(
        Buffer.from(frameworkEncoded.data()),
        expected,
        'framework default typed JSON bytes'
      );
      const frameworkDecoded = decodeFrameworkPayloadMessage(
        frameworkEncoded,
        undefined,
        gamePayload.GameMessage,
        'application/json',
        'BenchGameMessage'
      );
      assert.equal(frameworkDecoded.run, 1000000123n);
      assert.equal(frameworkDecoded.phase, 1n);
      assert.equal(frameworkDecoded.seq, 1000000000000456n);
      assert.equal(
        stringifyFrameworkJsonV1(frameworkDecoded, gamePayload.gameJsonContract.payload),
        golden.json
      );
    } finally {
      frameworkEncoded.close();
    }
    assert.equal(expected.length, golden.byteLength);
  });
}

test('raw and framework typed JSON match the 64-byte small fixture', () => {
  const golden = gamePayload.fixture.golden['64'];
  assert.equal(golden.shape, 'small');
  assert.equal(golden.itemCount, 0);
  const value = new gamePayload.SmallMessage();
  const expected = Buffer.from(golden.json, 'utf8');
  assert.equal(expected.length, golden.byteLength);
  assert.deepEqual(
    Buffer.from(stringifyFrameworkJsonV1(value, gamePayload.smallJsonContract.payload), 'utf8'),
    expected
  );
  const frameworkEncoded = encodeFrameworkPayloadMessage(value, undefined, 'BenchSmallMessage');
  try {
    assert.deepEqual(Buffer.from(frameworkEncoded.data()), expected);
  } finally {
    frameworkEncoded.close();
  }
});

test('runtime JSON stamp boundaries preserve all four golden lengths', () => {
  for (const [run, phase, stream, ordinal, now] of [
    [0n, 0, 0, 0n, 0n],
    [8_999_999_999n, 1, 899, 999_999_999_999n, (1n << 60n) - 1n]
  ]) {
    for (const size of [64, 1024, 4096, 65536]) {
      const value = gamePayload.createLadderGameMessage(size, run, phase, ordinal, now, 'JSON', stream);
      const type = size === 64 ? gamePayload.SmallMessage : gamePayload.GameMessage;
      const packetName = size === 64 ? 'BenchSmallMessage' : 'BenchGameMessage';
      const encoded = encodeFrameworkPayloadMessage(value, undefined, packetName);
      try {
        assert.equal(Buffer.from(encoded.data()).length, gamePayload.fixture.golden[size].byteLength);
        const decoded = decodeFrameworkPayloadMessage(encoded, undefined, type, 'application/json', packetName);
        gamePayload.assertLadderGameMessageStamp(decoded, run, phase, ordinal, size, 'JSON', stream);
        assert.equal(gamePayload.gameMessageSentNs(decoded), now);
      } finally {
        encoded.close();
      }
    }
  }
  for (const [run, stream, ordinal] of [
    [-1n, 0, 0n], [9_000_000_000n, 0, 0n], [0n, -1, 0n], [0n, 900, 0n],
    [0n, 0, -1n], [0n, 0, 1_000_000_000_000n]
  ]) {
    assert.throws(
      () => gamePayload.createLadderGameMessage(64, run, 1, ordinal, 0n, 'JSON', stream),
      RangeError
    );
  }
  assert.throws(() => gamePayload.createGameMessage(1024, 0, 1, 0, 9_000_000_000_000_000_000n), RangeError);
});

test('JSON game implementations reject unsupported payload sizes by implementation name', () => {
  for (const implementation of ['zlink-node-json', 'zlink-framework-node-json']) {
    assert.throws(
      () => gamePayload.createGameMessage(2048, '1', '0', '0', '1', implementation),
      new RegExp(`${implementation} supports payload sizes 1024, 4096, and 65536`)
    );
  }
});

for (const payloadSize of [1024, 4096]) {
  const valid = JSON.parse(gamePayload.fixture.golden[String(payloadSize)].json);
  const cases = [];
  for (const name of Object.keys(valid)) {
    const missing = structuredClone(valid);
    delete missing[name];
    cases.push([`missing ${name}`, missing]);
    cases.push([`null ${name}`, { ...valid, [name]: null }]);
  }
  for (const name of Object.keys(valid.items[0])) {
    for (const mutation of ['missing', 'null']) {
      const bad = structuredClone(valid);
      if (mutation === 'missing') delete bad.items[0][name];
      else bad.items[0][name] = null;
      cases.push([`${mutation} items[0].${name}`, bad]);
    }
  }
  cases.push(['noncanonical int64', { ...valid, gold: '01' }]);
  cases.push(['numeric int64', { ...valid, gold: 1 }]);
  cases.push(['string int32', { ...valid, heading: '1' }]);
  for (const [label, bad] of cases) {
    test(`JSON codec rejection parity ${payloadSize}: ${label}`, () => {
      const bytes = Buffer.from(JSON.stringify(bad));
      let rawError;
      let frameworkError;
      try {
        rawJson.decodeGameMessage(bytes);
      } catch (error) {
        rawError = error;
      }
      const message = { isEmpty: () => false, getString: () => bytes.toString('utf8') };
      try {
        decodeFrameworkPayloadMessage(
          message,
          undefined,
          gamePayload.GameMessage,
          'application/json',
          'BenchGameMessage'
        );
      } catch (error) {
        frameworkError = error;
      }
      assert.ok(rawError instanceof TypeError, 'binding codec must reject the contract violation');
      assert.ok(frameworkError, 'framework typed codec must reject the contract violation');
      assert.match(frameworkError.message, /PayloadDecodeFailed/);
      assert.equal(rawError.constructor, frameworkError.cause.constructor);
    });
  }
}
