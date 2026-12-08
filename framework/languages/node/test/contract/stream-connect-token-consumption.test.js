const assert = require('node:assert/strict');
const { test } = require('node:test');
const {
  actor,
  clientId,
  fixture,
  issue,
  nativeSkip
} = require('./helpers/stream-connect-token-fixture.cjs');

// The consumption key covers token[37..1085): nonce (24) + sealed private data (1024).
// Offsets outside it are not authenticated by the AEAD and must not change the identity.
for (const offset of [21, 1085, 1164, 2047]) {
  test(
    `a one-bit change at unauthenticated offset ${offset} is rejected as spent`,
    { skip: nativeSkip },
    async (t) => {
      const { connect, results } = fixture(t);
      const token = issue();
      const first = connect(async (context) => {
        assert.ok(context.connectTokens.tryVerify(token, clientId));
        await context.actors.bindOrGet(actor('committed'));
      });
      await first.dispatch();
      assert.deepEqual(first.errors, []);

      const altered = Uint8Array.from(token);
      altered[offset] ^= 1;
      const second = connect(async (context) => {
        assert.equal(context.connectTokens.tryVerify(altered, clientId), undefined);
      });
      await second.dispatch();
      assert.deepEqual(second.errors, []);
      assert.deepEqual(results, ['accepted', 'spent']);
    }
  );
}

test(
  'a one-bit change at authenticated offset 61 is rejected as invalid_or_expired',
  { skip: nativeSkip },
  async (t) => {
    const { connect, results } = fixture(t);
    const token = issue();
    const first = connect(async (context) => {
      assert.ok(context.connectTokens.tryVerify(token, clientId));
      await context.actors.bindOrGet(actor('committed'));
    });
    await first.dispatch();
    assert.deepEqual(first.errors, []);

    const altered = Uint8Array.from(token);
    altered[61] ^= 1;
    const second = connect(async (context) => {
      assert.equal(context.connectTokens.tryVerify(altered, clientId), undefined);
    });
    await second.dispatch();
    assert.deepEqual(second.errors, []);
    assert.deepEqual(results, ['accepted', 'invalid_or_expired']);
  }
);
