const assert = require('node:assert/strict');
const { test } = require('node:test');
const telemetry = require('./helpers/telemetry-log-capture');
const {
  actor,
  applicationData,
  clientId,
  fixture,
  issue,
  nativeSkip,
  settings
} = require('./helpers/stream-connect-token-fixture.cjs');

test('the unconfigured session provides a verifier that always returns undefined', async (t) => {
  const { connect } = fixture(t, { enabled: false });
  let claims;
  const session = connect(async (context) => {
    claims = context.connectTokens.tryVerify(Buffer.alloc(2048), clientId);
    await context.actors.bind(actor('disabled'));
  });
  await session.dispatch();
  assert.deepEqual(session.errors, []);
  assert.equal(claims, undefined);
  assert.ok(session.context.actors.find('disabled'));
});

test(
  'validates the current and previous key, with uint64 claims and one reservation per session',
  { skip: nativeSkip },
  async (t) => {
    const { connect, results } = fixture(t);
    const current = issue();
    const previous = issue({ key: settings.previousKey });
    let claims, repeated, previousClaims;
    const session = connect(async (context) => {
      claims = context.connectTokens.tryVerify(current, clientId);
      repeated = context.connectTokens.tryVerify(previous, clientId);
    });
    await session.dispatch();
    const replacement = connect(async (context) => {
      previousClaims = context.connectTokens.tryVerify(previous, clientId);
    });
    await replacement.dispatch();
    assert.deepEqual(session.errors, []);
    assert.deepEqual(replacement.errors, []);
    assert.equal(claims.clientId, clientId);
    assert.equal(claims.spotAddress, settings.spotAddress);
    assert.ok(claims.issuedAt instanceof Date);
    assert.deepEqual(Buffer.from(claims.applicationData), applicationData);
    assert.equal(previousClaims.clientId, clientId);
    assert.equal(repeated, undefined);
    assert.deepEqual(results, ['accepted', 'spent', 'accepted']);
  }
);

// Core issuer accepts 1–60 seconds (core/connect-token/include/zlink_udp_issuer.h:30,45–48;
// core/doc/spec/core/socket/08-stream.ko.md:142–145 identifies the owning UDP spec).
test(
  'issues a token at 60 seconds and rejects an issuance request at 61 seconds',
  {
    skip: nativeSkip
  },
  () => {
    assert.equal(issue({ lifetime: 60 }).length, 2048);
    assert.throws(() => issue({ lifetime: 61 }), { code: 'ERR_UDP_ISSUE_INVALID_ARGUMENT' });
  }
);

for (const [name, options, inputId, result] of [
  ['wrong key', { key: Buffer.alloc(32, 100) }, clientId, 'invalid_or_expired'],
  ['wrong protocol', { protocol: 21n }, clientId, 'invalid_or_expired'],
  ['another client ID', {}, 7n, 'wrong_client'],
  ['another Spot address', { address: '127.0.0.1:34601' }, clientId, 'wrong_server'],
  ['expired token', { lifetime: 1 }, clientId, 'invalid_or_expired'],
  // The issuer caps lifetime at 60 s; issuing 2 s in the past gives an observed lifetime of 62 s.
  [
    'overlong lifetime',
    { lifetime: 60, issuedAt: BigInt(Math.floor(Date.now() / 1000) - 2) },
    clientId,
    'invalid_or_expired'
  ],
  [
    'issue time before startup allowance',
    { issuedAt: BigInt(Math.floor(Date.now() / 1000) - 10) },
    clientId,
    'invalid_or_expired'
  ]
]) {
  test(
    `rejects ${name} as ${result} with the same client error`,
    { skip: nativeSkip },
    async (t) => {
      const { connect, results } = fixture(t);
      const token = issue(options);
      if (name === 'expired token') {
        t.mock.timers.enable({ apis: ['Date'], now: Date.now() + 2000 });
      }
      let claims;
      const session = connect(async (context) => {
        claims = context.connectTokens.tryVerify(token, inputId);
        await context.actors.bind(actor('rejected'));
      });
      await session.dispatch();
      assert.equal(claims, undefined);
      assert.deepEqual(results, [result]);
      assert.equal(session.errors[0].message, 'Authentication failed.');
      assert.equal(session.context.actors.find('rejected'), undefined);
      assert.equal(session.replies.length, 1);
      const reply = session.replies[0].payload.toString();
      assert.match(reply, /Authentication failed\./);
      assert.doesNotMatch(reply, /invalid_or_expired|wrong_client|wrong_server|spent/);
      const diagnostic = telemetry.records.find(
        (record) =>
          record.eventId === 'zlink.stream.connect_token.validation' && record.result === result
      );
      assert.ok(diagnostic);
      assert.deepEqual(Object.keys(diagnostic).sort(), [
        'eventId',
        'nodeName',
        'result',
        'severityNumber',
        'severityText'
      ]);
    }
  );
}

test(
  'verification requires an active authentication request on the owning dispatch',
  { skip: nativeSkip },
  async (t) => {
    const { connect, results } = fixture(t);
    const token = issue();
    const claims = [];
    const session = connect(async (context) => {
      claims.push(context.connectTokens.tryVerify(token, clientId));
    });
    claims.push(session.context.connectTokens.tryVerify(token, clientId));
    await session.dispatch({ name: 'Other' });
    await session.dispatch({ request: false });
    await session.dispatch();
    claims.push(session.context.connectTokens.tryVerify(token, clientId));
    assert.deepEqual(session.errors, []);
    assert.deepEqual(claims.map(Boolean), [false, false, false, true, false]);
    assert.deepEqual(results, ['accepted']);
  }
);
