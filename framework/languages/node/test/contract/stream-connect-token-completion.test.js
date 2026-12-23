const assert = require('node:assert/strict');
const { test } = require('node:test');
const deferred = require('./helpers/deferred.cjs');
const {
  actor,
  clientId,
  fixture,
  issue,
  nativeSkip
} = require('./helpers/stream-connect-token-fixture.cjs');

test(
  'bind and handler success commit after reply submission, with concurrent attempts excluded',
  { skip: nativeSkip },
  async (t) => {
    const { connect, results } = fixture(t);
    const token = issue();
    const continued = deferred();
    const replySubmitted = deferred();
    const owner = connect(async (context) => {
      assert.ok(context.connectTokens.tryVerify(token, clientId));
      await context.actors.bindOrGet(actor('committed'));
      await context.client.reply({ accepted: true }).submit();
      await continued.promise;
    });
    const ownerDone = owner.dispatch({ release: replySubmitted.resolve });
    try {
      await Promise.race([replySubmitted.promise, ownerDone]);
      assert.equal(owner.replies.length, 1);
      assert.equal(owner.context.connectTokens.tryVerify(issue(), clientId), undefined);
      const concurrent = connect(async (context) => {
        assert.equal(context.connectTokens.tryVerify(token, clientId), undefined);
      });
      await concurrent.dispatch();
      assert.deepEqual(concurrent.errors, []);
      assert.deepEqual(results, ['accepted', 'spent']);
    } finally {
      continued.resolve();
      await ownerDone;
    }
    assert.deepEqual(owner.errors, []);
    const later = connect(async (context) => {
      assert.equal(context.connectTokens.tryVerify(token, clientId), undefined);
    });
    await later.dispatch();
    assert.deepEqual(later.errors, []);
    assert.deepEqual(results, ['accepted', 'spent', 'spent']);
  }
);

for (const ending of [
  'rejection',
  'exception',
  'exception after reply',
  'cancellation',
  'bind failure',
  'disconnect'
]) {
  test(
    `${ending} releases a reservation and allows the same token on another session`,
    { skip: nativeSkip },
    async (t) => {
      const { connect, results } = fixture(t);
      const token = issue();
      const held = deferred();
      const resume = deferred();
      const first = connect(
        async (context) => {
          assert.ok(context.connectTokens.tryVerify(token, clientId));
          if (ending === 'rejection') return;
          if (ending === 'cancellation') {
            await context.actors.bind(actor('cancelled'), AbortSignal.abort());
            return;
          }
          await context.actors.bind(actor('first'));
          if (ending === 'exception') throw new Error('handler failed');
          if (ending === 'exception after reply') {
            await context.client.reply({ accepted: true }).submit();
            throw new Error('handler failed after reply');
          }
          held.resolve();
          await resume.promise;
        },
        {
          async bindActor() {
            if (ending === 'bind failure') throw new Error('binding failed');
          }
        }
      );
      const done = first.dispatch();
      try {
        if (ending === 'disconnect') {
          await Promise.race([held.promise, done]);
          assert.deepEqual(first.errors, []);
          first.runtime.enqueueDisconnected();
          assert.equal(first.context.connectTokens.tryVerify(token, clientId), undefined);
        } else {
          await done;
          if (ending === 'rejection') assert.deepEqual(first.errors, []);
          if (ending === 'exception') assert.match(first.errors[0].message, /handler failed/);
          if (ending === 'exception after reply')
            assert.match(first.errors[0].message, /handler failed after reply/);
          if (ending === 'cancellation') assert.equal(first.errors[0].name, 'AbortError');
          if (ending === 'bind failure') assert.match(first.errors[0].message, /binding failed/);
        }
        const retry = connect(async (context) => {
          assert.ok(context.connectTokens.tryVerify(token, clientId));
          await context.actors.bind(actor('retry'));
        });
        await retry.dispatch();
        assert.deepEqual(retry.errors, []);
        assert.ok(retry.context.actors.find('retry'));
        assert.deepEqual(results, ['accepted', 'accepted']);
        await first.context.client.send({}).packetName('Push').unreliable(1).submit();
        assert.deepEqual(first.pushedChannels, []);
      } finally {
        resume.resolve();
        await done;
      }
    }
  );
}

// UDP carries the unreliable fields in the Core prefix; TLS and WSS carry them in a kind 6 header.
for (const [localAddr, unreliable] of [
  ['udp://local', { channel: 7, bindingGeneration: 0 }],
  ['tls://local', { channel: 7, bindingGeneration: 0, fromUnreliableKind: true }]
]) {
  for (const enabled of [true, false]) {
    test(
      `${localAddr}: unreliable messages before bind are ${enabled ? 'dropped' : 'delivered without verification'}`,
      { skip: enabled ? nativeSkip : false },
      async (t) => {
        const { connect, drops } = fixture(t, { enabled });
        const token = enabled ? issue() : undefined;
        const received = [];
        const push = (context, channel) =>
          context.client.send({}).packetName('Push').unreliable(channel).submit();
        const peer = connect(
          async (context, { packetName }) => {
            received.push(packetName);
            if (packetName !== 'Join') return;
            await push(context, 1);
            if (enabled) assert.ok(context.connectTokens.tryVerify(token, clientId));
            await context.actors.bind(actor('unreliable'));
            await push(context, 2);
          },
          { localAddr }
        );
        await peer.dispatch({ name: 'Early', request: false, unreliable });
        await peer.dispatch({ name: 'Reliable', request: false });
        await peer.dispatch();
        await peer.dispatch({ name: 'Late', request: false, unreliable });
        assert.deepEqual(peer.errors, []);
        assert.deepEqual(
          received,
          enabled ? ['Reliable', 'Join', 'Late'] : ['Early', 'Reliable', 'Join', 'Late']
        );
        assert.deepEqual(peer.pushedChannels, enabled ? [2] : [1, 2]);
        assert.deepEqual(drops, enabled ? ['stale_binding', 'stale_binding'] : []);

        // The connection stays authenticated after its Actor is unbound.
        await peer.context.cleanupBindings();
        assert.equal(peer.context.actors.find('unreliable'), undefined);
        await push(peer.context, 3);
        assert.equal(peer.pushedChannels.at(-1), 3);
      }
    );
  }
}
