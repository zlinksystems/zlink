const assert = require('node:assert/strict');
const { test } = require('node:test');
const { ZLinkStreamMessageKind } = require('../../packages/framework/dist/internal');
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
          // The connection's cleanup undoes the bind before it frees the token.
          await first.context.cleanupBindings();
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
        assert.equal(first.context.actors.find('first'), undefined);
      } finally {
        resume.resolve();
        await done;
      }
    }
  );
}

for (const failedFirst of [true, false]) {
  test(
    `a caught bind failure ${failedFirst ? 'before' : 'after'} a successful bind keeps the authentication`,
    { skip: nativeSkip },
    async (t) => {
      const { connect, results } = fixture(t);
      const token = issue();
      let refuse = false;
      const peer = connect(
        async (context) => {
          assert.ok(context.connectTokens.tryVerify(token, clientId));
          if (!failedFirst) await context.actors.bind(actor('kept'));
          refuse = true;
          await assert.rejects(context.actors.bind(actor('refused')), /binding failed/);
          refuse = false;
          if (failedFirst) await context.actors.bind(actor('kept'));
        },
        {
          async bindActor() {
            if (refuse) throw new Error('binding failed');
          }
        }
      );
      await peer.dispatch();
      assert.deepEqual(peer.errors, []);
      assert.ok(peer.context.actors.find('kept'));
      assert.equal(peer.context.actors.find('refused'), undefined);
      const later = connect(async (context) => {
        assert.equal(context.connectTokens.tryVerify(token, clientId), undefined);
      });
      await later.dispatch();
      assert.deepEqual(later.errors, []);
      assert.deepEqual(results, ['accepted', 'spent']);
    }
  );
}

// The relay ends when the Actor has the request, before the Actor answers it.
test(
  'an Error reply of the Actor to the relayed request does not reject the authentication',
  { skip: nativeSkip },
  async (t) => {
    const { connect, bindingRuntime, relayedReplies } = fixture(t, {
      actorRequest: async () => {
        throw new Error('Actor rejected the login');
      }
    });
    const token = issue();
    const peer = connect(async (context, dispatch, payload) => {
      assert.ok(context.connectTokens.tryVerify(token, clientId));
      const player = await context.actors.bind(actor('player'));
      await player.relay(dispatch, payload);
    });
    await peer.dispatch();
    await Promise.all(relayedReplies);
    assert.deepEqual(peer.errors, []);
    assert.deepEqual(
      peer.replies.map(({ header }) => header.kind),
      [ZLinkStreamMessageKind.Error]
    );
    await pushFrom(bindingRuntime, 'player');
    assert.deepEqual(peer.actorPushes, ['reliable', 'unreliable']);
    const later = connect(async (context) => {
      assert.equal(context.connectTokens.tryVerify(token, clientId), undefined);
    });
    await later.dispatch();
    assert.deepEqual(later.errors, []);
  }
);

test(
  'an unreliable Actor push before its bind is recorded is dropped',
  { skip: nativeSkip },
  async (t) => {
    const { connect, bindingRuntime, drops } = fixture(t, {
      onBindingPublished: () => pushFrom(bindingRuntime, 'early')
    });
    const peer = connect(async (context) => {
      assert.ok(context.connectTokens.tryVerify(issue(), clientId));
      await context.actors.bind(actor('early'));
    });
    await peer.dispatch();
    assert.deepEqual(peer.errors, []);
    assert.deepEqual(peer.actorPushes, ['reliable']);
    assert.deepEqual(drops, ['stale_binding']);
    await pushFrom(bindingRuntime, 'early');
    assert.deepEqual(peer.actorPushes, ['reliable', 'reliable', 'unreliable']);
    assert.deepEqual(drops, ['stale_binding']);
  }
);

async function pushFrom(bindingRuntime, actorId) {
  for (const channel of [undefined, 9]) {
    // An Actor without a bound session rejects the push.
    await bindingRuntime
      .submitLocalBoundSession(actorId, {}, 'ActorPush', new Map(), undefined, channel)
      .catch(() => undefined);
  }
}

for (const takenOver of [false, true]) {
  test(
    `a handler failure undoes its bind ${takenOver ? 'but not that of another connection' : 'and the same token binds again'}`,
    { skip: nativeSkip },
    async (t) => {
      const { connect, bindingRuntime } = fixture(t);
      const token = issue();
      const bound = deferred();
      const resume = deferred();
      let fail = true;
      const first = connect(async (context) => {
        assert.ok(context.connectTokens.tryVerify(token, clientId));
        await context.actors.bind(actor('shared'));
        if (!fail) return;
        bound.resolve();
        await resume.promise;
        throw new Error('handler failed');
      });
      const failing = first.dispatch();
      await Promise.race([bound.promise, failing]);
      const second = connect(async (context) => {
        assert.ok(context.connectTokens.tryVerify(issue(), clientId));
        await context.actors.bind(actor('shared'));
      });
      if (takenOver) await second.dispatch();
      resume.resolve();
      await failing;
      assert.match(first.errors[0].message, /handler failed/);
      assert.equal(first.context.actors.find('shared'), undefined);
      await pushFrom(bindingRuntime, 'shared');
      assert.equal(first.actorPushes.length, 0);
      if (takenOver) {
        assert.deepEqual(second.errors, []);
        assert.deepEqual(second.actorPushes, ['reliable', 'unreliable']);
        return;
      }
      fail = false;
      await first.dispatch();
      assert.equal(first.errors.length, 1);
      await pushFrom(bindingRuntime, 'shared');
      assert.deepEqual(first.actorPushes, ['reliable', 'unreliable']);
    }
  );
}

test(
  'a bind that finishes after its authentication failed is undone before the next bind',
  { skip: nativeSkip },
  async (t) => {
    const { connect } = fixture(t);
    const token = issue();
    const nativeBind = deferred();
    let late;
    let nativeBinds = 0;
    const peer = connect(
      async (context) => {
        assert.ok(context.connectTokens.tryVerify(token, clientId));
        const bind = context.actors.bind(actor('late'));
        if (late === undefined) {
          late = bind;
          late.catch(() => undefined);
          throw new Error('handler failed during its bind');
        }
        await bind;
      },
      { bindActor: () => (nativeBinds++ === 0 ? nativeBind.promise : Promise.resolve()) }
    );
    await peer.dispatch();
    assert.match(peer.errors[0].message, /during its bind/);
    // The retry waits behind the late bind of the same Actor.
    const retry = peer.dispatch();
    nativeBind.resolve();
    await assert.rejects(late, /Authentication failed/);
    await retry;
    assert.equal(peer.errors.length, 1);
    assert.ok(peer.context.actors.find('late'));
    assert.equal(nativeBinds, 2);
  }
);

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
