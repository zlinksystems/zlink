const assert = require('node:assert/strict');
const test = require('node:test');
const { Message } = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  DefaultZLinkActorContext
} = require('../../packages/framework/dist/runtime/actors/actor-context');
const {
  ZLinkActorRuntimeState
} = require('../../packages/framework/dist/runtime/actors/actor-runtime-state');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const {
  encodeStreamHeader,
  ZLinkStreamCodec,
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind
} = require('../../packages/framework/dist/runtime/streams/protocol');

function gate() {
  let open;
  const promise = new Promise((resolve) => {
    open = resolve;
  });
  return { promise, open };
}

async function fixture(t, kind, hooks = {}) {
  const events = [];
  const completed = gate();
  const entry = kind === 'Entry';
  const actorRef = { actorId: 'alice', generation: 1n, nodeRid: 'node-a' };
  const state = new ZLinkActorRuntimeState(actorRef.actorId);
  state.rememberMeshName('game');
  state.setNativeActorRef(actorRef);
  if (!entry) state.setJoinedSpot('source', undefined, 1n, 1n);

  class Player {
    actorId = actorRef.actorId;

    async onJoinCompleted(result) {
      await hooks.completing?.();
      events.push(`completion:${result.status}`);
      completed.open(result);
    }
  }
  const actor = new Player();
  class Source {}
  class Target {
    onActorJoin() {
      events.push('join');
      return { accepted: true };
    }
    onJoinedActor() {
      events.push('joined');
    }
  }
  class Move {
    async handle() {
      actor.context.joinSpot('target').defer();
      events.push('defer');
      await hooks.registered?.(actor);
      events.push('return');
      return 'moving';
    }
  }
  class Visit {
    async handle() {
      const reply = await move();
      events.push(`received:${reply}`);
      return reply;
    }
  }
  class Ping {
    async handle() {
      events.push('actor:start');
      await hooks.running?.();
      events.push('actor:end');
    }
  }

  const detachedTaskRunner = new ZLinkRuntimeTaskRunner(
    new ZLinkRuntimeTaskErrorSink(),
    new AbortController().signal
  );
  const resolveActor = (id) => (id === actorRef.actorId ? actor : undefined);
  const packet = { handlerType: Move, packetName: 'Move' };
  const ping = { actorType: Player, handlerType: Ping, packetName: 'Ping' };
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner,
    spotFactories: [Source, Target],
    userSpotExecutionMode: () =>
      kind === 'PerActor'
        ? framework.ZLinkUserSpotExecutionMode.PerActor
        : framework.ZLinkUserSpotExecutionMode.SpotWide,
    actorResolver: resolveActor,
    spotPacketHandlers: [
      { spotType: Source, ...packet },
      { spotType: Target, handlerType: Visit, packetName: 'Visit' }
    ],
    spotActorSendHandlers: [{ spotType: Source, ...ping }]
  });
  const coordinator = new framework.ZLinkActorNativeJoinCoordinator({
    node: {
      status: () => ({ routingId: actorRef.nodeRid, lifecycleGeneration: 1n }),
      actorLookup: () => ({ actor: actorRef, spotId: 'source', membershipEpoch: 1n }),
      restoreActorAuthority: () => actorRef
    },
    spotRouteResolver: {
      async resolve(spotId) {
        events.push('lookup');
        return {
          routerChannelId: 'game',
          targetNodeRid: actorRef.nodeRid,
          spotId,
          spotKind: framework.ZLinkSpotKind.User,
          targetSpotGeneration: 1n
        };
      }
    },
    localSpotJoin: (...args) => manager.admitActorJoin(...args)
  });
  actor.context = new DefaultZLinkActorContext(
    state,
    coordinator,
    undefined,
    undefined,
    () => 'game'
  );
  state.getOrStartCreation('player', false, async () => ({ status: 'created', actor }));
  state.bindActor(actor, actor.context);

  let activation;
  t.after(async () => {
    await activation?.dispose();
    await manager.drainForShutdown('game');
  });
  await manager.getOrCreate('game', Target, 'target');
  if (entry) {
    activation = new framework.ZLinkEntrySpotActivation({
      detachedTaskRunner,
      entrySpotType: Source,
      nativeSpot: {
        routingId: 'source',
        async dispose() {}
      },
      nodeRid: actorRef.nodeRid,
      spotNodeName: 'game',
      entryActorRuntime: { resolveActor },
      packetHandlers: [{ entrySpotType: Source, ...packet }],
      actorSendHandlers: [{ entrySpotType: Source, ...ping }]
    });
    await activation.create();
    await activation.configure();
    await activation.initialize();
  } else {
    await manager.getOrCreate('game', Source, 'source');
  }

  const channel = { channelName: 'game' };
  function move() {
    return entry
      ? activation.dispatchPacket('Move', {}, channel, true)
      : manager.dispatchRoutedSpotRequest('source', 'Move', {}, channel);
  }

  async function send() {
    const parts = [
      Message.from(
        Buffer.from(
          encodeStreamHeader({
            kind: ZLinkStreamMessageKind.Send,
            codec: ZLinkStreamCodec.Json,
            flags: ZLinkStreamHeaderFlags.None,
            name: 'Ping',
            metadata: new Map()
          })
        )
      ),
      Message.from('{}')
    ];
    try {
      const { actorId } = actorRef;
      if (entry) {
        await activation.dispatchActorPacket({
          origin: 'local',
          actorId,
          parts,
          returnResponse: false
        });
      } else {
        await manager.dispatchRoutedActorPacket('local', 'source', actorId, parts);
      }
    } finally {
      for (const part of parts) part.close();
    }
  }

  return {
    events,
    state,
    move,
    send,
    visit: () => manager.dispatchRoutedSpotRequest('target', 'Visit', {}, channel),
    entryRequest: (encode, reply) =>
      activation.dispatchPacketEncoded('Move', () => ({}), channel, true, encode, reply),
    completed: completed.promise
  };
}

for (const kind of ['Entry', 'PerActor']) {
  test(`${kind} reserves the Actor FIFO before the Spot handler awaits`, async (t) => {
    const registered = gate();
    const finishHandler = gate();
    const completing = gate();
    const finishCompletion = gate();
    const f = await fixture(t, kind, {
      registered() {
        registered.open();
        return finishHandler.promise;
      },
      completing() {
        completing.open();
        return finishCompletion.promise;
      }
    });
    const reply = f.move();
    await registered.promise;
    const message = f.send();
    finishHandler.open();
    try {
      assert.equal(await reply, 'moving');
      await completing.promise;
      assert.deepEqual(f.events, ['defer', 'return', 'lookup', 'join', 'joined']);
    } finally {
      finishCompletion.open();
    }
    await message;
    assert.deepEqual(f.events.slice(-3), ['completion:accepted', 'actor:start', 'actor:end']);
    assert.equal(f.state.hasPendingMembershipTransition, false);
  });

  test(`${kind} replies while the earlier Actor handler still owns the FIFO`, async (t) => {
    const running = gate();
    const finish = gate();
    const f = await fixture(t, kind, {
      running() {
        running.open();
        return finish.promise;
      }
    });
    const message = f.send();
    await running.promise;
    try {
      assert.equal(await f.move(), 'moving');
      assert.deepEqual(f.events, ['actor:start', 'defer', 'return']);
    } finally {
      finish.open();
    }
    await message;
    assert.equal((await f.completed).status, 'accepted');
    assert.deepEqual(f.events.slice(3), [
      'actor:end',
      'lookup',
      'join',
      'joined',
      'completion:accepted'
    ]);
  });

  test(`${kind} rejects requests to its own Join barrier before route resolution`, async (t) => {
    let resolutions = 0;
    const client = new framework.DefaultZLinkActorClient({
      defaultRequestTimeoutMs: 1000,
      locationResolver() {
        resolutions++;
        throw new Error('request reached routing');
      }
    });
    const f = await fixture(t, kind, {
      async registered(actor) {
        await Promise.resolve();
        for (const terminal of ['submit', 'yield']) {
          const call = client.requestToActor(actor.context.actorId, {});
          assert.throws(
            () => call[terminal](),
            (error) => error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
          );
        }
      }
    });
    await f.move();
    assert.equal((await f.completed).status, 'accepted');
    assert.equal(resolutions, 0);
  });

  test(`${kind} handler failure releases the queued Actor and the Join claim`, async (t) => {
    const registered = gate();
    const fail = gate();
    const f = await fixture(t, kind, {
      async registered() {
        registered.open();
        await fail.promise;
        throw new Error('handler failed');
      }
    });
    const reply = f.move();
    await registered.promise;
    const message = f.send();
    fail.open();
    await assert.rejects(reply, /handler failed/);
    await message;
    assert.deepEqual(f.events, ['defer', 'actor:start', 'actor:end']);
    assert.equal(f.state.hasPendingMembershipTransition, false);
  });
}

test('Entry reply encoding failure releases the Actor FIFO without starting Join', async (t) => {
  const f = await fixture(t, 'Entry');
  await assert.rejects(
    f.entryRequest(
      () => {
        f.events.push('encode');
        throw new Error('encoding failed');
      },
      assert.fail
    ),
    /encoding failed/
  );
  await f.send();
  assert.deepEqual(f.events, ['defer', 'return', 'encode', 'actor:start', 'actor:end']);
  assert.equal(f.state.hasPendingMembershipTransition, false);
});

test('Entry completes Join after a single failed reply submission', async (t) => {
  const f = await fixture(t, 'Entry');
  await assert.rejects(
    f.entryRequest(
      (value) => {
        f.events.push('encode');
        return JSON.stringify(value);
      },
      (encoded) => {
        f.events.push(`reply:${encoded}`);
        throw new Error('transport failed');
      }
    ),
    /transport failed/
  );
  await f.completed;
  assert.deepEqual(f.events, [
    'defer',
    'return',
    'encode',
    'reply:"moving"',
    'lookup',
    'join',
    'joined',
    'completion:accepted'
  ]);
});

for (const kind of ['Entry', 'PerActor', 'SpotWide']) {
  test(`${kind} replies to the requesting target Spot before its Join callback`, async (t) => {
    const f = await fixture(t, kind);
    assert.equal(await f.visit(), 'moving');
    assert.equal((await f.completed).status, 'accepted');
    assert.deepEqual(
      f.events.filter((event) => event !== 'lookup'),
      ['defer', 'return', 'received:moving', 'join', 'joined', 'completion:accepted']
    );
  });
}
