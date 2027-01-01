const deferred = require('./helpers/deferred.cjs');
const { goldenPath } = require('../../scripts/wire-paths');
const { createRelayHost } = require('./fixtures/relay-host');
const framework = require('../../packages/framework/dist/internal');
const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/runtime/spots');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const assert = require('node:assert/strict');
const test = require('node:test');
const telemetry = require('./helpers/telemetry-log-capture');
const {
  ZLinkSpotActorPacketDispatch
} = require('../../packages/framework/dist/runtime/spots/spot-actor-packet-dispatch');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const protocol = require('../../packages/framework/dist/runtime/streams/protocol');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist/contracts');

test('malformed disconnect is dropped with ProtocolError diagnostics', async () => {
  let callbacks = 0;
  const errors = [];
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: {},
    spotId: () => 'spot',
    registry: {},
    resolveActor: () => ({ context: { actorId: 'actor' } }),
    onDisconnectActor: async () => {
      callbacks++;
    },
    dispatchErrors: {
      flow: { flowCreationEnabled: () => false, enabled: () => false, begin: () => undefined },
      captureEnabled: () => true,
      report: (event) => errors.push(event)
    }
  });
  const header = protocol.encodeStreamHeader({
    kind: protocol.ZLinkStreamMessageKind.Send,
    codec: protocol.ZLinkStreamCodec.Raw,
    flags: protocol.ZLinkStreamHeaderFlags.None,
    name: 'zlink.framework.actor.session_disconnected',
    metadata: new Map()
  });
  await dispatch.dispatch(undefined, 'remote', 'actor', [
    new ZLinkBufferMessage(header),
    new ZLinkBufferMessage(Buffer.alloc(0))
  ]);
  assert.equal(callbacks, 0);
  assert.equal(errors.length, 1);
  assert.equal(errors[0].error.kind, ZLinkFrameworkErrorKind.ProtocolError);
  assert.equal(errors[0].severity, 'warning');
});

const fs = require('node:fs');
const wire = require('../../packages/framework/dist/runtime/actors/session-disconnected-wire');
const {
  decodeRoutingId,
  encodeRoutingIdStorageHex
} = require('../../packages/framework/dist/runtime/routing-id');
const {
  DefaultZLinkActorContext
} = require('../../packages/framework/dist/runtime/actors/actor-context');
const {
  ZLinkActorRuntimeState
} = require('../../packages/framework/dist/runtime/actors/actor-runtime-state');
const fixtures = JSON.parse(
  fs.readFileSync(
    goldenPath('session-disconnected-v1.json'),
    'utf8'
  )
);

for (const transport of ['mesh', 'no-bind', 'expired-source']) {
  for (const scenario of ['current', 'stale', 'wrong-owner-generation', 'malformed', 'followed', 'callback-error']) {
    test(`native disconnect terminal wire body (${transport}): ${scenario}`, async (t) => {
      const framework = require('../../packages/framework/dist/internal');
      const {
        SubmitResult
      } = require('../../packages/framework/dist/runtime/backend/runtime-values');
      const {
        ZLinkRuntimeTaskRunner,
        ZLinkRuntimeTaskErrorSink
      } = require('../../packages/framework/dist/runtime/execution');
      const state = new ZLinkActorRuntimeState('actor');
      state.installBoundSessionBinding({
        routerChannelId: 'route',
        targetNodeRid: 'node-a',
        spotId: 'entry',
        sessionNodeRid: 'node-a',
        sessionRid: 'session',
        sessionOwnerNodeGeneration: scenario === 'wrong-owner-generation' ? 3n : 2n,
        sessionOwnerId: 'owner',
        sessionOwnerLeaseGeneration: 1n,
        bindingGeneration: scenario === 'stale' ? 8n : 7n
      });
      let callbacks = 0;
      let forwarded = 0;
      const dispatch = new ZLinkSpotActorPacketDispatch({
        spot: {},
        spotId: () => 'entry',
        registry: {},
        resolveActor: () => ({ context: new DefaultZLinkActorContext(state) }),
        membership: scenario === 'followed' ? {
          resolveOwner: () => ({ nativeActorRef: { actorId: 'actor', generation: 1n, nodeRid: 'node-a' }, meshName: 'mesh', spotId: 'target' }),
          dispatchToOwner: async () => {
            forwarded++;
            return framework.ZLinkMessage.fromEncoded(framework.ZLinkEncodedPayload.fromOwned(Buffer.alloc(0)));
          }
        } : undefined,
        onDisconnectActor: async () => {
          callbacks++;
          if (scenario === 'callback-error') throw new Error('disconnect callback failed');
        }
      });
      const manager = new framework.DefaultZLinkSpotManager({
        spotFactories: [],
        detachedTaskRunner: new ZLinkRuntimeTaskRunner(
          new ZLinkRuntimeTaskErrorSink(),
          new AbortController().signal
        ),
        dispatchEntryActorDelivery: (delivery) => dispatch.dispatchDelivery(undefined, delivery)
      });
      const parts = [
        new ZLinkBufferMessage(
          protocol.encodeStreamHeader({
            kind: protocol.ZLinkStreamMessageKind.Request,
            codec: protocol.ZLinkStreamCodec.Raw,
            flags: protocol.ZLinkStreamHeaderFlags.HasRequestSeq,
            requestSeq: 7n,
            name: 'zlink.framework.actor.session_disconnected',
            metadata: new Map()
          })
        ),
        new ZLinkBufferMessage(
          scenario === 'malformed' ? Buffer.alloc(0) : Buffer.from(fixtures.canonical[0].hex, 'hex')
        )
      ];
      const replies = [];
      try {
        if (transport === 'no-bind') {
          const {
            ZLinkSpotActorPacketDrain
          } = require('../../packages/framework/dist/runtime/spots/spot-actor-packet-drain');
          const drain = new ZLinkSpotActorPacketDrain({
            actorPacketHandler: (delivery) => dispatch.dispatchDelivery(undefined, delivery),
            waitIdle: async () => undefined,
            replyActorNoBind: (_info, reply) => {
              const frame = protocol.decodeStreamFrame(reply[0].data());
              replies.push([Buffer.from(frame.header), Buffer.from(frame.payload)]);
              for (const part of reply) part.close();
            }
          });
          const received = parts.map((message, index) => ({
            info: {
              actor: { nodeRid: 'actor-node', actorId: 'actor', generation: 1n },
              sourceNodeRid: 'node-a',
              sourceSessionRid: 'session',
              requestId: 7n,
              flags: 1
            },
            message,
            more: index === 0
          }));
          await drain.drain({ recvActorPart: () => received.shift() ?? null });
          drain.dispose();
        } else {
          if (transport === 'expired-source') {
            const admitted = await admitWithoutDescriptor(t, parts);
            for (const part of parts) part.close();
            parts.splice(0, parts.length, ...admitted);
          }
          await manager.dispatchMeshActor(
            'remote',
            'actors',
            {
              spotId: null,
              actor: { nodeRid: 'actor-node', actorId: 'actor', generation: 1n }
            },
            {
              kind: framework.ReceiveKind.ActorRequest,
              sourceBindingGeneration: 0n,
              parts,
              reply: (reply) => {
                replies.push(reply.map((part) => Buffer.from(part)));
                return SubmitResult.Ok;
              }
            }
          );
        }
        assert.equal(callbacks, ['current', 'callback-error'].includes(scenario) ? 1 : 0);
        assert.equal(forwarded, scenario === 'followed' ? 1 : 0);
        assert.equal(new DefaultZLinkActorContext(state).currentSessionBinding === undefined, callbacks === 1);
        assert.equal(replies.length, 1);
        const [header, body] = transport !== 'no-bind'
          ? (() => {
            assert.equal(replies[0].length, 1);
            const frame = protocol.decodeStreamFrame(replies[0][0]);
            return [frame.header, Buffer.from(frame.payload)];
          })()
          : replies[0];
        if (scenario === 'callback-error')
          assert.deepEqual(JSON.parse(body.toString()), {
            code: 'internal_failure',
            message: 'The request failed.'
          });
        else assert.equal(body.length, 0, body.toString());
        assert.equal(
          protocol.decodeStreamHeader(header).kind,
          scenario === 'callback-error'
            ? protocol.ZLinkStreamMessageKind.Error
            : protocol.ZLinkStreamMessageKind.Response
        );
      } finally {
        for (const part of parts) part.close();
      }
    });
  }
}

for (const vector of fixtures.canonical) {
  test(`disconnect shared golden ${vector.name}`, () => {
    const rid = decodeRoutingId(vector.sessionOwnerNodeRidHex, vector.sessionOwnerNodeRidHex);
    const bytes = wire.encodeSessionDisconnected(
      rid,
      BigInt(vector.sessionOwnerNodeGeneration),
      BigInt(vector.bindingGeneration)
    );
    assert.equal(bytes.toString('hex'), vector.hex);
    const decoded = wire.decodeSessionDisconnected(Buffer.from(vector.hex, 'hex'));
    assert.equal(
      encodeRoutingIdStorageHex(decoded.sessionOwnerNodeRid),
      vector.sessionOwnerNodeRidHex
    );
    assert.equal(decoded.sessionOwnerNodeGeneration.toString(), vector.sessionOwnerNodeGeneration);
    assert.equal(decoded.bindingGeneration.toString(), vector.bindingGeneration);
  });
}
for (const vector of fixtures.rejected) {
  test(`disconnect rejects ${vector.name}`, () => {
    assert.equal(wire.decodeSessionDisconnected(Buffer.from(vector.hex, 'hex')), undefined);
  });
}

for (const [name, node, ownerGeneration, bindingGeneration, expected] of [
  ['same binding through Message Follow node', 'node-a', 2n, 7n, 1],
  ['other Session owner RID', 'node-b', 2n, 7n, 0],
  ['other Session owner lifecycle', 'node-a', 3n, 7n, 0],
  ['other binding generation', 'node-a', 2n, 8n, 0],
  ['no current binding', undefined, undefined, undefined, 1]
]) {
  test(`Actor turn disconnect: ${name}`, async () => {
    const state = new ZLinkActorRuntimeState('actor');
    if (node !== undefined)
      state.installBoundSessionBinding({
        routerChannelId: 'route',
        targetNodeRid: node,
        spotId: 'entry',
        sessionNodeRid: node,
        sessionRid: 'session',
        sessionOwnerNodeGeneration: ownerGeneration,
        sessionOwnerId: 'owner',
        sessionOwnerLeaseGeneration: 1n,
        bindingGeneration
      });
    const actor = { context: new DefaultZLinkActorContext(state) };
    let callbacks = 0;
    const errors = [];
    const dispatch = new ZLinkSpotActorPacketDispatch({
      spot: {},
      spotId: () => 'spot',
      registry: {},
      resolveActor: () => actor,
      onDisconnectActor: async () => {
        callbacks++;
      },
      dispatchErrors: {
        flow: { flowCreationEnabled: () => false, enabled: () => false, begin: () => undefined },
        report: (e) => errors.push(e)
      }
    });
    const header = protocol.encodeStreamHeader({
      kind: protocol.ZLinkStreamMessageKind.Send,
      codec: protocol.ZLinkStreamCodec.Raw,
      flags: protocol.ZLinkStreamHeaderFlags.None,
      name: 'zlink.framework.actor.session_disconnected',
      metadata: new Map()
    });
    // The delivery's transport coordinates deliberately name a forwarding node.
    const response = await dispatch.dispatchDelivery(undefined, {
      origin: 'remote',
      actorId: 'actor',
      sourceSessionRid: 'follow-hop-session',
      remoteBoundSessionTarget: { sessionNodeRid: 'follow-hop-node' },
      parts: [
        new ZLinkBufferMessage(header),
        new ZLinkBufferMessage(Buffer.from(fixtures.canonical[0].hex, 'hex'))
      ]
    });
    assert.equal(response, undefined);
    assert.equal(callbacks, expected);
    assert.equal(actor.context.currentSessionBinding === undefined, expected === 1);
    assert.equal(errors.length, 0);
  });
}

const {
  ZLinkActorPacketRelay
} = require('../../packages/framework/dist/runtime/host/actor-packet-relay');
const {
  ZLinkNativeFallbackBoundSession
} = require('../../packages/framework/dist/runtime/streams/native-fallback-bound-session');
const {
  ZLinkDispatchErrorReporter
} = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');
const { SeverityNumber } = require('@opentelemetry/api-logs');
const {
  ZLinkActorSerialExecutor
} = require('../../packages/framework/dist/runtime/actors/actor-mailbox');
const {
  currentZLinkActorExecution
} = require('../../packages/framework/dist/runtime/actors/actor-execution-context');

test('ActorSend compares the disconnect body inside the Actor turn and awaits disconnect terminal', async () => {
  const state = new ZLinkActorRuntimeState('actor');
  const binding = {
    routerChannelId: 'route',
    targetNodeRid: 'node-a',
    spotId: 'entry',
    sessionNodeRid: 'node-a',
    sessionRid: 'session',
    sessionOwnerNodeGeneration: 2n,
    sessionOwnerId: 'owner',
    sessionOwnerLeaseGeneration: 1n,
    bindingGeneration: 7n
  };
  state.installBoundSessionBinding(binding);
  const actor = { context: new DefaultZLinkActorContext(state) };
  const mailbox = new ZLinkActorSerialExecutor('actor', 'entry');
  let callbacks = 0;
  let release;
  const terminal = new Promise((resolve) => {
    release = resolve;
  });
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: {},
    spotId: () => 'entry',
    registry: {},
    resolveActor: () => actor,
    onDisconnectActor: async () => {
      assert.equal(currentZLinkActorExecution().actorId, 'actor');
      callbacks++;
      await terminal;
    }
  });
  const { host, admission } = createRelayHost({ registration: framework.createFrameworkRegistration() });
  admission.register('actors');
  host.setSpotManager(new DefaultZLinkSpotManager({
    detachedTaskRunner: {},
    dispatchEntryActorDelivery: ({ origin, actorId, parts }) =>
      mailbox.execute(() => dispatch.dispatch(undefined, origin, actorId, parts))
  }));
  const header = protocol.encodeStreamHeader({
    kind: protocol.ZLinkStreamMessageKind.Send,
    codec: protocol.ZLinkStreamCodec.Raw,
    flags: protocol.ZLinkStreamHeaderFlags.None,
    name: 'zlink.framework.actor.session_disconnected',
    metadata: new Map()
  });
  let completed = false;
  const parts = [
    new ZLinkBufferMessage(header),
    new ZLinkBufferMessage(Buffer.from(fixtures.canonical[0].hex, 'hex'))
  ];
  const received = host.dispatchMeshRecord(() => 'remote', 'actors', {
    spotId: null,
    actor: { actorId: 'actor', nodeRid: 'actor-node', generation: 1n }
  }, {
    kind: framework.ReceiveKind.ActorSend,
    domain: framework.ReadyDomain.Application,
    sourceNodeRid: 'follow-node',
    sourceBindingGeneration: 0n,
    parts,
    reply() { assert.fail('ActorSend disconnect emitted a reply'); }
  }).then(() => {
    completed = true;
  });
  await new Promise((resolve) => setImmediate(resolve));
  try {
    assert.equal(callbacks, 1);
    assert.equal(completed, false);
    state.installBoundSessionBinding({ ...binding, sessionRid: 'second', bindingGeneration: 8n });
  } finally {
    release();
  }
  try {
    await received;
    assert.equal(completed, true);
    assert.equal(actor.context.currentSessionBinding.bindingGeneration, 8n);
    const next = [
      new ZLinkBufferMessage(header),
      new ZLinkBufferMessage(wire.encodeSessionDisconnected('node-a', 2n, 8n))
    ];
    try {
      await mailbox.execute(() => dispatch.dispatch(undefined, 'remote', 'actor', next));
      assert.equal(callbacks, 2);
      assert.equal(actor.context.currentSessionBinding, undefined);
    } finally {
      next.forEach(part => part.close());
    }
  } finally {
    parts.forEach(part => part.close());
    await mailbox.close();
  }
});

const {
  ZLinkBoundActorRelaySender
} = require('../../packages/framework/dist/runtime/streams/bound-actor-relay-sender');
const {
  ZLinkManagedStream
} = require('../../packages/framework/dist/runtime/streams/managed-stream');
for (const kind of ['Send', 'Request']) {
  test(`physical Session retirement traces the terminal ${kind} relay`, async () => {
    const actor = { actorId: 'late', bindingToken: 'one' };
    const context = {
      acceptedPackets: Promise.resolve(false),
      boundActors: [actor],
      stream: {},
      dispatchHeader: {
        kind: protocol.ZLinkStreamMessageKind[kind], name: 'LastPacket', correlationId: 'order'
      }
    };
    const events = [];
    let submitted = 0;
    const sender = new ZLinkBoundActorRelaySender({
      currentRoute: async () => ({ actor, context, bindingToken: actor.bindingToken }),
      unbind: async () => {}
    }, undefined, {
      dispatchErrors: {
        flow: { begin: () => ({ trace: (event) => events.push(event) }) }
      },
      notifyDisconnected: async () => { submitted++; }
    });
    await sender.notifyPhysicalDisconnect(context);
    assert.equal(submitted, 1);
    await assert.rejects(sender.relay(actor, {}), error => error.kind === ZLinkFrameworkErrorKind.Unavailable);
    assert.equal(events.length, 1);
    assert.equal(events[0].outcome, 'dropped');
    assert.equal(events[0].messageKind, kind.toLowerCase());
    assert.equal(events[0].packetName, 'LastPacket');
    assert.equal(events[0].correlationId, 'order');
  });
}

for (const physical of [false, true]) {
  test(`disconnect captures Session owner identity before cleanup (physical=${physical})`, async () => {
    const actor = { actorId: 'actor', bindingToken: 'token' };
    const binding = {
      sessionOwnerNodeRid: 'node-a',
      sessionOwnerNodeGeneration: 2n,
      bindingGeneration: 7n
    };
    const stream = Object.create(ZLinkManagedStream.prototype);
    let current = binding;
    stream.actorBinding = () => current;
    stream.releaseDisconnectedActor = () => {
      current = undefined;
    };
    const context = { stream, boundActors: [actor] };
    const route = { actor, context, bindingToken: 'token' };
    let captured;
    let atSubmission;
    const sender = new ZLinkBoundActorRelaySender(
      {
        requireCurrentToken: async () => {},
        requireRoute: async () => route,
        currentRoute: async () => route,
        route: async () => route,
        unbind: async () => {
          current = undefined;
        }
      },
      undefined,
      {
        notifyDisconnected: async (_actor, _signal, snapshot) => {
          captured = snapshot;
          atSubmission = current;
        }
      }
    );
    if (physical) await sender.notifyPhysicalDisconnect(context);
    else await sender.notifyDisconnected(actor);
    assert.equal(current, undefined);
    assert.equal(captured, binding);
    assert.equal(atSubmission, binding);
  });
}

test('logical Session disconnect owns one terminal and releases the Session slot', async () => {
  const actor = { actorId: 'actor', bindingToken: 'token' };
  const stream = Object.create(ZLinkManagedStream.prototype);
  const binding = { bindingGeneration: 7n };
  const context = { stream, boundActors: [actor] };
  const route = { actor, context, bindingToken: 'token' };
  const entered = deferred();
  let releases = 0;
  let notifications = 0;
  let unbinds = 0;
  stream.actorBinding = () => binding;
  stream.releaseDisconnectedActor = (_id, snapshot) => {
    assert.equal(snapshot, binding);
    releases++;
  };
  const sender = new ZLinkBoundActorRelaySender(
    {
      requireCurrentToken: async () => {},
      requireRoute: async () => route,
      route: async () => route,
      unbind: async () => { unbinds++; }
    },
    undefined,
    {
      notifyDisconnected: async () => {
        notifications++;
        entered.resolve();
        await new Promise(() => {});
      }
    }
  );
  const controller = new AbortController();
  const pending = sender.notifyDisconnected(actor, controller.signal);
  await entered.promise;
  assert.equal(unbinds, 0);
  assert.equal(releases, 0);
  const physical = sender.notifyPhysicalDisconnect(context);
  controller.abort();
  await assert.rejects(pending);
  await physical;
  assert.equal(notifications, 1);
  assert.equal(unbinds, 1);
  assert.equal(releases, 1);
});

test('Session disconnect observes the lifecycle deadline', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const actor = { actorId: 'actor', bindingToken: 'token' };
  const context = { stream: {}, boundActors: [actor] };
  const route = { actor, context, bindingToken: 'token' };
  const lane = deferred();
  const events = [];
  const sender = new ZLinkBoundActorRelaySender(
    {
      requireCurrentToken: async () => {},
      requireRoute: async () => route,
      route: async () => route,
      unbind: async () => { events.push('cleanup'); }
    },
    undefined,
    {
      disconnectTimeoutMs: 10,
      notifyDisconnected: async () => { events.push('notify'); }
    },
    { run: async (_key, work) => { await lane.promise; return work(); } }
  );
  const logical = sender.notifyDisconnected(actor).catch(() => {});
  const physical = sender.notifyPhysicalDisconnect(context);
  t.mock.timers.tick(10);
  await new Promise(resolve => setImmediate(resolve));
  try {
    assert.deepEqual(events, ['notify', 'cleanup']);
  } finally {
    lane.resolve();
  }
  await Promise.all([logical, physical]);
  assert.deepEqual(events, ['notify', 'cleanup']);
});

test('local Session disconnect uses the same Actor-turn identity comparison', async () => {
  const state = new ZLinkActorRuntimeState('actor');
  state.installBoundSessionBinding({
    routerChannelId: 'route',
    targetNodeRid: 'node-a',
    spotId: 'entry',
    sessionNodeRid: 'node-a',
    sessionRid: 'session',
    sessionOwnerNodeGeneration: 2n,
    sessionOwnerId: 'owner',
    sessionOwnerLeaseGeneration: 1n,
    bindingGeneration: 8n
  });
  const mailbox = new ZLinkActorSerialExecutor('actor', 'entry');
  const actor = { context: new DefaultZLinkActorContext(state) };
  let callbacks = 0;
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: {},
    spotId: () => 'entry',
    registry: {},
    resolveActor: () => actor,
    onDisconnectActor: async () => {
      callbacks++;
    }
  });
  const relay = new ZLinkActorPacketRelay({
    meshRouters: {},
    actorManager: () => ({ getState: () => state }),
    spotNodeRuntime: () => ({
      dispatchEntryActorPacket: (...args) => mailbox.execute(() => dispatch.dispatch(undefined, ...args))
    })
  });
  await relay.notifyLocalActorDisconnectedById('actor', undefined, {
    sessionOwnerNodeRid: 'node-a',
    sessionOwnerNodeGeneration: 2n,
    bindingGeneration: 7n
  });
  assert.equal(callbacks, 0);
  await mailbox.close();
});

test('physical disconnect preserves its captured binding while close uses the current native owner', async () => {
  const sent = [];
  const target = {
    routerChannelId: 'route',
    targetNodeRid: 'actor-node',
    spotId: 'entry',
    sessionNodeRid: 'node-a',
    sessionOwnerNodeGeneration: 2n,
    bindingGeneration: 7n
  };
  const currentActor = {
    actorId: 'actor',
    objectGeneration: 3n,
    nodeRid: 'actor-node',
    meshName: 'game',
    bindingGeneration: 8n
  };
  const relay = new ZLinkActorPacketRelay({
    meshRouters: {},
    actorManager: () => ({
      getState: () => ({ boundSession: { ...target, bindingGeneration: 8n } })
    }),
    spotNodeRuntime: () => ({
      meshCompletionTable: () => ({ submit: (request) => new Promise(request) }),
      meshNode: (meshName) => {
        assert.equal(meshName, 'game');
        return {
          requestToActor(actor, parts, _options, complete) {
            assert.deepEqual(actor, { actorId: 'actor', generation: 3n, nodeRid: 'actor-node' });
            const header = protocol.decodeStreamHeader(parts[0]);
            assert.equal(header.name, 'zlink.framework.actor.session_disconnected');
            assert.equal(header.kind, protocol.ZLinkStreamMessageKind.Request);
            sent.push(Buffer.from(parts[1]));
            complete({ terminalResult: 0, failureCode: 0, parts: [ZLinkBufferMessage.from(protocol.encodeStreamFrame({
              kind: protocol.ZLinkStreamMessageKind.Response, codec: protocol.ZLinkStreamCodec.Raw,
              flags: 0, requestSeq: header.requestSeq, name: '', metadata: new Map()
            }, new Uint8Array()))] });
          }
        };
      }
    })
  });
  await relay.notifyRemoteActorDisconnected('actor', target, undefined, currentActor, {
    sessionOwnerNodeRid: 'node-a',
    sessionOwnerNodeGeneration: 2n,
    bindingGeneration: 7n
  });
  assert.equal(sent[0].toString('hex'), fixtures.canonical[0].hex);
  const owner = {};
  const closes = [];
  const fallback = new ZLinkNativeFallbackBoundSession({
    actorId: 'actor',
    targetProvider: () => ({
      actorRef: currentActor,
      remoteTarget: target
    }),
    nativeActorNodeProvider: () => owner,
    requestTimeoutMs: 1234,
    runtime: {
      async disconnectNativeBoundSession(...args) {
        closes.push(args);
      }
    },
    routedTransport: {
      sendToSpot() {
        assert.fail('close must not forge a disconnect notification');
      }
    }
  });
  await fallback.disconnect();
  assert.equal(sent.length, 1);
  assert.equal(closes.length, 1);
  assert.equal(closes[0][0], owner);
  assert.equal(closes[0][1], currentActor);
  assert.equal(closes[0][2], 1234);
});

test('malformed disconnect records a ProtocolError Warning at Errors level', async () => {
  await telemetry.observed();
  telemetry.reset();
  let callbacks = 0;
  const reporter = new ZLinkDispatchErrorReporter();
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: {},
    spotId: () => 'spot',
    registry: {},
    resolveActor: () => ({ context: { actorId: 'actor' } }),
    onDisconnectActor: async () => {
      callbacks++;
    },
    dispatchErrors: reporter
  });
  const header = protocol.encodeStreamHeader({
    kind: protocol.ZLinkStreamMessageKind.Send,
    codec: protocol.ZLinkStreamCodec.Raw,
    flags: protocol.ZLinkStreamHeaderFlags.None,
    name: 'zlink.framework.actor.session_disconnected',
    metadata: new Map()
  });
  for (const vector of fixtures.rejected) {
    await dispatch.dispatch(undefined, 'remote', 'actor', [
      new ZLinkBufferMessage(header),
      new ZLinkBufferMessage(Buffer.from(vector.hex, 'hex'))
    ]);
  }
  assert.equal(callbacks, 0);
  await telemetry.observed();
  const errors = telemetry.records.filter((r) => r.eventId === 'zlink.dispatch_error');
  assert.equal(errors.length, fixtures.rejected.length);
  for (const error of errors) {
    assert.equal(error.severityNumber, SeverityNumber.WARN);
    assert.match(error.errorMessage, /ProtocolError/);
  }
});

// Provider bootstrap is test setup; message handling itself never waits for it.
test.beforeEach(async () => telemetry.observed());
test.after(() => telemetry.close());

for (const temporary of [false, true]) {
  for (const variant of temporary ? ['disconnect', 'ordinary'] : ['ordinary', 'actor', 'send']) {
    test(`expired-source admission: ${variant}, temporary=${temporary}`, async (t) => {
      const messages = [
        new ZLinkBufferMessage(
          protocol.encodeStreamHeader({
            kind:
              variant === 'send'
                ? protocol.ZLinkStreamMessageKind.Send
                : protocol.ZLinkStreamMessageKind.Request,
            codec: protocol.ZLinkStreamCodec.Raw,
            flags: variant === 'send' ? 0 : protocol.ZLinkStreamHeaderFlags.HasRequestSeq,
            requestSeq: variant === 'send' ? undefined : 7n,
            name: variant === 'ordinary' ? 'Probe' : 'zlink.framework.actor.session_disconnected',
            metadata: new Map()
          })
        ),
        new ZLinkBufferMessage(Buffer.from(fixtures.canonical[0].hex, 'hex'))
      ];
      try {
        await admitWithoutDescriptor(t, messages, variant, temporary);
      } finally {
        for (const message of messages) message.close();
      }
    });
  }
}

async function admitWithoutDescriptor(t, messages, variant = 'disconnect', temporary = false) {
  const {
    ServiceStatefulRuntime
  } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
  const {
    encodeActorHeader
  } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
  const {
    decodeRouteMeshIngress
  } = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
  const {
    encodeMultipartPayload,
    decodeMultipartParts
  } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
  let queued;
  let prepareSource;
  let reads = 0;
  const replies = [];
  const runtime = new ServiceStatefulRuntime(
    {
      setServiceIngress() {},
      peerLifecycleGeneration: () => 5n,
      topology: { peer: () => ({ descriptor: { lifecycleGeneration: 5n } }) },
      mailbox: {
        tryEnqueue(record) {
          queued = record;
          return true;
        }
      },
      replyService(_record, frames) {
        replies.push(frames);
      }
    },
    'local',
    7n
  );
  t.after(() => runtime.close());
  const actor = runtime.createActor('actor').ref;
  if (temporary) {
    runtime.setRelocationRequestAdmission(() => ({
      kind: 'actor',
      route(_origin, _source, _parts, _reply, _reject, prepare) {
        prepareSource = prepare;
        return true;
      }
    }));
  }
  runtime.setRequestSourceAcceptance(() => {
    reads++;
    return undefined;
  });
  const parts = [
    encodeActorHeader(
      'actorRequest',
      {
        actor,
        targetNodeGeneration: 7n,
        authorityOwnerGeneration: 1n,
        ownerLeaseGeneration: 1n
      },
      1n,
      variant === 'actor' ? { actorId: 'other', generation: 1n } : undefined,
      undefined,
      undefined,
      0,
      {
        packetName: 'ZLinkFrameworkMultipart',
        contentType: 'application/x-zlink-multipart'
      }
    ),
    encodeMultipartPayload(messages.map((message) => message.data()))
  ];
  const domain = await runtime.ingress({
    ...decodeRouteMeshIngress(parts, true),
    sourceRoutingId: 'forwarder',
    sourceNodeGeneration: 5n,
    requestSequence: 1n,
    applicationJobOwner: { takeInitial: () => ({ close() {} }) },
    parts
  });
  const signal = new AbortController().signal;
  if (temporary) {
    assert.equal(domain, 'infrastructure');
    if (variant === 'disconnect') await prepareSource(signal);
    else await assert.rejects(prepareSource(signal), { kind: ZLinkFrameworkErrorKind.Unavailable });
    assert.equal(reads, variant === 'disconnect' ? 0 : 1);
    return;
  }
  assert.equal(domain, 'application');
  t.after(() => queued.applicationJob.close());
  const accepted = await queued.sourcePreparationOwner?.prepareDispatch(queued, signal);
  if (variant !== 'disconnect') {
    assert.equal(reads, 1);
    assert.equal(accepted, false);
    assert.equal(replies.length, 1);
    const {
      decodeStatefulReply
    } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
    const reply = decodeStatefulReply(replies[0], 1n, 'actorRequest');
    const {
      ServiceWireFrameworkErrorCode
    } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
    assert.equal(reply.failureCode, ServiceWireFrameworkErrorCode.routeNotConnected);
    return;
  }
  assert.equal(reads, 0);
  assert.notEqual(accepted, false);
  return decodeMultipartParts(
    queued.parts[1],
    (bytes) => new ZLinkBufferMessage(Buffer.from(bytes))
  );
}
