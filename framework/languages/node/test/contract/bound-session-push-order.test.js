const assert = require('node:assert/strict');
const test = require('node:test');
// Node 20 is a required runtime (scripts/verify_node_abi_matrix.js:16) and it has no
// Promise.withResolvers; that arrived in Node 22.
function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}
const { FakeLivenessClock } = require('./helpers/stream-liveness-clock');
const {
  ZLinkStreamBindingRuntime,
  ZLinkStreamSessionRuntime
} = require('../../packages/framework/dist/internal');
const {
  ZLinkActorSessionBindingRegistry
} = require('../../packages/framework/dist/runtime/streams/actor-session-binding-registry');
const {
  ZLinkBoundSessionService
} = require('../../packages/framework/dist/runtime/streams/bound-session-service');
const {
  ZLinkManagedStream
} = require('../../packages/framework/dist/runtime/streams/managed-stream');
const {
  ZLinkStreamFrameMessageFactory
} = require('../../packages/framework/dist/runtime/streams/stream-frame-factory');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  decodeStreamFrame,
  decodeStreamHeader,
  ZLinkStreamMessageKind,
  encodeActorBoundFrame,
  encodeActorUnboundFrame
} = require('../../packages/framework/dist/runtime/streams/protocol');
const {
  ZLinkSubmitStatus,
  requireOneWayCompletion
} = require('../../packages/framework/dist/runtime/messaging/submission-result');

const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} = require('../../packages/framework/dist/contracts');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  meshActorSessionNodeAdapter
} = require('../../packages/framework/dist/runtime/backend/mesh-actor-session-node-adapter');
const {
  ZLinkNativeFallbackBoundSession
} = require('../../packages/framework/dist/runtime/streams/native-fallback-bound-session');
const {
  DefaultZLinkBoundSessionSendCall
} = require('../../packages/framework/dist/runtime/streams/session-calls');

const operations = {
  submit: (service) => service.submitLocalBoundSession('actor', {}, 'push', new Map()),
  send: (service) => service.sendLocalBoundSession('actor', {}, 'push', new Map()),
  response: (service) =>
    service.sendLocalBoundSessionResponse('actor', 'push', 1n, {}, new Map(), false),
  error: (service) =>
    service.sendLocalBoundSessionError('actor', 'push', 1n, new Error('failure'), new Map())
};

async function fixture(
  onSubmit = () => Promise.resolve(),
  createStream = (socket) => new ZLinkManagedStream(socket, 'session')
) {
  const frames = [];
  const registry = new ZLinkActorSessionBindingRegistry();
  const stream = createStream({
    disconnectPeer() {},
    submit(_routingId, frame) {
      const header = decodeStreamHeader(decodeStreamFrame(frame.data()).header);
      frames.push(header);
      return onSubmit(header);
    }
  });
  const context = {
    routingId: 'session',
    stream,
    bindLocal() {},
    unbindLocal() {},
    actorSlotControls: {
      enqueueBound: (slot, actorId) => control(encodeActorBoundFrame(slot, actorId)),
      enqueueUnbound: (slot) => control(encodeActorUnboundFrame(slot))
    }
  };
  async function control(bytes) {
    const frame = ZLinkBufferMessage.from(bytes);
    try {
      await stream.submitRaw(frame);
    } finally {
      frame.close();
    }
  }
  const factory = new ZLinkStreamFrameMessageFactory({ flowCreationEnabled: () => false });
  const service = new ZLinkBoundSessionService(registry, factory, {});
  await registry.bind(
    context,
    { actorId: 'actor', ref: { actorId: 'actor', bindingGeneration: 1n } },
    'token'
  );
  const slot = (await registry.route('actor')).actorSlot;
  frames.length = 0;
  return { registry, context, factory, service, frames, slot };
}

test('remote push without a current binding is dropped and traced once', async () => {
  const events = [];
  const flow = {
    begin(outcome, _result, flowId) {
      return { trace: (event) => events.push({ ...event, outcome, flowId }) };
    }
  };
  const registry = new ZLinkActorSessionBindingRegistry();
  const frames = [];
  const stream = new ZLinkManagedStream(
    { submit(_routingId, frame) { frames.push(frame); } },
    'session'
  );
  const factory = new ZLinkStreamFrameMessageFactory({ flowCreationEnabled: () => false });
  const service = new ZLinkBoundSessionService(registry, factory, { dispatchErrors: { flow } });
  const frame = factory.createJsonFrameMessage(
    ZLinkStreamMessageKind.Send,
    'push',
    new Map(),
    false,
    undefined,
    { value: 1 }
  );
  try {
    assert.equal(await service.sendLocalBoundSessionFrame('actor', frame.data()), false);
  } finally {
    frame.close();
  }
  assert.equal(frames.length, 0);
  assert.equal(events.length, 1);
  assert.equal(events[0].outcome, 'dropped');
  assert.equal(events[0].errorReason, 'stale_target');
});

for (const generation of [1n, 2n]) {
  test(`public local native push is unavailable and traced once with missing delivery for generation ${generation}`, async () => {
    const nodeRid = 'local-owner';
    const mesh = new ServiceStatefulRuntime({ setServiceIngress() {} }, nodeRid, 1n);
    const events = [];
    mesh.setDispatchErrorReporter({
      flow: { begin: () => ({ trace: (event) => events.push(event) }) }
    }, 'mesh');
    try {
      const actor = mesh.createActor('actor').ref;
      // Keep the Actor owner's selection while the local Session delivery is absent.
      mesh.registry.installSessionBinding({
        actor,
        sessionRid: 'retired-session',
        sessionOwnerNodeRid: nodeRid,
        sessionOwnerNodeGeneration: 1n,
        sessionOwnerId: 'owner',
        sessionOwnerLeaseGeneration: 1n,
        bindingGeneration: 1n,
        membershipEpoch: 1n
      });
      const node = meshActorSessionNodeAdapter({
        sendActorBoundSession: (target, expected, parts) =>
          mesh.sendBoundSession(target, expected, {
            packetName: 'push',
            contentType: 'application/octet-stream',
            payload: parts[0].data()
          })
      });
      const service = new ZLinkBoundSessionService(
        new ZLinkActorSessionBindingRegistry(),
        new ZLinkStreamFrameMessageFactory({ flowCreationEnabled: () => false }),
        {}
      );
      const bound = new ZLinkNativeFallbackBoundSession({
        actorId: actor.actorId,
        runtime: service,
        localActorProvider: () => true,
        nativeActorNodeProvider: () => node,
        targetProvider: () => ({
          actorRef: { ...actor, objectGeneration: actor.generation, bindingGeneration: generation }
        })
      });
      await assert.rejects(bound.send({}).packetName('push').submit(), {
        name: ZLinkFrameworkException.name,
        kind: ZLinkFrameworkErrorKind.Unavailable
      });
      assert.deepEqual(events, [{
        outcome: 'dropped',
        surface: 'streamSession',
        messageKind: 'send',
        packetName: 'push',
        meshName: 'mesh',
        sourceRid: nodeRid,
        actorId: actor.actorId,
        errorReason: 'stale_target'
      }]);
    } finally {
      mesh.close();
    }
  });
}

test('public local unreliable push is unavailable when its binding retires before admission', async () => {
  const { registry, context, factory, service, frames } = await fixture();
  const create = factory.createJsonSendFrame.bind(factory);
  let unbind;
  factory.createJsonSendFrame = (...args) => {
    const frame = create(...args);
    unbind = registry.unbind('actor', context, 'token');
    return frame;
  };

  const call = new DefaultZLinkBoundSessionSendCall(service, 'actor', {})
    .packetName('push')
    .unreliable(0);
  await assert.rejects(call.submit(), {
    name: ZLinkFrameworkException.name,
    kind: ZLinkFrameworkErrorKind.Unavailable
  });
  await unbind;
  assert.deepEqual(frames.map((header) => header.name), ['$zlink.actor.unbound']);
});

for (const [name, send] of Object.entries(operations)) {
  test(`${name}: current check and slotted submission precede concurrent unbound`, async () => {
    const { registry, context, factory, service, frames, slot } = await fixture();
    let unbind;
    const create = factory.createJsonFrameMessage.bind(factory);
    factory.createJsonFrameMessage = (...args) => {
      const frame = create(...args);
      // Queue unbind after the final admission turn starts, before its caller resumes.
      queueMicrotask(() => {
        unbind = registry.unbind('actor', context, 'token');
      });
      return frame;
    };
    const result = await send(service);
    await unbind;
    assert.equal(
      name === 'submit' ? result.status : result,
      name === 'submit' ? ZLinkSubmitStatus.Submitted : true
    );
    assert.equal(frames.length, 2);
    assert.equal(frames[0].actorSlot, slot);
    assert.equal(frames[1].name, '$zlink.actor.unbound');
  });

  test(`${name}: unbind before admission rejects the old slot`, async () => {
    const { registry, context, factory, service, frames } = await fixture();
    let unbind;
    const create = factory.createJsonFrameMessage.bind(factory);
    factory.createJsonFrameMessage = (...args) => {
      const frame = create(...args);
      unbind = registry.unbind('actor', context, 'token');
      return frame;
    };
    if (name === 'submit') {
      await assert.rejects(async () => {
        const result = await send(service);
        requireOneWayCompletion(result, 'Bound session send');
      }, {
        name: ZLinkFrameworkException.name,
        kind: ZLinkFrameworkErrorKind.Unavailable
      });
    } else {
      assert.equal(await send(service), false);
    }
    await unbind;
    assert.deepEqual(
      frames.map((header) => header.name),
      ['$zlink.actor.unbound']
    );
  });

  test(`${name}: pending transport completion releases the lane and retains the frame`, async () => {
    let submitted;
    let complete;
    let closed = false;
    const entered = new Promise((resolve) => {
      submitted = resolve;
    });
    const completion = new Promise((resolve) => {
      complete = resolve;
    });
    const { registry, context, factory, service, frames, slot } = await fixture((header) => {
      if (header.actorSlot === undefined) return Promise.resolve();
      submitted();
      return completion;
    });
    const create = factory.createJsonFrameMessage.bind(factory);
    factory.createJsonFrameMessage = (...args) => {
      const frame = create(...args);
      const close = frame.close.bind(frame);
      frame.close = () => {
        closed = true;
        close();
      };
      return frame;
    };
    const sending = send(service);
    try {
      await entered;
      await registry.unbind('actor', context, 'token');
      assert.equal(closed, false);
      assert.equal(frames[0].actorSlot, slot);
      assert.equal(frames[1].name, '$zlink.actor.unbound');
    } finally {
      complete();
      await sending;
    }
    assert.equal(closed, true);
  });
}

test('bound push distinguishes local graceful close from peer disconnect', async (t) => {
  const cases = [
    {
      name: 'local graceful close',
      kind: ZLinkFrameworkErrorKind.ShuttingDown,
      end: (runtime) => runtime.stream.closeForDrain()
    },
    {
      name: 'peer disconnect',
      kind: ZLinkFrameworkErrorKind.Unavailable,
      end: (runtime) => runtime.stream.markTransportClosed()
    },
    {
      name: 'liveness timeout',
      kind: ZLinkFrameworkErrorKind.Unavailable,
      async end(runtime, clock) {
        await clock.advance(20);
        await runtime.checkLivenessAfterReceive(clock.now());
      }
    },
    {
      name: 'peer protocol violation',
      transport: 'udp',
      kind: ZLinkFrameworkErrorKind.Unavailable,
      async end(runtime) {
        const packetReleased = deferred();
        runtime.enqueuePacket(
          ZLinkBufferMessage.from(Buffer.from('{}')),
          { kind: ZLinkStreamMessageKind.Unreliable, name: 'push' },
          { close: packetReleased.resolve },
          undefined,
          undefined,
          undefined,
          { fromUnreliableKind: true, channel: 0, sequence: 1, bindingGeneration: 0 }
        );
        await packetReleased.promise;
      }
    }
  ];

  for (const { name, kind, end, transport = 'tcp' } of cases) {
    await t.test(name, { timeout: 5000 }, async (row) => {
      const clock = new FakeLivenessClock();
      const connected = deferred();
      let runtime;
      const { registry, context, factory, frames } = await fixture(undefined, (socket) => {
        runtime = new ZLinkStreamSessionRuntime({
          socket,
          bindingRuntime: new ZLinkStreamBindingRuntime(),
          livenessClock: clock,
          heartbeatIntervalMs: 10,
          heartbeatTimeoutMs: 20,
          sessionFactory: (context) => ({ context, onConnected: connected.resolve })
        }, 'session');
        row.after(() => runtime.dispose());
        runtime.enqueueConnected(`${transport}://local`, `${transport}://peer`);
        return runtime.stream;
      });
      await connected.promise;
      const stream = context.stream;
      await end(runtime, clock);
      assert.equal(stream.isShutdownForced(), false);
      assert.equal(stream.shutdownTransportClosed, true);
      frames.length = 0;

      const service = new ZLinkBoundSessionService(registry, factory, {
        transport: { send: (_actorId, frame) => stream.captureBoundSessionSubmission('actor')(frame) }
      });
      for (const unreliable of [false, true]) {
        const send = new DefaultZLinkBoundSessionSendCall(service, 'actor', {}).packetName('push');
        if (unreliable) send.unreliable(0);
        await assert.rejects(send.submit(), { kind });
      }
      assert.deepEqual(frames, []);
    });
  }
});

test('a bound push still waiting in the Session FIFO fails after binding replacement', async () => {
  const { withTestSessionOwners } = require('./fixtures/session-owner-descriptors');
  const { RequestResult, SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
  const { encodeMultipartApplicationPayload, decodeApplicationPayloadView } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
  const { sessionBindingControlPorts } = require('./fixtures/session-binding-control');
  const mesh = withTestSessionOwners(new ServiceStatefulRuntime(
    { ...sessionBindingControlPorts(), setServiceIngress() {} }, 'local-owner', 1n
  ));
  const entered = deferred();
  const release = deferred();
  const calls = [];
  const events = [];
  mesh.setDispatchErrorReporter({
    flow: { begin: () => ({ trace: (event) => events.push(event) }) }
  }, 'mesh');
  try {
    const actor = mesh.createActor('actor').ref;
    const bind = async (rid) => {
      const result = await mesh.bindSession(rid, actor, 1000, async (sessionRid, frame) => {
        const packetName = decodeApplicationPayloadView(frame).packetName;
        calls.push([sessionRid, packetName]);
        if (packetName === 'first') {
          entered.resolve();
          await release.promise;
        }
        return true;
      }).promise;
      assert.equal(result.terminalResult, RequestResult.Ok);
      return result.streamBinding.bindingGeneration;
    };
    const firstBinding = await bind('first-session');
    const push = (generation, name) => mesh.sendBoundSession(
      actor, generation, decodeApplicationPayloadView(
        encodeMultipartApplicationPayload([Buffer.from(name)], name, 'application/octet-stream')
      )
    );
    const first = push(firstBinding, 'first');
    await entered.promise;
    const waiting = push(firstBinding, 'waiting');
    try {
      const replacement = await bind('replacement-session');
      assert.equal(await push(replacement, 'replacement'), SubmitResult.Ok);
    } finally {
      release.resolve();
    }
    assert.equal(await first, SubmitResult.Ok);
    assert.equal(await waiting, SubmitResult.NotConnected);
    assert.deepEqual(calls, [['first-session', 'first'], ['replacement-session', 'replacement']]);
    assert.deepEqual(events.map(({ packetName, errorReason }) => [packetName, errorReason]), [
      ['waiting', 'stale_target']
    ]);
  } finally {
    release.resolve();
    mesh.close();
  }
});

for (const path of ['relayed', 'local reliable', 'local unreliable']) {
  test(`${path} push rejects a binding replaced after selection and before submission`, async (t) => {
    const sendUnreliable = t.mock.fn(() => true);
    const { registry, context, factory, frames } = await fixture(undefined, (socket) => {
      const stream = new ZLinkManagedStream({ ...socket, sendUnreliable }, 'session');
      stream.updateAddresses('udp://local', 'udp://peer');
      return stream;
    });
    context.udpBindingGenerationForSlot = () => 1;
    const send = t.mock.fn(async () => ({ status: ZLinkSubmitStatus.Submitted }));
    const service = new ZLinkBoundSessionService(registry, factory, { transport: { send } });
    const select = path === 'relayed' ? 'requireRoute' : 'route';
    const selectRoute = registry[select].bind(registry);
    const selection = t.mock.method(registry, select, async (actorId) => {
      const selected = await selectRoute(actorId);
      assert.equal(selected.actor.ref.bindingGeneration, 1n);
      await registry.replace(
        selected, context, { actorId, ref: { actorId, bindingGeneration: 2n } }, 'replacement'
      );
      const current = await selectRoute(actorId);
      assert.equal(current.actor.ref.bindingGeneration, 2n);
      assert.notEqual(current.actorSlot, selected.actorSlot);
      await current.slotAnnouncement;
      return selected;
    });

    const call = path === 'local reliable'
      ? new ZLinkNativeFallbackBoundSession({
        actorId: 'actor',
        runtime: service,
        targetProvider: () => ({ actorRef: undefined, remoteTarget: undefined }),
        nativeActorNodeProvider: () => undefined,
        flowCreationEnabled: () => false
      }).send({})
      : new DefaultZLinkBoundSessionSendCall(service, 'actor', {});
    call.packetName('push');
    if (path === 'local unreliable') call.unreliable(0);
    await assert.rejects(call.submit(), {
      name: ZLinkFrameworkException.name,
      kind: ZLinkFrameworkErrorKind.Unavailable
    });
    assert.equal(selection.mock.callCount(), 1);
    assert.equal(send.mock.callCount(), 0);
    assert.equal(sendUnreliable.mock.callCount(), 0);
    assert.deepEqual(frames.map((header) => header.name).sort(), [
      '$zlink.actor.bound', '$zlink.actor.unbound'
    ]);
  });
}
