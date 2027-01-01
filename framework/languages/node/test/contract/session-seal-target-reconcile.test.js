const { serviceRecord } = require('./helpers/framework-record');
const assert = require('node:assert/strict');
const test = require('node:test');
const connector = require('../../packages/stream-connector/dist');
const framework = require('../../packages/framework/dist/internal');
const { Message } = require('@zlink-systems/zlink');
const { createRelayHost } = require('./fixtures/relay-host');
const {
  ZLinkHostServiceRelocationRuntime
} = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');
const wire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const relocationControlIngress = require('./helpers/relocation-control-ingress');
const {
  admitRawMeshPeer,
  rawMeshFixture,
  serviceNodeDescriptor
} = require('./fixtures/raw-mesh-binding');
const {
  ServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  encodeServiceRecord
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  ReceiveKind
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const {
  RequestResult,
  SubmitResult
} = require('../../packages/framework/dist/runtime/backend/runtime-values');

const {
  decodeServiceWireFields
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const readSessionSealed = (bytes) =>
  wire.projectSessionRelocationSealed(decodeServiceWireFields([bytes]).value);

async function fixture({
  ready = false,
  target = 'target',
  absent = false,
  records = [],
  previousLease,
  sealTimeoutMs,
  onClose = () => {}
} = {}) {
  const registration = framework.createFrameworkRegistration();
  if (sealTimeoutMs !== undefined)
    registration.locations.options.sessionRelocationSealTimeoutMs = sealTimeoutMs;
  const { host, relay } = createRelayHost({ registration });
  host.routeTransport.requestRawToSpot = async () => [
    Message.from(JSON.stringify({ ok: true, response: { acknowledged: true } }))
  ];
  const context = host.streamBindingRuntime.createSessionContext({
    sessionId: 'session',
    routingId: 'session',
    write: () => true,
    writeRaw: () => true,
    async close() {
      await onClose();
    }
  });
  const actor = absent
    ? undefined
    : await context.actors.bind({
        nodeRid: 'source',
        actorId: 'actor',
        generation: 5n,
        ownershipGeneration: 11n,
        ownerLeaseGeneration: 13n,
        bindingGeneration: 6n
      });
  const requests = [];
  let requestSeen;
  const requested = new Promise((resolve) => {
    requestSeen = resolve;
  });
  const responses = [];
  const node = {
    status: () => ({ routingId: 'session-owner', lifecycleGeneration: 4n }),
    sendInfrastructureControl(_target, bytes) {
      responses.push(readSessionSealed(bytes));
      return SubmitResult.Ok;
    },
    peers: () => [{ routingId: 'source', lifecycleGeneration: 2n }],
    isPeerRouteReady(rid, generation) {
      assert.equal(String(rid), target);
      assert.equal(generation, 9n);
      return ready;
    }
  };
  const runtime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => undefined,
    registration,
    messageFlow: () => ({ begin: () => ({ trace: (event) => records.push(event) }) }),
    boundSessionRelocation: {
      receiveSeal: (...args) =>
        relay.boundSessions.receiveServiceWireSessionRelocationSeal(...args),
      receiveRoute: (value) => relay.boundSessions.receiveServiceWireSessionRelocationRoute(value),
      clear: () => relay.boundSessions.clearServiceWireSessionRelocations()
    },
    meshNode: () => node,
    currentOwner: () => ({ ownerId: 'session-owner-id', leaseGeneration: 8n }),
    previousOwnerLeaseGeneration: () => previousLease,
    requestPeerReconcile(meshName, peerRid) {
      requests.push([meshName, peerRid]);
      requestSeen();
      // An unfinished reconcile must not hold the seal result or command 43.
      return new Promise(() => {});
    }
  });
  const seal = {
    relocation: { high: 1n, low: 2n },
    coordinator: {
      ownerId: 'source-owner',
      leaseGeneration: 13n,
      nodeRid: 'source',
      nodeGeneration: 2n,
      expectedAuthorityStoreVersion: 'v1'
    },
    senderRole: 'source',
    actor: {
      actor: { nodeRid: 'source', actorId: 'actor', generation: 5n },
      targetNodeGeneration: 2n,
      authorityOwnerGeneration: 11n,
      ownerLeaseGeneration: 13n
    },
    session: {
      sessionOwnerNodeRid: 'session-owner',
      sessionOwnerNodeGeneration: 4n,
      sessionOwnerId: 'session-owner-id',
      sessionOwnerLeaseGeneration: 8n,
      sessionRid: 'session',
      bindingGeneration: 6n
    },
    targetNodeRid: target,
    targetNodeGeneration: 9n
  };
  return {
    context,
    actor,
    host,
    node,
    responses,
    abort: () =>
      runtime.tryHandleControl(
        'mesh',
        relocationControlIngress({
          kind: ReceiveKind.NodeSend,
          sourceNodeRid: 'source',
          parts: [
            Message.from(
              wire.encodeSessionRelocationRoute({
                relocation: seal.relocation,
                coordinator: seal.coordinator,
                senderRole: 'source',
                actor: seal.actor.actor,
                session: seal.session,
                route: { action: 'abort', currentAuthorityOwnerGeneration: 11n }
              })
            )
          ]
        })
      ),
    runtime,
    requests,
    requested,
    seal,
    receive: async (value) => {
      const handled = await runtime.tryHandleControl(
        'mesh',
        relocationControlIngress({
          kind: ReceiveKind.NodeSend,
          sourceNodeRid: 'source',
          parts: [Message.from(wire.encodeSessionRelocationSeal(value ?? seal))]
        })
      );
      assert.equal(handled, true);
      return responses.at(-1);
    },
    close: () => runtime.dispose()
  };
}

test('command 42 immediately reconciles its relocation target after seal installation without awaiting reconcile', async () => {
  const f = await fixture();
  try {
    assert.equal((await f.receive()).sealResult, 'sealed');
    assert.deepEqual(f.requests, [['mesh', 'target']]);
    await f.receive();
    assert.equal(f.requests.length, 1, 'an identical command 42 reuses its installed seal');
  } finally {
    await f.close();
  }
});

for (const options of [{ ready: true }, { target: 'session-owner' }, { absent: true }]) {
  test(`command 42 needs no reconcile for ${JSON.stringify(options)}`, async () => {
    const f = await fixture(options);
    try {
      assert.equal((await f.receive()).sealResult, options.absent ? 'bindingAbsent' : 'sealed');
      assert.deepEqual(f.requests, []);
    } finally {
      await f.close();
    }
  });
}

test('reconcile starts while accepted Session frames still hold command 43', async () => {
  const f = await fixture();
  const registry = f.host.streamBindingRuntime.routes;
  const route = await registry.route('actor');
  const frame = await registry.beginAcceptedFrameWhenReady('actor', route.bindingToken);
  let finished = false;
  const operation = f.receive().then((value) => {
    finished = true;
    return value;
  });
  try {
    await f.requested;
    assert.equal(finished, false, 'command 43 still waits for the existing active frame');
    assert.deepEqual(f.requests, [['mesh', 'target']]);
    await frame.complete();
    assert.equal((await operation).sealResult, 'sealed');
  } finally {
    await frame.complete();
    await f.close();
  }
});

test('a fenced command 42 does not request target reconciliation', async () => {
  const f = await fixture();
  try {
    await assert.rejects(
      f.receive({ ...f.seal, session: { ...f.seal.session, sessionRid: 'wrong-session' } })
    );
    assert.deepEqual(f.requests, []);
  } finally {
    await f.close();
  }
});

test('command 42 may carry the lease that the Session owner held right before its current one', async () => {
  const f = await fixture({ previousLease: 5n });
  const withLease = (sessionOwnerLeaseGeneration) => ({
    ...f.seal,
    session: { ...f.seal.session, sessionOwnerLeaseGeneration }
  });
  try {
    // An older lease, and one between the two that this host never held.
    for (const lease of [4n, 7n]) await assert.rejects(f.receive(withLease(lease)));
    assert.deepEqual(f.requests, []);
    const sealed = await f.receive(withLease(5n));
    assert.equal(sealed.sealResult, 'sealed');
    // The source validates the reply against the identity it sent.
    assert.equal(sealed.session.sessionOwnerLeaseGeneration, 5n);
  } finally {
    await f.close();
  }
});

// Core ROUTER sends one empty message on each new connection (ZLINK_ROUTER_OPT_PROBE).
test('RouteMesh does not report the empty message of a new connection', async () => {
  const errors = [];
  const mesh = rawMeshFixture({
    descriptor: serviceNodeDescriptor('receiver'),
    onProtocolError: (error) => errors.push(error)
  });
  const receive = async (parts, requestSeq, expected = 'dropped') => {
    errors.length = 0;
    mesh.records.push({
      parts,
      requestSeq,
      sourceRid: 'source',
      sourceRoute: Buffer.from('source'),
      routeGeneration: 1n,
      close() {}
    });
    assert.equal(await mesh.runtime.pumpOne(performance.now()), expected);
    return errors.length;
  };
  const empty = Buffer.alloc(0);
  try {
    assert.equal(await receive([empty]), 0);
    assert.equal(await receive([empty], 1n), 1, 'an empty request');
    assert.equal(await receive([empty, empty]), 1, 'two empty parts');
    assert.equal(await receive([Buffer.from([1])]), 1, 'one byte');
    admitRawMeshPeer(mesh.runtime, serviceNodeDescriptor('source'), 1n, performance.now());
    assert.equal(
      await receive([empty], undefined, 'protocolError'),
      1,
      'an empty message from an admitted peer'
    );
  } finally {
    mesh.runtime.close();
  }
});

test('RouteMesh reports malformed command 42 and discards it before Session dispatch', async () => {
  const errors = [];
  const mesh = rawMeshFixture({
    descriptor: serviceNodeDescriptor('session-owner'),
    onProtocolError: (error) => errors.push(error)
  });
  let dispatches = 0;
  mesh.runtime.setServiceIngress(() => {
    dispatches++;
    return 'infrastructure';
  });
  const now = performance.now();
  admitRawMeshPeer(mesh.runtime, serviceNodeDescriptor('source'), 1n, now);
  let released = false;
  mesh.records.push({
    parts: serviceRecord([encodeServiceRecord('sessionRelocationSeal', {})]),
    sourceRid: 'source',
    sourceRoute: Buffer.from('source'),
    routeGeneration: 1n,
    close() {
      released = true;
    }
  });
  try {
    assert.equal(await mesh.runtime.pumpOne(now), 'protocolError');
    assert.deepEqual(errors, [
      {
        sourceRoutingId: 'source',
        request: false,
        replied: false,
        command: ServiceWireCommand.sessionRelocationSeal
      }
    ]);
    assert.equal(mesh.runtime.mailbox.pendingMessages('infrastructure'), 0);
    assert.equal(dispatches, 0);
    assert.equal(released, true);
  } finally {
    mesh.runtime.close();
  }
});

test('the second 42 waits behind the last turn and needs its own 43', async (t) => {
  const f = await fixture();
  t.after(() => f.close());
  const {
    ServiceStatefulRuntime
  } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
  const source = new ServiceStatefulRuntime({ setServiceIngress() {} }, 'source', 2n);
  t.after(() => source.close());
  const mesh = f.runtime.requireMeshNode('mesh');
  const records = [];
  const seal = f.seal;
  const route = {
    routerChannelId: 'mesh',
    targetNodeRid: seal.session.sessionOwnerNodeRid,
    serviceWireRelocation: { seal }
  };
  const response = {
    relocation: seal.relocation,
    coordinator: seal.coordinator,
    actor: seal.actor,
    session: seal.session,
    sealResult: 'sealed'
  };
  const status = mesh.status;
  mesh.status = () => ({ ...status(), routingId: 'source', lifecycleGeneration: 2n });
  t.after(() => {
    mesh.status = status;
  });
  mesh.sessionOrder = source.sessionOrder;
  let notify;
  const nextSubmitted = () =>
    new Promise((resolve) => {
      notify = resolve;
    });
  let accept;
  const admission = new Promise((resolve) => {
    accept = resolve;
  });
  mesh.sendInfrastructureControl = async (target, bytes) => {
    if (target === 'target') {
      events.push('last chunk');
      return SubmitResult.Ok;
    }
    assert.equal(target, 'session-owner');
    records.push(bytes);
    notify();
    if (records.length === 2) await admission;
    return SubmitResult.Ok;
  };
  const firstSubmitted = nextSubmitted();
  const first = f.runtime.requestSessionRelocationSeal('mesh', 'session-owner', seal);
  await firstSubmitted;
  await new Promise((resolve) => setImmediate(resolve));
  f.runtime.acceptSessionRelocationResponse(response, 'session-owner');
  await first;
  const events = [];
  let resume;
  const held = new Promise((resolve) => {
    resume = resolve;
  });
  const previous = source.sessionOrder.submit(seal.session, async () => {
    await held;
    events.push(56);
  });
  const again = nextSubmitted();
  const {
    planRelocationChunks
  } = require('../../packages/framework/dist/runtime/host/relocation-direct-transfer');
  const encoded = Buffer.from('state');
  const confirmation = f.runtime.confirmSessionOrder(route).then(() =>
    f.runtime.sendRelocationStateChunks(
      'mesh',
      { rid: 'target' },
      {
        relocation: seal.relocation,
        coordinator: seal.coordinator,
        targetAttemptGeneration: 1n,
        object: {
          kind: 'actor',
          actorId: 'actor',
          objectGeneration: 5n,
          expectedAuthorityOwnerGeneration: 11n
        }
      },
      encoded,
      planRelocationChunks(encoded, 1024)
    )
  );
  await Promise.resolve();
  assert.equal(records.length, 1);
  f.runtime.acceptSessionRelocationResponse(response, 'session-owner');
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, []);
  resume();
  await previous;
  await again;
  f.runtime.acceptSessionRelocationResponse(response, 'session-owner');
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, [56]);
  accept();
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(records[0], records[1]);
  assert.deepEqual(events, [56]);
  f.runtime.acceptSessionRelocationResponse(response, 'session-owner');
  await confirmation;
  assert.deepEqual(events, [56, 'last chunk']);
  const thirdSeal = {
    ...seal,
    relocation: { ...seal.relocation, low: seal.relocation.low + 1n }
  };
  const confirmed = nextSubmitted();
  const installed = f.runtime.requestSessionRelocationSeal('mesh', 'session-owner', thirdSeal);
  await confirmed;
  await new Promise((resolve) => setImmediate(resolve));
  f.runtime.acceptSessionRelocationResponse(
    { ...response, relocation: thirdSeal.relocation },
    'session-owner'
  );
  await installed;
  const last = nextSubmitted();
  const missing = f.runtime.confirmSessionOrder({
    ...route,
    serviceWireRelocation: { seal: thirdSeal }
  });
  await last;
  const rejected = assert.rejects(missing, /route ended/);
  source.sessionOrder.disconnected('session-owner');
  await rejected;
  assert.equal(f.runtime.pendingSessionRelocations.size, 0);
  assert.equal(source.sessionOrder.confirmations.size, 0);
  await source.sessionOrder.submit(seal.session, async () => events.push('resumed'));
  assert.deepEqual(events, [56, 'last chunk', 'resumed']);
});

test('44 cancels a deferred 42 before the remote bind completes', async (t) => {
  const {
    ServiceStatefulRuntime
  } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
  const { withTestSessionOwners } = require('./fixtures/session-owner-descriptors');
  const closed = [];
  const f = await fixture({ onClose: () => closed.push('session') });
  t.after(() => f.close());
  let complete;
  let started;
  const submitted = new Promise((resolve) => {
    started = resolve;
  });
  const owner = withTestSessionOwners(
    new ServiceStatefulRuntime(
      {
        setServiceIngress() {},
        isPeerRouteReady: () => true,
        peerLifecycleGeneration: () => 2n,
        observePeerRoute: () => ({ generation: 2n, ready: true }),
        observePeerRouteChanged: () => () => {},
        observePeerConnectionIntentRemoved: () => () => {},
        requestService(_target, parts) {
          const request = wire.decodeStatefulHeader(decodeServiceWireFields(parts).value);
          return new Promise((resolve) => {
            complete = () =>
              resolve([
                wire.encodeStatefulReply(request.correlation, RequestResult.Ok, 0, {
                  kind: 'streamBind',
                  bindingGeneration: 1n,
                  authorityOwnerGeneration: 11n
                })
              ]);
            started();
          });
        }
      },
      'session-owner',
      4n
    )
  );
  t.after(() => owner.close());
  f.node.deferBindingSeal = owner.deferBindingSeal.bind(owner);
  f.seal.session.bindingGeneration = 1n;
  const pending = owner.bindSession(
    'session',
    f.seal.actor.actor,
    1000,
    async () => true,
    undefined,
    { targetNodeGeneration: 2n, authorityOwnerGeneration: 11n, ownerLeaseGeneration: 13n }
  );
  await submitted;
  await f.receive();
  assert.equal(f.runtime.waitingSessionSeals.size, 1);
  await f.abort();
  complete();
  assert.equal((await pending.promise).terminalResult, RequestResult.Ok);
  assert.equal(f.runtime.waitingSessionSeals.size, 0);
  assert.deepEqual(f.responses, []);
  assert.deepEqual(f.requests, []);
  assert.deepEqual(closed, []);
  assert.equal(owner.sessionBindings('session').length, 1);
  assert.ok(await f.host.streamBindingRuntime.routes.route('actor'));
});

for (const abort of [true, false]) {
  const outcome = abort ? '44 keeps the Session open' : 'timeout closes the Session';
  test(`after seal installation, ${outcome}`, async (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const closed = [];
    let releaseCleanup;
    const cleanup = new Promise((resolve) => (releaseCleanup = resolve));
    t.after(() => releaseCleanup());
    const f = await fixture({
      sealTimeoutMs: 1000,
      onClose: () => {
        closed.push('session');
        return cleanup;
      }
    });
    t.after(() => f.close());
    const sibling = await f.context.actors.bind({
      ...f.actor.ref,
      actorId: 'sibling',
      bindingGeneration: 7n
    });
    assert.equal((await f.receive()).sealResult, 'sealed');
    if (abort) {
      await f.abort();
      assert.equal(
        await f.host.streamBindingRuntime.validateActorRouteSeal(
          'actor',
          wire.serviceSessionRelocationIdentityKey(f.seal)
        ),
        false
      );
    }
    t.mock.timers.tick(1000);
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(closed, abort ? [] : ['session']);
    if (abort) {
      assert.ok(await f.host.streamBindingRuntime.routes.route('actor'));
      return;
    }
    try {
      for (const actor of [f.actor, sibling]) {
        for (const request of [false, true]) {
          f.context.enterDispatch({
            kind: request
              ? connector.ZlinkStreamMessageKind.Request
              : connector.ZlinkStreamMessageKind.Send,
            codec: connector.ZlinkStreamCodec.Json,
            flags: request
              ? connector.ZlinkStreamHeaderFlags.HasRequestSeq
              : connector.ZlinkStreamHeaderFlags.None,
            requestSeq: request ? 1n : undefined,
            name: 'LateRelay',
            metadata: connector.ZlinkStreamMetadataMap.empty
          });
          try {
            await assert.rejects(
              actor.relay(
                framework.ZLinkMessage.fromEncoded(
                  framework.ZLinkEncodedPayload.from(Buffer.from('{}'))
                )
              ),
              /No current session binding exists/
            );
          } finally {
            f.context.exitDispatch();
          }
        }
      }
      await assert.rejects(
        f.context.actors.bind(f.actor.ref),
        /Session is closed while installing an Actor binding/
      );
      await assert.rejects(
        f.context.actors.bindOrGet(f.actor.ref),
        /Session is closed while installing an Actor binding/
      );
      await assert.rejects(
        f.context.actors.bind({ ...f.actor.ref, actorId: 'other' }),
        /Session is closed while installing an Actor binding/
      );
    } finally {
      releaseCleanup();
    }
  });
}
