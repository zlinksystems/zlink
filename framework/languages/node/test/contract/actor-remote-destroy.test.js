const { serviceHead } = require('./helpers/framework-record');
const assert = require('node:assert/strict');
const { AsyncLocalStorage } = require('node:async_hooks');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nest = require('../../packages/nestjs/dist');
const { ZLinkFrameworkErrorKind, ZLinkPeerState } = require('../../packages/framework/dist');
const { ZLinkInMemoryProviderLocationStore } = require('../../packages/framework/dist/internal');
const {
  M6bServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const telemetry = require('./helpers/telemetry-log-capture');
const { fixedRidHostClock } = require('../helpers/fixed-rid-host-clock');
const deferred = require('./helpers/deferred.cjs');
const { setTimeout: delay } = require('node:timers/promises');
const { decodeHeader } = require('./helpers/route-mesh-wire');
const {
  decodeActorAuthorityPayload,
  encodeActorAuthorityPayload
} = require('../../packages/framework/dist/runtime/actors/actor-authority-payload-codec');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');

const mesh = 'remote-destroy';
const actorId = 'remote-player';
const authorityKey = { value: 'authority\0actor\0' + actorId };

async function startActors(t, beforeCreate) {
  const store = new ZLinkInMemoryProviderLocationStore();
  class Entry {
    constructor(context) {
      this.context = context;
    }
    configure() {}
  }
  class Factory {
    async create(context) {
      if (beforeCreate !== undefined) await beforeCreate(context.actorId);
      return { context };
    }
  }
  const hostClock = fixedRidHostClock(t);
  async function start(rid, owner, endpoint) {
    const builder = nest.zlinkFramework().addLocationStore(store);
    builder.configureDispatch().messageFlow('normal');
    builder
      .configureLocations()
      .pollingIntervalMs(20)
      .ownerLeaseRenewIntervalMs(100)
      .ownerLeaseTtlMs(5000)
      .ownerLeaseFencingMarginMs(500)
      .ownerLeaseRenewTimeoutMs(500);
    const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').routingId(rid);
    if (owner) {
      route
        .objects()
        .server()
        .addEntrySpot(Entry, 'player')
        .addActorFactory('player', Factory, (factory) => factory.disableRelocation());
    } else {
      route.objects().client();
      route.peerConnections().connect('owner', endpoint);
    }
    class AppModule {}
    Module({
      imports: [nest.ZLinkModule.forRoot(builder.build())],
      providers: owner ? [Factory] : []
    })(AppModule);
    const app = await NestFactory.createApplicationContext(AppModule, {
      logger: false,
      abortOnError: false
    });
    t.after(() => app.close());
    hostClock.passRidRelease(500);
    return app;
  }
  await telemetry.observed();
  const owner = await start('owner', true);
  const query = owner.get(nest.ZLINK_LOCATION_RUNTIME_QUERY);
  let descriptor;
  for (let attempt = 0; attempt < 250; attempt++) {
    descriptor = (await query.listMeshNodeDescriptors(mesh)).items.find(
      (item) => String(item.rid) === 'owner' && item.state === 1
    );
    if (descriptor !== undefined) break;
    await delay(20);
  }
  assert.ok(descriptor, 'owner must publish its Serving descriptor');
  const caller = await start('caller', false, descriptor.endpoint);
  for await (const { status } of caller
    .get(nest.ZLINK_ROUTE_MESH_RUNTIME)
    .observe(mesh, 64, AbortSignal.timeout(5000))) {
    if (
      status.peers.some(
        (peer) => String(peer.nodeRid) === 'owner' && peer.state === ZLinkPeerState.Ready
      )
    ) {
      break;
    }
  }
  const node = (app) => app.get(nest.ZLINK_FRAMEWORK_RUNTIME).spotNodeRuntime.meshNode(mesh);
  const raw = node(caller).runtime;
  const ownerStateful = node(owner).stateful;
  assert.equal(raw.isPeerRouteReady('owner', ownerStateful.nodeGeneration), true);
  const actors = caller.get(nest.ZLINK_ACTOR_MANAGER);
  const created = await actors.create(actorId, 'player').inMesh(mesh).submit();
  assert.equal(created.status, 'created');
  assert.equal(String(created.actor.nodeRid), 'owner');
  return {
    actors,
    ref: created.actor,
    raw,
    ownerStateful,
    ownerHost: owner.get(nest.ZLINK_FRAMEWORK_RUNTIME),
    callerStore: caller.get(nest.ZLINK_FRAMEWORK_RUNTIME).locationOwner.locationStore(),
    store
  };
}

function createWhileAuthorityHeld(t, actors, store, id) {
  // Destroy also reads authority while its delete is pending.
  const scope = new AsyncLocalStorage();
  const reread = deferred();
  const key = encodeAuthorityKey('actor', id);
  let reads = 0;
  const read = store.readAuthority.bind(store);
  t.mock.method(store, 'readAuthority', async (requested, signal) => {
    const result = await read(requested, signal);
    if (requested.value === key.value && scope.getStore() && ++reads === 2) {
      reread.resolve(result);
    }
    return result;
  });
  const result = scope.run(true, () => actors.create(id, 'player').inMesh(mesh).submit());
  const pending = Promise.race([
    reread.promise,
    result.then(
      ({ status }) => assert.fail(`Exclusive Create returned ${status} before rereading authority`),
      (error) =>
        assert.fail(
          `Exclusive Create returned ${ZLinkFrameworkErrorKind[error.kind] ?? error.message} before rereading authority`
        )
    )
  ]);
  return { result, pending };
}

test(
  'Exclusive Create waits for Closing and creates a newer generation',
  { timeout: 15000 },
  async (t) => {
    const { actors, ref, callerStore, store } = await startActors(t);
    await assert.rejects(actors.create(actorId, 'player').inMesh(mesh).submit(), {
      kind: ZLinkFrameworkErrorKind.AlreadyExists
    });
    const deletion = deferred();
    const release = deferred();
    const write = store.write.bind(store);
    t.mock.method(store, 'write', async (request, signal) => {
      if (
        request.mutations.some(
          ({ kind, key }) => kind === 'delete' && key.value === authorityKey.value
        )
      ) {
        deletion.resolve();
        await release.promise;
      }
      return write(request, signal);
    });
    const destroy = actors.destroy(ref, AbortSignal.timeout(5000));
    let exclusive;
    try {
      await deletion.promise;
      const authority = await store.read(authorityKey);
      assert.equal(authority.kind, 'found');
      const record = JSON.parse(Buffer.from(authority.value.bytes).toString('utf8'));
      assert.equal(record.objectGeneration, String(ref.objectGeneration));
      assert.equal(
        decodeActorAuthorityPayload(Buffer.from(record.payload, 'base64')).state,
        'closing'
      );
      exclusive = createWhileAuthorityHeld(t, actors, callerStore, actorId);
      const observed = await exclusive.pending;
      assert.equal(observed.objectGeneration, ref.objectGeneration);
      assert.equal(decodeActorAuthorityPayload(observed.payload).state, 'closing');
      release.resolve();
      assert.equal(await destroy, true);
      const replacement = await exclusive.result;
      assert.equal(replacement.status, 'created');
      assert.ok(replacement.actor.objectGeneration > ref.objectGeneration);
      assert.equal(
        (await actors.find(actorId))?.objectGeneration,
        replacement.actor.objectGeneration
      );
    } finally {
      release.resolve();
      await Promise.allSettled([destroy, exclusive?.result]);
    }
  }
);

test(
  'Exclusive Create waits for Creating and reports AlreadyExists after Ready',
  { timeout: 15000 },
  async (t) => {
    const id = 'creating-player';
    const enteredFactory = deferred();
    const release = deferred();
    let factoryCalls = 0;
    const { actors, callerStore } = await startActors(t, async (requestedId) => {
      if (requestedId !== id) return;
      factoryCalls++;
      enteredFactory.resolve();
      await release.promise;
    });
    const winner = actors.create(id, 'player').inMesh(mesh).submit();
    let exclusive;
    try {
      await Promise.race([
        enteredFactory.promise,
        winner.then(() => assert.fail('Create completed before the factory gate'))
      ]);
      exclusive = createWhileAuthorityHeld(t, actors, callerStore, id);
      const observed = await exclusive.pending;
      assert.equal(decodeActorAuthorityPayload(observed.payload).state, 'creating');
      release.resolve();
      const created = await winner;
      assert.equal(created.status, 'created');
      await assert.rejects(exclusive.result, { kind: ZLinkFrameworkErrorKind.AlreadyExists });
      assert.equal(factoryCalls, 1);
      assert.equal((await actors.find(id))?.objectGeneration, created.actor.objectGeneration);
    } finally {
      release.resolve();
      await Promise.allSettled([winner, exclusive?.result]);
    }
  }
);

test('remote destroy without admitted owner is Unavailable', { timeout: 15000 }, async (t) => {
  const { actors, ref, raw, ownerStateful, store } = await startActors(t);
  const readyPeer = raw.topology.readyPeer.bind(raw.topology);
  t.mock.method(raw.topology, 'readyPeer', (rid) => (rid === 'owner' ? undefined : readyPeer(rid)));
  assert.equal(raw.isPeerRouteReady('owner', ownerStateful.nodeGeneration), false);

  const router = raw.requireStarted();
  const submit = t.mock.method(router, 'submitSend');
  const request = t.mock.method(raw, 'requestService');
  const before = await store.read(authorityKey);
  assert.equal(before.kind, 'found');

  const signal = AbortSignal.timeout(1000);
  const result = await actors.destroy(ref, signal).then(
    (value) => ({ value }),
    (error) => ({ kind: error.kind, message: error.message })
  );
  assert.equal(signal.aborted, false, 'destroy must finish before the deadline');
  assert.equal(
    submit.mock.calls.filter(
      ({ arguments: [, parts] }) =>
        decodeHeader(serviceHead(parts)).command === M6bServiceWireCommand.actorDestroy
    ).length,
    0
  );
  assert.equal(request.mock.callCount(), 0);
  const after = await store.read(authorityKey);
  assert.equal(after.kind, 'found');
  assert.deepEqual(after.value.version, before.value.version);
  assert.deepEqual(after.value.bytes, before.value.bytes);
  assert.equal(result.kind, ZLinkFrameworkErrorKind.Unavailable, JSON.stringify(result));
});

/** Counts the actorDestroy commands the caller submits and the ones the owner receives. */
function observeCommands(t, { raw, ownerStateful }) {
  const commands = { submitted: 0, received: [] };
  const router = raw.requireStarted();
  const submit = router.submitSend.bind(router);
  t.mock.method(router, 'submitSend', (target, parts, ...args) => {
    if (decodeHeader(serviceHead(parts)).command === M6bServiceWireCommand.actorDestroy)
      commands.submitted++;
    return submit(target, parts, ...args);
  });
  const ingress = ownerStateful.handleIngress.bind(ownerStateful);
  t.mock.method(ownerStateful, 'handleIngress', (record, ...args) => {
    if (record.command === M6bServiceWireCommand.actorDestroy)
      commands.received.push(record.requestSequence);
    return ingress(record, ...args);
  });
  return commands;
}

/** Loses the command on the owner node, so that it never starts the destroy. */
function dropDestroyCommand(t, ownerStateful) {
  const ingress = ownerStateful.handleIngress.bind(ownerStateful);
  t.mock.method(ownerStateful, 'handleIngress', (record, ...args) =>
    record.command === M6bServiceWireCommand.actorDestroy
      ? Promise.resolve('infrastructure')
      : ingress(record, ...args)
  );
}

/** Holds the owner's authority delete, so that the authority stays Closing. */
function holdDelete(t, store) {
  const observed = deferred();
  const release = deferred();
  const write = store.write.bind(store);
  t.mock.method(store, 'write', async (request, signal) => {
    if (
      request.mutations.some(
        ({ kind, key }) => kind === 'delete' && key.value === authorityKey.value
      )
    ) {
      observed.resolve();
      await release.promise;
    }
    return write(request, signal);
  });
  return { observed: observed.promise, release: release.resolve, write };
}

/** Replaces what the caller reads for the Actor's authority; the Store keeps its record. */
function observeAuthority(t, callerStore, project) {
  const read = callerStore.readAuthority.bind(callerStore);
  let reads = 0;
  t.mock.method(callerStore, 'readAuthority', async (key, signal) => {
    const authority = await read(key, signal);
    return key.value === encodeAuthorityKey('actor', actorId).value
      ? project(authority, ++reads)
      : authority;
  });
}

async function authorityState(store) {
  const authority = await store.read(authorityKey);
  if (authority.kind !== 'found') return authority.kind;
  const { payload } = JSON.parse(Buffer.from(authority.value.bytes).toString('utf8'));
  return decodeActorAuthorityPayload(Buffer.from(payload, 'base64')).state;
}

const missing = { kind: 'missing', storeNow: new Date(0) };
const rowsWithoutCommand = {
  'no authority': { project: () => missing, value: false },
  'another generation': {
    project: (authority) => ({ ...authority, objectGeneration: authority.objectGeneration + 1n }),
    kind: ZLinkFrameworkErrorKind.InvalidOperation
  },
  'a sealed authority': {
    project: (authority) => ({ ...authority, relocation: {} }),
    kind: ZLinkFrameworkErrorKind.Unavailable
  },
  'a Ready authority whose owner lease ended': {
    project: (authority) => ({
      ...authority,
      ownerLeaseGeneration: authority.ownerLeaseGeneration + 1n
    }),
    kind: ZLinkFrameworkErrorKind.Unavailable
  }
};
for (const [name, { project, value, kind }] of Object.entries(rowsWithoutCommand)) {
  test(`remote destroy sends no command for ${name}`, { timeout: 15000 }, async (t) => {
    const actors = await startActors(t);
    const commands = observeCommands(t, actors);
    observeAuthority(t, actors.callerStore, project);
    const signal = AbortSignal.timeout(3000);
    const destroy = actors.actors.destroy(actors.ref, signal);
    if (kind === undefined) assert.equal(await destroy, value);
    else await assert.rejects(destroy, { kind });
    assert.equal(signal.aborted, false);
    assert.equal(commands.submitted, 0);
    assert.equal(await authorityState(actors.store), 'ready');
  });
}

test(
  'remote destroy sends one command without a reply and returns once Closing is stored',
  { timeout: 15000 },
  async (t) => {
    const host = await startActors(t);
    const { actors, ref, ownerHost, store } = host;
    const commands = observeCommands(t, host);
    const failures = [];
    t.after(ownerHost.errorSink.onRuntimeTaskException(({ error }) => failures.push(error)));
    const deletion = holdDelete(t, store);
    try {
      assert.equal(await actors.destroy(ref, AbortSignal.timeout(5000)), true);
      assert.equal(await authorityState(store), 'closing');
      await deletion.observed;
      assert.deepEqual(commands, { submitted: 1, received: [undefined] });

      // A later destroy observes Closing before it sends anything.
      assert.equal(await actors.destroy(ref, AbortSignal.timeout(5000)), true);
      assert.equal(await authorityState(store), 'closing', 'a live owner keeps its record');
      assert.deepEqual(commands, { submitted: 1, received: [undefined] });
    } finally {
      deletion.release();
    }
    const next = await actors.getOrCreate(actorId, 'player').inMesh(mesh).submit();
    assert.equal(next.status, 'created');
    assert.ok(next.actor.objectGeneration > ref.objectGeneration);
    assert.deepEqual(failures, []);
  }
);

for (const [name, project] of Object.entries({
  'no authority': () => missing,
  'a greater generation': (authority) => ({
    ...authority,
    objectGeneration: authority.objectGeneration + 1n
  })
})) {
  test(
    `remote destroy returns true for ${name} after its command`,
    { timeout: 15000 },
    async (t) => {
      const host = await startActors(t);
      const commands = observeCommands(t, host);
      // The owner never stores Closing, so only the projected observation decides.
      dropDestroyCommand(t, host.ownerStateful);
      observeAuthority(t, host.callerStore, (authority, reads) =>
        reads === 1 ? authority : project(authority)
      );
      assert.equal(await host.actors.destroy(host.ref, AbortSignal.timeout(5000)), true);
      assert.equal(commands.submitted, 1);
    }
  );
}

const undecided = {
  'the authority stays Ready': (authority) => authority,
  // Only the Closing of the destroyed generation counts.
  'an older generation is Closing': (authority) => ({
    ...authority,
    objectGeneration: authority.objectGeneration - 1n,
    payload: encodeActorAuthorityPayload({
      ...decodeActorAuthorityPayload(authority.payload),
      state: 'closing'
    })
  })
};
for (const [name, project] of Object.entries(undecided)) {
  test(`remote destroy ends with its deadline while ${name}`, { timeout: 15000 }, async (t) => {
    const host = await startActors(t);
    const commands = observeCommands(t, host);
    dropDestroyCommand(t, host.ownerStateful);
    const observedAgain = deferred();
    observeAuthority(t, host.callerStore, (authority, reads) => {
      if (reads === 3) observedAgain.resolve();
      return reads === 1 ? authority : project(authority);
    });
    const caller = new AbortController();
    const expired = new Error('caller deadline');
    const destroy = assert.rejects(
      host.actors.destroy(host.ref, caller.signal),
      (error) => error === expired
    );
    await Promise.race([observedAgain.promise, destroy]);
    caller.abort(expired);
    await destroy;
    assert.equal(commands.submitted, 1);
    assert.equal(await authorityState(host.store), 'ready');
  });
}

test('remoteDestroyReleasesClosingAfterOwnerLeaseEnds', { timeout: 15000 }, async (t) => {
  const host = await startActors(t);
  const { actors, ref, store, callerStore } = host;
  const commands = observeCommands(t, host);
  const deletion = holdDelete(t, store);
  try {
    assert.equal(await actors.destroy(ref, AbortSignal.timeout(3000)), true);
    await deletion.observed;
    const authority = await store.read(authorityKey);
    const record = JSON.parse(Buffer.from(authority.value.bytes).toString('utf8'));
    const leaseKey = { value: 'owner-lease\0' + record.ownerId };
    // Only the owner's delete stays held; the release of the ended record goes through.
    store.write.mock.mockImplementation(deletion.write);
    let removed;
    do {
      // The owner renews its lease meanwhile, which changes the version.
      const lease = await store.read(leaseKey);
      assert.equal(lease.kind, 'found');
      removed = await store.write({
        conditions: [{ kind: 'version', key: leaseKey, expected: lease.value.version }],
        mutations: [{ kind: 'delete', key: leaseKey }]
      });
    } while (removed.kind !== 'applied');
    const release = t.mock.method(callerStore, 'releaseEndedReservation', () =>
      Promise.reject(new Error('Store is unavailable.'))
    );
    assert.equal(await actors.destroy(ref, AbortSignal.timeout(3000)), true);
    assert.equal(release.mock.callCount(), 1);
    assert.equal(await authorityState(store), 'closing');
    release.mock.restore();
    assert.equal(await actors.destroy(ref, AbortSignal.timeout(3000)), true);
    assert.equal(await authorityState(store), 'missing');
    assert.equal(commands.submitted, 1);
  } finally {
    deletion.release();
  }
});
