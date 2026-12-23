'use strict';
const assert = require('node:assert/strict');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { RoutingId } = require('@zlink-systems/zlink');
const internal = require('../../packages/framework/dist/internal');
const nest = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');
const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
const { createBrowserSafeStreamApp } = require('./helpers/browser-safe-stream-app');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');
const {
  fixedRidHostClock,
  finishFixedRidHostStartup,
  waitForNextHostOwnerRecovery
} = require('../helpers/fixed-rid-host-clock');
const { ReceiveKind } = internal;
const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  OwnAuthorityWrites
} = require('../../packages/framework/dist/runtime/locations/own-authority-writes');
const {
  decodeActorAuthorityIdentity,
  encodeActorAuthorityIdentity,
  publishInitialActorAuthority,
  rewriteActorAuthorityOwner
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
const {
  decodeServiceInstanceAuthorityPayload,
  decodeServiceReadySpotAuthority,
  encodeServiceUserSpotAuthorityPayload,
  encodeServiceInstanceAuthorityPayload,
  rewriteServiceAuthorityOwner
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');

function executionPolicy(runtime, owner) {
  return {
    executionDecision: (_owner, wake) => runtime.executionDecision(owner, wake),
    executionFailure: () => runtime.executionFailure()
  };
}
function fixedPolicy(
  allowed,
  failureKind = internal.ZLinkFrameworkInternalErrorKind.RequestRejected
) {
  return {
    executionDecision: () => (allowed() ? 'allowed' : 'lost'),
    executionFailure: () =>
      internal.createInternalFrameworkException(failureKind, 'Execution policy closed.')
  };
}
function deferred() {
  let resolve, reject;
  const promise = new Promise((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}
async function fixture(t, provider, kind = 'actor', capacity = 10, onDiscard, retention = true) {
  let now = 100,
    utc = 0;
  const timers = new Set();
  const date = () => new Date(utc);
  const store = provider
    ? new internal.ZLinkLocationStoreRepository(
        new internal.ZLinkInMemoryProviderLocationStore(date),
        date,
        undefined,
        () => now,
        0
      )
    : new internal.ZLinkInMemoryLocationStore(date, () => now, 0);
  const lease = Object.fromEntries(
    ['claimOwnerLease', 'renewOwnerLease', 'readOwnerLease', 'releaseOwnerLease'].map((name) => [
      name,
      (...args) => store[name](...args)
    ])
  );
  const runtime = new internal.ZLinkLocationRuntime({
    ownerId: 'recovery-owner',
    stores: {
      locationStore: store,
      authorityStore: store,
      ownerLeaseStore: lease,
      actorStore: store,
      spotStore: store,
      routeStore: store,
      peerStore: store
    },
    options: {
      storeOutageRetention: retention,
      ownerLeaseTtlMs: 1000,
      ownerLeaseFencingMarginMs: 100,
      ownerLeaseRenewTimeoutMs: 50
    },
    monotonicNowMs: () => now,
    setTimer(callback, delay) {
      const timer = { callback, at: now + delay };
      timers.add(timer);
      return timer;
    },
    clearTimer(timer) {
      timers.delete(timer);
    }
  });
  const rid = RoutingId.from('recovery-node');
  await runtime.start(rid);
  const lifecycle = new internal.ZLinkLocationLifecycle(runtime, store, 'play', store, store);
  const descriptor = (owner) => ({
    meshName: 'play',
    rid,
    lifecycleGeneration: 1n,
    descriptorRevision: owner.leaseGeneration,
    endpoint: 'tcp://127.0.0.1:1',
    objectRole: internal.ZLinkObjectRole.Server,
    placementWeight: 1,
    populationCapacity: {
      actors: { active: 0, reserved: 0, limit: capacity },
      spots: { active: 0, reserved: 0, limit: capacity },
      spotTypes: []
    },
    activationConcurrency: { active: 0, limit: 10 },
    channelWeights: {},
    applicationVersion: 1n,
    spotTypes: [],
    objectCapabilities: [],
    state: internal.ZLinkFrameworkRuntimeState.Serving,
    securityIdentity: 'test',
    ownerId: owner.ownerId,
    leaseGeneration: owner.leaseGeneration,
    updatedAt: date()
  });
  const originalOwner = runtime.currentOwnerToken;
  assert.equal(
    (
      await store.updateMeshNode(
        descriptor(originalOwner),
        internal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
      )
    ).status,
    'stored'
  );
  const id = kind === 'actor' ? 'recovery-actor' : 'recovery-spot';
  const key = encodeAuthorityKey(kind, id);
  let authority;
  if (kind === 'actor') {
    await lifecycle.claimActor('player', id, rid);
    const actor = { actorId: id, objectGeneration: 1n, meshName: 'play', nodeRid: rid };
    await lifecycle.setActorRef('player', id, actor, 1n);
    authority = await publishInitialActorAuthority(store, {
      actorType: 'player',
      actor,
      meshName: 'play',
      ownerNodeGeneration: 1n,
      owner: originalOwner,
      spotId: String(rid),
      spotGeneration: 1n,
      spotKind: internal.ZLinkSpotKind.Entry,
      requestBytes: Buffer.from('creation request')
    });
  } else {
    const spotId = id;
    if (kind === 'user_spot')
      await lifecycle.claimSpot('play', spotId, 'game', rid, internal.ZLinkSpotKind.User, 1n, 1n);
    const target = {
      meshName: 'play',
      nodeRid: rid,
      nodeLifecycleGeneration: 1n,
      owner: originalOwner
    };
    const reserved = await store.reserve({
      key: { kind, globalId: id },
      intent: {
        stableType: 'game',
        ...(kind === 'instance_spot'
          ? {
              requestContentReference: 'recovery-test',
              requestSha256: Buffer.alloc(32, 1),
              requestEncodedSize: 1n
            }
          : { requestBytes: Buffer.alloc(1, 1) })
      },
      target,
      capacity: { actors: 0, spots: 1 },
      creatingPayload: (kind === 'user_spot'
        ? encodeServiceUserSpotAuthorityPayload
        : encodeServiceInstanceAuthorityPayload)({
        state: kind === 'user_spot' ? 'creating' : 'coldActivating',
        stableType: 'game',
        spotId: id,
        ownerId: originalOwner.ownerId,
        ownerLeaseGeneration: originalOwner.leaseGeneration,
        ownerMeshName: 'play',
        ownerNodeRid: String(rid),
        ownerNodeGeneration: 1n
      })
    });
    assert.equal(reserved.kind, 'reserved');
    const committed = await store.commit({
      key: { kind, globalId: id },
      reservationId: reserved.reservationId,
      expectedStoreVersion: reserved.creating.storeVersion.value,
      target,
      readyPayload: (kind === 'user_spot'
        ? encodeServiceUserSpotAuthorityPayload
        : encodeServiceInstanceAuthorityPayload)({
        state: 'ready',
        stableType: 'game',
        spotId: id,
        ownerId: originalOwner.ownerId,
        ownerLeaseGeneration: originalOwner.leaseGeneration,
        ownerMeshName: 'play',
        ownerNodeRid: String(rid),
        ownerNodeGeneration: 1n
      })
    });
    assert.equal(committed.kind, 'committed');
    authority = committed.ready;
    if (kind === 'instance_spot')
      lifecycle.trackInstanceSpot({
        meshName: 'play',
        spotId: id,
        stableType: 'game',
        nodeRid: rid,
        nodeGeneration: 1n,
        objectGeneration: authority.objectGeneration,
        authorityOwnerGeneration: authority.authorityOwnerGeneration,
        ownerId: originalOwner.ownerId,
        ownerLeaseGeneration: originalOwner.leaseGeneration,
        storeVersion: authority.storeVersion.value
      });
  }
  lifecycle.confirmAuthority?.(key, authority);
  const execution = { queue: [], timer: {}, binding: { identity: {}, sequence: 7n } };
  let discarded = 0;
  if (kind === 'actor') lifecycle.bindActorExecution(id, execution);
  else lifecycle.bindSpotExecution('play', id, execution);
  lifecycle.trackExecution(
    execution,
    () => true,
    (error) => {
      discarded++;
      onDiscard?.(error);
    }
  );
  const writes = [];
  const legacyWrites = [];
  for (const name of ['updateActor', 'updateSpot']) {
    const update = store[name].bind(store);
    store[name] = async (...args) => {
      legacyWrites.push({ name, args });
      return update(...args);
    };
  }
  const cas = store.compareExchangeAuthority.bind(store);
  store.compareExchangeAuthority = async (...args) => {
    if (args[2].kind === 'rebindOwnerLease') writes.push(args);
    return cas(...args);
  };
  t.after(async () => {
    lifecycle.dispose();
    await runtime.stop();
    assert.equal(timers.size, 0);
  });
  return {
    clock: {
      now: () => now,
      utcNow: () => now,
      setTimeout(callback, delay) {
        const timer = { callback, at: now + delay };
        timers.add(timer);
        return timer;
      },
      clearTimeout(timer) {
        timers.delete(timer);
      }
    },
    store,
    descriptor,
    runtime,
    lifecycle,
    execution,
    key,
    authority,
    originalOwner,
    writes,
    legacyWrites,
    cas,
    discarded: () => discarded,
    async addActor(actorId, objectGeneration = provider ? 1n : 2n, steadyReady = () => true) {
      const actor = { actorId, objectGeneration, meshName: 'play', nodeRid: rid };
      assert.equal((await lifecycle.claimActor('player', actorId, rid)).status, 'claimed');
      await lifecycle.setActorRef('player', actorId, actor, 1n);
      const snapshot = await publishInitialActorAuthority(store, {
        actorType: 'player',
        actor,
        meshName: 'play',
        ownerNodeGeneration: 1n,
        owner: runtime.currentOwnerToken,
        spotId: String(rid),
        spotGeneration: 1n,
        spotKind: internal.ZLinkSpotKind.Entry,
        requestBytes: Buffer.from('creation request')
      });
      const actorKey = encodeAuthorityKey('actor', actorId);
      lifecycle.confirmAuthority?.(actorKey, snapshot);
      const owner = {};
      let disposed = 0;
      lifecycle.bindActorExecution(actorId, owner);
      lifecycle.trackExecution(owner, steadyReady, () => {
        disposed++;
      });
      return { key: actorKey, execution: owner, discarded: () => disposed };
    },
    setNow(value) {
      now = value;
    },
    async outage(at = 200) {
      legacyWrites.length = 0;
      now = at;
      lease.renewOwnerLease = async () => {
        throw new Error('Store unavailable');
      };
      assert.equal(await runtime.renewOwnerLeaseOnce(), false);
    },
    async renew(expired = false, at = expired ? 1200 : 300) {
      now = at;
      if (expired) utc = 1001;
      lease.renewOwnerLease = (...args) => store.renewOwnerLease(...args);
      return runtime.renewOwnerLeaseOnce();
    },
    publishRuntime(state = internal.ZLinkFrameworkRuntimeState.Preparing) {
      return runtime.writeMeshNode(
        { ...descriptor(runtime.currentOwnerToken), state },
        internal.ZLinkLocationWriteIntent.Renew
      );
    },
    publish() {
      return store
        .updateMeshNode(
          descriptor(runtime.currentOwnerToken),
          internal.ZLinkInternalMeshNodeWriteIntent.RecoveryClaim
        )
        .then((result) => {
          assert.equal(result.status, 'stored');
        });
    },
    tick(value) {
      now = value;
      for (const timer of [...timers])
        if (timer.at <= now) {
          timers.delete(timer);
          timer.callback();
        }
    },
    expire() {
      utc += 1001;
    },
    lease
  };
}

for (const provider of [false, true]) {
  test(`Preserve recovery uses the new host lease for relocation source fencing (${provider})`, async (t) => {
    const {
      ZLinkActorRuntimeState
    } = require('../../packages/framework/dist/runtime/actors/actor-runtime-state');
    const { DefaultZLinkActorManager } = require('../../packages/framework/dist/runtime/actors');
    const {
      ZLinkActorTransferRuntime
    } = require('../../packages/framework/dist/runtime/host/actor-transfer-runtime');
    const s = await fixture(t, provider);
    const rid = s.authority.allocation.descriptor.rid;
    const actor = { context: { actorId: 'recovery-actor' } };
    const state = new ZLinkActorRuntimeState('recovery-actor');
    state.rememberMeshName('play');
    state.setNativeActorRef({ actorId: 'recovery-actor', generation: 1n, nodeRid: rid });
    DefaultZLinkActorManager.prototype.adoptCreatedAuthority.call(
      { states: new Map([['recovery-actor', state]]), options: {} },
      'recovery-actor',
      s.authority
    );
    state.installBoundSessionBinding({
      bindingGeneration: 1n,
      sessionOwnerNodeGeneration: 1n,
      sessionOwnerId: 'session-owner',
      sessionOwnerLeaseGeneration: 17n,
      sessionRid: RoutingId.from('session'),
      sessionNodeRid: RoutingId.from('session-node'),
      targetNodeRid: RoutingId.from('session-node'),
      routerChannelId: 'router'
    });
    const requests = [];
    let staleOwner;
    const transfer = new ZLinkActorTransferRuntime({
      currentOwner: () => staleOwner ?? s.runtime.currentOwnerToken,
      authorityStore: () => s.store,
      primaryMeshNode: () => ({ status: () => ({ routingId: rid, lifecycleGeneration: 1n }) }),
      sessionRelocationWire: () => ({
        requestSessionRelocationSeal: async (_channel, _rid, request) => {
          requests.push(request);
          return { sealResult: 'bindingAbsent' };
        }
      })
    });
    await s.outage();
    assert.equal(await s.renew(true), true);
    await s.publish();
    await s.lifecycle.reclaimOwnerRows();
    assert.equal(s.runtime.executionAllowed(s.execution), true);
    assert.notDeepEqual(s.runtime.currentOwnerToken, s.originalOwner);
    await transfer.sealBoundSessionRoute(
      actor,
      state,
      undefined,
      { high: 1n, low: 2n },
      { rid, lifecycleGeneration: 1n }
    );
    assert.equal(requests.length, 1);
    assert.equal(
      requests[0].actor.ownerLeaseGeneration,
      s.runtime.currentOwnerToken.leaseGeneration
    );
    assert.equal(
      requests[0].coordinator.leaseGeneration,
      s.runtime.currentOwnerToken.leaseGeneration
    );
    assert.equal(requests[0].session.sessionOwnerLeaseGeneration, 17n);
    const currentOwner = s.runtime.currentOwnerToken;
    staleOwner = { ...currentOwner, leaseGeneration: currentOwner.leaseGeneration + 1n };
    await assert.rejects(
      transfer.sealBoundSessionRoute(
        actor,
        state,
        undefined,
        { high: 1n, low: 3n },
        { rid, lifecycleGeneration: 1n }
      ),
      /source fence is stale/u
    );
    assert.equal(requests.length, 1, 'a mismatched Store lease must still be rejected');
    state.retireBoundSessionBinding(state.boundSession);
    const {
      ZLinkRemoteBoundSessionRelay
    } = require('../../packages/framework/dist/runtime/host/remote-bound-session-relay');
    const responses = [];
    const relay = new ZLinkRemoteBoundSessionRelay({
      currentOwner: () => s.runtime.currentOwnerToken,
      actorManager: () => ({ getState: () => state }),
      actorSessionNode: () => ({}),
      streamBindingRuntime: () => ({
        sendLocalBoundSessionResponse: async () => false,
        sendNativeBoundSessionResponse: async (_node, actorRef) => {
          responses.push(actorRef);
        }
      })
    });
    await relay.sendActorResponse(actor, 'Reply', 1n, {}, { metadata: new Map() });
    assert.equal(responses[0].ownerLeaseGeneration, s.runtime.currentOwnerToken.leaseGeneration);
    assert.equal(responses[0].ownershipGeneration, s.authority.authorityOwnerGeneration);
  });
  for (const kind of ['actor', 'user_spot', 'instance_spot']) {
    for (const [deadline, renewedAt, open] of [
      ['ahead', 300, true],
      ['recorded by its timer', 1050, false],
      ['passed before its timer ran', 1050, false]
    ])
      test(`Preserve renew keeps token and waits for both confirmations with the admission deadline ${deadline} (${provider}/${kind})`, async (t) => {
        const s = await fixture(t, provider, kind);
        await s.outage();
        if (deadline === 'recorded by its timer') s.tick(1000);
        assert.equal(await s.renew(false, renewedAt), true);
        assert.equal(s.runtime.currentOwnerToken.leaseGeneration, s.originalOwner.leaseGeneration);
        assert.equal(s.runtime.executionAllowed(s.execution), open);
        assert.equal(s.runtime.boundExecutionUsable, open);
        const publication = deferred();
        const operation = s.lifecycle.reclaimOwnerRows(publication.promise);
        assert.equal(s.runtime.executionAllowed(s.execution), open);
        assert.equal(s.runtime.boundExecutionUsable, open);
        publication.resolve();
        await operation;
        assert.equal(s.runtime.executionAllowed(s.execution), true);
        assert.equal(s.runtime.boundExecutionUsable, true);
        assert.equal(s.writes.length, 0);
        assert.equal(s.discarded(), 0);
      });
    test(`Preserve submits exact CAS before descriptor reply and excludes reclaim (${provider}/${kind})`, async (t) => {
      const s = await fixture(t, provider, kind);
      const identity = s.execution.binding.identity;
      await s.outage();
      assert.equal(await s.renew(true), true);
      await s.publish(); // Commit is visible while the descriptor reply is held.
      const publication = deferred(),
        submitted = deferred();
      s.store.compareExchangeAuthority = async (...args) => {
        if (args[2].kind !== 'rebindOwnerLease') return s.cas(...args);
        s.writes.push(args);
        const result = await s.cas(...args);
        submitted.resolve();
        return result;
      };
      const operation = s.lifecycle.reclaimOwnerRows(publication.promise);
      await submitted.promise;
      assert.equal(s.runtime.executionAllowed(s.execution), false);
      assert.equal(s.writes.length, 1);
      assert.equal(s.writes[0][1].value, s.authority.storeVersion.value);
      assert.equal(s.writes[0][2].kind, 'rebindOwnerLease');
      publication.resolve();
      await operation;
      assert.equal(s.writes.length, 1);
      assert.deepEqual(s.legacyWrites, []);
      const current = await s.store.readAuthority(s.key);
      assert.equal(current.objectGeneration, s.authority.objectGeneration);
      assert.equal(current.authorityOwnerGeneration, s.authority.authorityOwnerGeneration);
      assert.deepEqual(current.allocation, s.authority.allocation);
      assert.equal(s.runtime.executionAllowed(s.execution), true);
      assert.equal(s.execution.binding.identity, identity);
      assert.equal(s.execution.binding.sequence, 7n);
      assert.equal(s.discarded(), 0);
    });
  }
  for (const offset of [0, 1]) {
    test(`Preserve submission timeout boundary T${offset ? '+1' : ''} (${provider})`, async (t) => {
      const s = await fixture(t, provider);
      await s.outage();
      await s.renew(true);
      await s.publish();
      s.setNow(1250 + offset);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.writes.length, offset ? 0 : 1);
      if (offset)
        assert.throws(() => s.runtime.executionAllowed(s.execution), {
          kind: internal.ZLinkFrameworkErrorKind.NotFound
        });
      else assert.equal(s.runtime.executionAllowed(s.execution), true);
      assert.equal(s.discarded(), offset);
    });
  }
  for (const damage of ['version', 'missing', 'owner', 'incarnation', 'lifecycle']) {
    test(`Preserve rejects ${damage} and subsequent reclaim cannot revive it (${provider})`, async (t) => {
      const s = await fixture(t, provider);
      await s.outage();
      await s.renew(true);
      await s.publish();
      const read = s.store.readAuthority.bind(s.store);
      s.store.readAuthority = async (...args) => {
        const current = await read(...args);
        if (args[0].value !== s.key.value || current.kind !== 'snapshot') return current;
        if (damage === 'missing') return { kind: 'missing', storeNow: current.storeNow };
        if (damage === 'version')
          return { ...current, storeVersion: { value: 'different-version' } };
        if (damage === 'owner') return { ...current, ownerId: 'another-owner' };
        if (damage === 'incarnation')
          return { ...current, objectGeneration: current.objectGeneration + 1n };
        return {
          ...current,
          allocation: { ...current.allocation, descriptorLifecycleGeneration: 2n }
        };
      };
      await s.lifecycle.reclaimOwnerRows();
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.writes.length, 0);
      assert.deepEqual(s.legacyWrites, []);
      assert.equal(s.discarded(), 1);
      assert.throws(() => s.runtime.executionAllowed(s.execution), {
        kind: internal.ZLinkFrameworkErrorKind.NotFound
      });
      assert.equal((await read(s.key)).storeVersion.value, s.authority.storeVersion.value);
    });
  }
  test(`Preserve cannot resume a CAS reply at T (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    await s.outage();
    await s.renew(true);
    await s.publish();
    const reply = deferred(),
      submitted = deferred();
    s.store.compareExchangeAuthority = async (...args) => {
      if (args[2].kind !== 'rebindOwnerLease') return s.cas(...args);
      s.writes.push(args);
      const result = await s.cas(...args);
      submitted.resolve();
      await reply.promise;
      return result;
    };
    const operation = s.lifecycle.reclaimOwnerRows();
    await submitted.promise;
    assert.equal(s.runtime.executionAllowed(s.execution), false);
    s.setNow(1300);
    reply.resolve();
    await operation;
    assert.throws(() => s.runtime.executionAllowed(s.execution), {
      kind: internal.ZLinkFrameworkErrorKind.NotFound
    });
    assert.equal(s.discarded(), 1);
    assert.equal(s.writes.length, 1);
  });
}

for (const provider of [false, true]) {
  test(`Preserve descriptor alone cannot open a pending CAS (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    await s.outage();
    await s.renew(true);
    const publication = s.publish();
    const reply = deferred(),
      submitted = deferred();
    s.store.compareExchangeAuthority = async (...args) => {
      if (args[2].kind !== 'rebindOwnerLease') return s.cas(...args);
      s.writes.push(args);
      const result = await s.cas(...args);
      submitted.resolve();
      await reply.promise;
      return result;
    };
    const operation = s.lifecycle.reclaimOwnerRows(publication);
    await submitted.promise;
    await publication;
    assert.equal(s.runtime.executionAllowed(s.execution), false);
    reply.resolve();
    await operation;
    assert.equal(s.runtime.executionAllowed(s.execution), true);
    assert.equal(s.writes.length, 1);
  });
  test(`Preserve replaced owner token is terminal without another claim (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    await s.outage();
    s.expire();
    assert.equal((await s.store.claimOwnerLease(s.originalOwner.ownerId, 1000)).kind, 'claimed');
    let claims = 0;
    s.lease.claimOwnerLease = async (...args) => {
      claims++;
      return s.store.claimOwnerLease(...args);
    };
    assert.equal(await s.renew(), false);
    assert.equal(claims, 0);
    assert.equal(s.runtime.ownerLeaseUsable, false);
    assert.equal(s.discarded(), 1);
    assert.throws(() => s.runtime.executionAllowed(s.execution), {
      kind: internal.ZLinkFrameworkErrorKind.NotFound
    });
  });
  test(`Preserve definite descriptor rejection discards the object (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    await s.outage();
    await s.renew(true);
    await s.publish();
    const {
      ZLinkMeshNodeDescriptorConflictException
    } = require('../../packages/framework/dist/runtime/spots/spot-node-runtime-manager');
    await assert.rejects(
      s.lifecycle.reclaimOwnerRows(
        Promise.reject(new ZLinkMeshNodeDescriptorConflictException('descriptor rejected'))
      ),
      /descriptor rejected/
    );
    assert.equal(s.discarded(), 1);
    assert.throws(() => s.runtime.executionAllowed(s.execution), {
      kind: internal.ZLinkFrameworkErrorKind.NotFound
    });
  });
  test(`Preserve heartbeat reuses a confirmed CAS after an unconfirmed publication (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    await s.outage();
    await s.renew(true);
    await s.publish();
    const publication = deferred(),
      submitted = deferred();
    s.store.compareExchangeAuthority = async (...args) => {
      if (args[2].kind !== 'rebindOwnerLease') return s.cas(...args);
      s.writes.push(args);
      const result = await s.cas(...args);
      submitted.resolve();
      return result;
    };
    const first = s.lifecycle.reclaimOwnerRows(publication.promise);
    await submitted.promise;
    publication.reject(new Error('publication response unavailable'));
    await assert.rejects(first, /publication response unavailable/);
    assert.equal(s.runtime.executionAllowed(s.execution), false);
    await s.lifecycle.reclaimOwnerRows();
    assert.equal(s.writes.length, 1);
    assert.equal(s.runtime.executionAllowed(s.execution), true);
  });
}

for (const provider of [false, true]) {
  test(`Preserve actual descriptor submission starts CAS before its reply (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    await s.outage();
    await s.renew(true);
    const reply = deferred(),
      submitted = deferred(),
      descriptorCommitted = deferred();
    t.after(() => reply.resolve());
    const update = s.store.updateMeshNode.bind(s.store);
    s.store.updateMeshNode = async (...args) => {
      const result = await update(...args);
      if (result.status === 'stored') {
        descriptorCommitted.resolve();
        await reply.promise;
      }
      return result;
    };
    s.store.compareExchangeAuthority = async (...args) => {
      if (args[2].kind !== 'rebindOwnerLease') return s.cas(...args);
      s.writes.push(args);
      const result = await s.cas(...args);
      submitted.resolve();
      return result;
    };
    const publication = s.publishRuntime();
    await Promise.all([submitted.promise, descriptorCommitted.promise]);
    assert.equal(s.writes.length, 1);
    assert.equal(s.runtime.executionAllowed(s.execution), false);
    reply.resolve();
    await publication;
    await s.lifecycle.reclaimOwnerRows();
    assert.equal(s.runtime.executionAllowed(s.execution), true);
    assert.equal(s.writes.length, 1);
  });
  test(`Preserve descriptor confirmation at T cannot reopen execution (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    await s.outage();
    await s.renew(true);
    await s.publish();
    const publication = deferred(),
      submitted = deferred();
    s.store.compareExchangeAuthority = async (...args) => {
      if (args[2].kind !== 'rebindOwnerLease') return s.cas(...args);
      s.writes.push(args);
      const result = await s.cas(...args);
      submitted.resolve();
      return result;
    };
    const operation = s.lifecycle.reclaimOwnerRows(publication.promise);
    await submitted.promise;
    s.setNow(1300);
    publication.resolve();
    await operation;
    assert.throws(() => s.runtime.executionAllowed(s.execution), {
      kind: internal.ZLinkFrameworkErrorKind.NotFound
    });
    assert.equal(s.discarded(), 1);
  });
}

for (const provider of [false, true]) {
  for (const failure of ['invalid-new-lease', 'foreign-owner', 'new-lifecycle']) {
    test(`Preserve Store rejects ${failure} with the same retained fence (${provider})`, async (t) => {
      const s = await fixture(t, provider);
      await s.outage();
      await s.renew(true);
      const owner = s.runtime.currentOwnerToken;
      let targetOwner = owner;
      if (failure === 'invalid-new-lease') await s.store.releaseOwnerLease(owner);
      else if (failure === 'new-lifecycle') {
        assert.equal(
          (
            await s.store.updateMeshNode(
              { ...s.descriptor(owner), lifecycleGeneration: 2n },
              internal.ZLinkInternalMeshNodeWriteIntent.RecoveryClaim
            )
          ).status,
          'stored'
        );
      } else {
        const foreign = await s.store.claimOwnerLease('foreign-owner', 1000);
        assert.equal(foreign.kind, 'claimed');
        targetOwner = foreign.token;
      }
      const {
        rewriteActorAuthorityOwner
      } = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
      const mutation = {
        kind: 'rebindOwnerLease',
        expectedOwner: s.originalOwner,
        targetOwner,
        payload: rewriteActorAuthorityOwner(s.authority.payload, targetOwner)
      };
      if (failure === 'foreign-owner')
        await assert.rejects(s.cas(s.key, s.authority.storeVersion, mutation), TypeError);
      else assert.equal((await s.cas(s.key, s.authority.storeVersion, mutation)).kind, 'conflict');
      assert.equal(
        (await s.store.readAuthority(s.key)).storeVersion.value,
        s.authority.storeVersion.value
      );
    });
  }
}

for (const provider of [false, true]) {
  test(`Preserve completion keeps the last successful lease start after a failed heartbeat (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    await s.outage();
    await s.renew();
    const publication = deferred();
    const recovery = s.lifecycle.reclaimOwnerRows(publication.promise);
    s.setNow(500);
    s.lease.renewOwnerLease = async () => {
      throw new Error('heartbeat unavailable');
    };
    assert.equal(await s.runtime.renewOwnerLeaseOnce(), false);
    publication.resolve();
    await recovery;
    const {
      inspectRuntime
    } = require('../../packages/framework/dist/runtime/internal-observation');
    assert.equal(s.runtime[inspectRuntime]().lastSuccessfulLeaseStartedAtMs, 300);
  });
}

for (const provider of [false, true]) {
  test(`Preserve cannot resume a CAS confirmed for a superseded local lease (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    await s.outage();
    await s.renew(true);
    await s.publish();
    const reply = deferred(),
      submitted = deferred();
    s.store.compareExchangeAuthority = async (...args) => {
      if (args[2].kind !== 'rebindOwnerLease') return s.cas(...args);
      s.writes.push(args);
      const result = await s.cas(...args);
      submitted.resolve();
      await reply.promise;
      return result;
    };
    const operation = s.lifecycle.reclaimOwnerRows();
    await submitted.promise;
    const owner = s.runtime.currentOwnerToken;
    s.setNow(2300);
    s.expire();
    assert.equal(await s.runtime.renewOwnerLeaseOnce(), true);
    assert.notEqual(s.runtime.currentOwnerToken.leaseGeneration, owner.leaseGeneration);
    reply.resolve();
    await operation;
    assert.throws(() => s.runtime.executionAllowed(s.execution), {
      kind: internal.ZLinkFrameworkErrorKind.NotFound
    });
    assert.equal(s.discarded(), 1);
    assert.equal(s.writes.length, 1);
  });
}

for (const provider of [false, true]) {
  test(`Preserve heartbeat confirms an indeterminate CAS without resubmission (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    await s.outage();
    await s.renew(true);
    await s.publish();
    const read = s.store.readAuthority.bind(s.store);
    let reads = 0;
    s.store.readAuthority = async (...args) => {
      if (args[0].value === s.key.value && ++reads === 2)
        throw new Error('confirmation unavailable');
      return read(...args);
    };
    s.store.compareExchangeAuthority = async (...args) => {
      if (args[2].kind !== 'rebindOwnerLease') return s.cas(...args);
      s.writes.push(args);
      await s.cas(...args);
      throw new Error('CAS reply unavailable');
    };
    await assert.rejects(s.lifecycle.reclaimOwnerRows(), /confirmation unavailable/);
    assert.equal(s.runtime.executionAllowed(s.execution), false);
    await s.lifecycle.reclaimOwnerRows();
    assert.equal(s.runtime.executionAllowed(s.execution), true);
    assert.equal(s.discarded(), 0);
    assert.equal(s.writes.length, 1);
  });
}

for (const provider of [false, true]) {
  test(`Preserve resumes each object independently and keeps the pending object's original T (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    const other = await s.addActor('second-recovery-actor');
    await s.outage();
    await s.renew(true);
    await s.publish();
    const reply = deferred(),
      pendingSubmitted = deferred(),
      otherSubmitted = deferred();
    s.store.compareExchangeAuthority = async (...args) => {
      if (args[2].kind !== 'rebindOwnerLease') return s.cas(...args);
      s.writes.push(args);
      const result = await s.cas(...args);
      if (args[0].value === s.key.value) {
        pendingSubmitted.resolve();
        await reply.promise;
      } else otherSubmitted.resolve();
      return result;
    };
    const operation = s.lifecycle.reclaimOwnerRows();
    await Promise.all([pendingSubmitted.promise, otherSubmitted.promise]);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(s.runtime.executionAllowed(s.execution), false);
    assert.equal(s.runtime.executionAllowed(other.execution), true);
    s.setNow(1200);
    assert.equal(await s.runtime.renewOwnerLeaseOnce(), true);
    s.tick(1300);
    assert.throws(() => s.runtime.executionAllowed(s.execution), {
      kind: internal.ZLinkFrameworkErrorKind.NotFound
    });
    assert.equal(s.runtime.executionAllowed(other.execution), true);
    assert.equal(s.discarded(), 1);
    assert.equal(other.discarded(), 0);
    reply.resolve();
    await operation;
    assert.equal(s.writes.length, 2);
    assert.deepEqual(s.legacyWrites, []);
    assert.throws(() => s.runtime.executionAllowed(s.execution), {
      kind: internal.ZLinkFrameworkErrorKind.NotFound
    });
    assert.equal(s.runtime.executionAllowed(other.execution), true);
  });
}

for (const provider of [false, true]) {
  test(`Preserve checks lifecycle and the current lease while a descriptor for an intermediate lease is visible (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    // A renew that finds the lease expired outside a Store outage ends every execution
    // (Location runtime §5), so the preserved object is created under the intermediate lease.
    await s.renew(true, 300);
    await s.publish();
    const actor = await s.addActor('intermediate-lease-actor');
    await s.outage(400);
    s.expire();
    assert.equal(await s.renew(false, 1400), true);
    const owner = s.runtime.currentOwnerToken;
    const descriptorReply = deferred(),
      submitted = deferred();
    const update = s.store.updateMeshNode.bind(s.store);
    s.store.updateMeshNode = async (...args) => {
      if (args[1] === internal.ZLinkInternalMeshNodeWriteIntent.RecoveryClaim)
        await descriptorReply.promise;
      return update(...args);
    };
    s.store.compareExchangeAuthority = async (...args) => {
      if (args[2].kind !== 'rebindOwnerLease') return s.cas(...args);
      s.writes.push(args);
      const result = await s.cas(...args);
      submitted.resolve();
      return result;
    };
    const publication = s.publishRuntime();
    await submitted.promise;
    assert.equal(s.runtime.executionAllowed(actor.execution), false);
    descriptorReply.resolve();
    await publication;
    await s.lifecycle.reclaimOwnerRows();
    assert.equal(
      (await s.store.readAuthority(actor.key)).ownerLeaseGeneration,
      owner.leaseGeneration
    );
    assert.equal(s.runtime.executionAllowed(actor.execution), true);
    assert.equal(s.writes.length, 1);
    assert.deepEqual(s.legacyWrites, []);
  });
}

for (const provider of [false, true]) {
  test(`Preserve late CAS confirmation does not overwrite a replacement incarnation's fence (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    await s.outage();
    await s.renew(true);
    await s.publish();
    const reply = deferred(),
      submitted = deferred();
    s.store.compareExchangeAuthority = async (...args) => {
      if (args[2].kind !== 'rebindOwnerLease') return s.cas(...args);
      s.writes.push(args);
      const result = await s.cas(...args);
      submitted.resolve();
      await reply.promise;
      return result;
    };
    const operation = s.lifecycle.reclaimOwnerRows();
    await submitted.promise;
    s.runtime.discardExecution(s.execution);
    // Its last write waits for the pending replacement, so another owner replaces the object here.
    const released = s.lifecycle.releaseActor('player', 'recovery-actor').catch(() => undefined);
    while (s.lifecycle.actorLocationSnapshot('recovery-actor') !== undefined)
      await new Promise(setImmediate);
    const row = await s.store.resolveActor({ meshName: 'play', actorId: 'recovery-actor' });
    if (row !== undefined) {
      assert.equal(
        (await s.runtime.writeActor(row, internal.ZLinkLocationWriteIntent.Takeover)).status,
        'stored'
      );
      assert.equal(
        await s.runtime.removeActor(
          { meshName: 'play', actorId: 'recovery-actor' },
          s.runtime.currentOwnerToken.leaseGeneration
        ),
        'stored'
      );
    }
    const prior = await s.store.readAuthority(s.key);
    if (prior.kind === 'snapshot')
      assert.equal((await s.cas(s.key, prior.storeVersion, { kind: 'delete' })).kind, 'deleted');
    let factory;
    const track = s.runtime.trackExecution.bind(s.runtime);
    s.runtime.trackExecution = (owner, ready, discard, capture) => {
      factory = capture;
      return track(owner, ready, discard, capture);
    };
    const replacement = await s.addActor('recovery-actor', 2n);
    const current = await s.store.readAuthority(s.key);
    assert.equal(current.kind, 'snapshot');
    assert.notEqual(current.objectGeneration, s.authority.objectGeneration);
    s.legacyWrites.length = 0;
    reply.resolve();
    await operation;
    await released;
    assert.equal(typeof factory, 'function');
    const proof = factory(new WeakRef(replacement.execution));
    assert.equal(proof.incarnation.objectGeneration, current.objectGeneration);
    assert.equal(proof.incarnation.authorityOwnerGeneration, current.authorityOwnerGeneration);
    assert.throws(() => s.runtime.executionAllowed(s.execution), {
      kind: internal.ZLinkFrameworkErrorKind.NotFound
    });
    assert.equal(s.runtime.executionAllowed(replacement.execution), true);
    assert.deepEqual(s.legacyWrites, []);
  });
}

for (const provider of [false, true]) {
  for (const kind of ['actor', 'user_spot', 'instance_spot']) {
    test(`Preserve uses the confirmed fence after a claim without an outage (${provider}/${kind})`, async (t) => {
      const s = await fixture(t, provider, kind);
      assert.equal(await s.renew(true, 1100), true);
      await s.publish();
      await s.lifecycle.reclaimOwnerRows();
      const object =
        kind === 'actor'
          ? await s.addActor('post-claim-actor')
          : await addScaleSpot(s, 'post-claim', kind);
      const current = await s.store.readAuthority(object.key);
      assert.equal(current.ownerLeaseGeneration, s.runtime.currentOwnerToken.leaseGeneration);
      const writes = s.writes.length;
      await s.outage(1200);
      assert.equal(await s.renew(false, 1300), true);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionAllowed(object.execution), true);
      assert.equal(object.discarded(), 0);
      assert.equal(s.writes.length, writes);
      assert.deepEqual(s.legacyWrites, []);
    });
  }
}

for (const provider of [false, true]) {
  for (const kind of ['actor', 'user_spot', 'instance_spot']) {
    for (const expired of [false, true]) {
      const name = `Preserve follows an own write that completes during the outage (${provider}/${kind}/expired=${expired})`;
      test(name, async (t) => {
        const s = await fixture(t, provider, kind);
        await s.outage();
        const stored = await s.cas(s.key, s.authority.storeVersion, {
          kind: 'put',
          generationTransition: 'preserve',
          payload: s.authority.payload
        });
        assert.equal(stored.kind, 'stored');
        s.lifecycle.confirmAuthority(s.key, { ...stored, kind: 'snapshot' });
        assert.equal(await s.renew(expired), true);
        await s.publish();
        await s.lifecycle.reclaimOwnerRows();
        assert.equal(s.runtime.executionAllowed(s.execution), true);
        assert.equal(s.discarded(), 0);
        assert.deepEqual(
          s.writes.map(([, version]) => version.value),
          expired ? [stored.storeVersion.value] : []
        );
      });
    }
  }
}

/** Submits one own write and keeps its reply after the Store applied it. */
function holdReply(t, s, payload) {
  const [applied, reply] = [deferred(), deferred()];
  const submission = t.mock.method(s.store, 'compareExchangeAuthority', async (...args) => {
    const result = await s.cas(...args);
    applied.resolve();
    await reply.promise;
    return result;
  });
  const write = s.lifecycle.writeAuthority(s.key, s.authority.storeVersion, {
    kind: 'put',
    generationTransition: 'preserve',
    payload
  });
  submission.mock.restore();
  return { applied: applied.promise, reply, write };
}

/** Resolves when a confirmation that waited for an own write opened or discarded the object. */
async function decided(s, execution = s.execution) {
  while (s.runtime.executionDecision(execution) === 'paused') await new Promise(setImmediate);
}

/** A wait that never ends fails before the limit of the test, and says where it stopped. */
async function reached(stage, condition) {
  const until = Date.now() + 10_000;
  while (!condition()) {
    assert.ok(Date.now() < until, `stopped while waiting: ${stage}`);
    await new Promise(setImmediate);
  }
}

/** Holds the reply of the next authority read, of one key when given, after the Store answered. */
function holdRead(t, store, key) {
  const read = store.readAuthority.bind(store);
  const [started, reply] = [deferred(), deferred()];
  const reads = t.mock.method(store, 'readAuthority', async (...args) => {
    if (key !== undefined && args[0].value !== key.value) return read(...args);
    reads.mock.restore();
    const current = await read(...args);
    started.resolve();
    await reply.promise;
    return current;
  });
  return { started: started.promise, reply };
}

/** The same authority in another lifecycle state: a write that changes the content. */
function changedPayload(kind, { payload, objectGeneration }) {
  if (kind === 'actor')
    return encodeActorAuthorityIdentity({
      ...decodeActorAuthorityIdentity(payload, objectGeneration),
      state: 'closing'
    });
  if (kind === 'instance_spot')
    return encodeServiceInstanceAuthorityPayload({
      ...decodeServiceInstanceAuthorityPayload(payload),
      state: 'closing'
    });
  const { kind: _kind, ...spot } = decodeServiceReadySpotAuthority(payload);
  return encodeServiceUserSpotAuthorityPayload({ ...spot, state: 'closing' });
}

for (const provider of [false, true]) {
  for (const kind of ['actor', 'user_spot', 'instance_spot']) {
    const label = `${provider}/${kind}`;
    const put = async (s, payload) => {
      const { storeVersion } = await s.store.readAuthority(s.key);
      const stored = await s.cas(s.key, storeVersion, {
        kind: 'put',
        generationTransition: 'preserve',
        payload
      });
      assert.equal(stored.kind, 'stored');
      return { ...stored, kind: 'snapshot' };
    };

    test(`Preserve renew adopts a version that alone changed (${label})`, async (t) => {
      const s = await fixture(t, provider, kind);
      await s.outage();
      const stored = await put(s, s.authority.payload);
      assert.equal(await s.renew(), true);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionAllowed(s.execution), true);
      // Token replacement still requires the exact version, so it proves which one was recorded.
      await s.outage(400);
      assert.equal(await s.renew(true, 1400), true);
      await s.publish();
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionAllowed(s.execution), true);
      assert.deepEqual(
        s.writes.map(([, version]) => version.value),
        [stored.storeVersion.value]
      );
      assert.equal(s.discarded(), 0);
    });

    for (const { name, writes, reads, discarded = 0 } of [
      { name: 'an own write between its reads', writes: 1, reads: 2 },
      { name: 'consecutive own writes between its reads', writes: 3, reads: 4 },
      { name: 'an own write recorded after its first read', late: true, reads: 2 },
      { name: 'foreign content', foreign: true, reads: 2, discarded: 1 }
    ].map((scenario) => ({ writes: 0, ...scenario }))) {
      test(`Preserve renew settles ${name} (${label})`, async (t) => {
        const s = await fixture(t, provider, kind);
        await s.outage();
        const payloads = [changedPayload(kind, s.authority), s.authority.payload];
        const early = writes === 0 ? await put(s, payloads[0]) : undefined;
        assert.equal(await s.renew(), true);
        const read = s.store.readAuthority.bind(s.store);
        let count = 0;
        const authorityRead = t.mock.method(s.store, 'readAuthority', async (...args) => {
          const observed = await read(...args);
          const index = count++;
          // The next own write lands after this read was answered and before it is compared.
          if (index < writes) {
            const stored = await s.cas(s.key, observed.storeVersion, {
              kind: 'put',
              generationTransition: 'preserve',
              payload: payloads[index % 2]
            });
            s.lifecycle.recordAuthorityWrite(s.key, { ...stored, kind: 'snapshot' });
          } else if (index === 1 && discarded === 0 && early !== undefined)
            s.lifecycle.recordAuthorityWrite(s.key, early);
          return observed;
        });
        const recovery = s.lifecycle.reclaimOwnerRows();
        await recovery;
        authorityRead.mock.restore();
        // A discarded object is read once more by its authority cleanup.
        assert.equal(discarded === 0 ? count : Math.min(count, reads), reads);
        assert.equal(s.discarded(), discarded);
        assert.equal(
          s.runtime.executionDecision(s.execution),
          discarded === 0 ? 'allowed' : 'lost'
        );
      });
    }

    for (const ending of ['arrives late', 'is lost', 'never arrives'])
      test(`Preserve renew never settles an own write whose reply ${ending} (${label})`, async (t) => {
        const s = await fixture(t, provider, kind);
        await s.outage();
        const own = holdReply(t, s, changedPayload(kind, s.authority));
        await own.applied;
        assert.equal(await s.renew(), true);
        await s.lifecycle.reclaimOwnerRows();
        assert.equal(s.discarded(), 0);
        assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
        assert.equal(s.runtime.ownerLeaseRecoveryRequired, true);
        if (ending === 'never arrives') {
          // The renewal at 300 ends admission at 1200 and moves T to 1500.
          s.tick(1200);
          assert.equal(s.runtime.executionDecision(s.execution), 'paused');
          s.tick(1500);
          assert.equal(s.runtime.executionDecision(s.execution), 'lost');
          own.reply.resolve();
          await own.write;
          return;
        }
        if (ending === 'is lost') {
          own.reply.reject(new Error('Store reply lost'));
          await assert.rejects(own.write, /Store reply lost/);
        } else {
          own.reply.resolve();
          await own.write;
        }
        assert.equal(await s.renew(false, 400), true);
        await s.lifecycle.reclaimOwnerRows();
        // Without a reply the Store and the memory of this host stay different.
        assert.equal(
          s.runtime.executionDecision(s.execution),
          ending === 'is lost' ? 'lost' : 'allowed'
        );
      });

    for (const later of ['write', 'readback'])
      test(`own authority results are recorded in Store order before a later ${later} (${label})`, async (t) => {
        const s = await fixture(t, provider, kind);
        const turns = async () => {
          for (let turn = 0; turn < 20; turn++) await new Promise(setImmediate);
        };
        const pending = [];
        if (later === 'write') {
          const first = holdReply(t, s, changedPayload(kind, s.authority));
          await first.applied;
          const { storeVersion } = await s.store.readAuthority(s.key);
          pending.push(
            first.write,
            s.lifecycle.writeAuthority(s.key, storeVersion, {
              kind: 'put',
              generationTransition: 'preserve',
              payload: s.authority.payload
            })
          );
          // Long enough for the second write to finish if nothing held it back.
          await turns();
          first.reply.resolve();
        } else {
          const read = s.store.readAuthority.bind(s.store);
          const [observed, reply] = [deferred(), deferred()];
          const readback = t.mock.method(s.store, 'readAuthority', async (...args) => {
            const current = await read(...args);
            observed.resolve();
            await reply.promise;
            return current;
          });
          pending.push(s.lifecycle.readBackAuthority(s.key));
          readback.mock.restore();
          await observed.promise;
          pending.push(
            s.lifecycle.writeAuthority(s.key, s.authority.storeVersion, {
              kind: 'put',
              generationTransition: 'preserve',
              payload: changedPayload(kind, s.authority)
            })
          );
          await turns();
          reply.resolve();
        }
        const [, result] = await Promise.all(pending);
        assert.equal(result.kind, 'stored');
        // Token replacement requires the exact version that the Store applied last.
        await s.outage();
        assert.equal(await s.renew(true, 1200), true);
        await s.publish();
        await s.lifecycle.reclaimOwnerRows();
        assert.deepEqual(
          s.writes.map(([, version]) => version.value),
          [result.storeVersion.value]
        );
      });

    test(`Preserve renew compares only a settled relocation record (${label})`, async (t) => {
      const s = await fixture(t, provider, kind);
      const execution = {};
      if (kind === 'actor') s.lifecycle.bindActorExecution('recovery-actor', execution);
      else s.lifecycle.bindSpotExecution('play', 'recovery-spot', execution);
      let capture;
      t.mock.method(s.runtime, 'trackExecution', (_owner, _ready, _discard, factory) => {
        capture = factory;
      });
      s.lifecycle.trackExecution(
        execution,
        () => true,
        () => {}
      );
      const relocation = (phase, relocationId = 'relocation') => ({
        relocation: { relocationId, phase }
      });
      const marker = { aggregateMarker: { aggregateId: 'relocation', aggregateGeneration: 1n } };
      for (const [stored, recorded, expected] of [
        [relocation('preparing'), {}, 'relocating'],
        [relocation('captured'), relocation('captured'), 'relocating'],
        [relocation('prepared'), relocation('captured'), 'relocating'],
        [{ ...relocation('prepared'), ...marker }, {}, 'relocating'],
        // An aborted aggregate leaves this phase on a member the source never advanced.
        [relocation('prepared'), {}, 'recovered'],
        [relocation('prepared'), relocation('captured', 'earlier'), 'recovered'],
        [relocation('aborted'), relocation('captured'), 'recovered'],
        [relocation('cleaning'), relocation('activated'), 'recovered'],
        [{}, relocation('completed'), 'recovered']
      ]) {
        s.lifecycle.confirmAuthority(s.key, { ...s.authority, ...recorded });
        const { run } = capture(new WeakRef(execution));
        const read = t.mock.method(s.store, 'readAuthority', async () => ({
          ...s.authority,
          ...stored
        }));
        const outcome = await run(s.originalOwner, () => true);
        read.mock.restore();
        assert.equal(
          outcome,
          expected,
          `${stored.relocation?.phase} over ${recorded.relocation?.phase}`
        );
      }
    });

    test(`Preserve renew leaves an unsettled difference to the next renewal (${label})`, async (t) => {
      const s = await fixture(t, provider, kind);
      await s.outage();
      const stored = await put(s, changedPayload(kind, s.authority));
      assert.equal(await s.renew(), true);
      const read = s.store.readAuthority.bind(s.store);
      const authorityRead = t.mock.method(s.store, 'readAuthority', async (...args) => {
        const observed = await read(...args);
        // T is 1500, so one more read could end after it.
        s.setNow(1451);
        return observed;
      });
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(authorityRead.mock.callCount(), 1);
      authorityRead.mock.restore();
      assert.equal(s.discarded(), 0);
      assert.equal(s.runtime.executionDecision(s.execution), 'paused');
      assert.equal(s.runtime.ownerLeaseRecoveryRequired, true);
      s.lifecycle.recordAuthorityWrite(s.key, stored);
      assert.equal(await s.renew(false, 1460), true);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionAllowed(s.execution), true);
    });
  }
}

for (const provider of [false, true]) {
  test(`a second outage retains every steady object again (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    let movingSteady = false;
    const generation = (index) => (provider ? 1n : BigInt(index));
    const settling = await s.addActor('settling', generation(2));
    const confirmed = await s.addActor('confirmed', generation(3));
    const moving = await s.addActor('moving', generation(4), () => movingSteady);
    const objects = { settling, confirmed, moving };
    const decisions = () =>
      Object.fromEntries(
        Object.entries(objects).map(([id, { execution }]) => [
          id,
          s.runtime.executionDecision(execution)
        ])
      );
    await s.outage();
    // The first object waits for the reply of its own write; the second belongs to a relocation.
    const own = holdReply(t, s, changedPayload('actor', s.authority));
    await own.applied;
    const read = s.store.readAuthority.bind(s.store);
    const store = t.mock.method(s.store, 'readAuthority', async (key, signal) => {
      const current = await read(key, signal);
      return key.value === settling.key.value
        ? { ...current, relocation: { relocationId: 'relocation', phase: 'preparing' } }
        : current;
    });
    // The admission deadline at 1000 passed, so an unconfirmed object is closed from here on.
    assert.equal(await s.renew(false, 1255), true);
    await s.lifecycle.reclaimOwnerRows();
    store.mock.restore();
    movingSteady = true;
    assert.equal(s.runtime.executionDecision(s.execution), 'paused');
    assert.deepEqual(decisions(), { settling: 'allowed', confirmed: 'allowed', moving: 'allowed' });

    // The renewal at 1255 gives the second outage its own limit: 1255 + 1000 + 2 * 100.
    s.lease.renewOwnerLease = async () => {
      throw new Error('Store unavailable');
    };
    s.setNow(1290);
    assert.equal(await s.runtime.renewOwnerLeaseOnce(), false);
    assert.equal(s.runtime.executionDecision(s.execution), 'paused');
    s.tick(2454);
    assert.equal(s.runtime.executionDecision(s.execution), 'paused');
    assert.deepEqual(decisions(), { settling: 'allowed', confirmed: 'allowed', moving: 'allowed' });
    s.tick(2455);
    assert.equal(s.runtime.executionDecision(s.execution), 'lost');
    assert.deepEqual(decisions(), { settling: 'lost', confirmed: 'lost', moving: 'lost' });
    own.reply.resolve();
    await own.write;
  });

  // Location runtime §5.1: only an object that was Ready before the first failure is retained and
  // rebound. The record of every other one still names the replaced token.
  for (const origin of ['was created', 'settled'])
    for (const [settled, claimedAt] of [
      ['before', 1200],
      ['after', 1300]
    ])
      test(`a new token discards an object that ${origin} during the outage when it is claimed ${settled} T (${provider})`, async (t) => {
        const s = await fixture(t, provider);
        const generation = provider ? 1n : 2n;
        let steady = false;
        const moved =
          origin === 'settled' ? await s.addActor('object', generation, () => steady) : undefined;
        await s.outage();
        const object = moved ?? (await s.addActor('object', generation));
        steady = true;
        s.lifecycle.settleExecution(object.execution);
        // The token is still the one its record names.
        assert.equal(s.runtime.executionDecision(object.execution), 'allowed');
        const claim = s.lease.claimOwnerLease;
        let discardedAtClaim;
        s.lease.claimOwnerLease = (...args) => {
          discardedAtClaim = object.discarded();
          return claim(...args);
        };
        s.tick(claimedAt);
        assert.equal(await s.renew(true, claimedAt), true);
        assert.equal(discardedAtClaim, 1);
        await s.publish();
        await s.lifecycle.reclaimOwnerRows();
        assert.equal(s.runtime.executionDecision(object.execution), 'lost');
        assert.equal(object.discarded(), 1);
        assert.equal((await s.store.readAuthority(object.key)).kind, 'missing');
        assert.equal(
          s.runtime.executionDecision(s.execution),
          settled === 'before' ? 'allowed' : 'lost'
        );
      });

  for (const recorded of ['the replaced', 'the current'])
    test(`an object that moved while the token was replaced settles with ${recorded} token (${provider})`, async (t) => {
      const s = await fixture(t, provider);
      let steady = false;
      const moving = await s.addActor('moving', provider ? 1n : 2n, () => steady);
      await s.outage();
      assert.equal(await s.renew(true), true);
      await s.publish();
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
      assert.equal(moving.discarded(), 0);
      // It starts no new work with the record of the old token. A callback that yielded goes on.
      assert.equal(s.runtime.executionDecision(moving.execution), 'lost');
      assert.equal(s.runtime.executionDecision(moving.execution, undefined, true), 'allowed');
      const lost = recorded === 'the replaced';
      if (!lost)
        s.lifecycle.recordAuthorityWrite(moving.key, {
          ...(await s.store.readAuthority(moving.key)),
          ownerLeaseGeneration: s.runtime.currentOwnerToken.leaseGeneration
        });
      // Whoever still holds its work learns the result before it settles.
      assert.equal(s.lifecycle.executionLoss(moving.execution) !== undefined, lost);
      s.lifecycle.settleExecution(moving.execution);
      assert.equal(moving.discarded(), 0);
      steady = true;
      s.lifecycle.settleExecution(moving.execution);
      assert.equal(moving.discarded(), lost ? 1 : 0);
      assert.equal(s.runtime.executionDecision(moving.execution), lost ? 'lost' : 'allowed');
    });

  // The renewal at 1255 moves T to 2455. A claim needs the lease to expire, which is at 2355.
  for (const [settled, claimedAt] of [
    ['before', 2355],
    ['after', 2455]
  ])
    test(`a token that expired ${settled} T ${settled === 'before' ? 'replaces' : 'discards'} an object that an earlier renewal confirmed (${provider})`, async (t) => {
      const s = await fixture(t, provider);
      const confirmed = await s.addActor('confirmed', provider ? 1n : 2n);
      await s.outage();
      const own = holdReply(t, s, changedPayload('actor', s.authority));
      await own.applied;
      assert.equal(await s.renew(false, 1255), true);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionDecision(confirmed.execution), 'allowed');
      assert.equal(s.runtime.ownerLeaseRecoveryRequired, true);
      // The Store itself answers that the token expired, so no failure precedes the claim.
      assert.equal(await s.renew(true, claimedAt), true);
      await s.publish();
      await s.lifecycle.reclaimOwnerRows();
      own.reply.resolve();
      await own.write;
      await decided(s);
      const authority = await s.store.readAuthority(confirmed.key);
      if (settled === 'after') {
        assert.equal(s.runtime.executionDecision(confirmed.execution), 'lost');
        assert.equal(authority.kind, 'missing');
        return;
      }
      assert.equal(s.runtime.executionDecision(confirmed.execution), 'allowed');
      assert.equal(authority.ownerLeaseGeneration, s.runtime.currentOwnerToken.leaseGeneration);
      assert.equal(confirmed.discarded(), 0);
    });

  for (const kind of ['actor', 'instance_spot'])
    test(`Preserve renew waits for a Closing whose reply is late (${provider}/${kind})`, async (t) => {
      const s = await fixture(t, provider, kind);
      await s.outage();
      const [applied, reply] = [deferred(), deferred()];
      t.mock.method(s.store, 'compareExchangeAuthority', async (...args) => {
        const result = await s.cas(...args);
        applied.resolve();
        await reply.promise;
        return result;
      });
      const { rid } = s.authority.allocation.descriptor;
      const closing =
        kind === 'actor'
          ? s.lifecycle.beginActorClosing({
              actorId: 'recovery-actor',
              objectGeneration: 1n,
              meshName: 'play',
              nodeRid: rid
            })
          : s.lifecycle.beginInstanceSpotClosing('play', 'recovery-spot', () => {});
      await applied.promise;
      assert.equal(await s.renew(), true);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
      assert.equal(s.runtime.ownerLeaseRecoveryRequired, true);
      reply.resolve();
      await closing;
      assert.equal(await s.renew(false, 400), true);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
      assert.equal(s.runtime.ownerLeaseRecoveryRequired, false);
    });

  // The deadline at 1000 passes in the first outage, and the renewal at 1050 ends admission at 1950.
  for (const [again, renewedAt, reopened] of [
    ['before its own deadline', 1150, 'allowed'],
    ['after its own deadline', 1960, 'paused']
  ])
    test(`a second outage that ends ${again} leaves a confirmed object ${reopened} (${provider})`, async (t) => {
      const s = await fixture(t, provider);
      const confirmed = await s.addActor('confirmed', provider ? 1n : 2n);
      await s.outage();
      // The other object waits for the reply of its own write, which keeps the outage.
      const own = holdReply(t, s, changedPayload('actor', s.authority));
      await own.applied;
      assert.equal(await s.renew(false, 1050), true);
      assert.equal(s.runtime.executionDecision(confirmed.execution), 'paused');
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionDecision(confirmed.execution), 'allowed');
      await s.outage(1100);
      assert.equal(await s.renew(false, renewedAt), true);
      assert.equal(s.runtime.executionDecision(confirmed.execution), reopened);
      // No confirmation reached this one, so it stays closed until one does.
      assert.equal(s.runtime.executionDecision(s.execution), 'paused');
      assert.equal(s.runtime.boundExecutionUsable, false);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionDecision(confirmed.execution), 'allowed');
      assert.equal(s.runtime.executionDecision(s.execution), 'paused');
      own.reply.resolve();
      await own.write;
      await s.lifecycle.reclaimOwnerRows();
      await decided(s);
      assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
      assert.equal(s.runtime.ownerLeaseRecoveryRequired, false);
    });

  // Location runtime §5.1: a source that stays the owner opens through the recovery confirmation.
  for (const [content, renewedAt, confirming, settled] of [
    ['its own record', 300, 'allowed', 'allowed'],
    ['its own record after the deadline', 1050, 'paused', 'allowed'],
    ['foreign content', 300, 'allowed', 'lost']
  ])
    test(`the next renewal confirms an object that settled during the outage with ${content} (${provider})`, async (t) => {
      const s = await fixture(t, provider);
      let steady = false;
      const moving = await s.addActor('moving', provider ? 1n : 2n, () => steady);
      await s.outage();
      steady = true;
      s.lifecycle.settleExecution(moving.execution);
      if (content === 'foreign content') {
        const { storeVersion, payload, objectGeneration } = await s.store.readAuthority(moving.key);
        const foreign = await s.cas(moving.key, storeVersion, {
          kind: 'put',
          generationTransition: 'preserve',
          payload: changedPayload('actor', { payload, objectGeneration })
        });
        assert.equal(foreign.kind, 'stored');
      }
      assert.equal(await s.renew(false, renewedAt), true);
      assert.equal(s.runtime.executionDecision(moving.execution), confirming);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionDecision(moving.execution), settled);
      assert.equal(moving.discarded(), settled === 'lost' ? 1 : 0);
      assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
    });

  // Location runtime §5.1: only a gate that the first outage closed waits for the confirmation.
  test(`a second outage keeps an unconfirmed object open until T (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    let steady = true;
    const moving = await s.addActor('moving', provider ? 1n : 2n, () => steady);
    await s.outage();
    // The first object waits for the reply of its own write, which keeps the outage.
    const own = holdReply(t, s, changedPayload('actor', s.authority));
    await own.applied;
    assert.equal(await s.renew(false, 300), true);
    await s.lifecycle.reclaimOwnerRows();
    // Confirmed by the first renewal, then moving when the second outage begins.
    steady = false;
    await s.outage(400);
    // The renewal at 300 ends admission at 1200 and the retention at 1500.
    s.tick(1250);
    assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
    steady = true;
    s.lifecycle.settleExecution(moving.execution);

    // The deadline of the second outage passed, so its recovery confirms behind a closed gate.
    assert.equal(await s.renew(false, 1300), true);
    assert.equal(s.runtime.executionDecision(s.execution), 'paused');
    assert.equal(s.runtime.executionDecision(moving.execution), 'paused');
    own.reply.resolve();
    await own.write;
    await s.lifecycle.reclaimOwnerRows();
    await decided(s);
    assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
    assert.equal(s.runtime.executionDecision(moving.execution), 'allowed');
    assert.equal(s.discarded() + moving.discarded(), 0);
    assert.equal(s.runtime.ownerLeaseRecoveryRequired, false);
  });

  test(`a second outage does not wait for an object that the first one lost (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    const other = await s.addActor('other', provider ? 1n : 2n);
    await s.outage();
    const foreign = await s.cas(s.key, s.authority.storeVersion, {
      kind: 'put',
      generationTransition: 'preserve',
      payload: changedPayload('actor', s.authority)
    });
    assert.equal(foreign.kind, 'stored');
    assert.equal(await s.renew(), true);
    await s.lifecycle.reclaimOwnerRows();
    assert.equal(s.discarded(), 1);
    await s.outage(400);
    assert.equal(await s.renew(false, 500), true);
    await s.lifecycle.reclaimOwnerRows();
    assert.equal(s.runtime.ownerLeaseRecoveryRequired, false);
    assert.equal(s.runtime.executionDecision(other.execution), 'allowed');
  });

  test(`a recovery that ends in the next outage does not end that outage (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    const other = await s.addActor('other', provider ? 1n : 2n);
    s.runtime.discardExecution(other.execution);
    await s.outage();
    assert.equal(await s.renew(), true);
    const [started, release] = [deferred(), deferred()];
    t.mock.method(s.store, 'cleanupDiscardedAuthority', async () => {
      started.resolve();
      await release.promise;
      return true;
    });
    const recovery = s.lifecycle.reclaimOwnerRows();
    await started.promise;
    assert.equal(other.discarded(), 1);
    await s.outage(400);
    release.resolve();
    await recovery;
    // Past the owner deadline of the last renewal, only the open outage keeps the object running.
    s.tick(1499);
    assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
    s.tick(1500);
    assert.equal(s.runtime.executionDecision(s.execution), 'lost');
  });

  for (const held of ['read', 'relocation', 'publication']) {
    test(`a confirmation that ends in the next outage does not open its object (${provider}/${held})`, async (t) => {
      const s = await fixture(t, provider);
      await s.outage();
      // Past the admission deadline, so an unconfirmed object is closed.
      assert.equal(await s.renew(false, 1050), true);
      const [started, release] = [deferred(), deferred()];
      const read = s.store.readAuthority.bind(s.store);
      const store = t.mock.method(s.store, 'readAuthority', async (...args) => {
        const current = await read(...args);
        started.resolve();
        if (held === 'publication') return current;
        await release.promise;
        return held === 'read'
          ? current
          : { ...current, relocation: { relocationId: 'relocation', phase: 'preparing' } };
      });
      const recovery = s.lifecycle.reclaimOwnerRows(
        held === 'publication' ? release.promise : undefined
      );
      await started.promise;
      store.mock.restore();
      for (let turn = 0; turn < 20; turn++) await new Promise(setImmediate);
      await s.outage(1100);
      release.resolve();
      await recovery;
      assert.equal(s.runtime.executionDecision(s.execution), 'paused');
      assert.equal(await s.renew(false, 1150), true);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionAllowed(s.execution), true);
      assert.equal(s.discarded(), 0);
    });
  }
}

// Location runtime §5.1: recovery closes the gate only when the admission deadline passed during
// the outage. Without retention T is that deadline, so the object is discarded there instead.
for (const provider of [false, true]) {
  for (const retention of [false, true]) {
    const label = `${provider}/${retention}`;
    const afterDeadline = retention ? 'paused' : 'lost';

    for (const ending of ['confirms the object', 'fails'])
      test(`recovery accepts requests while confirming before the admission deadline when the read ${ending} (${label})`, async (t) => {
        const s = await fixture(t, provider, 'actor', 10, undefined, retention);
        const admission = new ZLinkRuntimeAdmissionGate(() => s.runtime.ownerAdmissionOpen);
        admission.setExecutionRuntime(() => s.runtime);
        admission.register('play');
        const serial = new internal.ZLinkSerialExecutionQueue(async (record) => {
          record.resolve(await record.operation());
          record.release();
        });
        serial.setExecutionPolicy(() => executionPolicy(s.runtime, s.execution));
        const request = (reply) => {
          assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
          return admission.run(
            'play',
            'Actor request',
            () => serial.submit(() => reply),
            ReceiveKind.ActorRequest
          );
        };
        await s.outage();
        assert.equal(await s.renew(), true);
        assert.equal(await request('renewed'), 'renewed');
        const held = holdRead(t, s.store);
        const recovery = s.lifecycle.reclaimOwnerRows();
        await held.started;
        assert.equal(await request('confirming'), 'confirming');
        if (ending === 'fails') {
          held.reply.reject(new Error('Store read timed out'));
          await assert.rejects(recovery, /Store read timed out/);
          assert.equal(s.runtime.ownerLeaseRecoveryRequired, true);
          assert.equal(await request('unanswered'), 'unanswered');
          assert.equal(await s.renew(false, 400), true);
          await s.lifecycle.reclaimOwnerRows();
        } else {
          held.reply.resolve();
          await recovery;
        }
        assert.equal(s.runtime.ownerLeaseRecoveryRequired, false);
        assert.equal(await request('confirmed'), 'confirmed');
        assert.equal(s.discarded(), 0);
      });

    for (const again of [false, true])
      test(`recovery closes when the admission deadline passes while confirming ${again ? 'and the Store fails again ' : ''}(${label})`, async (t) => {
        const s = await fixture(t, provider, 'actor', 10, undefined, retention);
        await s.outage();
        assert.equal(await s.renew(), true);
        const held = holdRead(t, s.store);
        const recovery = s.lifecycle.reclaimOwnerRows();
        await held.started;
        if (again) await s.outage(400);
        s.tick(1199);
        assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
        assert.equal(s.runtime.boundExecutionUsable, true);
        // The renewal at 300 ends admission at 1200.
        s.tick(1200);
        assert.equal(s.runtime.executionDecision(s.execution), afterDeadline);
        assert.equal(s.runtime.boundExecutionUsable, false);
        held.reply.resolve();
        await recovery;
        assert.equal(s.runtime.executionDecision(s.execution), afterDeadline);
        assert.equal(await s.renew(false, 1250), true);
        // Only the confirmation that the second failure overtook has to be repeated.
        assert.equal(
          s.runtime.executionDecision(s.execution),
          again ? afterDeadline : retention ? 'allowed' : 'lost'
        );
        await s.lifecycle.reclaimOwnerRows();
        assert.equal(s.runtime.executionDecision(s.execution), retention ? 'allowed' : 'lost');
        assert.equal(s.discarded(), retention ? 0 : 1);
      });

    test(`retention is measured from the start of the last successful renewal request (${label})`, async (t) => {
      const s = await fixture(t, provider, 'actor', 10, undefined, retention);
      await s.outage();
      s.setNow(300);
      s.lease.renewOwnerLease = async (...args) => {
        const renewed = await s.store.renewOwnerLease(...args);
        s.setNow(320);
        return renewed;
      };
      assert.equal(await s.runtime.renewOwnerLeaseOnce(), true);
      const held = holdRead(t, s.store);
      const recovery = s.lifecycle.reclaimOwnerRows();
      await held.started;
      const [originalLimit, limit] = retention ? [1300, 1500] : [1000, 1200];
      s.tick(originalLimit);
      assert.notEqual(s.runtime.executionDecision(s.execution), 'lost');
      s.tick(limit - 1);
      assert.notEqual(s.runtime.executionDecision(s.execution), 'lost');
      s.tick(limit);
      assert.equal(s.runtime.executionDecision(s.execution), 'lost');
      held.reply.resolve();
      await recovery;
      assert.equal(s.runtime.executionDecision(s.execution), 'lost');
      assert.equal(s.discarded(), 1);
    });

    test(`a renewal that completes at T does not move it (${label})`, async (t) => {
      const s = await fixture(t, provider, 'actor', 10, undefined, retention);
      const limit = retention ? 1300 : 1000;
      await s.outage();
      s.setNow(limit - 10);
      s.lease.renewOwnerLease = async (...args) => {
        const renewed = await s.store.renewOwnerLease(...args);
        s.setNow(limit);
        return renewed;
      };
      assert.equal(await s.runtime.renewOwnerLeaseOnce(), true);
      assert.equal(s.discarded(), 1);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(s.runtime.executionDecision(s.execution), 'lost');
    });

    test(`a new claim keeps the original retention limit (${label})`, async (t) => {
      const s = await fixture(t, provider, 'actor', 10, undefined, retention);
      await s.outage();
      assert.equal(await s.renew(true, 1200), true);
      assert.notDeepEqual(s.runtime.currentOwnerToken, s.originalOwner);
      assert.equal(s.runtime.executionDecision(s.execution), afterDeadline);
      // Renewing the new token does not move the limit of the old one either.
      assert.equal(await s.renew(false, 1250), true);
      s.tick(1299);
      assert.equal(s.runtime.executionDecision(s.execution), afterDeadline);
      s.tick(1300);
      assert.equal(s.runtime.executionDecision(s.execution), 'lost');
      assert.equal(s.discarded(), 1);
    });

    // The deadline passes only with retention; without it the object would already be discarded.
    const renewedAt = retention ? 1050 : 300;
    for (const ending of ['discarded', 'closed'])
      test(`the outage ends when its last unconfirmed object is ${ending} (${label})`, async (t) => {
        const s = await fixture(t, provider, 'actor', 10, undefined, retention);
        const other = await s.addActor('other', provider ? 1n : 2n);
        await s.outage();
        const own = holdReply(t, s, changedPayload('actor', s.authority));
        await own.applied;
        assert.equal(await s.renew(false, renewedAt), true);
        await s.lifecycle.reclaimOwnerRows();
        assert.equal(s.runtime.executionDecision(other.execution), 'allowed');
        assert.equal(s.runtime.boundExecutionUsable, !retention);
        if (ending === 'discarded') s.runtime.discardExecution(s.execution);
        else s.lifecycle.forgetExecution(s.execution);
        assert.equal(s.runtime.boundExecutionUsable, true);
        assert.equal(s.runtime.executionDecision(other.execution), 'allowed');
        const {
          inspectRuntime
        } = require('../../packages/framework/dist/runtime/internal-observation');
        assert.equal(s.runtime[inspectRuntime]().storeOutage, undefined);
        assert.equal(s.discarded(), ending === 'discarded' ? 1 : 0);
        assert.equal(other.discarded(), 0);
        own.reply.resolve();
        await own.write;
      });

    test(`a mismatch found after the object closed does not discard it (${label})`, async (t) => {
      const s = await fixture(t, provider, 'actor', 10, undefined, retention);
      await s.outage();
      const foreign = await s.cas(s.key, s.authority.storeVersion, {
        kind: 'put',
        generationTransition: 'preserve',
        payload: changedPayload('actor', s.authority)
      });
      assert.equal(foreign.kind, 'stored');
      assert.equal(await s.renew(false, renewedAt), true);
      const held = holdRead(t, s.store);
      const recovery = s.lifecycle.reclaimOwnerRows();
      await held.started;
      s.lifecycle.forgetExecution(s.execution);
      held.reply.resolve();
      await recovery;
      assert.equal(s.discarded(), 0);
      assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
    });

    test(`a moving object with a mismatch is judged again once it settled (${label})`, async (t) => {
      const s = await fixture(t, provider, 'actor', 10, undefined, retention);
      let steady = true;
      const moving = await s.addActor('moving', provider ? 1n : 2n, () => steady);
      await s.outage();
      steady = false;
      const { storeVersion, payload, objectGeneration } = await s.store.readAuthority(moving.key);
      const foreign = await s.cas(moving.key, storeVersion, {
        kind: 'put',
        generationTransition: 'preserve',
        payload: changedPayload('actor', { payload, objectGeneration })
      });
      assert.equal(foreign.kind, 'stored');
      assert.equal(await s.renew(), true);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(moving.discarded(), 0);
      assert.equal(s.runtime.ownerLeaseRecoveryRequired, true);
      steady = true;
      assert.equal(await s.renew(false, 400), true);
      await s.lifecycle.reclaimOwnerRows();
      assert.equal(moving.discarded(), 1);
      assert.equal(s.runtime.ownerLeaseRecoveryRequired, false);
    });

    for (const next of [false, true])
      test(`an object that was moving at T is discarded when it settles${next ? ' in the next outage' : ''} (${label})`, async (t) => {
        const s = await fixture(t, provider, 'actor', 10, undefined, retention);
        let steady = true;
        const moving = await s.addActor('moving', provider ? 1n : 2n, () => steady);
        await s.outage();
        steady = false;
        s.tick(1300);
        assert.equal(s.discarded(), 1);
        assert.equal(moving.discarded(), 0);
        assert.equal(s.runtime.executionDecision(moving.execution), 'lost');
        if (next) {
          assert.equal(await s.renew(false, 1310), true);
          await s.outage(1400);
        }
        steady = true;
        s.lifecycle.settleExecution(moving.execution);
        assert.equal(moving.discarded(), 1);
        assert.equal(s.runtime.executionDecision(moving.execution), 'lost');
      });
  }

  test(`a recovery that no renewal preceded confirms nothing (${provider})`, async (t) => {
    const s = await fixture(t, provider);
    await s.outage();
    await s.lifecycle.reclaimOwnerRows();
    // The Store still fails, so the object keeps running until T.
    s.tick(1299);
    assert.equal(s.runtime.executionDecision(s.execution), 'allowed');
    s.tick(1300);
    assert.equal(s.runtime.executionDecision(s.execution), 'lost');
  });
}

for (const provider of [false, true])
  for (const kind of ['actor', 'user_spot', 'instance_spot'])
    // The claim at 1200 leaves T at 1300. A replacement is submitted until 1250.
    for (const [ending, repliedAt, outcome] of [
      ['arrives', 1250, 'allowed'],
      ['arrives after the submission limit', 1251, 'lost'],
      ['is lost', 1250, 'lost'],
      ['never arrives', undefined, 'lost']
    ])
      test(
        `a token replacement waits for an own write whose reply ${ending} (${provider}/${kind})`,
        { timeout: 15_000 },
        async (t) => {
          const s = await fixture(t, provider, kind);
          await s.outage();
          const own = holdReply(t, s, changedPayload(kind, s.authority));
          await own.applied;
          assert.equal(await s.renew(true), true);
          await s.publish();
          // The pending reply does not hold the recovery of this host.
          await s.lifecycle.reclaimOwnerRows();
          assert.equal(s.writes.length, 0);
          assert.equal(s.discarded(), 0);
          assert.equal(s.runtime.executionDecision(s.execution), 'paused');
          if (repliedAt === undefined) {
            s.tick(1300);
            own.reply.resolve();
            await own.write;
          } else {
            s.setNow(repliedAt);
            if (ending === 'is lost') {
              own.reply.reject(new Error('Store reply lost'));
              await assert.rejects(own.write, /Store reply lost/);
            } else {
              own.reply.resolve();
              await own.write;
            }
            await decided(s);
          }
          assert.equal(s.runtime.executionDecision(s.execution), outcome);
          assert.equal(s.discarded(), outcome === 'lost' ? 1 : 0);
          const { storeVersion } = (await own.write.catch(() => undefined)) ?? {};
          assert.deepEqual(
            s.writes.map(([, version]) => version.value),
            outcome === 'allowed' ? [storeVersion.value] : []
          );
        }
      );

for (const ending of ['stored', 'failed', 'canceled'])
  test(
    `own authority writes go out one at a time after a waiting write is ${ending}`,
    { timeout: 15_000 },
    async () => {
      const submissions = [];
      const recorded = [];
      const writes = new OwnAuthorityWrites(
        {
          compareExchangeAuthority(key, expected) {
            const reply = deferred();
            submissions.push({ name: expected.value, reply });
            return reply.promise;
          }
        },
        (_key, stored) => recorded.push(stored.storeVersion.value)
      );
      const key = encodeAuthorityKey('actor', 'one');
      const canceled = new AbortController();
      const names = ['first', 'second', 'third', 'fourth'];
      const results = names.map((name) =>
        writes
          .write(key, { value: name }, {}, name === 'second' ? canceled.signal : undefined)
          .then(
            ({ storeVersion }) => storeVersion.value,
            () => 'rejected'
          )
      );
      const other = writes.write(encodeAuthorityKey('actor', 'other'), { value: 'other' }, {});
      const submitted = async (count) => {
        while (submissions.length < count) await new Promise(setImmediate);
        assert.equal(submissions.length, count);
      };
      const answer = ({ name, reply }) =>
        reply.resolve({ kind: 'stored', storeVersion: { value: `${name} stored` } });
      // Another object does not wait.
      await submitted(2);
      answer(submissions[1]);
      await other;
      if (ending === 'canceled') {
        canceled.abort();
        assert.equal(await results[1], 'rejected');
        assert.equal(submissions.length, 2);
      }
      answer(submissions[0]);
      await results[0];
      // Each waits for the reply of the one before it. Which of them goes next is not defined.
      const waiting = new Set(ending === 'canceled' ? names.slice(2) : names.slice(1));
      for (let count = 3; waiting.size > 0; count++) {
        await submitted(count);
        const submission = submissions[count - 1];
        assert.equal(waiting.delete(submission.name), true);
        assert.notEqual(writes.pendingReply(key), undefined);
        if (submission.name === 'second' && ending === 'failed')
          submission.reply.reject(new Error('Store reply lost'));
        else answer(submission);
      }
      const second = ending === 'stored' ? 'second stored' : 'rejected';
      assert.deepEqual(await Promise.all(results), [
        'first stored',
        second,
        'third stored',
        'fourth stored'
      ]);
      assert.deepEqual(
        recorded,
        ['other', ...submissions.map(({ name }) => name).filter((name) => name !== 'other')]
          .filter((name) => name !== 'second' || ending === 'stored')
          .map((name) => `${name} stored`)
      );
      assert.equal(writes.pendingReply(key), undefined);
    }
  );

async function addScaleSpot(s, index, kind) {
  const id = `scale-spot-${index}`;
  const owner = s.runtime.currentOwnerToken;
  const rid = s.descriptor(owner).rid;
  if (kind === 'user_spot')
    assert.equal(
      await s.lifecycle.claimSpot('play', id, 'game', rid, internal.ZLinkSpotKind.User, 1n, 1n),
      'stored'
    );
  const target = { meshName: 'play', nodeRid: rid, nodeLifecycleGeneration: 1n, owner };
  const reserved = await s.store.reserve({
    key: { kind, globalId: id },
    intent: {
      stableType: 'game',
      ...(kind === 'instance_spot'
        ? {
            requestContentReference: 'scale-test',
            requestSha256: Buffer.alloc(32, 1),
            requestEncodedSize: 1n
          }
        : { requestBytes: Buffer.alloc(1, 1) })
    },
    target,
    capacity: { actors: 0, spots: 1 },
    creatingPayload: (kind === 'user_spot'
      ? encodeServiceUserSpotAuthorityPayload
      : encodeServiceInstanceAuthorityPayload)({
      state: kind === 'user_spot' ? 'creating' : 'coldActivating',
      stableType: 'game',
      spotId: id,
      ownerId: owner.ownerId,
      ownerLeaseGeneration: owner.leaseGeneration,
      ownerMeshName: 'play',
      ownerNodeRid: String(rid),
      ownerNodeGeneration: 1n
    })
  });
  assert.equal(reserved.kind, 'reserved');
  const committed = await s.store.commit({
    key: { kind, globalId: id },
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    target,
    readyPayload: (kind === 'user_spot'
      ? encodeServiceUserSpotAuthorityPayload
      : encodeServiceInstanceAuthorityPayload)({
      state: 'ready',
      stableType: 'game',
      spotId: id,
      ownerId: owner.ownerId,
      ownerLeaseGeneration: owner.leaseGeneration,
      ownerMeshName: 'play',
      ownerNodeRid: String(rid),
      ownerNodeGeneration: 1n
    })
  });
  assert.equal(committed.kind, 'committed');
  const key = encodeAuthorityKey(kind, id);
  if (kind === 'instance_spot')
    s.lifecycle.trackInstanceSpot({
      meshName: 'play',
      spotId: id,
      stableType: 'game',
      nodeRid: rid,
      nodeGeneration: 1n,
      objectGeneration: committed.ready.objectGeneration,
      authorityOwnerGeneration: committed.ready.authorityOwnerGeneration,
      ownerId: owner.ownerId,
      ownerLeaseGeneration: owner.leaseGeneration,
      storeVersion: committed.ready.storeVersion.value
    });
  s.lifecycle.confirmAuthority(key, committed.ready);
  const execution = {};
  let discarded = 0;
  s.lifecycle.bindSpotExecution('play', id, execution);
  s.lifecycle.trackExecution(
    execution,
    () => true,
    () => {
      discarded++;
    }
  );
  return { key, execution, discarded: () => discarded };
}

function iterationProbe(t) {
  const counts = { claims: 0, retained: 0 };
  function count(value) {
    if (value?.executionOwner instanceof WeakRef) counts.claims++;
    if (value?.lease !== undefined && Object.hasOwn(value, 'recover')) counts.retained++;
  }
  for (const method of ['values', Symbol.iterator]) {
    const original = Map.prototype[method];
    Map.prototype[method] = function* () {
      for (const value of original.call(this)) {
        count(method === 'values' ? value : value[1]);
        yield value;
      }
    };
    t.after(() => {
      Map.prototype[method] = original;
    });
  }
  return counts;
}

for (const provider of [false, true]) {
  test(`5000 retained executions use bounded admission, capture and reclaim lookups (${provider})`, async (t) => {
    const s = await fixture(t, provider, 'actor', 10000);
    const rows = [{ key: s.key, execution: s.execution }];
    for (let index = 1; index < 5000; index++)
      rows.push(
        index % 3 === 0
          ? await s.addActor(`scale-actor-${index}`, provider ? 1n : BigInt(index + 1))
          : await addScaleSpot(s, index, index % 3 === 1 ? 'user_spot' : 'instance_spot')
      );
    const counts = iterationProbe(t);
    let derefs = 0;
    const deref = WeakRef.prototype.deref;
    WeakRef.prototype.deref = function () {
      derefs++;
      return deref.call(this);
    };
    t.after(() => {
      WeakRef.prototype.deref = deref;
    });
    await s.outage();
    const captureDerefs = derefs;
    const captureVisits = counts.claims;

    s.setNow(1000);
    derefs = 0;
    const retainedBeforeAdmission = counts.retained;
    await t.test('admission has no retained dereferences or iterations', () => {
      assert.equal(s.runtime.executionAllowed(rows.at(-1).execution), true);
      assert.equal(s.runtime.executionAllowed({}), false);
      assert.equal(derefs, 0, 'admission must not dereference any retained execution');
      assert.equal(counts.retained, retainedBeforeAdmission, 'admission must not iterate records');
      assert.equal(s.runtime.boundExecutionUsable, true);
      assert.ok(counts.retained - retainedBeforeAdmission <= 1, 'the host looks at one record');
    });
    const admissionDerefs = derefs;
    assert.equal(s.runtime.ownerLeaseRecoveryRequired, true);

    // A new lease forces captureRecovery's post-CAS currentTracked lookup as well.
    assert.equal(await s.renew(true, 1200), true);
    counts.claims = 0;
    await s.runtime.reclaimOwnerAuthorities(s.publish());
    await t.test(
      'capture and post-CAS validation visit tracked items a bounded number of times',
      () => {
        assert.ok(captureDerefs <= rows.length * 3, `capture derefs=${captureDerefs}`);
        assert.ok(captureVisits <= rows.length * 2, `capture tracked visits=${captureVisits}`);
        assert.ok(counts.claims <= rows.length * 2, `post-CAS tracked visits=${counts.claims}`);
      }
    );
    for (const row of rows) assert.equal(s.runtime.executionAllowed(row.execution), true);
    assert.equal(s.runtime.ownerLeaseRecoveryRequired, false);

    t.diagnostic(
      `objects=5000 captureDerefs=${captureDerefs} captureVisits=${captureVisits} admissionDerefs=${admissionDerefs} postCasVisits=${counts.claims} exclusionVisits=${counts.retained}`
    );
  });
}

for (const kind of ['actor', 'user_spot', 'instance_spot']) {
  test(`execution lookup follows rebind (${kind})`, async (t) => {
    const s = await fixture(t, false, kind);
    const oldExecution = s.execution;
    const replacement = {};
    if (kind === 'actor') s.lifecycle.bindActorExecution('recovery-actor', replacement);
    else s.lifecycle.bindSpotExecution('play', 'recovery-spot', replacement);
    let discarded = false;
    s.lifecycle.trackExecution(
      replacement,
      () => true,
      () => {
        discarded = true;
      }
    );
    await s.outage();
    assert.equal(await s.renew(), true);
    await s.lifecycle.reclaimOwnerRows(s.publish());
    assert.throws(() => s.runtime.executionAllowed(oldExecution), {
      kind: internal.ZLinkFrameworkErrorKind.NotFound
    });
    assert.equal(s.runtime.executionAllowed(replacement), true);
    assert.equal(discarded, false);
  });

  test(`execution lookup forgets released rows (${kind})`, async (t) => {
    const s = await fixture(t, false, kind);
    if (kind === 'actor') await s.lifecycle.releaseActor('player', 'recovery-actor');
    else await s.lifecycle.releaseSpot('play', 'recovery-spot');
    await s.outage();
    assert.equal(await s.renew(), true);
    await s.lifecycle.reclaimOwnerRows(s.publish());
    assert.throws(() => s.runtime.executionAllowed(s.execution), {
      kind: internal.ZLinkFrameworkErrorKind.NotFound
    });
    assert.equal(s.discarded(), 1);
  });
}

for (const provider of [false, true]) {
  for (const loss of ['replaced-token', 'preserve-rejected']) {
    test(`queued ownership loss is NotFound (${provider}/${loss}) repeated 100 times`, async (t) => {
      for (let iteration = 0; iteration < 100; iteration++) {
        await t.test(String(iteration), async (t) => {
          const s = await fixture(t, provider, 'actor', 10, (error) =>
            serial.discardPendingApplication(error)
          );
          const serial = new internal.ZLinkSerialExecutionQueue(async (record) => {
            try {
              record.resolve(await record.operation());
            } catch (error) {
              record.reject(error);
            } finally {
              record.release();
            }
          });
          serial.setExecutionPolicy(() => executionPolicy(s.runtime, s.execution));
          let finish, signalStarted;
          const started = new Promise((resolve) => {
            signalStarted = resolve;
          });
          const running = serial.submit(
            () =>
              new Promise((resolve) => {
                finish = resolve;
                signalStarted();
              })
          );
          await started;
          const work = serial.submit(() => assert.fail('application must not run'));
          const continuation = serial.submitContinuation(() =>
            assert.fail('continuation must not run')
          );
          const request = serial.submit(() => assert.fail('request must not run'));
          const outcomes = Promise.allSettled([work, continuation, request]);
          try {
            await s.outage();
            if (loss === 'replaced-token') {
              s.expire();
              assert.equal(
                (await s.store.claimOwnerLease(s.originalOwner.ownerId, 1000)).kind,
                'claimed'
              );
              assert.equal(await s.renew(), false);
            } else {
              await s.renew(true);
              await s.publish();
              s.store.compareExchangeAuthority = async () => ({
                kind: 'conflict',
                storeNow: new Date(0)
              });
              await s.lifecycle.reclaimOwnerRows();
            }
          } finally {
            finish();
          }
          await running;
          for (const result of await outcomes) {
            assert.equal(result.status, 'rejected');
            assert.equal(result.reason?.kind, internal.ZLinkFrameworkErrorKind.NotFound);
          }
          assert.equal(s.discarded(), 1);
        });
      }
    });
  }
}

for (const provider of [false, true]) {
  for (const retention of [false, true])
    test(`second outage uses the new claim lease (${provider}/${retention})`, async (t) => {
      const s = await fixture(t, provider, 'actor', 10, undefined, retention);
      await s.outage();
      s.tick(retention ? 1300 : 1000);
      assert.equal(s.discarded(), 1);
      assert.equal(await s.renew(true, 1400), true);
      await s.publish();
      await s.lifecycle.reclaimOwnerRows();
      const next = await s.addActor('second');
      assert.equal(s.runtime.executionAllowed(next.execution), true);
      assert.throws(() => s.runtime.executionAllowed(s.execution), {
        kind: internal.ZLinkFrameworkErrorKind.NotFound
      });
      await s.outage(1500);
      const {
        inspectRuntime
      } = require('../../packages/framework/dist/runtime/internal-observation');
      assert.deepEqual(s.runtime[inspectRuntime]().storeOutage, {
        startedAtMs: 1500,
        cutoffMs: retention ? 2600 : 2300,
        discarded: false
      });
      s.tick(retention ? 2599 : 2299);
      assert.equal(s.runtime.executionAllowed(next.execution), true);
      s.tick(retention ? 2600 : 2300);
      assert.equal(next.discarded(), 1);
      for (const owner of [s.execution, next.execution])
        assert.throws(() => s.runtime.executionAllowed(owner), {
          kind: internal.ZLinkFrameworkErrorKind.NotFound
        });
    });
  for (const terminal of ['resume', 'cutoff', 'loss', 'shutdown']) {
    test(`accepted queue work pauses during recovery after the admission deadline (${provider}/${terminal})`, async (t) => {
      let serial;
      const s = await fixture(t, provider, 'actor', 10, (error) =>
        serial.discardPendingApplication(error)
      );
      serial = new internal.ZLinkSerialExecutionQueue(async (record) => {
        try {
          record.resolve(await record.operation());
        } catch (error) {
          record.reject(error);
        } finally {
          record.release();
        }
      });
      serial.setExecutionPolicy(() => executionPolicy(s.runtime, s.execution));
      const started = deferred(),
        finish = deferred();
      const running = serial.submit(() => {
        started.resolve();
        return finish.promise;
      });
      await started.promise;
      let calls = 0,
        settled = 0;
      const pending = [
        serial.submit(() => {
          calls++;
        }),
        serial.submit(() => {
          calls++;
        })
      ];
      const outcomes = Promise.allSettled(
        pending.map((p) =>
          p.finally(() => {
            settled++;
          })
        )
      );
      await s.outage();
      // The gate closes only after the admission deadline at 1000; T moves to 2250.
      await s.renew(false, 1050);
      const publication = deferred();
      const recovery = s.lifecycle.reclaimOwnerRows(publication.promise);
      finish.resolve();
      await running;
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(settled, 0, 'accepted records remain pending');
      assert.equal(calls, 0);
      if (terminal === 'cutoff') s.tick(2250);
      if (terminal === 'loss') s.runtime.discardExecution(s.execution);
      if (terminal === 'shutdown') await s.runtime.stop();
      publication.resolve();
      await recovery;
      if (terminal === 'shutdown')
        assert.throws(() => s.runtime.executionAllowed(s.execution), {
          kind: internal.ZLinkFrameworkErrorKind.ShuttingDown
        });
      const results = await outcomes;
      assert.equal(calls, terminal === 'resume' ? 2 : 0);
      for (const result of results) {
        assert.equal(result.status, terminal === 'resume' ? 'fulfilled' : 'rejected');
        if (terminal !== 'resume')
          assert.equal(
            result.reason.kind,
            terminal === 'shutdown'
              ? internal.ZLinkFrameworkErrorKind.ShuttingDown
              : internal.ZLinkFrameworkErrorKind.NotFound
          );
      }
      if (terminal === 'resume') {
        const error = new Error('real handler failure');
        await assert.rejects(
          serial.submit(() => {
            throw error;
          }),
          (e) => e === error
        );
      }
    });
  }
}

for (const mode of [
  internal.ZLinkUserSpotExecutionMode.PerActor,
  internal.ZLinkUserSpotExecutionMode.SpotWide
]) {
  for (const terminal of ['resume', 'cutoff', 'loss']) {
    for (const stopOnUnhandledException of [false, true]) {
      for (const overrunPolicy of Object.values(internal.ZLinkTimerOverrunPolicy)) {
        test(`pending managed tick and member queues pause after the admission deadline (${mode}/${terminal}/${stopOnUnhandledException}/${overrunPolicy})`, async (t) => {
          let executor;
          const s = await fixture(t, false, 'user_spot', 10, (error) =>
            executor.discardPendingApplication(error)
          );
          const barrier = new internal.ZLinkExecutionBarrier();
          barrier.setExecutionPolicy(() => executionPolicy(s.runtime, s.execution));
          const serial = new internal.ZLinkSpotSerialTurnExecutor();
          executor = new internal.ZLinkSpotSerialExecutor(serial, mode, 'test-spot');
          executor.setExecutionBarrier(barrier);
          executor.setActorExecutionPolicy(() => executionPolicy(s.runtime, s.execution));
          const running = [],
            finish = [];
          const hold = async (submit) => {
            const ready = deferred(),
              gate = deferred();
            running.push(
              submit(() => {
                ready.resolve();
                return gate.promise;
              })
            );
            finish.push(gate.resolve);
            await ready.promise;
          };
          await hold((operation) => executor.executeSpot(operation));
          if (mode === internal.ZLinkUserSpotExecutionMode.PerActor) {
            await hold((operation) =>
              executor.executeActor('member', (actorSerial) => actorSerial.execute(operation))
            );
            await hold((operation) => executor.executeTimer('pending', operation));
          }
          let calls = 0,
            settled = 0,
            failures = 0;
          const ticks = [];
          const pending = [
            executor.executeSpot(() => {
              calls++;
            }),
            executor.executeActor('member', (actorSerial) =>
              actorSerial.execute(() => {
                calls++;
              })
            )
          ];
          let tickWork, pendingTick;
          const timer = new internal.ZLinkManagedTimer(
            'pending',
            100,
            { overrunPolicy, maxCatchUpTicks: 1, stopOnUnhandledException },
            (tick) => {
              pendingTick = tick;
              tickWork = executor.executeTimer('pending', () => {
                ticks.push(tick);
              });
              return tickWork;
            },
            () => {
              failures++;
            },
            () => false,
            s.clock
          );
          t.after(() => timer.cancel());
          s.tick(200);
          await new Promise((resolve) => setImmediate(resolve));
          assert(tickWork);
          const pendingIdentity = {
            deliveryIndex: pendingTick.deliveryIndex,
            scheduledIndex: pendingTick.scheduledIndex
          };
          pending.push(tickWork);
          const outcomes = Promise.allSettled(
            pending.map((p) =>
              p.finally(() => {
                settled++;
              })
            )
          );
          await s.outage();
          // The gate closes only after the admission deadline at 1000; T moves to 2250.
          await s.renew(false, 1050);
          const publication = deferred();
          const recovery = s.lifecycle.reclaimOwnerRows(publication.promise);
          for (const release of finish) release();
          await Promise.all(running);
          await new Promise((resolve) => setImmediate(resolve));
          assert.equal(settled, 0);
          assert.equal(calls, 0);
          assert.equal(ticks.length, 0);
          assert.equal(failures, 0);
          assert.equal(timer.isDisposed, false);
          assert.deepEqual(
            {
              deliveryIndex: pendingTick.deliveryIndex,
              scheduledIndex: pendingTick.scheduledIndex
            },
            pendingIdentity
          );
          if (terminal === 'cutoff') s.tick(2250);
          if (terminal === 'loss') s.runtime.discardExecution(s.execution);
          publication.resolve();
          await recovery;
          const results = await outcomes;
          assert.equal(calls, terminal === 'resume' ? 2 : 0);
          assert.equal(ticks.length, terminal === 'resume' ? 1 : 0);
          for (const result of results)
            assert.equal(result.status, terminal === 'resume' ? 'fulfilled' : 'rejected');
          if (terminal === 'resume') {
            assert.equal(ticks[0].deliveryIndex, 1n);
            assert.strictEqual(ticks[0], pendingTick);
            assert.equal(ticks[0].scheduledIndex, pendingIdentity.scheduledIndex);
            assert.equal(failures, 0);
            const error = new Error('actual handler exception');
            await assert.rejects(
              executor.executeSpot(() => {
                throw error;
              }),
              (e) => e === error
            );
          }
          await timer.cancel();
        });
      }
    }
  }
}

for (const [deadline, renewedAt, accepted] of [
  ['ahead', 300, true],
  ['passed', 1050, false]
])
  test(`admission ${accepted ? 'accepts' : 'rejects'} new work during recovery with the admission deadline ${deadline}`, async (t) => {
    const s = await fixture(t, false);
    const serial = new internal.ZLinkSerialExecutionQueue(async (record) => {
      try {
        record.resolve(await record.operation());
      } catch (error) {
        record.reject(error);
      } finally {
        record.release();
      }
    });
    serial.setExecutionPolicy(() => executionPolicy(s.runtime, s.execution));
    const admission = new internal.ZLinkRuntimeAdmissionGate(() => s.runtime.ownerLeaseUsable);
    admission.setExecutionRuntime(() => s.runtime);
    admission.register('play');
    let admitted = 0;
    const submit = (operation) =>
      admission.run(
        'play',
        'Actor request',
        () =>
          serial.submit(operation, {
            onAdmitted: () => {
              admitted++;
            }
          }),
        internal.ReceiveKind.ActorRequest
      );
    await s.outage();
    await s.renew(false, renewedAt);
    let calls = 0;
    const work = submit(() => {
      calls++;
    });
    if (accepted) await work;
    else await assert.rejects(work, { kind: internal.ZLinkFrameworkErrorKind.ShuttingDown });
    assert.equal(calls, accepted ? 1 : 0);
    assert.equal(admitted, calls);
    await s.lifecycle.reclaimOwnerRows();
    await submit(() => {
      calls++;
    });
    assert.equal(calls, accepted ? 2 : 1);
  });

for (const provider of [false, true]) {
  for (const terminal of ['deadline', 'cancellation']) {
    test(`deadline latch does not extend an accepted request (${provider}/${terminal})`, async (t) => {
      const {
        RequestRuntime
      } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
      const requests = new RequestRuntime();
      t.after(() => requests.close());
      const s = await fixture(t, provider);
      const serial = new internal.ZLinkSerialExecutionQueue(async (record) => {
        try {
          record.resolve(await record.operation());
        } catch (error) {
          record.reject(error);
        } finally {
          record.release();
        }
      });
      serial.setExecutionPolicy(() => executionPolicy(s.runtime, s.execution));
      const started = deferred(),
        finish = deferred();
      const holding = serial.submit(() => {
        started.resolve();
        return finish.promise;
      });
      await started.promise;
      const controller = new AbortController();
      let calls = 0,
        settled = 0,
        entry,
        withdrawn = 0;
      const request = requests.request(10_000, controller.signal, (pending) => {
        entry = pending;
        return serial.submit(
          () => {
            calls++;
          },
          {
            onWithdrawable: (withdraw) => {
              const terminal = () => {
                if (withdraw()) withdrawn++;
              };
              void pending.promise.then(terminal, terminal);
            }
          }
        );
      });
      const outcome = request.finally(() => {
        settled++;
      });
      const expected =
        terminal === 'deadline'
          ? { kind: internal.ZLinkFrameworkErrorKind.DeadlineExceeded }
          : { name: 'AbortError' };
      const rejected = assert.rejects(outcome, expected);
      const deadline = entry.deadlineMs;
      s.tick(1001);
      finish.resolve();
      await holding;
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(calls, 0);
      assert.equal(settled, 0);
      assert.equal(entry.deadlineMs, deadline);
      if (terminal === 'deadline') requests.registry.expire(deadline + 1, Infinity);
      else controller.abort();
      await rejected;
      assert.equal(withdrawn, 1);
      assert.equal(settled, 1);
      s.setNow(999);
      assert.equal(await s.runtime.renewOwnerLeaseOnce(), true);
      await serial.whenIdle();
      assert.equal(calls, 0, 'terminal work never starts after renewal');
      assert.equal(settled, 1);
    });
  }
}

test('a Spot claim resolved during a deadline latch is checked before dequeue', async (t) => {
  const s = await fixture(t, false);
  const barrier = new internal.ZLinkExecutionBarrier();
  barrier.setExecutionPolicy(() => executionPolicy(s.runtime, s.execution));
  const serial = new internal.ZLinkSpotSerialTurnExecutor();
  serial.setExecutionBarrier(barrier);
  const started = deferred(),
    finish = deferred();
  const holding = serial.executeControlLifecycleOperation(
    () => {
      started.resolve();
      return finish.promise;
    },
    { canExecuteApplication: () => true }
  );
  await started.promise;
  const seal = barrier.seal('relocation');
  let calls = 0;
  const accepted = serial.post(() => {
    calls++;
  });
  await new Promise((resolve) => setImmediate(resolve));
  s.tick(1001);
  barrier.abort(seal);
  finish.resolve();
  await holding;
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(calls, 0, 'claim resolution cannot bypass the paused dequeue decision');
  s.setNow(999);
  assert.equal(await s.runtime.renewOwnerLeaseOnce(), true);
  await accepted;
  assert.equal(calls, 1);
});

test('a discarded Store outage does not block a new Instance Spot request', async (t) => {
  const scenario = await fixture(t, false, 'instance_spot');
  const { runtime, execution } = scenario;
  const admission = new ZLinkRuntimeAdmissionGate(() => runtime.ownerAdmissionOpen);
  admission.setExecutionRuntime(() => runtime);
  admission.register('play');

  await scenario.outage();
  // A new claim keeps the original T at 1300 and an own admission deadline after it.
  assert.equal(await scenario.renew(true, 1200), true);
  assert.equal(admission.accepts('play', ReceiveKind.SpotRequest), false);
  scenario.tick(1300);

  assert.equal(runtime.ownerLeaseUsable, true);
  assert.equal(runtime.ownerAdmissionOpen, true);
  assert.equal(runtime.executionDecision(execution), 'lost');
  admission.claim('play', 'Instance Spot ingress', ReceiveKind.InstanceSpotActivation).close();
  admission.claim('play', 'Spot route dispatch', ReceiveKind.SpotRequest).close();
  assert.equal(runtime.executionDecision(execution), 'lost');
  assert.equal(admission.pending('play'), 0);
});

// Two real hosts over one injected Store. Location runtime §5.1: a failed renewal followed by a
// successful one with the same token keeps every steady object whose Store record still carries
// this host's own last write.
const REPLACED_TOKEN_MARGIN_MS = 12_000;

async function retainedHosts(t, fencingMarginMs = 1) {
  const hostClock = fixedRidHostClock(t);
  let storeAdvanceMs = 0;
  const meshName = 'retained';
  const provider = new internal.ZLinkInMemoryProviderLocationStore(
    () => new Date(Date.now() + storeAdvanceMs)
  );
  const repository = new internal.ZLinkLocationStoreRepository(provider);
  const relocations = new MemoryRelocationStore();
  const apps = [];
  const running = () => apps.map((app) => app.get(nest.ZLINK_FRAMEWORK_RUNTIME));
  const clock = {
    /** A jump is not silence of a mesh peer: the hosts stay connected. */
    advance(milliseconds) {
      for (const host of running()) {
        const topology = host.spotNodeRuntime?.meshNode(meshName)?.stateful?.raw.topology;
        for (const { liveness } of topology?.peers() ?? [])
          liveness?.recordReceived(performance.now() + milliseconds);
      }
      hostClock.advance(milliseconds);
    }
  };
  async function renewLeases(hosts) {
    for (const host of hosts)
      assert.equal(await host.locationOwner.currentRuntime.renewOwnerLeaseOnce(), true);
  }
  const joins = [];
  let onClosing;
  let onCell;
  const objects = [];
  class Count {}
  class Leave {}
  class Join {
    constructor(spotId) {
      this.spotId = spotId;
    }
  }
  const count = (object) => ({ object: object.identity, value: ++object.value });
  class Counted {
    identity = objects.push(this);
    value = 0;
  }
  class Player extends Counted {
    constructor(context) {
      super();
      this.context = context;
    }
    async onJoinCompleted(completion) {
      joins.shift()?.resolve(completion);
    }
  }
  class PlayerFactory {
    create(context) {
      return new Player(context);
    }
  }
  class Entry {
    async onLeaveActor() {}
  }
  let onInitialize;
  class Room extends Counted {
    onInitialize() {
      onInitialize?.();
    }
    async onActorJoin() {
      return { accepted: true };
    }
    async onJoinedActor(actor) {
      this.member = actor;
    }
    async onLeaveActor() {}
    async onClosing() {
      await onClosing?.();
    }
  }
  class Cell extends Counted {
    onInitialize() {
      onInitialize?.();
    }
  }
  class Remote extends Room {}
  class ActorCount {
    handle(_spot, actor) {
      return count(actor);
    }
  }
  class EntryActorCount extends ActorCount {}
  class ActorMove {
    handle(_spot, actor, _context, { spotId }) {
      (spotId === undefined
        ? actor.context.joinEntrySpot()
        : actor.context.joinSpot(spotId)
      ).defer();
    }
  }
  class EntryActorMove extends ActorMove {}
  class EntryActorDrop {
    async handle(_spot, actor) {
      await actor.context.boundSession.disconnect();
      return {};
    }
  }
  class RoomCount {
    handle(spot) {
      return count(spot);
    }
  }
  class CellCount {
    async handle(spot) {
      const counted = count(spot);
      await onCell?.(counted.object);
      return counted;
    }
  }
  class RoomLeave {
    async handle(spot) {
      await spot.context.leaveActor(spot.member);
      return {};
    }
  }
  const actor = () => Player;
  nest.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Count' })(RoomCount);
  nest.zlinkSpotPacketHandler({ spot: () => Cell, packetName: 'Count' })(CellCount);
  nest.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Leave' })(RoomLeave);
  nest.zlinkSpotActorRequestHandler({ spot: () => Room, actor, packetName: 'Count' })(ActorCount);
  nest.zlinkSpotActorSendHandler({ spot: () => Room, actor, packetName: 'Join' })(ActorMove);
  nest.zlinkEntrySpotActorRequestHandler({ entrySpot: () => Entry, actor, packetName: 'Count' })(
    EntryActorCount
  );
  nest.zlinkEntrySpotActorSendHandler({ entrySpot: () => Entry, actor, packetName: 'Join' })(
    EntryActorMove
  );
  nest.zlinkEntrySpotActorRequestHandler({ entrySpot: () => Entry, actor, packetName: 'Drop' })(
    EntryActorDrop
  );
  let boundActor;
  class SessionFactory {
    create(context) {
      return {
        context,
        async onDispatch() {
          await context.actors.bindOrGet(boundActor);
          await context.client.reply({}).submit();
        }
      };
    }
  }
  t.after(async () => {
    for (const app of apps.reverse()) await app.close();
  });

  async function start(rid, { sessions = false } = {}) {
    const builder = nest
      .zlinkFramework()
      .addLocationStore(provider)
      .addRelocationStore(relocations);
    builder
      .configureLocations()
      .pollingIntervalMs(20)
      .ownerLeaseTtlMs(60_000)
      .ownerLeaseRenewIntervalMs(20_000)
      .ownerLeaseRenewTimeoutMs(1_000)
      .ownerLeaseFencingMarginMs(fencingMarginMs)
      .storeOutageRetention(true);
    const route = builder.addRouteMesh(meshName).listen('tcp://127.0.0.1:0').routingId(rid);
    route.channel(meshName).server();
    const objectServer = route
      .objects()
      .server()
      .addEntrySpot(Entry, 'Player')
      .addActorFactory('Player', PlayerFactory, (factory) => factory.recreateOnRelocation())
      .addSpotFactory('Room', Room, (factory) => factory.recreateOnRelocation())
      .addInstanceSpotFactory('Cell', Cell, (factory) => factory.recreateOnRelocation());
    if (sessions)
      builder
        .addStreamNode('clients')
        .bind('ws://127.0.0.1:*')
        .enableActorDispatch()
        .registerSession(SessionFactory);
    // Only this host can place a Remote room.
    if (rid === 'target')
      objectServer.addSpotFactory('Remote', Remote, (factory) => factory.disableRelocation());
    class App {}
    Module({
      imports: [nest.ZLinkModule.forRoot(builder.build())],
      providers: [
        Room,
        Remote,
        Cell,
        RoomCount,
        CellCount,
        RoomLeave,
        ActorCount,
        EntryActorCount,
        ActorMove,
        EntryActorMove,
        EntryActorDrop,
        SessionFactory
      ]
    })(App);
    const create = () =>
      NestFactory.createApplicationContext(App, { logger: false, abortOnError: false });
    const earlier = running();
    const app = await (sessions ? createBrowserSafeStreamApp(create, 'clients') : create());
    apps.push(app);
    const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    // Each wait for the fixed RID moves the clock of every host, which can close the admission of
    // the earlier ones.
    for (let recovery = 0; recovery < 2; recovery++) {
      await finishFixedRidHostStartup(
        host,
        clock,
        internal.ZLinkFrameworkRuntimeState.Preparing,
        2 * fencingMarginMs + 1,
        1
      );
      await renewLeases(earlier);
    }
    return { app, host };
  }

  return {
    start,
    provider,
    repository,
    onClosing(callback) {
      onClosing = callback;
    },
    /** Runs inside the turn that counts a Cell, with the identity of that Cell. */
    onCell(callback) {
      onCell = callback;
    },
    stateful: ({ host }) => host.spotNodeRuntime.meshNode(meshName).stateful,
    onInitialize(callback) {
      onInitialize = callback;
    },
    async stop({ app }) {
      apps.splice(apps.indexOf(app), 1);
      await app.close();
    },
    decision: ({ host }, object) =>
      host.locationOwner.currentRuntime.executionDecision(objects[object - 1]),
    async populate(node, ...units) {
      const all = units.length === 0;
      const created = [];
      if (all || units.includes('room')) {
        await this.createRoom(node, 'room');
        await this.createActor(node, 'member');
        await this.join(node, 'member', 'room');
        created.push(['user_spot', 'room'], ['actor', 'member']);
      }
      if (all || units.includes('cell')) created.push(['instance_spot', 'cell']);
      if (all || units.includes('entry')) {
        await this.createActor(node, 'entry');
        created.push(['actor', 'entry']);
      }
      for (const [kind, id] of created) await this[counted[kind]](node, id);
      return created;
    },
    async connect(...nodes) {
      for (const { app } of nodes)
        for await (const { status } of app
          .get(nest.ZLINK_ROUTE_MESH_RUNTIME)
          .observe(meshName, 64, t.signal))
          if (status.isReady && status.readyPeerCount >= nodes.length - 1) break;
    },
    createRoom: ({ app }, id, type = 'Room') =>
      app.get(nest.ZLINK_SPOT_MANAGER).getOrCreate(id, type).inMesh(meshName).submit(),
    createActor: ({ app }, id) =>
      app.get(nest.ZLINK_ACTOR_MANAGER).create(id, 'Player').inMesh(meshName).submit(),
    countRoom: ({ app }, id) =>
      app.get(nest.ZLINK_SPOT_OUTBOUND).requestToSpot(id, new Count()).submit(),
    /** Returns the last joined Actor of the Room to the Entry Spot of the same host. */
    leaveRoom: ({ app }, id) =>
      app.get(nest.ZLINK_SPOT_OUTBOUND).requestToSpot(id, new Leave()).submit(),
    countCell: ({ app }, id) =>
      app
        .get(nest.ZLINK_SPOT_OUTBOUND)
        .requestToSpot(id, new Count())
        .instanceSpot('Cell')
        .inMesh(meshName)
        .submit(),
    countActor: ({ app }, id) =>
      app.get(nest.ZLINK_ACTOR_CLIENT).requestToActor(id, new Count()).submit(),
    /** Binds a client Session of `node` to the Actor; `closed` resolves when it disconnects. */
    async bindSession(node, id) {
      boundActor = await node.app.get(nest.ZLINK_ACTOR_MANAGER).find(id);
      const client = connector.zlinkStreamConnectorFactory.create({
        endpoint: node.host.getListenerStatus('stream', 'clients').endpoint,
        dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
      });
      t.after(() => client.close());
      const { promise: closed, resolve } = deferred();
      client.onDisconnected(() => resolve());
      await client.connect();
      await client.request({}).packetName('Bind').submit();
      return { closed };
    },
    /** The Actor in the Entry Spot closes its bound Session. */
    dropSession: ({ app }, id) =>
      app.get(nest.ZLINK_ACTOR_CLIENT).requestToActor(id, {}).packetName('Drop').submit(),
    /** One scheduled discovery of a host: it reads the live descriptors of its mesh. */
    poll: ({ host }) => host.spotNodeRuntime.autoConnectLoops[0].tick(),
    /** Resolves when the Join is submitted, with the promise of its completion. */
    async requestJoin({ app }, id, spotId) {
      const { promise: completion, resolve } = deferred();
      joins.push({ resolve });
      await app.get(nest.ZLINK_ACTOR_CLIENT).sendToActor(id, new Join(spotId)).submit();
      return { completion };
    },
    async join(node, id, spotId) {
      const { completion } = await this.requestJoin(node, id, spotId);
      assert.equal((await completion).status, 'accepted');
    },
    async relocate(source, target) {
      const result = await source.host.relocate({
        mode: internal.ZLinkFrameworkRelocationMode.PlannedMaintenance,
        deadlineMs: 15_000
      });
      // The source returns at the committed owner; the target may still normalize its records.
      await Promise.all(
        [...target.host.serviceRelocation.targetStages.values()].map(({ terminal }) => terminal)
      );
      return result.outcome;
    },
    async failRenewal({ host }) {
      const runtime = host.locationOwner.currentRuntime;
      const renewal = t.mock.method(runtime.stores.ownerLeaseStore, 'renewOwnerLease', async () => {
        throw new Error('Store unavailable');
      });
      assert.equal(await runtime.renewOwnerLeaseOnce(), false);
      renewal.mock.restore();
    },
    async renew({ host }) {
      const recovered = waitForNextHostOwnerRecovery(host);
      assert.equal(await host.locationOwner.currentRuntime.renewOwnerLeaseOnce(), true);
      await recovered;
      // The host takes the next recovery only after it recorded the end of this one.
      await new Promise(setImmediate);
    },
    /** Resolves when no object of `node` waits for its confirmation. */
    async confirmed({ host }) {
      const runtime = host.locationOwner.currentRuntime;
      await reached('every object is confirmed', () => !runtime.ownerLeaseRecoveryRequired);
    },
    advance(elapsedMs) {
      clock.advance(elapsedMs);
      storeAdvanceMs += elapsedMs;
    },
    /** Lets the owner lease of a lone host end, `elapsedMs` after a renewal, and claims a token. */
    async claimAfter(node, elapsedMs) {
      const { leaseGeneration } = node.host.locationOwner.currentRuntime.currentOwnerToken;
      this.advance(elapsedMs);
      await this.renew(node);
      const token = node.host.locationOwner.currentRuntime.currentOwnerToken;
      assert.ok(token.leaseGeneration > leaseGeneration);
    },
    async failThenRenew(node, during) {
      const runtime = node.host.locationOwner.currentRuntime;
      const owner = runtime.currentOwnerToken;
      await this.failRenewal(node);
      await during?.();
      await this.renew(node);
      assert.deepEqual(runtime.currentOwnerToken, owner);
    },
    /**
     * Expires the token of a host started with REPLACED_TOKEN_MARGIN_MS and claims a new one
     * before T. The `others` keep running under their own tokens.
     */
    async replaceToken(node, { during, others = [] } = {}) {
      const runtime = node.host.locationOwner.currentRuntime;
      const { ownerId, leaseGeneration } = runtime.currentOwnerToken;
      const otherHosts = others.map(({ host }) => host);
      // T counts from this renewal, not from the start of the host.
      await renewLeases([node.host, ...otherHosts]);
      await this.failRenewal(node);
      await during?.();
      // Real time only adds to this clock: a claim needs 72 seconds and T is at 84. The admission
      // of the others closes 48 seconds after a renewal, so they renew halfway.
      for (let step = 0; step < 2; step++) {
        clock.advance(36_500);
        storeAdvanceMs += 36_500;
        await renewLeases(otherHosts);
      }
      // An expired lease vouches for no earlier one.
      assert.equal(runtime.previousOwnerLeaseGeneration, undefined);
      await this.renew(node);
      const token = runtime.currentOwnerToken;
      assert.equal(token.ownerId, ownerId);
      assert.ok(token.leaseGeneration > leaseGeneration);
      assert.equal(runtime.previousOwnerLeaseGeneration, leaseGeneration);
      if (others.length !== 0) {
        // The others dropped this host when its lease expired. They find it again.
        for (const host of [node, ...others]) await this.poll(host);
        await this.connect(node, ...others);
      }
      return token;
    }
  };
}

const counted = {
  user_spot: 'countRoom',
  instance_spot: 'countCell',
  actor: 'countActor'
};

/** Counts once on every object, then proves which of the same objects still execute. */
async function countObjects(hosts, node, objects, caller = node) {
  const counts = {};
  for (const [kind, id] of objects) counts[id] = await hosts[counted[kind]](caller, id);
  return {
    counts,
    decisions: () =>
      Object.fromEntries(
        Object.entries(counts).map(([id, { object }]) => [id, hosts.decision(node, object)])
      ),
    async assertRetained() {
      assert.deepEqual(this.decisions(), everyObject(objects, 'allowed'));
      for (const [kind, id] of objects) {
        const { object, value } = counts[id];
        const next = await hosts[counted[kind]](caller, id);
        assert.deepEqual(next, { object, value: value + 1 }, id);
      }
    }
  };
}
const everyObject = (objects, decision) =>
  Object.fromEntries(objects.map(([, id]) => [id, decision]));
async function rewrite(hosts, objects, changed) {
  for (const [kind, id] of objects) {
    const key = encodeAuthorityKey(kind, id);
    const current = await hosts.repository.readAuthority(key);
    const { storeVersion } = current;
    const payload = changed ? changedPayload(kind, current) : current.payload;
    const mutation = { kind: 'put', generationTransition: 'preserve', payload };
    const result = await hosts.repository.compareExchangeAuthority(key, storeVersion, mutation);
    assert.equal(result.kind, 'stored');
  }
}

/** Moves the objects of a new source to a new target, which `intercept` can prepare first. */
async function relocated(hosts, units = [], intercept) {
  const source = await hosts.start('source');
  const objects = await hosts.populate(source, ...units);
  const target = await hosts.start('target');
  await hosts.connect(source, target);
  intercept?.(target);
  assert.equal(
    await hosts.relocate(source, target),
    internal.ZLinkFrameworkRelocationOutcome.Relocated
  );
  return { target, objects };
}

/** The first authority writes after a recovery: both Actors change their membership. */
async function firstMembershipWrites(hosts, node) {
  await hosts.join(node, 'member', undefined);
  await hosts.join(node, 'entry', 'room');
}

for (const [outcome, write] of [
  ['keeps the object'],
  ['keeps the object whose version alone changed', (...args) => rewrite(...args, false)],
  ['discards content this host did not write', (...args) => rewrite(...args, true)]
]) {
  const discarded = outcome.startsWith('discards');
  test(`recovery after the first Instance message ${outcome}`, { timeout: 15_000 }, async (t) => {
    const hosts = await retainedHosts(t);
    const node = await hosts.start('node');
    const objects = [['instance_spot', 'cell']];
    const before = await countObjects(hosts, node, objects);
    await hosts.failThenRenew(node, () => write?.(hosts, objects));
    if (discarded) assert.deepEqual(before.decisions(), everyObject(objects, 'lost'));
    else await before.assertRetained();
  });

  test(`recovery after relocation ${outcome}`, { timeout: 15_000 }, async (t) => {
    const hosts = await retainedHosts(t);
    const { target, objects } = await relocated(hosts);
    const before = await countObjects(hosts, target, objects);
    await hosts.failThenRenew(target, () => write?.(hosts, objects));
    if (discarded) assert.deepEqual(before.decisions(), everyObject(objects, 'lost'));
    else {
      await before.assertRetained();
      await firstMembershipWrites(hosts, target);
    }
  });
}

test(
  'recovery replaces an expired token and keeps every object',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t, REPLACED_TOKEN_MARGIN_MS);
    const node = await hosts.start('node');
    const objects = await hosts.populate(node);
    const before = await countObjects(hosts, node, objects);
    const stateful = hosts.stateful(node);
    const remember = stateful.rememberSpotRoute.bind(stateful);
    const { ownerLeaseGeneration } = stateful[inspectRuntime]().directSpotRoute('room');
    const gates = [];
    t.mock.method(stateful, 'rememberSpotRoute', (route, ...rest) => {
      const { spotId } = route.spot;
      if (route.ownerLeaseGeneration !== ownerLeaseGeneration)
        gates.push([spotId, before.decisions()[spotId]]);
      remember(route, ...rest);
    });
    const token = await hosts.replaceToken(node, {
      during: () => hosts.join(node, 'entry', 'room')
    });
    // Each route took the new lease while the gate of its Spot was still closed.
    assert.deepEqual(gates.sort(), [
      ['cell', 'paused'],
      ['room', 'paused']
    ]);
    await before.assertRetained();
    await hosts.join(node, 'member', undefined);
    for (const [kind, id] of objects) {
      const authority = await hosts.repository.readAuthority(encodeAuthorityKey(kind, id));
      assert.equal(authority.ownerLeaseGeneration, token.leaseGeneration, id);
    }
    // Close forgets the route by the exact StoreVersion of the authority it closes.
    await hosts.join(node, 'entry', undefined);
    const spots = node.app.get(nest.ZLINK_SPOT_MANAGER);
    const route = () => stateful[inspectRuntime]().directSpotRoute('room');
    assert.equal(route().ownerLeaseGeneration, token.leaseGeneration);
    assert.equal(await spots.close(await spots.find('room')), true);
    assert.equal(route(), undefined);
  }
);

test(
  'recovery with a replaced token serves the requests of another host',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t, REPLACED_TOKEN_MARGIN_MS);
    const node = await hosts.start('node');
    const objects = await hosts.populate(node);
    const caller = await hosts.start('caller');
    await hosts.connect(node, caller);
    const before = await countObjects(hosts, node, objects, caller);
    const resolver = caller.host.cachedLocationSpotRouteResolver;
    const resolve = resolver.resolve.bind(resolver);
    const cached = new Map([
      ['room', await resolve('room')],
      ['cell', await resolve('cell', undefined, true)]
    ]);
    const token = await hosts.replaceToken(node, { others: [caller] });
    for (const { ownerLeaseGeneration } of cached.values())
      assert.ok(ownerLeaseGeneration < token.leaseGeneration);
    // The first call for each Spot still uses the route that was cached under the old token.
    t.mock.method(resolver, 'resolve', async (spotId, ...rest) => {
      const route = cached.get(String(spotId));
      cached.delete(String(spotId));
      return route ?? (await resolve(spotId, ...rest));
    });
    // The owner fence refuses it. Without an Instance intent the call ends there (Spot address
    // messaging §9) and the next one reads the authority; with one, the same request follows it.
    await assert.rejects(hosts.countRoom(caller, 'room'), {
      kind: internal.ZLinkFrameworkErrorKind.Unavailable
    });
    await before.assertRetained();
    assert.equal(cached.size, 0);
    // An Actor of the other host joins under the new token.
    let visitor;
    let visitors = 0;
    do {
      await hosts.createActor(caller, `visitor-${++visitors}`);
      visitor = await caller.app.get(nest.ZLINK_ACTOR_MANAGER).find(`visitor-${visitors}`);
    } while (String(visitor.nodeRid) !== 'caller');
    await hosts.join(caller, visitor.actorId, 'room');
    assert.equal((await hosts.countActor(caller, visitor.actorId)).value, 1);
  }
);

for (const sessionHost of ['node', 'gateway'])
  for (const action of ['closes', 'moves with'])
    for (const discovered of [false, true]) {
      const when = discovered ? 'after two tokens and a discovery' : 'before discovery';
      const name = `an Actor ${action} its Session on ${sessionHost} ${when}`;
      test(`recovery with a replaced token: ${name}`, { timeout: 15_000 }, async (t) => {
        const hosts = await retainedHosts(t, REPLACED_TOKEN_MARGIN_MS);
        const node = await hosts.start('node', { sessions: sessionHost === 'node' });
        await hosts.populate(node, 'entry');
        const others = [];
        if (sessionHost !== 'node') others.push(await hosts.start(sessionHost, { sessions: true }));
        if (action !== 'closes') others.push(await hosts.start('target'));
        if (others.length !== 0) await hosts.connect(node, ...others);
        const owner = sessionHost === 'node' ? node : others[0];
        const { closed } = await hosts.bindSession(owner, 'entry');
        const replace = () =>
          hosts.replaceToken(owner, {
            others: [node, ...others].filter((host) => host !== owner)
          });
        // Until its scheduled discovery the Actor owner sends the lease of the bind. The Session owner
        // accepts it right after one replacement; after two, only the discovered lease is accepted.
        if (!discovered) t.mock.method(hosts.stateful(node), 'refreshSessionOwnerLeases', () => {});
        await replace();
        if (discovered) await replace();
        await hosts.poll(node);
        if (action === 'closes') {
          await hosts.dropSession(node, 'entry');
          await closed;
        } else {
          await hosts.createRoom(others.at(-1), 'remote', 'Remote');
          await hosts.join(node, 'entry', 'remote');
        }
      });
    }

for (const release of ['answered', 'unanswered']) {
  const name = `recovery replaces an expired token after a relocation whose ${release} release was stored`;
  test(name, { timeout: 15_000 }, async (t) => {
    const hosts = await retainedHosts(t, REPLACED_TOKEN_MARGIN_MS);
    let lost = 0;
    const { target, objects } = await relocated(hosts, [], ({ host }) => {
      if (release === 'answered') return;
      const store = host.serviceRelocation.options.locationStore();
      const write = store.compareExchangeAuthority.bind(store);
      t.mock.method(store, 'compareExchangeAuthority', async (key, version, mutation, signal) => {
        const result = await write(key, version, mutation, signal);
        if (mutation.relocation !== null) return result;
        lost++;
        throw new Error('Store reply lost');
      });
    });
    assert.equal(lost, release === 'answered' ? 0 : objects.length);
    const before = await countObjects(hosts, target, objects);
    await hosts.replaceToken(target);
    // Token replacement requires the exact version of the last write to each record.
    assert.deepEqual(before.decisions(), everyObject(objects, 'allowed'));
  });
}

for (const unit of ['room', 'cell', 'entry']) {
  for (const phase of ['cleaning', 'completed']) {
    const name = `recovery keeps the relocated ${unit} whose ${phase} reply was lost`;
    test(name, { timeout: 15_000 }, async (t) => {
      const hosts = await retainedHosts(t);
      let lost = 0;
      const { target, objects } = await relocated(hosts, [unit], ({ host }) => {
        const store = host.serviceRelocation.options.locationStore();
        const write = store.compareExchangeAuthority.bind(store);
        t.mock.method(store, 'compareExchangeAuthority', async (key, version, mutation, signal) => {
          const result = await write(key, version, mutation, signal);
          if (mutation.relocation?.phase !== phase) return result;
          lost++;
          throw new Error('Store reply lost');
        });
      });
      assert.equal(lost, 1);
      const before = await countObjects(hosts, target, objects);
      await hosts.failThenRenew(target);
      await before.assertRetained();
    });
  }
}

for (const unit of ['room', 'cell']) {
  const name = `an outage observed as the relocated ${unit} is published keeps it`;
  test(`recovery: ${name}`, { timeout: 15_000 }, async (t) => {
    const hosts = await retainedHosts(t);
    const { target, objects } = await relocated(hosts, [unit], (node) => {
      const spots = node.host.spotManager;
      const publish = spots.publishRelocationSpot.bind(spots);
      t.mock.method(spots, 'publishRelocationSpot', async (...args) => {
        await publish(...args);
        await hosts.failRenewal(node);
      });
    });
    const before = await countObjects(hosts, target, objects);
    await hosts.renew(target);
    await before.assertRetained();
  });
}

// A host relocation publishes its descriptor first, which settles the recovery of its Spots before
// they are sealed. An Actor Join is the relocation that a renewal can observe halfway.
test(
  'recovery leaves an Actor to a Join that is still Prepared',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t);
    const source = await hosts.start('source');
    const objects = await hosts.populate(source, 'entry');
    const before = await countObjects(hosts, source, objects);
    const target = await hosts.start('target');
    await hosts.connect(source, target);
    await hosts.createRoom(target, 'remote', 'Remote');
    const [prepared, release] = [deferred(), deferred()];
    const relocation = target.host.serviceRelocation;
    const reserve = relocation.reserveTargetForPrepare.bind(relocation);
    t.mock.method(relocation, 'reserveTargetForPrepare', async (...args) => {
      const reservation = await reserve(...args);
      prepared.resolve();
      await release.promise;
      return reservation;
    });
    t.mock.method(relocation.targetStages, 'set', () => {
      throw new Error('PREPARE refused');
    });
    let completion;
    try {
      await hosts.failThenRenew(source, async () => {
        ({ completion } = await hosts.requestJoin(source, 'entry', 'remote'));
        await prepared.promise;
      });
      const { relocation: progress } = await hosts.repository.readAuthority(
        encodeAuthorityKey('actor', 'entry')
      );
      assert.equal(progress.phase, 'prepared');
      assert.deepEqual(before.decisions(), everyObject(objects, 'allowed'));
    } finally {
      release.resolve();
    }
    assert.equal((await completion).status, 'failed');
    await before.assertRetained();
    // The settled source is an ordinary retained object for the next outage.
    await hosts.failThenRenew(source);
    before.counts.entry.value += 1;
    await before.assertRetained();
  }
);

test('recovery waits for a Join whose Store reply is late', { timeout: 15_000 }, async (t) => {
  const hosts = await retainedHosts(t);
  const node = await hosts.start('node');
  await hosts.createRoom(node, 'room');
  await hosts.createActor(node, 'joins');
  const objects = [['actor', 'joins']];
  const before = await countObjects(hosts, node, objects);
  await hosts.failRenewal(node);
  const store = node.host.serviceRelocation.options.locationStore();
  const write = store.compareExchangeAuthority.bind(store);
  const [applied, reply] = [deferred(), deferred()];
  t.mock.method(store, 'compareExchangeAuthority', async (...args) => {
    const result = await write(...args);
    applied.resolve();
    await reply.promise;
    return result;
  });
  const { completion } = await hosts.requestJoin(node, 'joins', 'room');
  await applied.promise;
  await hosts.renew(node);
  assert.deepEqual(before.decisions(), { joins: 'allowed' });
  assert.equal(node.host.locationOwner.currentRuntime.ownerLeaseRecoveryRequired, true);
  reply.resolve();
  // The late reply starts the confirmation again, without another renewal.
  await hosts.confirmed(node);
  assert.equal((await completion).status, 'accepted');
  await before.assertRetained();
});

for (const unit of ['room', 'cell']) {
  const name = `the target stop removes the authority of a relocated ${unit} that failed to initialize`;
  test(name, { timeout: 15_000 }, async (t) => {
    const hosts = await retainedHosts(t);
    const { target, objects } = await relocated(hosts, [unit], () =>
      hosts.onInitialize(() => {
        throw new Error('initialization failed');
      })
    );
    const key = encodeAuthorityKey(...objects[0]);
    assert.equal((await hosts.repository.readAuthority(key)).kind, 'snapshot');
    // The member of the room ended with it.
    assert.equal(target.host.actorManager.getState('member'), undefined);
    // Nothing is left to bind: another execution under this ID has no record to recover with.
    const lifecycle = target.host.locationOwner.currentLifecycle;
    const execution = {};
    lifecycle.bindSpotExecution('retained', unit, execution);
    lifecycle.trackExecution(
      execution,
      () => true,
      () => {}
    );
    await hosts.failThenRenew(target);
    assert.equal(target.host.locationOwner.currentRuntime.executionDecision(execution), 'lost');
    await hosts.stop(target);
    assert.equal((await hosts.repository.readAuthority(key)).kind, 'missing');
  });
}

test(
  'recovery keeps Actors that joined and left during the outage',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t);
    const node = await hosts.start('node');
    await hosts.createRoom(node, 'room');
    for (const id of ['joins', 'leaves']) await hosts.createActor(node, id);
    await hosts.join(node, 'leaves', 'room');
    const before = await countObjects(hosts, node, [
      ['user_spot', 'room'],
      ['actor', 'joins'],
      ['actor', 'leaves']
    ]);
    await hosts.failThenRenew(node, async () => {
      await hosts.join(node, 'joins', 'room');
      await hosts.join(node, 'leaves', undefined);
    });
    await before.assertRetained();
  }
);

test(
  'recovery leaves a User Spot whose Closing was committed to its own close',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t);
    const node = await hosts.start('node');
    const [entered, release] = [deferred(), deferred()];
    const { spot } = await hosts.createRoom(node, 'room');
    const before = await countObjects(hosts, node, [['user_spot', 'room']]);
    hosts.onClosing(async () => {
      entered.resolve();
      await release.promise;
    });
    const closing = node.app.get(nest.ZLINK_SPOT_MANAGER).close(spot);
    await entered.promise;
    try {
      await hosts.failThenRenew(node);
      assert.deepEqual(before.decisions(), { room: 'allowed' });
    } finally {
      release.resolve();
      await closing;
    }
  }
);

for (const refused of ['before', 'after']) {
  for (const unit of ['room', 'cell', 'entry']) {
    const name = `recovery keeps the source ${unit} refused ${refused} target preparation`;
    test(name, { timeout: 15_000 }, async (t) => {
      const hosts = await retainedHosts(t);
      const source = await hosts.start('source');
      const objects = await hosts.populate(source, unit);
      const before = await countObjects(hosts, source, objects);
      const target = await hosts.start('target');
      await hosts.connect(source, target);
      const relocation = target.host.serviceRelocation;
      const refuse = () => {
        throw new Error('PREPARE refused');
      };
      const refusal =
        refused === 'before'
          ? t.mock.method(relocation, 'reserveTargetForPrepare', refuse)
          : t.mock.method(relocation.targetStages, 'set', refuse);
      assert.notEqual(
        await hosts.relocate(source, target),
        internal.ZLinkFrameworkRelocationOutcome.Relocated
      );
      assert.notEqual(refusal.mock.callCount(), 0);
      await hosts.failThenRenew(source);
      await before.assertRetained();
      if (unit === 'room') await hosts.leaveRoom(source, 'room');
    });
  }
}

test(
  'a confirmation read that times out leaves the host open for the next renewal',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t);
    const node = await hosts.start('node');
    const objects = await hosts.populate(node);
    const before = await countObjects(hosts, node, objects);
    const { currentRuntime: runtime, currentLifecycle: lifecycle } = node.host.locationOwner;
    const read = t.mock.method(lifecycle.authorityStore, 'readAuthority', async () => {
      throw new Error('Store read timed out');
    });
    await hosts.failThenRenew(node);
    assert.notEqual(read.mock.callCount(), 0);
    read.mock.restore();
    assert.equal(runtime.ownerAdmissionOpen, true);
    assert.equal(runtime.ownerLeaseRecoveryRequired, true);
    await before.assertRetained();
    for (const counts of Object.values(before.counts)) counts.value += 1;
    await hosts.renew(node);
    assert.equal(runtime.ownerLeaseRecoveryRequired, false);
    await before.assertRetained();
  }
);

test(
  'recovery keeps an Actor that joins while its authority is read',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t);
    const node = await hosts.start('node');
    await hosts.createRoom(node, 'room');
    await hosts.createActor(node, 'joins');
    const before = await countObjects(hosts, node, [
      ['user_spot', 'room'],
      ['actor', 'joins']
    ]);
    await hosts.failRenewal(node);
    const { authorityStore } = node.host.locationOwner.currentLifecycle;
    const held = holdRead(t, authorityStore, encodeAuthorityKey('actor', 'joins'));
    const recovered = hosts.renew(node);
    await held.started;
    assert.deepEqual(before.decisions(), { room: 'allowed', joins: 'allowed' });
    await hosts.join(node, 'joins', 'room');
    held.reply.resolve();
    await recovered;
    await before.assertRetained();
  }
);

test(
  'recovery leaves a User Spot that closed while its authority was read to its own close',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t);
    const node = await hosts.start('node');
    const { spot } = await hosts.createRoom(node, 'room');
    const before = await countObjects(hosts, node, await hosts.populate(node, 'entry'));
    let closings = 0;
    hosts.onClosing(() => {
      closings++;
    });
    await hosts.failRenewal(node);
    const { currentRuntime: runtime, currentLifecycle: lifecycle } = node.host.locationOwner;
    const discard = t.mock.method(runtime, 'discardExecution');
    const held = holdRead(t, lifecycle.authorityStore, encodeAuthorityKey('user_spot', 'room'));
    const recovered = hosts.renew(node);
    await held.started;
    await node.app.get(nest.ZLINK_SPOT_MANAGER).close(spot);
    held.reply.resolve();
    await recovered;
    assert.equal(closings, 1);
    assert.equal(discard.mock.callCount(), 0);
    assert.equal(runtime.ownerLeaseRecoveryRequired, false);
    await before.assertRetained();
  }
);

test(
  'a recovery that failed after the owner reopened is repeated by the next renewal',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t);
    const node = await hosts.start('node');
    const { currentRuntime: runtime } = node.host.locationOwner;
    const reclaim = t.mock.method(
      node.host.channelRuntime,
      'reclaimLocationOwnerRows',
      async () => {
        throw new Error('Store write timed out');
      }
    );
    // Without any object left to confirm, only the failure itself asks for another recovery.
    await hosts.replaceToken(node);
    assert.equal(reclaim.mock.callCount(), 1);
    assert.equal(runtime.ownerAdmissionOpen, true);
    assert.equal(runtime.ownerLeaseRecoveryRequired, false);
    reclaim.mock.mockImplementation(async () => {});
    await hosts.renew(node);
    assert.equal(reclaim.mock.callCount(), 2);
  }
);

// The relocation begins before the outage, so the object is not retained. It returns to this host
// after the token was replaced, and its record still names the old one.
for (const [unit, lost] of [
  ['room', ['room', 'member']],
  ['cell', ['cell']],
  ['entry', ['entry']]
])
  test(
    `recovery with a replaced token discards the ${unit} that a relocation returns`,
    { timeout: 15_000 },
    async (t) => {
      const hosts = await retainedHosts(t, REPLACED_TOKEN_MARGIN_MS);
      const node = await hosts.start('node');
      const objects = await hosts.populate(node);
      const before = await countObjects(hosts, node, objects);
      let giveBack;
      if (unit === 'entry') {
        const state = node.host.actorManager.getState(unit);
        const session = await node.host.actorTransferRuntime.prepareMaintenanceSession(
          state.actor,
          state
        );
        giveBack = () => session.rollback();
      } else {
        const activation = node.host.spotManager.resolveRelocationActivation('retained', unit);
        const capture = await activation.captureRelocation();
        giveBack = () => assert.equal(activation.abortRelocation(capture), true);
      }
      await hosts.replaceToken(node);
      // The seal or the hold keeps its work, and nothing else starts with the old record.
      assert.deepEqual(before.decisions(), { ...everyObject(objects, 'allowed'), [unit]: 'lost' });
      await giveBack();
      assert.deepEqual(before.decisions(), {
        ...everyObject(objects, 'allowed'),
        ...Object.fromEntries(lost.map((id) => [id, 'lost']))
      });
    }
  );

for (const [record, lost] of [
  ['terminal', 1],
  ['inbox release', 2]
])
  test(
    `recovery keeps an Instance Spot whose first message ${record} reply was lost`,
    { timeout: 15_000 },
    async (t) => {
      const hosts = await retainedHosts(t);
      const node = await hosts.start('node');
      const { authorityStore } = node.host.locationOwner.currentLifecycle;
      const key = encodeAuthorityKey('instance_spot', 'cell');
      const write = authorityStore.compareExchangeAuthority.bind(authorityStore);
      const recorded = deferred();
      let writes = 0;
      const store = t.mock.method(authorityStore, 'compareExchangeAuthority', async (...args) => {
        const result = await write(...args);
        if (args[0].value !== key.value) return result;
        writes += 1;
        if (writes === 2) recorded.resolve();
        if (writes === lost) throw new Error('Store reply lost');
        return result;
      });
      const before = await countObjects(hosts, node, [['instance_spot', 'cell']]);
      await recorded.promise;
      store.mock.restore();
      await hosts.failThenRenew(node);
      await before.assertRetained();
    }
  );

test(
  'host shutdown ends every own write when the Store never answers one',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t);
    const node = await hosts.start('node');
    await hosts.createRoom(node, 'room');
    await hosts.createActor(node, 'joins');
    const { currentLifecycle: lifecycle } = node.host.locationOwner;
    const actor = await node.app.get(nest.ZLINK_ACTOR_MANAGER).find('joins');
    const write = hosts.provider.write.bind(hosts.provider);
    const held = deferred();
    t.mock.method(hosts.provider, 'write', (request, ...rest) => {
      if (!request.mutations.some(({ key }) => key.value.includes('authority\0actor\0joins')))
        return write(request, ...rest);
      // The provider ignores the signal, as a Store of an application may.
      held.resolve();
      return new Promise(() => {});
    });
    await hosts.requestJoin(node, 'joins', 'room');
    await held.promise;
    // Closing waits for the Join write and has no signal of its own.
    const closing = lifecycle.beginActorClosing(actor).then(
      () => 'closed',
      () => 'failed'
    );
    const { outcome } = await node.host.shutdown({ deadlineMs: 500 });
    assert.equal(outcome, internal.ZLinkFrameworkTerminationOutcome.ForceStopped);
    assert.equal(await closing, 'failed');
  }
);

// The host margin is 12 seconds: a claim needs 72 seconds after the last renewal, and T is at 84.
for (const [when, outage, elapsedMs, kept] of [
  ['without an outage', undefined, 73_000, []],
  ['by an outage that began during the close', 'after', 73_000, ['room', 'member', 'cell']],
  ['after T', 'before', 90_000, []]
])
  test(
    `an Actor whose close is refused is discarded when its token was replaced ${when}`,
    { timeout: 15_000 },
    async (t) => {
      const hosts = await retainedHosts(t, REPLACED_TOKEN_MARGIN_MS);
      const node = await hosts.start('node');
      const objects = await hosts.populate(node);
      const before = await countObjects(hosts, node, objects);
      const { currentRuntime: runtime, currentLifecycle: lifecycle } = node.host.locationOwner;
      const { actor } = node.host.actorManager.getState('entry');
      const queue = node.host.spotNodeRuntime.entryActivations
        .get('retained')
        .spotSerialExecutor.actorExecutors.get('entry');
      const discard = runtime.discardExecution.bind(runtime);
      let closedWhenDiscarded;
      t.mock.method(runtime, 'discardExecution', (owner) => {
        if (owner === actor) closedWhenDiscarded = queue.scheduler.admissionClosed;
        discard(owner);
      });
      const { authorityStore } = lifecycle;
      const key = encodeAuthorityKey('actor', 'entry');
      const write = authorityStore.compareExchangeAuthority.bind(authorityStore);
      const [submitted, held] = [deferred(), deferred()];
      t.mock.method(authorityStore, 'compareExchangeAuthority', async (...args) => {
        if (args[0].value === key.value) {
          submitted.resolve();
          await held.promise;
        }
        return write(...args);
      });
      const manager = node.app.get(nest.ZLINK_ACTOR_MANAGER);
      const ref = await manager.find('entry');
      assert.equal(await runtime.renewOwnerLeaseOnce(), true);
      if (outage === 'before') await hosts.failRenewal(node);
      // One callback runs and one waits behind it when the close begins.
      const [began, release] = [deferred(), deferred()];
      const running = queue.execute(async () => {
        began.resolve();
        await release.promise;
        return 'finished';
      });
      await began.promise;
      let started = 0;
      const waiting = assert.rejects(
        queue.execute(() => {
          started++;
        }),
        { kind: internal.ZLinkFrameworkErrorKind.NotFound }
      );
      const destroyed = manager.destroy(ref).then(
        () => 'destroyed',
        () => 'refused'
      );
      await submitted.promise;
      if (outage === 'after') await hosts.failRenewal(node);
      await hosts.claimAfter(node, elapsedMs);
      // Its close still owns the Actor, which already starts nothing with the old record.
      assert.equal(before.decisions().entry, 'lost');
      assert.equal(closedWhenDiscarded, undefined);
      release.resolve();
      assert.equal(await running, 'finished');
      await waiting;
      assert.equal(started, 0);
      held.resolve();
      assert.equal(await destroyed, 'refused');
      await reached(
        'the refused close discards the Actor',
        () => closedWhenDiscarded !== undefined
      );
      // Another close cannot begin while the queue still belongs to this one.
      assert.equal(closedWhenDiscarded, false, 'the queue opens before the close is withdrawn');
      assert.deepEqual(
        before.decisions(),
        Object.fromEntries(objects.map(([, id]) => [id, kept.includes(id) ? 'allowed' : 'lost']))
      );
    }
  );

/** Breaks the completion record of the first Cell message, from its handler on. */
function breakFirstRecord(t, hosts, node, step, during) {
  const { authorityStore } = node.host.locationOwner.currentLifecycle;
  const { value } = encodeAuthorityKey('instance_spot', 'cell');
  const method = step === 'read' ? 'readAuthority' : 'compareExchangeAuthority';
  const forward = authorityStore[method].bind(authorityStore);
  let broken = false;
  let failures = 0;
  const store = t.mock.method(authorityStore, method, async (...args) => {
    if (!broken || args[0].value !== value) return forward(...args);
    failures++;
    throw new Error('Store unavailable');
  });
  hosts.onCell(async () => {
    broken = true;
    await during?.();
  });
  return () => {
    store.mock.restore();
    hosts.onCell(undefined);
    assert.notEqual(failures, 0);
  };
}

// Location runtime §5.1: Ready was committed and the message was handled, so the Spot is retained
// and rebound like any other. The recovery pointer stays in its authority.
for (const step of ['read', 'write'])
  for (const later of ['the same token', 'a new token'])
    test(
      `recovery with ${later} keeps an Instance Spot whose first message record failed at its ${step}`,
      { timeout: 15_000 },
      async (t) => {
        const hosts = await retainedHosts(t, REPLACED_TOKEN_MARGIN_MS);
        const node = await hosts.start('node');
        const repair = breakFirstRecord(t, hosts, node, step);
        const before = await countObjects(hosts, node, [['instance_spot', 'cell']]);
        assert.equal(before.counts.cell.value, 1);
        repair();
        if (later === 'a new token') await hosts.replaceToken(node);
        else await hosts.failThenRenew(node);
        // The same object counts on, so the first message ran once.
        await before.assertRetained();
      }
    );

test(
  'a new token discards an Instance Spot whose first message record failed during the outage',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t, REPLACED_TOKEN_MARGIN_MS);
    const node = await hosts.start('node');
    assert.equal(await node.host.locationOwner.currentRuntime.renewOwnerLeaseOnce(), true);
    // The outage begins in the handler, before the Spot is Ready without its first message.
    const repair = breakFirstRecord(t, hosts, node, 'read', () => hosts.failRenewal(node));
    const before = await countObjects(hosts, node, [['instance_spot', 'cell']]);
    repair();
    assert.deepEqual(before.decisions(), { cell: 'allowed' });
    await hosts.claimAfter(node, 73_000);
    assert.deepEqual(before.decisions(), { cell: 'lost' });
  }
);

for (const outage of [false, true])
  for (const phase of ['runs', 'yields'])
    test(
      `a token replaced ${outage ? 'after an outage ' : ''}while the first message ${phase} ends the work of its Instance Spot`,
      { timeout: 15_000 },
      async (t) => {
        const hosts = await retainedHosts(t, REPLACED_TOKEN_MARGIN_MS);
        const node = await hosts.start('node');
        const cell = () => node.host.spotManager.resolveRelocationActivation('retained', 'cell');
        const replaced = deferred();
        const cells = [];
        let finished = false;
        hosts.onCell(async (identity) => {
          cells.push(identity);
          if (phase === 'yields') await cell().serial.yieldPromise(replaced.promise);
          else await replaced.promise;
          finished = true;
        });
        assert.equal(await node.host.locationOwner.currentRuntime.renewOwnerLeaseOnce(), true);
        // The clock passes the deadline of this request, so it can end with its reply or without.
        let ended = false;
        const end = () => {
          ended = true;
        };
        void hosts.countCell(node, 'cell').then(end, end);
        await reached('the first message reaches its handler', () => cells.length !== 0);
        const activation = cell();
        if (outage) await hosts.failRenewal(node);
        await hosts.claimAfter(node, 73_000);
        let started = 0;
        const second = assert.rejects(
          activation.serial.execute(() => {
            started++;
          }),
          { kind: internal.ZLinkFrameworkErrorKind.NotFound }
        );
        // The turn is free while the first message yields, so the second one ends before it.
        if (phase === 'yields') await second;
        assert.equal(finished, false);
        replaced.resolve();
        await second;
        await reached('the first message finishes', () => finished);
        await reached('its end discards the Spot', () => activation.executionBarrier.isSealed);
        await reached('the request of the first message ends', () => ended);
        assert.equal(hosts.decision(node, cells[0]), 'lost');
        assert.equal(started, 0);
        assert.equal(cells.length, 1);
      }
    );

test(
  'an Instance Spot whose publication was refused runs nothing after its token was replaced',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t, REPLACED_TOKEN_MARGIN_MS);
    const node = await hosts.start('node');
    const { currentRuntime: runtime } = node.host.locationOwner;
    const { spotManager } = node.host;
    const publish = spotManager.publishInstance.bind(spotManager);
    const refused = deferred();
    let published;
    t.mock.method(spotManager, 'publishInstance', (target, meshName) => {
      if (published !== undefined) throw new Error('This test publishes the Spot again itself.');
      published = target;
      // Ready is stored, and the admission deadline passes before the gate opens.
      hosts.advance(73_000);
      try {
        publish(target, meshName);
      } catch (error) {
        refused.resolve(error);
        throw error;
      }
      refused.resolve(undefined);
    });
    assert.equal(await runtime.renewOwnerLeaseOnce(), true);
    void hosts.countCell(node, 'cell').catch(() => undefined);
    assert.notEqual(await refused.promise, undefined);
    const activation = spotManager.activations.activationForClose('retained', 'cell');
    assert.equal(activation.executionBarrier.isSealed, true);
    let started = 0;
    const waiting = assert.rejects(
      activation.serial.execute(() => {
        started++;
      }),
      { kind: internal.ZLinkFrameworkErrorKind.NotFound }
    );
    await hosts.renew(node);
    assert.equal(runtime.ownerAdmissionOpen, true);
    // The next message for the same route opens the gate that the first one left closed.
    publish(published, 'retained');
    await waiting;
    assert.equal(started, 0);
    await activation.serialExecutor.finishPreparation();
    assert.equal(activation.executionBarrier.isSealed, true);
  }
);

test(
  'a source that loses its token still hands its held messages to the target',
  { timeout: 15_000 },
  async (t) => {
    const hosts = await retainedHosts(t, REPLACED_TOKEN_MARGIN_MS);
    const node = await hosts.start('node');
    const before = await countObjects(hosts, node, await hosts.populate(node, 'entry'));
    const { actorTransferRuntime: transfer } = node.host;
    const { actorHandoff } = transfer.options;
    const failed = t.mock.method(actorHandoff, 'failReleasedPending');
    const state = node.host.actorManager.getState('entry');
    const { actor, nativeActorRef } = state;
    const session = await transfer.prepareMaintenanceSession(actor, state);
    assert.equal(await node.host.locationOwner.currentRuntime.renewOwnerLeaseOnce(), true);
    // The clock passes the deadline of this request; the hold keeps its message.
    void hosts.countActor(node, 'entry').catch(() => undefined);
    await reached('the source holds the message', () => actorHandoff.pendingCount('entry') === 1);
    await hosts.claimAfter(node, 73_000);
    assert.deepEqual(before.decisions(), { entry: 'lost' });
    const relay = session.takeRelocationRelay();
    assert.equal(relay.length, 1);
    session.setReplayResults(relay.map(({ index }) => ({ index, ok: true })));
    await session.commit(
      { routerChannelId: 'retained', targetNodeRid: 'target', spotId: 'target' },
      { ...nativeActorRef, nodeRid: 'target' },
      null
    );
    assert.equal(failed.mock.callCount(), 0);
    assert.equal(actorHandoff.isActive('entry'), false);
  }
);

for (const unit of ['room', 'cell'])
  test(
    `a relocated ${unit} that is discarded while it opens gets no route`,
    { timeout: 15_000 },
    async (t) => {
      const hosts = await retainedHosts(t);
      let discarded = false;
      const { target } = await relocated(hosts, [unit], (node) => {
        const spots = node.host.spotManager;
        const publish = spots.publishRelocationSpot.bind(spots);
        t.mock.method(spots, 'publishRelocationSpot', async (activation, ...rest) => {
          await publish(activation, ...rest);
          node.host.locationOwner.currentRuntime.discardExecution(activation.spot);
          discarded = true;
        });
      });
      assert.equal(discarded, true);
      // The member of the room ended with it.
      assert.equal(target.host.actorManager.getState('member'), undefined);
      const route = hosts.stateful(target)[inspectRuntime]().directSpotRoute(unit);
      assert.notEqual(String(route?.targetNodeRid), 'target');
    }
  );
