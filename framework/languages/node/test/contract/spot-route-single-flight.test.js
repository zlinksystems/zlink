'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkAuthoritySpotRouteResolver,
  ZLinkStoreLocationResolvers
} = require('../../packages/framework/dist/runtime/locations/resolvers');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} = require('../../packages/framework/dist/contracts/Errors');
const {
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const { ZLinkSpotKind } = require('../../packages/framework/dist/contracts/Spots');

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function makeReadySnapshot(spotId, ownerId, storeVersion, spotGen = 1n) {
  const payload = encodeServiceUserSpotAuthorityPayload({
    state: 'ready',
    spotId,
    stableType: 'TestSpot',
    ownerMeshName: 'mesh',
    ownerNodeRid: `node-${ownerId}`,
    ownerNodeGeneration: 1n,
    ownerId,
    ownerLeaseGeneration: 1n
  });
  return {
    kind: 'snapshot',
    storeVersion: { value: storeVersion },
    ownerId,
    ownerLeaseGeneration: 1n,
    objectGeneration: spotGen,
    authorityOwnerGeneration: spotGen,
    payload,
    allocation: {
      state: 'active',
      objectKind: 'user_spot',
      stableType: 'TestSpot',
      descriptor: { meshName: 'mesh', rid: `node-${ownerId}` },
      descriptorLifecycleGeneration: 1n
    }
  };
}

function makeCreatingSnapshot(spotId, ownerId, storeVersion, spotGen = 1n) {
  const payload = encodeServiceUserSpotAuthorityPayload({
    state: 'creating',
    spotId,
    stableType: 'TestSpot',
    ownerMeshName: 'mesh',
    ownerNodeRid: `node-${ownerId}`,
    ownerNodeGeneration: 1n,
    ownerId,
    ownerLeaseGeneration: 1n
  });
  return {
    kind: 'snapshot',
    storeVersion: { value: storeVersion },
    ownerId,
    ownerLeaseGeneration: 1n,
    objectGeneration: spotGen,
    authorityOwnerGeneration: spotGen,
    payload,
    allocation: {
      state: 'active',
      objectKind: 'user_spot',
      stableType: 'TestSpot',
      descriptor: { meshName: 'mesh', rid: `node-${ownerId}` },
      descriptorLifecycleGeneration: 1n
    }
  };
}

function makeClosingSnapshot(spotId, ownerId, storeVersion, spotGen = 1n) {
  const payload = encodeServiceUserSpotAuthorityPayload({
    state: 'closing',
    spotId,
    stableType: 'TestSpot',
    ownerMeshName: 'mesh',
    ownerNodeRid: `node-${ownerId}`,
    ownerNodeGeneration: 1n,
    ownerId,
    ownerLeaseGeneration: 1n
  });
  return {
    kind: 'snapshot',
    storeVersion: { value: storeVersion },
    ownerId,
    ownerLeaseGeneration: 1n,
    objectGeneration: spotGen,
    authorityOwnerGeneration: spotGen,
    payload,
    allocation: {
      state: 'active',
      objectKind: 'user_spot',
      stableType: 'TestSpot',
      descriptor: { meshName: 'mesh', rid: `node-${ownerId}` },
      descriptorLifecycleGeneration: 1n
    }
  };
}

function createClockWaiter() {
  let calls = 0;
  const waiters = [];
  return {
    tick() {
      calls++;
      for (let i = waiters.length - 1; i >= 0; i--) {
        if (calls >= waiters[i].target) {
          waiters[i].resolve();
          waiters.splice(i, 1);
        }
      }
    },
    waitForCalls(target) {
      if (calls >= target) return Promise.resolve();
      return new Promise((resolve) => waiters.push({ target, resolve }));
    }
  };
}

function createHarness(options = {}) {
  let nowMs = 1_000;
  const clock = createClockWaiter();
  let current = options.initial ?? makeReadySnapshot('spot-1', 'owner-a', 'v1', 1n);
  const gates = [];
  let reads = 0;

  const store = {
    async readAuthority(_key, signal) {
      reads++;
      const gate = gates.shift();
      if (!gate) return current;
      if (gate.pauseAfterRead) {
        const snap = current;
        gate.entered.resolve();
        await gate.release.promise;
        if (gate.error) throw gate.error;
        return snap;
      }
      gate.entered.resolve();
      if (signal) {
        if (signal.aborted) throw signal.reason ?? new Error('aborted');
        await new Promise((res, rej) => {
          const onAbort = () => rej(signal.reason ?? new Error('aborted'));
          signal.addEventListener('abort', onAbort, { once: true });
          gate.release.promise.then(
            () => {
              signal.removeEventListener('abort', onAbort);
              res();
            },
            (err) => {
              signal.removeEventListener('abort', onAbort);
              rej(err);
            }
          );
        });
      } else {
        await gate.release.promise;
      }
      if (gate.error) throw gate.error;
      return current;
    }
  };

  const leaseTracker = {
    async ownerTokenLeaseDeadlineMs() {
      return nowMs + 300_000;
    }
  };

  const resolver = new ZLinkAuthoritySpotRouteResolver(
    store,
    (mesh) => mesh,
    undefined,
    leaseTracker,
    options.routeCacheMaxAgeMs ?? 15_000,
    () => {
      clock.tick();
      return nowMs;
    }
  );

  return {
    resolver,
    waitForClockCalls: (target) => clock.waitForCalls(target),
    get reads() {
      return reads;
    },
    setCurrent(snap) {
      current = snap;
    },
    advanceMs(ms) {
      nowMs += ms;
    },
    enqueueGate(opts = {}) {
      const gate = {
        pauseAfterRead: Boolean(opts.pauseAfterRead),
        error: opts.error,
        entered: deferred(),
        release: deferred()
      };
      gates.push(gate);
      return gate;
    }
  };
}

async function flushMicrotasks() {
  for (let i = 0; i < 6; i++) {
    await new Promise((r) => setImmediate(r));
  }
}

test('expired concurrent Spot resolutions coalesce into a single Store read', async () => {
  const h = createHarness();
  const first = await h.resolver.resolve('spot-1');
  assert.equal(first.targetOwnerId, 'owner-a');
  assert.equal(h.reads, 1);

  h.advanceMs(16_000);
  const gate = h.enqueueGate();
  const callers = Array.from({ length: 8 }, () => h.resolver.resolve('spot-1'));
  await gate.entered.promise;
  await flushMicrotasks();
  gate.release.resolve();

  const results = await Promise.all(callers);
  for (const r of results) assert.equal(r.targetOwnerId, 'owner-a');
  assert.equal(h.reads, 2);
});

test('same StoreVersion external observation does not evict cache or split in-flight read', async () => {
  const h = createHarness();
  await h.resolver.resolve('spot-1');
  assert.equal(h.reads, 1);

  h.resolver.observeAuthorityVersion('spot-1', 'v1');
  await flushMicrotasks();
  await h.resolver.resolve('spot-1');
  assert.equal(h.reads, 1);

  h.advanceMs(16_000);
  const gate = h.enqueueGate();
  const p1 = h.resolver.resolve('spot-1');
  await gate.entered.promise;

  h.resolver.observeAuthorityVersion('spot-1', 'v1');
  await flushMicrotasks();
  const p2 = h.resolver.resolve('spot-1');
  await flushMicrotasks();
  gate.release.resolve();

  const [r1, r2] = await Promise.all([p1, p2]);
  assert.equal(r1.targetOwnerId, 'owner-a');
  assert.equal(r2.targetOwnerId, 'owner-a');
  assert.equal(h.reads, 2);
});

test('invalidation detaches in-flight read and blocks stale cache population', async () => {
  const h = createHarness();
  const gateOld = h.enqueueGate({ pauseAfterRead: true });
  const oldCall = h.resolver.resolve('spot-1');
  await gateOld.entered.promise;

  h.setCurrent(makeReadySnapshot('spot-1', 'owner-b', 'v2', 2n));
  h.resolver.invalidate('spot-1');
  await flushMicrotasks();

  const newRes = await h.resolver.resolve('spot-1');
  assert.equal(newRes.targetOwnerId, 'owner-b');
  assert.equal(h.reads, 2);

  gateOld.release.resolve();
  await oldCall;

  const after = await h.resolver.resolve('spot-1');
  assert.equal(after.targetOwnerId, 'owner-b');
  assert.equal(h.reads, 2);
});

test('late older-version read does not overwrite newer cached route', async () => {
  const h = createHarness();
  const gateA = h.enqueueGate({ pauseAfterRead: true });
  const callA = h.resolver.resolve('spot-1');
  await gateA.entered.promise;

  h.setCurrent(makeReadySnapshot('spot-1', 'owner-b', 'v2', 2n));
  h.resolver.observeAuthorityVersion('spot-1', 'v2');
  await flushMicrotasks();

  const resB = await h.resolver.resolve('spot-1');
  assert.equal(resB.targetOwnerId, 'owner-b');

  gateA.release.resolve();
  await callA;

  const followUp = await h.resolver.resolve('spot-1');
  assert.equal(followUp.targetOwnerId, 'owner-b');
  assert.equal(h.reads, 3);
});

test('joiner receiving Missing re-reads after join and finds newly created Spot', async () => {
  const h = createHarness({ initial: { kind: 'missing' } });
  const gateA = h.enqueueGate({ pauseAfterRead: true });
  const callA = h.resolver.resolve('spot-1');
  await gateA.entered.promise;

  h.setCurrent(makeReadySnapshot('spot-1', 'owner-a', 'v1', 1n));
  const callB1 = h.resolver.resolve('spot-1');
  const callB2 = h.resolver.resolve('spot-1');
  await flushMicrotasks();

  gateA.release.resolve();

  await assert.rejects(callA, (err) => err.kind === ZLinkFrameworkErrorKind.NotFound);
  const [resB1, resB2] = await Promise.all([callB1, callB2]);
  assert.equal(resB1.targetOwnerId, 'owner-a');
  assert.equal(resB2.targetOwnerId, 'owner-a');
  assert.equal(h.reads, 2);
});

test('joiner receiving Closing re-reads after join and finds Ready replacement', async () => {
  const h = createHarness({ initial: makeClosingSnapshot('spot-1', 'owner-a', 'v1', 1n) });
  const gateA = h.enqueueGate({ pauseAfterRead: true });
  const callA = h.resolver.resolve('spot-1');
  await gateA.entered.promise;

  h.setCurrent(makeReadySnapshot('spot-1', 'owner-b', 'v2', 2n));
  const callB = h.resolver.resolve('spot-1');
  await flushMicrotasks();

  gateA.release.resolve();

  const [resA, resB] = await Promise.all([callA, callB]);
  assert.equal(resA.authorityState, 'closing');
  assert.equal(resB.authorityState, 'ready');
  assert.equal(resB.targetOwnerId, 'owner-b');
  assert.equal(h.reads, 2);
});

test('initiator abort cancels only its own wait and keeps shared read alive for joiner', async () => {
  const h = createHarness();
  const gate = h.enqueueGate();
  const acA = new AbortController();
  const callA = h.resolver.resolve('spot-1', acA.signal);
  await gate.entered.promise;

  const callB = h.resolver.resolve('spot-1');
  await flushMicrotasks();

  acA.abort(new Error('caller-a-aborted'));
  await assert.rejects(callA, /AbortError|aborted/i);

  gate.release.resolve();
  const resB = await callB;
  assert.equal(resB.targetOwnerId, 'owner-a');
  assert.equal(h.reads, 1);
});

test('routeCacheMaxAgeMs <= 0 does not coalesce concurrent reads', async () => {
  const h = createHarness({ routeCacheMaxAgeMs: 0 });
  const gate1 = h.enqueueGate();
  const gate2 = h.enqueueGate();
  const p1 = h.resolver.resolve('spot-1');
  await gate1.entered.promise;
  const p2 = h.resolver.resolve('spot-1');
  await gate2.entered.promise;

  gate1.release.resolve();
  gate2.release.resolve();
  await Promise.all([p1, p2]);
  assert.equal(h.reads, 2);
});

test('shared communication failure falls back to aged cache for all waiters', async () => {
  const h = createHarness();
  await h.resolver.resolve('spot-1');
  h.advanceMs(16_000);

  const gate = h.enqueueGate({
    error: new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.Unavailable,
      'simulated transient store outage'
    )
  });
  const p1 = h.resolver.resolve('spot-1');
  await gate.entered.promise;
  const p2 = h.resolver.resolve('spot-1');
  await flushMicrotasks();
  gate.release.resolve();

  const [r1, r2] = await Promise.all([p1, p2]);
  assert.equal(r1.targetOwnerId, 'owner-a');
  assert.equal(r2.targetOwnerId, 'owner-a');
  assert.equal(h.reads, 2);
});

test('ZLinkStoreLocationResolvers.resolveSpotRow coalesces concurrent expired reads', async () => {
  let nowMs = 1_000;
  let reads = 0;
  let gate = null;
  const row = {
    meshName: 'mesh',
    spotId: 'spot-legacy',
    spotKind: ZLinkSpotKind.User,
    spotGeneration: 1n,
    ownerNodeRid: 'node-a',
    ownerId: 'owner-a',
    leaseGeneration: 1n
  };
  const resolvers = new ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: {},
      locationStore: {},
      peerStore: {},
      actorStore: {},
      routeStore: {},
      spotStore: {
        async resolveSpot() {
          reads++;
          if (gate) {
            const g = gate;
            gate = null;
            g.entered.resolve();
            await g.release.promise;
          }
          return row;
        }
      }
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      },
      async ownerTokenLeaseDeadlineMs() {
        return nowMs + 300_000;
      }
    },
    routeCacheMaxAgeMs: 15_000,
    monotonicNowMs: () => nowMs
  });

  assert.equal(
    (await resolvers.resolveSpotRow({ meshName: 'mesh', spotId: 'spot-legacy' })).ownerId,
    'owner-a'
  );
  assert.equal(reads, 1);

  nowMs += 16_000;
  const currentGate = { entered: deferred(), release: deferred() };
  gate = currentGate;
  const callers = Array.from({ length: 6 }, () =>
    resolvers.resolveSpotRow({ meshName: 'mesh', spotId: 'spot-legacy' })
  );
  await currentGate.entered.promise;
  await flushMicrotasks();
  currentGate.release.resolve();

  const results = await Promise.all(callers);
  for (const r of results) assert.equal(r.ownerId, 'owner-a');
  assert.equal(reads, 2);
});

test('confirmed Missing with fallback Unavailable does not return stale cache (coalesced and direct)', async () => {
  let nowMs = 1_000;
  let authReads = 0;
  let fallbackCalls = 0;
  const spotId = 'spot-sf-missing-fallback';
  const snapV1 = makeReadySnapshot(spotId, 'owner-a', 'v1', 1n);
  const snapV2 = makeReadySnapshot(spotId, 'owner-b', 'v2', 2n);

  let currentResponse = snapV1;
  let gate = null;

  const store = {
    async readAuthority() {
      authReads++;
      const snapshot = currentResponse;
      if (gate) {
        const g = gate;
        gate = null;
        g.entered.resolve();
        await g.release.promise;
      }
      return snapshot;
    }
  };
  const fallback = {
    async resolve() {
      fallbackCalls++;
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        'fallback spot lookup unavailable'
      );
    }
  };
  const leaseTracker = {
    async isOwnerTokenLive() {
      return true;
    },
    async ownerTokenLeaseDeadlineMs() {
      return nowMs + 300_000;
    }
  };

  const resolver = new ZLinkAuthoritySpotRouteResolver(
    store,
    (mesh) => `router-${mesh}`,
    fallback,
    leaseTracker,
    15_000,
    () => nowMs
  );

  // Prime cache with v1.
  const primed = await resolver.resolve(spotId);
  assert.equal(primed.targetOwnerId, 'owner-a');
  assert.equal(authReads, 1);

  // Expire cache and transition authority to Missing while fallback throws Unavailable.
  nowMs += 16_000;
  currentResponse = { kind: 'missing' };

  // Coalesced path: initiator sees Unavailable (not stale v1); joiner re-reads and finds newly published v2.
  const g1 = { entered: deferred(), release: deferred() };
  gate = g1;
  const callInitiator = resolver.resolve(spotId);
  await g1.entered.promise;
  const callJoiner = resolver.resolve(spotId);
  await flushMicrotasks();

  currentResponse = snapV2;
  g1.release.resolve();

  await assert.rejects(callInitiator, /fallback spot lookup unavailable/);
  const joinerResult = await callJoiner;
  assert.equal(joinerResult.targetOwnerId, 'owner-b');
  assert.equal(authReads, 3);
  assert.equal(fallbackCalls, 1);

  // Direct path (instanceIntent === true) with expired stale cache and confirmed Missing + fallback Unavailable.
  nowMs += 16_000;
  currentResponse = { kind: 'missing' };
  await assert.rejects(
    resolver.resolve(spotId, undefined, true),
    /fallback spot lookup unavailable/
  );
  assert.equal(authReads, 4);
  assert.equal(fallbackCalls, 2);
});

test('ZLinkStoreLocationResolvers.resolveSpotRow invalidated in-flight read does not populate cache', async () => {
  let nowMs = 1_000;
  let reads = 0;
  let gate = null;
  let currentRow = {
    meshName: 'mesh',
    spotId: 'spot-legacy-inv',
    ownerId: 'owner-a',
    leaseGeneration: 1n
  };
  const resolvers = new ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: {},
      locationStore: {},
      peerStore: {},
      actorStore: {},
      routeStore: {},
      spotStore: {
        async resolveSpot() {
          reads++;
          const snapshot = currentRow;
          if (gate) {
            const g = gate;
            gate = null;
            g.entered.resolve();
            await g.release.promise;
          }
          return snapshot;
        }
      }
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      },
      async ownerTokenLeaseDeadlineMs() {
        return nowMs + 300_000;
      }
    },
    routeCacheMaxAgeMs: 15_000,
    monotonicNowMs: () => nowMs
  });

  const g1 = { entered: deferred(), release: deferred() };
  gate = g1;
  const call1 = resolvers.resolveSpotRow({ meshName: 'mesh', spotId: 'spot-legacy-inv' });
  await g1.entered.promise;

  // Invalidate while read 1 is in flight and update store to owner-b.
  currentRow = {
    meshName: 'mesh',
    spotId: 'spot-legacy-inv',
    ownerId: 'owner-b',
    leaseGeneration: 2n
  };
  resolvers.invalidateSpotRoute('spot-legacy-inv', 'mesh');

  // Release stale read 1; it must not populate cache with owner-a.
  g1.release.resolve();
  const r1 = await call1;
  assert.equal(r1.ownerId, 'owner-a');
  assert.equal(reads, 1);

  // Next lookup must read from store (owner-b), not stale cached owner-a.
  const r2 = await resolvers.resolveSpotRow({ meshName: 'mesh', spotId: 'spot-legacy-inv' });
  assert.equal(r2.ownerId, 'owner-b');
  assert.equal(reads, 2);
});

test('ZLinkStoreLocationResolvers.resolveSpotRow checks requireRouteLookup before joining', async () => {
  let nowMs = 1_000;
  let reads = 0;
  let gate = null;
  let lookupAllowed = true;
  const resolvers = new ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: {},
      locationStore: {},
      peerStore: {},
      actorStore: {},
      routeStore: {},
      spotStore: {
        async resolveSpot() {
          reads++;
          if (gate) {
            const g = gate;
            gate = null;
            g.entered.resolve();
            await g.release.promise;
          }
          return {
            meshName: 'mesh',
            spotId: 'spot-legacy-closed',
            ownerId: 'owner-a',
            leaseGeneration: 1n
          };
        }
      }
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      },
      async ownerTokenLeaseDeadlineMs() {
        return nowMs + 300_000;
      }
    },
    routeCacheMaxAgeMs: 15_000,
    monotonicNowMs: () => nowMs,
    admissionOpen: () => lookupAllowed
  });

  const g1 = { entered: deferred(), release: deferred() };
  gate = g1;
  const call1 = resolvers.resolveSpotRow({ meshName: 'mesh', spotId: 'spot-legacy-closed' });
  await g1.entered.promise;

  // Close route lookup admission while read 1 is in flight; joiner must be rejected before joining.
  lookupAllowed = false;
  await assert.rejects(
    resolvers.resolveSpotRow({ meshName: 'mesh', spotId: 'spot-legacy-closed' }),
    /Location owner admission/
  );

  g1.release.resolve();
  const r1 = await call1;
  assert.equal(r1.ownerId, 'owner-a');
  assert.equal(reads, 1);
});

test('expired in-flight read is not joined after routeCacheMaxAgeMs', async () => {
  const h = createHarness();
  const gate = h.enqueueGate({ pauseAfterRead: true });
  const callB = h.resolver.resolve('spot-1');
  await gate.entered.promise;

  // Publish owner-b and advance past routeCacheMaxAgeMs while B is still in flight.
  h.setCurrent(makeReadySnapshot('spot-1', 'owner-b', 'v2', 2n));
  h.advanceMs(15_000);

  // A must not join B because B is older than routeCacheMaxAgeMs; A reads owner-b directly.
  const resA = await h.resolver.resolve('spot-1');
  assert.equal(resA.targetOwnerId, 'owner-b');
  assert.equal(h.reads, 2);

  gate.release.resolve();
  await callB;
});

test('cached route age is measured from read start not read end', async () => {
  const h = createHarness();
  const gate = h.enqueueGate({ pauseAfterRead: true });
  const call1 = h.resolver.resolve('spot-1');
  await gate.entered.promise;

  // Read takes 10s before completing; routeCacheMaxAgeMs is 15s from read start.
  h.advanceMs(10_000);
  gate.release.resolve();
  const r1 = await call1;
  assert.equal(r1.targetOwnerId, 'owner-a');
  assert.equal(h.reads, 1);

  // At t = 14s from start (4s after end): still fresh cache hit.
  h.advanceMs(4_000);
  const r2 = await h.resolver.resolve('spot-1');
  assert.equal(r2.targetOwnerId, 'owner-a');
  assert.equal(h.reads, 1);

  // At t = 15s from start (5s after end): expired, must re-read from Store.
  h.advanceMs(1_000);
  const r3 = await h.resolver.resolve('spot-1');
  assert.equal(r3.targetOwnerId, 'owner-a');
  assert.equal(h.reads, 2);
});

test('direct actor route cache age is measured from read start not read end', async () => {
  const { encodeActorAuthorityIdentity } = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
  let nowMs = 1_000;
  let reads = 0;
  const gate = deferred();
  const makeActorSnapshot = (nodeRid, storeVersion, gen) => ({
    kind: 'snapshot',
    storeVersion: { value: storeVersion },
    objectGeneration: gen,
    authorityOwnerGeneration: 1n,
    ownerId: 'owner-a',
    ownerLeaseGeneration: 1n,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'Player',
      descriptor: { meshName: 'mesh', rid: nodeRid },
      descriptorLifecycleGeneration: 1n,
      capacity: { actors: 1, spots: 0, spotType: null }
    },
    payload: encodeActorAuthorityIdentity({
      actor: { actorId: 'actor-1', objectGeneration: gen, meshName: 'mesh', nodeRid },
      actorType: 'Player',
      spotKind: ZLinkSpotKind.Entry,
      spotId: 'entry-1',
      spotGeneration: 1n,
      owner: { ownerId: 'owner-a', leaseGeneration: 1n },
      ownerNodeGeneration: 1n,
      meshName: 'mesh',
      state: 'ready'
    }),
    pendingCreation: null,
    storeNow: new Date(nowMs)
  });

  const resolvers = new ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: {
        async readAuthority() {
          reads++;
          if (reads === 1) {
            await gate.promise;
            return makeActorSnapshot('node-a', 'v1', 1n);
          }
          if (reads === 2) {
            throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'store outage');
          }
          return makeActorSnapshot('node-b', 'v2', 2n);
        }
      },
      spotStore: { resolveSpot: async () => undefined },
      actorStore: { resolveActor: async () => undefined },
      routeStore: { resolveRoute: async () => undefined }
    },
    leaseTracker: {
      isOwnerTokenLive: async () => true,
      ownerTokenLeaseDeadlineMs: async () => nowMs + 60_000,
      ownerTokenLeaseWindow: async () => ({
        live: true,
        deadlineMs: nowMs + 60_000,
        leaseExpiresAt: new Date(nowMs + 60_000)
      })
    },
    routeCacheMaxAgeMs: 15_000,
    monotonicNowMs: () => nowMs,
    hasStoreTimeReached: () => false
  });

  // Read starts at t=0 and takes 10s before completing.
  const first = resolvers.resolveDirectActorRoute('actor-1');
  await new Promise((r) => setImmediate(r));
  assert.equal(reads, 1);
  nowMs += 10_000;
  gate.resolve();
  const r1 = await first;
  assert.equal(r1.kind, 'ready');
  assert.equal(String(r1.route.actorRef.nodeRid), 'node-a');

  // At t=14s from start (4s after completion): still fresh cache hit.
  nowMs += 4_000;
  const r2 = await resolvers.resolveDirectActorRoute('actor-1');
  assert.equal(r2.kind, 'ready');
  assert.equal(String(r2.route.actorRef.nodeRid), 'node-a');
  assert.equal(reads, 1);

  // At t=15s from start (5s after completion): expired, attempts Store read;
  // on Store communication failure, retains stale entry while lease is live.
  nowMs += 1_000;
  const r3 = await resolvers.resolveDirectActorRoute('actor-1');
  assert.equal(r3.kind, 'ready');
  assert.equal(String(r3.route.actorRef.nodeRid), 'node-a');
  assert.equal(reads, 2);

  // Next read succeeds with node-b.
  const r4 = await resolvers.resolveDirectActorRoute('actor-1');
  assert.equal(r4.kind, 'ready');
  assert.equal(String(r4.route.actorRef.nodeRid), 'node-b');
  assert.equal(reads, 3);
});

test('actor row cache age is measured from read start not read end', async () => {
  let nowMs = 1_000;
  let reads = 0;
  const gate = deferred();
  const makeRow = (nodeRid, gen) => ({
    actorRef: { actorId: 'actor-row-1', objectGeneration: gen, meshName: 'mesh', nodeRid },
    ownerId: 'owner-a',
    leaseGeneration: 1n,
    ownerNodeGeneration: 1n,
    membershipEpoch: 1n
  });

  const resolvers = new ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: { readAuthority: async () => ({ kind: 'missing' }) },
      spotStore: { resolveSpot: async () => undefined },
      actorStore: {
        async resolveActor() {
          reads++;
          if (reads === 1) {
            await gate.promise;
            return makeRow('node-a', 1n);
          }
          if (reads === 2) {
            throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'store outage');
          }
          return makeRow('node-b', 2n);
        }
      },
      routeStore: { resolveRoute: async () => undefined }
    },
    leaseTracker: {
      isOwnerTokenLive: async () => true,
      ownerTokenLeaseDeadlineMs: async () => nowMs + 60_000,
      ownerTokenLeaseWindow: async () => ({
        live: true,
        deadlineMs: nowMs + 60_000,
        leaseExpiresAt: new Date(nowMs + 60_000)
      })
    },
    routeCacheMaxAgeMs: 15_000,
    monotonicNowMs: () => nowMs,
    hasStoreTimeReached: () => false
  });

  // Read starts at t=0 and takes 10s before completing.
  const first = resolvers.resolveActorRow({ meshName: 'mesh', actorId: 'actor-row-1' });
  await new Promise((r) => setImmediate(r));
  assert.equal(reads, 1);
  nowMs += 10_000;
  gate.resolve();
  const r1 = await first;
  assert.equal(String(r1.actorRef.nodeRid), 'node-a');

  // At t=14s from start (4s after completion): still fresh cache hit.
  nowMs += 4_000;
  const r2 = await resolvers.resolveActorRow({ meshName: 'mesh', actorId: 'actor-row-1' });
  assert.equal(String(r2.actorRef.nodeRid), 'node-a');
  assert.equal(reads, 1);

  // At t=15s from start (5s after completion): expired, attempts Store read;
  // on Store communication failure, retains stale entry while lease is live.
  nowMs += 1_000;
  const r3 = await resolvers.resolveActorRow({ meshName: 'mesh', actorId: 'actor-row-1' });
  assert.equal(String(r3.actorRef.nodeRid), 'node-a');
  assert.equal(reads, 2);

  // Next read succeeds with node-b.
  const r4 = await resolvers.resolveActorRow({ meshName: 'mesh', actorId: 'actor-row-1' });
  assert.equal(String(r4.actorRef.nodeRid), 'node-b');
  assert.equal(reads, 3);
});

test('concurrent non-Ready Spot resolutions (Missing, Creating, Closing) bound Store reads to at most 2 and do not cache', async () => {
  for (const state of ['missing', 'creating', 'closing']) {
    const initial =
      state === 'missing'
        ? { kind: 'missing' }
        : state === 'creating'
          ? makeCreatingSnapshot('spot-1', 'owner-a', 'v1', 1n)
          : makeClosingSnapshot('spot-1', 'owner-a', 'v1', 1n);
    const h = createHarness({ initial });
    const gate1 = h.enqueueGate();
    const gate2 = h.enqueueGate();

    const callers = Array.from({ length: 8 }, () => h.resolver.resolve('spot-1'));
    const allSettled = Promise.allSettled(callers);
    await gate1.entered.promise;
    await h.waitForClockCalls(8);
    await flushMicrotasks();
    gate1.release.resolve();

    await gate2.entered.promise;
    // Read #1 takes 8 clock calls (plus 1 lease check for closing), then 7 retrying callers enter read #2.
    await h.waitForClockCalls(state === 'closing' ? 16 : 15);
    await flushMicrotasks();
    gate2.release.resolve();

    const settled = await allSettled;
    if (state === 'closing') {
      for (const s of settled) {
        assert.equal(s.status, 'fulfilled', `${state}: expected fulfillment`);
        assert.equal(s.value.authorityState, 'closing');
        assert.equal(s.value.targetOwnerId, 'owner-a');
      }
    } else {
      for (const s of settled) {
        assert.equal(s.status, 'rejected', `${state}: expected rejection`);
        assert.equal(s.reason.kind, ZLinkFrameworkErrorKind.NotFound);
      }
    }
    assert.equal(h.reads, 2, `${state}: Store reads must not scale with caller count`);

    // Non-Ready results must not be cached: a follow-up read hits Store again.
    if (state === 'closing') {
      const followUp = await h.resolver.resolve('spot-1');
      assert.equal(followUp.authorityState, 'closing');
    } else {
      await assert.rejects(
        h.resolver.resolve('spot-1'),
        (err) => err.kind === ZLinkFrameworkErrorKind.NotFound
      );
    }
    assert.equal(h.reads, 3, `${state}: non-Ready outcome must not populate cache`);
  }
});

test('concurrent Entry Spot fallback resolutions bound Store and fallback reads to at most 2 and do not cache', async () => {
  let nowMs = 1_000;
  const clock = createClockWaiter();
  let authReads = 0;
  let fallbackCalls = 0;
  const gates = [];
  const enqueueGate = () => {
    const g = { entered: deferred(), release: deferred() };
    gates.push(g);
    return g;
  };
  const entryTarget = {
    authorityState: 'ready',
    routerChannelId: 'router-mesh',
    targetNodeRid: 'node-entry',
    spotId: 'entry-spot-1',
    spotKind: ZLinkSpotKind.Entry,
    stableType: 'EntrySpot',
    targetSpotGeneration: 1n,
    targetNodeGeneration: 1n,
    authorityOwnerGeneration: 1n,
    targetOwnerId: 'entry-owner',
    ownerLeaseGeneration: 1n
  };

  const resolver = new ZLinkAuthoritySpotRouteResolver(
    {
      async readAuthority() {
        authReads++;
        const g = gates.shift();
        if (g) {
          g.entered.resolve();
          await g.release.promise;
        }
        return { kind: 'missing' };
      }
    },
    (mesh) => `router-${mesh}`,
    {
      async resolve() {
        fallbackCalls++;
        return entryTarget;
      }
    },
    {
      async ownerTokenLeaseDeadlineMs() {
        return nowMs + 300_000;
      }
    },
    15_000,
    () => {
      clock.tick();
      return nowMs;
    }
  );

  const gate1 = enqueueGate();
  const gate2 = enqueueGate();
  const callers = Array.from({ length: 8 }, () => resolver.resolve('entry-spot-1'));

  await gate1.entered.promise;
  await clock.waitForCalls(8);
  await flushMicrotasks();
  gate1.release.resolve();

  await gate2.entered.promise;
  await clock.waitForCalls(15);
  await flushMicrotasks();
  gate2.release.resolve();

  const results = await Promise.all(callers);
  for (const r of results) {
    assert.equal(r.spotKind, ZLinkSpotKind.Entry);
    assert.equal(r.targetOwnerId, 'entry-owner');
  }
  assert.equal(authReads, 2);
  assert.equal(fallbackCalls, 2);

  // Entry Spot fallback result must not be cached in authority resolver.
  const followUp = await resolver.resolve('entry-spot-1');
  assert.equal(followUp.targetOwnerId, 'entry-owner');
  assert.equal(authReads, 3);
  assert.equal(fallbackCalls, 3);
});

test('ZLinkStoreLocationResolvers.resolveSpotRow concurrent Missing lookups bound Store reads to at most 2 and do not cache', async () => {
  let nowMs = 1_000;
  const clock = createClockWaiter();
  let reads = 0;
  const gates = [];
  const enqueueGate = () => {
    const g = { entered: deferred(), release: deferred() };
    gates.push(g);
    return g;
  };
  const resolvers = new ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: {},
      locationStore: {},
      peerStore: {},
      actorStore: {},
      routeStore: {},
      spotStore: {
        async resolveSpot() {
          reads++;
          const g = gates.shift();
          if (g) {
            g.entered.resolve();
            await g.release.promise;
          }
          return undefined;
        }
      }
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      },
      async ownerTokenLeaseDeadlineMs() {
        return nowMs + 300_000;
      }
    },
    routeCacheMaxAgeMs: 15_000,
    monotonicNowMs: () => {
      clock.tick();
      return nowMs;
    }
  });

  const gate1 = enqueueGate();
  const gate2 = enqueueGate();
  const callers = Array.from({ length: 8 }, () =>
    resolvers.resolveSpotRow({ meshName: 'mesh', spotId: 'spot-missing-sf' })
  );

  await gate1.entered.promise;
  await clock.waitForCalls(8);
  await flushMicrotasks();
  gate1.release.resolve();

  await gate2.entered.promise;
  await clock.waitForCalls(15);
  await flushMicrotasks();
  gate2.release.resolve();

  const results = await Promise.all(callers);
  for (const r of results) assert.equal(r, undefined);
  assert.equal(reads, 2);

  // Missing row must not be cached.
  const followUp = await resolvers.resolveSpotRow({ meshName: 'mesh', spotId: 'spot-missing-sf' });
  assert.equal(followUp, undefined);
  assert.equal(reads, 3);
});

test('joiner abort cancels only its own wait and does not affect initiator or other joiners', async () => {
  const h = createHarness();
  const gate = h.enqueueGate();
  const callA = h.resolver.resolve('spot-1');
  await gate.entered.promise;

  const acB = new AbortController();
  const callB = h.resolver.resolve('spot-1', acB.signal);
  const callC = h.resolver.resolve('spot-1');
  await flushMicrotasks();

  acB.abort(new Error('caller-b-aborted'));
  await assert.rejects(callB, /AbortError|aborted/i);

  gate.release.resolve();
  const [resA, resC] = await Promise.all([callA, callC]);
  assert.equal(resA.targetOwnerId, 'owner-a');
  assert.equal(resC.targetOwnerId, 'owner-a');
  assert.equal(h.reads, 1);
});

test('second read fallback failure propagates to all retrying joiners without further retries', async () => {
  let nowMs = 1_000;
  const clock = createClockWaiter();
  let authReads = 0;
  let fallbackCalls = 0;
  const gates = [];
  const enqueueGate = () => {
    const g = { entered: deferred(), release: deferred() };
    gates.push(g);
    return g;
  };
  const entryTarget = {
    authorityState: 'ready',
    routerChannelId: 'router-mesh',
    targetNodeRid: 'node-entry',
    spotId: 'entry-spot-fail-second',
    spotKind: ZLinkSpotKind.Entry,
    stableType: 'EntrySpot',
    targetSpotGeneration: 1n,
    targetNodeGeneration: 1n,
    authorityOwnerGeneration: 1n,
    targetOwnerId: 'entry-owner',
    ownerLeaseGeneration: 1n
  };

  const resolver = new ZLinkAuthoritySpotRouteResolver(
    {
      async readAuthority() {
        authReads++;
        const g = gates.shift();
        if (g) {
          g.entered.resolve();
          await g.release.promise;
        }
        return { kind: 'missing' };
      }
    },
    (mesh) => `router-${mesh}`,
    {
      async resolve() {
        fallbackCalls++;
        if (fallbackCalls === 1) return entryTarget;
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'second fallback unavailable'
        );
      }
    },
    {
      async ownerTokenLeaseDeadlineMs() {
        return nowMs + 300_000;
      }
    },
    15_000,
    () => {
      clock.tick();
      return nowMs;
    }
  );

  const gate1 = enqueueGate();
  const gate2 = enqueueGate();
  const callers = Array.from({ length: 8 }, () => resolver.resolve('entry-spot-fail-second'));
  const allSettled = Promise.allSettled(callers);

  await gate1.entered.promise;
  await clock.waitForCalls(8);
  await flushMicrotasks();
  gate1.release.resolve();

  await gate2.entered.promise;
  await clock.waitForCalls(15);
  await flushMicrotasks();
  gate2.release.resolve();

  const settled = await allSettled;
  const fulfilled = settled.filter((s) => s.status === 'fulfilled');
  const rejected = settled.filter((s) => s.status === 'rejected');
  assert.equal(fulfilled.length, 1);
  assert.equal(fulfilled[0].value.targetOwnerId, 'entry-owner');
  assert.equal(fulfilled[0].value.spotKind, ZLinkSpotKind.Entry);
  assert.equal(rejected.length, 7);
  for (const r of rejected) {
    assert.equal(r.reason.kind, ZLinkFrameworkErrorKind.Unavailable);
    assert.match(r.reason.message, /second fallback unavailable/);
  }
  assert.equal(authReads, 2);
  assert.equal(fallbackCalls, 2);
});
