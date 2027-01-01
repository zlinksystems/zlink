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

function createHarness(options = {}) {
  let nowMs = 1_000;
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
    () => nowMs
  );

  return {
    resolver,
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

  const cached = await h.resolver.resolve('spot-1');
  assert.equal(cached.targetOwnerId, 'owner-b');
  assert.equal(h.reads, 2);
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
