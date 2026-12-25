'use strict';
const assert = require('node:assert/strict');
const test = require('node:test');
const { randomBytes } = require('node:crypto');
const internal = require('../../packages/framework/dist/internal');
const framework = require('../../packages/framework/dist');
const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
const {
  ServiceLivenessRegistry
} = require('../../packages/framework/dist/runtime/foundation/service-liveness-registry');
const {
  decodeAckStoreTime,
  encodeAckStoreTime,
  formatMeshStoreConnection,
  parseMeshStoreConnection
} = require('../../packages/framework/dist/runtime/locations/mesh-store-contacts');
const {
  ZLinkOwnerLeaseTracker
} = require('../../packages/framework/dist/runtime/locations/lease-tracker');
const {
  ZLinkStoreLocationResolvers
} = require('../../packages/framework/dist/runtime/locations/resolvers');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');

const STORE_ID_KEY = { value: 'store-id' };
const OWNER_COUNTER_KEY = { value: 'zlink:v11:owner-counter' };

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function fakeTimers() {
  const scheduled = new Set();
  return {
    scheduled,
    setTimer(callback, delayMs) {
      const entry = { callback, delayMs, cancelled: false };
      scheduled.add(entry);
      return entry;
    },
    clearTimer(handle) {
      if (handle !== undefined) {
        handle.cancelled = true;
        scheduled.delete(handle);
      }
    }
  };
}

function baseLocationOptions(overrides = {}) {
  return {
    ownerLeaseRenewIntervalMs: 5_000,
    ownerLeaseRenewTimeoutMs: 3_000,
    ownerLeaseTtlMs: 30_000,
    ownerLeaseFencingMarginMs: 5_000,
    ...overrides
  };
}

function createStoreBackedRuntime({
  provider,
  nowMs,
  storeNow,
  timers,
  ownerId,
  meshNames = ['mesh-a'],
  hostsObjects = true,
  options = {}
}) {
  const resolved = baseLocationOptions(options);
  const repository = new internal.ZLinkLocationStoreRepository(
    provider,
    storeNow,
    undefined,
    nowMs,
    resolved.ownerLeaseFencingMarginMs
  );
  const runtime = new internal.ZLinkLocationRuntime({
    ownerId,
    stores: {
      locationStore: repository,
      authorityStore: repository,
      clientServerStore: repository,
      fanoutStore: repository,
      peerStore: repository,
      spotStore: repository,
      actorStore: repository,
      routeStore: repository,
      ownerLeaseStore: repository
    },
    options: resolved,
    monotonicNowMs: nowMs,
    setTimer: timers?.setTimer,
    clearTimer: timers?.clearTimer,
    meshNames,
    hostsObjects
  });
  return { repository, runtime };
}

function meshDescriptor(meshName, rid, ownerToken, lifecycleGeneration, revision, role) {
  return {
    meshName,
    rid,
    lifecycleGeneration,
    descriptorRevision: revision,
    endpoint: `tcp://127.0.0.1:${4000 + Number(revision)}`,
    objectRole: role ?? internal.ZLinkObjectRole.Server,
    placementWeight: 100,
    populationCapacity: {
      actors: { active: 0, reserved: 0, limit: 0 },
      spots: { active: 0, reserved: 0, limit: 0 },
      spotTypes: []
    },
    activationConcurrency: { active: 0, limit: 16 },
    channelWeights: {},
    applicationVersion: 1n,
    spotTypes: [],
    objectCapabilities: [],
    state: internal.ZLinkFrameworkRuntimeState.Serving,
    securityIdentity: 'default',
    ownerId: ownerToken.ownerId,
    leaseGeneration: ownerToken.leaseGeneration,
    updatedAt: new Date(1_000)
  };
}

test('renew conflict followed by live exact read preserves objects and next renewal succeeds', async (t) => {
  let mono = 1_000;
  let storeTime = 1_000;
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(storeTime));
  const rawWrite = provider.write.bind(provider);
  let injectSelfConflict = true;
  provider.write = async (request, signal) => {
    const isLeaseRenew = request.mutations.some(
      (m) => m.kind === 'put' && m.key.value.startsWith('owner-lease\0')
    );
    if (injectSelfConflict && isLeaseRenew && request.conditions.some((c) => c.kind === 'version')) {
      injectSelfConflict = false;
      const leaseKey = request.mutations[0].key;
      const current = await provider.read(leaseKey, signal);
      await rawWrite(
        {
          conditions: [{ kind: 'version', key: leaseKey, expected: current.value.version }],
          mutations: [
            {
              kind: 'put',
              key: leaseKey,
              bytes: current.value.bytes,
              retentionMs: 30_000
            }
          ]
        },
        signal
      );
    }
    return rawWrite(request, signal);
  };
  const timers = fakeTimers();
  const { runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => mono,
    storeNow: () => new Date(storeTime),
    timers
  });
  await runtime.start('node-a');
  t.after(() => runtime.stop());
  const token = runtime.currentOwnerToken;
  await runtime.writeMeshNode(
    meshDescriptor('mesh-a', 'node-a', token, 100n, 1n),
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  runtime.confirmOwnerPublication(token);
  const actor = {};
  const termBefore = runtime.captureExecutionTerm();
  let discarded = 0;
  runtime.trackExecution(actor, () => true, () => {
    discarded++;
  });
  assert.equal(runtime.ownerAdmissionOpen, true);

  mono = 6_000;
  storeTime = 6_000;
  assert.equal(await runtime.renewOwnerLeaseOnce(), false);
  assert.equal(runtime.captureExecutionTerm(), termBefore);
  assert.equal(discarded, 0);
  assert.equal(runtime.executionDecision(actor), 'allowed');

  mono = 11_000;
  storeTime = 11_000;
  assert.equal(await runtime.renewOwnerLeaseOnce(), true);
  assert.equal(runtime.captureExecutionTerm(), termBefore);
  assert.equal(discarded, 0);
});

test('renew conflict followed by exact-read timeout marks store unreachable without discarding', async (t) => {
  let mono = 1_000;
  let storeTime = 1_000;
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(storeTime));
  const rawWrite = provider.write.bind(provider);
  const rawRead = provider.read.bind(provider);
  let conflictInjected = false;
  let readCountAfterConflict = 0;
  provider.write = async (request, signal) => {
    if (
      !conflictInjected &&
      request.mutations.some((m) => m.kind === 'put' && m.key.value.startsWith('owner-lease\0')) &&
      request.conditions.some((c) => c.kind === 'version')
    ) {
      conflictInjected = true;
      return { kind: 'conflict', storeNow: new Date(storeTime) };
    }
    return rawWrite(request, signal);
  };
  provider.read = async (key, signal) => {
    if (conflictInjected && key.value.startsWith('owner-lease\0')) {
      readCountAfterConflict++;
      if (readCountAfterConflict === 1) {
        return new Promise((_resolve, reject) => {
          const keepAlive = setTimeout(() => {}, 1_000);
          signal?.addEventListener(
            'abort',
            () => {
              clearTimeout(keepAlive);
              reject(signal.reason);
            },
            { once: true }
          );
        });
      }
    }
    return rawRead(key, signal);
  };
  const timers = fakeTimers();
  const { runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => mono,
    storeNow: () => new Date(storeTime),
    timers,
    options: {
      ownerLeaseRenewIntervalMs: 500,
      ownerLeaseRenewTimeoutMs: 50,
      ownerLeaseTtlMs: 30_000,
      ownerLeaseFencingMarginMs: 5_000
    }
  });
  await runtime.start('node-a');
  t.after(() => runtime.stop());
  const token = runtime.currentOwnerToken;
  await runtime.writeMeshNode(
    meshDescriptor('mesh-a', 'node-a', token, 101n, 1n),
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  runtime.confirmOwnerPublication(token);
  const actor = {};
  const termBefore = runtime.captureExecutionTerm();
  runtime.trackExecution(actor, () => true, () => {});
  assert.equal(runtime.isStoreReachable, true);

  assert.equal(await runtime.renewOwnerLeaseOnce(), false);
  assert.equal(runtime.isStoreReachable, false);
  assert.equal(runtime.captureExecutionTerm(), termBefore);
  assert.equal(runtime.executionDecision(actor), 'allowed');
});

test('caller abort cancellation does not mark store unreachable', async (t) => {
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(1_000));
  const rawRead = provider.read.bind(provider);
  provider.read = async (key, signal) => {
    signal?.throwIfAborted();
    return rawRead(key, signal);
  };
  const { repository, runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => 1_000,
    storeNow: () => new Date(1_000)
  });
  await runtime.start('node-a');
  t.after(() => runtime.stop());
  assert.equal(runtime.isStoreReachable, true);
  const callerAbort = new AbortController();
  callerAbort.abort(new Error('caller cancelled'));
  await assert.rejects(repository.readOwnerLease(runtime.ownerId, callerAbort.signal));
  assert.equal(runtime.isStoreReachable, true);
});

test('store replacement discards objects, rotates ownerId, republishes descriptor without wait, and opens', async (t) => {
  let mono = 1_000;
  let storeTime = 1_000;
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(storeTime));
  const timers = fakeTimers();
  const { repository, runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => mono,
    storeNow: () => new Date(storeTime),
    timers
  });
  const writtenOwnerIds = [];
  const rawWrite = provider.write.bind(provider);
  provider.write = async (request, signal) => {
    for (const m of request.mutations) {
      if (m.kind === 'put' && m.key.value.startsWith('owner-lease\0')) {
        writtenOwnerIds.push(m.key.value.slice('owner-lease\0'.length));
      }
    }
    return rawWrite(request, signal);
  };
  await runtime.start('node-fixed');
  t.after(() => runtime.stop());
  const oldOwnerId = runtime.ownerId;
  const oldToken = runtime.currentOwnerToken;
  const lifecycleGeneration = 777n;
  const desc1 = meshDescriptor('mesh-a', 'node-fixed', oldToken, lifecycleGeneration, 1n);
  await runtime.writeMeshNode(desc1, internal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim);
  runtime.confirmOwnerPublication(oldToken);
  const oldObj = {};
  let discarded = 0;
  runtime.trackExecution(oldObj, () => true, () => {
    discarded++;
  });
  assert.equal(runtime.ownerAdmissionOpen, true);

  // Replace the Store contents with a fresh Store ID.
  const newStoreId = randomBytes(16);
  const oldLeaseKey = { value: `owner-lease\0${oldOwnerId}` };
  await rawWrite({
    conditions: [],
    mutations: [
      { kind: 'put', key: STORE_ID_KEY, bytes: newStoreId },
      { kind: 'delete', key: oldLeaseKey },
      { kind: 'delete', key: OWNER_COUNTER_KEY }
    ]
  });

  const beforeReplaceWrites = writtenOwnerIds.length;
  mono = 6_000;
  storeTime = 6_000;
  assert.equal(await runtime.renewOwnerLeaseOnce(), false);
  assert.equal(discarded, 1);
  assert.notEqual(runtime.ownerId, oldOwnerId);
  assert.equal(runtime.ownerAdmissionOpen, false);
  assert.equal(writtenOwnerIds.length, beforeReplaceWrites);

  // Next interval rejoins under new OwnerId and republishes the descriptor with same lifecycleGeneration.
  mono = 11_000;
  storeTime = 11_000;
  assert.equal(await runtime.renewOwnerLeaseOnce(), true);
  const newToken = runtime.currentOwnerToken;
  assert.equal(newToken.ownerId, runtime.ownerId);
  assert.notEqual(newToken.ownerId, oldOwnerId);
  assert.equal(
    writtenOwnerIds.slice(beforeReplaceWrites).every((id) => id === newToken.ownerId),
    true
  );
  // Even though the old Store descriptor still has the old ownerId and same lifecycleGeneration,
  // republishing with FixedRidNewClaim succeeds immediately without release wait.
  const desc2 = meshDescriptor('mesh-a', 'node-fixed', newToken, lifecycleGeneration, 2n);
  const pub = await runtime.writeMeshNode(
    desc2,
    internal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
  );
  assert.equal(pub.status, internal.ZLinkLocationWriteStatus.Stored);
  runtime.confirmOwnerPublication(newToken);
  assert.equal(runtime.ownerAdmissionOpen, true);
  assert.equal(runtime.executionDecision(oldObj), 'lost');
  const newObj = {};
  runtime.trackExecution(newObj, () => true, () => {});
  assert.equal(runtime.executionDecision(newObj), 'allowed');
  const rows = await repository.listMeshNodes('mesh-a');
  assert.equal(rows.items.length, 1);
  assert.equal(rows.items[0].ownerId, newToken.ownerId);
});

test('delayed response from replaced store does not advance confirmed store time', async (t) => {
  let mono = 1_000;
  let storeTime = 1_000;
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(storeTime));
  const rawRead = provider.read.bind(provider);
  const heldRead = deferred();
  let holdOnce = true;
  provider.read = async (key, signal) => {
    if (holdOnce && key.value === 'owner-lease\0delayed-peer') {
      holdOnce = false;
      await heldRead.promise;
      return { kind: 'missing', storeNow: new Date(9_999_999) };
    }
    return rawRead(key, signal);
  };
  const { repository, runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => mono,
    storeNow: () => new Date(storeTime)
  });
  await runtime.start('node-a');
  t.after(() => runtime.stop());
  const oldToken = runtime.currentOwnerToken;
  const inFlight = repository.readOwnerLease('delayed-peer');
  await new Promise((resolve) => setImmediate(resolve));
  // Replace Store while `inFlight` is waiting.
  await provider.write({
    conditions: [],
    mutations: [
      { kind: 'put', key: STORE_ID_KEY, bytes: randomBytes(16) },
      { kind: 'delete', key: { value: `owner-lease\0${oldToken.ownerId}` } }
    ]
  });
  mono = 6_000;
  storeTime = 6_000;
  await runtime.renewOwnerLeaseOnce();
  mono = 11_000;
  storeTime = 11_000;
  await runtime.renewOwnerLeaseOnce();
  // Now resolve the delayed read carrying a far-future timestamp from the old Store.
  heldRead.resolve();
  await inFlight;
  assert.equal(runtime.hasStoreTimeReached(new Date(9_999_999)), false);
  assert.equal(runtime.directNews().storeNow.getTime() < 9_999_999, true);
});

test('owner counter regression after completed observation triggers store replacement', async (t) => {
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(1_000));
  const { repository, runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => 1_000,
    storeNow: () => new Date(1_000)
  });
  await runtime.start('node-a');
  t.after(() => runtime.stop());
  const oldOwnerId = runtime.ownerId;
  // Advance owner counter with a second claim so observed max > 2.
  assert.equal((await repository.claimOwnerLease('peer-b', 30_000)).kind, 'claimed');
  const currentCounter = await provider.read(OWNER_COUNTER_KEY);
  assert.equal(currentCounter.kind, 'found');
  // Roll counter back to 1.
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: OWNER_COUNTER_KEY, bytes: Buffer.from('1') }]
  });
  const result = await repository.claimOwnerLease('peer-c', 30_000);
  assert.equal(result.kind, 'storeChanged');
  assert.notEqual(runtime.ownerId, oldOwnerId);
});

test('rejoin format preparation exceeding renew timeout fails attempt and restarts cleanly', async (t) => {
  let mono = 1_000;
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(mono));
  const timers = fakeTimers();
  const { repository, runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => mono,
    storeNow: () => new Date(mono),
    timers,
    options: {
      ownerLeaseRenewIntervalMs: 100,
      ownerLeaseRenewTimeoutMs: 40,
      ownerLeaseTtlMs: 30_000,
      ownerLeaseFencingMarginMs: 5_000
    }
  });
  let hangFormat = true;
  repository.ensureStoreFormat = async (signal) => {
    if (hangFormat) {
      hangFormat = false;
      return new Promise((_resolve, reject) => {
        const keepAlive = setTimeout(() => {}, 1_000);
        signal?.addEventListener(
          'abort',
          () => {
            clearTimeout(keepAlive);
            reject(signal.reason);
          },
          { once: true }
        );
      });
    }
    return 'ready';
  };
  await runtime.start('node-a');
  t.after(() => runtime.stop());
  assert.equal(runtime.currentOwnerToken, undefined);
  assert.equal(runtime.ownerAdmissionOpen, false);
  // Next attempt succeeds once format preparation answers within renew timeout.
  mono = 1_200;
  assert.equal(await runtime.renewOwnerLeaseOnce(), true);
  assert.notEqual(runtime.currentOwnerToken, undefined);
});

test('rule 4 stall confirmation replaces probe id and ignores pre-stall ack for confirmation', async (t) => {
  let mono = 1_000;
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(1_000));
  const timers = fakeTimers();
  const { runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => mono,
    storeNow: () => new Date(1_000),
    timers
  });
  await runtime.start('node-a');
  t.after(() => runtime.stop());
  const token = runtime.currentOwnerToken;
  await runtime.writeMeshNode(
    meshDescriptor('mesh-a', 'node-a', token, 200n, 1n),
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  runtime.confirmOwnerPublication(token);
  const storeId = runtime.directNews().storeId;
  const connection = formatMeshStoreConnection('mesh-a', 'peer-1', 1n);
  runtime.peerReady(connection);
  const liveness = new ServiceLivenessRegistry(5_000, 15_000);
  liveness.admit('peer-1', 1n, mono);
  const preStall = liveness.tick(mono).probes[0];
  runtime.probeAcknowledged(connection, 0, { storeId, storeNow: new Date(1_000) });
  assert.equal(runtime.ownerAdmissionOpen, true);

  // Stall beyond renewInterval (5s) + renewTimeout (3s) = 8s.
  mono = 10_000;
  assert.equal(runtime.ownerAdmissionOpen, false);
  const confirmation = runtime.confirmation();
  assert.ok(confirmation !== undefined);
  assert.deepEqual(confirmation.unanswered, [connection]);
  const renewed = liveness.renewProbe('peer-1', 1n, confirmation.number, mono);
  assert.ok(renewed !== undefined);
  assert.notEqual(renewed.probeId, preStall.probeId);

  // Late ACK for pre-stall probe ID carries confirmation 0, so stall stays closed,
  // while its Store time still updates.
  const preConfirmation = liveness.confirmationOf('peer-1', 1n, preStall.probeId);
  assert.equal(preConfirmation, 0);
  runtime.probeAcknowledged(connection, preConfirmation, { storeId, storeNow: new Date(2_000) });
  assert.equal(runtime.hasStoreTimeReached(new Date(2_000)), true);
  assert.equal(runtime.ownerAdmissionOpen, false);

  // The stall detection kicks off a confirmation renewal on a microtask; wait for it to finish.
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(runtime.confirmation()?.renewalNeeded, false);
  assert.equal(runtime.ownerAdmissionOpen, false);
  const ackConfirmation = liveness.confirmationOf('peer-1', 1n, renewed.probeId);
  assert.equal(ackConfirmation, confirmation.number);
  liveness.acknowledge('peer-1', 1n, renewed.probeId, mono);
  runtime.probeAcknowledged(connection, ackConfirmation, { storeId, storeNow: new Date(2_000) });
  assert.equal(runtime.confirmation(), undefined);
  assert.equal(runtime.ownerAdmissionOpen, true);
});

test('mesh store contact encoding and StoreTime ACK payload round-trip cleanly', () => {
  const connection = formatMeshStoreConnection('mesh-alpha', 'node/1', 42n);
  assert.deepEqual(parseMeshStoreConnection('mesh-alpha', connection), {
    nodeRoutingId: 'node/1',
    connectionId: '42'
  });
  assert.equal(parseMeshStoreConnection('mesh-other', connection), undefined);
  const storeId = randomBytes(16).toString('hex');
  const encoded = encodeAckStoreTime({ storeId, storeNow: new Date(123_456) });
  assert.ok(encoded !== undefined);
  const decoded = decodeAckStoreTime(encoded);
  assert.equal(decoded.storeId, storeId);
  assert.equal(decoded.storeNow.getTime(), 123_456);
  assert.equal(decodeAckStoreTime({ storeId: Buffer.alloc(8), storeTimeMs: 123n }), undefined);
  assert.equal(decodeAckStoreTime({ storeId: Buffer.alloc(16), storeTimeMs: 0n }), undefined);
});

test('namespace scan detects object servers across meshes and keeps host open when none exist', async (t) => {
  let mono = 1_000;
  let storeTime = 1_000;
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(storeTime));
  const timers = fakeTimers();
  const { repository, runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => mono,
    storeNow: () => new Date(storeTime),
    timers,
    meshNames: ['mesh-solo'],
    options: {
      ownerLeaseRenewIntervalMs: 5_000,
      ownerLeaseRenewTimeoutMs: 3_000,
      ownerLeaseTtlMs: 30_000,
      ownerLeaseFencingMarginMs: 5_000,
      ownerIsolationTimeoutMs: 60_000
    }
  });
  await runtime.start('solo-rid');
  t.after(() => runtime.stop());
  const token = runtime.currentOwnerToken;
  await runtime.writeMeshNode(
    meshDescriptor('mesh-solo', 'solo-rid', token, 300n, 1n),
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  runtime.confirmOwnerPublication(token);
  await runtime.renewOwnerLeaseOnce();
  await new Promise((resolve) => setImmediate(resolve));

  // Advance past isolation timeout (60s) in renewal steps (<= 8s) so Rule 4 does not trigger.
  // No other object server anywhere in the namespace: stays open past isolation timeout + 15s.
  for (let step = 1; step <= 16; step++) {
    mono = 1_000 + step * 5_000;
    await runtime.renewOwnerLeaseOnce();
  }
  assert.equal(runtime.ownerAdmissionOpen, true);

  // Add an object server in a DIFFERENT meshName.
  const otherClaim = await repository.claimOwnerLease('other-owner', 30_000);
  await repository.updateMeshNode(
    meshDescriptor('mesh-other', 'other-rid', otherClaim.token, 301n, 1n),
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  storeTime = 2_000;
  await runtime.renewOwnerLeaseOnce();
  await new Promise((resolve) => setImmediate(resolve));

  // Now the host closes after isolation timeout (60s) from last successful renewal, keeping within Rule 4.
  const startAfter = mono;
  let closed = false;
  for (let i = 0; i < 15; i++) {
    mono = startAfter + (i + 1) * 5_000;
    const beforeCheck = runtime.ownerAdmissionOpen;
    if (!beforeCheck) {
      closed = true;
      break;
    }
    // Simulate failed renewal attempts while unreachable from Store (no leaseRenewed).
    const orig = repository.renewOwnerLease.bind(repository);
    repository.renewOwnerLease = async () => {
      throw new Error('unreachable');
    };
    await runtime.renewOwnerLeaseOnce();
    repository.renewOwnerLease = orig;
    if (!runtime.ownerAdmissionOpen) {
      closed = true;
      break;
    }
  }
  assert.equal(closed, true);
});

test('authority isolation keeps objects registered after renewal started and skips stale scans', async (t) => {
  let mono = 1_000;
  let storeTime = 1_000;
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(storeTime));
  const timers = fakeTimers();
  const { repository, runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => mono,
    storeNow: () => new Date(storeTime),
    timers
  });
  await runtime.start('node-a');
  t.after(() => runtime.stop());
  const token = runtime.currentOwnerToken;
  await runtime.writeMeshNode(
    meshDescriptor('mesh-a', 'node-a', token, 400n, 1n),
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  runtime.confirmOwnerPublication(token);

  const key = encodeAuthorityKey('actor', 'iso-race');
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: { value: 'authority\0actor\0iso-race' }, bytes: Buffer.from('{') }]
  });
  await assert.rejects(repository.readAuthority(key), {
    kind: framework.ZLinkFrameworkErrorKind.DataLost
  });
  const marker = await provider.read({ value: 'authority-isolation\0actor\0iso-race' });
  assert.equal(marker.kind, 'found');
  const { isolationGeneration } = JSON.parse(Buffer.from(marker.value.bytes));

  // Delay the renewal's marker scan so a new object can register after the renewal started.
  const scanGate = deferred();
  const rawScan = provider.scan.bind(provider);
  let delayOnce = true;
  provider.scan = async (request, signal) => {
    if (delayOnce && request.prefix.startsWith('authority-isolation')) {
      delayOnce = false;
      await scanGate.promise;
    }
    return rawScan(request, signal);
  };
  const renewal = runtime.renewOwnerLeaseOnce();
  await new Promise((resolve) => setImmediate(resolve));
  const newObj = {};
  let discarded = 0;
  runtime.trackExecution(
    newObj,
    () => true,
    () => {
      discarded++;
    },
    undefined,
    key
  );
  scanGate.resolve();
  assert.equal(await renewal, true);
  assert.equal(discarded, 0);
  assert.equal(runtime.executionDecision(newObj), 'allowed');
  const ack = await provider.read({
    value: [
      'authority-isolation-ack',
      'actor',
      'iso-race',
      isolationGeneration,
      token.ownerId,
      token.leaseGeneration
    ].join('\0')
  });
  assert.equal(ack.kind, 'missing');
});

test('route cache stays usable while store is unreachable and evicts when confirmed store time reaches expiry', async () => {
  let mono = 1_000;
  let reachable = true;
  let storeTimeMs = 10_000;
  const leaseExpiresAt = new Date(20_000);
  const { encodeActorAuthorityIdentity } = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
  const payload = encodeActorAuthorityIdentity({
    actor: { actorId: 'actor-1', objectGeneration: 1n, meshName: 'mesh-a', nodeRid: 'node-a' },
    actorType: 'Player',
    spotKind: framework.ZLinkSpotKind.Entry,
    spotId: 'entry-1',
    spotGeneration: 1n,
    owner: { ownerId: 'owner-1', leaseGeneration: 1n },
    ownerNodeGeneration: 1n,
    meshName: 'mesh-a',
    state: 'ready'
  });
  const store = {
    readAuthority: async () => ({
      kind: 'snapshot',
      storeVersion: { value: 'v1' },
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      ownerId: 'owner-1',
      ownerLeaseGeneration: 1n,
      allocation: {
        state: 'active',
        objectKind: 'actor',
        stableType: 'Player',
        descriptor: { meshName: 'mesh-a', rid: 'node-a' },
        descriptorLifecycleGeneration: 1n,
        capacity: { actors: 1, spots: 0, spotType: null }
      },
      payload,
      pendingCreation: null,
      storeNow: new Date(storeTimeMs)
    })
  };
  const leaseTracker = new ZLinkOwnerLeaseTracker({
    store: {
      claimOwnerLease: async () => ({ kind: 'conflict' }),
      renewOwnerLease: async () => ({ kind: 'stale' }),
      releaseOwnerLease: async () => 'stale',
      readOwnerLease: async () => ({
        kind: 'found',
        token: { ownerId: 'owner-1', leaseGeneration: 1n },
        leaseExpiresAt,
        storeNow: new Date(storeTimeMs)
      })
    },
    monotonicNowMs: () => mono,
    hasStoreTimeReached: (when) => storeTimeMs >= when.getTime()
  });
  const resolver = new ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: store,
      spotStore: { resolveSpot: async () => undefined },
      actorStore: { resolveActor: async () => undefined },
      routeStore: { resolveRoute: async () => undefined }
    },
    leaseTracker,
    routeCacheMaxAgeMs: 5_000,
    monotonicNowMs: () => mono,
    isStoreReachable: () => reachable,
    hasStoreTimeReached: (when) => storeTimeMs >= when.getTime()
  });
  let reads = 0;
  const orig = store.readAuthority;
  store.readAuthority = async (...args) => {
    reads++;
    return orig(...args);
  };
  // Populate cache entry.
  await resolver.resolveDirectActorRoute('actor-1');
  assert.equal(reads, 1);

  // Advance past RouteCacheMaxAge while Store is unreachable: cached route is kept.
  mono = 8_000;
  reachable = false;
  await resolver.resolveDirectActorRoute('actor-1');
  assert.equal(reads, 1);

  // Confirmed Store time reaches lease expiry: entry is evicted even while unreachable.
  storeTimeMs = 20_000;
  reachable = true;
  const expired = await resolver.resolveDirectActorRoute('actor-1');
  assert.equal(expired.kind, 'owner_unavailable');
  assert.equal(reads, 2);
});

test('shutdown stops heartbeat before releasing owner lease', async (t) => {
  const mono = 1_000;
  const events = [];
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(1_000));
  const rawWrite = provider.write.bind(provider);
  provider.write = async (request, signal) => {
    for (const m of request.mutations) {
      if (m.key.value.startsWith('owner-lease\0')) {
        events.push(m.kind === 'delete' ? 'release' : 'claim-or-renew');
      }
    }
    return rawWrite(request, signal);
  };
  const timers = fakeTimers();
  const { runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => mono,
    storeNow: () => new Date(1_000),
    timers
  });
  await runtime.start('node-a');
  const claimsBeforeStop = events.length;
  await runtime.stop();
  assert.equal(timers.scheduled.size, 0);
  assert.equal(events[events.length - 1], 'release');
  assert.equal(runtime.currentOwnerToken, undefined);
  assert.equal(events.length, claimsBeforeStop + 1);
  assert.equal(await runtime.renewOwnerLeaseOnce(), false);
  assert.equal(events.length, claimsBeforeStop + 1);
  t.after(() => runtime.stop());
});

test('inspectRuntime reports execution right state cleanly', async (t) => {
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(1_000));
  const { runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => 1_000,
    storeNow: () => new Date(1_000)
  });
  await runtime.start('node-a');
  t.after(() => runtime.stop());
  const snapshot = runtime[inspectRuntime]();
  assert.equal(snapshot.storeReachable, true);
  assert.equal(typeof snapshot.executionRight.term, 'number');
  assert.equal(snapshot.executionRight.open, false);
});

test('host runtime rejoins and opens execution right through descriptor republish after store replacement', { timeout: 30_000 }, async (t) => {
  const { Module } = require('@nestjs/common');
  const { NestFactory } = require('@nestjs/core');
  const nestjs = require('../../packages/nestjs/dist');
  const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');

  class Entry {}
  class Player {
    constructor(context) {
      this.context = context;
    }
  }
  class Factory {
    async create(context) {
      return new Player(context);
    }
  }
  class Adapter {
    async capture() {
      return new Uint8Array();
    }
    async restore() {}
  }

  let storeTime = Date.now();
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(storeTime));
  const builder = nestjs
    .zlinkFramework()
    .addLocationStore(provider)
    .addRelocationStore(new MemoryRelocationStore());
  builder
    .configureLocations()
    .ownerLeaseRenewIntervalMs(100)
    .ownerLeaseRenewTimeoutMs(200)
    .ownerLeaseTtlMs(10_000)
    .ownerLeaseFencingMarginMs(1_100);
  builder
    .addRouteMesh('rejoin-mesh')
    .listen('tcp://127.0.0.1:0')
    .routingId('fixed-rejoin-node')
    .objects()
    .server()
    .addEntrySpot(Entry, 'player')
    .addActorFactory('player', Factory, (f) => f.preserveStateWith(Adapter));

  class App {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [Factory, Adapter]
  })(App);

  const app = await NestFactory.createApplicationContext(App, {
    logger: false,
    abortOnError: false
  });
  t.after(() => app.close());

  const host = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
  const locationRuntime = host.locationOwner.currentRuntime;
  assert.ok(locationRuntime !== undefined);
  assert.equal(locationRuntime.ownerAdmissionOpen, true);
  const oldOwnerId = locationRuntime.ownerId;
  const oldLeaseKey = { value: `owner-lease\0${oldOwnerId}` };

  // Replace the Store ID and drop the old lease while keeping the old descriptor row.
  await provider.write({
    conditions: [],
    mutations: [
      { kind: 'put', key: STORE_ID_KEY, bytes: randomBytes(16) },
      { kind: 'delete', key: oldLeaseKey },
      { kind: 'delete', key: OWNER_COUNTER_KEY }
    ]
  });

  // Trigger renewal to detect replacement, then wait for automatic rejoin + descriptor republish.
  const deadline = Date.now() + 10_000;
  while (
    Date.now() < deadline &&
    (locationRuntime.ownerId === oldOwnerId || !locationRuntime.ownerAdmissionOpen)
  ) {
    storeTime += 50;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  assert.notEqual(locationRuntime.ownerId, oldOwnerId);
  assert.equal(locationRuntime.ownerAdmissionOpen, true);
  const stored = await host.locationOwner.currentStores.locationStore.listMeshNodes('rejoin-mesh');
  assert.equal(stored.items.length, 1);
  assert.equal(stored.items[0].ownerId, locationRuntime.ownerId);
});

test('relocated actor records current execution term when reusing runtime state after rejoin', async () => {
  const { ZLinkActorCreationCoordinator } = require('../../packages/framework/dist/runtime/actors/actor-creation');
  const { ZLinkActorRuntimeState } = require('../../packages/framework/dist/runtime/actors/actor-runtime-state');
  let term = 0;
  const creation = new ZLinkActorCreationCoordinator(
    {
      actorFactories: new Map([
        [
          'Player',
          {
            create: async () => ({})
          }
        ]
      ]),
      actorMeshNameProvider: () => 'mesh-a',
      locationLifecycle: {
        captureExecutionTerm: () => term,
        checkExecutionTerm: (createdIn) => (createdIn === term ? 'allowed' : 'lost')
      },
      messageSerializers: undefined,
      joinCoordinator: undefined,
      boundSessionFactory: undefined
    },
    { runDetached: (_name, fn) => void fn() }
  );

  // Simulate an existing Actor runtime state captured before a rejoin bumped the term.
  const state = new ZLinkActorRuntimeState('actor-relo', () => {}, () => {});
  state.createdInTerm = 0;

  term = 2;
  const result = await creation.materializeTransferredActor('actor-relo', 'Player', state, undefined);
  assert.equal(result.status, 'created');
  assert.equal(state.createdInTerm, 2);

  // If term bumps during restore, materialization rejects cleanly instead of binding stale state.
  const state2 = new ZLinkActorRuntimeState('actor-relo-2', () => {}, () => {});
  state2.createdInTerm = 2;
  await assert.rejects(
    creation.materializeTransferredActor('actor-relo-2', 'Player', state2, async () => {
      term = 3;
    }),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
});

test('execution right deadline timer uses elapsed clock consistently across non-zero start', async (t) => {
  let elapsedMono = 500_000_000;
  let elapsedWall = 1_760_000_000_000;
  let staleMono = 100;
  let storeTime = 1_760_000_000_000;
  const scheduledDelays = [];
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(storeTime));
  const repository = new internal.ZLinkLocationStoreRepository(
    provider,
    () => new Date(storeTime),
    undefined,
    () => elapsedMono,
    0
  );
  const runtime = new internal.ZLinkLocationRuntime({
    stores: {
      locationStore: repository,
      authorityStore: repository,
      peerStore: repository,
      spotStore: repository,
      actorStore: repository,
      routeStore: repository,
      ownerLeaseStore: repository
    },
    ownerId: 'clock-owner',
    meshNames: ['mesh-a'],
    hostsObjects: true,
    options: {
      ownerLeaseRenewIntervalMs: 5_000,
      ownerLeaseRenewTimeoutMs: 3_000,
      ownerLeaseTtlMs: 30_000,
      ownerLeaseFencingMarginMs: 1_100
    },
    monotonicNowMs: () => staleMono,
    elapsedClock: {
      monotonicMs: () => elapsedMono,
      wallMs: () => elapsedWall
    },
    setTimer: (_cb, delayMs) => {
      scheduledDelays.push(delayMs);
      return { delayMs };
    },
    clearTimer: () => {}
  });
  await runtime.start('node-a');
  t.after(() => runtime.stop());
  const token = runtime.currentOwnerToken;
  await runtime.writeMeshNode(
    meshDescriptor('mesh-a', 'node-a', token, 400n, 1n),
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  runtime.confirmOwnerPublication(token);
  assert.equal(runtime.ownerAdmissionOpen, true);
  // Every scheduled timer delay must be bounded by the lease/stall interval (not ~500_000_000 ms).
  assert.ok(scheduledDelays.length > 0);
  for (const delay of scheduledDelays) {
    assert.ok(delay >= 0 && delay <= 60_000, `unexpected delayMs: ${delay}`);
  }
  // Advancing only the elapsed clock triggers Rule 4 stall check cleanly.
  elapsedMono += 8_001;
  elapsedWall += 8_001;
  staleMono = 101;
  assert.equal(runtime.ownerAdmissionOpen, false);
});

test('other object host check distinguishes mesh name and discards scan after store change', async (t) => {
  let mono = 1_000;
  let storeTime = 1_000;
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(storeTime));
  const timers = fakeTimers();
  const { repository, runtime } = createStoreBackedRuntime({
    provider,
    nowMs: () => mono,
    storeNow: () => new Date(storeTime),
    timers
  });
  await runtime.start('shared-rid');
  t.after(() => runtime.stop());
  const token = runtime.currentOwnerToken;
  await runtime.writeMeshNode(
    meshDescriptor('mesh-a', 'shared-rid', token, 400n, 1n),
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  // Same RID in a different MeshName is another object host for Rule 3.
  await repository.updateMeshNode(
    {
      ...meshDescriptor('mesh-b', 'shared-rid', { ownerId: 'other-owner', leaseGeneration: 1n }, 400n, 1n)
    },
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  runtime.confirmOwnerPublication(token);
  assert.equal(await runtime.renewOwnerLeaseOnce(), true);
  await new Promise((resolve) => setImmediate(resolve));
  await new Promise((resolve) => setImmediate(resolve));

  // Exceed isolation timeout with no companions: Rule 3 closes because (mesh-b, shared-rid) is another host.
  mono += 20_000;
  storeTime += 100;
  assert.equal(runtime.ownerAdmissionOpen, false);

  // Now hold a namespace scan open while the Store changes and verify the stale scan result is ignored.
  const scanGate = deferred();
  const rawScan = provider.scan.bind(provider);
  let delayNextMeshScan = true;
  provider.scan = async (request, signal) => {
    if (delayNextMeshScan && request.prefix === 'mesh-node\0') {
      delayNextMeshScan = false;
      const result = await rawScan(request, signal);
      await scanGate.promise;
      return { items: [], continuationToken: undefined };
    }
    return rawScan(request, signal);
  };
  await provider.write({
    conditions: [],
    mutations: [
      { kind: 'put', key: STORE_ID_KEY, bytes: randomBytes(16) },
      { kind: 'delete', key: { value: `owner-lease\0${runtime.ownerId}` } },
      { kind: 'delete', key: OWNER_COUNTER_KEY }
    ]
  });
  await runtime.renewOwnerLeaseOnce();
  await new Promise((resolve) => setImmediate(resolve));
  // Release delayed empty scan from the old Store epoch.
  scanGate.resolve();
  await new Promise((resolve) => setImmediate(resolve));
  assert.notEqual(runtime.ownerId, token.ownerId);
});

test('closed execution right rejects new route lookups and object creation with ShuttingDown', () => {
  const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
  const gate = new ZLinkRuntimeAdmissionGate(() => false);
  gate.register('mesh-a');

  assert.throws(
    () => gate.requireActorCreate('actor-1', 'mesh-a'),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown
  );
  assert.throws(
    () => gate.requireRequest('SPOT create', 'mesh-a'),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown
  );

  const resolver = new ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: { readAuthority: async () => ({ kind: 'missing' }) },
      spotStore: { resolveSpot: async () => undefined },
      actorStore: { resolveActor: async () => undefined },
      routeStore: { resolveRoute: async () => undefined }
    },
    leaseTracker: new ZLinkOwnerLeaseTracker({
      store: {
        claimOwnerLease: async () => ({ kind: 'conflict' }),
        renewOwnerLease: async () => ({ kind: 'stale' }),
        releaseOwnerLease: async () => 'stale',
        readOwnerLease: async () => ({ kind: 'missing' })
      }
    }),
    admissionOpen: () => false
  });
  return assert.rejects(
    () => resolver.resolveDirectActorRoute('actor-1'),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown
  );
});

test('expired route cache keeps serving cached entry on first store communication failure', async () => {
  let mono = 1_000;
  let storeTimeMs = 10_000;
  let failReads = false;
  const leaseExpiresAt = new Date(20_000);
  const { encodeActorAuthorityIdentity } = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
  const { encodeServiceUserSpotAuthorityPayload } = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
  const { ZLinkAuthoritySpotRouteResolver } = require('../../packages/framework/dist/runtime/locations/resolvers');

  const actorPayload = encodeActorAuthorityIdentity({
    actor: { actorId: 'actor-fb', objectGeneration: 1n, meshName: 'mesh-a', nodeRid: 'node-a' },
    actorType: 'Player',
    spotKind: framework.ZLinkSpotKind.Entry,
    spotId: 'entry-1',
    spotGeneration: 1n,
    owner: { ownerId: 'owner-1', leaseGeneration: 1n },
    ownerNodeGeneration: 1n,
    meshName: 'mesh-a',
    state: 'ready'
  });
  const spotPayload = encodeServiceUserSpotAuthorityPayload({
    state: 'ready',
    spotId: 'spot-fb',
    stableType: 'Room',
    ownerMeshName: 'mesh-a',
    ownerNodeRid: 'node-a',
    ownerNodeGeneration: 1n,
    ownerId: 'owner-1',
    ownerLeaseGeneration: 1n
  });
  const actorStore = {
    readAuthority: async () => {
      if (failReads) {
        throw new framework.ZLinkFrameworkException(
          framework.ZLinkFrameworkErrorKind.Unavailable,
          'store unavailable'
        );
      }
      return {
        kind: 'snapshot',
        storeVersion: { value: 'v1' },
        objectGeneration: 1n,
        authorityOwnerGeneration: 1n,
        ownerId: 'owner-1',
        ownerLeaseGeneration: 1n,
        allocation: {
          state: 'active',
          objectKind: 'actor',
          stableType: 'Player',
          descriptor: { meshName: 'mesh-a', rid: 'node-a' },
          descriptorLifecycleGeneration: 1n,
          capacity: { actors: 1, spots: 0, spotType: null }
        },
        payload: actorPayload,
        pendingCreation: null,
        storeNow: new Date(storeTimeMs)
      };
    }
  };
  const spotStore = {
    readAuthority: async () => {
      if (failReads) {
        throw new framework.ZLinkFrameworkException(
          framework.ZLinkFrameworkErrorKind.Unavailable,
          'store unavailable'
        );
      }
      return {
        kind: 'snapshot',
        storeVersion: { value: 'v1' },
        objectGeneration: 1n,
        authorityOwnerGeneration: 1n,
        ownerId: 'owner-1',
        ownerLeaseGeneration: 1n,
        allocation: {
          state: 'active',
          objectKind: 'user_spot',
          stableType: 'Room',
          descriptor: { meshName: 'mesh-a', rid: 'node-a' },
          descriptorLifecycleGeneration: 1n,
          capacity: { actors: 0, spots: 1, spotType: 'Room' }
        },
        payload: spotPayload,
        pendingCreation: null,
        storeNow: new Date(storeTimeMs)
      };
    }
  };
  const leaseTracker = new ZLinkOwnerLeaseTracker({
    store: {
      claimOwnerLease: async () => ({ kind: 'conflict' }),
      renewOwnerLease: async () => ({ kind: 'stale' }),
      releaseOwnerLease: async () => 'stale',
      readOwnerLease: async () => ({
        kind: 'found',
        token: { ownerId: 'owner-1', leaseGeneration: 1n },
        leaseExpiresAt,
        storeNow: new Date(storeTimeMs)
      })
    },
    monotonicNowMs: () => mono,
    hasStoreTimeReached: (when) => storeTimeMs >= when.getTime()
  });

  // 1. Direct Actor route cache fallback on first failing revalidation read.
  const actorResolver = new ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: actorStore,
      spotStore: { resolveSpot: async () => undefined },
      actorStore: { resolveActor: async () => undefined },
      routeStore: { resolveRoute: async () => undefined }
    },
    leaseTracker,
    routeCacheMaxAgeMs: 5_000,
    monotonicNowMs: () => mono,
    isStoreReachable: () => true,
    hasStoreTimeReached: (when) => storeTimeMs >= when.getTime()
  });
  const firstActor = await actorResolver.resolveDirectActorRoute('actor-fb');
  assert.equal(firstActor.kind, 'ready');
  mono = 7_000;
  failReads = true;
  const fallbackActor = await actorResolver.resolveDirectActorRoute('actor-fb');
  assert.equal(fallbackActor.kind, 'ready');
  assert.equal(fallbackActor.route.actorRef.actorId, 'actor-fb');

  // 2. Authority Spot route cache fallback on first failing revalidation read.
  mono = 1_000;
  failReads = false;
  const spotResolver = new ZLinkAuthoritySpotRouteResolver(
    spotStore,
    (mesh) => `ch:${mesh}`,
    undefined,
    leaseTracker,
    5_000,
    () => mono,
    undefined,
    () => true,
    (when) => storeTimeMs >= when.getTime()
  );
  const firstSpot = await spotResolver.resolve('spot-fb');
  assert.equal(firstSpot.spotId, 'spot-fb');
  mono = 7_000;
  failReads = true;
  const fallbackSpot = await spotResolver.resolve('spot-fb');
  assert.equal(fallbackSpot.spotId, 'spot-fb');

  // Once confirmed Store time reaches lease expiry, stale cache is evicted.
  storeTimeMs = 20_000;
  await assert.rejects(
    () => spotResolver.resolve('spot-fb'),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
});

test('owner lease tracker settles pending reads with Unavailable when cleared', async () => {
  const firstRead = deferred();
  let calls = 0;
  const tracker = new ZLinkOwnerLeaseTracker({
    store: {
      claimOwnerLease: async () => ({ kind: 'conflict' }),
      renewOwnerLease: async () => ({ kind: 'stale' }),
      releaseOwnerLease: async () => 'stale',
      readOwnerLease: async () => {
        calls++;
        if (calls === 1) return firstRead.promise;
        return {
          kind: 'found',
          token: { ownerId: 'owner-1', leaseGeneration: 2n },
          leaseExpiresAt: new Date(60_000),
          storeNow: new Date(10_000)
        };
      }
    },
    monotonicNowMs: () => 1_000
  });

  const pending = tracker.isOwnerTokenLive({ ownerId: 'owner-1', leaseGeneration: 1n });
  await new Promise((resolve) => setImmediate(resolve));
  tracker.clear();

  await assert.rejects(
    () => pending,
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );

  // Late completion from the replaced Store does not interfere with the next read.
  firstRead.resolve({
    kind: 'found',
    token: { ownerId: 'owner-1', leaseGeneration: 1n },
    leaseExpiresAt: new Date(60_000),
    storeNow: new Date(10_000)
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(
    await tracker.isOwnerTokenLive({ ownerId: 'owner-1', leaseGeneration: 2n }),
    true
  );
});

test('route caches skip pre-replacement in-flight reads after clearCache', async () => {
  const { encodeActorAuthorityIdentity } = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
  const { encodeServiceUserSpotAuthorityPayload } = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
  const { ZLinkAuthoritySpotRouteResolver } = require('../../packages/framework/dist/runtime/locations/resolvers');

  const actorGate = deferred();
  const spotGate = deferred();
  let actorCalls = 0;
  let spotCalls = 0;
  const actorPayload = (nodeRid) =>
    encodeActorAuthorityIdentity({
      actor: { actorId: 'actor-ep', objectGeneration: 1n, meshName: 'mesh-a', nodeRid },
      actorType: 'Player',
      spotKind: framework.ZLinkSpotKind.Entry,
      spotId: 'entry-1',
      spotGeneration: 1n,
      owner: { ownerId: 'owner-1', leaseGeneration: 1n },
      ownerNodeGeneration: 1n,
      meshName: 'mesh-a',
      state: 'ready'
    });
  const spotPayload = (nodeRid) =>
    encodeServiceUserSpotAuthorityPayload({
      state: 'ready',
      spotId: 'spot-ep',
      stableType: 'Room',
      ownerMeshName: 'mesh-a',
      ownerNodeRid: nodeRid,
      ownerNodeGeneration: 1n,
      ownerId: 'owner-1',
      ownerLeaseGeneration: 1n
    });
  const actorStore = {
    readAuthority: async () => {
      const n = ++actorCalls;
      if (n === 1) await actorGate.promise;
      const nodeRid = n === 1 ? 'old-node' : 'new-node';
      return {
        kind: 'snapshot',
        storeVersion: { value: `v${n}` },
        objectGeneration: 1n,
        authorityOwnerGeneration: 1n,
        ownerId: 'owner-1',
        ownerLeaseGeneration: 1n,
        allocation: {
          state: 'active',
          objectKind: 'actor',
          stableType: 'Player',
          descriptor: { meshName: 'mesh-a', rid: nodeRid },
          descriptorLifecycleGeneration: 1n,
          capacity: { actors: 1, spots: 0, spotType: null }
        },
        payload: actorPayload(nodeRid),
        pendingCreation: null,
        storeNow: new Date(10_000)
      };
    }
  };
  const spotStore = {
    readAuthority: async () => {
      const n = ++spotCalls;
      if (n === 1) await spotGate.promise;
      const nodeRid = n === 1 ? 'old-node' : 'new-node';
      return {
        kind: 'snapshot',
        storeVersion: { value: `v${n}` },
        objectGeneration: 1n,
        authorityOwnerGeneration: 1n,
        ownerId: 'owner-1',
        ownerLeaseGeneration: 1n,
        allocation: {
          state: 'active',
          objectKind: 'user_spot',
          stableType: 'Room',
          descriptor: { meshName: 'mesh-a', rid: nodeRid },
          descriptorLifecycleGeneration: 1n,
          capacity: { actors: 0, spots: 1, spotType: 'Room' }
        },
        payload: spotPayload(nodeRid),
        pendingCreation: null,
        storeNow: new Date(10_000)
      };
    }
  };
  const leaseTracker = new ZLinkOwnerLeaseTracker({
    store: {
      claimOwnerLease: async () => ({ kind: 'conflict' }),
      renewOwnerLease: async () => ({ kind: 'stale' }),
      releaseOwnerLease: async () => 'stale',
      readOwnerLease: async () => ({
        kind: 'found',
        token: { ownerId: 'owner-1', leaseGeneration: 1n },
        leaseExpiresAt: new Date(60_000),
        storeNow: new Date(10_000)
      })
    },
    monotonicNowMs: () => 1_000
  });
  const actorResolver = new ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: actorStore,
      spotStore: { resolveSpot: async () => undefined },
      actorStore: { resolveActor: async () => undefined },
      routeStore: { resolveRoute: async () => undefined }
    },
    leaseTracker,
    routeCacheMaxAgeMs: 30_000,
    monotonicNowMs: () => 1_000
  });
  const spotResolver = new ZLinkAuthoritySpotRouteResolver(
    spotStore,
    (mesh) => `ch:${mesh}`,
    undefined,
    leaseTracker,
    30_000,
    () => 1_000
  );

  const oldActorRead = actorResolver.resolveDirectActorRoute('actor-ep');
  const oldSpotRead = spotResolver.resolve('spot-ep');
  await new Promise((resolve) => setImmediate(resolve));
  actorResolver.clearCache();
  spotResolver.clearCache();
  actorGate.resolve();
  spotGate.resolve();
  await oldActorRead;
  await oldSpotRead;

  const freshActor = await actorResolver.resolveDirectActorRoute('actor-ep');
  const freshSpot = await spotResolver.resolve('spot-ep');
  assert.equal(freshActor.kind, 'ready');
  assert.equal(freshActor.route.actorRef.nodeRid, 'new-node');
  assert.equal(freshSpot.targetNodeRid, 'new-node');
});

test('transferred actor disposes lifecycle handlers when execution term changes before bind', async () => {
  const { ZLinkActorCreationCoordinator } = require('../../packages/framework/dist/runtime/actors/actor-creation');
  const { ZLinkActorRuntimeState } = require('../../packages/framework/dist/runtime/actors/actor-runtime-state');
  const { runWithLifecycleHandler } = require('../../packages/framework/dist/runtime/handlers/handler-instance-scope');
  let term = 1;
  let disposed = 0;
  class SampleHandler {
    async dispose() {
      disposed++;
    }
  }
  const creation = new ZLinkActorCreationCoordinator(
    {
      actorFactories: new Map([
        [
          'Player',
          {
            create: async () => ({})
          }
        ]
      ]),
      actorMeshNameProvider: () => 'mesh-a',
      locationLifecycle: {
        captureExecutionTerm: () => term,
        checkExecutionTerm: (createdIn) => (createdIn === term ? 'allowed' : 'lost')
      },
      messageSerializers: undefined,
      joinCoordinator: undefined,
      boundSessionFactory: undefined
    },
    { runDetached: (_name, fn) => void fn() }
  );

  const state = new ZLinkActorRuntimeState('actor-term-clean', () => {}, () => {});
  await assert.rejects(
    creation.materializeTransferredActor('actor-term-clean', 'Player', state, async (actor) => {
      await runWithLifecycleHandler(actor, SampleHandler, undefined, async () => {});
      term = 2;
    }),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(state.actor, undefined);
  assert.equal(disposed, 1);
});
