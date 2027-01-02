const { createFakeRelocationHost } = require('./helpers/fake-relocation-host');
const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const { ZLinkHostServiceRelocationRuntime } = require('../../packages/framework/dist/internal');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');

function target() {
  const runtime = new ZLinkHostServiceRelocationRuntime({});
  const events = [];
  runtime.commitTargetReservation = async () => {
    events.push('committed');
    return { storeVersion: { value: '1' } };
  };
  runtime.finalizeActorJoinProfiles = async () => events.push('completion');
  runtime.clearTargetRelocationPublication = async (_stage, authority) => {
    events.push('normalized');
    return authority;
  };
  runtime.publishSessionRoutes = async () => events.push('command44');
  runtime.targetReplyRelayCoordinator = () => ({});
  const stage = {
    phase: 'ready',
    releaseActivation() {},
    releaseJoinAdmission() {},
    offer: { reservation: {}, prepareFingerprint: 'same', prepare: { target: {} } },
    staging: {
      primaryAuthorityKey: encodeAuthorityKey('actor', 'actor'),
      hidden: new Map(),
      envelope: { participants: [] }
    },
    owner: {
      async normalize() {},
      async publish() {},
      async openAdmission() {
        events.push('handler');
      }
    }
  };
  return { runtime, stage, events };
}

async function finalize(runtime, stage) {
  try {
    await runtime.finalizeTargetStage('mesh', 'move-1', stage);
  } catch (error) {
    throw error.cause ?? error;
  }
}

test('the previous target move submits command 44 before its first handler starts the next Join', async () => {
  const { runtime, stage, events } = target();
  stage.owner.openAdmission = async () => {
    events.push('handler');
    assert.equal(stage.phase, 'open');
    assert.ok(events.includes('command44'), 'previous Session route must precede the next Join');
    events.push('next-join');
  };
  await finalize(runtime, stage);
  assert.ok(events.indexOf('committed') < events.indexOf('handler'));
});

test('terminal cleanup follows Join completion and cannot overwrite the next root', async () => {
  const { runtime, stage, events } = target();
  const key = encodeAuthorityKey('actor', 'next-root');
  stage.staging.primaryAuthorityKey = key;
  let root = 'first-root';
  let version = '1';
  let attempts = 0;
  runtime.commitTargetReservation = async () => ({
    storeVersion: { value: version },
    payload: Buffer.from(root),
    allocation: { objectKind: 'actor' }
  });
  runtime.options.locationStore = () => ({
    async compareExchangeAuthority(actual, expected) {
      attempts++;
      events.push('normalized');
      assert.equal(actual.value, key.value);
      assert.equal(expected.value, '1', 'cleanup must retain its original authority fence');
      assert.equal(version, '2');
      return { kind: 'conflict' };
    }
  });
  delete runtime.clearTargetRelocationPublication;
  runtime.codec.read = () => ({ reference: 'first-root' });
  runtime.codec.clear = () => Buffer.alloc(0);
  runtime.finalizeActorJoinProfiles = async () => {
    assert.equal(attempts, 0, 'terminal cleanup must follow OnJoinCompleted');
    root = 'second-root';
    version = '2';
    events.push('completion');
  };
  await finalize(runtime, stage);
  await finalize(runtime, stage);
  assert.equal(root, 'second-root');
  assert.equal(attempts, 1);
  assert.ok(events.indexOf('handler') < events.indexOf('normalized'));
});

test('request terminal relay uses the activated authority before terminal cleanup', async () => {
  const { runtime, stage, events } = target();
  const packet = { index: 0, returnResponse: true, source: { replyRouteId: '1' } };
  const hidden = { actor: { context: { actorId: 'actor' } }, replayPackets: [packet] };
  const key = encodeAuthorityKey('actor', 'actor');
  stage.staging.hidden.set(key.value, hidden);
  stage.staging.envelope.participants.push({ key: key.value });
  const relocationId = '11111111-1111-1111-1111-111111111111';
  const targetOwner = { ownerId: 'target-owner', ownerLeaseGeneration: 1n };
  let current = {
    kind: 'snapshot',
    ...targetOwner,
    storeVersion: { value: '1:committed' },
    relocation: { relocationId, phase: 'committed' }
  };
  const store = {
    async readAuthority() {
      return current;
    },
    async compareExchangeAuthority(_key, expected, mutation) {
      assert.equal(expected.value, current.storeVersion.value);
      current = {
        ...current,
        relocation: mutation.relocation,
        storeVersion: { value: `${expected.value}:${mutation.relocation.phase}` }
      };
      return { ...current, kind: 'stored' };
    }
  };
  stage.offer.prepare = { target: targetOwner };
  stage.staging.envelope.aggregateId = relocationId;
  stage.staging.primaryAuthorityKey = key;
  runtime.options.locationStore = () => store;
  runtime.commitTargetReservation = async () => current;
  runtime.clearTargetRelocationPublication = async () => {
    events.push('normalized');
    return { storeVersion: { value: 'normalized-v2' } };
  };
  runtime.targetReplyRelayCoordinator = (_mesh, _stage, authority) => ({
    expectedAuthorityStoreVersion: authority.storeVersion.value
  });
  const observed = [];
  runtime.relayTerminalReply = async (_mesh, _stage, coordinator) => {
    events.push('relay');
    observed.push(coordinator.expectedAuthorityStoreVersion);
  };
  stage.owner.normalize = async () => {
    await hidden.replayStart;
    await hidden.onReplayResult(packet, { index: 0, ok: true, response: 'reply' });
  };
  await finalize(runtime, stage);
  assert.deepEqual(observed, ['1:committed:activating:activated']);
  assert.ok(events.indexOf('handler') < events.indexOf('relay'));
  assert.ok(events.indexOf('handler') < events.indexOf('normalized'));
});

for (const primary of [false, true]) {
  for (const stored of [false, true]) {
    test(`Actor publication cleanup observes only successful CAS results (primary=${primary}, stored=${stored})`, async () => {
      const key = encodeAuthorityKey('actor', 'returning-actor');
      const observations = [];
      const current = {
        kind: 'snapshot',
        payload: new Uint8Array(),
        storeVersion: { value: 'before' },
        allocation: { objectKind: 'actor' }
      };
      const runtime = new ZLinkHostServiceRelocationRuntime({
        locationStore: () => ({
          async readAuthority() {
            return current;
          },
          async compareExchangeAuthority(actualKey, expected) {
            assert.equal(actualKey.value, key.value);
            assert.equal(expected.value, 'before');
            return {
              ...current,
              kind: stored ? 'stored' : 'conflict',
              storeVersion: { value: 'after' }
            };
          }
        }),
        observeActorAuthorityVersion: (actorId, version) => observations.push([actorId, version])
      });
      runtime.codec.read = () => ({ reference: {} });
      runtime.codec.clear = () => new Uint8Array();
      const envelope = { participants: [{ key: key.value, objectKind: 'actor' }] };
      const operation = primary
        ? runtime.clearTargetRelocationPublication(
            { offer: { prepare: { target: {} } }, staging: { envelope, primaryAuthorityKey: key } },
            current
          )
        : runtime.releaseParticipantAuthorities(envelope, 'different-primary');
      if (stored) await operation;
      else await assert.rejects(operation, /CAS failed|recovery pointer release failed/);
      assert.deepEqual(observations, stored ? [['returning-actor', 'after']] : []);
    });
  }
}

function committedTarget(host) {
  const key = encodeAuthorityKey('user_spot', 'retry-room');
  const owner = host?.locationOwner.currentRuntime.currentOwnerToken ?? {
    ownerId: 'target',
    leaseGeneration: 3n
  };
  const target = { ownerId: owner.ownerId, ownerLeaseGeneration: owner.leaseGeneration };
  const aggregateId = '11111111-1111-1111-1111-111111111111';
  let current = {
    ...target,
    kind: 'snapshot',
    allocation: { objectKind: 'user_spot' },
    objectGeneration: 2n,
    authorityOwnerGeneration: 9n,
    storeVersion: { value: 'first' },
    payload: Buffer.from('first'),
    relocation: { relocationId: aggregateId, phase: 'completed' }
  };
  const calls = [];
  const store = {
    async readAuthority() {
      calls.push('read');
      return current;
    },
    async compareExchangeAuthority(actual, version, mutation) {
      calls.push('write');
      assert.equal(actual.value, key.value);
      assert.equal(version.value, current.storeVersion.value);
      assert.deepEqual(mutation.payload, current.payload);
      assert.equal(mutation.relocation, null);
      current = {
        ...current,
        relocation: undefined,
        storeVersion: { value: 'released' }
      };
      return { ...current, kind: 'stored' };
    }
  };
  const runtime = host?.serviceRelocation ?? new ZLinkHostServiceRelocationRuntime({
    currentOwner: () => owner
  });
  runtime.options.locationStore = () => store;
  runtime.codec.read = () => undefined;
  const stage = {
    offer: { prepare: { target } },
    committedRows: new Map([[key.value, current]]),
    staging: {
      primaryAuthorityKey: key,
      envelope: {
        aggregateId,
        aggregateGeneration: 1n,
        participants: [{ key: key.value, objectKind: 'user_spot' }]
      }
    }
  };
  const start = () => runtime.clearTargetRelocationPublication(stage, current);
  return {
    runtime,
    store,
    calls,
    start,
    stage,
    key,
    get current() {
      return current;
    },
    replace(fields) {
      current = { ...current, ...fields };
    }
  };
}

const nextTurn = () => new Promise((resolve) => setImmediate(resolve));

test('renewal retries a failed member while another member is still writing', async () => {
  const { runtime, store, stage, key, current, start, calls } = committedTarget();
  const first = encodeAuthorityKey('user_spot', 'first');
  const slow = encodeAuthorityKey('user_spot', 'slow');
  for (const member of [first, slow]) {
    stage.committedRows.set(member.value, current);
    stage.staging.envelope.participants.push({ key: member.value, objectKind: 'user_spot' });
  }
  let resume;
  const blocked = new Promise((resolve) => {
    resume = resolve;
  });
  const attempts = [];
  let failOnce = true;
  store.normalizeCommittedParticipant = async (_fence, participant, _expected, signal) => {
    attempts.push(participant.value);
    if (participant.value === first.value && failOnce) {
      failOnce = false;
      throw new Error('CAS failed');
    }
    if (participant.value === slow.value) {
      await blocked;
      signal.throwIfAborted();
    }
    return false;
  };
  const completion = start();
  await nextTurn();
  runtime.retryCommittedCleanup();
  await nextTurn();
  assert.deepEqual(attempts, [key.value, first.value, slow.value, first.value]);
  assert.equal(stage.pendingCleanup.has(key.value), false);
  assert.equal(stage.pendingCleanup.has(first.value), false);
  assert.equal(stage.pendingCleanup.has(slow.value), true);
  assert.deepEqual(calls, []);
  resume();
  await completion;
  assert.equal(stage.pendingCleanup.size, 0);
  assert.deepEqual(calls, []);
});

test('a preserved owner releases only the remaining pointer using the latest payload', async () => {
  const fixture = committedTarget();
  const { runtime, store, calls } = fixture;
  runtime.retryCommittedCleanup();
  assert.deepEqual(calls, []);
  const write = store.compareExchangeAuthority;
  let attempts = 0;
  store.compareExchangeAuthority = async (...args) => {
    attempts++;
    if (attempts === 1) throw new Error('Authority write unavailable');
    if (attempts <= 11) return { kind: 'conflict' };
    return write(...args);
  };
  const completion = fixture.start();
  await nextTurn();
  assert.equal(attempts, 1);
  fixture.replace({ payload: Buffer.from('changed'), storeVersion: { value: 'second' } });
  for (let tick = 1; tick <= 11; tick++) {
    runtime.retryCommittedCleanup();
    runtime.retryCommittedCleanup();
    await nextTurn();
    assert.equal(attempts, tick + 1);
  }
  await completion;
  assert.equal(fixture.current.relocation, undefined);
  assert.deepEqual(fixture.current.payload, Buffer.from('changed'));
  const count = calls.length;
  runtime.retryCommittedCleanup();
  await nextTurn();
  assert.equal(calls.length, count);
});

for (const [field, value] of Object.entries({
  ownerId: 'successor',
  ownerLeaseGeneration: 4n,
  authorityOwnerGeneration: 10n,
  objectGeneration: 3n,
  relocation: { relocationId: '22222222-2222-2222-2222-222222222222', phase: 'completed' }
})) {
  test(`cleanup retires a replaced ${field} without a second write`, async () => {
    const fixture = committedTarget();
    let writes = 0;
    fixture.store.compareExchangeAuthority = async () => {
      writes++;
      return { kind: 'conflict' };
    };
    const completion = fixture.start();
    await nextTurn();
    fixture.replace({ [field]: value });
    fixture.runtime.retryCommittedCleanup();
    await completion;
    const count = fixture.calls.length;
    fixture.runtime.retryCommittedCleanup();
    await nextTurn();
    assert.equal(writes, 1);
    assert.equal(fixture.calls.length, count);
    assert.deepEqual(fixture.current[field], value);
  });
}

function dispatchWhilePending(fixture, events = []) {
  const { runtime, stage, key } = fixture;
  let opened = false;
  Object.assign(stage, {
    phase: 'ready',
    lane: Promise.resolve(),
    releaseActivation() {},
    releaseJoinAdmission() {},
    owner: {
      async normalize() {
        const hidden = stage.staging.hidden.get(key.value);
        await hidden.replayStart;
        for (const packet of hidden.replayPackets) packet.handle();
      },
      async publish() {},
      async openAdmission() {
        opened = true;
      }
    }
  });
  let resolveMessage;
  const messageHandled = new Promise((resolve) => {
    resolveMessage = resolve;
  });
  const message = {
    returnResponse: false,
    handle() {
      events.push('message');
      resolveMessage();
    }
  };
  stage.staging.hidden = new Map([[key.value, { actor: {}, replayPackets: [message] }]]);
  runtime.commitTargetReservation = async () => fixture.current;
  runtime.publishSessionRoutes = async () => {};
  runtime.finalizeActorJoinProfiles = async (_mesh, _stage, _authority, _signal, beforeCompletion) => {
    await beforeCompletion();
    await Promise.resolve();
    events.push('OnJoinCompleted');
  };
  const half = BigInt('0x1111111111111111');
  const stagingId = `${half}:${half}:1`;
  runtime.targetStages.set(stagingId, stage);
  const completion = runtime.beginTargetFinalize('mesh', stagingId, stage);
  return {
    completion,
    messageHandled,
    opened: () => opened,
    join: async () => {
      await runtime.awaitPreviousActorRelocation('actor');
      return runtime.options.locationStore().readAuthority(key);
    }
  };
}

test('one renewal timeout bounds a stalled Deferred Join cleanup', { timeout: 2000 }, async () => {
  const fixture = committedTarget();
  fixture.runtime.options.ownerLeaseRenewTimeoutMs = 25;
  const events = [];
  let resume;
  const blocked = new Promise((resolve) => {
    resume = resolve;
  });
  fixture.store.normalizeCommittedParticipant = async (_fence, _key, _expected, signal) => {
    events.push('marker');
    await blocked;
    signal.throwIfAborted();
    return true;
  };
  const flow = dispatchWhilePending(fixture, events);
  try {
    await Promise.race([flow.completion, flow.messageHandled]);
    assert.deepEqual(events, ['marker', 'OnJoinCompleted', 'message']);
  } finally {
    resume();
    delete fixture.store.normalizeCommittedParticipant;
    fixture.runtime.retryCommittedCleanup();
    await flow.completion;
  }
});

test('Deferred Join completes before the first message despite a failed marker write', async () => {
  const fixture = committedTarget();
  const events = [];
  fixture.store.normalizeCommittedParticipant = async () => {
    events.push('failed');
    throw new Error('marker unavailable');
  };
  const flow = dispatchWhilePending(fixture, events);
  await Promise.race([nextTurn(), flow.completion]);
  assert.equal(flow.opened(), true);
  assert.deepEqual(events, ['failed', 'OnJoinCompleted', 'message']);
  delete fixture.store.normalizeCommittedParticipant;
  fixture.runtime.retryCommittedCleanup();
  await flow.completion;
});

test('dispatch opens while a subsequent Join waits for the last participant', async () => {
  const fixture = committedTarget();
  const { store, runtime } = fixture;
  const write = store.compareExchangeAuthority;
  store.compareExchangeAuthority = async () => ({ kind: 'conflict' });
  const flow = dispatchWhilePending(fixture);
  await nextTurn();
  assert.equal(flow.opened(), true);
  let joined = false;
  const join = flow.join().then((row) => {
    assert.equal(row.relocation, undefined);
    joined = true;
  });
  await nextTurn();
  assert.equal(joined, false);
  store.compareExchangeAuthority = write;
  runtime.retryCommittedCleanup();
  await Promise.all([flow.completion, join]);
  assert.equal(joined, true);
});

test('pending inventory deletion permits the next Join and Host.Relocate', async () => {
  const fixture = committedTarget();
  const { store, runtime } = fixture;
  let deletion;
  store.deleteAggregateInventoryIfUnclaimed = async (_fence, signal) => {
    deletion = signal;
    await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
  };
  store.listAuthorities = async () => ({ items: [] });
  try {
    const flow = dispatchWhilePending(fixture);
    const join = flow.join();
    await nextTurn();
    assert.equal(deletion.aborted, false);
    assert.equal(await runtime.hasUnfinishedRelocation(), false);
    await flow.completion;
    assert.equal((await join).relocation, undefined);
    assert.equal(deletion.aborted, false);
  } finally {
    runtime.stopCommittedCleanup();
  }
  assert.equal(deletion.aborted, true);
});

for (const stop of ['lease expiry', 'drain', 'shutdown']) {
  test(`pending cleanup stops at ${stop}`, async (t) => {
    const { host } = await createFakeRelocationHost({
      nodeRid: 'target',
      spotNodes: {
        mesh: {
          objectRole: 'server',
          router: { bind: 'tcp://127.0.0.1:0', routingId: 'target' }
        }
      }
    });
    if (stop === 'lease expiry') t.after(() => host.stop());
    const location = host.locationOwner.currentRuntime;
    const fixture = committedTarget(host);
    fixture.store.compareExchangeAuthority = async () => {
      throw new Error('Authority write unavailable');
    };
    const flow = dispatchWhilePending(fixture);
    await nextTurn();
    assert.equal(flow.opened(), true);
    const join = assert.rejects(flow.join(), (error) => {
      const expected = stop === 'lease expiry'
        ? ZLinkFrameworkErrorKind.Unavailable
        : ZLinkFrameworkErrorKind.ShuttingDown;
      assert.equal(error.kind, expected);
      return true;
    });
    await nextTurn();
    const reads = fixture.calls.length;
    if (stop === 'lease expiry') {
      const { ownerLeaseStore } = host.locationOwner.currentStores;
      t.mock.method(ownerLeaseStore, 'renewOwnerLease', async () => ({ kind: 'stale' }));
      t.mock.method(ownerLeaseStore, 'claimOwnerLease', async () => ({
        kind: 'generationExhausted'
      }));
      assert.equal(await location.renewOwnerLeaseOnce(), false);
      assert.equal(location.ownerLeaseUsable, false);
    }
    if (stop === 'drain') await host.stop();
    if (stop === 'shutdown') await host.shutdown();
    await nextTurn();
    assert.equal(fixture.runtime.targetStages.size, 0);
    await Promise.all([flow.completion, join]);
    assert.equal(fixture.calls.length, reads);
    assert.equal(fixture.current.relocation.phase, 'completed');
  });
}
