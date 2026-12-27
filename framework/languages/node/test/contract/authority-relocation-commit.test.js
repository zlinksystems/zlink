const assert = require('node:assert/strict');
const test = require('node:test');
const {
  decodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const {
  ZLinkHostServiceRelocationRuntime,
  ZLinkInMemoryAuthorityStore,
  ZLinkInMemoryProviderLocationStore,
  ZLinkFrameworkRuntimeState,
  ZLinkLocationStoreRepository,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus
} = require('../../packages/framework/dist/internal');
const {
  PROVIDER_STORAGE_NAMESPACE_PREFIX,
  storeKey
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const {
  aggregateDescriptor,
  aggregateRequest,
  createReadyUserSpot
} = require('./helpers/location-aggregate-fixture');
const {
  decodeServiceReadySpotAuthority,
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');

async function prepareRelocation(store, sourceOwner, targetOwner, requestCount = 2) {
  const source = {
    meshName: 'play',
    nodeRid: 'source-node',
    nodeLifecycleGeneration: 1n,
    owner: sourceOwner
  };
  const target = {
    meshName: source.meshName,
    nodeRid: 'target-node',
    nodeLifecycleGeneration: 2n,
    owner: targetOwner
  };
  if (!(store instanceof ZLinkInMemoryAuthorityStore)) {
    for (const node of [source, target]) {
      const result = await store.updateMeshNode(
        aggregateDescriptor(node, 2),
        ZLinkLocationWriteIntent.NewClaim
      );
      assert.equal(result.status, ZLinkLocationWriteStatus.Stored);
    }
  }
  const spotIds = ['alpha', 'beta'];
  const snapshots = [];
  for (const id of spotIds) snapshots.push(await createReadyUserSpot(store, id, source));
  const id = { value: 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa' };
  const request = aggregateRequest(id, 1n, snapshots, target, spotIds);
  request.representativeAuthorityKey = request.participants[0].authorityKey;
  const nodeFence = (node) => ({
    nodeRid: Buffer.from(node.nodeRid).toString('hex'),
    nodeGeneration: node.nodeLifecycleGeneration,
    ownerId: node.owner.ownerId,
    ownerLeaseGeneration: node.owner.leaseGeneration
  });
  for (const participant of request.participants) {
    participant.relocation = {
      relocationId: id.value,
      phase: 'prepared',
      source: nodeFence(source),
      target: { ...nodeFence(target), attemptGeneration: 3n },
      coordinator: { ...nodeFence(source), expectedStoreVersion: snapshots[0].storeVersion.value },
      sourceInventorySha256: 'ab'.repeat(32),
      applicationVersion: 1n
    };
  }
  const prepared = await store.prepareAggregate(request);
  assert.equal(prepared.kind, 'prepared');
  const [first] = request.participants;
  const before = await store.readAuthority(first.authorityKey);
  assert.equal(before.ownerId, sourceOwner.ownerId);
  assert.equal(before.relocation.phase, 'prepared');
  return {
    request,
    store,
    representativeAuthorityKey: request.representativeAuthorityKey,
    participants: request.participants,
    targetOwner,
    target,
    targetDescriptor: request.targetDescriptor,
    targetDescriptorLifecycleGeneration: request.targetDescriptorLifecycleGeneration,
    fence: {
      ...prepared.fence,
      capturedRequests: Array.from({ length: requestCount }, (_, index) => ({
        relocationId: id.value,
        objectKey: request.participants[index % request.participants.length].authorityKey.value,
        source: {
          ownerId: 'requester',
          leaseGeneration: '8',
          nodeRid: '41',
          nodeGeneration: '11'
        },
        operationId: (index + 1).toString(16).padStart(32, '0'),
        replyRouteId: String(index + 1)
      }))
    }
  };
}

for (const [name, makeStore] of [
  [
    'InMemory',
    () => new ZLinkInMemoryAuthorityStore({ isOwnerLive: () => true, isTargetLive: () => true })
  ],
  ['Provider', (provider) => new ZLinkLocationStoreRepository(provider)]
]) {
  for (const settlement of ['commitAggregate', 'abortAggregate'])
    test(`${name} marks every member only until ${settlement}`, async () => {
      const store = makeStore(new ZLinkInMemoryProviderLocationStore());
      const owner = async (ownerId, leaseGeneration) =>
        store instanceof ZLinkInMemoryAuthorityStore
          ? { ownerId, leaseGeneration }
          : (await store.claimOwnerLease(ownerId, 60_000)).token;
      const { request, fence, representativeAuthorityKey } = await prepareRelocation(
        store,
        await owner('source-owner', 1n),
        await owner('target-owner', 2n)
      );
      const markers = async () => {
        const read = [];
        for (const { authorityKey } of request.participants)
          read.push((await store.readAuthority(authorityKey)).aggregateMarker);
        const listed = (await store.listAuthorities('zla1:s:', undefined, 10)).items;
        return [...read, ...listed.map(({ snapshot }) => snapshot.aggregateMarker)];
      };
      const marker = {
        aggregateId: request.aggregateId.value,
        aggregateGeneration: request.aggregateGeneration
      };
      assert.deepEqual(await markers(), Array(4).fill(marker));
      await store[settlement](
        fence,
        undefined,
        request.participants[0].relocation.target.attemptGeneration,
        representativeAuthorityKey
      );
      assert.deepEqual(await markers(), Array(4).fill(undefined));
    });

  test(`${name} aggregate representative attempt replacement fences the previous commit`, async () => {
    const provider = name === 'Provider' ? new ZLinkInMemoryProviderLocationStore() : undefined;
    const store = makeStore(provider);
    const source =
      store instanceof ZLinkInMemoryAuthorityStore
        ? { ownerId: 'source-owner', leaseGeneration: 1n }
        : (await store.claimOwnerLease('source-owner', 60_000)).token;
    const target =
      store instanceof ZLinkInMemoryAuthorityStore
        ? { ownerId: 'target-owner', leaseGeneration: 2n }
        : (await store.claimOwnerLease('target-owner', 60_000)).token;
    const initial = await prepareRelocation(store, source, target);
    const first = initial.request.participants[0];
    const representativeParticipant = initial.request.participants.find(
      ({ authorityKey }) => authorityKey.value === initial.representativeAuthorityKey.value
    );
    const aggregateStoreKey = storeKey(
      `${PROVIDER_STORAGE_NAMESPACE_PREFIX}aggregate:${initial.request.aggregateId.value}:${initial.request.aggregateGeneration}`
    );
    const inventoryPrefix = `${PROVIDER_STORAGE_NAMESPACE_PREFIX}aggregate-inventory:${initial.request.aggregateId.value}:${initial.request.aggregateGeneration}:`;
    const aggregateReadBefore = provider && (await provider.read(aggregateStoreKey));
    const aggregateBytesBefore =
      aggregateReadBefore?.kind === 'found'
        ? Buffer.from(aggregateReadBefore.value.bytes)
        : undefined;
    const inventoryBefore =
      provider &&
      (await provider.scan({ prefix: inventoryPrefix, limit: 100 })).value.items.map(
        ({ key, value }) => [key.value, Buffer.from(value.bytes)]
      );
    const nextRequest = {
      ...initial.request,
      participants: initial.request.participants.map((participant) => ({
        ...participant,
        relocation: {
          ...participant.relocation,
          target: { ...participant.relocation.target, attemptGeneration: 4n }
        }
      }))
    };
    const replaced = await store.prepareAggregate(nextRequest);
    assert.equal(replaced.kind, 'alreadyPrepared');
    if (provider) {
      const aggregateReadAfter = await provider.read(aggregateStoreKey);
      const aggregateBytesAfter =
        aggregateReadAfter.kind === 'found'
          ? Buffer.from(aggregateReadAfter.value.bytes)
          : undefined;
      const inventoryAfter = (
        await provider.scan({ prefix: inventoryPrefix, limit: 100 })
      ).value.items.map(({ key, value }) => [key.value, Buffer.from(value.bytes)]);
      assert.deepEqual(aggregateBytesAfter, aggregateBytesBefore);
      assert.deepEqual(inventoryAfter, inventoryBefore);
    }
    const representative = await store.readAuthority(representativeParticipant.authorityKey);
    assert.equal(representative.relocation.target.attemptGeneration, 4n);
    const unchangedParticipant = await store.readAuthority(
      initial.request.participants.find(
        ({ authorityKey }) => authorityKey.value !== initial.representativeAuthorityKey.value
      ).authorityKey
    );
    assert.equal(unchangedParticipant.relocation.target.attemptGeneration, 3n);
    const representativeIndex = initial.request.participants.findIndex(
      ({ authorityKey }) => authorityKey.value === initial.representativeAuthorityKey.value
    );
    initial.participants[representativeIndex].relocation =
      nextRequest.participants[representativeIndex].relocation;
    const differentTarget = await store.prepareAggregate({
      ...nextRequest,
      targetDescriptor: { ...nextRequest.targetDescriptor, rid: 'other-target' }
    });
    assert.equal(differentTarget.kind, 'conflict');

    assert.equal(
      (
        await store.commitAggregate(
          replaced.fence,
          undefined,
          undefined,
          initial.representativeAuthorityKey
        )
      ).kind,
      'stale'
    );
    const oldCommit = await store.commitAggregate(
      replaced.fence,
      undefined,
      3n,
      initial.representativeAuthorityKey
    );
    assert.equal(oldCommit.kind, 'stale');
    assert.equal(
      (
        await store.commitAggregate(
          replaced.fence,
          undefined,
          4n,
          initial.representativeAuthorityKey
        )
      ).kind,
      'committed'
    );
    assert.equal(
      (
        await store.commitAggregate(
          replaced.fence,
          undefined,
          4n,
          initial.representativeAuthorityKey
        )
      ).kind,
      'alreadyCommitted'
    );
    await assertCommittedParticipants(store, initial);
  });
}

function assertCommitted(authority, participant, prepared) {
  const sourcePayload = decodeServiceReadySpotAuthority(participant.authorityPayload);
  const expectedPayload = encodeServiceUserSpotAuthorityPayload({
    ...sourcePayload,
    ownerId: prepared.targetOwner.ownerId,
    ownerLeaseGeneration: prepared.targetOwner.leaseGeneration,
    ownerMeshName: prepared.targetDescriptor.meshName,
    ownerNodeRid: prepared.targetDescriptor.rid,
    ownerNodeGeneration: prepared.targetDescriptorLifecycleGeneration
  });
  assert.equal(authority.ownerId, prepared.targetOwner.ownerId);
  assert.equal(authority.ownerLeaseGeneration, prepared.targetOwner.leaseGeneration);
  assert.equal(authority.relocation.phase, 'committed');
  assert.deepEqual(authority.relocation, {
    ...participant.relocation,
    phase: 'committed'
  });
  assert.deepEqual(Buffer.from(authority.payload), expectedPayload);
}

async function assertCommittedParticipants(store, prepared) {
  for (const participant of prepared.participants) {
    assertCommitted(await store.readAuthority(participant.authorityKey), participant, prepared);
  }
}

test('in-memory relocation publishes the new owner and committed record together', async () => {
  const store = new ZLinkInMemoryAuthorityStore({
    isOwnerLive: () => true,
    isTargetLive: () => true
  });
  const prepared = await prepareRelocation(
    store,
    { ownerId: 'source-owner', leaseGeneration: 1n },
    { ownerId: 'target-owner', leaseGeneration: 2n }
  );
  assert.equal(
    (
      await store.commitAggregate(
        prepared.fence,
        undefined,
        3n,
        prepared.representativeAuthorityKey
      )
    ).kind,
    'committed'
  );
  await assertCommittedParticipants(store, prepared);
});

test('in-memory relocation commit allows target liveness to end after prepare', async () => {
  let targetLive = true;
  const store = new ZLinkInMemoryAuthorityStore({
    isOwnerLive: () => true,
    isTargetLive: () => targetLive
  });
  const prepared = await prepareRelocation(
    store,
    { ownerId: 'source-owner', leaseGeneration: 1n },
    { ownerId: 'target-owner', leaseGeneration: 2n }
  );

  targetLive = false;

  assert.equal(
    (
      await store.commitAggregate(
        prepared.fence,
        undefined,
        3n,
        prepared.representativeAuthorityKey
      )
    ).kind,
    'committed'
  );
  await assertCommittedParticipants(store, prepared);
});

test('in-memory relocation commit allows the target descriptor generation to change after prepare', async () => {
  let targetGeneration = 2n;
  const store = new ZLinkInMemoryAuthorityStore({
    isOwnerLive: () => true,
    isTargetLive: (_descriptor, generation) => generation === 1n || generation === targetGeneration
  });
  const prepared = await prepareRelocation(
    store,
    { ownerId: 'source-owner', leaseGeneration: 1n },
    { ownerId: 'target-owner', leaseGeneration: 2n }
  );

  targetGeneration += 1n;

  assert.equal(
    (
      await store.commitAggregate(
        prepared.fence,
        undefined,
        3n,
        prepared.representativeAuthorityKey
      )
    ).kind,
    'committed'
  );
  await assertCommittedParticipants(store, prepared);
});

test('provider relocation commit allows target liveness to end after prepare', async () => {
  const store = new ZLinkLocationStoreRepository(new ZLinkInMemoryProviderLocationStore());
  const source = await store.claimOwnerLease('source-owner', 60_000);
  const target = await store.claimOwnerLease('target-owner', 60_000);
  const prepared = await prepareRelocation(store, source.token, target.token);
  const descriptor = aggregateDescriptor(prepared.target, 2);

  const stopped = await store.updateMeshNode(
    {
      ...descriptor,
      descriptorRevision: descriptor.descriptorRevision + 1n,
      state: ZLinkFrameworkRuntimeState.Stopped
    },
    ZLinkLocationWriteIntent.Renew
  );
  assert.equal(stopped.status, ZLinkLocationWriteStatus.Stored);

  assert.equal(
    (
      await store.commitAggregate(
        prepared.fence,
        undefined,
        3n,
        prepared.representativeAuthorityKey
      )
    ).kind,
    'committed'
  );
  await assertCommittedParticipants(store, prepared);
});

test('provider relocation commit allows the target descriptor generation to change after prepare', async () => {
  const store = new ZLinkLocationStoreRepository(new ZLinkInMemoryProviderLocationStore());
  const source = await store.claimOwnerLease('source-owner', 60_000);
  const target = await store.claimOwnerLease('target-owner', 60_000);
  const prepared = await prepareRelocation(store, source.token, target.token);
  const targetKey = { meshName: prepared.target.meshName, rid: prepared.target.nodeRid };
  assert.equal(
    await store.removeMeshNode(targetKey, prepared.target.owner),
    ZLinkLocationWriteStatus.Stored
  );
  const replacementTarget = { ...prepared.target, nodeLifecycleGeneration: 3n };
  assert.equal(
    (
      await store.updateMeshNode(
        aggregateDescriptor(replacementTarget, 2),
        ZLinkLocationWriteIntent.NewClaim
      )
    ).status,
    ZLinkLocationWriteStatus.Stored
  );

  assert.equal(
    (
      await store.commitAggregate(
        prepared.fence,
        undefined,
        3n,
        prepared.representativeAuthorityKey
      )
    ).kind,
    'committed'
  );
  await assertCommittedParticipants(store, prepared);
});

for (const state of ['missing', 'replaced']) {
  test(`repository cleanup retires a ${state} participant before renewal`, async () => {
    const provider = new ZLinkInMemoryProviderLocationStore();
    const store = new ZLinkLocationStoreRepository(provider);
    const source = await store.claimOwnerLease('source-owner', 60_000);
    const target = await store.claimOwnerLease('target-owner', 60_000);
    const prepared = await prepareRelocation(store, source.token, target.token);
    const key = prepared.representativeAuthorityKey;
    const committed = await store.commitAggregate(prepared.fence, undefined, 3n, key, true);
    assert.equal(committed.kind, 'committed');
    const row = await store.readAuthority(key);
    if (state === 'missing') {
      const rowKey = storeKey(`authority\0spot\0${decodeAuthorityKey(key).globalId}`);
      const result = await provider.write({
        conditions: [],
        mutations: [{ kind: 'delete', key: rowKey }]
      });
      assert.equal(result.kind, 'applied');
    }
    const expected = state === 'missing' ? row : { ...row, ownerId: 'previous-owner' };
    assert.equal(await store.normalizeCommittedParticipant(prepared.fence, key, expected), false);
    const runtime = new ZLinkHostServiceRelocationRuntime({
      locationStore: () => store,
      currentOwner: () => target.token
    });
    const stage = {
      offer: { prepare: { target: prepared.participants[0].relocation.target } },
      committedRows: new Map([[key.value, expected]]),
      staging: {
        primaryAuthorityKey: key,
        envelope: {
          aggregateId: prepared.fence.aggregateId.value,
          aggregateGeneration: prepared.fence.aggregateGeneration,
          participants: [{ key: key.value, objectKind: 'user_spot' }]
        }
      }
    };
    await runtime.clearTargetRelocationPublication(stage, row);
    assert.equal(stage.pendingCleanup.size, 0);
    assert.equal(stage.committedRows.size, 0);
  });
}

test('committed markers retry independently and do not replace a later payload', async () => {
  const provider = new ZLinkInMemoryProviderLocationStore();
  const store = new ZLinkLocationStoreRepository(provider);
  const source = await store.claimOwnerLease('source-owner', 60_000);
  const target = await store.claimOwnerLease('target-owner', 60_000);
  const prepared = await prepareRelocation(store, source.token, target.token);
  const [first, second] = prepared.participants;
  const write = provider.write.bind(provider);
  const committed = await store.commitAggregate(
    prepared.fence,
    undefined,
    3n,
    prepared.representativeAuthorityKey,
    true
  );
  assert.equal(committed.kind, 'committed');
  assertCommitted(await store.readAuthority(second.authorityKey), second, prepared);
  const expected = await store.readAuthority(first.authorityKey);
  assertCommitted(expected, first, prepared);
  const rowKey = `authority\0spot\0${decodeAuthorityKey(first.authorityKey).globalId}`;
  let attempts = 0;
  const countRemoval = async (batch, signal) => {
    const markerRemoval = batch.mutations.some(
      (mutation) =>
        mutation.kind === 'put' &&
        mutation.key.value === rowKey &&
        JSON.parse(Buffer.from(mutation.bytes).toString('utf8')).aggregate?.aggregateId === undefined
    );
    if (markerRemoval) {
      attempts++;
      if (attempts <= 10) return { kind: 'conflict', storeNow: new Date() };
    }
    return write(batch, signal);
  };
  provider.write = countRemoval;
  const retry = () =>
    store.normalizeCommittedParticipant(prepared.fence, first.authorityKey, expected);
  assert.equal(
    await store.normalizeCommittedParticipant(
      { ...prepared.fence, aggregateGeneration: prepared.fence.aggregateGeneration + 1n },
      first.authorityKey,
      expected
    ),
    false
  );
  assert.equal(attempts, 0);
  for (let tick = 0; tick < 10; tick++) {
    await assert.rejects(retry(), /CAS failed/);
    assert.equal(attempts, tick + 1);
  }
  assert.equal(await retry(), true);
  assert.equal(attempts, 11);
  // The application payload update is a separate authority write.
  provider.write = write;
  const current = await store.readAuthority(first.authorityKey);
  const payload = encodeServiceUserSpotAuthorityPayload({
    ...decodeServiceReadySpotAuthority(current.payload),
    stableType: 'updated-lobby'
  });
  const changed = await store.compareExchangeAuthority(first.authorityKey, current.storeVersion, {
    kind: 'put',
    generationTransition: 'preserve',
    relocation: current.relocation,
    payload
  });
  assert.equal(changed.kind, 'stored');
  provider.write = countRemoval;
  assert.equal(await retry(), true);
  assert.equal(attempts, 11);
  const latest = await store.readAuthority(first.authorityKey);
  assert.deepEqual(Buffer.from(latest.payload), payload);
  assert.equal(latest.storeVersion.value, changed.storeVersion.value);
});

test('provider relocation publishes the committed record before materialization', async () => {
  const provider = new ZLinkInMemoryProviderLocationStore();
  const write = provider.write.bind(provider);
  const store = new ZLinkLocationStoreRepository(provider);
  const source = await store.claimOwnerLease('source-owner', 60_000);
  const target = await store.claimOwnerLease('target-owner', 60_000);
  const prepared = await prepareRelocation(store, source.token, target.token);
  const read = provider.read.bind(provider);
  let pauseReader;
  let resumeReader;
  const paused = new Promise((resolve) => {
    pauseReader = resolve;
  });
  const published = new Promise((resolve) => {
    resumeReader = resolve;
  });
  provider.read = async (key, signal) => {
    if (key.value.startsWith('zlink:v11:aggregate:')) {
      provider.read = read;
      pauseReader();
      await published;
    }
    return read(key, signal);
  };
  const overlapping = store.readAuthority(prepared.participants[0].authorityKey);
  await paused;
  const atPublish = [];
  provider.write = async (request, signal) => {
    const result = await write(request, signal);
    if (
      result.kind === 'applied' &&
      request.mutations.some(
        (mutation) =>
          mutation.kind === 'put' &&
          mutation.key.value.startsWith('zlink:v11:aggregate:') &&
          JSON.parse(Buffer.from(mutation.bytes)).state === 'committed'
      )
    ) {
      resumeReader();
      for (const participant of prepared.participants) {
        atPublish.push(await store.readAuthority(participant.authorityKey));
      }
    }
    return result;
  };
  assert.equal(
    (
      await store.commitAggregate(
        prepared.fence,
        undefined,
        3n,
        prepared.representativeAuthorityKey
      )
    ).kind,
    'committed'
  );
  assert.equal(atPublish.length, prepared.participants.length);
  for (const [index, participant] of prepared.participants.entries()) {
    assertCommitted(atPublish[index], participant, prepared);
  }
  const overlappingSnapshot = await overlapping;
  // A committed aggregate projects its prepared participant as committed.
  assert.equal(overlappingSnapshot.ownerId, target.token.ownerId);
  assert.equal(overlappingSnapshot.ownerLeaseGeneration, target.token.leaseGeneration);
  assert.equal(overlappingSnapshot.authorityOwnerGeneration, atPublish[0].authorityOwnerGeneration);
  assert.deepEqual(overlappingSnapshot.payload, atPublish[0].payload);
  assert.equal(overlappingSnapshot.relocation.phase, 'committed');
  assert.equal(overlappingSnapshot.relocation.completion, undefined);
  assert.equal(
    (
      await store.commitAggregate(
        { ...prepared.fence, capturedRequests: [] },
        undefined,
        3n,
        prepared.representativeAuthorityKey
      )
    ).kind,
    'alreadyCommitted'
  );
  await assertCommittedParticipants(store, prepared);
});

for (const count of [0, 1, 9]) {
  test(`target commit writes ${count} accepted reply rows in the owner batch`, async () => {
    const provider = new ZLinkInMemoryProviderLocationStore();
    const store = new ZLinkLocationStoreRepository(provider);
    const source = await store.claimOwnerLease('source-owner', 60_000);
    const target = await store.claimOwnerLease('target-owner', 60_000);
    const prepared = await prepareRelocation(store, source.token, target.token, count);
    const relocationId = prepared.fence.aggregateId.value;
    const prefix = `$zlink/relocation-reply/${relocationId}/`;
    const original = provider.write.bind(provider);
    let committedBatches = 0;
    provider.write = async (batch, signal) => {
      if (
        batch.mutations.some(
          ({ key, bytes }) =>
            key.value.startsWith('zlink:v11:aggregate:') &&
            JSON.parse(Buffer.from(bytes)).state === 'committed'
        )
      ) {
        committedBatches++;
        const rows = batch.mutations.filter(({ key }) => key.value.startsWith(prefix));
        assert.equal(rows.length, count);
        rows.forEach(({ key, bytes, retentionMs }, index) => {
          assert.ok(
            batch.conditions.some((c) => c.kind === 'missing' && c.key.value === key.value)
          );
          assert.equal(retentionMs, 86_400_000);
          assert.deepEqual(JSON.parse(Buffer.from(bytes)), {
            ...prepared.fence.capturedRequests[index],
            formatVersion: '1',
            state: 'accepted',
            writer: {
              ownerId: target.token.ownerId,
              leaseGeneration: target.token.leaseGeneration.toString()
            }
          });
        });
      }
      return original(batch, signal);
    };
    assert.equal((await provider.scan({ prefix, limit: 100 })).value.items.length, 0);
    assert.equal(
      (
        await store.commitAggregate(
          prepared.fence,
          undefined,
          3n,
          prepared.representativeAuthorityKey
        )
      ).kind,
      'committed'
    );
    assert.equal(committedBatches, 1);
    assert.equal((await provider.scan({ prefix, limit: 100 })).value.items.length, count);
    await assertCommittedParticipants(store, prepared);
    assert.equal(
      (
        await store.commitAggregate(
          { ...prepared.fence, capturedRequests: [] },
          undefined,
          3n,
          prepared.representativeAuthorityKey
        )
      ).kind,
      'alreadyCommitted'
    );
    assert.equal((await provider.scan({ prefix, limit: 100 })).value.items.length, count);
  });
}

for (const bound of ['keys', 'bytes']) {
  test(`reply rows that exceed the commit batch ${bound} leave owner and rows unchanged`, async () => {
    const provider = new ZLinkInMemoryProviderLocationStore();
    const store = new ZLinkLocationStoreRepository(provider);
    const source = await store.claimOwnerLease('source-owner', 60_000);
    const target = await store.claimOwnerLease('target-owner', 60_000);
    const prepared = await prepareRelocation(
      store,
      source.token,
      target.token,
      bound === 'keys' ? 2048 : 1700
    );
    if (bound === 'bytes') {
      for (const request of prepared.fence.capturedRequests) {
        request.source.ownerId = 'A'.repeat(250);
        request.source.nodeRid = '43'.repeat(250);
      }
    }
    const prefix = `$zlink/relocation-reply/${prepared.fence.aggregateId.value}/`;
    await assert.rejects(
      store.commitAggregate(prepared.fence, undefined, 3n, prepared.representativeAuthorityKey),
      (error) => {
        assert.match(error.message, /Location Store batch limits/);
        assert.match(error.cause.message, bound === 'keys' ? /2,048/ : /4 MiB/);
        return true;
      }
    );
    assert.equal((await provider.scan({ prefix, limit: 100 })).value.items.length, 0);
    for (const participant of prepared.participants) {
      const authority = await store.readAuthority(participant.authorityKey);
      assert.equal(authority.ownerId, source.token.ownerId);
      assert.equal(authority.relocation.phase, 'prepared');
    }
    assert.equal((await store.abortAggregate(prepared.fence)).kind, 'aborted');
  });
}

test('Redis exposes committed reply rows to a second repository and versions the terminal CAS', async (t) => {
  const { randomUUID } = require('node:crypto');
  const { connectTestRedis, testRedisUrl } = require('./helpers/test-redis');
  const { ZLinkRedisLocationStore } = require('../../packages/framework-locations-redis/dist');
  const client = await connectTestRedis(t);
  if (client === undefined) return;
  const keyPrefix = `relocation-reply-contract-${randomUUID()}`;
  const firstProvider = new ZLinkRedisLocationStore({ url: testRedisUrl, keyPrefix });
  const secondProvider = new ZLinkRedisLocationStore({ url: testRedisUrl, keyPrefix });
  try {
    const first = new ZLinkLocationStoreRepository(firstProvider);
    const second = new ZLinkLocationStoreRepository(secondProvider);
    const source = await first.claimOwnerLease('source-owner', 60_000);
    const writer = (await first.claimOwnerLease('target-owner', 60_000)).token;
    const prepared = await prepareRelocation(first, source.token, writer, 1);
    const [identity] = prepared.fence.capturedRequests;
    const row = async () => {
      const values = [];
      for await (const value of second.relocationReplies.scan(identity.relocationId)) {
        values.push(value);
      }
      assert.ok(values.length <= 1);
      return values[0];
    };
    assert.equal(await row(), undefined);
    assert.equal(
      (
        await first.commitAggregate(
          prepared.fence,
          undefined,
          3n,
          prepared.representativeAuthorityKey
        )
      ).kind,
      'committed'
    );
    assert.equal((await row()).state, 'accepted');
    const result = await second.relocationReplies.complete(identity, writer, 'YW5zd2Vy', () =>
      assert.fail()
    );
    assert.equal((await row()).reply, result.reply);
    await first.relocationReplies.acknowledge(identity, writer, 'alreadyTerminal');
    assert.deepEqual(await row(), { ...result, state: 'alreadyTerminal' });
  } finally {
    await firstProvider.dispose();
    await secondProvider.dispose();
    for await (const keys of client.scanIterator({ MATCH: `${keyPrefix}:*` })) {
      if (keys.length > 0) await client.del(keys);
    }
    await client.quit();
  }
});
