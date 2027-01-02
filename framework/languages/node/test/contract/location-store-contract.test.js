const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const { test } = require('node:test');
const { goldenPath } = require('../../scripts/wire-paths');
const {
  aggregateDescriptor,
  actorAuthorityPayload,
  userSpotAuthorityPayload,
  aggregateRequest,
  createReadyUserSpot,
  userSpotCapacity
} = require('./helpers/location-aggregate-fixture');
const framework = require('../../packages/framework/dist');
const frameworkInternal = require('../../packages/framework/dist/internal');
const {
  decodeAuthorityKey,
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  decodeServiceReadySpotAuthority,
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
function authorityPreimage(authorityKey) {
  const decoded = decodeAuthorityKey(authorityKey);
  return `authority\0${decoded.kind === 'actor' ? 'actor' : 'spot'}\0${decoded.globalId}`;
}

async function verifyValueCondition(store, advanceClock) {
  const subject = key('value-condition/subject');
  const marker = key('value-condition/marker');
  const bytes = Buffer.from([0, 255, 17]);
  const condition = { kind: 'value', key: subject, expected: bytes };
  const batch = () =>
    store.write({
      conditions: [condition, { kind: 'missing', key: marker }],
      mutations: [{ kind: 'put', key: marker, bytes: Buffer.from('applied') }]
    });
  const put = (value, retentionMs) =>
    store.write({
      conditions: [],
      mutations: [{ kind: 'put', key: subject, bytes: value, retentionMs }]
    });
  const absentMarker = async () => assert.equal((await store.read(marker)).kind, 'missing');

  const first = await put(bytes, 60_000);
  const renewed = await put(bytes, 120_000);
  assert.equal(first.kind, 'applied');
  assert.equal(renewed.kind, 'applied');
  assert.notEqual(first.putVersions[0].version.value, renewed.putVersions[0].version.value);
  assert.equal((await batch()).kind, 'applied');
  await store.write({ conditions: [], mutations: [{ kind: 'delete', key: marker }] });

  await put(Buffer.from([0, 255, 18]));
  assert.equal((await batch()).kind, 'conflict');
  await absentMarker();
  await store.write({ conditions: [], mutations: [{ kind: 'delete', key: subject }] });
  assert.equal((await batch()).kind, 'conflict');
  await absentMarker();

  await put(bytes, advanceClock === undefined ? 1 : 10);
  if (advanceClock === undefined) {
    let expired = false;
    for (let attempt = 0; attempt < 1_000; attempt += 1) {
      if ((await store.read(subject)).kind === 'missing') {
        expired = true;
        break;
      }
    }
    assert.equal(expired, true);
  } else {
    advanceClock(11);
  }
  assert.equal((await batch()).kind, 'conflict');
  await absentMarker();
}

function testLocationRepository(
  store,
  monotonicNowMs = () => performance.now(),
  ownerLeaseFencingMarginMs = 0
) {
  return new frameworkInternal.ZLinkLocationStoreRepository(
    store,
    () => new Date(),
    undefined,
    monotonicNowMs,
    ownerLeaseFencingMarginMs
  );
}

function aggregateCommitterPlan(aggregateId, snapshot, spotId, target) {
  const key = encodeAuthorityKey('user_spot', spotId);
  return {
    envelope: {
      aggregateId,
      aggregateGeneration: 1n,
      participants: [
        {
          key: key.value,
          objectKind: 'user_spot',
          stableType: 'lobby',
          objectGeneration: snapshot.objectGeneration,
          authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
          applicationState: Buffer.alloc(0),
          boundSessionState: Buffer.alloc(0),
          queuedMessages: [],
          timers: []
        }
      ],
      memberships: []
    },
    participants: [
      {
        key,
        expected: snapshot,
        ownerTransition: 'newOwner',
        authorityPayload: encodeServiceUserSpotAuthorityPayload({
          state: 'ready',
          stableType: 'lobby',
          spotId,
          ownerId: snapshot.ownerId,
          ownerLeaseGeneration: snapshot.ownerLeaseGeneration,
          ownerMeshName: snapshot.allocation.descriptor.meshName,
          ownerNodeRid: snapshot.allocation.descriptor.rid,
          ownerNodeGeneration: snapshot.allocation.descriptorLifecycleGeneration
        }),
        membershipMutation: Buffer.from('[]')
      }
    ],
    targetDescriptor: { meshName: target.meshName, rid: target.nodeRid },
    targetDescriptorLifecycleGeneration: target.nodeLifecycleGeneration,
    capacity: userSpotCapacity(1),
    targetOwner: target.owner
  };
}

function key(value) {
  return { value };
}

test('repository writes the golden canonical authority allocation envelope', async () => {
  const golden = JSON.parse(fs.readFileSync(goldenPath('store-record-v1.json'), 'utf8'));
  const vector = golden.valueVectors.genericOpaqueRecord.find(
    (item) => item.name === 'authority-actor-normal'
  );
  assert.ok(vector);
  const store = frameworkInternal.createEmptyInMemoryLocationStoreForTesting();
  const repository = testLocationRepository(store);
  const owner = await repository.claimOwnerLease('owner-a', 60_000);
  assert.equal(owner.kind, 'claimed');
  if (owner.kind !== 'claimed') throw new Error('owner lease claim failed');
  const routingId = {
    toHex: () => vector.decoded.allocation.descriptor.routingIdHex,
    toString: () => vector.decoded.allocation.descriptor.routingIdHex
  };
  const target = {
    meshName: vector.decoded.allocation.descriptor.meshName,
    nodeRid: routingId,
    nodeLifecycleGeneration: 1n,
    owner: owner.token
  };
  const descriptor = aggregateDescriptor(target, 0);
  descriptor.populationCapacity.actors.limit = vector.decoded.allocation.capacity.actors;
  descriptor.objectCapabilities = [
    {
      objectKind: 'actor',
      stableType: vector.decoded.allocation.stableType,
      policy: 'snapshot',
      hasSnapshotAdapter: true,
      limit: vector.decoded.allocation.capacity.actors
    }
  ];
  assert.equal(
    (
      await repository.updateMeshNode(
        descriptor,
        frameworkInternal.ZLinkLocationWriteIntent.NewClaim
      )
    ).status,
    frameworkInternal.ZLinkLocationWriteStatus.Stored
  );
  const objectCounter = golden.counterVectors.vectors.find(
    (item) => item.logicalKey === 'zlink:v11:object-counter'
  );
  const authorityOwnerCounter = golden.counterVectors.vectors.find(
    (item) => item.logicalKey === 'zlink:v11:authority-owner-counter'
  );
  assert.ok(objectCounter);
  assert.ok(authorityOwnerCounter);
  const idCounter = (counter) =>
    key(counter.logicalKey.replace('zlink:v11:', 'zlink:v12:') + '\0actor\0user:42');
  const seededCounters = await store.write({
    conditions: [
      { kind: 'missing', key: idCounter(objectCounter) },
      { kind: 'missing', key: idCounter(authorityOwnerCounter) }
    ],
    mutations: [
      { kind: 'put', key: idCounter(objectCounter), bytes: Buffer.from(objectCounter.issuedValue) },
      {
        kind: 'put',
        key: idCounter(authorityOwnerCounter),
        bytes: Buffer.from(authorityOwnerCounter.issuedValue)
      }
    ]
  });
  assert.equal(seededCounters.kind, 'applied');
  const actorId = 'user:42';
  const stableType = vector.decoded.allocation.stableType;
  const { freshLeaseReadyHex } = require('../fixtures/actor-authority-storage-java.json');
  const readyPayload = Buffer.from(freshLeaseReadyHex, 'hex');
  assert.equal(owner.token.leaseGeneration, 1n);
  assert.deepEqual(actorAuthorityPayload(actorId, target, 'ready', stableType), readyPayload);
  const authorityKey = encodeAuthorityKey('actor', actorId);
  const reserved = await repository.reserve({
    key: { kind: 'actor', globalId: 'user:42' },
    intent: { stableType: vector.decoded.allocation.stableType, requestBytes: Buffer.alloc(16, 1) },
    target,
    creatingPayload: actorAuthorityPayload(actorId, target, 'creating', stableType),
    capacity: { actors: vector.decoded.allocation.capacity.actors, spots: 0 }
  });
  assert.equal(reserved.kind, 'reserved');
  if (reserved.kind !== 'reserved') throw new Error('authority reserve failed');
  assert.equal(reserved.creating.objectGeneration, BigInt(objectCounter.issuedValue));
  assert.equal(
    reserved.creating.authorityOwnerGeneration,
    BigInt(authorityOwnerCounter.issuedValue)
  );
  for (const counter of [objectCounter, authorityOwnerCounter]) {
    const read = await store.read(idCounter(counter));
    assert.equal(read.kind, 'found');
    assert.deepEqual(
      Buffer.from(read.value.bytes),
      Buffer.from(counter.storedNextValue),
      `${counter.logicalKey} must retain the golden bare-decimal next value`
    );
  }
  const committed = await repository.commit({
    key: { kind: 'actor', globalId: 'user:42' },
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    target,
    readyPayload
  });
  assert.equal(committed.kind, 'committed');
  const read = await store.read(key(authorityPreimage(authorityKey)));
  assert.equal(read.kind, 'found');
  const stored = JSON.parse(Buffer.from(read.value.bytes).toString('utf8'));
  const canonicalStored = Object.fromEntries(
    Object.keys(vector.decoded).map((field) => [field, stored[field]])
  );
  assert.deepEqual(canonicalStored, {
    ...vector.decoded,
    payload: readyPayload.toString('base64'),
    objectGeneration: String(stored.objectGeneration),
    authorityOwnerGeneration: String(stored.authorityOwnerGeneration),
    ownerLeaseGeneration: String(stored.ownerLeaseGeneration)
  });
  assert.match(stored.objectGeneration, /^\d+$/);
  assert.match(stored.authorityOwnerGeneration, /^\d+$/);
  assert.match(stored.ownerLeaseGeneration, /^\d+$/);
  assert.equal('target' in stored.allocation, false);
  assert.equal('capacityBundle' in stored.allocation, false);
});

test('production repository writes the golden canonical descriptor bodies', async () => {
  const golden = JSON.parse(fs.readFileSync(goldenPath('store-record-v1.json'), 'utf8'));
  const store = frameworkInternal.createEmptyInMemoryLocationStoreForTesting();
  const repository = testLocationRepository(store);
  const owner = await repository.claimOwnerLease('owner-a', 60_000);
  assert.equal(owner.kind, 'claimed');
  if (owner.kind !== 'claimed') throw new Error('owner lease claim failed');
  for (const [name, update] of [
    ['meshNodeDescriptor-normal', 'updateMeshNode'],
    ['clientServerDescriptor-normal', 'updateClientServer'],
    ['fanoutPublisherDescriptor-normal', 'updateFanoutPublisher']
  ]) {
    const vector = golden.valueVectors.genericOpaqueRecord.find((item) => item.name === name);
    assert.ok(vector, `${name} fixture missing`);
    const body = vector.decoded.descriptor;
    const rid = {
      toHex: () => body.routingIdHex ?? body.serverRoutingIdHex ?? body.publisherRoutingIdHex,
      toString: () => body.routingIdHex ?? body.serverRoutingIdHex ?? body.publisherRoutingIdHex
    };
    const common = {
      lifecycleGeneration: BigInt(body.lifecycleGeneration),
      descriptorRevision: BigInt(body.descriptorRevision),
      endpoint: body.endpoint,
      state: framework.ZLinkFrameworkRuntimeState.Serving,
      securityIdentity: body.securityIdentity,
      ownerId: owner.token.ownerId,
      leaseGeneration: owner.token.leaseGeneration,
      updatedAt: new Date(Number(body.updatedAtEpochMs))
    };
    const descriptor =
      update === 'updateMeshNode'
        ? {
            ...common,
            meshName: body.meshName,
            rid,
            objectRole: framework.ZLinkObjectRole.Server,
            entrySpotId: body.entrySpotId,
            channelWeights: body.channelWeights,
            applicationVersion: BigInt(body.applicationVersion),
            placementWeight: body.placementWeight,
            populationCapacity: {
              ...body.capacity,
              spotTypes: body.capacity.spotTypes.map((value) => ({
                ...value,
                objectKind: value.objectKind === 'userSpot' ? 'user_spot' : 'instance_spot'
              }))
            },
            activationConcurrency: body.activationConcurrency,
            spotTypes: [],
            objectCapabilities: body.objectCapabilities.map((value) => ({
              ...value,
              objectKind:
                value.objectKind === 'userSpot'
                  ? 'user_spot'
                  : value.objectKind === 'instanceSpot'
                    ? 'instance_spot'
                    : 'actor'
            })),
            maintenanceWave: body.maintenanceWave ?? undefined
          }
        : update === 'updateClientServer'
          ? { ...common, channelName: body.channelName, serverRid: rid, weight: body.weight }
          : { ...common, channelName: body.channelName, publisherRid: rid };
    const result = await repository[update](
      descriptor,
      frameworkInternal.ZLinkLocationWriteIntent.NewClaim
    );
    assert.equal(result.status, frameworkInternal.ZLinkLocationWriteStatus.Stored);
    const read = await store.read(key(vector.originalKey.replace(/\\u0000/g, '\0')));
    assert.equal(read.kind, 'found', name);
    const stored = JSON.parse(Buffer.from(read.value.bytes).toString('utf8'));
    assert.deepEqual(stored, {
      ...vector.decoded,
      leaseGeneration: String(owner.token.leaseGeneration),
      ownerId: owner.token.ownerId,
      descriptor: {
        ...vector.decoded.descriptor,
        leaseGeneration: String(owner.token.leaseGeneration),
        ownerId: owner.token.ownerId
      }
    });
  }
});
function version(value) {
  return { value };
}

test('in-memory provider checks Value against live bytes at commit', async () => {
  let now = 0;
  const store = frameworkInternal.createEmptyInMemoryLocationStoreForTesting(() => new Date(now));
  await verifyValueCondition(store, (milliseconds) => {
    now += milliseconds;
  });
});

test('descriptor publication accepts a lease renewal between read and commit', async () => {
  const inner = frameworkInternal.createEmptyInMemoryLocationStoreForTesting();
  let repository;
  let owner;
  let armed = false;
  let attempts = 0;
  const provider = {
    read: (key, signal) => inner.read(key, signal),
    scan: (request, signal) => inner.scan(request, signal),
    async write(request, signal) {
      const publishes = request.mutations.some(
        (mutation) => mutation.kind === 'put' && mutation.key.value.startsWith('mesh-node\0')
      );
      if (publishes) attempts += 1;
      if (publishes && armed) {
        armed = false;
        assert.equal(
          (await repository.renewOwnerLease(owner.token, 60_000, signal)).kind,
          'renewed'
        );
      }
      return inner.write(request, signal);
    }
  };
  repository = testLocationRepository(provider);
  owner = await repository.claimOwnerLease('descriptor-renew-owner', 60_000);
  assert.equal(owner.kind, 'claimed');
  const target = {
    meshName: 'descriptor-renew-mesh',
    nodeRid: 'descriptor-renew-node',
    nodeLifecycleGeneration: 1n,
    owner: owner.token
  };
  armed = true;
  const result = await repository.updateMeshNode(
    aggregateDescriptor(target, 4),
    frameworkInternal.ZLinkLocationWriteIntent.NewClaim
  );
  assert.equal(result.status, frameworkInternal.ZLinkLocationWriteStatus.Stored);
  assert.equal(attempts, 1);
});

test('aggregate committer accepts an unchanged target owner lease after renewal', async () => {
  const inner = frameworkInternal.createEmptyInMemoryLocationStoreForTesting();
  let targetRepository;
  let targetOwner;
  let heartbeatArmed = false;
  let heartbeatWrites = 0;
  let prepareCasAttempts = 0;
  const provider = {
    read: (key, signal) => inner.read(key, signal),
    scan: (request, signal) => inner.scan(request, signal),
    async write(request, signal) {
      const preparesAggregate = request.mutations.some(
        (mutation) =>
          mutation.kind === 'put' &&
          mutation.key.value.startsWith('zlink:v11:aggregate:') &&
          JSON.parse(Buffer.from(mutation.bytes).toString('utf8')).state === 'prepared'
      );
      if (preparesAggregate) prepareCasAttempts += 1;
      if (preparesAggregate && heartbeatArmed) {
        heartbeatArmed = false;
        const renewed = await targetRepository.renewOwnerLease(targetOwner.token, 60_000, signal);
        assert.equal(renewed.kind, 'renewed');
        heartbeatWrites += 1;
      }
      return inner.write(request, signal);
    }
  };
  const source = testLocationRepository(provider);
  targetRepository = testLocationRepository(provider);
  const sourceOwner = await source.claimOwnerLease('heartbeat-source-owner', 60_000);
  targetOwner = await targetRepository.claimOwnerLease('heartbeat-target-owner', 60_000);
  assert.equal(sourceOwner.kind, 'claimed');
  assert.equal(targetOwner.kind, 'claimed');
  if (sourceOwner.kind !== 'claimed' || targetOwner.kind !== 'claimed') return;
  const sourceTarget = {
    meshName: 'heartbeat-play',
    nodeRid: 'heartbeat-source-node',
    nodeLifecycleGeneration: 1n,
    owner: sourceOwner.token
  };
  const targetTarget = {
    meshName: 'heartbeat-play',
    nodeRid: 'heartbeat-target-node',
    nodeLifecycleGeneration: 1n,
    owner: targetOwner.token
  };
  for (const [repository, target] of [
    [source, sourceTarget],
    [targetRepository, targetTarget]
  ]) {
    const stored = await repository.updateMeshNode(
      aggregateDescriptor(target, 4),
      frameworkInternal.ZLinkLocationWriteIntent.NewClaim
    );
    assert.equal(stored.status, frameworkInternal.ZLinkLocationWriteStatus.Stored);
  }
  const authority = await createReadyUserSpot(source, 'heartbeat-room', sourceTarget);
  const plan = aggregateCommitterPlan(
    'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',
    authority,
    'heartbeat-room',
    targetTarget
  );
  heartbeatArmed = true;

  const prepared = await new frameworkInternal.ServiceRelocationAggregateCommitter(
    targetRepository
  ).prepare(plan);

  assert.equal(prepared.fence.aggregateId.value, plan.envelope.aggregateId);
  assert.equal(heartbeatWrites, 1);
  assert.equal(prepareCasAttempts, 1);
  const unchanged = await targetRepository.readAuthority(plan.participants[0].key);
  assert.equal(unchanged.kind, 'snapshot');
  assert.equal(unchanged.storeVersion.value, authority.storeVersion.value);
});

test('aggregate committer does not retry a conflict after authority StoreVersion changes', async () => {
  const key = encodeAuthorityKey('user_spot', 'changed-authority-room');
  const expected = {
    kind: 'snapshot',
    storeVersion: { value: 'source-v1' },
    payload: Buffer.from('source'),
    objectGeneration: 3n,
    authorityOwnerGeneration: 5n,
    ownerId: 'source-owner',
    ownerLeaseGeneration: 7n,
    allocation: {
      state: 'active',
      objectKind: 'user_spot',
      stableType: 'lobby',
      descriptor: { meshName: 'changed-play', rid: 'source-node' },
      descriptorLifecycleGeneration: 1n,
      capacity: userSpotCapacity(1)
    },
    storeNow: new Date()
  };
  const plan = aggregateCommitterPlan(
    'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb',
    expected,
    'changed-authority-room',
    {
      meshName: 'changed-play',
      nodeRid: 'target-node',
      nodeLifecycleGeneration: 2n,
      owner: { ownerId: 'target-owner', leaseGeneration: 11n }
    }
  );
  let attempts = 0;
  const store = {
    async prepareAggregate() {
      attempts += 1;
      return { kind: 'conflict' };
    },
    async readAuthority(readKey) {
      assert.equal(readKey.value, key.value);
      return { ...expected, storeVersion: { value: 'foreign-v2' } };
    },
    async commitAggregate() {
      return { kind: 'stale' };
    },
    async abortAggregate() {
      return { kind: 'stale' };
    }
  };

  await assert.rejects(
    new frameworkInternal.ServiceRelocationAggregateCommitter(store).prepare(plan),
    /aggregate prepare: conflict/
  );
  assert.equal(attempts, 1);
});

test('aggregate commit accepts an unchanged target owner lease after renewal', async () => {
  const inner = frameworkInternal.createEmptyInMemoryLocationStoreForTesting();
  let targetRepository;
  let targetOwner;
  let heartbeatArmed = false;
  let heartbeatWrites = 0;
  let commitCasAttempts = 0;
  const provider = {
    read: (key, signal) => inner.read(key, signal),
    scan: (request, signal) => inner.scan(request, signal),
    async write(request, signal) {
      const commitsAggregate = request.mutations.some(
        (mutation) =>
          mutation.kind === 'put' &&
          mutation.key.value.startsWith('zlink:v11:aggregate:') &&
          JSON.parse(Buffer.from(mutation.bytes).toString('utf8')).state === 'committed'
      );
      if (commitsAggregate) commitCasAttempts += 1;
      if (commitsAggregate && heartbeatArmed) {
        heartbeatArmed = false;
        const renewed = await targetRepository.renewOwnerLease(targetOwner.token, 60_000, signal);
        assert.equal(renewed.kind, 'renewed');
        heartbeatWrites += 1;
      }
      return inner.write(request, signal);
    }
  };
  const source = testLocationRepository(provider);
  targetRepository = testLocationRepository(provider);
  const sourceOwner = await source.claimOwnerLease('commit-heartbeat-source-owner', 60_000);
  targetOwner = await targetRepository.claimOwnerLease('commit-heartbeat-target-owner', 60_000);
  assert.equal(sourceOwner.kind, 'claimed');
  assert.equal(targetOwner.kind, 'claimed');
  if (sourceOwner.kind !== 'claimed' || targetOwner.kind !== 'claimed') return;
  const sourceTarget = {
    meshName: 'commit-heartbeat-play',
    nodeRid: 'commit-heartbeat-source-node',
    nodeLifecycleGeneration: 1n,
    owner: sourceOwner.token
  };
  const targetTarget = {
    meshName: 'commit-heartbeat-play',
    nodeRid: 'commit-heartbeat-target-node',
    nodeLifecycleGeneration: 1n,
    owner: targetOwner.token
  };
  for (const [repository, target] of [
    [source, sourceTarget],
    [targetRepository, targetTarget]
  ]) {
    const stored = await repository.updateMeshNode(
      aggregateDescriptor(target, 4),
      frameworkInternal.ZLinkLocationWriteIntent.NewClaim
    );
    assert.equal(stored.status, frameworkInternal.ZLinkLocationWriteStatus.Stored);
  }
  const authority = await createReadyUserSpot(source, 'commit-heartbeat-room', sourceTarget);
  const request = aggregateRequest(
    { value: 'cccccccc-cccc-4ccc-8ccc-cccccccccccc' },
    1n,
    [authority],
    targetTarget,
    ['commit-heartbeat-room']
  );
  const prepared = await targetRepository.prepareAggregate(request);
  assert.equal(prepared.kind, 'prepared');
  if (prepared.kind !== 'prepared') return;
  heartbeatArmed = true;

  const committed = await targetRepository.commitAggregate(prepared.fence);

  assert.equal(committed.kind, 'committed');
  assert.equal(heartbeatWrites, 1);
  assert.equal(commitCasAttempts, 1);
  const moved = await targetRepository.readAuthority(request.participants[0].authorityKey);
  assert.equal(moved.kind, 'snapshot');
  assert.equal(moved.ownerId, targetOwner.token.ownerId);
  assert.equal(moved.ownerLeaseGeneration, targetOwner.token.leaseGeneration);
});

test('in-memory aggregate prepare, commit, and abort converge across repository instances', async () => {
  const provider = frameworkInternal.createEmptyInMemoryLocationStoreForTesting();
  const source = testLocationRepository(provider);
  const recovery = testLocationRepository(provider);
  const sourceOwner = await source.claimOwnerLease('memory-source-owner', 60_000);
  const targetOwner = await recovery.claimOwnerLease('memory-target-owner', 60_000);
  assert.equal(sourceOwner.kind, 'claimed');
  assert.equal(targetOwner.kind, 'claimed');
  if (sourceOwner.kind !== 'claimed' || targetOwner.kind !== 'claimed') return;
  const sourceTarget = {
    meshName: 'memory-play',
    nodeRid: 'memory-source-node',
    nodeLifecycleGeneration: 1n,
    owner: sourceOwner.token
  };
  const targetTarget = {
    meshName: 'memory-play',
    nodeRid: 'memory-target-node',
    nodeLifecycleGeneration: 1n,
    owner: targetOwner.token
  };
  for (const [repository, target] of [
    [source, sourceTarget],
    [recovery, targetTarget]
  ]) {
    const stored = await repository.updateMeshNode(
      aggregateDescriptor(target, 16),
      frameworkInternal.ZLinkLocationWriteIntent.NewClaim
    );
    assert.equal(stored.status, frameworkInternal.ZLinkLocationWriteStatus.Stored);
  }
  const snapshots = [];
  for (let index = 0; index < 4; index++) {
    snapshots.push(await createReadyUserSpot(source, `memory-room-${index}`, sourceTarget));
  }
  const request = aggregateRequest(
    { value: '77777777-7777-4777-8777-777777777777' },
    1n,
    snapshots,
    targetTarget,
    snapshots.map((_, index) => `memory-room-${index}`)
  );
  const prepares = await Promise.all([
    source.prepareAggregate(request),
    recovery.prepareAggregate(request)
  ]);
  assert.deepEqual(prepares.map((value) => value.kind).sort(), ['alreadyPrepared', 'prepared']);
  const prepared = prepares.find((value) => value.kind === 'prepared');
  assert.ok(prepared);
  if (prepared === undefined || prepared.kind !== 'prepared') return;
  const commits = await Promise.all([
    source.commitAggregate(prepared.fence),
    recovery.commitAggregate(prepared.fence)
  ]);
  assert.equal(
    commits.every((value) => value.kind === 'committed' || value.kind === 'alreadyCommitted'),
    true
  );

  const abortSnapshot = await createReadyUserSpot(source, 'memory-room-abort', sourceTarget);
  const abortRequest = aggregateRequest(
    { value: '88888888-8888-4888-8888-888888888888' },
    1n,
    [abortSnapshot],
    targetTarget,
    ['memory-room-abort']
  );
  const abortPrepared = await source.prepareAggregate(abortRequest);
  assert.equal(abortPrepared.kind, 'prepared');
  if (abortPrepared.kind !== 'prepared') return;
  const aborts = await Promise.all([
    source.abortAggregate(abortPrepared.fence),
    recovery.abortAggregate(abortPrepared.fence)
  ]);
  assert.deepEqual(aborts.map((value) => value.kind).sort(), ['aborted', 'alreadyAborted']);

  const foreignSnapshot = await createReadyUserSpot(
    source,
    'memory-room-foreign-source',
    sourceTarget
  );
  const foreignRequest = aggregateRequest(
    { value: '99999999-9999-4999-8999-999999999999' },
    1n,
    [foreignSnapshot],
    targetTarget,
    ['memory-room-foreign-source']
  );
  const foreignPrepared = await recovery.prepareAggregate(foreignRequest);
  assert.equal(foreignPrepared.kind, 'prepared');
  if (foreignPrepared.kind !== 'prepared') return;
  const foreignSourceCapacityKey = {
    value: `zlink:v12:capacity\0memory-play\0${Buffer.from('memory-source-node').toString('hex')}\0spots\0active`
  };
  const foreignSourceCapacity = await provider.read(foreignSourceCapacityKey);
  assert.equal(foreignSourceCapacity.kind, 'found');
  if (foreignSourceCapacity.kind !== 'found') return;
  assert.equal(
    (
      await provider.write({
        conditions: [
          {
            kind: 'version',
            key: foreignSourceCapacityKey,
            expected: foreignSourceCapacity.value.version
          }
        ],
        mutations: [{ kind: 'delete', key: foreignSourceCapacityKey }]
      })
    ).kind,
    'applied'
  );
  await assert.rejects(recovery.commitAggregate(foreignPrepared.fence), {
    kind: frameworkInternal.ZLinkFrameworkErrorKind.DataLost
  });
  const retained = await recovery.readAuthority(foreignRequest.participants[0].authorityKey);
  assert.equal(retained.kind, 'snapshot');
  assert.equal(retained.ownerId, sourceOwner.token.ownerId);
});

test('aggregate capacity contention rebuilds final commit beyond 64 conflicts', async () => {
  const conflictsBeforeSuccess = 65;
  const inner = frameworkInternal.createEmptyInMemoryLocationStoreForTesting();
  let commitAttempts = 0;
  const provider = {
    read: (key, signal) => inner.read(key, signal),
    scan: (request, signal) => inner.scan(request, signal),
    async write(request, signal) {
      const mutation = request.mutations.find(
        (value) => value.kind === 'put' && value.key.value.startsWith('zlink:v11:aggregate:')
      );
      const state =
        mutation === undefined
          ? undefined
          : JSON.parse(Buffer.from(mutation.bytes).toString()).state;
      if (state === 'committed' && ++commitAttempts <= conflictsBeforeSuccess) {
        return { kind: 'conflict', storeNow: new Date() };
      }
      return inner.write(request, signal);
    }
  };
  const repository = testLocationRepository(provider);
  const sourceOwner = await repository.claimOwnerLease('1304-source', 60_000);
  const targetOwner = await repository.claimOwnerLease('1304-target', 60_000);
  assert.equal(sourceOwner.kind, 'claimed');
  assert.equal(targetOwner.kind, 'claimed');
  const source = {
    meshName: '1304-play',
    nodeRid: '1304-source-node',
    nodeLifecycleGeneration: 1n,
    owner: sourceOwner.token
  };
  const target = {
    meshName: '1304-play',
    nodeRid: '1304-target-node',
    nodeLifecycleGeneration: 1n,
    owner: targetOwner.token
  };
  for (const descriptor of [source, target]) {
    assert.equal(
      (
        await repository.updateMeshNode(
          aggregateDescriptor(descriptor, 4),
          frameworkInternal.ZLinkLocationWriteIntent.NewClaim
        )
      ).status,
      frameworkInternal.ZLinkLocationWriteStatus.Stored
    );
  }
  const authority = await createReadyUserSpot(repository, '1304-room', source);
  const request = aggregateRequest(
    { value: '13041304-1304-4304-8304-130413041304' },
    1n,
    [authority],
    target,
    ['1304-room']
  );
  const signal = AbortSignal.timeout(5000);
  const prepared = await repository.prepareAggregate(request, signal);
  assert.equal(prepared.kind, 'prepared');
  assert.equal((await repository.commitAggregate(prepared.fence, signal)).kind, 'committed');
  assert.equal(commitAttempts, conflictsBeforeSuccess + 1);
  const moved = await repository.readAuthority(request.participants[0].authorityKey);
  assert.equal(moved.ownerId, targetOwner.token.ownerId);
});

test('immediately resolved capacity Conflict terminates at the original operation deadline', async () => {
  const inner = frameworkInternal.createEmptyInMemoryLocationStoreForTesting();
  let armed = false;
  let attempts = 0;
  const provider = {
    read: (...a) => inner.read(...a),
    scan: (...a) => inner.scan(...a),
    async write(...a) {
      if (armed) {
        attempts++;
        return { kind: 'conflict', storeNow: new Date() };
      }
      return inner.write(...a);
    }
  };
  const repository = testLocationRepository(provider);
  const owner = await repository.claimOwnerLease('1304-deadline-negative', 1000);
  const target = {
    meshName: '1304-deadline',
    nodeRid: '1304-negative-node',
    nodeLifecycleGeneration: 1n,
    owner: owner.token
  };
  await repository.updateMeshNode(
    aggregateDescriptor(target, 4),
    frameworkInternal.ZLinkLocationWriteIntent.NewClaim
  );
  const key = { kind: 'user_spot', globalId: '1304-negative' };
  const reserved = await repository.reserve({
    key,
    intent: {
      stableType: 'lobby',
      requestBytes: Buffer.alloc(16, 1)
    },
    target,
    creatingPayload: userSpotAuthorityPayload(key.globalId, target, 'creating'),
    capacity: {
      actors: 0,
      spots: 1,
      spotType: { objectKind: 'user_spot', stableType: 'lobby', count: 1 }
    }
  });
  assert.equal(reserved.kind, 'reserved');
  const deadlineMs = 50;
  const deadlineUnixMs = BigInt(Date.now() + deadlineMs);
  const signal = undefined;
  armed = true;
  await assert.rejects(
    repository.commit(
      {
        key,
        reservationId: reserved.reservationId,
        expectedStoreVersion: reserved.creating.storeVersion.value,
        target,
        readyPayload: userSpotAuthorityPayload(key.globalId, target, 'ready')
      },
      signal,
      deadlineUnixMs
    ),
    { kind: framework.ZLinkFrameworkErrorKind.DeadlineExceeded }
  );
  assert.ok(attempts > 0);
});

test('immediately resolved reservation Abort Conflict terminates at the original operation deadline', async () => {
  const inner = frameworkInternal.createEmptyInMemoryLocationStoreForTesting();
  let armed = false;
  let attempts = 0;
  const provider = {
    read: (...a) => inner.read(...a),
    scan: (...a) => inner.scan(...a),
    async write(...a) {
      if (armed) {
        attempts++;
        return { kind: 'conflict', storeNow: new Date() };
      }
      return inner.write(...a);
    }
  };
  const repository = testLocationRepository(provider);
  const owner = await repository.claimOwnerLease('1304-deadline-negative', 1000);
  const target = {
    meshName: '1304-deadline',
    nodeRid: '1304-negative-node',
    nodeLifecycleGeneration: 1n,
    owner: owner.token
  };
  await repository.updateMeshNode(
    aggregateDescriptor(target, 4),
    frameworkInternal.ZLinkLocationWriteIntent.NewClaim
  );
  const key = { kind: 'user_spot', globalId: '1304-negative' };
  const reserved = await repository.reserve({
    key,
    intent: {
      stableType: 'lobby',
      requestBytes: Buffer.alloc(16, 1)
    },
    target,
    creatingPayload: userSpotAuthorityPayload(key.globalId, target, 'creating'),
    capacity: {
      actors: 0,
      spots: 1,
      spotType: { objectKind: 'user_spot', stableType: 'lobby', count: 1 }
    }
  });
  assert.equal(reserved.kind, 'reserved');
  const deadlineMs = 50;
  const deadlineUnixMs = BigInt(Date.now() + deadlineMs);
  const signal = undefined;
  armed = true;
  await assert.rejects(
    repository.abort(
      {
        key,
        reservationId: reserved.reservationId,
        expectedStoreVersion: reserved.creating.storeVersion.value,
        target
      },
      signal,
      deadlineUnixMs
    ),
    { kind: framework.ZLinkFrameworkErrorKind.DeadlineExceeded }
  );
  assert.ok(attempts > 0);
});
for (const transition of ['preserve', 'newOwner']) {
  for (const outcome of ['abort', 'commit']) {
    test(`shared aggregate authority ${transition} ${outcome} preserves preparation visibility and clears progress`, async () => {
      const provider = frameworkInternal.createEmptyInMemoryLocationStoreForTesting();
      const repository = testLocationRepository(provider);
      const sourceOwner = await repository.claimOwnerLease('shared-source', 60_000);
      const targetOwner = await repository.claimOwnerLease('shared-target', 60_000);
      const sourceDescriptor = {
        meshName: 'shared',
        nodeRid: 'source',
        nodeLifecycleGeneration: 1n,
        owner: sourceOwner.token
      };
      const target = {
        meshName: 'shared',
        nodeRid: 'target',
        nodeLifecycleGeneration: 1n,
        owner: targetOwner.token
      };
      for (const descriptor of [sourceDescriptor, target]) {
        await repository.updateMeshNode(
          aggregateDescriptor(descriptor, 4),
          frameworkInternal.ZLinkLocationWriteIntent.NewClaim
        );
      }
      const source = transition === 'preserve' ? target : sourceDescriptor;
      const ready = await createReadyUserSpot(repository, 'shared-room', source);
      const authorityKey = encodeAuthorityKey('user_spot', 'shared-room');
      const rowKey = { value: authorityPreimage(authorityKey) };
      const before = await provider.read(rowKey);
      const initialRecord = JSON.parse(Buffer.from(before.value.bytes).toString());
      assert.equal(Object.hasOwn(initialRecord, 'aggregate'), false);
      assert.equal(Object.hasOwn(initialRecord, 'visibleStoreVersion'), false);
      const request = aggregateRequest(
        { value: '47304730-4730-4730-8730-473047304730' },
        9007199254740993n,
        [ready],
        target,
        ['shared-room']
      );
      request.participants[0].ownerTransition = transition;
      if (transition === 'preserve') request.capacity = { actors: 0, spots: 0 };
      const prepared = await repository.prepareAggregate(request);
      assert.equal(prepared.kind, 'prepared');
      const stored = await provider.read(rowKey);
      const record = JSON.parse(Buffer.from(stored.value.bytes).toString());
      assert.deepEqual(
        Object.keys(record.aggregate).sort(),
        [
          'aggregateId',
          'aggregateGeneration',
          'index',
          'expectedStoreVersion',
          'ownerTransition',
          'targetAuthorityOwnerGeneration',
          'authorityPayloadSha256',
          'membershipMutationSha256'
        ].sort()
      );
      assert.equal(record.aggregate.aggregateId, request.aggregateId.value);
      assert.equal(record.aggregate.aggregateGeneration, '9007199254740993');
      assert.equal(record.aggregate.index, 0);
      assert.equal(record.aggregate.expectedStoreVersion, ready.storeVersion.value);
      assert.equal(record.aggregate.ownerTransition, transition);
      assert.match(record.aggregate.targetAuthorityOwnerGeneration, /^[1-9][0-9]*$/);
      assert.equal(
        record.aggregate.authorityPayloadSha256,
        createHash('sha256').update(request.participants[0].authorityPayload).digest('hex')
      );
      assert.equal(
        record.aggregate.membershipMutationSha256,
        createHash('sha256').update(request.participants[0].membershipMutation).digest('hex')
      );
      assert.equal(record.visibleStoreVersion, ready.storeVersion.value);
      assert.notEqual(stored.value.version.value, ready.storeVersion.value);
      const aggregateRow = await provider.read({
        value: `zlink:v11:aggregate:${request.aggregateId.value}:9007199254740993`
      });
      assert.equal(aggregateRow.kind, 'found');
      const preparing = await repository.readAuthority(authorityKey);
      assert.deepEqual(preparing.payload, ready.payload);
      assert.equal(preparing.storeVersion.value, ready.storeVersion.value);
      assert.equal(
        (
          await repository.compareExchangeAuthority(authorityKey, ready.storeVersion, {
            kind: 'put',
            payload: Buffer.from('must-conflict'),
            generationTransition: 'preserve'
          })
        ).kind,
        'conflict'
      );
      if (process.env.ZLINK_TEST_JAVA_AUTHORITY_CLASSPATH) {
        const java = spawnSync(
          'java',
          [
            '--class-path',
            process.env.ZLINK_TEST_JAVA_AUTHORITY_CLASSPATH,
            path.join(__dirname, 'fixtures/AuthorityRecordRoundTrip.java')
          ],
          { input: stored.value.bytes, encoding: 'utf8' }
        );
        assert.equal(java.status, 0, java.stderr);
        const javaRecord = JSON.parse(java.stdout);
        assert.deepEqual(javaRecord.aggregate, record.aggregate);
        assert.equal(javaRecord.visibleStoreVersion, record.visibleStoreVersion);
        assert.equal(
          (
            await provider.write({
              conditions: [{ kind: 'version', key: rowKey, expected: stored.value.version }],
              mutations: [{ kind: 'put', key: rowKey, bytes: Buffer.from(java.stdout) }]
            })
          ).kind,
          'applied'
        );
        const javaVisible = await testLocationRepository(provider).readAuthority(authorityKey);
        assert.equal(javaVisible.storeVersion.value, ready.storeVersion.value);
        assert.deepEqual(javaVisible.payload, ready.payload);
        console.log(`Java authority codec -> Node ${transition} ${outcome}: read and update`);
      }
      const recovered = testLocationRepository(provider);
      const result =
        outcome === 'abort'
          ? await recovered.abortAggregate(prepared.fence)
          : await recovered.commitAggregate(prepared.fence);
      assert.equal(result.kind, outcome === 'abort' ? 'aborted' : 'committed');
      const finalized = await provider.read(rowKey);
      const finalRecord = JSON.parse(Buffer.from(finalized.value.bytes).toString());
      assert.equal(Object.hasOwn(finalRecord, 'aggregate'), false);
      assert.equal(Object.hasOwn(finalRecord, 'visibleStoreVersion'), false);
      const visible = await recovered.readAuthority(authorityKey);
      assert.equal(visible.storeVersion.value, finalized.value.version.value);
      assert.deepEqual(
        visible.payload,
        outcome === 'abort'
          ? ready.payload
          : transition === 'preserve'
            ? request.participants[0].authorityPayload
            : encodeServiceUserSpotAuthorityPayload({
                ...decodeServiceReadySpotAuthority(request.participants[0].authorityPayload),
                ownerId: request.targetOwner.ownerId,
                ownerLeaseGeneration: request.targetOwner.leaseGeneration,
                ownerMeshName: request.targetDescriptor.meshName,
                ownerNodeRid: request.targetDescriptor.rid,
                ownerNodeGeneration: request.targetDescriptorLifecycleGeneration
              })
      );
      assert.equal(
        visible.ownerId,
        outcome === 'commit' && transition === 'newOwner'
          ? target.owner.ownerId
          : source.owner.ownerId
      );
      assert.equal(
        (
          await recovered.compareExchangeAuthority(authorityKey, visible.storeVersion, {
            kind: 'put',
            payload: Buffer.from('updated'),
            generationTransition: 'preserve'
          })
        ).kind,
        'stored'
      );
    });
  }
}

test('committed aggregate projects target and physical version with prepared relocation', async () => {
  const provider = frameworkInternal.createEmptyInMemoryLocationStoreForTesting();
  const repository = testLocationRepository(provider);
  const sourceOwner = await repository.claimOwnerLease('projection-source', 60_000);
  const targetOwner = await repository.claimOwnerLease('projection-target', 60_000);
  const source = {
    meshName: 'projection',
    nodeRid: 'source',
    nodeLifecycleGeneration: 1n,
    owner: sourceOwner.token
  };
  const target = {
    meshName: 'projection',
    nodeRid: 'target',
    nodeLifecycleGeneration: 1n,
    owner: targetOwner.token
  };
  await repository.updateMeshNode(
    aggregateDescriptor(source, 4),
    frameworkInternal.ZLinkLocationWriteIntent.NewClaim
  );
  await repository.updateMeshNode(
    aggregateDescriptor(target, 4),
    frameworkInternal.ZLinkLocationWriteIntent.NewClaim
  );
  const ready = await createReadyUserSpot(repository, 'projection-room', source);
  const key = encodeAuthorityKey('user_spot', 'projection-room');
  const request = aggregateRequest(
    { value: '48304830-4830-4830-8830-483048304831' },
    1n,
    [ready],
    target,
    ['projection-room']
  );
  const prepared = await repository.prepareAggregate(request);
  assert.equal(prepared.kind, 'prepared');
  const rowKey = { value: authorityPreimage(key) };
  const row = await provider.read(rowKey);
  const record = JSON.parse(Buffer.from(row.value.bytes).toString());
  const fence = {
    nodeRid: '736f75726365',
    nodeGeneration: '1',
    ownerId: 'projection-source',
    ownerLeaseGeneration: '1'
  };
  const targetFence = {
    nodeRid: '746172676574',
    nodeGeneration: '1',
    ownerId: 'projection-target',
    ownerLeaseGeneration: '1'
  };
  record.aggregate.relocation = {
    relocationId: request.aggregateId.value,
    phase: 'prepared',
    source: fence,
    target: { ...targetFence, attemptGeneration: '1' },
    coordinator: { ...fence, expectedStoreVersion: ready.storeVersion.value },
    sourceInventorySha256: '0'.repeat(64),
    applicationVersion: '1'
  };
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: rowKey, bytes: Buffer.from(JSON.stringify(record)) }]
  });
  const physical = await provider.read(rowKey);
  const aggregateKey = { value: `zlink:v11:aggregate:${request.aggregateId.value}:1` };
  const aggregate = await provider.read(aggregateKey);
  const value = JSON.parse(Buffer.from(aggregate.value.bytes).toString());
  value.state = 'committed';
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: aggregateKey, bytes: Buffer.from(JSON.stringify(value)) }]
  });
  const snapshot = await repository.readAuthority(key);
  assert.equal(snapshot.storeVersion.value, physical.value.version.value);
  assert.equal(snapshot.ownerId, targetOwner.token.ownerId);
  assert.equal(snapshot.relocation.phase, 'committed');
  assert.equal(snapshot.relocation.target.ownerId, targetOwner.token.ownerId);
  const sourceAuthority = decodeServiceReadySpotAuthority(request.participants[0].authorityPayload);
  const projectedPayload = encodeServiceUserSpotAuthorityPayload({
    ...sourceAuthority,
    ownerId: request.targetOwner.ownerId,
    ownerLeaseGeneration: request.targetOwner.leaseGeneration,
    ownerMeshName: request.targetDescriptor.meshName,
    ownerNodeRid: request.targetDescriptor.rid,
    ownerNodeGeneration: request.targetDescriptorLifecycleGeneration
  });
  assert.deepEqual(snapshot.payload, projectedPayload);
  assert.equal((await repository.commitAggregate(prepared.fence)).kind, 'alreadyCommitted');
  const normalized = await provider.read(rowKey);
  const normalizedRecord = JSON.parse(Buffer.from(normalized.value.bytes).toString());
  assert.equal(normalizedRecord.aggregate.aggregateId, undefined);
  assert.equal(normalizedRecord.aggregate.relocation.phase, 'committed');
  assert.deepEqual(Buffer.from(normalizedRecord.payload, 'base64'), projectedPayload);
});

for (const state of ['preparing', 'prepared', 'committed', 'aborted']) {
  test(`aggregate ${state} exposes the correct authority store version`, async () => {
    const provider = frameworkInternal.createEmptyInMemoryLocationStoreForTesting();
    const repository = testLocationRepository(provider);
    const owner = await repository.claimOwnerLease('version-owner', 60_000);
    const target = {
      meshName: 'version',
      nodeRid: 'node',
      nodeLifecycleGeneration: 1n,
      owner: owner.token
    };
    await repository.updateMeshNode(
      aggregateDescriptor(target, 4),
      frameworkInternal.ZLinkLocationWriteIntent.NewClaim
    );
    const ready = await createReadyUserSpot(repository, 'version-room', target);
    const key = encodeAuthorityKey('user_spot', 'version-room');
    const request = aggregateRequest(
      { value: '48304830-4830-4830-8830-483048304830' },
      1n,
      [ready],
      target,
      ['version-room']
    );
    request.participants[0].ownerTransition = 'preserve';
    request.capacity = { actors: 0, spots: 0 };
    assert.equal((await repository.prepareAggregate(request)).kind, 'prepared');
    const rowKey = { value: authorityPreimage(key) };
    const row = await provider.read(rowKey);
    assert.notEqual(row.value.version.value, ready.storeVersion.value);
    const aggregateKey = { value: `zlink:v11:aggregate:${request.aggregateId.value}:1` };
    const aggregate = await provider.read(aggregateKey);
    const value = JSON.parse(Buffer.from(aggregate.value.bytes).toString());
    value.state = state;
    await provider.write({
      conditions: [],
      mutations: [{ kind: 'put', key: aggregateKey, bytes: Buffer.from(JSON.stringify(value)) }]
    });
    const snapshot = await repository.readAuthority(key);
    assert.equal(
      snapshot.storeVersion.value,
      state === 'preparing' || state === 'prepared'
        ? ready.storeVersion.value
        : row.value.version.value
    );
    if (state === 'aborted') {
      assert.deepEqual(
        { ...snapshot, storeVersion: ready.storeVersion, storeNow: ready.storeNow },
        ready
      );
      assert.equal(
        (
          await repository.compareExchangeAuthority(key, ready.storeVersion, {
            kind: 'put',
            payload: Buffer.from('stale'),
            generationTransition: 'preserve'
          })
        ).kind,
        'conflict'
      );
      assert.equal(
        (
          await repository.compareExchangeAuthority(key, snapshot.storeVersion, {
            kind: 'put',
            payload: Buffer.from('updated'),
            generationTransition: 'preserve'
          })
        ).kind,
        'stored'
      );
    }
  });
}
