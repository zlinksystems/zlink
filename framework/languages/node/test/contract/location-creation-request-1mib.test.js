'use strict';

const assert = require('node:assert/strict');
const { createHash, randomFillSync } = require('node:crypto');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');
const deferred = require('./helpers/deferred.cjs');
const { testRedisUrl, connectTestRedis } = require('./helpers/test-redis');
const {
  aggregateDescriptor,
  actorAuthorityPayload,
  userSpotAuthorityPayload,
  userSpotReserveRequest
} = require('./helpers/location-aggregate-fixture');
const frameworkInternal = require('../../packages/framework/dist/internal');
const redisLocations = require('../../packages/framework-locations-redis/dist');
const etcdLocations = require('../../packages/framework-locations-etcd/dist');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const etcdAdmin = require('../../packages/framework-locations-etcd/dist/admin');
const {
  ZLinkInMemoryLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-location-store');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');

const {
  ZLinkActorPlacementCoordinator
} = require('../../packages/framework/dist/runtime/host/actor-placement-coordinator');
const {
  ZLinkUserSpotCreationCoordinator
} = require('../../packages/framework/dist/runtime/host/user-spot-creation-coordinator');
const {
  internalFrameworkErrorKind,
  internalFrameworkWireReply
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const {
  decodeCreationOperationTerminal,
  encodeCreationOperationTerminal
} = require('../../packages/framework/dist/runtime/foundation/creation-operation-terminal-codec');
const { ServiceWireFrameworkErrorCode } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { encodeServiceInstanceAuthorityPayload } = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');

const { ZLINK_PROVIDER_MAX_VALUE_BYTES } = frameworkInternal;

function maxRequestFixture() {
  const bytes = Buffer.alloc(ZLINK_PROVIDER_MAX_VALUE_BYTES);
  randomFillSync(bytes);
  assert.equal(bytes.byteLength, ZLINK_PROVIDER_MAX_VALUE_BYTES);
  return {
    bytes,
    sha256: createHash('sha256').update(bytes).digest()
  };
}

function repositoryOver(provider) {
  return new frameworkInternal.ZLinkLocationStoreRepository(
    provider,
    () => new Date(),
    undefined,
    () => performance.now(),
    0
  );
}

async function creationTarget(store, spotKind = 'user_spot') {
  const owner = await store.claimOwnerLease('owner-a', 60_000);
  assert.equal(owner.kind, 'claimed');
  const target = {
    meshName: 'main',
    nodeRid: 'actor-node',
    nodeLifecycleGeneration: 1n,
    owner: owner.token
  };
  const descriptor = aggregateDescriptor(target, 1);
  descriptor.populationCapacity.actors.limit = 1;
  descriptor.populationCapacity.spotTypes[0].objectKind = spotKind;
  descriptor.objectCapabilities[0].objectKind = spotKind;
  descriptor.objectCapabilities = [
    ...descriptor.objectCapabilities,
    {
      objectKind: 'actor',
      stableType: 'player',
      policy: 'snapshot',
      hasSnapshotAdapter: true,
      limit: 0
    }
  ];
  assert.equal(
    (await store.updateMeshNode(descriptor, frameworkInternal.ZLinkLocationWriteIntent.NewClaim))
      .status,
    frameworkInternal.ZLinkLocationWriteStatus.Stored
  );
  return target;
}

function actorRequest(target, bytes) {
  return {
    key: { kind: 'actor', globalId: 'actor-creation-request' },
    intent: {
      stableType: 'player',
      requestBytes: bytes
    },
    target,
    creatingPayload: actorAuthorityPayload('actor-creation-request', target, 'creating', 'player'),
    capacity: { actors: 1, spots: 0 }
  };
}

function transition(request, reserved) {
  return {
    key: request.key,
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    target: request.target
  };
}

async function reserveMaxRequestActor(store, provider) {
  const request = maxRequestFixture();
  const placement = actorRequest(await creationTarget(store), request.bytes);
  const { key } = placement;
  const reserved = await store.reserve(placement);
  // The 1 MiB request must be storable: reserve is expected to succeed.
  assert.equal(reserved.kind, 'reserved');
  const snapshot = await store.readAuthority(encodeAuthorityKey(key.kind, key.globalId));
  assert.equal(snapshot.kind, 'snapshot');
  assert.equal(snapshot.pendingCreation.reservationId, reserved.reservationId);
  assert.equal(snapshot.pendingCreation.requestContentReference, 'record-v1');
  assert.equal(snapshot.pendingCreation.requestEncodedSize, BigInt(ZLINK_PROVIDER_MAX_VALUE_BYTES));
  assert.deepEqual(Buffer.from(snapshot.pendingCreation.requestSha256), request.sha256);
  const stored = Buffer.from(await store.readCreationRequest(reserved.reservationId));
  assert.deepEqual(stored, request.bytes);
  assert.equal(BigInt(stored.byteLength), snapshot.pendingCreation.requestEncodedSize);
  assert.deepEqual(createHash('sha256').update(stored).digest(), request.sha256);
  if (provider !== undefined) {
    const row = await provider.read({ value: `creation-request\0${reserved.reservationId}` });
    assert.equal(row.kind, 'found');
    assert.deepEqual(Buffer.from(row.value.bytes), request.bytes);
    assert.equal(row.value.expiresAt, undefined);
  }
  const committed = await store.completeCreation({
    ...transition(placement, reserved),
    completion: {
      kind: 'created',
      readyPayload: actorAuthorityPayload('actor-creation-request', placement.target, 'ready', 'player'),
      terminal: {
        ...terminalPublication(),
        operation: {
          sourceNodeRid: { toHex: () => '00ff10', toString: () => 'source-node' },
          sourceNodeGeneration: 7n,
          operationId: { high: 0x1n, low: 0xabcdefn }
        },
        terminalEnvelope: createdTerminalEnvelope()
      }
    }
  });
  assert.equal(committed.kind, 'created');
  const ready = await store.readAuthority(encodeAuthorityKey(key.kind, key.globalId));
  assert.equal(ready.kind, 'snapshot');
  assert.equal(ready.allocation.state, 'active');
  assert.equal(ready.pendingCreation, undefined);
  await assertNoCreationRequests(store, reserved, provider);
}

test('1 MiB creation request authority record: in-memory authority store', async () => {
  await reserveMaxRequestActor(new ZLinkInMemoryLocationStore(() => new Date()));
});

test('1 MiB creation request authority record: in-memory provider', async () => {
  const provider = new ZLinkInMemoryProviderLocationStore();
  await reserveMaxRequestActor(repositoryOver(provider), provider);
});

test('1 MiB creation request authority record: redis provider', async (t) => {
  const client = await connectTestRedis(t);
  if (client === undefined) return;
  const prefix = `zlink:opaque:creation-1mib:${process.pid}:${Date.now()}`;
  const provider = new redisLocations.ZLinkRedisLocationStore({
    url: testRedisUrl,
    keyPrefix: prefix
  });
  try {
    await reserveMaxRequestActor(repositoryOver(provider), provider);
  } finally {
    await provider.dispose();
    let cursor = '0';
    do {
      const page = await client.scan(cursor, { MATCH: `${prefix}:*`, COUNT: 100 });
      cursor = String(page.cursor);
      if (page.keys.length > 0) await client.del(page.keys);
    } while (cursor !== '0');
    await client.quit();
  }
});

test(
  '1 MiB creation request authority record: etcd provider',
  { skip: process.env.ZLINK_ETCD_TEST_ENDPOINT === undefined },
  async () => {
    const configuredEndpoint = process.env.ZLINK_ETCD_TEST_ENDPOINT;
    const endpoint = configuredEndpoint.includes('://')
      ? configuredEndpoint
      : `http://${configuredEndpoint}`;
    const namespace = `creation-1mib-${process.pid}-${Date.now()}`;
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'zlink-etcd-1mib-'));
    const config = path.join(directory, 'etcd.json');
    fs.writeFileSync(config, JSON.stringify({ endpoints: [endpoint], namespace }));
    let provider;
    try {
      assert.equal(await etcdAdmin.main(['init', '--config', config]), 0);
      provider = new etcdLocations.ZLinkEtcdLocationStore({
        endpoints: [endpoint],
        namespace,
        operationTimeoutMs: 10_000
      });
      await reserveMaxRequestActor(repositoryOver(provider), provider);
    } finally {
      if (provider !== undefined) await provider.dispose();
      fs.rmSync(directory, { recursive: true, force: true });
    }
  }
);

function createdTerminalEnvelope() {
  return encodeCreationOperationTerminal({
    terminalResult: RequestResult.Ok,
    failureCode: ServiceWireFrameworkErrorCode.none,
    creation: {
      createResult: 'created',
      actor: { actorId: 'actor-creation-request', objectGeneration: 1n }
    }
  });
}

function terminalPublication() {
  return {
    operation: {
      sourceNodeRid: 'source-node',
      sourceNodeGeneration: 7n,
      operationId: { high: 0x1n, low: 0xabcdefn }
    },
    operationDeadline: new Date(Date.now() + 60_000)
  };
}

async function assertNoCreationRequests(store, reserved, provider) {
  assert.equal(await store.readCreationRequest(reserved.reservationId), undefined);
  if (provider !== undefined) {
    const scan = await provider.scan({ prefix: 'creation-request\0', limit: 100 });
    assert.equal(scan.kind, 'page');
    assert.deepEqual(
      scan.value.items.map(({ key }) => key.value),
      []
    );
    assert.equal(scan.value.nextCursor, undefined);
  }
}

function creationCommand(request, reserved, publication) {
  const { key, target, intent, capacity } = request;
  return {
    actorId: key.globalId,
    spotId: key.globalId,
    stableType: intent.stableType,
    meshName: target.meshName,
    correlation: 1n,
    operation: publication.operation.operationId,
    sourceNodeRid: publication.operation.sourceNodeRid,
    sourceNodeGeneration: publication.operation.sourceNodeGeneration,
    deadlineUnixMs: BigInt(publication.operationDeadline.getTime()),
    reservation: {
      reservationId: reserved.reservationId,
      expectedStoreVersion: reserved.creating.storeVersion.value,
      objectGeneration: reserved.creating.objectGeneration,
      authorityOwnerGeneration: reserved.creating.authorityOwnerGeneration,
      targetNodeRid: target.nodeRid,
      targetNodeGeneration: target.nodeLifecycleGeneration,
      targetOwnerId: target.owner.ownerId,
      targetOwnerLeaseGeneration: target.owner.leaseGeneration,
      pendingCapacityDelta: key.kind === 'actor' ? capacity.actors : capacity.spots
    }
  };
}

for (const kind of ['actor', 'user_spot']) {
  for (const damage of ['missing', 'length', 'sha256', 'reference']) {
    test(`${kind} creation records FAILED on ${damage} without running the factory`, async () => {
      const provider = new ZLinkInMemoryProviderLocationStore();
      const store = repositoryOver(provider);
      const target = await creationTarget(store);
      const request =
        kind === 'actor'
          ? actorRequest(target, Buffer.from([0x00, 0xff]))
          : userSpotReserveRequest('creation-request-spot', target);
      const reserved = await store.reserve(request);
      assert.equal(reserved.kind, 'reserved');
      let commandReservation = reserved;
      if (damage === 'reference') {
        const rowKey = {
          value: `authority\0${kind === 'actor' ? 'actor' : 'spot'}\0${request.key.globalId}`
        };
        const row = await provider.read(rowKey);
        assert.equal(row.kind, 'found');
        const record = JSON.parse(Buffer.from(row.value.bytes).toString());
        record.pendingCreation.requestContentReference = 'unsupported-reference';
        const write = await provider.write({
          conditions: [{ kind: 'version', key: rowKey, expected: row.value.version }],
          mutations: [{ kind: 'put', key: rowKey, bytes: Buffer.from(JSON.stringify(record)) }]
        });
        assert.equal(write.kind, 'applied');
        commandReservation = {
          ...reserved,
          creating: { ...reserved.creating, storeVersion: write.putVersions[0].version }
        };
      } else {
        const requestKey = { value: `creation-request\0${reserved.reservationId}` };
        const write = await provider.write({
          conditions: [],
          mutations: [
            damage === 'missing'
              ? { kind: 'delete', key: requestKey }
              : {
                  kind: 'put',
                  key: requestKey,
                  bytes: Buffer.alloc(
                    request.intent.requestBytes.length + (damage === 'length' ? 1 : 0),
                    42
                  )
                }
          ]
        });
        assert.equal(write.kind, 'applied');
      }
      const publication = terminalPublication();
      const command = creationCommand(request, commandReservation, publication);
      const coordinator =
        kind === 'actor'
          ? new ZLinkActorPlacementCoordinator({ store })
          : new ZLinkUserSpotCreationCoordinator({ store });
      const expectedFailure = kind === 'actor' ? 'actorCreateFailed' : 'spotCreateFailed';
      let factoryCalls = 0;
      const invoke = () =>
        coordinator.handleRemoteCreate(
          command,
          async () => {
            factoryCalls += 1;
          },
          ...(kind === 'actor' ? [new AbortController().signal] : [])
        );
      await assert.rejects(
        invoke,
        (error) => internalFrameworkErrorKind(error) === expectedFailure
      );
      assert.equal(factoryCalls, 0);

      const terminal = await store.readCreationTerminal(publication.operation);
      assert.equal(terminal.kind, 'found');
      const decoded = decodeCreationOperationTerminal(terminal.terminalEnvelope, {
        effectiveCompleteMessageBytesMinusActualEnvelopeOverhead: ZLINK_PROVIDER_MAX_VALUE_BYTES,
        effectiveCompleteMessageBytes: ZLINK_PROVIDER_MAX_VALUE_BYTES
      });
      const expectedReply = internalFrameworkWireReply(expectedFailure);
      assert.equal(
        decoded.terminalResult,
        expectedReply.terminalResult
      );
      assert.equal(decoded.failureCode, expectedReply.failureCode);
      assert.equal(decoded.creation, undefined);
      assert.equal(
        (await store.readAuthority(encodeAuthorityKey(kind, request.key.globalId))).kind,
        'missing'
      );
      await assertNoCreationRequests(store, reserved, provider);
      if (kind === 'user_spot') {
        await assert.rejects(
          invoke,
          (error) => internalFrameworkErrorKind(error) === expectedFailure
        );
        assert.equal(factoryCalls, 0);
      }
    });
  }
}

// The creation request record is deleted in the SAME provider batch that clears pendingCreation
// (spec 01-location-runtime §7 creation request record paragraph).
function assertDeletedWithPendingCleared(batches, reserved, authorityRowKey) {
  const requestKey = `creation-request\0${reserved.reservationId}`;
  const deleting = batches.filter(({ mutations }) =>
    mutations.some(({ kind, key }) => kind === 'delete' && key.value === requestKey)
  );
  assert.equal(deleting.length, 1);
  const [batch] = deleting;
  const authority = batch.mutations.filter(({ key }) => key.value === authorityRowKey);
  assert.equal(authority.length, 1);
  if (authority[0].kind === 'put') {
    const record = JSON.parse(Buffer.from(authority[0].bytes).toString());
    assert.equal(record.pendingCreation, null);
  } else {
    assert.equal(authority[0].kind, 'delete');
  }
}

for (const backend of ['authority', 'provider']) {
  for (const action of ['commit', 'reject', 'abort', 'stale reclaim', 'owner removal']) {
    test(`${backend} removes creation request on ${action}`, async (t) => {
      const provider =
        backend === 'provider' ? new ZLinkInMemoryProviderLocationStore() : undefined;
      const store =
        provider === undefined ? new ZLinkInMemoryLocationStore() : repositoryOver(provider);
      const target = await creationTarget(store);
      const request =
        action === 'reject'
          ? actorRequest(target, Buffer.from([0x00, 0xff]))
          : userSpotReserveRequest('creation-request-spot', target);
      const reserved = await store.reserve(request);
      assert.equal(reserved.kind, 'reserved');
      assert.deepEqual(
        Buffer.from(await store.readCreationRequest(reserved.reservationId)),
        request.intent.requestBytes
      );
      const completion = transition(request, reserved);
      const write = provider === undefined ? undefined : t.mock.method(provider, 'write');
      switch (action) {
        case 'commit':
          assert.equal(
            (await store.commit({
              ...completion,
              readyPayload: userSpotAuthorityPayload(request.key.globalId, target, 'ready')
            })).kind,
            'committed'
          );
          break;
        case 'reject': {
          const coordinator = new ZLinkActorPlacementCoordinator({ store });
          const result = await coordinator.handleRemoteCreate(
            creationCommand(request, reserved, terminalPublication()),
            async () => ({ result: 'rejected' }),
            new AbortController().signal
          );
          assert.equal(result.tail.createResult, 'rejected');
          break;
        }
        case 'abort':
          assert.equal((await store.abort(completion)).kind, 'aborted');
          break;
        case 'stale reclaim': {
          const authorityKey = encodeAuthorityKey(request.key.kind, request.key.globalId);
          assert.equal(
            await store.removeMeshNode(
              { meshName: target.meshName, rid: target.nodeRid },
              target.owner
            ),
            frameworkInternal.ZLinkLocationWriteStatus.Stored
          );
          assert.equal(
            await store.releaseEndedReservation(authorityKey, completion.expectedStoreVersion),
            true
          );
          break;
        }
        case 'owner removal':
          assert.equal(await store.removeAllByOwner(target.owner), 1n);
          break;
      }
      await assertNoCreationRequests(store, reserved, provider);
      if (write !== undefined) {
        assertDeletedWithPendingCleared(
          write.mock.calls.map(({ arguments: [batch] }) => batch),
          reserved,
          `authority\0${request.key.kind === 'actor' ? 'actor' : 'spot'}\0${request.key.globalId}`
        );
      }
    });
  }
}

test('authority record over the Store value limit is a caller error and writes nothing', async (t) => {
  const provider = new ZLinkInMemoryProviderLocationStore();
  const store = repositoryOver(provider);
  const target = await creationTarget(store);
  const request = {
    ...actorRequest(target, Buffer.from([0x00, 0xff])),
    // base64 of 800 KiB is about 1.07 MiB, so the whole encoded record exceeds 1 MiB.
    creatingPayload: Buffer.alloc(800 * 1024, 7)
  };
  const write = t.mock.method(provider, 'write');
  await assert.rejects(store.reserve(request), RangeError);
  assert.equal(write.mock.callCount(), 0);
  assert.equal(
    (await store.readAuthority(encodeAuthorityKey(request.key.kind, request.key.globalId))).kind,
    'missing'
  );
  const scan = await provider.scan({ prefix: 'creation-request\0', limit: 100 });
  assert.deepEqual(scan.value.items, []);
});

for (const kind of ['actor', 'user_spot']) {
  test(`${kind} callback exception records the same typed FAILED terminal`, async () => {
    const provider = new ZLinkInMemoryProviderLocationStore();
    const store = repositoryOver(provider);
    const target = await creationTarget(store);
    const request =
      kind === 'actor'
        ? actorRequest(target, Buffer.from([0x00, 0xff]))
        : userSpotReserveRequest('creation-request-spot', target);
    const reserved = await store.reserve(request);
    assert.equal(reserved.kind, 'reserved');
    const publication = terminalPublication();
    const command = creationCommand(request, reserved, publication);
    const coordinator =
      kind === 'actor'
        ? new ZLinkActorPlacementCoordinator({ store })
        : new ZLinkUserSpotCreationCoordinator({ store });
    const expectedFailure = kind === 'actor' ? 'actorCreateFailed' : 'spotCreateFailed';
    const callbackError = new Error('callback failed');
    const invoke = () =>
      coordinator.handleRemoteCreate(
        command,
        async () => {
          if (kind === 'actor') return { result: 'failed', error: callbackError };
          throw callbackError;
        },
        ...(kind === 'actor' ? [new AbortController().signal] : [])
      );
    await assert.rejects(invoke, (error) =>
      kind === 'actor'
        ? error === callbackError
        : error === callbackError || internalFrameworkErrorKind(error) === expectedFailure
    );
    const terminal = await store.readCreationTerminal(publication.operation);
    assert.equal(terminal.kind, 'found');
    const decoded = decodeCreationOperationTerminal(terminal.terminalEnvelope, {
      effectiveCompleteMessageBytesMinusActualEnvelopeOverhead: ZLINK_PROVIDER_MAX_VALUE_BYTES,
      effectiveCompleteMessageBytes: ZLINK_PROVIDER_MAX_VALUE_BYTES
    });
    const expectedReply = internalFrameworkWireReply(expectedFailure);
    assert.equal(
      decoded.terminalResult,
      expectedReply.terminalResult
    );
    assert.equal(decoded.failureCode, expectedReply.failureCode);
    assert.equal(decoded.creation, undefined);
    assert.equal(
      (await store.readAuthority(encodeAuthorityKey(kind, request.key.globalId))).kind,
      'missing'
    );
    await assertNoCreationRequests(store, reserved, provider);
    if (kind === 'user_spot') {
      // Replay decodes the recorded terminal instead of comparing fixed bytes.
      await assert.rejects(
        invoke,
        (error) => internalFrameworkErrorKind(error) === expectedFailure
      );
    }
  });
}

test('reservation batch writes the exact creation request key with Missing and Put', async (t) => {
  const provider = new ZLinkInMemoryProviderLocationStore();
  const store = repositoryOver(provider);
  const target = await creationTarget(store);
  const request = actorRequest(target, Buffer.from([0x00, 0xff]));
  const write = t.mock.method(provider, 'write');
  const reservation = await store.reserve(request);
  assert.equal(reservation.kind, 'reserved');
  assert.equal(write.mock.callCount(), 1);
  const [batch] = write.mock.calls[0].arguments;
  const requestKey = { value: `creation-request\0${reservation.reservationId}` };
  assert.deepEqual(
    batch.conditions.filter(({ key }) => key?.value.startsWith('creation-request\0')),
    [{ kind: 'missing', key: requestKey }]
  );
  assert.deepEqual(
    batch.mutations.filter(({ key }) => key.value.startsWith('creation-request\0')),
    [{ kind: 'put', key: requestKey, bytes: request.intent.requestBytes }]
  );
  const [authority] = batch.mutations.filter(({ key }) => key.value.startsWith('authority\0'));
  assert.equal(authority.kind, 'put');
  assert.equal(
    JSON.parse(Buffer.from(authority.bytes).toString()).pendingCreation.reservationId,
    reservation.reservationId
  );
});

test('Instance Spot cold activation keeps its Relocation Store reference', async (t) => {
  const provider = new ZLinkInMemoryProviderLocationStore();
  const store = repositoryOver(provider);
  const target = await creationTarget(store, 'instance_spot');
  const base = userSpotReserveRequest('cold-activating-spot', target);
  const receipt = {
    requestContentReference: 'relocation:activation-recovery',
    requestSha256: createHash('sha256').update('activation-recovery').digest(),
    requestEncodedSize: BigInt(Buffer.byteLength('activation-recovery'))
  };
  const request = {
    ...base,
    key: { ...base.key, kind: 'instance_spot' },
    intent: { stableType: base.intent.stableType, ...receipt },
    creatingPayload: encodeServiceInstanceAuthorityPayload({
      state: 'coldActivating',
      stableType: base.intent.stableType,
      spotId: base.key.globalId,
      ownerId: target.owner.ownerId,
      ownerLeaseGeneration: target.owner.leaseGeneration,
      ownerMeshName: target.meshName,
      ownerNodeRid: target.nodeRid,
      ownerNodeGeneration: target.nodeLifecycleGeneration
    }),
    capacity: {
      ...base.capacity,
      spotType: { ...base.capacity.spotType, objectKind: 'instance_spot' }
    }
  };
  const write = t.mock.method(provider, 'write');
  const reserved = await store.reserve(request);
  assert.equal(reserved.kind, 'reserved');
  assert.deepEqual(reserved.creating.pendingCreation, {
    reservationId: reserved.reservationId,
    ...receipt
  });
  await assertNoCreationRequests(store, reserved, provider);
  assert.equal((await store.abort(transition(request, reserved))).kind, 'aborted');
  for (const call of write.mock.calls) {
    const [batch] = call.arguments;
    assert.deepEqual(
      batch.conditions.filter(({ key }) => key?.value.startsWith('creation-request\0')),
      []
    );
    assert.deepEqual(
      batch.mutations.filter(({ key }) => key.value.startsWith('creation-request\0')),
      []
    );
  }
});

test('in-memory authority checks encoded size before reserve, completion and CAS', async () => {
  const store = new ZLinkInMemoryLocationStore();
  const target = await creationTarget(store);
  const request = actorRequest(target, Buffer.from('request'));
  const key = encodeAuthorityKey(request.key.kind, request.key.globalId);
  const oversized = Buffer.alloc(800 * 1024);
  const {
    encodeCanonicalAuthorityPayload
  } = require('../../packages/framework/dist/runtime/actors/actor-authority-payload-codec');
  const oversizedEnvelope = encodeCanonicalAuthorityPayload({
    body: Buffer.alloc(ZLINK_PROVIDER_MAX_VALUE_BYTES)
  });
  assert.ok(oversizedEnvelope.byteLength > ZLINK_PROVIDER_MAX_VALUE_BYTES);
  await assert.rejects(
    store.reserve({ ...request, creatingPayload: oversizedEnvelope }),
    RangeError
  );
  await assert.rejects(store.reserve({ ...request, creatingPayload: oversized }), RangeError);
  assert.equal((await store.readAuthority(key)).kind, 'missing');
  const reserved = await store.reserve(request);
  assert.equal(reserved.kind, 'reserved');
  const terminal = {
    ...terminalPublication(),
    terminalEnvelope: createdTerminalEnvelope()
  };
  const complete = (readyPayload) =>
    store.completeCreation({
      ...transition(request, reserved),
      completion: { kind: 'created', readyPayload, terminal }
    });
  await assert.rejects(complete(oversized), RangeError);
  assert.deepEqual(
    await store.readCreationRequest(reserved.reservationId),
    request.intent.requestBytes
  );
  assert.equal((await store.readCreationTerminal(terminal.operation)).kind, 'missing');
  const ready = await complete(actorAuthorityPayload('actor-creation-request', target, 'ready', 'player'));
  assert.equal(ready.kind, 'created');
  await assert.rejects(
    store.compareExchangeAuthority(key, ready.ready.storeVersion, {
      kind: 'put',
      generationTransition: 'preserve',
      payload: oversized
    }),
    RangeError
  );
  const current = await store.readAuthority(key);
  assert.deepEqual(current.storeVersion, ready.ready.storeVersion);
  assert.deepEqual(current.payload, ready.ready.payload);
});

for (const kind of ['actor', 'user_spot']) {
  test(`${kind} stale reservation fence returns Unavailable without invoking the factory`, async () => {
    const store = new ZLinkInMemoryLocationStore();
    const target = await creationTarget(store);
    const request =
      kind === 'actor'
        ? actorRequest(target, Buffer.from('request'))
        : userSpotReserveRequest('fenced-spot', target);
    const reserved = await store.reserve(request);
    assert.equal(reserved.kind, 'reserved');
    const publication = terminalPublication();
    const command = creationCommand(request, reserved, publication);
    command.reservation.reservationId = 'different-reservation';
    const coordinator =
      kind === 'actor'
        ? new ZLinkActorPlacementCoordinator({ store })
        : new ZLinkUserSpotCreationCoordinator({ store });
    let calls = 0;
    await assert.rejects(
      coordinator.handleRemoteCreate(
        command,
        async () => {
          calls++;
        },
        ...(kind === 'actor' ? [new AbortController().signal] : [])
      ),
      (error) =>
        internalFrameworkErrorKind(error) ===
        (kind === 'actor' ? 'actorLocationStale' : 'spotMoving')
    );
    assert.equal(calls, 0);
    assert.equal((await store.readCreationTerminal(publication.operation)).kind, 'missing');
    assert.deepEqual(
      await store.readCreationRequest(reserved.reservationId),
      request.intent.requestBytes
    );
  });
}

for (const backend of ['authority', 'provider']) {
  test(`${backend} User Spot rejection is replayed and returns reservation capacity`, async () => {
    const store =
      backend === 'authority'
        ? new ZLinkInMemoryLocationStore()
        : repositoryOver(new ZLinkInMemoryProviderLocationStore());
    const target = await creationTarget(store);
    const request = userSpotReserveRequest('rejected-spot', target);
    const reserved = await store.reserve(request);
    assert.equal(reserved.kind, 'reserved');
    const publication = terminalPublication();
    const command = creationCommand(request, reserved, publication);
    const { ZLinkSpotCreateState } = require('../../packages/framework/dist');
    const options = {
      store,
      encodeRemoteReply: (reply) => Buffer.from(reply),
      decodeRemoteReply: (reply) => Buffer.from(reply).toString()
    };
    const first = await new ZLinkUserSpotCreationCoordinator(options).handleRemoteCreate(
      command,
      async () => ({ state: ZLinkSpotCreateState.Rejected, reply: 'denied' })
    );
    assert.equal(first.result.state, ZLinkSpotCreateState.Rejected);
    assert.equal(first.result.reply, 'denied');
    assert.equal((await store.readCreationTerminal(publication.operation)).kind, 'found');
    assert.equal(await store.readCreationRequest(reserved.reservationId), undefined);
    assert.equal(
      (await store.reserve(userSpotReserveRequest('next-spot', target))).kind,
      'reserved'
    );
    let calls = 0;
    const replay = await new ZLinkUserSpotCreationCoordinator(options).handleRemoteCreate(
      command,
      async () => {
        calls++;
      }
    );
    assert.equal(calls, 0);
    assert.deepEqual(replay, first);
  });
}

for (const failure of ['deadline', 'shutdown', 'retirement']) {
  test(`User Spot ${failure} aborts creation without persisting a terminal`, async () => {
    const store = new ZLinkInMemoryLocationStore();
    const target = await creationTarget(store);
    const request = userSpotReserveRequest('aborted-spot', target);
    const reserved = await store.reserve(request);
    assert.equal(reserved.kind, 'reserved');
    const publication = terminalPublication();
    const command = creationCommand(request, reserved, publication);
    const controller = new AbortController();
    const {
      createInternalFrameworkException
    } = require('../../packages/framework/dist/runtime/framework-errors-internal');
    const reason = createInternalFrameworkException(
      failure === 'deadline' ? 'deadlineExceeded' : 'runtimeShutdown',
      failure
    );
    await assert.rejects(
      new ZLinkUserSpotCreationCoordinator({ store }).handleRemoteCreate(
        command,
        async () => {
          if (failure !== 'retirement') {
            controller.abort(reason);
            throw reason;
          }
          const {
            creationPreparationError
          } = require('../../packages/framework/dist/runtime/creation-preparation-error');
          throw creationPreparationError(reason);
        },
        undefined,
        controller.signal
      ),
      (error) => error === reason
    );
    assert.equal((await store.readCreationTerminal(publication.operation)).kind, 'missing');
    assert.equal(await store.readCreationRequest(reserved.reservationId), undefined);
    assert.equal(
      (await store.reserve(userSpotReserveRequest('next-spot', target))).kind,
      'reserved'
    );
  });
}

for (const input of ['invalid envelope', 'Entry Spot not accepting']) {
  test(`Actor target handles ${input} before materialization`, async () => {
    const provider = new ZLinkInMemoryProviderLocationStore();
    const store = repositoryOver(provider);
    const target = await creationTarget(store);
    const request = actorRequest(target, Buffer.from('invalid application envelope'));
    const reserved = await store.reserve(request);
    assert.equal(reserved.kind, 'reserved');
    const publication = terminalPublication();
    const command = creationCommand(request, reserved, publication);
    const { createMeshHost } = require('./fixtures/mesh-host');
    const { host, meshRuntime } = createMeshHost({
      registration: frameworkInternal.createFrameworkRegistration({
        locations: { storeInstance: provider },
        spotNodes: {
          main: {
            router: { bind: 'tcp://local-main', routingId: target.nodeRid },
            objectRole: 'server',
            entrySpotType: class Entry {},
            entrySpotActorType: input === 'invalid envelope' ? 'player' : 'other',
            actorFactories: { player: class Player {} }
          }
        }
      })
    });
    let handler;
    meshRuntime.meshNode = () => ({
      registerUserSpotOperationHandler(value) {
        handler = value;
      }
    });
    let factoryCalls = 0;
    host.setActorManager({
      createReservedActorResult() {
        factoryCalls++;
      }
    });
    host.createPublicSpotManager({});
    const expected = input === 'invalid envelope' ? 'actorCreateFailed' : 'routeNotConnected';
    await assert.rejects(
      handler.createActor(command, new AbortController().signal),
      (error) => internalFrameworkErrorKind(error) === expected
    );
    assert.equal(factoryCalls, 0);
    const terminal = await store.readCreationTerminal(publication.operation);
    assert.equal(terminal.kind, input === 'invalid envelope' ? 'found' : 'missing');
    if (terminal.kind === 'found') {
      assert.equal(
        decodeCreationOperationTerminal(terminal.terminalEnvelope, {
          effectiveCompleteMessageBytesMinusActualEnvelopeOverhead: ZLINK_PROVIDER_MAX_VALUE_BYTES,
          effectiveCompleteMessageBytes: ZLINK_PROVIDER_MAX_VALUE_BYTES
        }).failureCode,
        ServiceWireFrameworkErrorCode.actorCreateFailed
      );
    }
    assert.equal(await store.readCreationRequest(reserved.reservationId), undefined);
    assert.equal((await store.reserve(request)).kind, 'reserved');
  });
}

test('Actor callback cancellation releases capacity while the callback is still running', async () => {
  const store = new ZLinkInMemoryLocationStore();
  const target = await creationTarget(store);
  const request = actorRequest(target, Buffer.from('request'));
  const reserved = await store.reserve(request);
  assert.equal(reserved.kind, 'reserved');
  const publication = terminalPublication();
  const command = creationCommand(request, reserved, publication);
  const controller = new AbortController();
  const started = deferred();
  const callback = deferred();
  const reason = new Error('operation cancelled');
  const coordinator = new ZLinkActorPlacementCoordinator({ store });
  const creation = coordinator.handleRemoteCreate(
    command,
    () => {
      started.resolve();
      return callback.promise;
    },
    controller.signal
  );
  await started.promise;
  try {
    controller.abort(reason);
    await assert.rejects(creation, (error) => error === reason);
    assert.equal((await store.readCreationTerminal(publication.operation)).kind, 'missing');
    assert.equal(await store.readCreationRequest(reserved.reservationId), undefined);
    assert.equal((await store.reserve(request)).kind, 'reserved');
  } finally {
    callback.resolve({ result: 'failed', error: reason });
  }
});

test('User Spot replays Created from Ready authority on a fresh target coordinator', async () => {
  const store = new ZLinkInMemoryLocationStore();
  const target = await creationTarget(store);
  const request = userSpotReserveRequest('ready-replay-spot', target);
  const reserved = await store.reserve(request);
  assert.equal(reserved.kind, 'reserved');
  const publication = terminalPublication();
  const command = creationCommand(request, reserved, publication);
  const { ZLinkSpotCreateState } = require('../../packages/framework/dist');
  const first = await new ZLinkUserSpotCreationCoordinator({ store }).handleRemoteCreate(
    command,
    async () => ({ state: ZLinkSpotCreateState.Created, reply: 'original reply' })
  );
  assert.equal(first.result.state, ZLinkSpotCreateState.Created);
  assert.equal((await store.readCreationTerminal(publication.operation)).kind, 'missing');
  assert.equal(await store.readCreationRequest(reserved.reservationId), undefined);

  const restarted = new ZLinkUserSpotCreationCoordinator({ store });
  const materialize = async () => assert.fail('Ready replay must skip the factory');
  const replay = await restarted.handleRemoteCreate(command, materialize);
  assert.equal(replay.result.state, ZLinkSpotCreateState.Created);
  assert.deepEqual(replay.spot, first.spot);
  assert.equal(replay.result.reply, undefined);
  await assert.rejects(
    restarted.handleRemoteCreate(
      {
        ...command,
        reservation: {
          ...command.reservation,
          objectGeneration: command.reservation.objectGeneration + 1n
        }
      },
      materialize
    ),
    (error) => internalFrameworkErrorKind(error) === 'spotMoving'
  );
});

function creationTaskRunner() {
  const {
    ZLinkRuntimeTaskErrorSink,
    ZLinkRuntimeTaskRunner
  } = require('../../packages/framework/dist/runtime/execution');
  return new ZLinkRuntimeTaskRunner(new ZLinkRuntimeTaskErrorSink(), new AbortController().signal);
}

test(
  'Actor factory preparation failure keeps its framework wire error after exact abort',
  { timeout: 5_000 },
  async () => {
    const store = new ZLinkInMemoryLocationStore();
    const target = await creationTarget(store);
    const request = actorRequest(target, Buffer.from('request'));
    const reserved = await store.reserve(request);
    assert.equal(reserved.kind, 'reserved');
    const publication = terminalPublication();
    const command = { kind: 'actorCreate', ...creationCommand(request, reserved, publication) };
    const preparationError = new Error('provider cannot prepare the Actor factory');
    const manager = new frameworkInternal.DefaultZLinkActorManager(
      {
        actorFactories: new Map([
          [
            'player',
            class Factory {
              create() {
                assert.fail('The factory must not run');
              }
            }
          ]
        ]),
        actorMeshNameProvider: () => 'main',
        providerResolver: {
          create() {
            throw preparationError;
          }
        }
      },
      creationTaskRunner()
    );
    const coordinator = new ZLinkActorPlacementCoordinator({ store });
    const {
      ServiceStatefulRuntime
    } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
    const {
      decodeStatefulReply,
      encodeActorCreateHeader
    } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
    const { decodeRouteMeshIngress } = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
    const reply = deferred();
    let ingress;
    const runtime = new ServiceStatefulRuntime(
      {
        setServiceIngress(handler) {
          ingress = handler;
        },
        replyService(_record, parts) {
          reply.resolve(parts);
        }
      },
      target.nodeRid,
      target.nodeLifecycleGeneration
    );
    try {
      runtime.registerUserSpotOperationHandler({
        createActor: (record, signal) =>
          coordinator.handleRemoteCreate(
            record,
            (_request, _authority, createSignal) =>
              manager.createReservedActorResult(
                command.actorId,
                command.stableType,
                undefined,
                createSignal
              ),
            signal
          )
      });
      const parts = [encodeActorCreateHeader(command)];
      await ingress({
        wire: decodeRouteMeshIngress(parts, true).wire,
        sourceRoutingId: command.sourceNodeRid,
        sourceNodeGeneration: command.sourceNodeGeneration,
        requestSequence: 1n,
        parts
      });
      const response = decodeStatefulReply(
        await reply.promise,
        command.correlation,
        'actorCreate'
      );
      assert.equal(
        (await store.readAuthority(encodeAuthorityKey('actor', command.actorId))).kind,
        'missing'
      );
      assert.equal(await store.readCreationRequest(reserved.reservationId), undefined);
      assert.equal((await store.readCreationTerminal(publication.operation)).kind, 'missing');
      const expected = internalFrameworkWireReply('requestFailed');
      assert.equal(response.terminalResult, expected.terminalResult);
      assert.equal(response.failureCode, expected.failureCode);
    } finally {
      runtime.close();
    }
  }
);

for (const kind of ['actor', 'user_spot']) {
  test(
    `${kind} discards a late Accept after the creation deadline`,
    { timeout: 5_000 },
    async (t) => {
      const store = new ZLinkInMemoryLocationStore();
      const target = await creationTarget(store);
      const request =
        kind === 'actor'
          ? actorRequest(target, Buffer.from('request'))
          : userSpotReserveRequest('late-accept-spot', target);
      const reserved = await store.reserve(request);
      assert.equal(reserved.kind, 'reserved');
      const publication = terminalPublication();
      const command = creationCommand(request, reserved, publication);
      const {
        createObjectOperationDeadline
      } = require('../../packages/framework/dist/runtime/host/object-operation-deadline');
      const {
        resolveLifecycleHandler
      } = require('../../packages/framework/dist/runtime/handlers/handler-instance-scope');
      const taskRunner = creationTaskRunner();
      const entered = deferred();
      const release = deferred();
      const materialized = deferred();
      let disposals = 0;
      class Handler {
        dispose() {
          disposals++;
        }
      }
      const accept = async (owner) => {
        await resolveLifecycleHandler(owner, Handler);
        entered.resolve();
        await release.promise;
        return { accepted: true };
      };
      t.mock.timers.enable({ apis: ['setTimeout'] });
      const deadline = createObjectOperationDeadline(
        1_000,
        kind === 'actor' ? 'Actor creation' : 'User Spot creation'
      );
      let creation;
      let assertNoLocalActivation;
      if (kind === 'actor') {
        const actorRef = {
          actorId: command.actorId,
          nodeRid: target.nodeRid,
          generation: reserved.creating.objectGeneration
        };
        const destroyed = [];
        const manager = new frameworkInternal.DefaultZLinkActorManager(
          {
            actorFactories: new Map([['player', { create: (context) => ({ context }) }]]),
            actorMeshNameProvider: () => 'main',
            nativeActorNode: {
              async destroyActor(ref) {
                destroyed.push(ref);
              }
            },
            actorCreatedNotifier: (_node, actor) => accept(actor)
          },
          taskRunner
        );
        creation = new ZLinkActorPlacementCoordinator({ store }).handleRemoteCreate(
          command,
          async (_request, _authority, signal) => {
            try {
              const result = await manager.createReservedActorResult(
                command.actorId,
                command.stableType,
                undefined,
                signal,
                actorRef
              );
              if (result.status !== 'created')
                assert.fail(`Unexpected Actor create status ${result.status}`);
              return { result: 'created', actor: result.actorRef };
            } finally {
              materialized.resolve();
            }
          },
          deadline.signal
        );
        assertNoLocalActivation = () => {
          assert.equal(manager.getState(command.actorId), undefined);
          assert.deepEqual(destroyed, [actorRef]);
        };
      } else {
        class Spot {
          onCreate() {
            return accept(this);
          }
        }
        let localSpotCount = 0;
        const manager = new frameworkInternal.DefaultZLinkSpotManager({
          detachedTaskRunner: taskRunner,
          spotFactories: [Spot],
          metrics: {
            recordSpotCount(_mesh, _kind, delta) {
              localSpotCount += delta;
            }
          }
        });
        manager.beginUserSpotPublication(target.meshName, command.spotId);
        creation = new ZLinkUserSpotCreationCoordinator({ store }).handleRemoteCreate(
          command,
          async (_request, authority, signal) => {
            try {
              return await manager.getOrCreateWithAuthority(
                target.meshName,
                Spot,
                command.spotId,
                undefined,
                {
                  stableType: command.stableType,
                  objectGeneration: authority.objectGeneration,
                  authorityOwnerGeneration: authority.authorityOwnerGeneration
                },
                signal
              );
            } finally {
              await manager.abortUserSpotPublication(target.meshName, command.spotId, signal);
              materialized.resolve();
            }
          },
          (signal) => manager.close(target.meshName, command.spotId, signal),
          deadline.signal
        );
        assertNoLocalActivation = async () => {
          assert.equal(await manager.find(target.meshName, command.spotId), null);
          assert.equal(localSpotCount, 0);
        };
      }
      try {
        await entered.promise;
        t.mock.timers.tick(1_000);
        await assert.rejects(
          creation,
          (error) => internalFrameworkErrorKind(error) === 'deadlineExceeded'
        );
      } finally {
        release.resolve();
        deadline.close();
      }
      await materialized.promise;
      await new Promise(setImmediate);
      await assertNoLocalActivation();
      assert.equal(
        (await store.readAuthority(encodeAuthorityKey(kind, request.key.globalId))).kind,
        'missing'
      );
      assert.equal(await store.readCreationRequest(reserved.reservationId), undefined);
      assert.equal((await store.readCreationTerminal(publication.operation)).kind, 'missing');
      assert.equal(disposals, 1);
    }
  );
}
