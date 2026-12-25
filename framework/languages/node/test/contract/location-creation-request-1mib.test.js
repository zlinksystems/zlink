'use strict';

const assert = require('node:assert/strict');
const { randomFillSync } = require('node:crypto');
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
const {
  ServiceWireFrameworkErrorCode
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  CREATION_REQUEST_PACKET_NAME
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  encodeServiceInstanceAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');

const { ZLINK_PROVIDER_MAX_VALUE_BYTES } = frameworkInternal;
const ENTRY_SPOT_ID = 'entry-actor-node';

function maxRequestFixture() {
  const bytes = Buffer.alloc(ZLINK_PROVIDER_MAX_VALUE_BYTES);
  randomFillSync(bytes);
  assert.equal(bytes.byteLength, ZLINK_PROVIDER_MAX_VALUE_BYTES);
  return { bytes };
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
  descriptor.entrySpotId = ENTRY_SPOT_ID;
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
      entryAccepted: true,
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

function actorTargetHost(target) {
  return () => ({
    meshName: target.meshName,
    nodeRid: target.nodeRid,
    nodeGeneration: target.nodeLifecycleGeneration,
    entrySpotId: ENTRY_SPOT_ID,
    owner: () => target.owner,
    state: () => 1,
    canHostActor: () => true
  });
}

function spotTargetHost(target) {
  return () => ({
    meshName: target.meshName,
    nodeRid: target.nodeRid,
    nodeGeneration: target.nodeLifecycleGeneration,
    owner: () => target.owner,
    state: () => 1,
    canHostSpot: () => true
  });
}

async function reserveMaxRequestActor(store, provider) {
  const request = maxRequestFixture();
  const placement = actorRequest(await creationTarget(store), request.bytes);
  const { key } = placement;
  const reserved = await store.reserve(placement);
  assert.equal(reserved.kind, 'reserved');
  const snapshot = await store.readAuthority(encodeAuthorityKey(key.kind, key.globalId));
  assert.equal(snapshot.kind, 'snapshot');
  assert.deepEqual(snapshot.pendingCreation, { reservationId: reserved.reservationId });
  await assertNoCreationRequests(store, reserved, provider);
  const committed = await store.completeCreation({
    ...transition(placement, reserved),
    completion: {
      kind: 'created',
      readyPayload: actorAuthorityPayload(
        'actor-creation-request',
        placement.target,
        'ready',
        'player'
      ),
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

test('target-owned reservation stores only reservationId for 1 MiB request: in-memory authority store', async () => {
  await reserveMaxRequestActor(new ZLinkInMemoryLocationStore(() => new Date()));
});

test('target-owned reservation stores only reservationId for 1 MiB request: in-memory provider', async () => {
  const provider = new ZLinkInMemoryProviderLocationStore();
  await reserveMaxRequestActor(repositoryOver(provider), provider);
});

test('target-owned reservation stores only reservationId for 1 MiB request: redis provider', async (t) => {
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
  'target-owned reservation stores only reservationId for 1 MiB request: etcd provider',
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

function creationCommand(kind, keyId, target, stableType, publication) {
  return {
    kind: kind === 'actor' ? 'actorCreate' : 'userSpotCreate',
    actorId: keyId,
    spotId: keyId,
    stableType,
    meshName: target.meshName,
    correlation: 1n,
    operation: publication.operation.operationId,
    sourceNodeRid: publication.operation.sourceNodeRid,
    sourceNodeGeneration: publication.operation.sourceNodeGeneration,
    deadlineUnixMs: BigInt(publication.operationDeadline.getTime()),
    targetNodeRid: target.nodeRid,
    targetNodeGeneration: target.nodeLifecycleGeneration,
    payloadDescriptor: {
      packetName: CREATION_REQUEST_PACKET_NAME,
      contentType: 'application/octet-stream'
    }
  };
}

for (const backend of ['authority', 'provider']) {
  for (const action of ['commit', 'reject', 'abort', 'stale reclaim', 'owner removal']) {
    test(`${backend} keeps no creation-request records across ${action}`, async (t) => {
      const provider =
        backend === 'provider' ? new ZLinkInMemoryProviderLocationStore() : undefined;
      const store =
        provider === undefined ? new ZLinkInMemoryLocationStore() : repositoryOver(provider);
      const target = await creationTarget(store);
      const write = provider === undefined ? undefined : t.mock.method(provider, 'write');
      if (action === 'reject') {
        const publication = terminalPublication();
        const coordinator = new ZLinkActorPlacementCoordinator({
          store,
          targetHost: actorTargetHost(target)
        });
        const command = creationCommand('actor', 'actor-reject-1mib', target, 'player', publication);
        const result = await coordinator.handleRemoteCreate(
          command,
          Buffer.from([0x00, 0xff]),
          async () => ({ result: 'rejected' }),
          new AbortController().signal,
          target.meshName
        );
        assert.equal(result.tail.createResult, 'rejected');
        const scan =
          provider === undefined
            ? undefined
            : await provider.scan({ prefix: 'creation-request\0', limit: 100 });
        if (scan !== undefined) assert.deepEqual(scan.value.items, []);
      } else {
        const request = userSpotReserveRequest('creation-request-spot', target);
        const reserved = await store.reserve(request);
        assert.equal(reserved.kind, 'reserved');
        assert.deepEqual(reserved.creating.pendingCreation, {
          reservationId: reserved.reservationId
        });
        const completion = transition(request, reserved);
        switch (action) {
          case 'commit':
            assert.equal(
              (
                await store.commit({
                  ...completion,
                  readyPayload: userSpotAuthorityPayload(request.key.globalId, target, 'ready')
                })
              ).kind,
              'committed'
            );
            break;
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
      }
      if (write !== undefined) {
        for (const {
          arguments: [batch]
        } of write.mock.calls) {
          assert.deepEqual(
            batch.conditions.filter(({ key }) => key?.value.startsWith('creation-request\0')),
            []
          );
          assert.deepEqual(
            batch.mutations.filter(({ key }) => key.value.startsWith('creation-request\0')),
            []
          );
        }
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
    const globalId = kind === 'actor' ? 'actor-creation-request' : 'creation-request-spot';
    const stableType = kind === 'actor' ? 'player' : 'lobby';
    const publication = terminalPublication();
    const command = creationCommand(kind, globalId, target, stableType, publication);
    const coordinator =
      kind === 'actor'
        ? new ZLinkActorPlacementCoordinator({ store, targetHost: actorTargetHost(target) })
        : new ZLinkUserSpotCreationCoordinator({ store, targetHost: spotTargetHost(target) });
    const expectedFailure = kind === 'actor' ? 'actorCreateFailed' : 'spotCreateFailed';
    const callbackError = new Error('callback failed');
    const invoke = () =>
      kind === 'actor'
        ? coordinator.handleRemoteCreate(
            command,
            Buffer.from([0x00, 0xff]),
            async () => ({ result: 'failed', error: callbackError }),
            new AbortController().signal,
            target.meshName
          )
        : coordinator.handleRemoteCreate(command, Buffer.from([0x00, 0xff]), async () => {
            throw callbackError;
          });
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
    assert.equal(decoded.terminalResult, expectedReply.terminalResult);
    assert.equal(decoded.failureCode, expectedReply.failureCode);
    assert.equal(decoded.creation, undefined);
    assert.equal((await store.readAuthority(encodeAuthorityKey(kind, globalId))).kind, 'missing');
    if (kind === 'user_spot') {
      await assert.rejects(
        invoke,
        (error) => internalFrameworkErrorKind(error) === expectedFailure
      );
    }
  });
}

test('reservation batch writes no creation-request key and stores only reservationId', async (t) => {
  const provider = new ZLinkInMemoryProviderLocationStore();
  const store = repositoryOver(provider);
  const target = await creationTarget(store);
  const request = actorRequest(target, Buffer.from([0x00, 0xff]));
  const write = t.mock.method(provider, 'write');
  const reservation = await store.reserve(request);
  assert.equal(reservation.kind, 'reserved');
  assert.equal(write.mock.callCount(), 1);
  const [batch] = write.mock.calls[0].arguments;
  assert.deepEqual(
    batch.conditions.filter(({ key }) => key?.value.startsWith('creation-request\0')),
    []
  );
  assert.deepEqual(
    batch.mutations.filter(({ key }) => key.value.startsWith('creation-request\0')),
    []
  );
  const [authority] = batch.mutations.filter(({ key }) => key.value.startsWith('authority\0'));
  assert.equal(authority.kind, 'put');
  assert.deepEqual(JSON.parse(Buffer.from(authority.bytes).toString()).pendingCreation, {
    reservationId: reservation.reservationId
  });
});

test('Instance Spot reservation stores no request', async (t) => {
  const provider = new ZLinkInMemoryProviderLocationStore();
  const store = repositoryOver(provider);
  const target = await creationTarget(store, 'instance_spot');
  const base = userSpotReserveRequest('cold-activating-spot', target);
  const request = {
    ...base,
    key: { ...base.key, kind: 'instance_spot' },
    intent: { stableType: base.intent.stableType },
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
  assert.deepEqual(reserved.creating.pendingCreation, { reservationId: reserved.reservationId });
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
  assert.equal(await store.readCreationRequest(reserved.reservationId), undefined);
  assert.equal((await store.readCreationTerminal(terminal.operation)).kind, 'missing');
  const ready = await complete(
    actorAuthorityPayload('actor-creation-request', target, 'ready', 'player')
  );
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

for (const backend of ['authority', 'provider']) {
  test(`${backend} User Spot rejection is replayed and returns reservation capacity`, async () => {
    const store =
      backend === 'authority'
        ? new ZLinkInMemoryLocationStore()
        : repositoryOver(new ZLinkInMemoryProviderLocationStore());
    const target = await creationTarget(store);
    const publication = terminalPublication();
    const command = creationCommand('user_spot', 'rejected-spot', target, 'lobby', publication);
    const { ZLinkSpotCreateState } = require('../../packages/framework/dist');
    const options = {
      store,
      targetHost: spotTargetHost(target),
      encodeRemoteReply: (reply) => Buffer.from(reply),
      decodeRemoteReply: (reply) => Buffer.from(reply).toString()
    };
    const first = await new ZLinkUserSpotCreationCoordinator(options).handleRemoteCreate(
      command,
      Buffer.from('req'),
      async () => ({ state: ZLinkSpotCreateState.Rejected, reply: 'denied' })
    );
    assert.equal(first.result.state, ZLinkSpotCreateState.Rejected);
    assert.equal(first.result.reply, 'denied');
    assert.ok(first.spot.objectGeneration > 0n);
    assert.equal((await store.readCreationTerminal(publication.operation)).kind, 'found');
    assert.equal(
      (await store.reserve(userSpotReserveRequest('next-spot', target))).kind,
      'reserved'
    );
    let calls = 0;
    const replay = await new ZLinkUserSpotCreationCoordinator(options).handleRemoteCreate(
      command,
      Buffer.from('req'),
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
    const publication = terminalPublication();
    const command = creationCommand('user_spot', 'aborted-spot', target, 'lobby', publication);
    const controller = new AbortController();
    const {
      createInternalFrameworkException
    } = require('../../packages/framework/dist/runtime/framework-errors-internal');
    const reason = createInternalFrameworkException(
      failure === 'deadline' ? 'deadlineExceeded' : 'runtimeShutdown',
      failure
    );
    await assert.rejects(
      new ZLinkUserSpotCreationCoordinator({
        store,
        targetHost: spotTargetHost(target)
      }).handleRemoteCreate(
        command,
        Buffer.from('req'),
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
    assert.equal(
      (await store.reserve(userSpotReserveRequest('next-spot', target))).kind,
      'reserved'
    );
  });
}

test('Actor target refuses when Entry Spot does not accept type before reservation', async () => {
  const provider = new ZLinkInMemoryProviderLocationStore();
  const store = repositoryOver(provider);
  const target = await creationTarget(store);
  const publication = terminalPublication();
  const command = creationCommand('actor', 'entry-refused-actor', target, 'player', publication);
  const coordinator = new ZLinkActorPlacementCoordinator({
    store,
    targetHost: () => ({
      meshName: target.meshName,
      nodeRid: target.nodeRid,
      nodeGeneration: target.nodeLifecycleGeneration,
      entrySpotId: ENTRY_SPOT_ID,
      owner: () => target.owner,
      state: () => 1,
      canHostActor: () => false
    })
  });
  let factoryCalls = 0;
  await assert.rejects(
    coordinator.handleRemoteCreate(
      command,
      Buffer.from('req'),
      async () => {
        factoryCalls++;
      },
      new AbortController().signal,
      target.meshName
    ),
    (error) => internalFrameworkErrorKind(error) === 'routeNotConnected'
  );
  assert.equal(factoryCalls, 0);
  assert.equal((await store.readCreationTerminal(publication.operation)).kind, 'missing');
  assert.equal(
    (await store.readAuthority(encodeAuthorityKey('actor', 'entry-refused-actor'))).kind,
    'missing'
  );
});

test('Actor callback cancellation releases capacity while the callback is still running', async () => {
  const store = new ZLinkInMemoryLocationStore();
  const target = await creationTarget(store);
  const request = actorRequest(target, Buffer.from('request'));
  const publication = terminalPublication();
  const command = creationCommand('actor', request.key.globalId, target, 'player', publication);
  const controller = new AbortController();
  const started = deferred();
  const callback = deferred();
  const reason = new Error('operation cancelled');
  const coordinator = new ZLinkActorPlacementCoordinator({
    store,
    targetHost: actorTargetHost(target)
  });
  const creation = coordinator.handleRemoteCreate(
    command,
    request.intent.requestBytes,
    () => {
      started.resolve();
      return callback.promise;
    },
    controller.signal,
    target.meshName
  );
  await started.promise;
  try {
    controller.abort(reason);
    await assert.rejects(creation, (error) => error === reason);
    assert.equal((await store.readCreationTerminal(publication.operation)).kind, 'missing');
    assert.equal((await store.reserve(request)).kind, 'reserved');
  } finally {
    callback.resolve({ result: 'failed', error: reason });
  }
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
    const publication = terminalPublication();
    const command = creationCommand(
      'actor',
      'actor-prep-failure',
      target,
      'player',
      publication
    );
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
    const coordinator = new ZLinkActorPlacementCoordinator({
      store,
      targetHost: actorTargetHost(target)
    });
    const {
      ServiceStatefulRuntime
    } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
    const {
      decodeStatefulReply,
      encodeActorCreateHeader
    } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
    const {
      decodeRouteMeshIngress
    } = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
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
        createActor: (record, payload, signal) =>
          coordinator.handleRemoteCreate(
            record,
            payload,
            (_request, _authority, createSignal) =>
              manager.createReservedActorResult(
                command.actorId,
                command.stableType,
                undefined,
                createSignal
              ),
            signal,
            target.meshName
          )
      });
      const parts = [encodeActorCreateHeader(command), Buffer.from('req')];
      await ingress({
        wire: decodeRouteMeshIngress(parts, true).wire,
        sourceRoutingId: command.sourceNodeRid,
        sourceNodeGeneration: command.sourceNodeGeneration,
        requestSequence: 1n,
        parts
      });
      const response = decodeStatefulReply(await reply.promise, command.correlation, 'actorCreate');
      assert.equal(
        (await store.readAuthority(encodeAuthorityKey('actor', command.actorId))).kind,
        'missing'
      );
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
      const globalId = kind === 'actor' ? 'actor-late-accept' : 'late-accept-spot';
      const stableType = kind === 'actor' ? 'player' : 'lobby';
      const publication = terminalPublication();
      const command = creationCommand(kind, globalId, target, stableType, publication);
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
        const destroyed = [];
        let createdRef;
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
        creation = new ZLinkActorPlacementCoordinator({
          store,
          targetHost: actorTargetHost(target)
        }).handleRemoteCreate(
          command,
          Buffer.from('request'),
          async (_request, authority, signal) => {
            try {
              createdRef = {
                actorId: command.actorId,
                nodeRid: target.nodeRid,
                generation: authority.objectGeneration
              };
              const result = await manager.createReservedActorResult(
                command.actorId,
                command.stableType,
                undefined,
                signal,
                createdRef
              );
              if (result.status !== 'created')
                assert.fail(`Unexpected Actor create status ${result.status}`);
              return { result: 'created', actor: result.actorRef };
            } finally {
              materialized.resolve();
            }
          },
          deadline.signal,
          target.meshName
        );
        assertNoLocalActivation = () => {
          assert.equal(manager.getState(command.actorId), undefined);
          assert.deepEqual(destroyed, [createdRef]);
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
        creation = new ZLinkUserSpotCreationCoordinator({
          store,
          targetHost: spotTargetHost(target)
        }).handleRemoteCreate(
          command,
          Buffer.from('request'),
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
        (await store.readAuthority(encodeAuthorityKey(kind, globalId))).kind,
        'missing'
      );
      assert.equal((await store.readCreationTerminal(publication.operation)).kind, 'missing');
      assert.equal(disposals, 1);
    }
  );
}
