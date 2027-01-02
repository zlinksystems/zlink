const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const { readRelocationStream } = require('./helpers/relocation-stream');
const { goldenPath } = require('../../scripts/wire-paths');
const assert = require('node:assert/strict');
const { RequestResult } = require('@zlink-systems/zlink');
const { test } = require('node:test');
const golden = require(goldenPath('aggregate-storage-v1.json'));
const {
  ZLinkAggregateInventoryStore
} = require('../../packages/framework/dist/runtime/locations/aggregate-inventory-store');
const { PROVIDER_STORAGE_NAMESPACE_PREFIX } = require('../../packages/framework/dist/runtime/locations/provider-store-helpers');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  ZLinkHostServiceRelocationRuntime
} = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');
const {
  encodeServiceRelocationEnvelope
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-runtime');

const {
  ZLinkLocationStoreRepository,
  ZLinkInMemoryLocationRepository,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus,
  ZLinkFrameworkInternalErrorKind,
  frameworkRelocationFailureCode,
  internalFrameworkErrorKind,
  internalFrameworkErrorKindFromWireReply
} = require('../../packages/framework/dist/internal');
const {
  decodeActorAuthorityPayload
} = require('../../packages/framework/dist/runtime/actors/actor-authority-payload-codec');
const { createReadyUserSpot } = require('./helpers/location-aggregate-fixture');
const {
  registerAggregateActorNode,
  createReadyActor,
  readyUserSpotPayload
} = require('./helpers/location-aggregate-actor-fixture');
const {
  captureCanonicalActorJoinRecoverySavedWork,
  SHA256_DIGEST_BYTES
} = require('../../packages/framework/dist/runtime/foundation/actor-join-recovery-codec');
const {
  ZLinkSpotKind,
  ZLinkFrameworkException,
  ZLinkFrameworkErrorKind
} = require('../../packages/framework/dist');

test('standalone Actor seals source bytes and publishes the prepared target without inventory records', async () => {
  const first = await standaloneActorFixture({ targetId: 'target-a' });
  await assertCommitted(first, await first.prepareAttempt());
  const second = await standaloneActorFixture({ targetId: 'target-b' });
  await assertCommitted(second, await second.prepareAttempt());
  assert.deepEqual(
    [first, second].map(({ digest, captureAccesses, inventoryAccesses }) => ({
      digest,
      captureAccesses,
      inventoryAccesses
    })),
    [first, second].map(({ expectedDigest }) => ({
      digest: expectedDigest,
      captureAccesses: [],
      inventoryAccesses: []
    }))
  );
  assert.equal(first.digest, second.digest);
});

test('standalone Actor attempt replacement fences the previous attempt without touching inventory', async () => {
  const fixture = await standaloneActorFixture();
  const { prepare, resolve, prepareAttempt, readAuthority, captured } = fixture;
  const first = await prepareAttempt();
  const prepared = await readAuthority();
  const successor = { ...prepare, targetAttemptGeneration: 2n };
  await assert.rejects(
    resolve({
      ...successor,
      coordinator: { ...prepare.coordinator, expectedAuthorityStoreVersion: 'wrong' }
    }),
    /authority changed before reservation/
  );
  await assert.rejects(
    resolve({ ...successor, target: { ...prepare.target, nodeRid: 'different' } }),
    /different target attempt/
  );
  await assert.rejects(
    resolve({ ...successor, targetAttemptGeneration: 3n }),
    /different target attempt/
  );
  const latest = await prepareAttempt(successor);
  const replaced = await readAuthority();
  assert.notEqual(replaced.storeVersion.value, prepared.storeVersion.value);
  assert.equal(replaced.relocation.target.attemptGeneration, successor.targetAttemptGeneration);
  assert.equal(
    replaced.relocation.sourceInventorySha256,
    captured.relocation.sourceInventorySha256
  );
  assert.equal(await first.commit(), undefined);
  assert.equal((await readAuthority()).storeVersion.value, replaced.storeVersion.value);
  await assertCommitted(fixture, latest);
  assert.equal(fixture.digest, fixture.expectedDigest);
  assert.deepEqual(fixture.inventoryAccesses, []);
});

test('standalone Actor: committed authority uses the admitted Direct Join User Spot', async () => {
  const fixture = await standaloneActorFixture({ directJoin: true });
  await assertCommitted(fixture, await fixture.prepareAttempt());
  assert.deepEqual(fixture.inventoryAccesses, []);
});

test('standalone Actor: digest mismatch', async () => {
  const { repository, key, captured, resolve, inventoryAccesses } = await standaloneActorFixture();
  const damaged = await repository.compareExchangeAuthority(key, captured.storeVersion, {
    kind: 'put',
    generationTransition: 'preserve',
    payload: captured.payload,
    relocation: { ...captured.relocation, sourceInventorySha256: '00'.repeat(SHA256_DIGEST_BYTES) }
  });
  assert.equal(damaged.kind, 'stored');
  const beforeRestore = inventoryAccesses.length;
  await assert.rejects(resolve(), /differs from the sealed (?:source )?inventory/);
  assert.deepEqual(inventoryAccesses.slice(beforeRestore), []);
});

test('standalone Actor: source Preserve', async () => {
  const fixture = await standaloneActorFixture({ directJoin: true });
  const { sender, original, prepare, source, inventoryAccesses, readAuthority } = fixture;
  const attempt = await fixture.prepareAttempt();
  assert.equal(
    await sender.settleSourceAuthority(attempt.envelope, original, prepare.target, () => -Infinity),
    'source'
  );
  const aborted = await readAuthority();
  assert.equal(aborted.relocation.phase, 'aborted');
  assert.equal(aborted.ownerId, source.owner.ownerId);
  assert.equal(await attempt.commit(), undefined);
  assert.deepEqual(inventoryAccesses, []);
});

test('standalone Actor: expired source lease at Prepare', async (t) => {
  const { advanceTime, leaseTtl, prepareAttempt, readAuthority, repository } =
    await standaloneActorFixture();
  const exchange = t.mock.method(repository, 'compareExchangeAuthority');
  advanceTime(leaseTtl);
  await assert.rejects(prepareAttempt(), (error) => {
    assert.ok(error instanceof ZLinkFrameworkException);
    const stale = ZLinkFrameworkInternalErrorKind.ActorLocationStale;
    assert.equal(internalFrameworkErrorKind(error), stale);
    assert.equal(
      internalFrameworkErrorKindFromWireReply(
        RequestResult.Conflict,
        frameworkRelocationFailureCode(error)
      ),
      stale
    );
    return true;
  });
  assert.equal(exchange.mock.callCount(), 1, 'Prepare CAS was submitted once with zero retries');
  assert.equal((await readAuthority()).relocation.phase, 'captured');
});

test('standalone Actor: uncertain Prepare', async () => {
  const { repository, prepareAttempt, readAuthority } = await standaloneActorFixture();
  const exchange = repository.compareExchangeAuthority.bind(repository);
  repository.compareExchangeAuthority = async (...args) => {
    await exchange(...args);
    throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'Prepare reply lost');
  };
  await prepareAttempt();
  assert.equal((await readAuthority()).relocation.phase, 'prepared');
});

for (const backend of ['provider', 'in-memory']) {
  const label =
    backend === 'provider' ? 'standalone Actor: ' : 'standalone Actor in-memory authority: ';
  test(label + 'expired target lease at commit', async (t) => {
    const fixture = await standaloneActorFixture({ backend });
    const { source, repository, leaseTtl, advanceTime } = fixture;
    const attempt = await fixture.prepareAttempt();
    advanceTime(leaseTtl / 2);
    await repository.renewOwnerLease(source.owner, leaseTtl);
    advanceTime(leaseTtl / 2);
    const exchange = t.mock.method(repository, 'compareExchangeAuthority');
    await assertCommitDeclined(fixture, attempt);
    assert.deepEqual(
      exchange.mock.calls.map(({ arguments: [, , mutation] }) => mutation.kind),
      ['newOwner']
    );
    assert.equal((await exchange.mock.calls[0].result).kind, 'conflict');
  });

  test(label + 'changed target descriptor at commit', async () => {
    const fixture = await standaloneActorFixture({ backend });
    const { repository, target, targetAllocation } = fixture;
    const attempt = await fixture.prepareAttempt();
    await repository.removeMeshNode(
      { meshName: target.meshName, rid: target.rid },
      targetAllocation.owner
    );
    const changed = await repository.updateMeshNode(
      { ...target, lifecycleGeneration: target.lifecycleGeneration + 1n },
      ZLinkLocationWriteIntent.NewClaim
    );
    assert.equal(changed.status, ZLinkLocationWriteStatus.Stored);
    await assertCommitted(fixture, attempt);
  });

  test(label + 'full target at commit', async () => {
    const fixture = await standaloneActorFixture({ backend });
    const { repository, target, targetAllocation } = fixture;
    for (let index = 0; index < target.populationCapacity.actors.limit; ++index) {
      await createReadyActor(
        repository,
        'occupant-' + index,
        golden.standaloneActorCommit.input.stableType,
        targetAllocation
      );
    }
    await assertCommitDeclined(fixture, await fixture.prepareAttempt());
  });
}

async function assertCommitDeclined(fixture, attempt) {
  assert.equal(await attempt.commit(), undefined);
  assert.equal((await fixture.readAuthority()).ownerId, fixture.source.owner.ownerId);
}

async function assertCommitted(
  { readAuthority, target, spot, repository, key, expectedOperationId },
  attempt
) {
  const committed = await attempt.commit();
  assert.equal(committed?.kind, 'snapshot');
  if (repository.relocationReplies !== undefined) {
    const replies = await readReplyRows(
      repository.relocationReplies,
      committed.relocation.relocationId
    );
    assert.equal(replies.length, 1);
    assert.equal(replies[0].objectKey, key.value);
    assert.equal(replies[0].operationId, expectedOperationId);
    assert.equal(replies[0].state, 'accepted');
  }
  const final = await readAuthority();
  const payload = decodeActorAuthorityPayload(final.payload);
  assert.equal(final.ownerId, target.ownerId);
  assert.equal(payload.ownerId, target.ownerId);
  assert.equal(payload.nodeRid, target.rid);
  assert.equal(payload.nodeGeneration, target.lifecycleGeneration);
  assert.equal(
    payload.currentSpotKind,
    spot === undefined ? ZLinkSpotKind.Entry : ZLinkSpotKind.User
  );
  assert.equal(
    payload.currentSpotId,
    spot === undefined
      ? target.entrySpotId
      : golden.standaloneActorCommit.input.target.approvedUserSpot.id
  );
  assert.equal(payload.currentSpotGeneration, spot?.objectGeneration ?? target.lifecycleGeneration);
}

async function readReplyRows(store, relocationId) {
  const rows = [];
  for await (const row of store.scan(relocationId)) rows.push(row);
  return rows;
}

async function standaloneActorFixture({
  targetId = 'target',
  directJoin = false,
  backend = 'provider'
} = {}) {
  const { input, expected } = golden.standaloneActorCommit;
  const sourcePayload = Buffer.from(expected.sourceAuthorityPayloadHex, 'hex');
  const leaseTtl = 60_000;
  let now = Date.now();
  // Compare targets using the same source Store versions in both fixtures.
  let sequence = 0;
  const provider = createEmptyInMemoryLocationStoreForTesting(
    () => new Date(now),
    () => ({ value: String(++sequence) })
  );
  const inventoryAccesses = [];
  const inventoryPrefix = PROVIDER_STORAGE_NAMESPACE_PREFIX + 'aggregate-inventory:';
  const read = provider.read.bind(provider);
  const write = provider.write.bind(provider);
  provider.read = (key, signal) => {
    if (key.value.startsWith(inventoryPrefix)) inventoryAccesses.push(['read', key.value]);
    return read(key, signal);
  };
  provider.write = (request, signal) => {
    for (const { key } of request.mutations) {
      if (key.value.startsWith(inventoryPrefix)) inventoryAccesses.push(['write', key.value]);
    }
    return write(request, signal);
  };
  const repository =
    backend === 'provider'
      ? new ZLinkLocationStoreRepository(provider)
      : new ZLinkInMemoryLocationRepository(() => new Date(now));
  const meshName = input.source.meshName;
  const actorId = input.actorId;
  const key = encodeAuthorityKey('actor', actorId);
  const { allocation: source } = await registerAggregateActorNode(
    repository,
    {
      meshName,
      nodeRid: Buffer.from(input.source.routingIdHex, 'hex').toString(),
      nodeLifecycleGeneration: BigInt(input.source.nodeGeneration)
    },
    input.source.ownerId,
    input.stableType,
    leaseTtl
  );
  const { allocation: targetAllocation, descriptor: target } = await registerAggregateActorNode(
    repository,
    { meshName, nodeRid: targetId, nodeLifecycleGeneration: BigInt(input.target.nodeGeneration) },
    targetId,
    input.stableType,
    leaseTtl
  );
  const spotId = input.target.approvedUserSpot.id;
  const spot = directJoin
    ? await createReadyUserSpot(
        repository,
        spotId,
        targetAllocation,
        readyUserSpotPayload(spotId, targetAllocation)
      )
    : undefined;
  const handoffId = input.relocationId.replaceAll('-', '');
  const original = await createReadyActor(
    repository,
    actorId,
    input.stableType,
    source,
    sourcePayload
  );
  const inventoryFence = {
    aggregateId: { value: input.relocationId },
    aggregateGeneration: 1n
  };
  const inventory = new ZLinkAggregateInventoryStore(provider);
  const sourceDigest = (version) =>
    inventory.plan({
      ...inventoryFence,
      participants: [
        {
          authorityKey: key,
          expectedStoreVersion: { value: version },
          ownerTransition: 'newOwner',
          authorityPayload: sourcePayload,
          membershipMutation: Buffer.from('[]')
        }
      ]
    }).digest;
  assert.equal(sourceDigest(input.expectedStoreVersion), expected.digestSha256);

  const sender = new ZLinkHostServiceRelocationRuntime({
    currentOwner: () => source.owner,
    registration: {
      spotNodes: new Map([
        [
          meshName,
          {
            actorFactoryRegistrations: { [input.stableType]: { relocation: { kind: 'recreate' } } }
          }
        ]
      ])
    },
    meshNode: () => ({
      status: () => ({
        routingId: source.nodeRid,
        lifecycleGeneration: source.nodeLifecycleGeneration
      })
    }),
    actorTransfer: {
      async prepareMaintenanceSession() {
        return { handoffBacklog: [] };
      }
    },
    spotManager: () => ({ executeActorTurn: (_mesh, _spotId, _actorId, operation) => operation() }),
    locationStore: () => repository,
    liveDescriptors: async () => [target]
  });
  let envelope;
  sender.waitForRelocationBudgetHeadroom = async () => {};
  sender.runCoordinator = async (_mesh, _target, _authority, captured) => {
    envelope = readRelocationStream(
      encodeServiceRelocationEnvelope(captured.envelope, target.applicationVersion),
      inventoryFence.aggregateGeneration,
      'actor'
    );
  };
  const actor = {};
  const state = { actorId, actorType: input.stableType, actor, meshName };
  if (spot === undefined) {
    await sender.relocateStandaloneActor(
      meshName,
      state,
      target,
      target.applicationVersion,
      undefined,
      undefined,
      input.relocationId
    );
  } else {
    const moved = await sender.relocateActorJoin({
      meshName,
      actor,
      state: {
        ...state,
        spotId: input.source.entrySpot.id,
        spotMembershipEpoch: 1n,
        nativeActorRef: {
          actorId,
          generation: original.objectGeneration,
          nodeRid: source.nodeRid
        }
      },
      target: {
        routerChannelId: meshName,
        targetNodeRid: target.rid,
        targetNodeGeneration: target.lifecycleGeneration,
        spotId,
        spotKind: ZLinkSpotKind.User,
        targetSpotGeneration: spot.objectGeneration
      },
      relocationId: input.relocationId
    });
    await moved.sourceCleanup();
  }
  const captured = await repository.readAuthority(key);
  assert.equal(captured.relocation.phase, 'captured');
  assert.deepEqual(Buffer.from(captured.payload), sourcePayload);
  const captureAccesses = inventoryAccesses.slice();

  const hexId = input.relocationId.replaceAll('-', '');
  const prepare = {
    kind: 'prepare',
    relocation: { high: BigInt(`0x${hexId.slice(0, 16)}`), low: BigInt(`0x${hexId.slice(16)}`) },
    targetAttemptGeneration: 1n,
    coordinator: {
      ownerId: original.ownerId,
      leaseGeneration: original.ownerLeaseGeneration,
      nodeRid: source.nodeRid,
      nodeGeneration: source.nodeLifecycleGeneration,
      expectedAuthorityStoreVersion: original.storeVersion.value
    },
    target: {
      ownerId: target.ownerId,
      ownerLeaseGeneration: target.leaseGeneration,
      nodeRid: target.rid,
      nodeGeneration: target.lifecycleGeneration
    },
    object: {
      kind: 'actor',
      actorId,
      objectGeneration: original.objectGeneration,
      expectedAuthorityOwnerGeneration: original.authorityOwnerGeneration
    },
    initiatorRole: 'source',
    sourceNodeRid: source.nodeRid,
    sourceNodeGeneration: source.nodeLifecycleGeneration,
    applicationVersion: target.applicationVersion,
    deadlineUnixMs: BigInt(Date.now() + 10_000)
  };
  const admissions = new Map();
  if (spot !== undefined) {
    const recovery = captureCanonicalActorJoinRecoverySavedWork({
      actorId,
      actorType: input.stableType,
      handoffId,
      sourceSpotId: input.source.entrySpot.id,
      sourceNodeRid: source.nodeRid,
      actorGeneration: original.objectGeneration,
      actorAuthorityOwnerGeneration: original.authorityOwnerGeneration,
      actorNodeGeneration: source.nodeLifecycleGeneration,
      expectedOwnerLeaseGeneration: original.ownerLeaseGeneration,
      relocationId: input.relocationId,
      relocationContentType: 'application/vnd.zlink.actor-relocation.recreate',
      requestContentType: 'application/json',
      request: Buffer.from('{}'),
      targetSpotId: spotId,
      targetNodeRid: target.rid,
      targetNodeGeneration: target.lifecycleGeneration,
      targetSpotGeneration: spot.objectGeneration,
      targetAuthorityOwnerGeneration: original.authorityOwnerGeneration,
      targetSpotAuthorityOwnerGeneration: spot.authorityOwnerGeneration,
      coordinator: prepare.coordinator,
      operationId: { high: 1n, low: 1n },
      completionRequested: false
    });
    envelope = {
      ...envelope,
      participants: envelope.participants.map((participant) => ({
        ...participant,
        queuedMessages: [{ sequence: 1n, payload: recovery }]
      }))
    };
    admissions.set(handoffId, {
      admission: {
        actorId,
        spotId,
        targetSpotGeneration: spot.objectGeneration,
        expectedMembershipEpoch: 1n
      }
    });
  }
  const expectedOperationId = '00000000000000000000000000000001';
  const receiver = new ZLinkHostServiceRelocationRuntime({
    localDescriptor: () => target,
    spotManager: () => ({ formalRemoteActorAdmissions: admissions }),
    locationStore: () => repository
  });
  const resolve = (request = prepare) =>
    receiver.resolveTargetParticipantInventory(meshName, request, envelope);
  async function prepareAttempt(request = prepare) {
    const resolved = await resolve(request);
    const reservation = await receiver.reserveTargetForPrepare(
      meshName,
      request,
      resolved.envelope,
      resolved.entries,
      resolved.digest
    );
    async function drain(deadline, verified = false, events = []) {
      const host = new ZLinkHostServiceRelocationRuntime({
        ...receiver.options,
        shutdownRequested: () => AbortSignal.abort()
      });
      host.targetStages.set('target', {
        lane: Promise.resolve(),
        phase: 'ready',
        cutoverReceived: verified,
        offer: { reservation },
        staging: { primaryAuthorityKey: key },
        outcome: { settle: (value) => events.push(value) },
        releaseActivation: () => events.push('activation'),
        owner: { abort: async () => events.push('abort') },
        releaseJoinAdmission: () => events.push('admission')
      });
      // Supply the publication decision and capture any adopted authority.
      host.commitTargetReservation = async () => undefined;
      let adopted;
      const finalize = host.finalizeTargetStage.bind(host);
      host.finalizeTargetStage = async (mesh, id, stage, signal, confirmed) => {
        if (confirmed === undefined) return finalize(mesh, id, stage, signal);
        adopted = confirmed;
      };
      await host.drainTargetAttempts(deadline);
      return adopted;
    }
    return {
      envelope: resolved.envelope,
      reservation,
      drain,
      discard: (deadline) => drain(deadline, true),
      commit: () => {
        const stage = {
          phase: 'ready',
          boundaryRelay: [],
          cutoverReceived: true,
          offer: { prepare: request, reservation },
          staging: {
            envelope: resolved.envelope,
            hidden: new Map([
              [
                key.value,
                {
                  actor: {},
                  replayPackets: [
                    {
                      returnResponse: true,
                      source: {
                        ownerId: original.ownerId,
                        ownerLeaseGeneration: original.ownerLeaseGeneration.toString(),
                        nodeRid: source.nodeRid,
                        nodeGeneration: source.nodeLifecycleGeneration.toString(),
                        replyRouteId: '1'
                      },
                      messageFollowContext: { operationId: expectedOperationId }
                    }
                  ]
                }
              ]
            ]),
            primaryAuthorityKey: key
          }
        };
        receiver.targetStages.set(
          `${request.relocation.high}:${request.relocation.low}:${request.targetAttemptGeneration}`,
          stage
        );
        return receiver.commitTargetReservation(stage, reservation);
      }
    };
  }
  return {
    repository,
    source,
    target,
    targetAllocation,
    spot,
    sender,
    original,
    captured,
    key,
    prepare,
    resolve,
    prepareAttempt,
    leaseTtl,
    readAuthority: () => repository.readAuthority(key),
    advanceTime: (milliseconds) => {
      now += milliseconds;
    },
    inventoryAccesses,
    digest: captured.relocation.sourceInventorySha256,
    expectedDigest: sourceDigest(original.storeVersion.value),
    expectedOperationId,
    captureAccesses,
    captureNext: (nextId) =>
      sender.relocateStandaloneActor(
        meshName,
        state,
        target,
        target.applicationVersion,
        undefined,
        undefined,
        nextId
      )
  };
}

test('standalone Actor target follows Location runtime §10', async () => {
  const { repository, sender, original, captureNext, prepareAttempt, readAuthority } =
    await standaloneActorFixture();
  const attempt = await prepareAttempt();
  const prepared = await readAuthority();
  const exchange = repository.compareExchangeAuthority.bind(repository);
  const versions = [];
  repository.compareExchangeAuthority = async (...args) => {
    versions.push(args[1].value);
    if (versions.length === 1) return { kind: 'conflict', current: prepared };
    return exchange(...args);
  };
  await attempt.discard(AbortSignal.abort());
  assert.deepEqual(versions, []);
  await attempt.discard();
  const current = await readAuthority();
  assert.equal(current.relocation.phase, 'aborted');
  assert.deepEqual(versions, [prepared.storeVersion.value, prepared.storeVersion.value]);
  assert.deepEqual(current.relocation.target, prepared.relocation.target);
  assert.equal(current.ownerId, prepared.ownerId);

  const nextId = '76477152-65a1-421a-b551-c3a53cb599df';
  assert.equal(
    await sender.releaseSourceAuthority(attempt.envelope, original, async () => {
      await captureNext(nextId);
    }),
    true
  );
  const later = await readAuthority();
  assert.equal(later.relocation.relocationId, nextId);
  assert.equal(later.relocation.phase, 'captured');
  await attempt.discard();
  assert.equal((await readAuthority()).storeVersion.value, later.storeVersion.value);
});

test('standalone Actor attempt follows Location runtime §10', async () => {
  const { fixture } = require('./helpers/relocation-session-target');
  const { repository, prepareAttempt, readAuthority } = await standaloneActorFixture();
  const first = await prepareAttempt();
  const f = fixture();
  f.connect();
  f.runtime.options.locationStore = () => repository;
  const assembly = f.runtime.targetAssemblies.get('attempt');
  f.runtime.reserveTargetForPrepare = async () => first.reservation;
  await f.prepareTarget();
  const failure = new Error('Restore failed');
  f.runtime.reserveTargetForPrepare = async () => {
    throw failure;
  };
  f.runtime.targetAssemblies.set('next', assembly);
  await assert.rejects(
    f.runtime.handlePrepareControl(
      'mesh',
      'next',
      { ...f.prepare, targetAttemptGeneration: 2n },
      'source'
    ),
    failure
  );
  await f.runtime.drainTargetAttempts();
  const current = await readAuthority();
  assert.equal(current.relocation.target.attemptGeneration, 1n);
  assert.equal(current.relocation.phase, 'aborted');
});

test('standalone Actor target respects Location runtime §9.1', async () => {
  const fixture = await standaloneActorFixture();
  const first = await fixture.prepareAttempt();
  const second = await fixture.prepareAttempt({ ...fixture.prepare, targetAttemptGeneration: 2n });
  const latest = await fixture.readAuthority();
  await first.discard();
  assert.equal((await fixture.readAuthority()).storeVersion.value, latest.storeVersion.value);
  await assertCommitted(fixture, second);
  const committed = await fixture.readAuthority();
  assert.equal((await second.discard())?.storeVersion.value, committed.storeVersion.value);
  assert.equal((await fixture.readAuthority()).storeVersion.value, committed.storeVersion.value);
});

test('standalone Actor drain follows Host relocation §14', async () => {
  const { prepareAttempt, readAuthority } = await standaloneActorFixture();
  const attempt = await prepareAttempt();
  await attempt.drain();
  assert.equal((await readAuthority()).relocation.phase, 'aborted');
});

test('standalone Actor host follows Location runtime §10', async () => {
  const { repository, prepareAttempt, readAuthority } = await standaloneActorFixture();
  const attempt = await prepareAttempt();
  const prepared = await readAuthority();
  let submitted = 0;
  let reads = 0;
  let respond;
  const blocked = new Promise((resolve) => {
    respond = resolve;
  });
  repository.compareExchangeAuthority = async () => {
    submitted += 1;
    await blocked;
    return { kind: 'conflict', current: prepared };
  };
  const read = repository.readAuthority.bind(repository);
  repository.readAuthority = async (...args) => {
    reads += 1;
    return read(...args);
  };
  const deadline = new AbortController();
  let finished = false;
  const drained = attempt.drain(deadline.signal).then(() => {
    finished = true;
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(submitted, 1);
  assert.equal(finished, false);
  deadline.abort();
  await drained;
  respond();
  await new Promise((resolve) => setImmediate(resolve));
  await attempt.drain(deadline.signal);
  assert.equal(submitted, 1);
  assert.equal(reads, 0);
});

test('standalone Actor publication follows Host relocation §14', { timeout: 5000 }, async () => {
  const { repository, prepareAttempt } = await standaloneActorFixture();
  const attempt = await prepareAttempt();
  const events = [];
  let submitted = 0;
  let respond;
  repository.compareExchangeAuthority = () => {
    ++submitted;
    return new Promise((resolve) => {
      respond = resolve;
    });
  };
  const deadline = new AbortController();
  const terminal = attempt.drain(deadline.signal, true, events);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(submitted, 1);
  assert.deepEqual(events, []);
  deadline.abort();
  await terminal;
  assert.deepEqual(events, [false, 'activation', 'abort', 'admission']);
  respond({ kind: 'conflict' });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(submitted, 1);
});

test('standalone Actor settlement follows Location runtime §10', async () => {
  const { repository, prepareAttempt } = await standaloneActorFixture();
  const attempt = await prepareAttempt();
  const events = [];
  const failure = new TypeError('Store failure');
  repository.compareExchangeAuthority = async () => {
    throw failure;
  };
  await assert.rejects(attempt.drain(undefined, true, events), failure);
  assert.deepEqual(events, [false, 'activation', 'abort', 'admission']);
});
