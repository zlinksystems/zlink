const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const {
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/runtime/locations/location-store-repository');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const {
  internalFrameworkErrorKind,
  ZLinkFrameworkInternalErrorKind
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const {
  ZLinkInstanceActivationAuthority
} = require('../../packages/framework/dist/runtime/host/instance-activation-authority');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/internal');
const channelEnvelope = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');

const FENCING_MARGIN_MS = 1_100;
/** Isolation timeout (TTL + 30 s) + fencing margin - TTL. */
const RELEASE_WAIT_MS = 30_000 + FENCING_MARGIN_MS;

async function fixture(
  provider,
  targetPolicy = 'disabled',
  placementTypes = ['room', 'other-room']
) {
  let now = new Date(1000);
  const clock = { monotonicMs: 0 };
  let changeDuringRelease;
  // The in-memory release runs synchronously. Enter the descriptor write through
  // its existing release-delay clock to exercise the row fence before mutation.
  const monotonicNowMs = () => {
    const change = changeDuringRelease;
    if (!provider && change !== undefined) {
      changeDuringRelease = undefined;
      change();
    }
    return clock.monotonicMs;
  };
  let releaseWrite;
  class Provider extends ZLinkInMemoryProviderLocationStore {
    async write(request, signal) {
      if (
        changeDuringRelease !== undefined &&
        request.mutations.some(
          (mutation) => mutation.kind === 'delete' && mutation.key.value.startsWith('authority\0')
        )
      ) {
        const change = changeDuringRelease;
        changeDuringRelease = undefined;
        await change();
        releaseWrite = await super.write(request, signal);
        return releaseWrite;
      }
      return super.write(request, signal);
    }
  }
  const store = provider
    ? new ZLinkLocationStoreRepository(
        new Provider(() => now),
        () => now,
        undefined,
        monotonicNowMs,
        FENCING_MARGIN_MS
      )
    : new internal.ZLinkInMemoryLocationStore(() => now, monotonicNowMs, FENCING_MARGIN_MS);
  const passReleaseWait = () => {
    now = new Date(now.getTime() + RELEASE_WAIT_MS);
    clock.monotonicMs += RELEASE_WAIT_MS;
  };
  async function descriptor(ownerId, rid, leaseTtlMs, policy = 'disabled') {
    const lease = await store.claimOwnerLease(ownerId, leaseTtlMs);
    assert.equal(lease.kind, 'claimed');
    const owner = lease.token;
    const meshNode = {
        meshName: 'mesh',
        rid,
        lifecycleGeneration: ownerId === 'new-owner-a' ? 2n : 1n,
        descriptorRevision: 1n,
        endpoint: 'tcp://node',
        objectRole: framework.ZLinkObjectRole.Server,
        placementWeight: 1,
        populationCapacity: {
          actors: { active: 0, reserved: 0, limit: 1 },
          spots: { active: 0, reserved: 0, limit: 1 },
          spotTypes: [
            { objectKind: 'instance_spot', stableType: 'room', active: 0, reserved: 0, limit: 1 }
          ]
        },
        activationConcurrency: { active: 0, limit: 1 },
        channelWeights: {},
        applicationVersion: 1n,
        spotTypes: ['room'],
        objectCapabilities: [
          {
            objectKind: 'actor',
            stableType: 'player',
            policy: 'disabled',
            hasSnapshotAdapter: false,
            limit: 0
          },
          {
            objectKind: 'instance_spot',
            stableType: 'room',
            policy,
            hasSnapshotAdapter: policy === 'snapshot',
            limit: 1
          }
        ],
        state: framework.ZLinkFrameworkRuntimeState.Serving,
        securityIdentity: 'test',
        ownerId,
        leaseGeneration: owner.leaseGeneration,
        updatedAt: now
      };
    const claim = () =>
      store.updateMeshNode(meshNode, internal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim);
    // The descriptor of the ended owner is still there.
    if (ownerId === 'new-owner-a') {
      await assert.rejects(
        claim(),
        (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
      );
      passReleaseWait();
    }
    const result = await claim();
    assert.equal(result.status, internal.ZLinkLocationWriteStatus.Stored);
    return owner;
  }
  const oldOwner = await descriptor('old-owner', 'node-a', 30_000);
  const oldTarget = {
    meshName: 'mesh',
    nodeRid: 'node-a',
    nodeLifecycleGeneration: 1n,
    owner: oldOwner
  };
  const key = encodeAuthorityKey('instance_spot', 'ended-room');
  const identity = {
    stableType: 'room',
    spotId: 'ended-room',
    ownerId: oldOwner.ownerId,
    ownerLeaseGeneration: oldOwner.leaseGeneration,
    ownerMeshName: oldTarget.meshName,
    ownerNodeRid: oldTarget.nodeRid,
    ownerNodeGeneration: oldTarget.nodeLifecycleGeneration
  };
  const request = {
    key: { kind: 'instance_spot', globalId: 'ended-room' },
    intent: { stableType: 'room' },
    target: oldTarget,
    creatingPayload: internal.encodeServiceInstanceAuthorityPayload({
      ...identity,
      state: 'coldActivating'
    }),
    capacity: {
      actors: 0,
      spots: 1,
      spotType: { objectKind: 'instance_spot', stableType: 'room', count: 1 }
    }
  };
  const reserved = await store.reserve(request);
  assert.equal(reserved.kind, 'reserved');
  const committed = await store.commit({
    key: request.key,
    target: oldTarget,
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    readyPayload: internal.encodeServiceInstanceAuthorityPayload({
      ...identity,
      state: 'ready'
    })
  });
  assert.equal(committed.kind, 'committed');
  now = new Date(32000);
  const owners = { 'node-b': await descriptor('new-owner-b', 'node-b', 300_000) };
  await assert.rejects(
    store.reserve({ ...request, target: { ...oldTarget, nodeRid: 'node-b', owner: owners['node-b'] } }),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  // The record names the same ended token as the descriptor, so both waits end here.
  owners['node-a'] = await descriptor('new-owner-a', 'node-a', 120_000);
  let factories = 0;
  const runtimes = [];
  function activation(rid) {
    const runtime = new ServiceStatefulRuntime(
      { setServiceIngress() {}, topology: { localDescriptor: () => undefined } },
      rid,
      rid === 'node-a' ? 2n : 1n
    );
    runtimes.push(runtime);
    const target = {
      targetSpotId: 'ended-room',
      stableType: 'room',
      targetNodeRid: rid,
      targetNodeGeneration: rid === 'node-a' ? 2n : 1n,
      targetMeshName: 'mesh',
      descriptorVersion: '1'
    };
    const authority = new ZLinkInstanceActivationAuthority({
      store,
      meshName: 'mesh',
      owner: () => owners[rid],
    });
    runtime.registerAsyncInstanceActivationAuthority(authority);
    runtime.registerInstanceApplicationLifecycle({
      isMaterialized: () => false,
      async materialize() {
        factories++;
      },
      async discard() {},
      beginTerminal() {},
      async completeTerminal() {
        return false;
      }
    });
    const deadlineUnixMs = BigInt(Date.now() + 5000);
    const record = {
      kind: 'instanceSpot',
      activation: 'missing',
      target,
      sourceNodeRid: 'source',
      sourceNodeGeneration: 1n,
      operationKind: 'send',
      operation: { high: 1n, low: rid === 'node-a' ? 1n : 2n },
      deadlineUnixMs
    };
    return async () => {
      let activated;
      await runtime.runMissingInstanceActivation(record, (activation) => {
        activated = activation;
      });
      return activated;
    };
  }
  const resolver = new internal.ZLinkAuthoritySpotRouteResolver(store, (name) => name, undefined, {
    ownerTokenLeaseDeadlineMs: async () => -Infinity
  });
  let routed = 0;
  const selected = [];
  const transport = new internal.ZLinkHostSpotAddressTransport({
    resolver: () => resolver,
    routed: {
      async sendToSpot() {
        routed++;
        assert.fail('expired Ready must not route');
      }
    },
    meshNames: () => ['mesh', 'other'],
    meshNode: (name) => ({
      instanceSpotPlacementTypes: () => placementTypes,
      selectObjectPlacement(type) {
        selected.push({ name, type });
        return {
          kind: 'selected',
          target: { targetNodeRid: 'node-a', targetNodeGeneration: 1n, descriptorVersion: '1' }
        };
      },
      async requestToMissingInstanceSpot(target, encoded) {
        assert.equal(target.targetMeshName, 'mesh');
        assert.equal(target.stableType, 'room');
        await activate();
        return {
          terminalResult: 0,
          failureCode: 0,
          parts: channelEnvelope
            .encodeChannelReplyParts(
              channelEnvelope.decodeChannelEnvelope(encoded.map(ZLinkBufferMessage.from)).header,
              { generation: 'new' }
            )
            .map(ZLinkBufferMessage.from)
        };
      },
      async sendToMissingInstanceSpot(target) {
        assert.equal(target.targetMeshName, 'mesh');
        assert.equal(target.stableType, 'room');
        await activate();
        return 0;
      }
    }),
    completions: () => ({
      submit(operation) {
        return operation();
      }
    }),
    defaultRequestTimeoutMs: 5000
  });
  const activate = activation('node-a');
  return {
    store,
    key,
    before: committed.ready,
    passReleaseWait,
    owners,
    /** Ends the lease of node-a. The creating client is another host with its own lease. */
    async expireActorOwner() {
      now = new Date(152_001);
      assert.equal((await store.claimOwnerLease('client', 300_000)).kind, 'claimed');
    },
    removeFactoryTargetDuringRelease() {
      changeDuringRelease = () =>
        store.removeMeshNode({ meshName: 'mesh', rid: 'node-b' }, owners['node-b']);
    },
    get releaseWrite() {
      return releaseWrite;
    },
    activation,
    activate,
    resolver,
    transport,
    selected,
    get factories() {
      return factories;
    },
    get routed() {
      return routed;
    },
    close() {
      for (const runtime of runtimes) runtime.close();
    }
  };
}

for (const provider of [false, true]) {
  const label = provider ? 'provider' : 'in-memory';
  test(`${label}: ended Ready release does not depend on a placement target`, async () => {
    const f = await fixture(provider);
    try {
      f.removeFactoryTargetDuringRelease();
      assert.equal(
        await f.store.releaseEndedReservation(f.key, f.before.storeVersion.value, undefined, {
          key: { kind: 'instance_spot', globalId: 'ended-room' },
          intent: { stableType: 'room' }
        }),
        true
      );
      if (provider) assert.equal(f.releaseWrite.kind, 'applied');
      assert.equal((await f.store.readAuthority(f.key)).kind, 'missing');
      const nodes = (await f.store.listMeshNodes('mesh')).items;
      assert.equal(nodes.length, 1);
      assert.equal(nodes[0].populationCapacity.spots.active, 0);
    } finally {
      f.close();
    }
  });

  for (const hasTarget of [true, false])
  test(`${label}: Actor GetOrCreate releases an ended Actor (placement target=${hasTarget})`, async () => {
    const f = await fixture(provider);
    try {
      const { ZLinkActorPlacementCoordinator } = require(
        '../../packages/framework/dist/runtime/host/actor-placement-coordinator'
      );
      const { ZLinkRuntimeTaskErrorSink, ZLinkRuntimeTaskRunner } = require(
        '../../packages/framework/dist/runtime/execution'
      );
      const target = (nodeRid, sourceNodeRid) => ({
        meshName: 'mesh',
        nodeRid,
        nodeGeneration: nodeRid === 'node-a' ? 2n : 1n,
        entrySpotId: nodeRid + '-entry',
        owner: f.owners[nodeRid],
        isLocal: nodeRid === sourceNodeRid,
        sourceNodeRid,
        sourceNodeGeneration: 1n
      });
      let currentTarget;
      const server = new ZLinkActorPlacementCoordinator({
        store: f.store,
        targetHost: () =>
          currentTarget === undefined
            ? undefined
            : {
                meshName: 'mesh',
                nodeRid: currentTarget.nodeRid,
                nodeGeneration: currentTarget.nodeGeneration,
                entrySpotId: currentTarget.entrySpotId,
                owner: () => currentTarget.owner,
                state: () => 1,
                canHostActor: () => true
              }
      });
      const calls = [];
      const remoteCreate = (meshName, rid, request, payload) => {
        currentTarget = target(rid, request.sourceNodeRid);
        return server.handleRemoteCreate(
          { ...request, correlation: 1n },
          payload.payload,
          async (_payload, authority) => {
            calls.push(rid);
            return {
              result: 'created',
              actor: { actorId: 'player-1', nodeRid: rid, objectGeneration: authority.objectGeneration },
              entrySpotId: rid + '-entry',
              entrySpotGeneration: 1n
            };
          },
          new AbortController().signal,
          meshName
        );
      };
      const leaseTracker = {
        async isOwnerTokenLive(owner) {
          const lease = await f.store.readOwnerLease(owner.ownerId);
          return lease.kind === 'found' && lease.token.leaseGeneration === owner.leaseGeneration &&
            lease.leaseExpiresAt > lease.storeNow;
        }
      };
      const old = new ZLinkActorPlacementCoordinator({
        store: f.store,
        leaseTracker,
        target: async () => target('node-a', 'node-a'),
        remoteCreate
      });
      const before = await old.create('player-1', 'player', false, 'mesh', Buffer.alloc(0), 1000);
      const actorKey = encodeAuthorityKey('actor', 'player-1');
      const ready = await f.store.readAuthority(actorKey);
      await f.expireActorOwner();
      if (!hasTarget) {
        const client = new ZLinkActorPlacementCoordinator({
          store: f.store,
          leaseTracker,
          target: async () => undefined,
          remoteCreate
        });
        const create = (type) => client.create('player-1', type, false, 'mesh', Buffer.alloc(0), 1000);
        await assert.rejects(create('player'), {
          kind: framework.ZLinkFrameworkErrorKind.Unavailable
        });
        f.passReleaseWait();
        await assert.rejects(create('other-player'), {
          kind: framework.ZLinkFrameworkErrorKind.TypeMismatch
        });
        const { storeNow: _, ...retained } = await f.store.readAuthority(actorKey);
        const { storeNow: __, ...original } = ready;
        assert.deepEqual(retained, original);
        await assert.rejects(create('player'), {
          kind: framework.ZLinkFrameworkErrorKind.Unavailable
        });
        assert.equal((await f.store.readAuthority(actorKey)).kind, 'missing');
        const node = (await f.store.listMeshNodes('mesh')).items.find(({ rid }) => rid === 'node-a');
        assert.equal(node.populationCapacity.actors.active, 0);
        assert.deepEqual(calls, ['node-a']);
        return;
      }
      let selections = 0;
      const client = new ZLinkActorPlacementCoordinator({
        store: f.store,
        leaseTracker,
        target: async () => {
          selections++;
          return target('node-b', 'client');
        },
        remoteCreate
      });
      const manager = new internal.DefaultZLinkActorManager({
        placementCreate: (id, type, createOnly, options, signal) =>
          client.create(id, type, createOnly, options.meshName, Buffer.alloc(0), 1000, signal)
      }, new ZLinkRuntimeTaskRunner(new ZLinkRuntimeTaskErrorSink(), new AbortController().signal));
      const getOrCreate = () => manager.getOrCreate('player-1', 'player').inMesh('mesh').submit();
      await assert.rejects(getOrCreate, { kind: framework.ZLinkFrameworkErrorKind.Unavailable });
      f.passReleaseWait();
      const after = await getOrCreate();
      assert.equal(after.status, 'created');
      assert.equal(after.actor.nodeRid, 'node-b');
      assert.ok(after.actor.objectGeneration > before.actor.objectGeneration);
      assert.deepEqual(calls, ['node-a', 'node-b']);
      // Location runtime §6.1: the record is released before a target is chosen.
      assert.equal(selections, 1);
    } finally {
      f.close();
    }
  });

  test(`${label}: expired steady Ready Instance intent recreates once using stored type and Mesh`, async () => {
    const f = await fixture(provider);
    try {
      class Notice {}
      const result = await f.transport.sendToSpotAddress('ended-room', new Notice(), {
        instanceSpot: true
      });
      assert.equal(result.status, ZLinkSubmitStatus.Submitted);
      const after = await f.store.readAuthority(f.key);
      assert.ok(after.objectGeneration > f.before.objectGeneration);
      assert.equal(f.factories, 1);
      assert.equal(f.routed, 0);
      assert.deepEqual(f.selected, [{ name: 'mesh', type: 'room' }]);
      // The same node's capacity limit is one: Reserve and Commit can only
      // succeed if the old active allocation was returned by the release batch.
      assert.equal(after.allocation.state, 'active');
    } finally {
      f.close();
    }
  });
  test(`${label}: cold activation joins the same target's live Ready Spot`, async () => {
    const f = await fixture(provider);
    try {
      const first = await f.activate();
      const before = await f.store.readAuthority(f.key);
      const second = await f.activate();
      assert.equal(second.spot, first.spot);
      assert.deepEqual(second.route, first.route);
      assert.equal(f.factories, 1);
      assert.deepEqual(await f.store.readAuthority(f.key), before);
    } finally {
      f.close();
    }
  });
  test(`${label}: a declined release uses a fresh authority read`, async () => {
    const f = await fixture(provider);
    try {
      const snapshot = await f.store.readAuthority(f.key);
      let reads = 0;
      const authority = new ZLinkInstanceActivationAuthority({
        store: {
          async readAuthority() {
            return ++reads === 1 ? snapshot : { kind: 'missing' };
          },
          async releaseEndedReservation() {
            return false;
          }
        },
        meshName: 'mesh',
        owner: () => undefined,
      });
      assert.deepEqual(
        await authority.read(
          {
            targetSpotId: 'ended-room',
            stableType: 'room',
            targetNodeRid: 'node-a',
            targetNodeGeneration: 1n
          },
          true
        ),
        { kind: 'missing' }
      );
      assert.equal(reads, 2);
      assert.equal(f.factories, 0);
    } finally {
      f.close();
    }
  });
  test(`${label}: expired Ready request uses cold activation under its original deadline`, async () => {
    const f = await fixture(provider);
    try {
      class Lookup {}
      const reply = await f.transport.requestToSpotAddress('ended-room', new Lookup(), {
        instanceSpot: true
      });
      assert.equal(reply.generation, 'new');
      assert.equal(f.factories, 1);
      assert.ok((await f.store.readAuthority(f.key)).objectGeneration > f.before.objectGeneration);
    } finally {
      f.close();
    }
  });
  for (const policy of ['recreate', 'snapshot'])
    test(`${label}: an ended Instance Spot is created again under policy ${policy}`, async () => {
      const f = await fixture(provider, policy);
      try {
        class Notice {}
        const result = await f.transport.sendToSpotAddress('ended-room', new Notice(), {
          instanceSpot: true
        });
        assert.equal(result.status, ZLinkSubmitStatus.Submitted);
        assert.deepEqual(f.selected, [{ name: 'mesh', type: 'room' }]);
        assert.equal(f.factories, 1);
        const after = await f.store.readAuthority(f.key);
        assert.ok(after.objectGeneration > f.before.objectGeneration);
      } finally {
        f.close();
      }
    });
  test(`${label}: expired Ready without an eligible source target stays Unavailable`, async () => {
    const f = await fixture(provider, 'disabled', []);
    try {
      const before = await f.store.readAuthority(f.key);
      class Notice {}
      assert.equal(
        (await f.transport.sendToSpotAddress('ended-room', new Notice(), { instanceSpot: true }))
          .status,
        ZLinkSubmitStatus.RouteNotConnected
      );
      await assert.rejects(
        f.transport.requestToSpotAddress('ended-room', new Notice(), { instanceSpot: true }),
        (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
      );
      assert.equal(f.factories, 0);
      assert.deepEqual(await f.store.readAuthority(f.key), before);
    } finally {
      f.close();
    }
  });
  test(`${label}: ordinary message and Find do not release an expired Ready`, async () => {
    const f = await fixture(provider);
    try {
      await assert.rejects(
        f.transport.sendToSpotAddress('ended-room', {}, {}),
        (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
      );
      await assert.rejects(
        f.resolver.resolve('ended-room'),
        (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
      );
      const { storeNow: _, ...retained } = await f.store.readAuthority(f.key);
      const { storeNow: __, ...original } = f.before;
      assert.deepEqual(retained, original);
      assert.equal(f.factories, 0);
      assert.equal(f.selected.length, 0);
    } finally {
      f.close();
    }
  });
  test(`${label}: explicit type mismatch preserves expired authority`, async () => {
    const f = await fixture(provider);
    try {
      const before = await f.store.readAuthority(f.key);
      await assert.rejects(
        f.transport.sendToSpotAddress(
          'ended-room',
          {},
          { instanceSpot: true, instanceSpotType: 'other-room' }
        ),
        (error) =>
          internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.SpotTypeMismatch
      );
      assert.deepEqual(await f.store.readAuthority(f.key), before);
      assert.equal(f.factories, 0);
      assert.equal(f.selected.length, 0);
    } finally {
      f.close();
    }
  });
  test(`${label}: two targets compete for one successor; loser is Unavailable`, async () => {
    const f = await fixture(provider);
    try {
      const results = await Promise.allSettled([f.activate(), f.activation('node-b')()]);
      assert.equal(results.filter((result) => result.status === 'fulfilled').length, 1);
      const loser = results.find((result) => result.status === 'rejected');
      assert.equal(loser.reason.kind, framework.ZLinkFrameworkErrorKind.Unavailable);
      assert.equal(f.factories, 1);
      const after = await f.store.readAuthority(f.key);
      assert.ok(after.objectGeneration > f.before.objectGeneration);
    } finally {
      f.close();
    }
  });
}
