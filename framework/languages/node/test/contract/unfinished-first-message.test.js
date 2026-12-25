'use strict';
// Location runtime §6.1, §7.1, §10: a Ready Instance Spot whose first message never finished is
// released like any other ended record, and the message that it stored is not run again.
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
  ZLinkLocationWriteIntent
} = require('../../packages/framework/dist/contracts/Locations/Writes');
const {
  ZLinkInstanceActivationAuthority
} = require('../../packages/framework/dist/runtime/host/instance-activation-authority');
const {
  ZLinkRequestSourceResolver
} = require('../../packages/framework/dist/runtime/locations/request-source-resolver');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  encodeApplicationPayload
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');

const { ZLinkFrameworkErrorKind } = framework;
const unavailable = { kind: ZLinkFrameworkErrorKind.Unavailable };
const SPOT = 'unfinished-room';
const KEY = encodeAuthorityKey('instance_spot', SPOT);
/** Longer than the release wait, so a lease claimed after `endLeases` outlives one wait. */
const LEASE_TTL_MS = 60_000;
const FENCING_MARGIN_MS = 1_100;
/** Isolation timeout (TTL + 30 s) + fencing margin - TTL. */
const RELEASE_WAIT_MS = 30_000 + FENCING_MARGIN_MS;

async function fixture(t, provider, { spotLimit = 10 } = {}) {
  let now = 1000;
  let monotonicMs = 0;
  let failWrite;
  let failRead;
  class Provider extends ZLinkInMemoryProviderLocationStore {
    async read(key, signal) {
      if (failRead?.(key) === true) throw new Error('read failed');
      return super.read(key, signal);
    }
    async write(request, signal) {
      const failure = failWrite?.(request);
      if (failure === undefined) return super.write(request, signal);
      failWrite = undefined;
      if (failure === 'reply lost') await super.write(request, signal);
      throw new Error(failure);
    }
  }
  const date = () => new Date(now);
  const clock = () => monotonicMs;
  const store = provider
    ? new ZLinkLocationStoreRepository(
        new Provider(date),
        date,
        undefined,
        clock,
        FENCING_MARGIN_MS
      )
    : new internal.ZLinkInMemoryLocationStore(date, clock, FENCING_MARGIN_MS);
  const messages = new Map();
  let deleteMessage;
  const relocationStore = {
    async put(reference, bytes) {
      messages.set(reference.value, Buffer.from(bytes));
      return { kind: 'stored', storeNow: date(), expiresAt: new Date(now + 60_000) };
    },
    async read(reference) {
      const bytes = messages.get(reference.value);
      return bytes === undefined
        ? { kind: 'missing', storeNow: date() }
        : { kind: 'found', bytes, storeNow: date(), expiresAt: new Date(now + 60_000) };
    },
    async delete(reference) {
      await deleteMessage?.(reference.value);
      messages.delete(reference.value);
    }
  };
  const published = new Map();
  const runtimes = [];
  t.after(() => {
    for (const runtime of runtimes) runtime.close();
  });

  /** Publishes one node lifecycle under a new owner token. */
  async function claim(rid, ownerId, lifecycleGeneration) {
    const lease = await store.claimOwnerLease(ownerId, LEASE_TTL_MS);
    assert.equal(lease.kind, 'claimed');
    const previous = published.get(rid);
    if (previous !== undefined) await store.removeMeshNode({ meshName: 'mesh', rid }, previous);
    const result = await store.updateMeshNode(
      {
        meshName: 'mesh',
        rid,
        lifecycleGeneration,
        descriptorRevision: 1n,
        endpoint: 'tcp://node',
        objectRole: framework.ZLinkObjectRole.Server,
        placementWeight: 1,
        populationCapacity: {
          actors: { active: 0, reserved: 0, limit: 10 },
          spots: { active: 0, reserved: 0, limit: spotLimit },
          spotTypes: ['room', 'other-room'].map((stableType) => ({
            objectKind: 'instance_spot',
            stableType,
            active: 0,
            reserved: 0,
            limit: spotLimit
          }))
        },
        activationConcurrency: { active: 0, limit: 10 },
        channelWeights: {},
        applicationVersion: 1n,
        spotTypes: ['room', 'other-room'],
        objectCapabilities: ['room', 'other-room'].map((stableType) => ({
          objectKind: 'instance_spot',
          stableType,
          policy: 'recreate',
          hasSnapshotAdapter: false,
          limit: spotLimit
        })),
        state: framework.ZLinkFrameworkRuntimeState.Serving,
        securityIdentity: 'test',
        ...lease.token,
        updatedAt: date()
      },
      ZLinkLocationWriteIntent.NewClaim
    );
    assert.equal(result.status, internal.ZLinkLocationWriteStatus.Stored);
    published.set(rid, lease.token);
    return lease.token;
  }

  let operations = 0n;
  async function start(rid, ownerId, lifecycleGeneration = 1n) {
    const host = {
      owner: await claim(rid, ownerId, lifecycleGeneration),
      factories: 0,
      async renewToken() {
        host.owner = await claim(rid, ownerId, lifecycleGeneration);
      }
    };
    const runtime = new internal.ServiceStatefulRuntime(
      { setServiceIngress() {}, topology: { localDescriptor: () => undefined } },
      rid,
      lifecycleGeneration
    );
    runtimes.push(runtime);
    host.authority = new ZLinkInstanceActivationAuthority({
      store,
      relocationStore,
      meshName: 'mesh',
      owner: () => host.owner
    });
    runtime.registerAsyncInstanceActivationAuthority(host.authority);
    runtime.registerInstanceApplicationLifecycle({
      isMaterialized: () => false,
      async materialize() {
        host.factories++;
      },
      async discard() {},
      beginTerminal() {},
      async completeTerminal() {
        return false;
      }
    });
    host.record = (spotId = SPOT, stableType = 'room') => ({
      kind: 'instanceSpot',
      activation: 'missing',
      target: {
        targetSpotId: spotId,
        stableType,
        targetNodeRid: rid,
        targetNodeGeneration: lifecycleGeneration,
        targetMeshName: 'mesh',
        descriptorVersion: '1'
      },
      sourceNodeRid: 'source',
      sourceNodeGeneration: 1n,
      operationKind: 'send',
      operation: { high: 1n, low: ++operations },
      deadlineUnixMs: BigInt(Date.now() + 5000)
    });
    host.payload = encodeApplicationPayload({
      packetName: 'Notice',
      contentType: 'application/json',
      payload: Buffer.from('{}')
    });
    host.activation = () => ({
      ...host.record(),
      targetMeshName: 'mesh',
      applicationPayloadFrame: host.payload
    });
    host.activate = (spotId, stableType) =>
      runtime.runMissingInstanceActivation(host.record(spotId, stableType), host.payload);
    return host;
  }

  return {
    store,
    messages,
    start,
    read: () => store.readAuthority(KEY),
    /** The Ready record names the message that its activation stored. */
    async storedReference() {
      const current = await store.readAuthority(KEY);
      assert.equal(current.kind, 'snapshot');
      return (
        current.pendingCreation?.requestContentReference ??
        internal.decodeServiceInstanceAuthorityPayload(current.payload).activationRecovery
          ?.reference
      );
    },
    endLeases() {
      now += LEASE_TTL_MS + 1;
    },
    passReleaseWait() {
      now += RELEASE_WAIT_MS;
      monotonicMs += RELEASE_WAIT_MS;
    },
    onDelete(callback) {
      deleteMessage = callback;
    },
    /** Fails the next matching write: `reply lost` applies it first, `write failed` does not. */
    failNextWrite(matches, failure) {
      failWrite = (request) => (matches(request) ? failure : undefined);
    },
    failReads(matches) {
      failRead = matches;
    }
  };
}

/** Nobody waits for the deletion of a released message, so the tests do. */
async function eventually(condition) {
  for (let turn = 0; turn < 100 && !condition(); turn++)
    await new Promise((resolve) => setImmediate(resolve));
  assert.equal(condition(), true);
}

function withoutStoreTime({ storeNow: _, ...snapshot }) {
  return snapshot;
}

const deletesAuthority = (request) =>
  request.mutations.some(
    ({ kind, key }) => kind === 'delete' && key.value.startsWith('authority\0')
  );
const putsAuthority = (request) =>
  request.mutations.some(({ kind, key }) => kind === 'put' && key.value.startsWith('authority\0'));

for (const provider of [false, true]) {
  const label = provider ? 'provider' : 'in-memory';

  test(`${label}: the ID of a killed host is free after the release wait`, async (t) => {
    const f = await fixture(t, provider);
    const old = await f.start('node-a', 'owner-1');
    const first = await old.activate();
    const oldMessage = await f.storedReference();
    f.endLeases();
    const restarted = await f.start('node-a', 'owner-2', 2n);
    const before = withoutStoreTime(await f.read());

    for (let attempt = 0; attempt < 3; attempt++)
      await assert.rejects(restarted.activate(), unavailable);
    // A refused request keeps neither the record nor a message of its own.
    assert.deepEqual(withoutStoreTime(await f.read()), before);
    assert.deepEqual([...f.messages.keys()], [oldMessage]);

    f.passReleaseWait();
    const second = await restarted.activate();
    assert.ok(second.route.objectGeneration > first.route.objectGeneration);
    assert.equal(restarted.factories, 1);
    await eventually(() => !f.messages.has(oldMessage));
    assert.deepEqual([...f.messages.keys()], [await f.storedReference()]);

    // The old handler ends now. Its completion belongs to the released incarnation.
    const successor = withoutStoreTime(await f.read());
    await assert.rejects(
      old.authority.complete(old.record().target, first.route),
      /authority changed before inbox release/
    );
    assert.deepEqual(withoutStoreTime(await f.read()), successor);
    assert.equal(f.messages.size, 1);
  });

  test(`${label}: a process that got a new owner token does not continue its old record`, async (t) => {
    const f = await fixture(t, provider);
    const host = await f.start('node-a', 'owner-1');
    const first = await host.activate();
    const oldMessage = await f.storedReference();
    f.endLeases();
    await host.renewToken();
    await assert.rejects(host.activate(), unavailable);
    f.passReleaseWait();
    const second = await host.activate();
    assert.notEqual(second.spot, first.spot);
    assert.ok(second.route.objectGeneration > first.route.objectGeneration);
    assert.equal(host.factories, 2);
    await eventually(() => !f.messages.has(oldMessage));
    assert.equal(f.messages.size, 1);
  });

  test(`${label}: a live owner keeps its unfinished record`, async (t) => {
    const f = await fixture(t, provider);
    const owner = await f.start('node-a', 'owner-1');
    await owner.activate();
    const before = withoutStoreTime(await f.read());
    const other = await f.start('node-b', 'owner-2');
    f.passReleaseWait();
    await assert.rejects(other.activate(), unavailable);
    assert.deepEqual(withoutStoreTime(await f.read()), before);
    assert.equal(other.factories, 0);
    assert.deepEqual([...f.messages.keys()], [await f.storedReference()]);
  });

  test(`${label}: another type leaves the ended record as it is`, async (t) => {
    const f = await fixture(t, provider);
    await (await f.start('node-a', 'owner-1')).activate();
    f.endLeases();
    const restarted = await f.start('node-a', 'owner-2', 2n);
    await assert.rejects(restarted.activate(), unavailable);
    f.passReleaseWait();
    const before = withoutStoreTime(await f.read());
    await assert.rejects(restarted.activate(SPOT, 'other-room'), {
      kind: ZLinkFrameworkErrorKind.TypeMismatch
    });
    assert.deepEqual(withoutStoreTime(await f.read()), before);
    assert.equal(restarted.factories, 0);
    assert.deepEqual([...f.messages.keys()], [await f.storedReference()]);
  });

  test(`${label}: an ended record is released after its stored message expired`, async (t) => {
    const f = await fixture(t, provider);
    const host = await f.start('node-a', 'owner-1');
    await host.activate();
    f.messages.clear();
    // A record of the current token still needs its message.
    await assert.rejects(host.authority.read(host.record().target, true, host.activation()), {
      kind: ZLinkFrameworkErrorKind.DataLost
    });
    f.endLeases();
    // The same process lifecycle under a new token does not read the message of the old one.
    await host.renewToken();
    await assert.rejects(host.activate(), unavailable);
    f.passReleaseWait();
    await host.activate();
    assert.equal(host.factories, 2);
  });

  test(`${label}: an ended reservation is released at once with its stored message`, async (t) => {
    const f = await fixture(t, provider);
    const old = await f.start('node-a', 'owner-1');
    // The host ends between its reservation and Ready.
    assert.equal((await old.authority.reserve(old.activation())).kind, 'reserved');
    const oldMessage = await f.storedReference();
    f.endLeases();
    const restarted = await f.start('node-a', 'owner-2', 2n);
    await restarted.activate();
    assert.equal(restarted.factories, 1);
    await eventually(() => !f.messages.has(oldMessage));
    assert.deepEqual([...f.messages.keys()], [await f.storedReference()]);
  });

  for (const failure of ['fails', 'never ends'])
    test(`${label}: a request succeeds when the deletion of the old message ${failure}`, async (t) => {
      const f = await fixture(t, provider);
      await (await f.start('node-a', 'owner-1')).activate();
      const oldMessage = await f.storedReference();
      f.endLeases();
      const restarted = await f.start('node-a', 'owner-2', 2n);
      await assert.rejects(restarted.activate(), unavailable);
      f.passReleaseWait();
      let deletions = 0;
      f.onDelete((reference) => {
        assert.equal(reference, oldMessage);
        deletions++;
        return failure === 'fails'
          ? Promise.reject(new Error('Relocation Store failed'))
          : new Promise(() => undefined);
      });
      await restarted.activate();
      await eventually(() => deletions === 1);
      assert.equal(restarted.factories, 1);
      assert.equal(f.messages.has(oldMessage), true);
    });

  for (const failure of ['fails', 'never ends'])
    test(`${label}: a handled message whose deletion ${failure} does not hold its request`, async (t) => {
      const f = await fixture(t, provider);
      const host = await f.start('node-a', 'owner-1');
      const { route } = await host.activate();
      const message = await f.storedReference();
      f.onDelete(() =>
        failure === 'fails'
          ? Promise.reject(new Error('Relocation Store failed'))
          : new Promise(() => undefined)
      );
      const completed = await host.authority.complete(host.record().target, route);
      assert.equal(completed.objectGeneration, route.objectGeneration);
      assert.equal(await f.storedReference(), undefined);
      assert.deepEqual([...f.messages.keys()], [message]);
    });

  test(`${label}: a full node that comes back creates its ended Spot again`, async (t) => {
    const f = await fixture(t, provider, { spotLimit: 1 });
    await (await f.start('node-a', 'owner-1')).activate();
    const before = await f.read();
    f.endLeases();
    const restarted = await f.start('node-a', 'owner-2', 2n);
    const requestSources = new ZLinkRequestSourceResolver({
      listLiveMeshNodes: async (meshName) => (await f.store.listMeshNodes(meshName)).items,
      remainingOwnerTokenLeaseMs: async () => LEASE_TTL_MS
    });
    const resolver = new internal.ZLinkAuthoritySpotRouteResolver(
      f.store,
      (name) => name,
      undefined,
      { ownerTokenLeaseDeadlineMs: async () => -Infinity }
    );
    const transport = new internal.ZLinkHostSpotAddressTransport({
      resolver: () => resolver,
      requestSources: () => requestSources,
      routed: {
        async sendToSpot() {
          assert.fail('an ended Ready must not route');
        }
      },
      meshNames: () => ['mesh'],
      meshNode: () => ({
        status: () => ({ routingId: 'node-a', lifecycleGeneration: 2n }),
        async sendToMissingInstanceSpot(target) {
          await restarted.activate(target.targetSpotId, target.stableType);
          return 0;
        }
      }),
      completions: () => ({ submit: (operation) => operation() }),
      defaultRequestTimeoutMs: 5000
    });
    class Notice {}
    const send = (spotId) =>
      transport.sendToSpotAddress(spotId, new Notice(), {
        instanceSpot: true,
        instanceSpotType: 'room'
      });
    // The target refuses it, so the release wait has started.
    await assert.rejects(send(SPOT), unavailable);
    assert.deepEqual(withoutStoreTime(await f.read()), withoutStoreTime(before));
    f.passReleaseWait();
    // Only the ended record's own ID may count its room as free.
    await assert.rejects(send('another-room'), unavailable);
    assert.equal((await send(SPOT)).status, ZLinkSubmitStatus.Submitted);
    assert.ok((await f.read()).objectGeneration > before.objectGeneration);
    assert.equal(restarted.factories, 1);
  });
}

test('an unknown release keeps the stored message', async (t) => {
  for (const failure of ['reply lost', 'write failed']) {
    const f = await fixture(t, true);
    await (await f.start('node-a', 'owner-1')).activate();
    const oldMessage = await f.storedReference();
    f.endLeases();
    const restarted = await f.start('node-a', 'owner-2', 2n);
    await assert.rejects(restarted.activate(), unavailable);
    f.passReleaseWait();
    f.failNextWrite(deletesAuthority, failure);
    await assert.rejects(restarted.activate(), unavailable);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal((await f.read()).kind, failure === 'reply lost' ? 'missing' : 'snapshot');
    assert.deepEqual([...f.messages.keys()], [oldMessage]);
    await restarted.activate();
    assert.equal(restarted.factories, 1);
  }
});

test('a lost reservation reply keeps the message that the reservation names', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  f.failNextWrite(putsAuthority, 'reply lost');
  await host.activate();
  assert.equal(host.factories, 1);
  assert.deepEqual([...f.messages.keys()], [await f.storedReference()]);
});

test('a lost reservation reply keeps the message of a record that became Ready', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  const { readAuthority } = f.store;
  f.failNextWrite((request) => {
    if (!putsAuthority(request)) return false;
    // The recovery of this node finishes the reservation before the request reads it again.
    f.store.readAuthority = async (...args) => {
      f.store.readAuthority = readAuthority;
      const creating = await f.read();
      const { target } = host.record();
      const { requestContentReference, requestSha256, requestEncodedSize, reservationId } =
        creating.pendingCreation;
      const committed = await f.store.commit({
        key: { kind: 'instance_spot', globalId: SPOT },
        reservationId,
        expectedStoreVersion: creating.storeVersion.value,
        target: {
          meshName: 'mesh',
          nodeRid: target.targetNodeRid,
          nodeLifecycleGeneration: target.targetNodeGeneration,
          owner: host.owner
        },
        readyPayload: internal.encodeServiceInstanceAuthorityPayload({
          state: 'ready',
          stableType: target.stableType,
          spotId: SPOT,
          ownerId: host.owner.ownerId,
          ownerLeaseGeneration: host.owner.leaseGeneration,
          ownerMeshName: 'mesh',
          ownerNodeRid: target.targetNodeRid,
          ownerNodeGeneration: target.targetNodeGeneration,
          activationRecovery: {
            reference: requestContentReference,
            sha256: requestSha256,
            encodedSize: Number(requestEncodedSize),
            inboxSequence: 1n,
            replayCursor: 0n
          }
        })
      });
      assert.equal(committed.kind, 'committed');
      return f.store.readAuthority(...args);
    };
    return true;
  }, 'reply lost');
  await assert.rejects(host.activate(), unavailable);
  assert.equal((await f.read()).allocation.state, 'active');
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual([...f.messages.keys()], [await f.storedReference()]);
});

test('a reservation write without a result keeps its message', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  f.failNextWrite(putsAuthority, 'write failed');
  await assert.rejects(host.activate(), unavailable);
  // The write may still arrive, so retention owns the message.
  assert.equal((await f.read()).kind, 'missing');
  assert.equal(f.messages.size, 1);
  assert.equal(host.factories, 0);
});

test('a request that fails before its reservation write leaves no message', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  f.failReads((key) => f.messages.size > 0 && key.value.startsWith('mesh-node\0'));
  for (let attempt = 0; attempt < 3; attempt++) {
    await assert.rejects(host.activate(), unavailable);
    assert.equal(f.messages.size, 0);
  }
  f.failReads(undefined);
  await host.activate();
  assert.equal(f.messages.size, 1);
});
