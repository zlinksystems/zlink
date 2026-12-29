'use strict';
const assert = require('node:assert/strict');
const framework = require('../../../packages/framework/dist');
const internal = require('../../../packages/framework/dist/internal');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const {
  ZLinkLocationStoreRepository
} = require('../../../packages/framework/dist/runtime/locations/location-store-repository');
const {
  ZLinkLocationWriteIntent
} = require('../../../packages/framework/dist/contracts/Locations/Writes');
const {
  ZLinkInstanceActivationAuthority
} = require('../../../packages/framework/dist/runtime/host/instance-activation-authority');
const {
  encodeAuthorityKey
} = require('../../../packages/framework/dist/runtime/locations/authority-key-codec');

const SPOT = 'unfinished-room';
const LEASE_TTL_MS = 60_000;
const FENCING_MARGIN_MS = 1_100;
// Isolation timeout (TTL + 30 s) + fencing margin - TTL.
const RELEASE_WAIT_MS = 30_000 + FENCING_MARGIN_MS;

const touchesAuthority = (wanted) => (request) =>
  request.mutations.some(({ kind, key }) => kind === wanted && key.value.startsWith('authority\0'));
const putsAuthority = touchesAuthority('put');
const deletesAuthority = touchesAuthority('delete');
const expectsNoAuthority = (request) =>
  request.conditions.some(
    ({ kind, key }) => kind === 'missing' && key.value.startsWith('authority\0')
  );
const reservesSpot = (request) => putsAuthority(request) && expectsNoAuthority(request);
const commitsSpot = (request) => putsAuthority(request) && !expectsNoAuthority(request);

async function fixture(
  t,
  provider,
  { spotLimit = 10, meshName = 'mesh', stableTypes = ['room', 'other-room'] } = {}
) {
  let now = 1000;
  let monotonicMs = 0;
  let interceptWrite;
  let failRead;
  let hideRead;
  let holdRead;
  const authorityWrites = [];
  class Provider extends ZLinkInMemoryProviderLocationStore {
    async read(key, signal) {
      if (failRead?.(key) === true) throw new Error('read failed');
      await holdRead?.(key);
      if (hideRead?.(key) === true) return { kind: 'missing', storeNow: date() };
      return super.read(key, signal);
    }
    async write(request, signal) {
      if (putsAuthority(request)) authorityWrites.push(request);
      const apply = () => super.write(request, signal);
      const intercept = interceptWrite;
      if (intercept?.matches(request) !== true) return apply();
      interceptWrite = undefined;
      return intercept.act(apply);
    }
  }
  const date = () => new Date(now);
  const clock = () => monotonicMs;
  const rows = new Provider(date);
  const store = provider
    ? new ZLinkLocationStoreRepository(rows, date, undefined, clock, FENCING_MARGIN_MS)
    : new internal.ZLinkInMemoryLocationStore(date, clock, FENCING_MARGIN_MS);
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
    if (previous !== undefined) await store.removeMeshNode({ meshName, rid }, previous);
    const result = await store.updateMeshNode(
      {
        meshName,
        rid,
        lifecycleGeneration,
        descriptorRevision: 1n,
        endpoint: 'tcp://node',
        objectRole: framework.ZLinkObjectRole.Server,
        placementWeight: 1,
        populationCapacity: {
          actors: { active: 0, reserved: 0, limit: 10 },
          spots: { active: 0, reserved: 0, limit: spotLimit },
          spotTypes: stableTypes.map((stableType) => ({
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
        spotTypes: stableTypes,
        objectCapabilities: stableTypes.map((stableType) => ({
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
  const interceptNextWrite = (matches, act) => {
    interceptWrite = { matches, act };
  };
  async function start(rid, ownerId, lifecycleGeneration = 1n) {
    const host = {
      owner: await claim(rid, ownerId, lifecycleGeneration),
      factories: 0,
      discards: 0,
      /** Runs inside the factory call. */
      async onFactory() {},
      async renewToken() {
        host.owner = await claim(rid, ownerId, lifecycleGeneration);
      }
    };
    const runtime = new internal.ServiceStatefulRuntime(
      { setServiceIngress() {}, topology: { localDescriptor: () => host.descriptor } },
      rid,
      lifecycleGeneration
    );
    runtimes.push(runtime);
    host.runtime = runtime;
    host.shutdown = new AbortController();
    host.authority = new ZLinkInstanceActivationAuthority({
      shutdownSignal: host.shutdown.signal,
      store,
      meshName,
      owner: () => host.owner
    });
    runtime.registerAsyncInstanceActivationAuthority(host.authority);
    runtime.registerInstanceApplicationLifecycle({
      isMaterialized: () => false,
      async materialize() {
        host.factories++;
        await host.onFactory();
      },
      async discard() {
        host.discards++;
      },
      beginTerminal() {},
      async completeTerminal() {
        return false;
      }
    });
    host.record = (spotId = SPOT, stableType = stableTypes[0], operationKind = 'send') => ({
      kind: 'instanceSpot',
      activation: 'missing',
      target: {
        targetSpotId: spotId,
        stableType,
        targetNodeRid: rid,
        targetNodeGeneration: lifecycleGeneration,
        targetMeshName: meshName,
        descriptorVersion: '1'
      },
      sourceNodeRid: 'source',
      sourceNodeGeneration: 1n,
      operationKind,
      operation: { high: 1n, low: ++operations },
      deadlineUnixMs: BigInt(Date.now() + 5000)
    });
    /** Runs one activation and returns what it opened. */
    host.activate = async (spotId, stableType) => {
      let opened;
      await runtime.runMissingInstanceActivation(host.record(spotId, stableType), (activation) => {
        opened = activation;
      });
      return opened;
    };
    /** Gives one message to the node, which joins a pending activation of the same Spot. */
    host.receive = (record, admit) => runtime.activateMissingInstanceAsync(record, admit);
    return host;
  }

  return {
    store,
    start,
    read: (spotId = SPOT) => store.readAuthority(encodeAuthorityKey('instance_spot', spotId)),
    /** The Store that a provider fixture writes its records to. */
    rows,
    endLeases() {
      now += LEASE_TTL_MS + 1;
    },
    passReleaseWait() {
      now += RELEASE_WAIT_MS;
      monotonicMs += RELEASE_WAIT_MS;
    },
    /** Authority records that were submitted, in order. */
    authorityWrites,
    /** Runs `act(apply)` instead of the next matching write. */
    interceptNextWrite,
    /** Fails the next matching write: `reply lost` applies it first, `write failed` does not. */
    failNextWrite(matches, failure) {
      interceptNextWrite(matches, async (apply) => {
        if (failure === 'reply lost') await apply();
        throw new Error(failure);
      });
    },
    failReads(matches) {
      failRead = matches;
    },
    /** Reads of a matching key find nothing, although the row stays. */
    hideReads(matches) {
      hideRead = matches;
    },
    /** `hold` returns what the read of a key waits for. */
    holdReads(hold) {
      holdRead = hold;
    }
  };
}

function withoutStoreTime({ storeNow: _, ...snapshot }) {
  return snapshot;
}

module.exports = {
  LEASE_TTL_MS,
  SPOT,
  commitsSpot,
  deletesAuthority,
  fixture,
  putsAuthority,
  reservesSpot,
  withoutStoreTime
};
