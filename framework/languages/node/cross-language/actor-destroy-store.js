/* SPDX-License-Identifier: Elastic-2.0 */

const assert = require('node:assert/strict');
const {
  ZLinkLocationStoreRepository
} = require('../packages/framework/dist/runtime/locations/location-store-repository');
const {
  encodeAuthorityKey
} = require('../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  decodeActorAuthorityPayload
} = require('../packages/framework/dist/runtime/actors/actor-authority-payload-codec');
const {
  opaqueRecordPreimage,
  routingIdHexSegment
} = require('../packages/framework/dist/runtime/locations/opaque-record-key');
const {
  capacityCounterKey,
  capacityScopeForRidHex
} = require('../packages/framework/dist/runtime/locations/capacity-counters');
const {
  fenceAuthorityWrites
} = require('../packages/framework/dist/runtime/locations/authority-isolation');

const decodeJson = (bytes) => JSON.parse(Buffer.from(bytes).toString('utf8'));

// The condition that holds exactly while the key keeps the state in read.
const requiresState = (key, read) => (condition) =>
  condition.key?.value === key &&
  (read.kind === 'found'
    ? condition.kind === 'version' && condition.expected.value === read.value.version.value
    : condition.kind === 'missing');

function actorPayload(bytes) {
  const payload = decodeActorAuthorityPayload(bytes);
  assert(payload, 'expected a canonical Actor authority payload');
  return payload;
}

class ActorDestroyStore {
  constructor(delegate, args, owner, emit) {
    this.delegate = delegate;
    // Host reads bypass read(), which records only what the Framework reads.
    this.observer = new ZLinkLocationStoreRepository(delegate);
    this.authorityKey = encodeAuthorityKey('actor', args['actor-id']);
    this.actorKey = opaqueRecordPreimage('authority', 'actor', args['actor-id']);
    // The product appends the marker condition to an authority write; take its key from there.
    const [marker] = fenceAuthorityWrites({
      conditions: [],
      mutations: [{ kind: 'delete', key: { value: this.actorKey } }]
    }).conditions;
    this.isolationKey = marker.key.value;
    this.owner = owner;
    this.scenario = args['actor-destroy-scenario'];
    this.emit = emit;
    this.barriers = new Map();
    this.observations = new Set();
  }

  async authority() {
    const row = await this.observer.readAuthority(this.authorityKey);
    if (row.kind === 'missing') return { read: 'Missing' };
    const payload = actorPayload(row.payload);
    const [state, operationKind] = { creating: [0, 1], ready: [1, 0], closing: [2, 3] }[
      payload.state
    ];
    return {
      read: 'Found',
      version: row.storeVersion.value,
      generation: row.objectGeneration,
      state,
      operationKind,
      owner: payload.nodeRid,
      ownerId: row.ownerId,
      ownerGeneration: row.authorityOwnerGeneration,
      leaseGeneration: row.ownerLeaseGeneration,
      nodeGeneration: payload.nodeGeneration,
      actorId: payload.actorId,
      actorType: payload.stableType,
      spot: payload.currentSpotId,
      spotKind: payload.currentSpotKind
    };
  }

  async rememberOwner() {
    if (this.originalOwner) return;
    const authority = await this.authority();
    if (authority.read === 'Found') {
      this.originalGeneration = authority.generation;
      this.originalOwner = {
        ownerId: authority.ownerId,
        leaseGeneration: authority.leaseGeneration
      };
      await this.lease();
    }
  }

  async lease() {
    assert(this.originalOwner, 'original owner token was not observed');
    const { ownerId } = this.originalOwner;
    const key = { value: opaqueRecordPreimage('owner-lease', ownerId) };
    return this.leaseState(await this.delegate.read(key));
  }

  leaseState(result) {
    const { ownerId, leaseGeneration } = this.originalOwner;
    if (result.kind === 'missing') {
      return this.lastExpiry && result.storeNow >= this.lastExpiry ? 'expired' : 'missing';
    }
    const lease = decodeJson(result.value.bytes);
    if (lease.ownerId !== ownerId || BigInt(lease.leaseGeneration) !== leaseGeneration) {
      return 'replaced';
    }
    this.lastExpiry = result.value.expiresAt;
    assert(this.lastExpiry, 'owner lease has no Store expiry');
    return result.value.storeNow < this.lastExpiry ? 'valid' : 'expired';
  }

  async endLease() {
    assert(this.owner && this.originalOwner, 'owner token required to end lease');
    const { ownerId } = this.originalOwner;
    this.endedLeaseKey = opaqueRecordPreimage('owner-lease', ownerId);
    // Release through this store so that write() records the lease end.
    const repository = new ZLinkLocationStoreRepository(this);
    assert.equal(await repository.releaseOwnerLease(this.originalOwner), 'released');
  }

  once(event) {
    if (this.observations.has(event)) return;
    this.observations.add(event);
    this.emit(event);
  }

  originalClosing(row, actor) {
    return (
      actor.state === 'closing' &&
      BigInt(row.objectGeneration) === this.originalGeneration &&
      actor.ownerId === this.originalOwner.ownerId &&
      actor.ownerLeaseGeneration === this.originalOwner.leaseGeneration
    );
  }

  // Called before the Destroy whose release start scenario f observes.
  expectRelease() {
    this.releaseWatch = 'armed';
  }

  // A release first reads the authority again or submits the batch that deletes it. After
  // Destroy has read the original Closing, its next request for that key starts the release.
  observeReleaseStart() {
    if (this.releaseWatch !== 'closingRead') return;
    this.releaseWatch = undefined;
    this.emit('releaseStarted');
  }

  async read(key, signal) {
    const actorRead = !this.owner && key.value === this.actorKey;
    if (actorRead) this.observeReleaseStart();
    const result = await this.delegate.read(key, signal);
    const observesDestroy =
      this.scenario === 'f' && !this.observations.has('callerObservedClosingWithValidLease');
    if (
      !actorRead ||
      !this.originalOwner ||
      (!this.creating && !observesDestroy && this.releaseWatch !== 'armed') ||
      result.kind !== 'found'
    )
      return result;

    const row = decodeJson(result.value.bytes);
    if (this.originalClosing(row, actorPayload(Buffer.from(row.payload, 'base64')))) {
      if (this.releaseWatch === 'armed') this.releaseWatch = 'closingRead';
      if (this.creating) this.once('createObservedClosing');
      if (observesDestroy && (await this.lease()) === 'valid')
        this.once('callerObservedClosingWithValidLease');
    }
    return result;
  }

  scan(request, signal) {
    return this.delegate.scan(request, signal);
  }

  dispose() {
    return this.delegate.dispose();
  }

  arm(name) {
    assert(this.owner && !this.barriers.has(name), `cannot arm ${name}`);
    this.barriers.set(name, {});
  }

  held(name) {
    return this.barriers.get(name)?.resolve !== undefined;
  }

  async beforeSubmit(name, event, signal) {
    const barrier = this.barriers.get(name);
    if (!barrier) return;
    assert(!barrier.resolve, `duplicate provider submission for held ${name}`);
    signal?.throwIfAborted();
    const pending = new Promise((resolve, reject) => Object.assign(barrier, { resolve, reject }));
    const aborted = () => barrier.reject(signal.reason);
    signal?.addEventListener('abort', aborted, { once: true });
    try {
      this.emit(event);
      await pending;
    } finally {
      signal?.removeEventListener('abort', aborted);
      this.barriers.delete(name);
    }
    signal?.throwIfAborted();
  }

  release(name, event, error) {
    assert(this.held(name), `${name} provider write is not held`);
    const barrier = this.barriers.get(name);
    this.emit(event);
    if (error) barrier.reject(error);
    else barrier.resolve();
  }

  cancelHolds() {
    for (const barrier of this.barriers.values()) {
      barrier.reject?.(new Error('actor-destroy host finished with a held provider write'));
    }
    this.barriers.clear();
  }

  async write(request, signal) {
    if (
      request.mutations.some((item) => item.kind === 'put' && item.key.value === this.endedLeaseKey)
    ) {
      const lease = await this.delegate.read({ value: this.endedLeaseKey }, signal);
      return {
        kind: 'conflict',
        storeNow: lease.kind === 'found' ? lease.value.storeNow : lease.storeNow
      };
    }
    const mutation = request.mutations.find((item) => item.key.value === this.actorKey);
    const endsLease = request.mutations.some(
      (item) => item.kind === 'delete' && item.key.value === this.endedLeaseKey
    );
    if (this.stopping || (!mutation && !endsLease)) return this.delegate.write(request, signal);

    if (mutation?.kind === 'delete' && !this.owner) this.observeReleaseStart();
    let committed;
    let release;
    if (mutation?.kind === 'put') {
      const row = decodeJson(mutation.bytes);
      const state = actorPayload(Buffer.from(row.payload, 'base64')).state;
      if (this.owner && state === 'closing') {
        await this.beforeSubmit('cas', 'closingCasHeld', signal);
        committed = 'closingCommitted';
      } else if (!this.owner && state === 'ready' && this.creating) {
        committed = 'newReadyCommitted';
      }
    } else if (mutation && this.owner) {
      await this.beforeSubmit('delete', 'ownerDeleteHeld', signal);
      committed = 'ownerDeleteCommitted';
    } else if (mutation && this.originalOwner) {
      release = await this.releaseFields(request, signal);
      if (this.scenario === 'f' && release?.fields.invalidLease)
        this.once('callerObservedClosingForRelease');
    }
    const result = await this.delegate.write(request, signal);
    if (result.kind === 'applied') {
      const timeUs = result.storeNow.getTime() * 1000;
      // etcd clock.mjs ticks every 50 ms so storeNow can lag behind wall clock;
      // match destroyReturned, callerObservedClosingForRelease, and releaseCommitted.
      if (endsLease) this.emit('ownerLeaseEnded');
      if (mutation) this.emit('authorityWritten', {}, timeUs);
      if (committed) this.emit(committed, {}, timeUs);
      if (release) {
        const { capacityKey, singleCapacityMutation, fields } = release;
        // The caller observes release before submission and after the Store reply on its own clock.
        this.emit('releaseCommitted', {
          ...fields,
          capacityCondition:
            singleCapacityMutation &&
            fields.capacityDelta < 0n &&
            result.putVersions.some(({ key }) => key.value === capacityKey)
        });
      }
    }
    return result;
  }

  async releaseFields(request, signal) {
    const prior = await this.delegate.read({ value: this.actorKey }, signal);
    if (prior.kind !== 'found') return undefined;
    const row = decodeJson(prior.value.bytes);
    const actor = actorPayload(Buffer.from(row.payload, 'base64'));
    if (!this.originalClosing(row, actor)) return undefined;

    const ridHex = routingIdHexSegment(actor.nodeRid);
    const descriptorKey = opaqueRecordPreimage('mesh-node', actor.meshName, ridHex);
    const capacityKey = capacityCounterKey(
      capacityScopeForRidHex(actor.meshName, ridHex),
      'actors',
      'active'
    ).value;
    const leaseKey = opaqueRecordPreimage('owner-lease', actor.ownerId);
    const leaseRead = await this.delegate.read({ value: leaseKey }, signal);
    const descriptorRead = await this.delegate.read({ value: descriptorKey }, signal);
    // A StoreVersion is never reused, so an applied batch required the state read here.
    const requiresAuthority = requiresState(this.actorKey, prior);
    const requiresLease = requiresState(leaseKey, leaseRead);
    const requiresDescriptor = requiresState(descriptorKey, descriptorRead);
    const requiresNoMarker = requiresState(this.isolationKey, { kind: 'missing' });
    const { conditions } = request;
    const authorityRequired = conditions.some(requiresAuthority);
    // Location Store §4.1: Add itself checks the counter, and no condition gates it.
    const capacityMutations = request.mutations.filter(({ key }) => key.value === capacityKey);
    return {
      capacityKey,
      singleCapacityMutation: capacityMutations.length === 1,
      fields: {
        version: authorityRequired ? prior.value.version.value : 'missing',
        invalidLease: conditions.some(requiresLease) && this.leaseState(leaseRead) !== 'valid',
        descriptorCondition: conditions.some(requiresDescriptor),
        // An Entry membership is represented by the same Actor authority row.
        membershipRemoved: authorityRequired && actor.currentSpotKind === 'entry',
        capacityDelta: capacityMutations
          .filter(({ kind }) => kind === 'add')
          .reduce((delta, item) => delta + item.delta, 0n),
        isolationCondition: conditions.some(requiresNoMarker),
        otherConditions: conditions
          .filter(
            (item) =>
              !requiresAuthority(item) &&
              !requiresLease(item) &&
              !requiresDescriptor(item) &&
              !requiresNoMarker(item)
          )
          .flatMap((item) => (item.kind === 'sumAtMost' ? item.keys : [item.key]))
          .map(({ value }) => value.replaceAll('\0', '\\0'))
          .join(',')
      }
    };
  }
}

module.exports = { ActorDestroyStore };
