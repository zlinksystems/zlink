'use strict';

const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const test = require('node:test');
const { ZLinkSpotCreateState } = require('../../packages/framework/dist');
const {
  ZLinkUserSpotCreationCoordinator
} = require('../../packages/framework/dist/runtime/host/user-spot-creation-coordinator');
const {
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');

const spotId = 'test-spot';
const requestPayload = Buffer.from('{}');

function authority(state, reservationId = 'reservation-1') {
  const ownerId = 'owner';
  const ownerLeaseGeneration = 3n;
  return {
    kind: 'snapshot',
    objectGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerId,
    ownerLeaseGeneration,
    storeVersion: { value: `version-${state}` },
    pendingCreation:
      state === 'reserved'
        ? {
            reservationId,
            requestContentReference: 'record-v1',
            requestSha256: createHash('sha256').update(requestPayload).digest(),
            requestEncodedSize: BigInt(requestPayload.length)
          }
        : undefined,
    payload: encodeServiceUserSpotAuthorityPayload({
      state: 'ready',
      stableType: 'room',
      spotId,
      ownerId,
      ownerLeaseGeneration,
      ownerMeshName: 'play',
      ownerNodeRid: 'target',
      ownerNodeGeneration: 4n
    }),
    allocation: {
      state,
      objectKind: 'user_spot',
      stableType: 'room',
      descriptor: { meshName: 'play', rid: 'target' },
      descriptorLifecycleGeneration: 4n,
      capacity: {
        actors: 0,
        spots: 1,
        spotType: { objectKind: 'user_spot', stableType: 'room', count: 1 }
      }
    }
  };
}

function record(reservationId, low) {
  return {
    kind: 'userSpotCreate',
    correlation: 1n,
    operation: { high: 1n, low },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 1n,
    spotId,
    stableType: 'room',
    deadlineUnixMs: BigInt(Date.now() + 10_000),
    reservation: {
      reservationId,
      expectedStoreVersion: 'version-reserved',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      targetNodeRid: 'target',
      targetNodeGeneration: 4n,
      targetOwnerId: 'owner',
      targetOwnerLeaseGeneration: 3n,
      pendingCapacityDelta: 1
    }
  };
}

function local(publication) {
  return {
    spotId,
    state: ZLinkSpotCreateState.Created,
    publication
  };
}

for (const late of [false, true]) {
test(`User Spot Ready settlement stops Store calls on the host shutdown signal (late write=${late})`, async () => {
  const shutdown = new AbortController();
let active = shutdown.signal;
let rejectWrite;
const blocked = new Promise((_, reject) => {
  rejectWrite = reject;
});
  let authorityRow = authority('reserved');
  let terminalReads = 0;
  let aborts = 0;
  let terminalSignal;
  let readStarted;
  const readPending = new Promise((resolve) => {
    readStarted = resolve;
  });
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    shutdownSignal: () => active,
    store: {
      async readAuthority() {
        return authorityRow;
      },
      async readCreationRequest() {
        return requestPayload;
      },
      async commit() {
        if (late) { readStarted(); return blocked; } throw new Error('Ready reply lost');
      },
      async readCreationTerminal(_operation, signal) {
        terminalSignal = signal;
        terminalReads += 1;
        readStarted();
        if (terminalReads === 1) throw new Error('Location Store is disposed');
        return { kind: 'missing' };
      },
      async abort(_reservation, signal) {
        aborts += 1;
        return { kind: 'aborted' };
      }
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => assert.fail('remote create does not select a target')
  });
  const pending = coordinator.handleRemoteCreate(
    { ...record('reservation-1', 1n), meshName: 'play' },
    async () => local({ publish() {}, abort() {} }),
    async () => {},
    new AbortController().signal
  );
  await readPending;
  shutdown.abort(new Error('host stopped'));
  active = undefined;
  if (late) rejectWrite(new Error('Ready reply lost'));
  await assert.rejects(pending, /host stopped/u);
  assert.equal(terminalSignal, late ? undefined : shutdown.signal);
  assert.equal(terminalReads, late ? 0 : 1);
  assert.equal(aborts, 0);
  assert.equal(aborts, 0);
});
}

test('User Spot non-committed Ready result aborts publication, discards, and permits recreation', async () => {
  let authorityRow = authority('reserved');
  let commits = 0;
  let publicationAborts = 0;
  let discarded = 0;
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    store: {
      async readAuthority() {
        return authorityRow;
      },
      async readCreationRequest() {
        return requestPayload;
      },
      async commit() {
        commits += 1;
        if (commits === 1) return { kind: 'stale' };
        authorityRow = authority('active');
        return {
          kind: 'created',
          ready: authorityRow,
          terminal: { terminalEnvelope: Buffer.from('created') }
        };
      },
      async readCreationTerminal() {
        return { kind: 'missing' };
      },
      async abort() {
        authorityRow = { kind: 'missing' };
        return { kind: 'aborted' };
      }
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => assert.fail('remote create does not select a target')
  });
  const materialize = async () =>
    local({
      async publish() {},
      async abort() {
        publicationAborts += 1;
      }
    });
  const request = (reservationId, low) => ({ ...record(reservationId, low), meshName: 'play' });
  await assert.rejects(
    coordinator.handleRemoteCreate(
      request('reservation-1', 1n),
      materialize,
      async () => {
        discarded += 1;
      },
      new AbortController().signal
    ),
    /User Spot Ready commit Store operation failed/u
  );
  assert.equal(publicationAborts, 1);
  assert.equal(discarded, 1);
  assert.equal(authorityRow.kind, 'missing');

  authorityRow = authority('reserved', 'reservation-2');
  const recreated = await coordinator.handleRemoteCreate(
    request('reservation-2', 2n),
    materialize,
    async () => {
      discarded += 1;
    },
    new AbortController().signal
  );
  assert.equal(recreated.result.state, ZLinkSpotCreateState.Created);
  assert.equal(publicationAborts, 1);
  assert.equal(discarded, 1);
});
