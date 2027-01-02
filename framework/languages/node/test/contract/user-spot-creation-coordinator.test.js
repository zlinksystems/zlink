'use strict';

const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const test = require('node:test');
const {
  ZLinkFrameworkRuntimeState,
  ZLinkSpotCreateState
} = require('../../packages/framework/dist');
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

function record(low) {
  return {
    kind: 'userSpotCreate',
    meshName: 'play',
    correlation: 1n,
    operation: { high: 1n, low },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 1n,
    spotId,
    stableType: 'room',
    deadlineUnixMs: BigInt(Date.now() + 10_000),
    targetNodeRid: 'target',
    targetNodeGeneration: 4n
  };
}

function targetHost(options = {}) {
  return () => ({
    meshName: 'play',
    nodeRid: 'target',
    nodeGeneration: 4n,
    owner: () => ({ ownerId: 'owner', leaseGeneration: 3n }),
    state: () => options.state?.() ?? ZLinkFrameworkRuntimeState.Serving,
    canHostSpot: () => true,
    shutdownSignal: options.shutdownSignal
  });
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
    let hostState = ZLinkFrameworkRuntimeState.Serving;
    let rejectWrite;
    const blocked = new Promise((_, reject) => {
      rejectWrite = reject;
    });
    const authorityRow = authority('reserved');
    let terminalReads = 0;
    let aborts = 0;
    let readStarted;
    const readPending = new Promise((resolve) => {
      readStarted = resolve;
    });
    const coordinator = new ZLinkUserSpotCreationCoordinator({
      targetHost: targetHost({
        state: () => hostState,
        shutdownSignal: shutdown.signal
      }),
      store: {
        async reserve() {
          return { kind: 'reserved', reservationId: 'reservation-1', creating: authorityRow };
        },
        async readAuthority() {
          return authorityRow;
        },
        async completeCreation() {
          if (late) {
            readStarted();
            return blocked;
          }
          throw new Error('Ready reply lost');
        },
        async readCreationTerminal() {
          terminalReads += 1;
          readStarted();
          if (terminalReads === 1) throw new Error('Location Store is disposed');
          return { kind: 'missing' };
        },
        async abort() {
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
      record(1n),
      requestPayload,
      async () => local({ publish() {}, abort() {} }),
      async () => {},
      new AbortController().signal
    );
    await readPending;
    hostState = ZLinkFrameworkRuntimeState.Stopped;
    shutdown.abort(new Error('host stopped'));
    if (late) {
      rejectWrite(new Error('Ready reply lost'));
    }
    await assert.rejects(pending);
    assert.equal(terminalReads, late ? 0 : 1);
    assert.equal(aborts, 0);
  });
}

for (const failure of ['exception', 'timeout']) {
  test(`User Spot discards before releasing the reservation on discard ${failure}`, async () => {
    const events = [];
    const controller = new AbortController();
    const original = new Error('creation cancelled');
    let enter;
    let release;
    const entered = new Promise((resolve) => {
      enter = resolve;
    });
    const blocked = new Promise((resolve) => {
      release = resolve;
    });
    const coordinator = new ZLinkUserSpotCreationCoordinator({
      cleanupTimeoutMs: failure === 'timeout' ? 50 : 1000,
      targetHost: targetHost(),
      store: {
        async reserve() {
          return {
            kind: 'reserved',
            reservationId: 'reservation-1',
            creating: authority('reserved')
          };
        },
        async readAuthority() {
          return authority('reserved');
        },
        async abort(_reservation) {
          events.push('abort');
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
      record(1n),
      requestPayload,
      async () => {
        controller.abort(original);
        return local();
      },
      async (signal) => {
        signal?.addEventListener('abort', () => events.push('timeout'), { once: true });
        enter();
        await blocked;
        events.push('discard');
        throw new Error('discard failed');
      },
      controller.signal
    );
    try {
      await entered;
      assert.deepEqual(events, []);
      if (failure === 'exception') release();
      await assert.rejects(pending, (error) => error === original);
      assert.deepEqual(events, [failure === 'timeout' ? 'timeout' : 'discard', 'abort']);
    } finally {
      release();
    }
  });
}

test('User Spot non-committed Ready result aborts publication, discards, and permits recreation', async () => {
  let authorityRow = authority('reserved');
  let commits = 0;
  let publicationAborts = 0;
  let discarded = 0;
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    targetHost: targetHost(),
    store: {
      async reserve() {
        return {
          kind: 'reserved',
          reservationId: authorityRow.pendingCreation.reservationId,
          creating: authorityRow
        };
      },
      async readAuthority() {
        return authorityRow;
      },
      async completeCreation() {
        commits += 1;
        if (commits === 1) {
          authorityRow = { kind: 'missing' };
          return { kind: 'stale' };
        }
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
  await assert.rejects(
    coordinator.handleRemoteCreate(
      record(1n),
      requestPayload,
      materialize,
      async () => {
        discarded += 1;
      },
      new AbortController().signal
    ),
    /reservation ended before settlement/u
  );
  assert.equal(publicationAborts, 1);
  assert.equal(discarded, 1);
  assert.equal(authorityRow.kind, 'missing');

  authorityRow = authority('reserved', 'reservation-2');
  const recreated = await coordinator.handleRemoteCreate(
    record(2n),
    requestPayload,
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

const {
  ZLinkUnconfirmedReservationTracker
} = require('../../packages/framework/dist/runtime/locations/target-creation-settlement');

for (const mode of ['direct', 'readback', 'renewal', 'successor', 'lease', 'timeout', 'version']) {
  test(`User Spot releases only its own generation (${mode})`, async (t) => {
    let row;
    let attempts = 0;
    const tracker = new ZLinkUnconfirmedReservationTracker();
    let registered;
    const release = tracker.releaseReady.bind(tracker);
    tracker.releaseReady = (...args) => (registered = release(...args));
    const deadline = new AbortController();
    if (mode === 'timeout')
      t.mock.method(AbortSignal, 'timeout', () => deadline.signal, { times: 1 });
    let aborted = false;
    const host = targetHost();
    const events = [];
    const store = {
      async reserve() {
        assert.equal(row?.kind ?? 'missing', 'missing');
        row = authority('reserved');
        return {
          kind: 'reserved',
          reservationId: row.pendingCreation.reservationId,
          creating: row
        };
      },
      async completeCreation({ completion }) {
        row = authority('active');
        this.envelope = completion.terminal.terminalEnvelope;
        return mode === 'readback' ? { kind: 'stale' } : { kind: 'created', ready: row };
      },
      async readCreationTerminal() {
        return { kind: 'found', terminalEnvelope: this.envelope };
      },
      async readAuthority() {
        return row;
      },
      async compareExchangeAuthority(key, version, mutation, signal) {
        events.push('delete');
        assert.deepEqual(version, row.storeVersion);
        assert.equal(mutation.kind, 'delete');
        if (++attempts === 1 && mode === 'renewal') throw new Error('offline');
        if (attempts === 1 && mode === 'timeout') {
          return new Promise((_, reject) => {
            signal.addEventListener(
              'abort',
              () => {
                aborted = true;
                reject(signal.reason);
              },
              { once: true }
            );
            deadline.abort();
          });
        }
        if (attempts === 1 && mode === 'lease') throw new Error('offline');
        if (attempts === 1 && mode === 'version') {
          row = { ...row, storeVersion: { value: 'updated' } };
          return { kind: 'stale' };
        }
        if (mode === 'successor') {
          row = { ...row, objectGeneration: 2n, storeVersion: { value: 'next' } };
          return { kind: 'stale' };
        }
        row = { kind: 'missing' };
        return { kind: 'deleted' };
      }
    };
    const coordinator = new ZLinkUserSpotCreationCoordinator({
      targetHost: host,
      store,
      reservationTracker: tracker,
      ownerLeaseRenewTimeoutMs: 20,
      forgetReadyRoute() {
        events.push('forget');
      }
    });
    const original = new Error('publication');
    const create = (id, publish) =>
      coordinator.handleRemoteCreate(
        record(id),
        requestPayload,
        async () =>
          local({
            publish,
            abort() {
              events.push('abort');
            }
          }),
        async () => {
          events.push('discard');
        },
        new AbortController().signal
      );
    await assert.rejects(
      create(1n, async () => {
        throw original;
      }),
      (error) => error === original
    );
    assert.ok(registered);
    await registered;
    if (mode === 'timeout') assert.equal(aborted, true);
    if (['renewal', 'timeout', 'lease', 'version'].includes(mode)) assert.equal(tracker.size, 1);
    await tracker.settleOnRenewal(
      store,
      mode === 'lease' ? () => ({ ownerId: 'owner', leaseGeneration: 4n }) : host().owner
    );
    assert.equal(events[0], 'abort');
    assert.ok(events.includes('discard') && events.indexOf('discard') < events.indexOf('delete'));
    assert.ok(events.includes('forget'));
    assert.equal(tracker.size, 0);
    if (mode === 'lease') {
      assert.equal(attempts, 1);
      assert.equal(row.kind, 'snapshot');
    } else if (mode === 'successor') {
      assert.equal(row.objectGeneration, 2n);
      assert.equal(attempts, 1);
    } else {
      assert.equal(row.kind, 'missing');
      await create(2n, async () => {});
      assert.equal(row.allocation.state, 'active');
    }
  });
}
