'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  ZLinkRoutedSpotPacketDispatch
} = require('../../packages/framework/dist/runtime/spots/spot-routed-spot-packet-dispatch');
const {
  ZLinkSpotSerialTurnExecutor
} = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');

const TARGET_NODE_RID = 'target-node';
const TARGET_NODE_GENERATION = 7n;
const SOURCE_NODE_RID = 'source-node';
const SOURCE_NODE_GENERATION = 1n;
const SPOT_ID = 'room-1';
const STABLE_TYPE = 'Room';
const MESH_NAME = 'mesh';

function expiredDeadlineUnixMs() {
  return BigInt(Date.now() - 10_000);
}

function makeMissingRecord(operationKind, deadlineUnixMs) {
  return {
    kind: 'instanceSpot',
    activation: 'missing',
    operationKind,
    deadlineUnixMs,
    operation: { high: 1n, low: 1n },
    sourceNodeRid: SOURCE_NODE_RID,
    sourceNodeGeneration: SOURCE_NODE_GENERATION,
    ...(operationKind === 'request' ? { replyRouteId: 42n } : {}),
    target: {
      targetSpotId: SPOT_ID,
      stableType: STABLE_TYPE,
      targetNodeRid: TARGET_NODE_RID,
      targetNodeGeneration: TARGET_NODE_GENERATION,
      targetMeshName: MESH_NAME,
      descriptorVersion: '1'
    }
  };
}

function makeRoute(spot) {
  return {
    targetSpotId: spot.ref.spotId,
    targetNodeRid: TARGET_NODE_RID,
    targetNodeGeneration: TARGET_NODE_GENERATION,
    objectGeneration: spot.ref.generation,
    authorityOwnerGeneration: spot.authorityOwnerGeneration,
    ownerId: 'owner-1',
    leaseGeneration: 1n,
    storeVersion: '1'
  };
}

function createRuntimeWithEnqueued() {
  const enqueued = [];
  const runtime = new ServiceStatefulRuntime(
    {
      setServiceIngress() {},
      topology: {},
      mailbox: {
        tryEnqueue(record) {
          enqueued.push(record);
          return true;
        }
      }
    },
    TARGET_NODE_RID,
    TARGET_NODE_GENERATION
  );
  return { runtime, enqueued };
}

function createReadyDispatch(spot, onHandled) {
  class PingHandler {
    async handle() {
      onHandled();
      return { ok: true };
    }
  }
  const activation = {
    objectGeneration: spot.ref.generation,
    meshName: MESH_NAME,
    spotId: spot.ref.spotId,
    spot: {},
    serial: new ZLinkSpotSerialTurnExecutor(),
    handlers: {
      snapshot: () => [{ kind: 'packet', packetName: 'Ping', handlerType: PingHandler }]
    }
  };
  return new ZLinkRoutedSpotPacketDispatch({
    resolveActivation: (spotId) => (spotId === spot.ref.spotId ? activation : undefined)
  });
}

function makeIngress() {
  return {
    sourceRoutingId: SOURCE_NODE_RID,
    sourceNodeGeneration: SOURCE_NODE_GENERATION,
    parts: [Buffer.alloc(0)],
    wire: { command: 'instanceSpot' },
    applicationJobOwner: {
      takeInitial() {
        return {
          origin: 'remote',
          markApplicationQueued() {},
          detachForHandlerTurn() {},
          releaseBeforeHandler() {},
          releaseAfterInternalProcessing() {}
        };
      }
    }
  };
}

test('one-way send to an already Ready owner via missing activation reaches handler even when deadline is expired', async () => {
  const { runtime, enqueued } = createRuntimeWithEnqueued();
  const spot = runtime.activateInstanceSpot(SPOT_ID, STABLE_TYPE, 1n, 1n).spot;
  const route = makeRoute(spot);
  const record = makeMissingRecord('send', expiredDeadlineUnixMs());
  let reserveCalls = 0;

  runtime.registerAsyncInstanceActivationAuthority({
    read: async () => ({ kind: 'ready', route }),
    reserve: async () => {
      reserveCalls += 1;
      throw new Error('reserve must not be called for an already Ready owner');
    },
    commit: async () => {
      throw new Error('commit must not be called for an already Ready owner');
    },
    abort: async () => {}
  });

  try {
    let activated;
    await runtime.runMissingInstanceActivation(record, (activation) => {
      activated = activation;
    });
    assert.equal(activated.spot.ref.spotId, SPOT_ID);
    assert.equal(reserveCalls, 0);

    const result = runtime.enqueueActivatedInstanceSpot(
      makeIngress(),
      record,
      Buffer.alloc(0),
      activated.spot
    );
    assert.equal(result, 'application');
    assert.equal(enqueued.length, 1);
    assert.equal(enqueued[0].stateful.deadlineUnixMs, undefined);

    let handled = 0;
    const dispatch = createReadyDispatch(spot, () => {
      handled += 1;
    });
    await dispatch.send(
      SPOT_ID,
      'Ping',
      {},
      {
        channelName: '',
        activationRecord: enqueued[0].stateful
      }
    );
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(handled, 1);
  } finally {
    runtime.close();
  }
});

test('one-way send to a cold (missing) owner via missing activation fails with DeadlineExceeded when deadline is expired', async () => {
  const { runtime } = createRuntimeWithEnqueued();
  const record = makeMissingRecord('send', expiredDeadlineUnixMs());

  runtime.registerAsyncInstanceActivationAuthority({
    read: async () => ({ kind: 'missing' }),
    reserve: async () => {
      throw new Error('reserve must not proceed past expired deadline');
    },
    commit: async () => {
      throw new Error('commit must not be called after expired deadline');
    },
    abort: async () => {}
  });

  try {
    await assert.rejects(
      () => runtime.runMissingInstanceActivation(record, () => assert.fail('nothing is admitted')),
      (error) => error?.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
    );
  } finally {
    runtime.close();
  }
});

test('request to an already Ready owner via missing activation fails with DeadlineExceeded when deadline is expired', async () => {
  const { runtime } = createRuntimeWithEnqueued();
  const spot = runtime.activateInstanceSpot(SPOT_ID, STABLE_TYPE, 1n, 1n).spot;
  const route = makeRoute(spot);
  const record = makeMissingRecord('request', expiredDeadlineUnixMs());
  let readCalls = 0;

  runtime.registerAsyncInstanceActivationAuthority({
    read: async () => {
      readCalls += 1;
      return { kind: 'ready', route };
    },
    reserve: async () => {
      throw new Error('reserve must not be called for an already Ready owner');
    },
    commit: async () => {
      throw new Error('commit must not be called for an already Ready owner');
    },
    abort: async () => {}
  });

  try {
    await assert.rejects(
      () => runtime.runMissingInstanceActivation(record, () => assert.fail('nothing is admitted')),
      (error) => error?.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
    );
    assert.equal(readCalls, 0);
  } finally {
    runtime.close();
  }
});
