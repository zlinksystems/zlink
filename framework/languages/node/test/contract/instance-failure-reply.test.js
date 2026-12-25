'use strict';
// Spot messaging §4: a failure reply that cannot be sent is reported, and the other requesters
// still get theirs.
const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  M6bServiceWireCommand,
  encodeInstanceSpotActivationHeader,
  encodeInstanceSpotHeader,
  encodeUserSpotCloseHeader
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');

const REQUESTER = { rid: 'requester', generation: 7n };
const application = { packetName: 'Ping', contentType: 'application/json' };
const payload = Buffer.from('{}');
const route = {
  targetNodeRid: 'node',
  targetNodeGeneration: 3n,
  targetSpotId: 'room-1',
  objectGeneration: 4n,
  ownerId: 'owner',
  authorityOwnerGeneration: 12n,
  leaseGeneration: 2n,
  storeVersion: 'route-4'
};
const fence = {
  spot: { spotId: route.targetSpotId, generation: route.objectGeneration },
  targetNodeRid: route.targetNodeRid,
  targetNodeGeneration: route.targetNodeGeneration,
  authorityOwnerGeneration: route.authorityOwnerGeneration,
  ownerLeaseGeneration: route.leaseGeneration,
  storeVersion: route.storeVersion
};

function fixture(t) {
  let receive;
  let reported;
  const raw = {
    topology: { localDescriptor: () => undefined, peer: () => undefined },
    setServiceIngress(handler) {
      receive = handler;
    },
    beginInfrastructureRequest() {
      throw new Error('The new owner is not connected.');
    },
    sendService: async () => true,
    replyService: (record, parts) => record.reply(parts)
  };
  const runtime = new ServiceStatefulRuntime(raw, route.targetNodeRid, route.targetNodeGeneration);
  t.after(() => runtime.close());
  const report = new Promise((resolve) => (reported = resolve));
  runtime.setDispatchErrorReporter(
    {
      captureEnabled: () => true,
      flow: { flowCreationEnabled: () => false },
      report: reported
    },
    'mesh'
  );
  const operation = (id) => ['request', { high: 1n, low: id }];
  return {
    runtime,
    /** The next dispatch error that the runtime reports. */
    report,
    readyHeader: (id) =>
      encodeInstanceSpotHeader(
        route,
        REQUESTER.generation,
        REQUESTER.rid,
        undefined,
        ...operation(id),
        id,
        undefined,
        false,
        application
      ),
    missingHeader: (id) =>
      encodeInstanceSpotActivationHeader(
        {
          targetNodeRid: route.targetNodeRid,
          targetNodeGeneration: route.targetNodeGeneration,
          targetSpotId: route.targetSpotId,
          stableType: 'room',
          targetMeshName: 'mesh',
          descriptorVersion: '1'
        },
        REQUESTER.generation,
        REQUESTER.rid,
        undefined,
        ...operation(id),
        BigInt(Date.now() + 60_000),
        id,
        undefined,
        application
      ),
    receive: (header, id, reply, parts = [header, payload]) =>
      receive({
        ...decodeRouteMeshIngress(parts, true),
        command: M6bServiceWireCommand.instanceSpot,
        sourceRoutingId: REQUESTER.rid,
        sourceNodeGeneration: REQUESTER.generation,
        requestSequence: id,
        reply,
        parts,
        applicationJobOwner: {
          retain() {
            return this;
          },
          countWaiting() {},
          close() {}
        }
      })
  };
}

const disconnected = new Error('The requester is not connected.');
const refuse = () => {
  throw disconnected;
};

test('a failed first activation reports a reply that cannot be sent', async (t) => {
  const f = fixture(t);
  f.runtime.registerAsyncInstanceActivationAuthority({
    async read() {
      throw new Error('The Store is not available.');
    }
  });
  assert.equal(await f.receive(f.missingHeader(1n), 1n, refuse), 'infrastructure');
  assert.equal((await f.report).error, disconnected);
});

test('a request that joined a failed activation reports a reply that cannot be sent', async (t) => {
  const f = fixture(t);
  let fail;
  f.runtime.registerAsyncInstanceActivationAuthority({
    read: () => new Promise((_, reject) => (fail = reject))
  });
  const replies = [];
  assert.equal(
    await f.receive(f.missingHeader(1n), 1n, (parts) => replies.push(parts)),
    'infrastructure'
  );
  assert.equal(await f.receive(f.readyHeader(2n), 2n, refuse), 'infrastructure');
  fail(new Error('The Store is not available.'));
  assert.equal((await f.report).error, disconnected);
  assert.equal(replies.length, 1);
});

test('a failed Ready materialization reports a reply that cannot be sent', async (t) => {
  const f = fixture(t);
  f.runtime.registerInstanceIntent('room', route);
  f.runtime.registerInstanceApplicationLifecycle({
    isMaterialized: () => false,
    async materialize() {
      throw new Error('The Room is not available.');
    }
  });
  assert.equal(await f.receive(f.readyHeader(1n), 1n, refuse), 'infrastructure');
  assert.equal((await f.report).error, disconnected);
});

test('a User Spot operation reports a reply that cannot be sent', async (t) => {
  const f = fixture(t);
  const header = encodeUserSpotCloseHeader({
    sourceNodeRid: REQUESTER.rid,
    sourceNodeGeneration: REQUESTER.generation,
    correlation: 1n,
    operation: { high: 1n, low: 1n },
    deadlineUnixMs: BigInt(Date.now() + 60_000),
    target: {
      spotId: route.targetSpotId,
      objectGeneration: route.objectGeneration,
      targetNodeRid: route.targetNodeRid,
      targetNodeGeneration: route.targetNodeGeneration,
      authorityOwnerGeneration: route.authorityOwnerGeneration,
      expectedStoreVersion: route.storeVersion
    }
  });
  assert.equal(await f.receive(header, 1n, refuse, [header]), 'infrastructure');
  assert.equal((await f.report).error, disconnected);
});

for (const relocated of [true, false])
  test(`a held request is answered when another reply cannot be sent (relocated=${relocated})`, async (t) => {
    const f = fixture(t);
    f.runtime.restoreSpotAuthority(
      route.targetSpotId,
      'instance_spot',
      'room',
      route.objectGeneration,
      route.authorityOwnerGeneration
    );
    f.runtime.registerInstanceIntent('room', route);
    const seal = f.runtime.sealSpotMessageFollowIngress(fence);
    const replies = [];
    assert.equal(await f.receive(f.readyHeader(1n), 1n, refuse), 'application');
    assert.equal(
      await f.receive(f.readyHeader(2n), 2n, (parts) => replies.push(parts)),
      'application'
    );
    const target = {
      ...fence,
      targetNodeRid: 'next-node',
      authorityOwnerGeneration: fence.authorityOwnerGeneration + 1n,
      ownerId: 'next-owner'
    };
    assert.equal(
      await f.runtime.commitSpotMessageFollowIngress(seal, relocated ? target : null, 60_000),
      true
    );
    assert.equal(replies.length, 1);
    assert.equal((await f.report).error, disconnected);
  });
