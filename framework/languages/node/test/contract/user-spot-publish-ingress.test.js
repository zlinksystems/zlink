'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const {
  ApplicationIngressRecordOwner
} = require('../../packages/framework/dist/runtime/application-jobs/application-ingress-record-owner');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  ZLinkNodeBackendAdapterFactory,
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend');
const {
  ReadyDomain
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/runtime/spots');
const { ServiceMailbox } = require('../../packages/framework/dist/runtime/foundation/service-mailbox');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  encodeMultipartPayload
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');

const publish = {
  packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  payload: encodeMultipartPayload([Buffer.from('header'), Buffer.from('body')])
};

const liveOwner = (nodeRid, nodeGeneration) => ({
  nodeRid,
  nodeGeneration,
  ownerId: 'owner',
  leaseGeneration: 9n
});

const targetFence = (spot) => ({
  spot: spot.ref,
  targetNodeRid: 'target',
  targetNodeGeneration: 4n,
  authorityOwnerGeneration: 8n,
  ownerLeaseGeneration: 6n,
  storeVersion: 'target-version'
});

function fixture(t) {
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration({}, () => 1n));
  const own = (permit, payloadBytes) =>
    ApplicationIngressRecordOwner.create(queue, permit, { close() {} }, payloadBytes);
  const mailbox = new ServiceMailbox();
  const dropped = [];
  const runtime = new ServiceStatefulRuntime(
    {
      mailbox,
      topology: { peers: () => [] },
      setServiceIngress() {},
      reserveLocalIngress: async (payloadBytes) =>
        own(await queue.acquire(undefined, 'local'), payloadBytes),
      takeResidentIngress: (payloadBytes) => own(queue.takeResident('remote'), payloadBytes)
    },
    'source',
    3n
  );
  runtime.setMailboxDropHandler((record) => dropped.push(record));
  t.after(() => {
    runtime.close();
    mailbox.close();
  });
  return {
    runtime,
    queue,
    dropped,
    userSpot(spotId) {
      const spot = runtime.restoreSpotAuthority(spotId, 'user_spot', 'Room', 5n, 7n);
      runtime.setSubscription(spot, 'events', 'changed');
      return spot;
    },
    seal: (spot) =>
      runtime.sealSpotMessageFollowIngress({
        spot: spot.ref,
        targetNodeRid: 'source',
        targetNodeGeneration: 3n,
        authorityOwnerGeneration: 7n,
        ownerLeaseGeneration: 3n,
        storeVersion: 'source-version'
      }),
    /** The owner of every application record that waits for dispatch. */
    waiting() {
      const owners = [];
      for (;;) {
        const claim = mailbox.tryClaim('application', 16, 1 << 20);
        if (claim === undefined) return owners;
        for (const record of claim.records) {
          owners.push(claim.owner);
          record.applicationJob?.close();
        }
        mailbox.release(claim);
      }
    }
  };
}

/** One started node that owns the User Spot 'room'. The test claims its mailbox itself. */
function meshNode(t) {
  const factory = new ZLinkNodeBackendAdapterFactory();
  const context = factory.createChannelAdapter().createContext();
  const routingId = `publish-ingress-${randomUUID()}`;
  const node = factory.createMeshAdapter().createMeshNode(context, {
    meshName: routingId,
    routingId,
    applicationJobQueue: new ApplicationJobQueue(
      resolveApplicationJobQueueConfiguration({}, () => 1n)
    )
  });
  t.after(async () => {
    await node.close();
    await context.dispose();
  });
  node.addChannelName('events');
  node.setRequestSourceAcceptance(liveOwner);
  node.setBind(`inproc://${routingId}`);
  node.start();
  const room = node.restoreSpotAuthority('room', 'user_spot', 'Room', 5n, 7n);
  room.setSubscription('events', 'changed');
  return {
    publish: () =>
      node.entrySpot().publish('events', 'changed', [Buffer.from('header'), Buffer.from('body')]),
    /** Receives every waiting publish as one batch. */
    receive() {
      const ready = node.createReadyBatch(1);
      node.drainReady(ReadyDomain.Application, ready);
      const claim = ready.takeClaim(0);
      try {
        return claim.recvBatch(node.createReceiveBatch(16, 64)).records;
      } finally {
        claim.release();
      }
    },
    async relocationTakesOver() {
      const seal = node.sealSpotMessageFollowIngress({
        spot: { spotId: 'room', generation: 5n },
        targetNodeRid: routingId,
        targetNodeGeneration: node.status().lifecycleGeneration,
        authorityOwnerGeneration: 7n,
        ownerLeaseGeneration: 3n,
        storeVersion: 'source-version'
      });
      return (await node.freezeSpotRelocationIngress(seal)).length;
    }
  };
}

test('a relocation takes over no publish of a batch that failed to decode', async (t) => {
  const node = meshNode(t);
  await node.publish();
  await node.publish();
  const { fromOwned } = ZLinkBufferMessage;
  let parts = 0;
  const decode = t.mock.method(ZLinkBufferMessage, 'fromOwned', (part) => {
    // The first publish has two parts, so the second one fails.
    if (++parts === 3) throw new RangeError('out of memory');
    return fromOwned(part);
  });
  assert.throws(() => node.receive(), /out of memory/);
  decode.mock.restore();
  await node.publish();
  assert.equal(await node.relocationTakesOver(), 1);
});

for (const [refusal, activation, topic, error] of [
  ['a Spot that is not active', undefined, 'changed', /is not active/],
  ['an empty topic', { actorDispatch: {} }, '', /missing its topic/]
]) {
  test(`a relocation takes over no publish that dispatch refused for ${refusal}`, async (t) => {
    const node = meshNode(t);
    await node.publish();
    const [record] = node.receive();
    const { dispatchMeshSpot } = DefaultZLinkSpotManager.prototype;
    await assert.rejects(
      dispatchMeshSpot.call(
        { activations: { activationForClose: () => activation } },
        'mesh',
        { spotId: 'room' },
        { ...record, topic }
      ),
      error
    );
    record.releaseRetainedIngress?.();
    await node.publish();
    assert.equal(await node.relocationTakesOver(), 1);
  });
}

test('a publish that a relocation holds counts as a waiting job again when the source keeps its Spot', async (t) => {
  const host = fixture(t);
  const spot = host.userSpot('room');
  await host.runtime.publishLogicalMulticast('events', 'changed', publish);
  const waitingJob = host.queue.jobMemoryBytes;
  assert.ok(waitingJob > publish.payload.byteLength);
  assert.deepEqual(host.waiting(), ['spot:room']);
  const seal = host.seal(spot);
  await host.runtime.publishLogicalMulticast('events', 'changed', publish);
  assert.equal(host.queue.jobMemoryBytes, 0);
  assert.equal(host.queue.snapshot().permitsInUse, 0n);
  assert.equal(host.runtime.abortSpotMessageFollowIngress(seal), true);
  // The first publish never ran here, so it returns with the held one.
  assert.equal(host.queue.jobMemoryBytes, 2 * waitingJob);
  assert.deepEqual(host.waiting(), ['spot:room', 'spot:room']);
  assert.equal(host.queue.jobMemoryBytes, 0);
});

test('a publish whose sender has no live owner returns unreported to a source that keeps its Spot', async (t) => {
  const host = fixture(t);
  host.runtime.setRequestSourceAcceptance(() => undefined);
  const seal = host.seal(host.userSpot('room'));
  await host.runtime.publishLogicalMulticast('events', 'changed', publish);
  assert.deepEqual(await host.runtime.freezeSpotRelocationIngress(seal), []);
  assert.equal(host.runtime.abortSpotMessageFollowIngress(seal), true);
  assert.deepEqual(host.waiting(), ['spot:room']);
  assert.deepEqual(host.dropped, []);
});

for (const [route, target] of [
  ['a', targetFence],
  ['no', () => null]
]) {
  test(`a relocation that commits with ${route} Message Follow route reports each publish it could not hand over`, async (t) => {
    const host = fixture(t);
    host.runtime.setRequestSourceAcceptance(() => undefined);
    const spot = host.userSpot('room');
    const seal = host.seal(spot);
    await host.runtime.publishLogicalMulticast('events', 'changed', publish);
    assert.deepEqual(await host.runtime.freezeSpotRelocationIngress(seal), []);
    assert.deepEqual(host.dropped, []);
    assert.equal(await host.runtime.commitSpotMessageFollowIngress(seal, target(spot), 0), true);
    assert.deepEqual(host.dropped, [{ kind: 'spot_multicast', owner: 'room' }]);
    assert.deepEqual(host.waiting(), []);
  });
}

test('a relocation that commits ends the publishes it carried', async (t) => {
  const host = fixture(t);
  host.runtime.setRequestSourceAcceptance(liveOwner);
  const spot = host.userSpot('room');
  await host.runtime.publishLogicalMulticast('events', 'changed', publish, 'sender');
  const seal = host.seal(spot);
  await host.runtime.publishLogicalMulticast('events', 'changed', publish, 'sender');
  const carried = await host.runtime.freezeSpotRelocationIngress(seal);
  assert.deepEqual(
    carried.map(({ publish: subscription, sourceSpotId, source }) => ({
      ...subscription,
      sourceSpotId,
      source: source.nodeRid
    })),
    Array(2).fill({
      channelName: 'events',
      topic: 'changed',
      sourceSpotId: 'sender',
      source: 'source'
    })
  );
  assert.equal(
    await host.runtime.commitSpotMessageFollowIngress(seal, targetFence(spot), 0),
    true
  );
  // Only the turn of the publish accepted before the seal is left, and it runs nothing.
  assert.deepEqual(host.waiting(), ['spot:room']);
});
