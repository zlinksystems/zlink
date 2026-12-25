'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ApplicationIngressRecordOwner
} = require('../../packages/framework/dist/runtime/application-jobs/application-ingress-record-owner');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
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

test('a publish whose sender has no live owner stays with the source and is reported', async (t) => {
  const host = fixture(t);
  host.runtime.setRequestSourceAcceptance(() => undefined);
  const spot = host.userSpot('room');
  const seal = host.seal(spot);
  await host.runtime.publishLogicalMulticast('events', 'changed', publish);
  assert.deepEqual(host.waiting(), []);
  assert.deepEqual(await host.runtime.freezeSpotRelocationIngress(seal), []);
  assert.deepEqual(host.dropped, [{ kind: 'spot_multicast', owner: 'room' }]);
  assert.equal(host.runtime.abortSpotMessageFollowIngress(seal), true);
  assert.deepEqual(host.waiting(), ['spot:room']);
});

test('a relocation that commits ends the publishes it carried', async (t) => {
  const host = fixture(t);
  host.runtime.setRequestSourceAcceptance((nodeRid, nodeGeneration) => ({
    nodeRid,
    nodeGeneration,
    ownerId: 'owner',
    leaseGeneration: 9n
  }));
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
  const target = {
    spot: spot.ref,
    targetNodeRid: 'target',
    targetNodeGeneration: 4n,
    authorityOwnerGeneration: 8n,
    ownerLeaseGeneration: 6n,
    storeVersion: 'target-version'
  };
  assert.equal(await host.runtime.commitSpotMessageFollowIngress(seal, target, 0), true);
  // Only the turn of the publish accepted before the seal is left, and it runs nothing.
  assert.deepEqual(host.waiting(), ['spot:room']);
});
