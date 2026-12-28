'use strict';
// Spot messaging §4: each request that Message Follow forwards or holds gets one terminal reply.
const assert = require('node:assert/strict');
const test = require('node:test');
const { setImmediate: turn } = require('node:timers/promises');
const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ApplicationIngressRecordOwner
} = require('../../packages/framework/dist/runtime/application-jobs/application-ingress-record-owner');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  M6bServiceWireCommand,
  decodeStatefulReply,
  encodeInstanceSpotHeader,
  encodeStatefulReply
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const deferred = require('./helpers/deferred.cjs');

const REQUESTER = { rid: 'requester', generation: 7n };
const FOLLOW_MS = 60_000;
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

/** A host whose Spot is moving to another node. The new owner answers through `forwarded`. */
function startHost(t) {
  let now = performance.now();
  t.mock.method(performance, 'now', () => now);
  let receive;
  const forwarded = [];
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 8n }, () => 1n)
  );
  const raw = {
    topology: { localDescriptor: () => undefined, peer: () => undefined },
    setServiceIngress(handler) {
      receive = handler;
    },
    beginInfrastructureRequest: (timeoutMs) => ({
      id: 1n,
      deadlineMs: now + timeoutMs,
      promise: new Promise(() => {}),
      isPending: () => true,
      complete() {},
      fail() {}
    }),
    observePeerRoute: () => ({ ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved: () => () => {},
    requestService() {
      const reply = deferred();
      forwarded.push(reply);
      return reply.promise;
    },
    sendService: async () => true,
    replyService: (record, parts) => record.reply(parts)
  };
  const runtime = new ServiceStatefulRuntime(raw, route.targetNodeRid, route.targetNodeGeneration);
  t.after(() => runtime.close());
  runtime.restoreSpotAuthority(
    route.targetSpotId,
    'instance_spot',
    'room',
    route.objectGeneration,
    route.authorityOwnerGeneration
  );
  runtime.registerInstanceIntent('room', route);
  const target = {
    ...fence,
    targetNodeRid: 'next-node',
    authorityOwnerGeneration: fence.authorityOwnerGeneration + 1n,
    ownerId: 'next-owner'
  };
  const seal = runtime.sealSpotMessageFollowIngress(fence);
  return {
    runtime,
    forwarded,
    relocate: (followMs) => runtime.commitSpotMessageFollowIngress(seal, target, followMs),
    passFollow() {
      now += FOLLOW_MS + 1;
    },
    /** Sends one request. `replies` has the terminal results, `released` counts its freed bytes. */
    async request(id, local) {
      const sent = { replies: [], released: 0 };
      const parts = [
        encodeInstanceSpotHeader(
          route,
          REQUESTER.generation,
          REQUESTER.rid,
          undefined,
          'request',
          { high: 1n, low: id },
          id,
          undefined,
          false,
          application
        ),
        payload
      ];
      const received = { close() { sent.released++; } };
      const permit = queue.acquireOrResume(assert.fail, assert.fail, undefined, 'remote');
      assert.ok(permit);
      const applicationJobOwner = ApplicationIngressRecordOwner.create(
        queue,
        permit,
        received,
        0
      );
      const ingress = {
        ...decodeRouteMeshIngress(parts, true),
        command: M6bServiceWireCommand.instanceSpot,
        sourceRoutingId: REQUESTER.rid,
        sourceNodeGeneration: REQUESTER.generation,
        requestSequence: id,
        reply(reply) {
          const { terminalResult } = decodeStatefulReply(reply, id, 'instanceSpotRequest');
          sent.replies.push(terminalResult);
        },
        parts,
        applicationJobOwner
      };
      try {
        if (local) {
          const pending = { id, reply: (result) => sent.replies.push(result.terminalResult) };
          await runtime.submitLocalRequest(ingress, pending, 'instanceSpotRequest');
        } else {
          await receive(ingress);
        }
      } finally {
        applicationJobOwner.close();
      }
      return sent;
    }
  };
}

async function startRelocated(t) {
  const host = startHost(t);
  assert.equal(await host.relocate(FOLLOW_MS), true);
  return host;
}

const answer = (id) => [
  encodeStatefulReply(id, RequestResult.Ok, 0, undefined, application),
  payload
];

for (const local of [false, true]) {
  test(`a forwarded request gets the reply of the new owner once (local=${local})`, async (t) => {
    const host = await startRelocated(t);
    const first = await host.request(1n, local);
    const second = await host.request(2n, local);
    assert.equal(host.forwarded.length, 1);

    host.passFollow();
    const third = await host.request(3n, false);
    assert.deepEqual(first, { replies: [], released: 0 });
    assert.equal(second.replies.length, 1);
    assert.notEqual(second.replies[0], RequestResult.Ok);
    assert.equal(second.released, 1);
    assert.equal(third.replies.length, 1);

    host.forwarded[0].resolve(answer(1n));
    await turn();
    assert.deepEqual(first, { replies: [RequestResult.Ok], released: 1 });
    assert.equal(second.replies.length, 1);
    assert.equal(second.released, 1);
    assert.equal(host.forwarded.length, 1);
  });

  test(`every request gets one reply when Message Follow is off (local=${local})`, async (t) => {
    const host = startHost(t);
    const relocated = host.relocate(0);
    const requests = [host.request(1n, local), host.request(2n, local)];
    assert.equal(host.forwarded.length, 1);

    assert.equal(await relocated, true);
    const [first, second] = await Promise.all(requests);
    assert.deepEqual(first, { replies: [], released: 0 });
    assert.equal(second.replies.length, 1);
    assert.notEqual(second.replies[0], RequestResult.Ok);
    assert.equal(second.released, 1);

    host.forwarded[0].resolve(answer(1n));
    await turn();
    assert.deepEqual(first, { replies: [RequestResult.Ok], released: 1 });
    assert.equal(second.replies.length, 1);
    assert.equal(second.released, 1);
    assert.equal(host.forwarded.length, 1);
  });

  test(`a forwarded request keeps its bytes until its reply when the host closes (local=${local})`, async (t) => {
    const host = await startRelocated(t);
    const first = await host.request(1n, local);
    const second = await host.request(2n, local);

    host.runtime.close();
    assert.deepEqual(first, { replies: [], released: 0 });
    assert.deepEqual(second, { replies: [], released: 1 });

    host.forwarded[0].resolve(answer(1n));
    await turn();
    assert.deepEqual(first, { replies: [RequestResult.Ok], released: 1 });
    assert.deepEqual(second, { replies: [], released: 1 });
  });
}
