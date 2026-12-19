const { serviceRecord } = require('./helpers/framework-record');
const assert = require('node:assert/strict');
const test = require('node:test');
const { setImmediate: turn } = require('node:timers/promises');
const { ZLinkBackendResultError, SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { RawServiceMeshRuntime } = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const { ApplicationJobQueue, resolveApplicationJobQueueConfiguration } = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  encodeRouteMeshAdmission,
  serviceRecordCommand
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  decodeServiceWireRecord,
  encodeServiceRecord
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const { SERVICE_WIRE_REQUIRED_CAPABILITY, ServiceWireCommand } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');

const applicationPayload = {
  packetName: 'Notice',
  contentType: 'application/octet-stream',
  payload: Buffer.from('payload')
};

function fixture() {
  const descriptor = rid => ({
    meshName: 'send-results', nodeRoutingId: rid, lifecycleGeneration: 1n, descriptorRevision: 1n,
    advertisedEndpoint: `inproc://send-results-${rid}`, channels: [{ name: 'channel', weight: 100 }],
    state: 'serving', securityIdentity: 'default', applicationVersion: 1n,
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY], objectRole: 'server',
    placementWeight: 100, activeCapacityLimit: 100, pendingCapacityLimit: 16,
    activeCapacityUsed: 0, pendingCapacityUsed: 0
  });
  const received = [];
  const sent = [];
  let failure;
  const routes = new Set();
  const router = {
    allocateRecord: require('./helpers/framework-record').allocateRecordBuffer,
    setRoutingId() {}, bind() {}, close() {}, setReceiveFlowState() {}, localEndpoint() { return descriptor("local").advertisedEndpoint; },
    submitSend(target, parts) {
      sent.push({ target, command: serviceRecordCommand(decodeServiceWireRecord(parts).value) });
      if (failure !== undefined) {
        const error = failure;
        failure = undefined;
        if (error.phase === 'completion') {
          return { result: SubmitResult.Backpressured, admitted: Promise.reject(error) };
        }
        throw error;
      }
      return { result: SubmitResult.Ok, admitted: Promise.resolve() };
    },
    async send(target, parts) {
      sent.push({ target, command: serviceRecordCommand(decodeServiceWireRecord(parts).value) });
      if (failure !== undefined) { const error = failure; failure = undefined; throw error; }
    },
    receive() { return received.shift(); },
    routesSnapshot() {
      return [...routes].map((routingId) => ({ routingId, routeGeneration: 1n }));
    }
  };
  const runtime = new RawServiceMeshRuntime({
    descriptor: descriptor('local'),
    applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
    bindingPort: { createHost: () => ({ createRouter: () => router, shutdown() {}, close() {} }) }
  });
  runtime.start();
  return {
    runtime, sent,
    selectPeer(rid = 'peer') {
      routes.add(rid);
    },
    fail(error) { failure = error; },
    enqueue(rid, parts) { received.push({ sourceRid: rid, sourceRoute: Buffer.from(rid), routeGeneration: 1n, parts: serviceRecord(parts), close() {} }); },
    async admit(rid) {
      this.selectPeer(rid);
      this.enqueue(rid, [encodeRouteMeshAdmission(ServiceWireCommand.admit, descriptor(rid))]);
      assert.equal(await runtime.pumpOne(0), 'infrastructure');
      assert.ok(runtime.topology.peer(rid));
    },
    descriptor
  };
}

for (const result of [SubmitResult.NotConnected, SubmitResult.NotFound]) {
  for (const phase of ['submit', 'completion']) {
    const routeError = () => new ZLinkBackendResultError('submit', result, undefined, { phase });
    test(`route absence ${result}/${phase} leaves selected-route HELLO pending remote ADMIT`, async () => {
      const f = fixture();
      try {
        f.selectPeer();
        f.fail(routeError());
        assert.equal(await f.runtime.observeSelectedRoutes(), 1);
        assert.equal(f.runtime.topology.peer('peer'), undefined);
        f.fail(routeError());
        assert.equal(await f.runtime.announcePeer('peer'), phase !== 'submit');
        await turn();
        assert.equal(f.sent.length, 2);
        assert.ok(f.sent.every(record => record.command === ServiceWireCommand.hello));
      } finally { f.runtime.close(); }
    });
    for (const response of ['reject', 'admit', 'livenessAck']) {
      test(`route absence ${result}/${phase} completes received ${response} without exception`, async () => {
        const f = fixture();
        try {
          f.selectPeer();
          await f.runtime.observeSelectedRoutes();
          if (response === 'livenessAck') await f.admit('peer');
          const parts = response === 'livenessAck'
            ? [encodeServiceRecord('livenessProbe', { probeId: 1n })]
            : [encodeRouteMeshAdmission(ServiceWireCommand.hello, {
                ...f.descriptor('peer'), ...(response === 'reject' ? { meshName: 'wrong-mesh' } : {})
              })];
          f.enqueue('peer', parts);
          f.fail(routeError());
          // Backpressured is submitted; only immediate route rejection drops a response.
          assert.equal(await f.runtime.pumpOne(0), phase === 'submit' && response === 'livenessAck' ? 'dropped' : 'infrastructure');
        } finally { f.runtime.close(); }
      });
    }
    test(`route absence ${result}/${phase} preserves descriptor updates to later peers and channel result`, async () => {
      const f = fixture();
      try {
        await f.admit('first'); await f.admit('second');
        f.sent.length = 0;
        f.fail(routeError());
        await f.runtime.updateLocalDescriptor({ placementWeight: 50 });
        assert.deepEqual(f.sent.map(record => record.target), ['first', 'second']);
        const tick = await f.runtime.tickLiveness(0);
        for (const probe of tick.probes) {
          f.enqueue(probe.nodeRoutingId, [encodeServiceRecord('livenessAck', { probeId: probe.probeId })]);
          assert.equal(await f.runtime.pumpOne(1), 'infrastructure');
        }
        assert.equal(f.runtime.isPeerRouteReady('first'), true);
        f.fail(routeError());
        assert.equal(await f.runtime.sendToChannel('channel', applicationPayload), SubmitResult.NotConnected);
      } finally { f.runtime.close(); }
    });
  }
}

test('non-route submission failures propagate from receive and update paths', async () => {
  for (const cause of [new Error('adapter failure'), new ZLinkBackendResultError('submit', SubmitResult.Terminated, undefined, { phase: 'completion' })]) {
    const f = fixture();
    try {
      f.selectPeer();
      await f.runtime.observeSelectedRoutes();
      f.enqueue('peer', [encodeRouteMeshAdmission(ServiceWireCommand.hello, f.descriptor('peer'))]); f.fail(cause);
      if (cause.phase === 'completion') {
        assert.equal(await f.runtime.pumpOne(0), 'infrastructure');
        await turn();
        await assert.rejects(f.runtime.pumpBatch(false), error => error === cause);
      } else {
        await assert.rejects(f.runtime.pumpOne(0), error => error === cause);
      }
      await f.admit('peer'); f.fail(cause);
      await assert.rejects(f.runtime.updateLocalDescriptor({ placementWeight: 50 }), error => error === cause);
    } finally { f.runtime.close(); }
  }
});

test('route absence during a liveness probe does not prevent probes to later peers', async () => {
  const f = fixture();
  try {
    await f.admit('first'); await f.admit('second');
    f.sent.length = 0;
    f.fail(new ZLinkBackendResultError('submit', SubmitResult.NotFound, undefined, { phase: 'completion' }));
    const tick = await f.runtime.tickLiveness(0);
    assert.equal(tick.probes.length, 2);
    assert.deepEqual(f.sent.map(record => record.target), ['first', 'second']);
  } finally { f.runtime.close(); }
});
