const { recordBytes, serviceRecord, serviceHead } = require('./helpers/framework-record');
const { ServiceWireCommand: generatedServiceCommand } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { createRelayHost } = require('./fixtures/relay-host');
const assert = require('node:assert/strict');
const test = require('node:test');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const framework = require('../../packages/framework/dist/internal');
const wire = require('./helpers/route-mesh-wire');

test('admission decoder rejects a different command with the same descriptor', () => {
  const descriptor = {
    meshName: 'mesh', nodeRoutingId: 'peer', lifecycleGeneration: 1n,
    descriptorRevision: 1n, advertisedEndpoint: 'inproc://peer', channels: [],
    securityIdentity: 'default', state: 'serving', applicationVersion: 1n,
    protocolCapabilities: [], objectRole: 'none', placementWeight: 1,
    activeCapacityLimit: 0, pendingCapacityLimit: 0, activeCapacityUsed: 0, pendingCapacityUsed: 0
  };
  const head = wire.encodeRouteMeshAdmission(generatedServiceCommand.admit, descriptor);
  assert.throws(
    () => wire.decodeRouteMeshAdmission(head, generatedServiceCommand.update, descriptor.nodeRoutingId),
    { code: 'ERR_ASSERTION' }
  );
});

test('discovery sends HELLO while Location Store admission is closed', async (t) => {
  const meshName = `peer-discovery-${process.pid}`;
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder.addRouteMesh(meshName).listen(`inproc://${meshName}`).routingId('discovering-node');
  });
  const { host, admission } = createRelayHost({ registration });
  let ownerOpen = false;
  try {
    await host.start();
    t.mock.method(admission, 'ownerAdmissionOpen', () => ownerOpen);
    const backend = host.spotNodeRuntime.meshNode(meshName);
    const raw = backend.runtime;
    const sent = [];
    t.mock.method(raw.router, 'routesSnapshot', () => [
      { routingId: 'peer', routeGeneration: 1n }
    ]);
    t.mock.method(raw.router, 'submitSend', (_target, parts) => {
      sent.push(wire.decodeHeader(serviceHead(parts)).command);
      return { result: SubmitResult.Ok, admitted: Promise.resolve() };
    });
    const discovered = {
      nodeRoutingId: 'peer', endpoint: 'inproc://peer',
      securityIdentity: 'default', lifecycleGeneration: 1n
    };
    await raw.observeSelectedRoutes();
    backend.expectPeer(discovered);
    assert.equal(admission.accepts(meshName), false);
    assert.deepEqual(sent, [generatedServiceCommand.hello]);
    ownerOpen = true;
    backend.expectPeer(discovered);
    assert.equal(admission.accepts(meshName), true);
    assert.deepEqual(sent, [generatedServiceCommand.hello],
      'opening application admission leaves the transport exchange in progress');
    admission.seal(meshName);
    backend.expectPeer(discovered);
    assert.deepEqual(sent, [generatedServiceCommand.hello],
      'discovery cannot bypass shutdown admission');
  } finally { await host.stop(); }
});

for (const withChannel of [true, false]) {
  test(`host shutdown seals raw mesh Hello and preserves Draining Update (channel=${withChannel})`, async (t) => {
    const meshName = `shutdown-seal-${withChannel}-${process.pid}`;
    const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
      const mesh = builder
        .addRouteMesh(meshName)
        .listen(`inproc://${meshName}`)
        .routingId('sealed-node');
      if (withChannel) mesh.channel('work').server();
    });
    const { host, admission } = createRelayHost({ registration });
    let claim;
    let shutdown;
    try {
      await host.start();
      const backend = host.spotNodeRuntime.meshNode(meshName);
      const raw = backend.runtime;
      const incoming = [];
      const sent = [];
      let resolvePublished;
      const published = new Promise((resolve) => {
        resolvePublished = resolve;
      });
      t.mock.method(raw.router, 'receive', () => incoming.shift());
      // Both peers have a Core selected route of generation 1 (Core ROUTER §10.1).
      t.mock.method(raw.router, 'routesSnapshot', () => [
        { routingId: 'admitted-peer', routeGeneration: 1n },
        { routingId: 'new-peer', routeGeneration: 1n }
      ]);
      t.mock.method(raw.router, 'send', async (target, parts) => {
        const copied = parts.map((part) => Buffer.from(recordBytes(part)));
        sent.push({ target, parts: copied });
        for (const part of parts) part.close?.();
        if (wire.decodeHeader(serviceHead(copied)).command === generatedServiceCommand.update)
          resolvePublished();
      });
      t.mock.method(raw.router, 'submitSend', (target, parts) => {
        sent.push({ target, parts: parts.map((part) => Buffer.from(recordBytes(part))) });
        for (const part of parts) part.close?.();
        return { result: SubmitResult.Ok, admitted: Promise.resolve() };
      });
      const local = raw.topology.localDescriptor();
      const admitted = {
        ...local,
        nodeRoutingId: 'admitted-peer',
        advertisedEndpoint: 'inproc://admitted-peer'
      };
      const newcomer = {
        ...local,
        nodeRoutingId: 'new-peer',
        advertisedEndpoint: 'inproc://new-peer'
      };
      const receive = async (peer, parts) => {
        incoming.push({ sourceRid: peer.nodeRoutingId, routeGeneration: 1n, parts: parts[0]?.length ? serviceRecord(parts) : parts, close() {} });
        return raw.pumpOne();
      };
      await raw.observeSelectedRoutes();
      assert.equal(
        await receive(admitted, [
          wire.encodeRouteMeshAdmission(generatedServiceCommand.hello, admitted)
        ]),
        'infrastructure'
      );
      assert.equal(
        wire.decodeHeader(serviceHead(sent.at(-1).parts)).command,
        generatedServiceCommand.admit
      );
      assert(raw.topology.peer(admitted.nodeRoutingId));
      raw.expectPeerByRoutingId(newcomer.advertisedEndpoint, newcomer.nodeRoutingId);
      await raw.observeSelectedRoutes();
      assert.equal(
        sent.filter(
          (record) =>
            record.target === newcomer.nodeRoutingId &&
            wire.decodeHeader(serviceHead(record.parts)).command === generatedServiceCommand.hello
        ).length,
        1
      );
      sent.length = 0;

      claim = admission.claim(meshName, 'accepted work held during shutdown');
      shutdown = host.shutdown({ deadlineMs: 1000 });
      await published;
      assert.equal(admission.accepts(meshName), false);
      assert.equal(await raw.announceExpectedPeers(), 0);
      assert.equal(await raw.announcePeer(newcomer.nodeRoutingId), false);
      for (const parts of [
        [],
        [Buffer.alloc(0)],
        [wire.encodeRouteMeshAdmission(generatedServiceCommand.hello, newcomer)]
      ]) {
        assert.equal(await receive(newcomer, parts), 'dropped');
      }
      assert.equal(raw.topology.peer(newcomer.nodeRoutingId), undefined);
      assert.equal(
        await receive(admitted, [
          wire.encodeRouteMeshAdmission(generatedServiceCommand.update, {
            ...admitted,
            descriptorRevision: admitted.descriptorRevision + 1n,
            state: 'draining'
          })
        ]),
        'infrastructure'
      );
      assert.equal(raw.topology.peer(admitted.nodeRoutingId).descriptor.state, 'draining');
      assert.equal(sent.length, 1, 'shutdown publishes one descriptor even without channels');
      assert.equal(sent[0].target, admitted.nodeRoutingId);
      const update = wire.decodeRouteMeshAdmission(
        serviceHead(sent[0].parts),
        generatedServiceCommand.update,
        local.nodeRoutingId
      );
      assert.equal(update.state, 'draining');
      assert(update.channels.every((channel) => channel.weight === 0));
      assert.equal(raw.topology.localDescriptor().state, 'draining');
      claim.close();
      claim = undefined;
      assert.equal((await shutdown).outcome, framework.ZLinkFrameworkTerminationOutcome.Stopped);
    } finally {
      claim?.close();
      if (shutdown !== undefined) await shutdown;
      await host.stop();
    }
  });
}
