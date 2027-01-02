const { serviceRecord } = require('./helpers/framework-record');
const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkRoutePacketDispatcher
} = require('../../packages/framework/dist/runtime/channels/channel-dispatchers');
const {
  ZLinkDispatchErrorReporter
} = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');
const {
  encodeChannelEnvelopeParts
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { fixture } = require('./fixtures/raw-mesh-close');
const {
  encodeRouteMeshAdmission,
  serviceRecordCommand
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  decodeServiceWireRecord,
  encodeServiceRecord
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  encodeMultipartPayload
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');

const {
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  ServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ReadyDomain
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');

const rid = 'peer';
const first = 11n;
const replacement = 12n;
const command = ServiceWireCommand;

function setup(t) {
  const f = fixture();
  t.after(() => f.backend.close());
  const descriptor = {
    ...f.runtime.topology.localDescriptor(),
    nodeRoutingId: rid,
    advertisedEndpoint: 'tcp://127.0.0.2:28741'
  };
  const delivered = [];
  const dispatcher = new ZLinkRoutePacketDispatcher({
    routerChannelId: 'alpha',
    dispatchErrors: new ZLinkDispatchErrorReporter(),
    handlers: [
      {
        kind: 'send',
        packetName: 'Notice',
        handler: { handle: (payload) => delivered.push(payload.value) }
      }
    ]
  });

  const select = (generation) =>
    f.setRoutes(generation === undefined ? [] : [{ routingId: rid, routeGeneration: generation }]);
  const receive = async (routeGeneration, ...parts) => {
    f.records.push({
      sourceRid: rid,
      sourceRoute: Buffer.from(rid),
      routeGeneration,
      parts: serviceRecord(parts),
      close() {}
    });
    const result = await f.runtime.pumpOne();
    assert.equal(f.records.length, 0, 'the Framework consumed the Core receipt');
    return result;
  };
  const handshake = (kind, generation, peer = descriptor) =>
    receive(
      generation,
      kind === command.reject
        ? encodeServiceRecord('reject', { reason: 2 })
        : encodeRouteMeshAdmission(kind, peer)
    );
  const send = (generation, value) => {
    const envelope = encodeChannelEnvelopeParts(
      3,
      'alpha',
      'Notice',
      { value },
      undefined,
      undefined,
      undefined,
      undefined,
      false
    );
    return receive(
      generation,
      encodeServiceRecord('channelSend', {
        channelName: 'alpha',
        payloadDescriptor: {
          packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
          contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
        }
      }),
      encodeMultipartPayload(envelope.map((part) => Buffer.from(part)))
    );
  };
  const dispatch = async () => {
    const ready = f.backend.createReadyBatch(8);
    try {
      f.backend.drainReady(ReadyDomain.Application, ready);
      for (let i = 0; i < ready.records.length; i++) {
        const claim = ready.takeClaim(i);
        try {
          const batch = claim.recvBatch(f.backend.createReceiveBatch(8, 32));
          for (const record of batch.records) {
            try {
              await dispatcher.dispatchMesh(record);
            } finally {
              record.parts.forEach((part) => part.close());
              record.onTerminalCompletion?.();
            }
          }
        } finally {
          claim.release();
        }
      }
    } finally {
      ready.close();
    }
  };
  const admitFirst = async () => {
    select(first);
    await f.runtime.observeSelectedRoutes();
    assert.equal(await handshake(command.hello, first), 'infrastructure');
    assert.equal(await handshake(command.admit, first), 'infrastructure');
    assert.equal(f.runtime.isPeerRouteReady(rid), true);
  };
  const endFirst = async () => {
    select(undefined);
    await f.runtime.observeSelectedRoutes();
    assert.equal(f.runtime.isPeerRouteReady(rid), false);
  };
  return Object.assign(f, {
    descriptor,
    delivered,
    select,
    receive,
    handshake,
    send,
    dispatch,
    admitFirst,
    endFirst
  });
}

test('ChannelSend reaches its handler once after the pump observes route termination', async (t) => {
  const f = setup(t);
  await f.admitFirst();
  assert.equal(await f.send(first, 'current'), 'application');
  await f.dispatch();
  assert.deepEqual(f.delivered, ['current']);

  await f.endFirst();
  const result = await f.send(first, 'ended');
  await f.dispatch();
  assert.deepEqual(f.delivered, ['current', 'ended'], `ended-route receipt was ${result}`);
  assert.equal(f.runtime.mailbox.pendingMessages('application'), 0);
});

test('replacement HELLO cannot receive DATA or retire the ended admission before ADMIT', async (t) => {
  const f = setup(t);
  await f.admitFirst();
  await f.endFirst();
  const sent = [];
  f.onSubmit = (target, parts) => {
    assert.equal(target, rid);
    sent.push(serviceRecordCommand(decodeServiceWireRecord(parts).value));
  };
  f.select(replacement);
  assert.equal(await f.handshake(command.hello, replacement), 'infrastructure');
  assert.deepEqual(sent, [command.hello, command.admit]);
  assert.equal(await f.send(replacement, 'early'), 'dropped');
  assert.equal(await f.send(first, 'ended'), 'application');
  assert.equal(await f.handshake(command.admit, replacement), 'infrastructure');
  assert.equal(await f.send(first, 'superseded'), 'dropped');
  assert.equal(await f.send(replacement, 'replacement'), 'application');
  await f.dispatch();
  await f.dispatch();
  assert.deepEqual(f.delivered, ['ended', 'replacement']);
  assert.equal(f.runtime.mailbox.pendingMessages('application'), 0);
});

test('ended-route handshake cannot change selected-route admission', async (t) => {
  const f = setup(t);
  await f.admitFirst();
  await f.endFirst();
  f.select(replacement);
  await f.runtime.observeSelectedRoutes();
  for (const kind of [command.hello, command.admit, command.reject]) {
    assert.equal(await f.handshake(kind, first), 'dropped', `command ${kind}`);
    assert.equal(f.runtime.isPeerRouteReady(rid), false);
  }
  assert.equal(await f.handshake(command.update, first), 'dropped');
  assert.equal(await f.handshake(command.admit, replacement), 'infrastructure');
  assert.equal(f.runtime.isPeerRouteReady(rid), true);
});

test('descriptor withdrawal retires only the matching ended lifecycle after an empty receive', async (t) => {
  const f = setup(t);
  await f.admitFirst();
  await f.endFirst();
  const { lifecycleGeneration } = f.descriptor;
  f.runtime.forgetPeerExpectation(rid, lifecycleGeneration + 1n);
  assert.equal(await f.runtime.pumpOne(), 'noData');
  assert.equal(await f.send(first, 'retained-other-lifecycle'), 'application');
  f.runtime.forgetPeerExpectation(rid, lifecycleGeneration);
  assert.equal(await f.send(first, 'buffered-before-empty'), 'application');
  assert.equal(await f.runtime.pumpOne(), 'noData');
  assert.equal(await f.send(first, 'withdrawn'), 'dropped');
  await f.dispatch();
  assert.deepEqual(f.delivered, ['retained-other-lifecycle', 'buffered-before-empty']);
});

test('a replacement descriptor retires an ended admission of the previous lifecycle', async (t) => {
  const f = setup(t);
  await f.admitFirst();
  await f.endFirst();
  f.select(replacement);
  assert.equal(
    await f.handshake(command.hello, replacement, {
      ...f.descriptor,
      lifecycleGeneration: f.descriptor.lifecycleGeneration + 1n
    }),
    'infrastructure'
  );
  assert.equal(await f.send(first, 'previous-lifecycle'), 'dropped');
});

test('explicit peer removal retires its admission after an empty receive', async (t) => {
  const f = setup(t);
  await f.admitFirst();
  await f.endFirst();
  assert.equal(await f.send(first, 'retained'), 'application');
  f.backend.disconnectPeer(rid, f.descriptor.lifecycleGeneration);
  assert.equal(await f.send(first, 'buffered-before-empty'), 'application');
  assert.equal(await f.runtime.pumpOne(), 'noData');
  assert.equal(await f.send(first, 'removed'), 'dropped');
  await f.dispatch();
  assert.deepEqual(f.delivered, ['retained', 'buffered-before-empty']);
});

test('withdrawal while selected retires the ended admission after route end and empty receive', async (t) => {
  const f = setup(t);
  f.backend.expectPeer({
    nodeRoutingId: rid,
    endpoint: f.descriptor.advertisedEndpoint,
    lifecycleGeneration: f.descriptor.lifecycleGeneration
  });
  await f.admitFirst();
  f.runtime.forgetPeerExpectation(rid, f.descriptor.lifecycleGeneration);
  assert.equal(await f.runtime.pumpOne(), 'noData');
  await f.endFirst();
  assert.equal(await f.send(first, 'buffered-after-end'), 'application');
  assert.equal(await f.runtime.pumpOne(), 'noData');
  assert.equal(await f.send(first, 'after-empty'), 'dropped');
  await f.dispatch();
  assert.deepEqual(f.delivered, ['buffered-after-end']);
});

test('retiring an ended admission wakes receive once when unpaused and does not spin when paused', async (t) => {
  const {
    ApplicationJobQueue,
    resolveApplicationJobQueueConfiguration
  } = require('../../packages/framework/dist/runtime/host/application-job-queue');
  const { ZLinkNodeRawMeshBackend } = require('../../packages/framework/dist/internal');
  const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');

  let routes = [];
  let receiveCalls = 0;
  const records = [];
  const router = {
    setRoutingId() {},
    setReceiveFlowState() {},
    setReadableHandler() {},
    bind() {},
    localEndpoint: () => 'tcp://127.0.0.2:28740',
    routesSnapshot: () => routes,
    submitSend: () => ({ result: SubmitResult.Ok, admitted: Promise.resolve() }),
    receive() {
      receiveCalls += 1;
      return records.shift();
    }
  };
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n)
  );
  const backend = new ZLinkNodeRawMeshBackend(
    'wake-mesh',
    'local',
    {
      createHost: () => ({
        createRouter: () => router,
        shutdown() {},
        close() {}
      })
    },
    queue
  );
  t.after(() => backend.close());
  backend.setBind('tcp://127.0.0.2:0');
  backend.start();
  const runtime = backend.runtime;
  const descriptor = {
    ...runtime.topology.localDescriptor(),
    nodeRoutingId: rid,
    advertisedEndpoint: 'tcp://127.0.0.2:28741'
  };

  const pushAndPump = async (generation, ...parts) => {
    records.push({
      sourceRid: rid,
      sourceRoute: Buffer.from(rid),
      routeGeneration: generation,
      parts: serviceRecord(parts),
      close() {}
    });
    return await runtime.pumpOne();
  };

  // Part 1: Unpaused — retiring wakes receive once and clears ended admission.
  routes = [{ routingId: rid, routeGeneration: first }];
  await runtime.observeSelectedRoutes();
  await pushAndPump(first, encodeRouteMeshAdmission(command.hello, descriptor));
  await pushAndPump(first, encodeRouteMeshAdmission(command.admit, descriptor));
  routes = [];
  await runtime.observeSelectedRoutes();
  const callsBeforeRetire = receiveCalls;
  runtime.retireEndedAdmission(rid, descriptor.lifecycleGeneration);
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(receiveCalls, callsBeforeRetire + 1, 'unpaused retire must wake empty receive once');
  assert.equal(
    await pushAndPump(
      first,
      encodeServiceRecord('channelSend', {
        channelName: 'alpha',
        payloadDescriptor: {
          packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
          contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
        }
      })
    ),
    'dropped'
  );

  // Part 2: Paused — retiring must NOT spin or clear until permit is released.
  routes = [{ routingId: rid, routeGeneration: replacement }];
  await runtime.observeSelectedRoutes();
  await pushAndPump(replacement, encodeRouteMeshAdmission(command.hello, descriptor));
  await pushAndPump(replacement, encodeRouteMeshAdmission(command.admit, descriptor));
  routes = [];
  await runtime.observeSelectedRoutes();

  const { holdJobMemory } = require('./helpers/job-memory');
  const blocker = holdJobMemory(queue);
  assert.equal(await runtime.pumpBatch(true, false, false), false);
  const callsWhilePaused = receiveCalls;
  runtime.retireEndedAdmission(rid, descriptor.lifecycleGeneration);
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(receiveCalls, callsWhilePaused, 'paused retire must not busy-spin receive');

  blocker.releaseAfterInternalProcessing();
  blocker.releaseStorage?.();
  await new Promise((r) => setTimeout(r, 30));
  assert.ok(
    receiveCalls > callsWhilePaused,
    'releasing permit must resume and drain empty receive'
  );
  assert.equal(
    await pushAndPump(
      replacement,
      encodeServiceRecord('channelSend', {
        channelName: 'alpha',
        payloadDescriptor: {
          packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
          contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
        }
      })
    ),
    'dropped'
  );
});

test('missing descriptor defers intent removal and retains request source until ended admission clears', async (t) => {
  const {
    ZLinkAutoConnectReconciler
  } = require('../../packages/framework/dist/runtime/locations/auto-connect-reconciler');
  const {
    ZLinkLocationAutoConnectType,
    ZLinkLocationRole
  } = require('../../packages/framework/dist/contracts/Locations/Values');
  const {
    ZLinkRequestSourceResolver
  } = require('../../packages/framework/dist/runtime/locations/request-source-resolver');
  const {
    spotNodeAutoConnectCapability
  } = require('../../packages/framework/dist/runtime/spots/spot-node-autoconnect');

  const f = setup(t);
  let nextIntentId = 100n;
  let connectedCalls = 0;
  let disconnectedCalls = 0;
  f.backend.connectPeer = () => {
    connectedCalls += 1;
    return nextIntentId++;
  };
  f.backend.removePeerConnection = () => {
    disconnectedCalls += 1;
  };
  const capability = spotNodeAutoConnectCapability(
    'close-mesh',
    { router: { bind: 'tcp://127.0.0.2:0' } },
    f.backend
  );
  const peerRow = {
    autoConnectType: ZLinkLocationAutoConnectType.RouteMesh,
    meshName: 'close-mesh',
    role: ZLinkLocationRole.Router,
    nodeRid: rid,
    lifecycleGeneration: f.descriptor.lifecycleGeneration,
    descriptorRevision: 1n,
    endpoint: f.descriptor.advertisedEndpoint,
    securityIdentity: f.descriptor.securityIdentity,
    ownerId: 'peer-owner',
    leaseGeneration: 1n,
    state: 'serving',
    acceptingWork: true
  };
  let currentRows = [peerRow];
  const reconciler = new ZLinkAutoConnectReconciler({
    local: capability.local,
    executor: capability.executor,
    runtime: {
      isOwnerPublishAllowed: () => true,
      getCurrentOwnerToken: () => ({ ownerId: 'local-owner', leaseGeneration: 1n }),
      writePeer: async () => 1n,
      removePeer: async () => {}
    },
    peerResolver: {
      async listLivePeers() {
        return currentRows;
      }
    }
  });
  const { encodeRoutingIdStorageHex } = require('../../packages/framework/dist/runtime/routing-id');
  const ridHex = encodeRoutingIdStorageHex(rid);
  const sources = new ZLinkRequestSourceResolver({
    hasStoreTimeReached: () => false,
    listMeshNodes: async () => [],
    readOwnerLease: async () => ({
      kind: 'found',
      token: { ownerId: 'peer-owner', leaseGeneration: 1n },
      leaseExpiresAt: new Date(Date.now() + 60_000),
      storeNow: new Date()
    })
  });

  await reconciler.tick();
  assert.equal(connectedCalls, 1, 'expected reconciler to connect peer on first tick');
  sources.observeDescriptors('close-mesh', sources.beginRead(), [
    {
      meshName: 'close-mesh',
      rid,
      lifecycleGeneration: f.descriptor.lifecycleGeneration,
      descriptorRevision: 1n,
      endpoint: f.descriptor.advertisedEndpoint,
      securityIdentity: f.descriptor.securityIdentity,
      ownerId: 'peer-owner',
      leaseGeneration: 1n,
      state: 'serving',
      objectRole: 'server',
      placementWeight: 100
    }
  ]);
  const initialFence = await sources.accept(
    'close-mesh',
    rid,
    f.descriptor.lifecycleGeneration,
    ridHex
  );
  assert.ok(initialFence !== undefined, 'expected initial fence to be verified');

  await f.admitFirst();
  await f.endFirst();

  // Peer descriptor disappears while ended admission still exists.
  currentRows = [];
  await sources.observeLiveDescriptors('close-mesh', []);
  sources.pruneDisconnectedTargetCandidates(
    'close-mesh',
    (nodeRoutingId, nodeGeneration) =>
      f.backend.retainsPeerAdmission?.(nodeRoutingId, nodeGeneration) ??
      f.backend.isPeerRouteReady(nodeRoutingId, nodeGeneration)
  );
  assert.ok(
    (await sources.accept('close-mesh', rid, f.descriptor.lifecycleGeneration, ridHex)) !==
      undefined,
    'remembered source must be retained while ended admission remains'
  );
  await reconciler.tick();
  assert.equal(disconnectedCalls, 0, 'intent removal must defer while ended admission remains');

  // Retired wake drains empty receive; next reconcile removes intent & prunes source without reconnect.
  const clearDeadline = Date.now() + 30_000;
  while (f.backend.retainsPeerAdmission(rid, f.descriptor.lifecycleGeneration)) {
    assert.ok(Date.now() < clearDeadline, 'ended admission did not clear after retired wake');
    await new Promise((r) => setTimeout(r, 5));
  }
  await reconciler.tick();
  sources.pruneDisconnectedTargetCandidates(
    'close-mesh',
    (nodeRoutingId, nodeGeneration) =>
      f.backend.retainsPeerAdmission?.(nodeRoutingId, nodeGeneration) ??
      f.backend.isPeerRouteReady(nodeRoutingId, nodeGeneration)
  );
  assert.equal(disconnectedCalls, 1, 'intent must be removed after ended admission clears');
  assert.equal(
    await sources.accept('close-mesh', rid, f.descriptor.lifecycleGeneration, ridHex),
    undefined,
    'remembered source must be pruned after ended admission clears without reconnect'
  );
});
