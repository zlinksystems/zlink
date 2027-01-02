'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  decodeServiceWireFields
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const wire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const routeWire = require('./helpers/route-mesh-wire');
const protocol = require('../../packages/framework/dist/runtime/streams/protocol');
const {
  RequestResult,
  SubmitResult
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const { serviceRecord } = require('./helpers/framework-record');

function descriptor(nodeRoutingId, lifecycleGeneration = 7n) {
  return {
    meshName: 'reply-relay-reservation',
    nodeRoutingId,
    lifecycleGeneration,
    descriptorRevision: 1n,
    advertisedEndpoint: `inproc://reply-relay-${nodeRoutingId}`,
    channels: [],
    state: 'serving',
    securityIdentity: 'default',
    applicationVersion: 1n,
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    objectRole: 'server',
    placementWeight: 100,
    activeCapacityLimit: 100,
    pendingCapacityLimit: 10,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0
  };
}

async function withDeadline(promise, label, timeoutMs = 500) {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(`${label} timed out`)), timeoutMs);
      })
    ]);
  } finally {
    clearTimeout(timer);
  }
}

function createSubmittedTicket() {
  let resolveSettled;
  const settled = new Promise((resolve) => {
    resolveSettled = resolve;
  });
  let currentTurn;
  return {
    settled,
    settle() {
      resolveSettled();
    },
    setTurn(turn) {
      currentTurn = turn;
    },
    clearTurn(turn) {
      if (currentTurn === turn) currentTurn = undefined;
    },
    get turn() {
      return currentTurn;
    }
  };
}

async function setupBoundSessionFixture() {
  const incoming = [];
  const deliveredPushes = [];
  const sourceDesc = descriptor('source', 7n);
  const targetDesc = descriptor('target', 11n);
  const routeGeneration = 9n;
  const raw = new RawServiceMeshRuntime({
    descriptor: sourceDesc,
    applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
    bindingPort: {
      createHost: () => ({
        createRouter: () => ({
          setRoutingId() {},
          setReceiveFlowState() {},
          bind() {},
          localEndpoint: () => sourceDesc.advertisedEndpoint,
          routesSnapshot: () => [{ routingId: 'target', routeGeneration }],
          receive: () => incoming.shift(),
          send: async () => {},
          submitSend: () => ({ result: SubmitResult.Ok, admitted: Promise.resolve() }),
          request: (_rid, _parts, _timeout, callback) => {
            callback?.(RequestResult.Ok, []);
            return SubmitResult.Ok;
          },
          submitRequest: () => ({ result: SubmitResult.Ok, admitted: Promise.resolve() }),
          close() {}
        }),
        close() {}
      })
    }
  });
  raw.start();
  await raw.observeSelectedRoutes();
  for (const command of [ServiceWireCommand.hello, ServiceWireCommand.admit]) {
    incoming.push({
      sourceRid: 'target',
      routeGeneration,
      parts: serviceRecord([routeWire.encodeRouteMeshAdmission(command, targetDesc)]),
      close() {}
    });
    assert.equal(await raw.pumpOne(), 'infrastructure');
  }

  const stateful = new ServiceStatefulRuntime(raw, 'source', 7n);
  stateful.setSessionOwnerDescriptors({
    local: () => ({ ownerId: 'owner-source', leaseGeneration: 9n }),
    peer: async () => ({ ownerId: 'owner-target', leaseGeneration: 3n })
  });

  const actor = { actorId: 'actor-1', nodeRid: 'target', generation: 1n };
  const fence = {
    targetNodeGeneration: 11n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 3n
  };
  const actorFence = { actor, ...fence };

  let requestParts;
  raw.requestService = (_rid, parts, _timeout, admitted) => {
    const decoded = wire.decodeStatefulHeader(decodeServiceWireFields(parts).value);
    if (decoded.kind === 'boundSessionBind') {
      return Promise.resolve([
        wire.encodeStatefulReply(
          decoded.correlation,
          RequestResult.Ok,
          0,
          decoded.binding.state === 'active'
            ? {
                kind: 'streamBind',
                bindingGeneration: decoded.binding.generation,
                authorityOwnerGeneration: decoded.actor.authorityOwnerGeneration
              }
            : undefined
        )
      ]);
    }
    requestParts = parts;
    admitted?.();
    return new Promise(() => {});
  };

  let resolvePush;
  const pushDelivered = new Promise((resolve) => {
    resolvePush = resolve;
  });
  const bind = await stateful.bindSession(
    'stream',
    actor,
    1000,
    async (_rid, message) => {
      deliveredPushes.push(Buffer.from(message.payload));
      resolvePush();
    },
    undefined,
    fence
  ).promise;
  assert.equal(bind.terminalResult, RequestResult.Ok);
  const [binding] = stateful.sessionBindings('stream');
  assert.ok(binding !== undefined);

  const submitted = createSubmittedTicket();
  const boundSession = {
    sessionRid: binding.sessionRid,
    bindingGeneration: binding.bindingGeneration,
    sequence: 1n
  };
  const pending = stateful.requestToActor(
    actor,
    { packetName: 'Probe', contentType: 'application/json', payload: Buffer.from('{}') },
    1000,
    undefined,
    boundSession,
    submitted,
    undefined,
    actorFence
  );
  const requestHeader = wire.decodeStatefulHeader(decodeServiceWireFields(requestParts).value);
  const operation = requestHeader.operation;

  const relayParts = wire.encodeMaintenanceReplyRelay({
    relocation: { high: 1n, low: 1n },
    coordinator: {
      ownerId: 'owner-target',
      leaseGeneration: 4n,
      nodeRid: 'target',
      nodeGeneration: 11n,
      expectedAuthorityStoreVersion: 'committed'
    },
    participantId: 1n,
    targetAttemptGeneration: 1n,
    sequence: 1n,
    operation,
    replyRouteId: pending.id,
    terminalResult: RequestResult.Ok,
    failureCode: 0,
    payload: {
      packetName: 'ProbeReply',
      contentType: 'application/json',
      bytes: Buffer.from('{"ok":true}')
    }
  });

  const sealRequest = {
    targetNodeRid: 'target',
    targetNodeGeneration: 11n,
    relocation: { high: 2n, low: 2n },
    coordinator: {
      ownerId: 'owner-target',
      leaseGeneration: 4n,
      nodeRid: 'target',
      nodeGeneration: 11n,
      expectedAuthorityStoreVersion: 'committed'
    },
    senderRole: 'coordinator',
    actor: actorFence,
    session: {
      sessionOwnerNodeRid: binding.sessionOwnerNodeRid,
      sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration,
      sessionOwnerId: binding.sessionOwnerId,
      sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration,
      sessionRid: binding.sessionRid,
      bindingGeneration: binding.bindingGeneration
    }
  };

  async function receiveReplyRelayViaRaw() {
    incoming.push({
      sourceRid: 'target',
      routeGeneration,
      parts: serviceRecord(relayParts),
      close() {}
    });
    return raw.pumpOne();
  }

  async function sendBoundSessionPush() {
    const frame = protocol.encodeStreamFrame(
      {
        kind: protocol.ZLinkStreamMessageKind.Send,
        codec: protocol.ZLinkStreamCodec.Json,
        flags: protocol.ZLinkStreamHeaderFlags.None,
        name: 'after-drop',
        metadata: new Map()
      },
      Buffer.from('{}')
    );
    const parts = [
      wire.encodeBoundSessionSendHeader(actorFence, binding.bindingGeneration, {
        packetName: 'AfterDrop',
        contentType: 'application/json'
      }),
      frame
    ];
    return stateful.ingress({
      ...decodeRouteMeshIngress(parts, false),
      sourceRoutingId: 'target',
      sourceNodeGeneration: 11n,
      parts
    });
  }

  function pendingTerminalCount() {
    let total = 0;
    for (const delivery of stateful.sessionDeliveries.values()) {
      total += delivery.pendingTerminalSubmissions.count;
    }
    return total;
  }

  return {
    raw,
    stateful,
    deliveredPushes,
    pushDelivered,
    sealRequest,
    receiveReplyRelayViaRaw,
    sendBoundSessionPush,
    pendingTerminalCount,
    pending,
    operation
  };
}

test('case 1: replyRelay dropped by closed mailbox releases reservation so later send and relocation seal finish', async () => {
  const f = await setupBoundSessionFixture();
  f.pending.promise.catch(() => {});
  f.raw.mailbox.close();

  const result = await f.receiveReplyRelayViaRaw();
  assert.equal(result, 'dropped');
  assert.equal(f.pendingTerminalCount(), 0);

  await f.sendBoundSessionPush();
  await withDeadline(f.pushDelivered, 'subsequent session send delivery after mailbox drop');
  assert.equal(f.deliveredPushes.length, 1);

  const barrier = f.stateful.waitForSessionBindingEgress(f.sealRequest);
  assert.ok(barrier !== undefined);
  await withDeadline(barrier, 'waitForSessionBindingEgress after mailbox drop');
  assert.equal(f.pendingTerminalCount(), 0);
  f.stateful.close();
});

test('case 2: cancelPendingOperations before replyRelay handling releases reservation exact-once', async () => {
  const f = await setupBoundSessionFixture();

  const result = await f.receiveReplyRelayViaRaw();
  assert.equal(result, 'infrastructure');
  assert.equal(f.pendingTerminalCount(), 1);

  const delivery = [...f.stateful.sessionDeliveries.values()][0];
  assert.ok(delivery !== undefined);

  f.stateful.cancelPendingOperations(new Error('cancelled before handling'));
  await assert.rejects(() => f.pending.promise);
  assert.equal(delivery.pendingTerminalSubmissions.count, 0);

  // Closing the mailbox afterwards drops the queued record without double-releasing.
  f.raw.mailbox.close();
  assert.equal(delivery.pendingTerminalSubmissions.count, 0);

  await f.sendBoundSessionPush();
  await withDeadline(
    f.pushDelivered,
    'subsequent session send delivery after cancelPendingOperations'
  );
  assert.equal(f.deliveredPushes.length, 1);

  const barrier = f.stateful.waitForSessionBindingEgress(f.sealRequest);
  assert.ok(barrier !== undefined);
  await withDeadline(barrier, 'waitForSessionBindingEgress after cancelPendingOperations');
  assert.equal(delivery.pendingTerminalSubmissions.count, 0);

  f.stateful.close();
});

test('case 3: shutdown with queued replyRelay in mailbox releases reservation exact-once so waiting egress finishes', async () => {
  const f = await setupBoundSessionFixture();
  f.pending.promise.catch(() => {});

  const result = await f.receiveReplyRelayViaRaw();
  assert.equal(result, 'infrastructure');
  const delivery = [...f.stateful.sessionDeliveries.values()][0];
  assert.equal(delivery.pendingTerminalSubmissions.count, 1);

  const barrier = f.stateful.waitForSessionBindingEgress(f.sealRequest);
  assert.ok(barrier !== undefined);

  // First mailbox close releases the record-owned reservation; stateful.close() must not double-release.
  f.raw.mailbox.close();
  assert.equal(delivery.pendingTerminalSubmissions.count, 0);
  f.stateful.close();
  assert.equal(delivery.pendingTerminalSubmissions.count, 0);

  await withDeadline(barrier, 'waitForSessionBindingEgress after shutdown');
});

test('case 4: cancelPendingOperations while acceptRelocatedActorTerminal awaits submitted.settled preserves reply-before-push order', async () => {
  const f = await setupBoundSessionFixture();
  const events = [];

  const result = await f.receiveReplyRelayViaRaw();
  assert.equal(result, 'infrastructure');
  const delivery = [...f.stateful.sessionDeliveries.values()][0];
  assert.equal(delivery.pendingTerminalSubmissions.count, 1);

  // Queue a subsequent bound-session push behind the replyRelay reservation before cancellation.
  const pushDelivered = f.pushDelivered.then(() => {
    events.push('push');
  });
  await f.sendBoundSessionPush();
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, []);
  assert.equal(f.deliveredPushes.length, 0);

  // Host takes the reservation from the queued mailbox record and starts acceptRelocatedActorTerminal.
  const claimed = f.raw.mailbox.tryClaim('infrastructure', 1, 1048576);
  assert.ok(claimed !== undefined);
  const record = claimed.record ?? claimed.records?.[0];
  assert.ok(record?.ingress?.boundSessionReservation !== undefined);
  const reservation = record.ingress.boundSessionReservation;
  record.ingress.boundSessionReservation = undefined;
  f.raw.mailbox.release(claimed);

  const boundRequest = f.stateful.boundRequests.get(
    f.operation.high.toString() + ':' + f.operation.low.toString()
  );
  assert.ok(boundRequest?.submitted !== undefined);
  const ticket = boundRequest.submitted;

  const terminalPromise = Promise.resolve(
    f.stateful.acceptRelocatedActorTerminal(f.operation, f.pending.id, {
      parts: [Buffer.from('ok')]
    })
  ).finally(() => reservation.release());

  // Wait for finishBoundRequest to complete the operation while submitted.settled is still pending.
  await f.pending.promise;

  // Forced shutdown calls cancelPendingOperations while the reply is still being submitted.
  f.stateful.cancelPendingOperations(new Error('forced shutdown'));
  await new Promise((resolve) => setTimeout(resolve, 20));

  // The queued push must NOT overtake the in-flight reply.
  assert.deepEqual(events, []);
  assert.equal(f.deliveredPushes.length, 0);

  // Now finish submitting the reply on its reserved turn and settle the ticket.
  const turn = await ticket.turn;
  turn(() => {
    events.push('reply');
  });
  ticket.settle();

  await withDeadline(terminalPromise, 'acceptRelocatedActorTerminal completion');
  await withDeadline(pushDelivered, 'queued push delivery after reply');
  assert.deepEqual(events, ['reply', 'push']);
  assert.equal(delivery.pendingTerminalSubmissions.count, 0);

  const barrier = f.stateful.waitForSessionBindingEgress(f.sealRequest);
  assert.ok(barrier !== undefined);
  await withDeadline(barrier, 'waitForSessionBindingEgress after ordered reply and push');
  f.stateful.close();
});
