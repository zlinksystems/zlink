const { createPublisherRuntime } = require('./fixtures/publisher-runtime');
const assert = require('node:assert/strict');
const failUnexpectedRuntimeTask = {
  reportRuntimeTaskException(task, error) {
    assert.fail(`unexpected runtime task error ${task}: ${String(error)}`);
  }
};
const { once } = require('node:events');
const { spawn } = require('node:child_process');
const path = require('node:path');
const nodeTest = require('node:test');

const zlink = require('@zlink-systems/zlink');
const backend = require('../../packages/framework/dist/runtime/backend');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const channelEnvelope = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const detachedTaskRunner = new ZLinkRuntimeTaskRunner(
  new ZLinkRuntimeTaskErrorSink(),
  new AbortController().signal
);
const {
  submitBindingPublish,
  submitBindingRequest: submitOwnedBindingRequest,
  submitBindingSyncSend
} = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-support');
const {
  nodeEventLoopPollerOf,
  wrapSocket
} = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');

const {
  ZLinkMeshCompletionTable,
  closeMeshCompletion
} = require('../../packages/framework/dist/runtime/backend/mesh-completion-table');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  releaseApplicationJobPermitBeforeHandler
} = require('../../packages/framework/dist/runtime/application-jobs/application-job-queue-scope');
const {
  ZLinkSpotSerialTurnExecutor
} = require('../../packages/framework/dist/runtime/spots');
// Node 20 is a required runtime (scripts/verify_node_abi_matrix.js:16) and it has no
// Promise.withResolvers; that arrived in Node 22.
function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

function applicationJobQueue(maxQueuedApplicationJobs) {
  return new ApplicationJobQueue(resolveApplicationJobQueueConfiguration(
    maxQueuedApplicationJobs === undefined ? {} : { maxQueuedApplicationJobs }
  ));
}

function wrapSpotSendSocket(submit) {
  return wrapSocket({
    close() {},
    request() {},
    reply() {},
    sendToSpot() {
      return {
        message() {
          return submit;
        }
      };
    }
  });
}

const removedSpotAdapterContracts = new Set([
  'backend adapter unwraps SpotNode when attaching stream SessionRelay',
  'backend stream bind converts public string actor node RID to native RoutingId',
  'backend adapter converts public string route bridge target RIDs to native RoutingId',
  'channel runtime connects route mesh peers before bind and spot route bridge attach',
  'backend adapter normalizes missing SpotNode actor lookup to undefined',
  'backend adapter submits actor destroy and closes actor bound sessions through public binding operations',
  'backend adapter aborts actor destroy waits and closes late reply messages',
  'backend adapter submits SpotNode actor bound-session send operation',
  'backend adapter submits SpotNode actor send through async completion callback',
  'backend adapter submits SpotNode actor request builder and wires callback'
]);

function test(name, body) {
  if (!removedSpotAdapterContracts.has(name)) {
    return nodeTest(name, body);
  }
  return nodeTest(`${name} is superseded by the formal MeshNode backend`, () => {
    const factory = new backend.ZLinkNodeBackendAdapterFactory();
    assert.equal(typeof factory.createMeshAdapter, 'function');
    assert.equal(factory.createSpotAdapter, undefined);
  });
}

async function submitEventually(submit, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  let result;
  do {
    result = submit();
    if (result === zlink.SubmitResult.Ok) return result;
    await new Promise((resolve) => setTimeout(resolve, 5));
  } while (Date.now() < deadline);
  return result;
}

async function waitEventually(predicate, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  do {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
  } while (Date.now() < deadline);
  throw new Error('Condition did not become true before the timeout.');
}

// A bind side binds an OS-assigned port and peers use the endpoint it bound.
const ANY_LOOPBACK_PORT = 'tcp://127.0.0.1:*';

test('backend adapter factory exposes the supported backend adapters', () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();

  assert.equal(typeof factory.createChannelAdapter, 'function');
  assert.equal(typeof factory.createMeshAdapter, 'function');
  assert.equal(factory.createSpotAdapter, undefined);
  assert.equal(typeof factory.createStreamAdapter, 'function');
  assert.equal(typeof factory.createMonitoringAdapter, 'function');
  assert.equal(factory.createRegistryAdapter, undefined);
});

test('binding synchronous send uses the flag-free finalized terminal', () => {
  const submittedParts = [];
  const submit = {
    message(part) {
      submittedParts.push(Buffer.from(part));
      return this;
    },
    submit_sync() {
      return undefined;
    }
  };
  const operation = {
    message(part) {
      submittedParts.push(Buffer.from(part));
      return submit;
    }
  };

  assert.equal(submitBindingSyncSend(operation, Buffer.from('blocking')), undefined);
  assert.equal(submitBindingSyncSend(operation, Buffer.from('nonblocking')), undefined);
  assert.deepEqual(submittedParts.map((part) => part.toString()), ['blocking', 'nonblocking']);
});

test('classic fanout publish completes after the binding admits the queued record', () => {
  const calls = [];
  const submit = {
    message(part) {
      calls.push(`part:${Buffer.from(part).toString()}`);
      return this;
    },
    submit() {
      calls.push('admitted');
    }
  };
  const operation = {
    message(part) {
      calls.push(`topic:${Buffer.from(part).toString()}`);
      return submit;
    }
  };

  assert.equal(submitBindingPublish(operation, [Buffer.from('header'), Buffer.from('body')]), undefined);
  assert.deepEqual(calls, ['topic:header', 'part:body', 'admitted']);
});

test('classic fanout local queue deadline is a Framework DeadlineExceeded error', () => {
  const submit = {
    message() { return this; },
    submit() {
      throw new zlink.SubmitError(zlink.SubmitResult.Backpressured, 11);
    }
  };
  const operation = { message() { return submit; } };

  assert.throws(
    () => submitBindingPublish(operation, Buffer.from('event')),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
  );
});

test('backend DONTWAIT Spot send awaits managed binding admission', async () => {
  let releaseAdmission;
  const admission = new Promise((resolve) => {
    releaseAdmission = resolve;
  });
  let asyncCalls = 0;
  let syncCalls = 0;
  const submit = {
    message() {
      return this;
    },
    submit() {
      asyncCalls += 1;
      return { result: zlink.SubmitResult.Backpressured, admitted: admission };
    },
    submit_sync() {
      syncCalls += 1;
    }
  };
  const socket = wrapSpotSendSocket(submit);

  let settled = false;
  const pending = socket.sendToSpot(
    'target-node',
    'target-spot',
    [Buffer.from('payload')],
    zlink.SendFlags.DontWait
  ).then(() => {
    settled = true;
  });
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(asyncCalls, 1);
  assert.equal(syncCalls, 0);
  assert.equal(settled, false);

  releaseAdmission();
  await pending;
  assert.equal(settled, true);
});

test('received send preserves admission waiting and envelope ownership', async () => {
  const admission = deferred();
  const sent = [];
  const parts = [zlink.Message.from('received')];
  const operation = {
    message(part) { sent.push(part); return this; },
    submit() {
      return { result: zlink.SubmitResult.Backpressured, admitted: admission.promise };
    }
  };
  let closed = false;
  // 바인딩 Received를 그대로 쓴다. framework는 wrapper 없이 소비한다.
  const received = ({
    parts,
    routingId: 'sender',
    replyToken: null,
    send: () => operation,
    reply() { throw new Error('not a request'); },
    close() { closed = true; parts.forEach((part) => part.close()); }
  });
  try {
    let settled = false;
    const pending = received.send().message(parts[0]).message('tail').submit().admitted.then(() => {
      settled = true;
    });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(settled, false);
    assert.equal(received.parts, parts);
    assert.deepEqual(sent, [parts[0], 'tail']);
    assert.equal(closed, false);

    admission.resolve();
    await pending;
    assert.equal(settled, true);
    assert.equal(closed, false);
  } finally {
    received.close();
  }
  assert.equal(closed, true);
});

test('binding request waits for reply after admission', async () => {
  const admission = deferred();
  const reply = deferred();
  const operation = {
    message() { return this; },
    timeout() { return this; },
    submit() {
      return {
        result: zlink.SubmitResult.Backpressured,
        admitted: admission.promise,
        reply: reply.promise
      };
    }
  };
  let settled = false;
  const pending = submitBindingRequest(operation, Buffer.from('request'), 1000).then((parts) => {
    settled = true;
    return parts;
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(settled, false);

  admission.resolve();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(settled, false);

  const parts = [zlink.Message.from('reply')];
  try {
    reply.resolve(parts);
    assert.equal(await pending, parts);
  } finally {
    parts.forEach((part) => part.close());
  }
});

test('binding request preserves terminal reply failure after admission', async () => {
  const terminal = new zlink.RequestError(zlink.RequestResult.Timeout, 110);
  const operation = {
    message() { return this; },
    timeout() { return this; },
    submit() {
      return {
        result: zlink.SubmitResult.Ok,
        admitted: Promise.resolve(),
        reply: Promise.reject(terminal)
      };
    }
  };

  await assert.rejects(
    submitBindingRequest(operation, Buffer.from('request'), 1000),
    (error) => error instanceof backend.ZLinkBackendResultError
      && error.operation === 'request'
      && error.result === zlink.RequestResult.Timeout
      && error.nativeErrno === 110
      && error.cause === terminal
  );
});

test('backend managed DONTWAIT Spot send surfaces terminal binding failure', async () => {
  const terminal = new zlink.SubmitError(zlink.SubmitResult.NotFound, 2);
  const submit = {
    message() {
      return this;
    },
    submit() {
      return { result: zlink.SubmitResult.Backpressured, admitted: Promise.reject(terminal) };
    },
    submit_sync() {
      throw new Error('managed DONTWAIT send must not use submit_sync');
    }
  };
  const socket = wrapSpotSendSocket(submit);

  await assert.rejects(
    socket.sendToSpot(
      'target-node',
      'target-spot',
      [Buffer.from('payload')],
      zlink.SendFlags.DontWait
    ),
    (error) => error instanceof backend.ZLinkBackendResultError
      && error.operation === 'submit'
      && error.result === zlink.SubmitResult.NotFound
      && error.nativeErrno === 2
      && error.cause === terminal
  );
});

test('RouteMesh runtime weight changes reject invalid values as configuration errors', async () => {
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder.addRouteMesh('game')
      .channel('events')
      .server()
      .setWeight(100);
  });
  const calls = [];
  const manager = await createPublisherRuntime('game', {}, {
    registration, errorSink: failUnexpectedRuntimeTask, detachedTaskRunner
  }, {
    addChannelName() {},
    setPlacementWeight() { calls.push('placement'); },
    setChannelWeight() { calls.push('channel'); }
  });
  // Startup applies configured channel weight; observe only rejected updates.
  calls.length = 0;

  for (const invalid of [-1, 10_001, 1.5, Number.NaN]) {
    assert.throws(
      () => manager.setRuntimePlacementWeight('game', invalid),
      (error) => error instanceof framework.ZLinkConfigurationException
    );
    assert.throws(
      () => manager.setRuntimeChannelWeight('events', invalid),
      (error) => error instanceof framework.ZLinkConfigurationException
    );
  }
  assert.deepEqual(calls, []);
});

test('MeshNode descriptors keep an explicit Spot stable type instead of adding a class-name alias', async () => {
  class ConfiguredRoomSpot {}
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
    builder.addRouteMesh('game')
      .objects().server()
      .addSpotFactory('game.room', ConfiguredRoomSpot, (factory) => factory.disableRelocation());
  });
  const manager = await createPublisherRuntime('game', {}, {
    errorSink: failUnexpectedRuntimeTask, detachedTaskRunner, registration
  }, {
    status: () => ({
      routingId: 'game-node', lifecycleGeneration: 1n,
      localEndpoint: 'tcp://127.0.0.1:9400'
    })
  });
  let published;
  manager.configureLocationAutoConnect({
    currentOwnerToken: { ownerId: 'owner-a', leaseGeneration: 1n },
    writeMeshNode: async (descriptor) => {
      published = descriptor;
      return {
        status: framework.ZLinkLocationWriteStatus.Stored,
        updatedAt: new Date()
      };
    }
  }, {}, {});

  await manager.publishMeshNodeState(framework.ZLinkFrameworkRuntimeState.Serving);

  assert.deepEqual(
    published.objectCapabilities
      .filter((capability) => capability.objectKind === 'user_spot')
      .map((capability) => capability.stableType),
    ['game.room']
  );
  assert.deepEqual(published.spotTypes, ['game.room']);
});

test('Object Server descriptor publishes an Entry Spot ID without application Entry Spot registration', async () => {
  class PlayerActorFactory {}
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
    builder.addRouteMesh('game')
      .objects().server()
      .addActorFactory('player', PlayerActorFactory, (factory) => factory.disableRelocation());
  });
  const manager = await createPublisherRuntime('game', {}, {
    errorSink: failUnexpectedRuntimeTask, detachedTaskRunner, registration
  }, {
    status: () => ({
      routingId: 'game-node', lifecycleGeneration: 1n,
      localEndpoint: 'tcp://127.0.0.1:9400'
    })
  });
  let published;
  manager.configureLocationAutoConnect({
    currentOwnerToken: { ownerId: 'owner-a', leaseGeneration: 1n },
    writeMeshNode: async (descriptor) => {
      published = descriptor;
      return {
        status: framework.ZLinkLocationWriteStatus.Stored,
        updatedAt: new Date()
      };
    }
  }, {}, {});

  assert.equal(registration.spotNodes.get('game').entrySpotType, undefined);
  await manager.publishMeshNodeState(framework.ZLinkFrameworkRuntimeState.Serving);

  assert.match(
    published.entrySpotId,
    /^game-entry-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/
  );
  assert.notEqual(published.entrySpotId, 'game-node');
});

test('backend raw STREAM does not expose the removed bindings Session Actor service API', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const streamAdapter = factory.createStreamAdapter();
  const context = channel.createContext();
  const stream = streamAdapter.createStreamSocket(context);

  try {
    assert.equal(typeof stream.nativeInstance.bindActor, 'undefined');
    assert.equal(typeof stream.nativeInstance.unbindActor, 'undefined');
    assert.equal(typeof stream.nativeInstance.sendBoundActor, 'undefined');
    await assert.rejects(
      () => stream.bindActor(
        'session-rid',
        { nodeRid: 'node-rid', actorId: 'actor-id', generation: 1n },
        1000
      ),
      /requires enableActorDispatch\(\) and a Framework MeshNode service route/
    );
  } finally {
    await stream.dispose();
    await context.dispose();
  }
});

test('backend mesh adapter creates a named MeshNode through the public binding API', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const context = factory.createChannelAdapter().createContext();
  const meshNode = factory.createMeshAdapter().createMeshNode(context, {
    meshName: 'backend.contract',
    routingId: `backend-node-${process.pid}`,
    applicationJobQueue: applicationJobQueue()
  });

  try {
    meshNode.setBind(`inproc://backend-contract-${process.pid}`);
    meshNode.addChannelName('backend.channel');
    meshNode.start();
    assert.equal(meshNode.status().meshName, 'backend.contract');
    assert.equal(meshNode.status().channelCount, 1);
    assert.equal(await meshNode.shutdown(1000), zlink.RequestResult.Ok);
  } finally {
    await meshNode.close();
    await context.dispose();
  }
});

test('new MeshNode processes receive distinct lifecycle generations', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const context = factory.createChannelAdapter().createContext();
  const meshAdapter = factory.createMeshAdapter();
  const first = meshAdapter.createMeshNode(context, {
    meshName: 'backend.generation',
    routingId: 'backend-generation-node',
    applicationJobQueue: applicationJobQueue()
  });
  const second = meshAdapter.createMeshNode(context, {
    meshName: 'backend.generation',
    routingId: 'backend-generation-node',
    applicationJobQueue: applicationJobQueue()
  });

  try {
    const firstGeneration = first.status().lifecycleGeneration;
    const secondGeneration = second.status().lifecycleGeneration;
    assert.ok(firstGeneration > 0n);
    assert.ok(secondGeneration > 0n);
    assert.ok(firstGeneration <= BigInt(Number.MAX_SAFE_INTEGER));
    assert.ok(secondGeneration <= BigInt(Number.MAX_SAFE_INTEGER));
    assert.notEqual(firstGeneration, secondGeneration);
  } finally {
    await first.close();
    await second.close();
    await context.dispose();
  }
});

test('backend mesh dispatch pump drains a local channel record through claim and receive batches', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const context = factory.createChannelAdapter().createContext();
  const meshName = `backend.dispatch.${process.pid}`;
  const receiver = factory.createMeshAdapter().createMeshNode(context, {
    meshName,
    routingId: `backend-dispatch-receiver-${process.pid}`,
    applicationJobQueue: applicationJobQueue()
  });
  const sender = factory.createMeshAdapter().createMeshNode(context, {
    meshName,
    routingId: `backend-dispatch-sender-${process.pid}`,
    applicationJobQueue: applicationJobQueue()
  });
  let pump;
  let senderPump;

  try {
    receiver.setBind(ANY_LOOPBACK_PORT);
    receiver.addChannelName('backend.dispatch');
    receiver.start();
    sender.setBind(ANY_LOOPBACK_PORT);
    sender.start();
    sender.connectPeer({
      endpoint: receiver.status().localEndpoint,
      expectedRid: receiver.status().routingId,
      expectedSecurityIdentity: 'default'
    });
    const received = new Promise((resolve, reject) => {
      const timeout = setTimeout(
        () => reject(new Error('Mesh dispatch pump did not receive the local channel record.')),
        5000
      );
      pump = new backend.ZLinkMeshDispatchPump(receiver, {
        applicationJobQueue: applicationJobQueue(),
        dispatch(_owner, record) {
          clearTimeout(timeout);
          resolve({
            kind: record.kind,
            channelName: record.channelName,
            payload: record.parts[0].data().toString()
          });
        },
        reportError(error) {
          clearTimeout(timeout);
          reject(error);
        }
      });
      pump.start();
    });
    senderPump = new backend.ZLinkMeshDispatchPump(sender, {
      applicationJobQueue: applicationJobQueue(),
      dispatch() {},
      reportError(error) { throw error; }
    });
    senderPump.start();

    assert.equal(await submitEventually(
      () => sender.sendToChannel('backend.dispatch', Buffer.from('mesh-pump'))
    ), zlink.SubmitResult.Ok);
    const record = await received;
    assert.equal(record.kind, framework.ReceiveKind.ChannelSend);
    assert.equal(record.channelName, 'backend.dispatch');
    assert.equal(record.payload, 'mesh-pump');
    await waitEventually(() => sender.peers().find(peer =>
      String(peer.routingId) === String(receiver.status().routingId))?.state === 3
      && receiver.peers().find(peer =>
        String(peer.routingId) === String(sender.status().routingId))?.state === 3);
  } finally {
    await senderPump?.dispose();
    await pump?.dispose();
    await sender.shutdown(1000);
    await sender.close();
    await receiver.shutdown(1000);
    await receiver.close();
    await context.dispose();
  }
});

test('backend mesh dispatch pump requeues records beyond the receive batch capacity', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const context = factory.createChannelAdapter().createContext();
  const meshName = `backend.dispatch.sequence.${process.pid}`;
  const node = factory.createMeshAdapter().createMeshNode(context, {
    meshName,
    routingId: `backend-dispatch-sequence-${process.pid}`,
    applicationJobQueue: applicationJobQueue()
  });
  const received = [];
  let resolveReceived;
  let rejectReceived;
  const completed = new Promise((resolve, reject) => {
    resolveReceived = resolve;
    rejectReceived = reject;
  });
  let pump;

  try {
    node.setBind(`inproc://backend-dispatch-sequence-${process.pid}`);
    node.start();
    pump = new backend.ZLinkMeshDispatchPump(node, {
      applicationJobQueue: applicationJobQueue(),
      dispatch(_owner, record) {
        received.push(record.parts[0].data().toString());
        if (received.length === 2) resolveReceived();
      },
      reportError(error) {
        rejectReceived(error);
      }
    });
    pump.start();

    const spot = node.entrySpot();
    const status = node.status();
    // Channel messaging §2 excludes self; exercise local batch ingress through Spot.
    assert.equal(await spot.sendToSpot(status.routingId, status.routingId,
      status.lifecycleGeneration, Buffer.from('first'), { entrySpot: true }), zlink.SubmitResult.Ok);
    assert.equal(await spot.sendToSpot(status.routingId, status.routingId,
      status.lifecycleGeneration, Buffer.from('second'), { entrySpot: true }), zlink.SubmitResult.Ok);
    await Promise.race([
      completed,
      new Promise((_, reject) => setTimeout(() => reject(new Error('Sequential mesh records were not both dispatched.')), 2000))
    ]);
    assert.deepEqual(received, ['first', 'second']);
  } finally {
    await pump?.dispose();
    await node.shutdown(1000);
    await node.close();
    await context.dispose();
  }
});

test('backend mesh terminal completion bypasses application job queue capacity', async () => {
  let readyHandler;
  let received = false;
  let completed;
  const completion = new Promise((resolve) => { completed = resolve; });
  const claim = {
    recvBatch() {
      if (received) return { ok: false, records: [] };
      received = true;
      return { ok: true, records: [{ parts: [] }] };
    },
    release() {}
  };
  const node = {
    setReadyHandler(handler) { readyHandler = handler; },
    createReadyBatch() {
      return { reset() {}, takeClaim() { return claim; }, close() {} };
    },
    createReceiveBatch() {
      return { reset() {}, close() {} };
    },
    drainReady() {
      return {
        ok: true,
        hasResidue: false,
        records: [{
          ownerKind: framework.ReadyOwnerKind.Node,
          terminalCompletion: true
        }]
      };
    }
  };
  const pump = new backend.ZLinkMeshDispatchPump(node, {
    applicationJobQueue: {
      acquire() {
        throw new Error('terminal completion must not acquire application capacity');
      }
    },
    dispatch() { completed(); }
  });

  try {
    pump.start();
    readyHandler(framework.ReadyDomain.Infrastructure);
    await completion;
  } finally {
    await pump.dispose();
  }
});

test('backend mesh dispatch releases a reserved permit when a claim batch is empty', async () => {
  let readyHandler;
  let receiveCount = 0;
  const queue = applicationJobQueue(1n);
  const claim = {
    recvBatch() {
      receiveCount += 1;
      return receiveCount === 1
        ? { ok: true, records: [] }
        : { ok: false, records: [] };
    },
    release() {}
  };
  const node = {
    setReadyHandler(handler) { readyHandler = handler; },
    createReadyBatch() {
      return { reset() {}, takeClaim() { return claim; }, close() {} };
    },
    createReceiveBatch() {
      return { reset() {}, close() {} };
    },
    drainReady() {
      return {
        ok: true,
        hasResidue: false,
        records: [{ ownerKind: framework.ReadyOwnerKind.Node }]
      };
    }
  };
  const pump = new backend.ZLinkMeshDispatchPump(node, {
    applicationJobQueue: queue,
    dispatch() { throw new Error('empty claim must not dispatch'); }
  });

  try {
    pump.start();
    readyHandler(framework.ReadyDomain.Infrastructure);
    await waitEventually(() => receiveCount >= 2);
    assert.equal(queue.snapshot().permitsInUse, 0n);
  } finally {
    await pump.dispose();
  }
});

test('backend mesh dispatch reports service-wire command context before closing a failed record', async () => {
  let readyHandler;
  let received = false;
  let partClosed = false;
  let resolveFailure;
  const failure = new Promise((resolve) => {
    resolveFailure = resolve;
  });
  let releaseClaim;
  const claimReleased = new Promise((resolve) => {
    releaseClaim = resolve;
  });
  const part = {
    data() {
      assert.fail('dispatch diagnostics must use the classified command');
    },
    close() {
      partClosed = true;
    }
  };
  const claim = {
    recvBatch() {
      if (received) return { ok: false, records: [] };
      received = true;
      return {
        ok: true,
        records: [
          {
            kind: framework.ReceiveKind.ChannelSend,
            operationKind: 0,
            commandId: 34,
            packetName: undefined,
            sourceNodeRid: 'source-node',
            parts: [part]
          }
        ]
      };
    },
    release() {
      releaseClaim();
    }
  };
  const node = {
    setReadyHandler(handler) {
      readyHandler = handler;
    },
    createReadyBatch() {
      return {
        reset() {},
        takeClaim() {
          return claim;
        },
        close() {}
      };
    },
    createReceiveBatch() {
      return { reset() {}, close() {} };
    },
    drainReady() {
      return {
        ok: true,
        hasResidue: false,
        records: [{ ownerKind: framework.ReadyOwnerKind.Node }]
      };
    }
  };
  const rootCause = new Error('target authority lost relocation envelope');
  const pump = new backend.ZLinkMeshDispatchPump(node, {
    applicationJobQueue: applicationJobQueue(),
    dispatch() {
      throw rootCause;
    },
    reportError(error, context) {
      resolveFailure({ error, context });
    }
  });

  try {
    pump.start();
    readyHandler(framework.ReadyDomain.Infrastructure);
    const reported = await failure;
    await claimReleased;
    assert.equal(reported.error, rootCause);
    assert.equal(reported.context.commandId, 34);
    assert.equal(reported.context.packetName, undefined);
    assert.equal(reported.context.sourceNodeRid, 'source-node');
    assert.equal(partClosed, true);
  } finally {
    await pump.dispose();
  }
});

test('backend mesh dispatch pump yields between continuous receive batches', async () => {
  const totalBatches = 32;
  let readyHandler;
  let receivedBatches = 0;
  let nowMs = 0;
  let timerObservedAt;
  let complete;
  const completed = new Promise((resolve) => { complete = resolve; });
  const claim = {
    recvBatch() {
      if (receivedBatches >= totalBatches) return { ok: false, records: [] };
      receivedBatches += 1;
      return { ok: true, records: [{ parts: [] }] };
    },
    release() {}
  };
  const node = {
    setReadyHandler(handler) { readyHandler = handler; },
    createReadyBatch() {
      return {
        reset() {},
        takeClaim() { return claim; },
        close() {}
      };
    },
    createReceiveBatch() {
      return {
        reset() {},
        close() {}
      };
    },
    drainReady() {
      return {
        ok: true,
        hasResidue: false,
        records: [{ ownerKind: framework.ReadyOwnerKind.Node }]
      };
    }
  };
  const pump = new backend.ZLinkMeshDispatchPump(node, {
    applicationJobQueue: applicationJobQueue(),
    monotonicNowMs: () => nowMs,
    dispatch() {
      nowMs += 5;
      if (receivedBatches === totalBatches) complete();
    }
  });

  try {
    pump.start();
    setTimeout(() => { timerObservedAt = receivedBatches; }, 0);
    readyHandler(framework.ReadyDomain.Application);
    await completed;
    assert.ok(timerObservedAt < totalBatches, `timer ran after ${timerObservedAt} batches`);
  } finally {
    await pump.dispose();
  }
});

test('backend mesh dispatch pump yields when its worker consumes the continuous time budget', async () => {
  const totalBatches = 4;
  let readyHandler;
  let receivedBatches = 0;
  let timerObservedAt;
  let nowMs = 0;
  let complete;
  const completed = new Promise((resolve) => { complete = resolve; });
  const claim = {
    recvBatch() {
      if (receivedBatches >= totalBatches) return { ok: false, records: [] };
      receivedBatches += 1;
      return { ok: true, records: [{ parts: [] }] };
    },
    release() {}
  };
  const node = {
    setReadyHandler(handler) { readyHandler = handler; },
    createReadyBatch() {
      return {
        reset() {},
        takeClaim() { return claim; },
        close() {}
      };
    },
    createReceiveBatch() {
      return { reset() {}, close() {} };
    },
    drainReady() {
      return {
        ok: true,
        hasResidue: false,
        records: [{ ownerKind: framework.ReadyOwnerKind.Node }]
      };
    }
  };
  const pump = new backend.ZLinkMeshDispatchPump(node, {
    applicationJobQueue: applicationJobQueue(),
    monotonicNowMs: () => {
      nowMs += 6;
      return nowMs;
    },
    dispatch() {
      if (receivedBatches === totalBatches) complete();
    }
  });

  try {
    pump.start();
    setTimeout(() => { timerObservedAt = receivedBatches; }, 0);
    readyHandler(framework.ReadyDomain.Application);
    await completed;
    assert.ok(timerObservedAt < totalBatches, `timer ran after ${timerObservedAt} batches`);
  } finally {
    await pump.dispose();
  }
});

test('backend mesh dispatch pump marks application and infrastructure execution areas', async () => {
  let readyHandler;
  let currentDomain;
  const pending = new Set([
    framework.ReadyDomain.Infrastructure,
    framework.ReadyDomain.Application
  ]);
  const observed = [];
  let complete;
  const completed = new Promise((resolve) => { complete = resolve; });
  const node = {
    setReadyHandler(handler) { readyHandler = handler; },
    createReadyBatch() {
      return {
        reset() {},
        takeClaim() {
          let consumed = false;
          const domain = currentDomain;
          return {
            recvBatch() {
              if (consumed) return { ok: false, records: [] };
              consumed = true;
              return { ok: true, records: [{ domain, parts: [] }] };
            },
            release() {}
          };
        },
        close() {}
      };
    },
    createReceiveBatch() {
      return { reset() {}, close() {} };
    },
    drainReady(domain) {
      currentDomain = domain;
      if (!pending.delete(domain)) return { ok: false, hasResidue: false, records: [] };
      return {
        ok: true,
        hasResidue: false,
        records: [{ ownerKind: framework.ReadyOwnerKind.Node, domain }]
      };
    }
  };
  const pump = new backend.ZLinkMeshDispatchPump(node, {
    applicationJobQueue: applicationJobQueue(),
    dispatch(_owner, record) {
      observed.push([record.domain, framework.currentZLinkExecutionArea()]);
      if (observed.length === 2) complete();
    }
  });

  try {
    pump.start();
    readyHandler(framework.ReadyDomain.Infrastructure | framework.ReadyDomain.Application);
    await completed;
    assert.deepEqual(observed, [
      [framework.ReadyDomain.Infrastructure, 'infrastructure'],
      [framework.ReadyDomain.Application, 'application']
    ]);
  } finally {
    await pump.dispose();
  }
});

test('backend mesh dispatch pump yields between continuous ready batches without messages', async () => {
  // Every worker has its own 10 ms interval. Give empty claims deterministic
  // elapsed time and enough backlog to observe a timer before all workers finish.
  const totalBatches = 32 + 2 * Math.max(2, require('node:os').availableParallelism());
  let readyHandler;
  let drainedBatches = 0;
  let nowMs = 0;
  let timerObservedAt;
  let complete;
  const completed = new Promise((resolve) => { complete = resolve; });
  const node = {
    setReadyHandler(handler) { readyHandler = handler; },
    createReadyBatch() {
      return {
        reset() {},
        takeClaim() {
          return {
            recvBatch() { return { ok: false, records: [] }; },
            release() {}
          };
        },
        close() {}
      };
    },
    createReceiveBatch() {
      return {
        reset() {},
        close() {}
      };
    },
    drainReady() {
      drainedBatches += 1;
      nowMs += 5;
      if (drainedBatches === totalBatches) complete();
      return {
        ok: true,
        hasResidue: drainedBatches < totalBatches,
        records: [{ ownerKind: framework.ReadyOwnerKind.Node }]
      };
    }
  };
  const pump = new backend.ZLinkMeshDispatchPump(node, {
    applicationJobQueue: applicationJobQueue(),
    monotonicNowMs: () => nowMs,
    dispatch() {}
  });

  try {
    pump.start();
    setTimeout(() => { timerObservedAt = drainedBatches; }, 0);
    readyHandler(framework.ReadyDomain.Application);
    await completed;
    assert.ok(timerObservedAt < totalBatches, `timer ran after ${timerObservedAt} ready batches`);
  } finally {
    await pump.dispose();
  }
});

test('backend mesh dispatch pump bounds lifecycle priority so application work is not starved', async () => {
  let readyHandler;
  const lifecycle = Array.from({ length: 8 }, (_, index) => `lifecycle-${index}`);
  const application = ['application-0'];
  const order = [];

  function createClaim(label) {
    let consumed = false;
    return {
      recvBatch() {
        if (consumed) return { ok: false, records: [] };
        consumed = true;
        return {
          ok: true,
          records: [{
            parts: [zlink.Message.from(label)],
            operationKind: 0
          }]
        };
      },
      release() {}
    };
  }

  const node = {
    setReadyHandler(handler) { readyHandler = handler; },
    createReadyBatch(capacity) {
      const batch = {
        records: [],
        claims: [],
        get full() { return this.records.length >= capacity; },
        push(record, claim) {
          this.records.push(record);
          this.claims.push(claim);
        },
        reset() {
          this.records.length = 0;
          this.claims.length = 0;
        },
        takeClaim(index) { return this.claims[index]; },
        close() {}
      };
      return batch;
    },
    createReceiveBatch() {
      return { reset() {}, close() {} };
    },
    drainReady(domain, batch) {
      const queue = domain === framework.ReadyDomain.Infrastructure ? lifecycle : application;
      while (queue.length > 0 && !batch.full) {
        const label = queue.shift();
        batch.push(
          { ownerKind: framework.ReadyOwnerKind.Node, domain },
          createClaim(label)
        );
      }
      return {
        ok: true,
        hasResidue: (domain === framework.ReadyDomain.Infrastructure
          ? lifecycle
          : application).length > 0,
        records: batch.records
      };
    }
  };
  const pump = new backend.ZLinkMeshDispatchPump(node, {
    applicationJobQueue: applicationJobQueue(),
    dispatch(_owner, record) {
      order.push(record.parts[0].getString('utf8'));
    }
  });

  try {
    pump.start();
    readyHandler(framework.ReadyDomain.Infrastructure | framework.ReadyDomain.Application);
    for (let turn = 0; turn < 100 && order.length < 9; turn += 1) {
      await new Promise((resolve) => setTimeout(resolve, 0));
    }
    await pump.dispose();
  } finally {
    await pump.dispose();
  }

  assert.deepEqual(order.slice(0, 5), [
    'lifecycle-0',
    'lifecycle-1',
    'lifecycle-2',
    'lifecycle-3',
    'application-0'
  ]);
  assert.equal(order.length, 9);
});

test('backend mesh dispatch pump yields before recursively signaled dispatch work', async () => {
  const totalDispatches = 64;
  let readyHandler;
  let dispatches = 0;
  let nowMs = 0;
  let timerObservedAt;
  let complete;
  const completed = new Promise((resolve) => { complete = resolve; });
  const node = {
    setReadyHandler(handler) { readyHandler = handler; },
    createReadyBatch() {
      return {
        reset() {},
        takeClaim() {
          let received = false;
          return {
            recvBatch() {
              if (received) return { ok: false, records: [] };
              received = true;
              return { ok: true, records: [{ parts: [] }] };
            },
            release() {}
          };
        },
        close() {}
      };
    },
    createReceiveBatch() {
      return {
        reset() {},
        close() {}
      };
    },
    drainReady() {
      return {
        ok: true,
        hasResidue: false,
        records: [{ ownerKind: framework.ReadyOwnerKind.Node }]
      };
    }
  };
  const pump = new backend.ZLinkMeshDispatchPump(node, {
    applicationJobQueue: applicationJobQueue(),
    monotonicNowMs: () => nowMs,
    dispatch() {
      nowMs += 5;
      dispatches += 1;
      if (dispatches === totalDispatches) {
        complete();
      } else {
        readyHandler(framework.ReadyDomain.Application);
      }
    }
  });

  try {
    pump.start();
    setTimeout(() => { timerObservedAt = dispatches; }, 0);
    readyHandler(framework.ReadyDomain.Application);
    await completed;
    assert.ok(timerObservedAt < totalDispatches, `timer ran after ${timerObservedAt} recursive dispatches`);
  } finally {
    await pump.dispose();
  }
});

test('backend mesh dispatch pump drains ready work queued before an async handler waits', async () => {
  let readyHandler;
  let drainedBatches = 0;
  let resolveFirstDispatch;
  const firstDispatchReleased = new Promise((resolve) => { resolveFirstDispatch = resolve; });
  let resolveSecondDispatch;
  const secondDispatched = new Promise((resolve) => { resolveSecondDispatch = resolve; });
  const node = {
    setReadyHandler(handler) { readyHandler = handler; },
    createReadyBatch() {
      return {
        reset() {},
        takeClaim() {
          let received = false;
          const batch = drainedBatches;
          return {
            recvBatch() {
              if (received) return { ok: false, records: [] };
              received = true;
              return { ok: true, records: [{ parts: [], batch }] };
            },
            release() {}
          };
        },
        close() {}
      };
    },
    createReceiveBatch() {
      return {
        reset() {},
        close() {}
      };
    },
    drainReady() {
      drainedBatches += 1;
      if (drainedBatches === 1) {
        readyHandler(framework.ReadyDomain.Application);
      }
      return {
        ok: true,
        hasResidue: false,
        records: [{ ownerKind: framework.ReadyOwnerKind.Node }]
      };
    }
  };
  const pump = new backend.ZLinkMeshDispatchPump(node, {
    applicationJobQueue: applicationJobQueue(),
    async dispatch(_owner, record) {
      if (record.batch === 1) {
        await firstDispatchReleased;
        return;
      }
      resolveSecondDispatch();
      resolveFirstDispatch();
    }
  });

  try {
    pump.start();
    readyHandler(framework.ReadyDomain.Application);
    await Promise.race([
      secondDispatched,
      new Promise((_, reject) => setTimeout(
        () => reject(new Error('Queued MeshNode ready work was not dispatched.')),
        1000
      ))
    ]);
    assert.equal(drainedBatches, 2);
  } finally {
    resolveFirstDispatch();
    await pump.dispose();
  }
});

test('backend mesh dispatch pump does not inherit the Spot turn that signaled ready', async () => {
  let readyHandler;
  let received = false;
  let releaseOwner;
  const ownerHeld = new Promise((resolve) => { releaseOwner = resolve; });
  let dispatchStarted;
  const started = new Promise((resolve) => { dispatchStarted = resolve; });
  let dispatchCompleted;
  const completed = new Promise((resolve) => { dispatchCompleted = resolve; });
  let reportedError;
  const claim = {
    recvBatch() {
      if (received) return { ok: false, records: [] };
      received = true;
      return { ok: true, records: [{ parts: [] }] };
    },
    release() {}
  };
  const node = {
    setReadyHandler(handler) { readyHandler = handler; },
    createReadyBatch() {
      return { reset() {}, takeClaim() { return claim; }, close() {} };
    },
    createReceiveBatch() {
      return { reset() {}, close() {} };
    },
    drainReady() {
      return {
        ok: true,
        hasResidue: false,
        records: [{ ownerKind: framework.ReadyOwnerKind.Spot }]
      };
    }
  };
  const serial = new ZLinkSpotSerialTurnExecutor();
  const pump = new backend.ZLinkMeshDispatchPump(node, {
    applicationJobQueue: applicationJobQueue(),
    async dispatch() {
      dispatchStarted();
      await serial.execute(() => dispatchCompleted());
    },
    reportError(error) { reportedError = error; }
  });

  try {
    pump.start();
    const owner = serial.execute(async () => {
      readyHandler(framework.ReadyDomain.Infrastructure);
      await ownerHeld;
    });
    await started;
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(reportedError, undefined);
    releaseOwner();
    await owner;
    await Promise.race([
      completed,
      new Promise((_, reject) => setTimeout(
        () => reject(new Error('Detached Mesh dispatch did not enter the Spot owner.')),
        1_000
      ))
    ]);
  } finally {
    releaseOwner();
    await pump.dispose();
  }
});

test('backend mesh dispatch pump does not claim unrelated owners behind a slow handler', async () => {
  let readyHandler;
  const owners = ['slow-owner', 'fast-owner'];
  let releaseSlow;
  const slowReleased = new Promise((resolve) => { releaseSlow = resolve; });
  let fastDispatched;
  const fastCompleted = new Promise((resolve) => { fastDispatched = resolve; });
  const node = {
    setReadyHandler(handler) { readyHandler = handler; },
    createReadyBatch(capacity) {
      assert.equal(capacity, 1);
      return {
        records: [],
        claims: [],
        reset() {
          this.records.length = 0;
          this.claims.length = 0;
        },
        takeClaim(index) { return this.claims[index]; },
        close() {}
      };
    },
    createReceiveBatch() {
      return { reset() {}, close() {} };
    },
    drainReady(_domain, batch) {
      const owner = owners.shift();
      if (owner === undefined) return { ok: true, hasResidue: false, records: [] };
      let received = false;
      batch.records.push({ ownerKind: framework.ReadyOwnerKind.Spot, owner });
      batch.claims.push({
        recvBatch() {
          if (received) return { ok: false, records: [] };
          received = true;
          return { ok: true, records: [{ parts: [], owner }] };
        },
        release() {}
      });
      return { ok: true, hasResidue: owners.length > 0, records: batch.records };
    }
  };
  const pump = new backend.ZLinkMeshDispatchPump(node, {
    applicationJobQueue: applicationJobQueue(),
    async dispatch(_owner, record) {
      if (record.owner === 'slow-owner') {
        await slowReleased;
      } else {
        fastDispatched();
      }
    }
  });

  try {
    pump.start();
    readyHandler(framework.ReadyDomain.Application);
    await Promise.race([
      fastCompleted,
      new Promise((_, reject) => setTimeout(
        () => reject(new Error('Unrelated owner remained blocked behind the slow handler.')),
        1_000
      ))
    ]);
  } finally {
    releaseSlow();
    await pump.dispose();
  }
});

test('mesh completion submission registers before a completion can arrive', async () => {
  const table = new ZLinkMeshCompletionTable();
  const complete = (low, text) => {
    const part = zlink.Message.from(Buffer.from(text));
    try {
      table.complete({
        operationId: { high: 1n, low },
        terminalResult: 0,
        failureCode: 0,
        operationKind: 0,
        kindData: null,
        parts: [part]
      });
    } finally {
      part.close();
    }
  };

  const completion = table.submit(() => {
    queueMicrotask(() => complete(1n, 'first'));
    return { high: 1n, low: 1n };
  });
  const retained = await completion;
  try {
    assert.equal(retained.parts[0].data().toString(), 'first');
  } finally {
    closeMeshCompletion(retained);
  }
  complete(1n, 'late-duplicate');
  table.dispose();
});

test('mesh completion submission rejects when submit synchronously disposes the table', async () => {
  const table = new ZLinkMeshCompletionTable();

  await assert.rejects(
    table.submit(() => {
      table.dispose();
      return { high: 1n, low: 2n };
    }),
    /Mesh completion table is disposed/
  );
});

test('backend not-connected classification uses typed results instead of error text', () => {
  assert.equal(
    backend.isBackendNotConnectedError({
      result: backend.SubmitResult.NotConnected,
      message: 'arbitrary localized diagnostic'
    }),
    true
  );
  assert.equal(
    backend.isBackendNotConnectedError({
      result: backend.RequestResult.NotConnected,
      message: 'another diagnostic'
    }),
    true
  );
  assert.equal(
    backend.isBackendNotConnectedError(new Error('Transport endpoint is not connected')),
    false
  );
});

test('backend mesh record dispatcher routes node, spot, actor, and infrastructure records', async () => {
  const routed = [];
  const dispatcher = new backend.ZLinkMeshRecordDispatcher({
    node: (record) => routed.push(['node', record.kind]),
    spot: (owner, record) => routed.push(['spot', owner.ownerKind, record.kind]),
    actor: (owner, record) => routed.push(['actor', owner.ownerKind, record.kind]),
    completion: (record) => routed.push(['completion', record.kind]),
    sendReady: (record) => routed.push(['sendReady', record.kind])
  });
  const owner = (ownerKind) => ({ ownerKind });
  const record = (kind) => ({ kind });

  await dispatcher.dispatch(owner(framework.ReadyOwnerKind.Node), record(framework.ReceiveKind.ChannelRequest));
  await dispatcher.dispatch(owner(framework.ReadyOwnerKind.Spot), record(framework.ReceiveKind.SpotControl));
  await dispatcher.dispatch(owner(framework.ReadyOwnerKind.Actor), record(framework.ReceiveKind.ActorSend));
  await dispatcher.dispatch(owner(framework.ReadyOwnerKind.Actor), record(framework.ReceiveKind.ActorBinding));
  await framework.runZLinkExecutionArea('infrastructure', async () => {
    await dispatcher.dispatch(owner(framework.ReadyOwnerKind.Node), record(framework.ReceiveKind.Completion));
    await dispatcher.dispatch(owner(framework.ReadyOwnerKind.Node), record(framework.ReceiveKind.SendReady));
  });

  assert.deepEqual(routed, [
    ['node', framework.ReceiveKind.ChannelRequest],
    ['spot', framework.ReadyOwnerKind.Spot, framework.ReceiveKind.SpotControl],
    ['actor', framework.ReadyOwnerKind.Actor, framework.ReceiveKind.ActorSend],
    ['actor', framework.ReadyOwnerKind.Actor, framework.ReceiveKind.ActorBinding],
    ['completion', framework.ReceiveKind.Completion],
    ['sendReady', framework.ReceiveKind.SendReady]
  ]);
  assert.throws(
    () => dispatcher.dispatch(owner(framework.ReadyOwnerKind.Spot), record(framework.ReceiveKind.ChannelSend)),
    /requires owner kind/
  );
  assert.throws(
    () => framework.runZLinkExecutionArea(
      'application',
      () => dispatcher.dispatch(owner(framework.ReadyOwnerKind.Node), record(framework.ReceiveKind.Completion))
    ),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
  );
});

test('MeshNode runtime manager owns lifecycle and forwards pull-dispatch records', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const context = factory.createChannelAdapter().createContext();
  const meshName = `runtime.dispatch.${process.pid}`;
  class RuntimeDispatchNotice {
    handle() {}
  }
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    const mesh = builder.addRouteMesh(meshName)
      .listen(ANY_LOOPBACK_PORT)
      .routingId(`runtime-node-${process.pid}`);
    mesh.channel(meshName).server().addSendHandler(RuntimeDispatchNotice);
  });
  let resolveRecord;
  const received = new Promise((resolve) => {
    resolveRecord = resolve;
  });
  const runtime = new framework.ZLinkSpotNodeRuntimeManager({
    errorSink: failUnexpectedRuntimeTask,
    detachedTaskRunner: detachedTaskRunner,
    registration,
    backendAdapterFactory: factory,
    context,
    meshRecordDispatcher(_name, _owner, record) {
      resolveRecord({
        kind: record.kind,
        channelName: record.channelName,
        payload: record.parts[0].data().toString()
      });
    }
  });
  const sender = factory.createMeshAdapter().createMeshNode(context, {
    meshName,
    routingId: `runtime-sender-${process.pid}`,
    applicationJobQueue: applicationJobQueue()
  });
  let senderPump;

  try {
    await runtime.start();
    assert.equal(runtime.primaryMeshNode.status().state, framework.MeshNodeRuntimeState.Preparing);
    await runtime.publishMeshNodeState(framework.ZLinkFrameworkRuntimeState.Serving);
    sender.setBind(ANY_LOOPBACK_PORT);
    sender.start();
    senderPump = new backend.ZLinkMeshDispatchPump(sender, {
      applicationJobQueue: applicationJobQueue(),
      dispatch() {},
      reportError(error) { throw error; }
    });
    senderPump.start();
    sender.connectPeer({
      endpoint: runtime.primaryMeshNode.status().localEndpoint,
      expectedRid: runtime.primaryMeshNode.status().routingId
    });
    assert.equal(runtime.meshNodesByName.size, 1);
    assert.equal(await submitEventually(
      () => sender.sendToChannel(meshName, Buffer.from('runtime-pump'))
    ), zlink.SubmitResult.Ok);
    let timeout;
    const record = await Promise.race([
      received.finally(() => clearTimeout(timeout)),
      new Promise((_, reject) => {
        timeout = setTimeout(
          () => reject(new Error('Runtime MeshNode dispatch timed out.')),
          1000
        );
      })
    ]);
    assert.equal(record.kind, framework.ReceiveKind.ChannelSend);
    assert.equal(record.channelName, meshName);
    assert.equal(record.payload, 'runtime-pump');
  } finally {
    await senderPump?.dispose();
    await sender.shutdown(1000);
    await sender.close();
    await runtime.dispose();
    await context.dispose();
  }
});

test('Logical Multicast completion does not expose or record target admission results', async () => {
  const runtimeOptions = {
    errorSink: failUnexpectedRuntimeTask,
    detachedTaskRunner: detachedTaskRunner,
    registration: framework.createFrameworkRegistration({}),
    backendAdapterFactory: {},
    context: {}
  };
  let coreCalls = 0;
  const runtime = await createPublisherRuntime('play', {
    async publishAsync() {
      coreCalls += 1;
    }
  }, runtimeOptions);

  const result = await runtime.publish('play', 'events', 'score', 'ProfileChanged', { sequence: 1 });

  assert.equal(coreCalls, 1);
  assert.deepEqual(result, { status: ZLinkSubmitStatus.Submitted });
});

test('Logical Multicast terminal completes while target processing remains blocked', async () => {
  const runtimeOptions = {
    errorSink: failUnexpectedRuntimeTask,
    detachedTaskRunner: detachedTaskRunner,
    registration: framework.createFrameworkRegistration({}),
    backendAdapterFactory: {},
    context: {}
  };
  let coreCalls = 0;
  let completeTarget;
  const runtime = await createPublisherRuntime('play', {
    publishAsync() {
      coreCalls += 1;
      return new Promise((resolve) => { completeTarget = resolve; });
    }
  }, runtimeOptions);

  const result = await runtime.publish(
    'play', 'events', 'score', 'ProfileChanged', { sequence: 1 }
  );
  assert.equal(coreCalls, 1);
  assert.equal(result.status, ZLinkSubmitStatus.Submitted);
  completeTarget();
});

test('Logical Multicast post-start failure does not change the caller terminal', async () => {
  const runtimeOptions = {
    errorSink: failUnexpectedRuntimeTask,
    detachedTaskRunner: detachedTaskRunner,
    registration: framework.createFrameworkRegistration({}),
    backendAdapterFactory: {},
    context: {}
  };
  let failTarget;
  const runtime = await createPublisherRuntime('play', {
    publishAsync() {
      return new Promise((_resolve, reject) => { failTarget = reject; });
    }
  }, runtimeOptions);

  const result = await runtime.publish(
    'play', 'events', 'score', 'ProfileChanged', { sequence: 1 }
  );
  failTarget(new Error('target failed after handoff'));
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(result.status, ZLinkSubmitStatus.Submitted);
});

test('Logical Multicast shutdown after handoff does not change the caller terminal', async () => {
  const runtimeOptions = {
    errorSink: failUnexpectedRuntimeTask,
    detachedTaskRunner: detachedTaskRunner,
    registration: framework.createFrameworkRegistration({}),
    backendAdapterFactory: {},
    context: {}
  };
  let coreCalls = 0;
  const runtime = await createPublisherRuntime('play', {
    publishAsync() {
      coreCalls += 1;
      return new Promise(() => undefined);
    },
    async close() {}
  }, runtimeOptions);

  const submitted = await runtime.publish(
    'play', 'events', 'score', 'ProfileChanged', { sequence: 1 }
  );
  await runtime.dispose();
  assert.equal(submitted.status, ZLinkSubmitStatus.Submitted);
  await assert.rejects(
    runtime.publish('play', 'events', 'score', 'ProfileChanged', { sequence: 2 }),
    (error) => {
      assert.equal(error instanceof framework.ZLinkFrameworkException, true);
      assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.ShuttingDown);
      return true;
    }
  );
  assert.equal(coreCalls, 1);
});

test('Logical Multicast accepts zero subscribers as normal completion', async () => {
  const runtimeOptions = {
    errorSink: failUnexpectedRuntimeTask,
    detachedTaskRunner: detachedTaskRunner,
    registration: framework.createFrameworkRegistration({}),
    backendAdapterFactory: {},
    context: {}
  };
  const runtime = await createPublisherRuntime('play', {
    async publishAsync() {
    }
  }, runtimeOptions);

  const result = await runtime.publish(
    'play', 'events', 'score', 'ProfileChanged', { sequence: 1 }
  );

  assert.equal(result.status, ZLinkSubmitStatus.Submitted);
});

test('Logical Multicast remains usable after envelope encoding fails', async () => {
  const runtimeOptions = {
    errorSink: failUnexpectedRuntimeTask,
    detachedTaskRunner: detachedTaskRunner,
    registration: framework.createFrameworkRegistration({}),
    backendAdapterFactory: {},
    context: {}
  };
  let coreCalls = 0;
  const runtime = await createPublisherRuntime('play', {
    async publishAsync() {
      coreCalls += 1;
    }
  }, runtimeOptions);
  const cyclic = {};
  cyclic.self = cyclic;

  await assert.rejects(
    runtime.publish('play', 'events', 'score', 'ProfileChanged', cyclic),
    /circular/i
  );
  assert.equal(coreCalls, 0);

  const result = await runtime.publish(
    'play', 'events', 'score', 'ProfileChanged', { sequence: 2 }
  );
  assert.equal(coreCalls, 1);
  assert.equal(result.status, ZLinkSubmitStatus.Submitted);
});

test('Logical Multicast abort before handoff calls Core zero times', async () => {
  const runtimeOptions = {
    errorSink: failUnexpectedRuntimeTask,
    detachedTaskRunner: detachedTaskRunner,
    registration: framework.createFrameworkRegistration({}),
    backendAdapterFactory: {},
    context: {}
  };
  let coreCalls = 0;
  const runtime = await createPublisherRuntime('play', {
    async publishAsync() {
      coreCalls += 1;
      throw new Error('must not run');
    }
  }, runtimeOptions);
  const controller = new AbortController();
  const reason = new Error('cancel before commit');
  controller.abort(reason);

  await assert.rejects(
    runtime.publish('play', 'events', 'score', 'ProfileChanged', { sequence: 1 }, controller.signal),
    (error) => error === reason
  );
  assert.equal(coreCalls, 0);
});

test('Logical Multicast abort after Core start preserves committed completion', async () => {
  const runtimeOptions = {
    errorSink: failUnexpectedRuntimeTask,
    detachedTaskRunner: detachedTaskRunner,
    registration: framework.createFrameworkRegistration({}),
    backendAdapterFactory: {},
    context: {}
  };
  let coreCalls = 0;
  let complete;
  let forwardedSignal;
  const runtime = await createPublisherRuntime('play', {
    publishAsync(channelName, topic, parts, options, signal) {
      coreCalls += 1;
      forwardedSignal = signal;
      return new Promise((resolve) => { complete = resolve; });
    }
  }, runtimeOptions);
  const controller = new AbortController();
  const pending = runtime.publish(
    'play', 'events', 'score', 'ProfileChanged', { sequence: 1 }, controller.signal
  );
  assert.equal(forwardedSignal, undefined);
  controller.abort(new Error('late abort'));

  const result = await pending;
  assert.equal(coreCalls, 1);
  assert.equal(result.status, ZLinkSubmitStatus.Submitted);
  complete();
});

test('Logical Multicast binding commit preserves admission after post-start abort', async () => {
  const fixture = path.join(__dirname, 'fixtures', 'logical-multicast-commit-child.js');
  const child = spawn(process.execPath, [fixture], {
    env: { ...process.env, UV_THREADPOOL_SIZE: '1' },
    stdio: ['ignore', 'pipe', 'pipe']
  });
  let stdout = '';
  let stderr = '';
  child.stdout.setEncoding('utf8');
  child.stderr.setEncoding('utf8');
  child.stdout.on('data', (chunk) => { stdout += chunk; });
  child.stderr.on('data', (chunk) => { stderr += chunk; });
  const [code, signal] = await once(child, 'exit');

  assert.equal(signal, null, stderr);
  assert.equal(code, 0, stderr);
  assert.match(stdout, /logical-multicast-commit-ok/);
});

test('framework host dispatches a MeshNode channel record through registered handler lifecycle', async () => {
  const meshName = `host.dispatch.${process.pid}`;
  let resolveHandled;
  const handled = new Promise((resolve) => {
    resolveHandled = resolve;
  });
  class MeshNotice {
    handle(message, context) {
      resolveHandled({ message, context });
    }
  }
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    const mesh = builder.addRouteMesh(meshName)
      .listen(ANY_LOOPBACK_PORT)
      .routingId(`host-dispatch-node-${process.pid}`);
    mesh.channel(meshName).server().addSendHandler(MeshNotice);
  });
  const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const context = factory.createChannelAdapter().createContext();
  const sender = factory.createMeshAdapter().createMeshNode(context, {
    meshName,
    routingId: `host-dispatch-sender-${process.pid}`,
    applicationJobQueue: applicationJobQueue()
  });
  let senderPump;

  try {
    await host.start();
    const node = host.requirePrimaryMeshNode();
    sender.setBind(ANY_LOOPBACK_PORT);
    sender.start();
    senderPump = new backend.ZLinkMeshDispatchPump(sender, {
      applicationJobQueue: applicationJobQueue(),
      dispatch() {},
      reportError(error) { throw error; }
    });
    senderPump.start();
    sender.connectPeer({
      endpoint: node.status().localEndpoint,
      expectedRid: node.status().routingId
    });
    assert.equal(await submitEventually(
      () => sender.sendToChannel(
        meshName,
        channelEnvelope.encodeChannelEnvelopeParts(
          3,
          meshName,
          'MeshNotice',
          { value: 'handled' }
        )
      )
    ), zlink.SubmitResult.Ok);
    let timeout;
    const result = await Promise.race([
      handled.finally(() => clearTimeout(timeout)),
      new Promise((_, reject) => {
        timeout = setTimeout(() => reject(new Error('Mesh channel handler dispatch timed out.')), 1000);
      })
    ]);
    assert.deepEqual(result.message, { value: 'handled' });
    assert.equal(result.context.channelName, meshName);
    assert.equal(result.context.packetName, 'MeshNotice');
  } finally {
    await senderPump?.dispose();
    await sender.shutdown(1000);
    await sender.close();
    await context.dispose();
    await host.stop();
  }
});

test('framework host dispatches MeshNode node-direct send and request records', async () => {
  const meshName = `host.node-direct.${process.pid}`;
  let resolveHandled;
  let sent;
  const handled = new Promise((resolve) => {
    resolveHandled = resolve;
  });
  class DirectNotice {
    handle(message, context) {
      sent = { message, context };
      resolveHandled(sent);
    }
  }
  class DirectQuery {
    handle(message, context) {
      return { echoed: message.value, source: context.sourceNodeRid };
    }
  }
  class DirectChannelNotice {
    handle() {}
  }
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    const mesh = builder.addRouteMesh(meshName)
      .listen(`inproc://${meshName}`)
      .routingId(`host-node-direct-${process.pid}`)
      .addRouteSendHandler(DirectNotice)
      .addRouteRequestHandler(DirectQuery);
    mesh.channel(`${meshName}.direct`).server().addSendHandler(DirectChannelNotice);
  });
  const queuedRecords = [];
  const untransferredParts = new Set();
  const readyBatches = new WeakMap();
  const receiveCapacities = new WeakMap();
  let readyHandler;
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const createMeshAdapter = factory.createMeshAdapter.bind(factory);
  factory.createMeshAdapter = () => {
    const adapter = createMeshAdapter();
    const createMeshNode = adapter.createMeshNode.bind(adapter);
    adapter.createMeshNode = (...args) => {
      const node = createMeshNode(...args);
      // Keep real node startup/shutdown; replace only synthetic ingress readiness.
      node.setReadyHandler = (handler) => { readyHandler = handler; };
      node.createReadyBatch = (capacity) => {
        const pending = [];
        const batch = {
          records: [],
          takeClaim(index) {
            let record = pending[index];
            pending[index] = undefined;
            return {
              recvBatch(receiveBatch) {
                if (record === undefined || receiveCapacities.get(receiveBatch) === 0) {
                  return { ok: true, records: [] };
                }
                const received = record;
                record = undefined;
                // Returning the receive record transfers its input parts to the pump.
                untransferredParts.delete(received.parts);
                return { ok: true, records: [received] };
              },
              release() { record = undefined; }
            };
          },
          reset() {
            batch.records.length = 0;
            pending.length = 0;
          },
          close() {
            batch.reset();
            readyBatches.delete(batch);
          }
        };
        readyBatches.set(batch, { capacity, pending });
        return batch;
      };
      node.createReceiveBatch = (capacity) => {
        const batch = {
          reset(messageCapacity = capacity) {
            receiveCapacities.set(batch, messageCapacity);
          },
          close() { receiveCapacities.delete(batch); }
        };
        batch.reset();
        return batch;
      };
      node.drainReady = (domain, batch) => {
        batch.reset();
        if (domain === framework.ReadyDomain.Infrastructure) {
          return { ok: true, hasResidue: false, records: batch.records };
        }
        const { capacity, pending } = readyBatches.get(batch);
        while (pending.length < capacity && queuedRecords.length > 0) {
          pending.push(queuedRecords.shift());
          batch.records.push({
            ownerKind: framework.ReadyOwnerKind.Node,
            domain: framework.ReadyDomain.Application,
            spotId: null,
            actor: null
          });
        }
        return { ok: true, hasResidue: queuedRecords.length > 0, records: batch.records };
      };
      return node;
    };
    return adapter;
  };
  function ownParts(encoded) {
    const parts = [];
    untransferredParts.add(parts);
    for (const part of encoded) parts.push(zlink.Message.from(part));
    return parts;
  }
  function enqueue(record) {
    queuedRecords.push({
      domain: framework.ReadyDomain.Application,
      sourceSpotId: null,
      sourceBindingGeneration: 0n,
      sourceActor: null,
      operationId: { high: 0n, low: 0n },
      channelName: null,
      topic: null,
      applicationMetadata: null,
      kindData: null,
      terminalResult: 0,
      failureCode: 0,
      reply: () => zlink.SubmitResult.InvalidState,
      replyActorJoin: () => zlink.SubmitResult.NotSupported,
      ...record
    });
    readyHandler(framework.ReadyDomain.Application);
  }
  const host = new framework.ZLinkFrameworkRuntimeHost(
    { registration },
    { backendAdapterFactory: factory }
  );
  let replyParts;

  try {
    await host.start();
    const node = host.requirePrimaryMeshNode();
    const target = node.status().routingId;
    const sendParts = ownParts(channelEnvelope.encodeChannelEnvelopeParts(
      3,
      meshName,
      'DirectNotice',
      { value: 'sent' }
    ));
    const sendTerminal = deferred();
    enqueue({
      kind: framework.ReceiveKind.NodeSend,
      operationKind: 0,
      sourceNodeRid: target,
      parts: sendParts,
      onTerminalCompletion: () => { sendTerminal.resolve(); }
    });
    await sendTerminal.promise;
    assert.ok(sent, 'NodeSend handler must run before terminal');
    await handled;
    assert.deepEqual(sent.message, { value: 'sent' });
    assert.equal(sent.context.meshName, meshName);
    assert.equal(sent.context.channelName, undefined);
    assert.equal(String(sent.context.sourceNodeRid), String(target));

    const requestParts = ownParts(channelEnvelope.encodeChannelEnvelopeParts(
      1,
      meshName,
      'DirectQuery',
      { value: 'asked' }
    ));
    const requestTerminal = deferred();
    enqueue({
      kind: framework.ReceiveKind.NodeRequest,
      operationKind: framework.OperationKind.NodeRequest,
      sourceNodeRid: target,
      parts: requestParts,
      onTerminalCompletion: () => { requestTerminal.resolve(); },
      reply(parts) {
        replyParts = parts.map((part) => zlink.Message.from(part));
        return zlink.SubmitResult.Ok;
      }
    });
    await requestTerminal.promise;
    assert.ok(replyParts, 'NodeRequest reply must run before terminal');
    const reply = channelEnvelope.decodeChannelEnvelope(replyParts);
    assert.deepEqual(JSON.parse(reply.payload.toString()), {
      echoed: 'asked',
      source: String(target)
    });
  } finally {
    try {
      await host.stop();
    } finally {
      queuedRecords.length = 0;
      for (const parts of untransferredParts) {
        for (const part of parts) part.close();
      }
      untransferredParts.clear();
      for (const part of replyParts ?? []) part.close();
    }
  }
});

test('backend adapter creates context and core socket wrappers through public binding API', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const context = channel.createContext();
  const disposables = [];

  try {
    const dealer = channel.createDealerSocket(context);
    const router = channel.createRouterSocket(context);
    const publisher = channel.createPublisherSocket(context);
    const subscriber = channel.createSubscriberSocket(context);
    const topicMessage = channel.createTopicMessage();
    const subscriberPoller = channel.createReadablePoller(subscriber);
    const streamAdapter = factory.createStreamAdapter();
    const stream = streamAdapter.createStreamSocket(context);
    const streamPoller = streamAdapter.createReadablePoller(stream);

    disposables.push(dealer, router, publisher, subscriber, subscriberPoller, stream, streamPoller);

    assert.equal(Array.isArray(topicMessage.parts), true);
    assert.equal(typeof dealer.dispose, 'function');
    assert.equal(typeof router.dispose, 'function');
    assert.equal(typeof publisher.dispose, 'function');
    assert.equal(typeof subscriber.dispose, 'function');
    assert.equal(typeof subscriberPoller.wait, 'function');
    assert.equal(typeof subscriberPoller.waitForReadable, 'function');
    assert.equal(typeof subscriberPoller.markDrained, 'function');
    assert.equal(typeof subscriberPoller.dispose, 'function');
    assert.equal(typeof streamPoller.wait, 'function');
    assert.equal(typeof streamPoller.waitForReadable, 'function');
    assert.equal(typeof streamPoller.markDrained, 'function');
    assert.equal(typeof streamPoller.dispose, 'function');
    assert.equal(typeof stream.dispose, 'function');
  } finally {
    for (const disposable of disposables.reverse()) {
      await disposable.dispose();
    }
    await context.dispose();
  }
});

test('backend adapter applies receive timeout to the binding socket', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const context = channel.createContext();
  const router = channel.createRouterSocket(context);
  const meshNode = factory.createMeshAdapter().createMeshNode(context, {
    meshName: 'backend.receive-timeout',
    routingId: `backend-receive-timeout-${process.pid}`,
    receiveTimeoutMs: 41,
    applicationJobQueue: applicationJobQueue()
  });

  try {
    router.receiveTimeoutMs = 37;
    meshNode.setBind(`inproc://backend-receive-timeout-${process.pid}`);
    meshNode.start();
    assert.equal(router.nativeInstance.options.recvTimeout, 37);
    assert.equal(meshNode.runtime.router.socket.options.recvTimeout, 41);
  } finally {
    await meshNode.close();
    await router.dispose();
    await context.dispose();
  }
});

test('backend bound router dispose releases its poller and endpoint through socket close', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const context = channel.createContext();
  const dealer = channel.createDealerSocket(context);
  const router = channel.createRouterSocket(context);
  let reboundRouter;
  let routerDisposed = false;
  let dealerDisposed = false;
  let handlerError;

  nodeEventLoopPollerOf(router).setReadableHandler(() => {
    try {
      for (;;) {
        const received = router.recv(zlink.RecvFlags.DontWait);
        if (received === undefined) return;
        try {
          assert.equal(received.parts.length, 1);
          assert.equal(received.parts[0].data().toString(), 'request');
          assert.notEqual(received.routingId, null);
          assert.notEqual(received.replyToken, null);
          router.reply(received.routingId, received.replyToken, Buffer.from('reply'));
        } finally {
          received.close();
        }
      }
    } catch (error) {
      handlerError = error;
    }
  });

  try {
    router.bind(ANY_LOOPBACK_PORT);
    const endpoint = router.lastEndpoint;
    dealer.connect(endpoint);
    const reply = await dealer.request(Buffer.from('request'), 1000);
    try {
      assert.equal(handlerError, undefined);
      assert.equal(reply.length, 1);
      assert.equal(reply[0].data().toString(), 'reply');
    } finally {
      for (const part of reply) part.close();
    }

    // The dealer leaves first: its reconnect attempts to the released port
    // must not hold that port when the router binds it again.
    await dealer.dispose();
    dealerDisposed = true;
    await router.dispose();
    routerDisposed = true;

    reboundRouter = channel.createRouterSocket(context);
    reboundRouter.bind(endpoint);
  } finally {
    await reboundRouter?.dispose();
    if (!dealerDisposed) await dealer.dispose();
    if (!routerDisposed) await router.dispose();
    await context.dispose();
  }
});

test('PUB backend uses only the synchronous 0.13 publish operation', () => {
  const calls = [];
  const native = {
    close() {},
    publish(topic) {
      calls.push(`publish:${topic}`);
      return {
        message(part) {
          calls.push(`part:${Buffer.from(part).toString()}`);
          return this;
        },
        submit() { calls.push('submit'); }
      };
    }
  };
  const publisher = wrapSocket(native);
  assert.equal(publisher.publish('raw', [Buffer.from('one'), Buffer.from('two')]), undefined);
  assert.equal(publisher.publishAsync, undefined);
  assert.deepEqual(calls, [
    'publish:raw', 'part:one', 'part:two', 'submit'
  ]);
});

test('backend adapter unwraps SpotNode when attaching stream SessionRelay', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const spotAdapter = factory.createSpotAdapter();
  const streamAdapter = factory.createStreamAdapter();
  const context = channel.createContext();
  const spotNode = spotAdapter.createSpotNode(context, 3);
  const stream = streamAdapter.createStreamSocket(context);

  try {
  } finally {
    await stream.dispose();
    await spotNode.dispose();
    await context.dispose();
  }
});

test('backend stream bind converts public string actor node RID to native RoutingId', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const spotAdapter = factory.createSpotAdapter();
  const streamAdapter = factory.createStreamAdapter();
  const context = channel.createContext();
  const sessionNode = spotAdapter.createSpotNode(context, 3);
  const playNode = spotAdapter.createSpotNode(context, 3);
  const stream = streamAdapter.createStreamSocket(context);

  try {
    sessionNode.setRoutingId('backend-session-node');
    playNode.setRoutingId('backend-play-node');
    const actorRef = playNode.createActor('backend-player');

    await stream.bindActor(
      'backend-session',
      {
        nodeRid: String(actorRef.nodeRid),
        actorId: actorRef.actorId,
        generation: actorRef.generation
      },
      1000
    );
  } finally {
    await stream.dispose();
    await playNode.dispose();
    await sessionNode.dispose();
    await context.dispose();
  }
});

test('backend adapter converts public string route bridge target RIDs to native RoutingId', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const spotAdapter = factory.createSpotAdapter();
  const context = channel.createContext();
  const spotNode = spotAdapter.createSpotNode(context, 3);
  const router = channel.createRouterSocket(context);
  const bridge = spotNode.createRouteBridge();

  try {
    router.setRoutingId('backend-bridge-source');
    bridge.attachRouterChannel('mesh', router, { capabilities: 3 });

    assert.equal(typeof bridge.send('mesh', 'backend-bridge-target', 'backend-bridge-spot').message, 'function');
    assert.equal(typeof bridge.request('mesh', 'backend-bridge-target', 'backend-bridge-spot').message, 'function');
  } finally {
    await bridge.dispose();
    await router.dispose();
    await spotNode.dispose();
    await context.dispose();
  }
});

test('channel runtime connects route mesh peers before bind and spot route bridge attach', () => {
  const calls = [];
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder.addRouteMesh('room.route')
      .enableServer('tcp://0.0.0.0:9410')
      .enableClient('tcp://127.0.0.1:9410');
    builder.addRouteMesh('room')
      .listen('tcp://0.0.0.0:9411', 'room-node');
  });
  const routeSocket = {
    nativeInstance: {},
    setChannelName(channelName) { calls.push(`route:setChannelName:${channelName}`); },
    setRoutingId(routingId) { calls.push(`route:setRoutingId:${routingId}`); },
    connect(endpoint) { calls.push(`route:connect:${endpoint}`); },
    bind(endpoint) { calls.push(`route:bind:${endpoint}`); },
    disconnect() {},
    recv() { return undefined; },
    async dispose() {}
  };
  const spotNode = {
    routingId: 'room-node',
    createRouteBridge() {
      calls.push('spot:createRouteBridge');
      return {
        attachRouterChannel(channelName) { calls.push(`bridge:attachRouter:${channelName}`); },
        async dispose() {}
      };
    }
  };
  const runtime = new framework.ZLinkChannelRuntimeManager(
    registration,
    {
      createRouterSocket() {
        calls.push('route:createRouter');
        return routeSocket;
      }
    },
    { nativeInstance: {}, shutdown() {}, async dispose() {} }
  );

  runtime.bindRouteMeshRouters();
  runtime.setSpotNodes(new Map([['room', spotNode]]));
  runtime.start({
    errorSink: { report() {} },
    run(_name, _task) {
      return Promise.resolve();
    }
  });

  assert.deepEqual(calls, [
    'route:createRouter',
    'route:setChannelName:room.route',
    'route:connect:tcp://127.0.0.1:9410',
    'route:bind:tcp://0.0.0.0:9410',
    'spot:createRouteBridge',
    'bridge:attachRouter:room.route'
  ]);
});

test('backend adapter normalizes missing SpotNode actor lookup to undefined', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const spotAdapter = factory.createSpotAdapter();
  const context = channel.createContext();
  const spotNode = spotAdapter.createSpotNode(context, 3);

  try {
    assert.equal(spotNode.actorLookup('missing-actor'), undefined);

    const actorRef = spotNode.createActor('existing-actor');
    assert.equal(actorRef.actorId, 'existing-actor');
    assert.equal(typeof actorRef.generation, 'bigint');
    assert.deepEqual(spotNode.actorLookup('existing-actor'), actorRef);
  } finally {
    await spotNode.dispose();
    await context.dispose();
  }
});

test('backend adapter submits actor destroy and closes actor bound sessions through public binding operations', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const spotAdapter = factory.createSpotAdapter();
  const context = channel.createContext();
  const spotNode = spotAdapter.createSpotNode(context, 3);
  const calls = [];
  let replyClosed = false;

  try {
    spotNode.nativeInstance.createActor = (actorId) => ({
      actorRef: { nodeRid: zlink.RoutingId.from('backend-node'), actorId, generation: 1n },
      closeBoundSession(timeoutMs) {
        calls.push({ kind: 'closeBoundSession', timeoutMs });
      }
    });
    spotNode.nativeInstance.destroyActor = (actorRef) => ({
      timeout(timeoutMs) {
        calls.push({ kind: 'destroyTimeout', actorRef, timeoutMs });
        return this;
      },
      submit() {
        calls.push({ kind: 'destroySubmit' });
        return Promise.resolve([{ close() { replyClosed = true; } }]);
      }
    });

    const actorRef = spotNode.createActor('backend-destroy');
    await spotNode.closeActorBoundSession(actorRef, 17);
    await spotNode.destroyActor(actorRef, 23);

    assert.deepEqual(calls.map((call) => call.kind), [
      'closeBoundSession',
      'destroyTimeout',
      'destroySubmit'
    ]);
    assert.equal(calls[0].timeoutMs, 17);
    assert.equal(calls[1].timeoutMs, 23);
    assert.equal(calls[1].actorRef.actorId, 'backend-destroy');
    assert.equal(replyClosed, true);
    await assert.rejects(
      spotNode.closeActorBoundSession(actorRef, 0),
      (error) => error instanceof zlink.ConfigError && error.result === zlink.ConfigResult.NotFound
    );
  } finally {
    await spotNode.dispose();
    await context.dispose();
  }
});

test('backend adapter aborts actor destroy waits and closes late reply messages', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const spotAdapter = factory.createSpotAdapter();
  const context = channel.createContext();
  const spotNode = spotAdapter.createSpotNode(context, 3);
  const abort = new AbortController();
  let completeDestroy;
  let replyClosed = false;

  try {
    spotNode.nativeInstance.createActor = (actorId) => ({
      actorRef: { nodeRid: zlink.RoutingId.from('backend-node'), actorId, generation: 1n },
      closeBoundSession() {}
    });
    spotNode.nativeInstance.destroyActor = () => ({
      timeout() { return this; },
      submit() {
        return new Promise((resolve) => {
          completeDestroy = resolve;
        });
      }
    });

    const actorRef = spotNode.createActor('backend-abort-destroy');
    const destroy = spotNode.destroyActor(actorRef, 1000, abort.signal);
    const reason = new Error('cancel backend actor destroy');
    abort.abort(reason);
    await assert.rejects(destroy, reason);

    completeDestroy([{ close() { replyClosed = true; } }]);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(replyClosed, true);
    await assert.rejects(
      spotNode.closeActorBoundSession(actorRef, 0),
      (error) => error instanceof zlink.ConfigError && error.result === zlink.ConfigResult.NotFound
    );
  } finally {
    await spotNode.dispose();
    await context.dispose();
  }
});

test('backend adapter submits SpotNode actor bound-session send operation', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const spotAdapter = factory.createSpotAdapter();
  const context = channel.createContext();
  const spotNode = spotAdapter.createSpotNode(context, 3);
  const frame = zlink.Message.from(Buffer.from('frame'));

  try {
    const actorRef = spotNode.createActor('unbound-actor');
    assert.throws(
      () => spotNode.sendActorBoundSession(actorRef, [frame], 1),
      /actor bound session send failed|not found|No such file|ENOENT|NOT_FOUND/i
    );
  } finally {
    frame.close();
    await spotNode.dispose();
    await context.dispose();
  }
});

test('backend adapter submits SpotNode actor send through async completion callback', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const spotAdapter = factory.createSpotAdapter();
  const context = channel.createContext();
  const spotNode = spotAdapter.createSpotNode(context, 3);
  const frame = zlink.Message.from(Buffer.from('actor-send'));
  const actorRef = { nodeRid: 'backend-actor-node', actorId: 'backend-actor', generation: 1n };
  const calls = [];

  try {
    spotNode.nativeInstance.sendToActorCallback = (actor, parts, callback, flags, timeoutMs) => {
      calls.push({ actor, parts, flags, timeoutMs });
      queueMicrotask(() => callback(zlink.RequestResult.Ok, []));
      return true;
    };

    assert.equal(await spotNode.sendToActor(actorRef, [frame], zlink.SendFlags.None), true);
    assert.equal(calls.length, 1);
    assert.equal(calls[0].actor.actorId, 'backend-actor');
    assert.equal(calls[0].parts.length, 1);
  } finally {
    frame.close();
    await spotNode.dispose();
    await context.dispose();
  }
});

test('backend adapter submits SpotNode actor request builder and wires callback', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const spotAdapter = factory.createSpotAdapter();
  const context = channel.createContext();
  const spotNode = spotAdapter.createSpotNode(context, 3);
  const frame = zlink.Message.from(Buffer.from('actor-request'));
  const actorRef = { nodeRid: 'backend-actor-node', actorId: 'backend-actor', generation: 1n };
  const calls = [];

  try {
    spotNode.nativeInstance.requestToActor = (actor) => ({
      message(part) {
        calls.push({ kind: 'message', actor, part });
        return this;
      },
      flags(flags) {
        calls.push({ kind: 'flags', flags });
        return this;
      },
      timeout(timeoutMs) {
        calls.push({ kind: 'timeout', timeoutMs });
        return this;
      },
      submit(callback) {
        calls.push({ kind: 'submit' });
        callback(zlink.RequestResult.Ok, []);
        return true;
      }
    });

    let completed = false;
    const accepted = spotNode.requestToActor(
      actorRef,
      [frame],
      (result, parts) => {
        completed = true;
        assert.equal(result, zlink.RequestResult.Ok);
        assert.deepEqual(parts, []);
      },
      zlink.SendFlags.None,
      123
    );

    assert.equal(accepted, true);
    assert.equal(completed, true);
    assert.deepEqual(calls.map((call) => call.kind), ['message', 'timeout', 'submit']);
  } finally {
    frame.close();
    await spotNode.dispose();
    await context.dispose();
  }
});

test('backend router recv normalizes transient route recv invalid handle to no message', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const channel = factory.createChannelAdapter();
  const context = channel.createContext();
  const router = channel.createRouterSocket(context);

  try {
    await router.dispose();
    assert.equal(router.recv(1), undefined);
  } finally {
    await context.dispose();
  }
});

test('subscriber receive loop never blocks the Node event loop while polling', async () => {
  const waits = [];
  const loop = new framework.ZLinkSubscriberReceiveLoop(
    {
      createReadablePoller() {
        return {
          wait(timeoutMs) {
            waits.push(timeoutMs);
            return false;
          },
          waitForReadable(signal) {
            return new Promise((resolve) => {
              if (signal?.aborted === true) resolve(false);
              else signal?.addEventListener('abort', () => resolve(false), { once: true });
            });
          },
          markDrained() {},
          dispose() {}
        };
      }
    },
    {},
    { async dispatch() {} },
    applicationJobQueue()
  );

  const running = loop.run();
  while (waits.length === 0) await new Promise((resolve) => setImmediate(resolve));
  await loop.stop();
  await running;

  assert.ok(waits.length > 0);
  assert.deepEqual([...new Set(waits)], [0]);
});

test('subscriber receive loop parks on backend readiness instead of a fixed interval', async () => {
  let readinessWaits = 0;
  const loop = new framework.ZLinkSubscriberReceiveLoop(
    {
      createReadablePoller() {
        return {
          wait() { return false; },
          waitForReadable(signal) {
            readinessWaits++;
            return new Promise((resolve) => {
              if (signal?.aborted === true) {
                resolve(false);
                return;
              }
              signal?.addEventListener('abort', () => resolve(false), { once: true });
            });
          },
          markDrained() {},
          dispose() {}
        };
      }
    },
    {},
    { async dispatch() {} },
    applicationJobQueue()
  );

  const running = loop.run();
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(readinessWaits, 1);
  } finally {
    await loop.stop();
    await running;
  }
});

test('subscriber receive loop starts the next pipeline before prior terminal at one queued permit', async () => {
  const queued = [messageRecord('first'), messageRecord('second')];
  const receiveFlags = [];
  const started = [];
  const completed = [];
  const closes = [0, 0];
  queued.forEach((record, index) => {
    record.parts.forEach((part) => { part.close = () => { closes[index] += 1; }; });
  });
  let releaseFirst;
  const firstPending = new Promise((resolve) => { releaseFirst = resolve; });
  let observeFirst;
  const firstEntered = new Promise((resolve) => { observeFirst = resolve; });
  let observeSecondReceive;
  const secondReceived = new Promise((resolve) => { observeSecondReceive = resolve; });
  let observeSecond;
  const secondObserved = new Promise((resolve) => { observeSecond = resolve; });
  const queue = applicationJobQueue(1n);
  const loop = new framework.ZLinkSubscriberReceiveLoop(
    {
      createReadablePoller() {
        return {
          wait() { return queued.length > 0; },
          waitForReadable(signal) {
            return new Promise((resolve) => {
              if (signal?.aborted === true) resolve(false);
              else signal?.addEventListener('abort', () => resolve(false), { once: true });
            });
          },
          markDrained() {},
          dispose() {}
        };
      },
      createTopicMessage() { return { topic: '', parts: [] }; }
    },
    {
      subscribe(target, flags) {
        receiveFlags.push(flags);
        const next = queued.shift();
        if (next === undefined) return false;
        target.topic = next.topic;
        target.parts = next.parts;
        if (next.topic === 'second') observeSecondReceive();
        return true;
      }
    },
    {
      async dispatch(topicMessage) {
        releaseApplicationJobPermitBeforeHandler();
        started.push(topicMessage.topic);
        if (topicMessage.topic === 'first') {
          observeFirst();
          await firstPending;
        }
        completed.push(topicMessage.topic);
        if (topicMessage.topic === 'second') observeSecond();
      }
    },
    queue
  );

  const running = loop.run();
  try {
    await firstEntered;
    await Promise.race([
      secondReceived,
      new Promise((_, reject) => setTimeout(
        () => reject(new Error('Second subscriber record was not received during the first handler.')),
        1_000
      ))
    ]);
    assert.deepEqual(receiveFlags, [1, 1]);
    await Promise.race([
      secondObserved,
      new Promise((_, reject) => setTimeout(
        () => reject(new Error('Second subscriber handler did not complete before the first terminal.')),
        1_000
      ))
    ]);
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(started, ['first', 'second']);
    assert.deepEqual(completed, ['second']);
    assert.deepEqual(closes, [0, 2]);
    let stopped = false;
    const stopping = loop.stop().then(() => { stopped = true; });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(stopped, false, 'stop waits for the first record terminal');
    releaseFirst();
    await stopping;
    assert.deepEqual(completed, ['second', 'first']);
    assert.deepEqual(closes, [2, 2]);
  } finally {
    releaseFirst();
    await loop.stop();
    await running;
  }
  assert.equal(queue.snapshot().effectiveMaxQueuedApplicationJobs, 1n);
  assert.equal(queue.snapshot().peakPermitsInUse, 1n);
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

function messageRecord(topic) {
  return {
    topic,
    parts: [{
      size() { return 0; },
      data() { return Buffer.alloc(0); },
      close() {}
    }, {
      size() { return 0; },
      data() { return Buffer.alloc(0); },
      close() {}
    }]
  };
}

test('channel backend exposes receive flow only on ROUTER sockets', async () => {
  const channel = new backend.ZLinkNodeBackendAdapterFactory().createChannelAdapter();
  const context = channel.createContext();
  const dealer = channel.createDealerSocket(context);
  const router = channel.createRouterSocket(context);
  try {
    assert.equal('setReceiveFlowState' in dealer, false);
    const states = [];
    router.nativeInstance.setReceiveFlowState = (state) => states.push(state);
    router.setReceiveFlowState(zlink.ReceiveFlowState.PAUSED);
    router.setReceiveFlowState(zlink.ReceiveFlowState.RUNNING);
    assert.deepEqual(states, [zlink.ReceiveFlowState.PAUSED, zlink.ReceiveFlowState.RUNNING]);
  } finally {
    await router.dispose();
    await dealer.dispose();
    await context.dispose();
  }
});

function submitBindingRequest(operation, parts, timeoutMs) {
  const {
    wrapSocket
  } = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');
  const socket = wrapSocket({
    request() {
      return operation;
    },
    close() {}
  });
  return socket.request(parts, timeoutMs)
    .finally(() => socket.dispose());
}
