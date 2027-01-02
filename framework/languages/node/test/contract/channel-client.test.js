const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const { channelRecord, channelFields, serviceRecord, serviceHead } = require('./helpers/framework-record');
const { observeDiagnosticSubmissions } = require('./helpers/diagnostic-submissions.cjs');
const { createMeshHost } = require('./fixtures/mesh-host');
const {
  mapZLinkRequestReply,
  prepareZLinkRequestReply,
  identityRequestReply
} = require('../../packages/framework/dist/runtime/messaging/request-result');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');
const { holdJobMemory } = require('./helpers/job-memory');
const { once } = require('node:events');
const { fork } = require('node:child_process');
const { inspect } = require('node:util');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');

const telemetry = require('./helpers/telemetry-log-capture');
const {
  encodeChannelHeader,
  decodeChannelHeader: decodeProtobufChannelHeader
} = require('./helpers/protobuf-channel-header');
const { ownCompletions } = require('./helpers/completion-poller');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  resolveFrameworkPacketName
} = require('../../packages/framework/dist/runtime/messaging/packet-name');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const {
  SERVICE_WIRE_REQUIRED_CAPABILITY
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ZLinkNodeRawBindingPort
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const serviceWire = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  keepChannelRequestAlive
} = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');

function dispatchOptions() {
  return framework.createFrameworkOptions((options) => {
    options.configureDispatch().messageFlow('errors');
  }).dispatch;
}
const nestjs = require('../../packages/nestjs/dist');
const { waitForClientServerTargets } = require('./helpers/client-server-readiness');
const { resolveModuleProviders } = require('./helpers/nestjs-test-utils');
const reservedPorts = new Set();
// A bind side binds an OS-assigned port; peers use the endpoint it bound.
const ANY_LOOPBACK_PORT = 'tcp://127.0.0.1:*';

test.afterEach(async () => {
  // Native socket teardown becomes observable to the monitor drain asynchronously.
  await new Promise((resolve) => setTimeout(resolve, 0));
});

test('runtime-owned requests share one referenced management handle', async (t) => {
  const {
    RequestRuntime
  } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
  const owner = new RequestRuntime();
  let release;
  const reply = new Promise((resolve) => {
    release = resolve;
  });
  const before = process.getActiveResourcesInfo().filter((type) => type === 'Timeout').length;
  const timer = t.mock.method(globalThis, 'setTimeout');
  const pending = Array.from({ length: 1000 }, () => owner.request(60_000, undefined, () => reply));
  assert.equal(
    process.getActiveResourcesInfo().filter((type) => type === 'Timeout').length,
    before + 1
  );
  assert.equal(timer.mock.callCount(), 1);
  release('reply');
  await Promise.all(pending);
  assert.equal(
    process.getActiveResourcesInfo().filter((type) => type === 'Timeout').length,
    before
  );
  owner.close();
});

test('two in-process ClientServer nodes deliver a delayed reply to an awaited client request', async () => {
  const bindEndpoint = 'tcp://127.0.0.1:0';
  const serverRegistration = framework.createFrameworkRegistration({
    channels: {
      delayed: {
        server: { bind: bindEndpoint },
        requestHandlers: [
          {
            packetName: 'Ping',
            handler: {
              async handle(payload) {
                await new Promise((resolve) => setTimeout(resolve, 25));
                return { value: payload.value };
              }
            }
          }
        ]
      }
    }
  });
  const server = new framework.ZLinkFrameworkRuntimeHost({ registration: serverRegistration });
  await server.start();
  const endpoint = server.getListenerStatus('clientServer', 'delayed').endpoint;
  const clientRegistration = framework.createFrameworkRegistration({
    channels: { delayed: { client: { manualConnections: [endpoint] } } }
  });
  const clientRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: clientRegistration
  });
  const client = new framework.DefaultZLinkChannelClient(
    clientRegistration,
    clientRuntime.channelTransport
  );
  try {
    await clientRuntime.start();
    await waitForClientServerTargets(clientRuntime.clientServerRuntime, 'delayed', 1);
    const pending = client
      .requestToChannel('delayed', typedPacket('Ping', { value: 'delayed' }))
      .timeout(1_000)
      .submit();
    let replied = false;
    void pending.then(() => {
      replied = true;
    });
    await pending.admitted;
    assert.equal(replied, false);
    const reply = await pending;
    assert.deepEqual(reply, { value: 'delayed' });
  } finally {
    await clientRuntime.stop();
    await server.stop();
  }
});

test('ClientServer send waits for readiness until shutdown while request keeps its deadline', async () => {
  const registration = framework.createFrameworkRegistration({
    channels: {
      empty: { client: { manualConnections: ['tcp://127.0.0.1:1'] }, requestTimeoutMs: 30 }
    }
  });
  const runtime = new framework.ZLinkFrameworkRuntimeHost({ registration });
  const client = new framework.DefaultZLinkChannelClient(registration, runtime.channelTransport);
  try {
    await runtime.start();
    const deadlineExceeded = (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded;
    let settled = false;
    const send = client.sendToChannel('empty', typedPacket('Notice', { id: 1 })).submit();
    const shutdown = assert.rejects(
      send,
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown
    );
    send.then(
      () => {
        settled = true;
      },
      () => {
        settled = true;
      }
    );
    await new Promise((resolve) => setTimeout(resolve, 3100));
    assert.equal(settled, false);
    await assert.rejects(
      () =>
        client
          .requestToChannel('empty', typedPacket('Question', { id: 2 }))
          .timeout(30)
          .submit(),
      deadlineExceeded
    );
    await runtime.stop();
    await shutdown;
  } finally {
    await runtime.stop();
  }
});

test('two Node RouteMesh nodes round-trip a channel request and retain the pending submit', async () => {
  const descriptor = (rid, endpoint, channels, role) => ({
    meshName: 'channel-round-trip',
    nodeRoutingId: rid,
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    advertisedEndpoint: endpoint,
    channels,
    state: 'serving',
    securityIdentity: 'test',
    applicationVersion: 1n,
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    objectRole: role,
    placementWeight: 100,
    activeCapacityLimit: 100,
    pendingCapacityLimit: 10,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0
  });
  const queue = () => new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const client = new RawServiceMeshRuntime({
    descriptor: descriptor('channel-client', 'tcp://127.0.0.1:0', [], 'client'),
    bindingPort: new ZLinkNodeRawBindingPort(),
    applicationJobQueue: queue()
  });
  const server = new RawServiceMeshRuntime({
    descriptor: descriptor(
      'channel-server',
      'tcp://127.0.0.1:0',
      [{ name: 'api', weight: 100 }],
      'server'
    ),
    bindingPort: new ZLinkNodeRawBindingPort(),
    applicationJobQueue: queue()
  });
  try {
    client.start();
    server.start();
    server.setServiceIngress((record) => {
      if (record.command !== serviceWire.M6aServiceWireCommand.channelRequest) return undefined;
      const request = record.wire.channelRequest;
      const reply = { packetName: 'Pong', contentType: 'application/json', payload: Buffer.from('{"ok":true}') };
      server.replyService(record, [
        require('./helpers/route-mesh-wire').encodeReplyHeader(request.correlation, 0, 0, reply),
        reply.payload
      ]);
      return 'infrastructure';
    });
    // One full-duplex connection carries the request and its reply. A second
    // connect would race this round trip with Core's selected-route handover.
    client.connectPeer(
      server.topology.localDescriptor().advertisedEndpoint,
      server.topology.localDescriptor()
    );
    for (
      let turn = 0;
      turn < 3000 &&
      (!client.isPeerRouteReady('channel-server') || !server.isPeerRouteReady('channel-client'));
      turn += 1
    ) {
      await client.pumpBatch(true, true);
      await server.pumpBatch(true, true);
      await new Promise((resolve) => setImmediate(resolve));
    }
    assert.equal(client.isPeerRouteReady('channel-server'), true);
    assert.equal(server.isPeerRouteReady('channel-client'), true);
    const pending = client.requestToChannel(
      'api',
      {
        packetName: 'Ping',
        contentType: 'application/json',
        payload: Buffer.from('{"ping":true}')
      },
      1_000
    );
    for (let turn = 0; turn < 300; turn += 1) {
      await client.pumpBatch(true, true);
      await server.pumpBatch(true, true);
      if (
        await Promise.race([
          pending.promise.then(() => true),
          new Promise((resolve) => setImmediate(resolve, false))
        ])
      )
        break;
    }
    const reply = await pending.promise;
    assert.equal(reply.terminalResult, 0);
    assert.equal(Buffer.from(reply.payload.payload).toString(), '{"ok":true}');
  } finally {
    client.close();
    server.close();
  }
});

test('raw RouteMesh applies current receive-flow state before bind and unregisters before close', async () => {
  const calls = [];
  const router = {
    setRoutingId() {},
    setReceiveFlowState(state) {
      calls.push(`flow:${state}`);
    },
    bind() {
      calls.push('bind');
    },
    localEndpoint() {
      return 'tcp://127.0.0.1:9404';
    },
    routesSnapshot() {
      return [];
    },
    close() {
      calls.push('router:close');
    }
  };
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration(
      {
        maxQueuedApplicationJobs: 5n,
        pauseThresholdPercent: 80,
        resumeThresholdPercent: 40
      },
      () => 1n
    )
  );
  const permits = [];
  for (let index = 0; index < 4; index += 1) permits.push(queue.takeResident('remote'));
  for (const permit of [...permits]) permit.markApplicationQueued(0);
  const runtime = new RawServiceMeshRuntime({
    descriptor: {
      meshName: 'flow',
      nodeRoutingId: 'flow-node',
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      advertisedEndpoint: 'tcp://127.0.0.1:9404',
      channels: [],
      state: 'preparing',
      securityIdentity: 'test',
      applicationVersion: 1n,
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      objectRole: 'server',
      placementWeight: 100,
      activeCapacityLimit: 100,
      pendingCapacityLimit: 10,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0
    },
    bindingPort: {
      createHost() {
        return {
          createRouter() {
            return router;
          },
          close() {
            router.close();
          }
        };
      }
    },
    applicationJobQueue: queue
  });
  runtime.start();
  assert.deepEqual(calls.slice(0, 2), ['flow:paused', 'bind']);
  permits.pop().releaseAfterInternalProcessing();
  permits.pop().releaseAfterInternalProcessing();
  assert.equal(calls.at(-1), 'flow:running');
  for (const permit of permits) permit.releaseAfterInternalProcessing();
  runtime.close();
  assert.deepEqual(calls.slice(-2), ['flow:running', 'router:close']);
  const countAfterClose = calls.length;
  const afterClose = [];
  for (let index = 0; index < 4; index += 1) afterClose.push(queue.takeResident('remote'));
  for (const permit of afterClose) permit.markApplicationQueued(0);
  assert.equal(calls.length, countAfterClose);
  for (const permit of afterClose) permit.releaseAfterInternalProcessing();
});

test('raw RouteMesh receive-flow controller preserves the latest reentrant transition', async () => {
  const calls = [];
  const permits = [];
  let releaseDuringPause = true;
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration(
      {
        maxQueuedApplicationJobs: 5n,
        pauseThresholdPercent: 80,
        resumeThresholdPercent: 40
      },
      () => 1n
    )
  );
  const router = {
    setRoutingId() {},
    setReceiveFlowState(state) {
      calls.push(`flow:${state}`);
      if (state === 'paused' && releaseDuringPause) {
        releaseDuringPause = false;
        permits[0].releaseAfterInternalProcessing();
        permits[1].releaseAfterInternalProcessing();
      }
    },
    bind() {
      calls.push('bind');
    },
    localEndpoint() {
      return 'tcp://127.0.0.1:9405';
    },
    monitor() {
      return {
        drain() {
          return 0;
        },
        statusReady() {
          return true;
        },
        close() {}
      };
    },
    close() {}
  };
  const runtime = new RawServiceMeshRuntime({
    descriptor: {
      meshName: 'flow-race',
      nodeRoutingId: 'flow-race-node',
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      advertisedEndpoint: 'tcp://127.0.0.1:9405',
      channels: [],
      state: 'preparing',
      securityIdentity: 'test',
      applicationVersion: 1n,
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      objectRole: 'server',
      placementWeight: 100,
      activeCapacityLimit: 100,
      pendingCapacityLimit: 10,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0
    },
    bindingPort: {
      createHost() {
        return {
          createRouter() {
            return router;
          },
          close() {
            router.close();
          }
        };
      }
    },
    applicationJobQueue: queue
  });

  runtime.start();
  for (let index = 0; index < 4; index += 1) permits.push(queue.takeResident('remote'));
  for (const permit of [...permits]) permit.markApplicationQueued(0);

  assert.equal(queue.pressureState(), 'running');
  assert.deepEqual(calls, ['flow:running', 'bind', 'flow:paused', 'flow:running']);

  for (const permit of permits) permit.releaseAfterInternalProcessing();
  runtime.close();
});

test('raw RouteMesh reports a receive-flow configuration failure once', async () => {
  const expected = new Error('receive-flow configuration failed');
  const reported = [];
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration(
      {
        maxQueuedApplicationJobs: 5n,
        pauseThresholdPercent: 80,
        resumeThresholdPercent: 40
      },
      () => 1n
    )
  );
  const router = {
    setRoutingId() {},
    setReceiveFlowState(state) {
      if (state === 'paused') throw expected;
    },
    bind() {},
    localEndpoint() {
      return 'tcp://127.0.0.1:9406';
    },
    monitor() {
      return {
        drain() {
          return 0;
        },
        statusReady() {
          return true;
        },
        close() {}
      };
    },
    close() {}
  };
  const runtime = new RawServiceMeshRuntime({
    descriptor: {
      meshName: 'flow-failure',
      nodeRoutingId: 'flow-failure-node',
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      advertisedEndpoint: 'tcp://127.0.0.1:9406',
      channels: [],
      state: 'preparing',
      securityIdentity: 'test',
      applicationVersion: 1n,
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      objectRole: 'server',
      placementWeight: 100,
      activeCapacityLimit: 100,
      pendingCapacityLimit: 10,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0
    },
    bindingPort: {
      createHost() {
        return {
          createRouter() {
            return router;
          },
          close() {
            router.close();
          }
        };
      }
    },
    applicationJobQueue: queue,
    onReceiveFlowConfigFailure(error) {
      reported.push(error);
    }
  });
  runtime.start();
  const permits = [];
  for (let index = 0; index < 4; index += 1) permits.push(queue.takeResident('remote'));
  for (const permit of [...permits]) permit.markApplicationQueued(0);

  assert.deepEqual(reported, [expected]);
  assert.equal(queue.snapshot().flowStateConfigFailureCount, 1n);

  for (const permit of permits) permit.releaseAfterInternalProcessing();
  runtime.close();
  assert.deepEqual(reported, [expected]);
});

test('raw RouteMesh startup fails when a paired backend omits receive-flow control', () => {
  const reported = [];
  const calls = [];
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration(
      {
        maxQueuedApplicationJobs: 5n,
        pauseThresholdPercent: 80,
        resumeThresholdPercent: 40
      },
      () => 1n
    )
  );
  const router = {
    setRoutingId() {},
    bind() {
      calls.push('bind');
    },
    close() {
      calls.push('close');
    }
  };
  const runtime = new RawServiceMeshRuntime({
    descriptor: {
      meshName: 'missing-flow',
      nodeRoutingId: 'missing-flow-node',
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      advertisedEndpoint: 'tcp://127.0.0.1:9407',
      channels: [],
      state: 'preparing',
      securityIdentity: 'test',
      applicationVersion: 1n,
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      objectRole: 'server',
      placementWeight: 100,
      activeCapacityLimit: 100,
      pendingCapacityLimit: 10,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0
    },
    bindingPort: {
      createHost() {
        return {
          createRouter() {
            return router;
          },
          close() {
            router.close();
          }
        };
      }
    },
    applicationJobQueue: queue,
    onReceiveFlowConfigFailure(error) {
      reported.push(error);
    }
  });

  assert.throws(() => runtime.start(), TypeError);
  assert.equal(queue.snapshot().flowStateConfigFailureCount, 1n);
  assert.equal(reported.length, 1);
  assert.deepEqual(calls, ['close']);
});

function typedPacket(packetName, value) {
  const PacketType =
    typeof value === 'string'
      ? { [packetName]: class extends String {} }[packetName]
      : { [packetName]: class {} }[packetName];
  return typeof value === 'string' ? new PacketType(value) : Object.assign(new PacketType(), value);
}

function meshChannelRegistration(meshName, channelName, options = {}) {
  return framework.createFrameworkRegistration({
    requestTimeoutMs: options.requestTimeoutMs,
    spotNodes: {
      [meshName]: {
        router: { bind: `inproc://contract-${meshName}` },
        requestTimeoutMs: options.meshRequestTimeoutMs,
        meshChannels: { [channelName]: { client: true } }
      }
    }
  });
}

test('typed packet identity is owned by the packet type and not by call or payload overrides', () => {
  class ConstructorPacket {}
  class DecoratedPacket {}
  class DecoratedSubclass extends DecoratedPacket {}
  framework.ZLinkPacket('ContractPacket')(DecoratedPacket);

  assert.equal(
    resolveFrameworkPacketName(new ConstructorPacket(), undefined, 'Channel'),
    'ConstructorPacket'
  );
  assert.equal(
    resolveFrameworkPacketName(new DecoratedPacket(), undefined, 'Channel'),
    'ContractPacket'
  );
  assert.equal(
    resolveFrameworkPacketName(new DecoratedSubclass(), undefined, 'Channel'),
    'DecoratedSubclass'
  );
  assert.throws(
    () => resolveFrameworkPacketName({ packetName: () => 'PayloadOverride' }, undefined, 'Channel'),
    framework.ZLinkConfigurationException
  );

  const registration = meshChannelRegistration('mesh', 'api');
  const call = new framework.DefaultZLinkRouteClient(registration, {
    async submitToChannel() {},
    requestToChannel() {
      return prepareZLinkRequestReply((async () => {})(), identityRequestReply);
    }
  }).requestToChannel('api', new ConstructorPacket());
  assert.equal('packetName' in call, false);
});

test('Node-direct operations classify Object Client targets as NotFound', async () => {
  const node = {
    isObjectClientNodeDirectTarget() {
      return true;
    },
    sendToNode() {
      throw new Error('Object Client target must not reach transport submission.');
    },
    requestToNode() {
      throw new Error('Object Client target must not reach transport request.');
    }
  };
  const transport = new framework.ZLinkRuntimeRouteTransport(
    () => undefined,
    undefined,
    () => ({
      meshNode: () => node,
      meshCompletionTable: () => undefined
    })
  );
  const packet = typedPacket('NodeProbe', { value: 1 });

  assert.equal(
    (await transport.submit('mesh', 'client-node', undefined, packet)).status,
    ZLinkSubmitStatus.TargetNotFound
  );
  await assert.rejects(
    mapZLinkRequestReply(transport.request('mesh', 'client-node', undefined, packet, 1000)),
    (error) =>
      error.kind === framework.ZLinkFrameworkErrorKind.NotFound && !('isRetriable' in error)
  );
});

function fakeSpotRouteBridge() {
  return {
    attachRouterChannel() {},
    send() {
      return {
        message() {
          return this;
        },
        submit: () => ({ admitted: Promise.resolve() })
      };
    },
    request() {
      return {
        message() {
          return this;
        },
        timeout() {
          return this;
        },
        submit: () => ({ admitted: Promise.resolve(), reply: Promise.resolve([]) })
      };
    },
    handleRouterReceived() {
      return false;
    },
    async dispose() {}
  };
}

test('ZLinkChannelClient rejects calls to channels without client capability', async () => {
  const client = new framework.DefaultZLinkChannelClient(framework.createFrameworkRegistration());

  await assert.rejects(
    () => client.sendToChannel('api', { ok: true }).submit(),
    (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );
});

test('Spot outbound selects a RouteMesh ChannelName for send and request', async () => {
  const registration = meshChannelRegistration('spot-target', 'api', {
    meshRequestTimeoutMs: 235
  });
  const calls = [];
  const routeTransport = {
    async submitToChannel(...args) {
      calls.push({ kind: 'send', args });
      return { status: ZLinkSubmitStatus.Submitted };
    },
    requestToChannel(...args) {
      calls.push({ kind: 'request', args });
      return prepareZLinkRequestReply(Promise.resolve({ accepted: true }), identityRequestReply);
    }
  };
  const channelClient = new framework.DefaultZLinkChannelClient(
    registration,
    undefined,
    routeTransport
  );
  const outbound = new framework.DefaultZLinkSpotOutbound({
    serial: new framework.ZLinkSpotSerialTurnExecutor(),
    channelClient
  });

  await outbound.sendToChannel('api', typedPacket('Notice', { id: 1 })).submit();
  const reply = await outbound.requestToChannel('api', typedPacket('Ping', { id: 2 })).submit();

  assert.deepEqual(reply, { accepted: true });
  assert.equal(calls[0].kind, 'send');
  assert.equal(calls[0].args[0], 'spot-target');
  assert.equal(calls[0].args[1], 'api');
  assert.equal(calls[1].kind, 'request');
  assert.equal(calls[1].args[0], 'spot-target');
  assert.equal(calls[1].args[1], 'api');
  assert.equal(calls[1].args[4], 235);
});

test('ZLinkRouteClient selects the ClientServer path for ChannelName calls', async () => {
  const registration = framework.createFrameworkRegistration({
    channels: {
      clientServer: {
        client: { manualConnections: ['inproc://client-server'] },
        requestTimeoutMs: 145
      }
    }
  });
  const calls = [];
  const channelTransport = {
    async send(...args) {
      calls.push({ kind: 'send', args });
      return { status: ZLinkSubmitStatus.Submitted };
    },
    request(...args) {
      calls.push({ kind: 'request', args });
      return prepareZLinkRequestReply(Promise.resolve({ accepted: true }), identityRequestReply);
    }
  };
  const client = new framework.DefaultZLinkRouteClient(
    registration,
    undefined,
    undefined,
    channelTransport
  );

  await client.sendToChannel('clientServer', typedPacket('Notice', { id: 1 })).submit();
  const reply = await client
    .requestToChannel('clientServer', typedPacket('Ping', { id: 2 }))
    .submit();

  assert.deepEqual(reply, { accepted: true });
  assert.equal(calls[0].kind, 'send');
  assert.equal(calls[0].args[0], 'clientServer');
  assert.equal(calls[1].kind, 'request');
  assert.equal(calls[1].args[0], 'clientServer');
  assert.equal(calls[1].args[3], 145);
});

test('ZLinkChannelClient reports NotConfigured when only the Server role exists', async () => {
  const client = new framework.DefaultZLinkChannelClient(
    framework.createFrameworkRegistration({
      channels: {
        api: {
          server: { bind: 'inproc://api' },
          sendHandlers: [{ packetName: 'Notice', handler: { handle() {} } }]
        }
      }
    })
  );

  for (const submit of [
    () => client.sendToChannel('api', { ok: true }).submit(),
    () => client.requestToChannel('api', { ok: true }).submit()
  ]) {
    await assert.rejects(
      submit,
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind === framework.ZLinkFrameworkErrorKind.NotConfigured
    );
  }
});

test('ZLinkSendCall snapshots metadata and reports asynchronous admission once', async () => {
  const calls = [];
  const registration = meshChannelRegistration('mesh', 'api');
  const transport = {
    async submitToChannel(meshName, channelName, packetName, message, metadata) {
      calls.push({
        kind: 'async',
        meshName,
        channelName,
        packetName,
        message,
        metadata: [...metadata]
      });
      return { status: ZLinkSubmitStatus.Submitted };
    },
    requestToChannel() {
      return prepareZLinkRequestReply((async () => {})(), identityRequestReply);
    },
    async submit() {},
    request() {
      return prepareZLinkRequestReply((async () => {})(), identityRequestReply);
    }
  };
  const client = new framework.DefaultZLinkRouteClient(registration, transport);
  const first = client
    .sendToChannel('api', typedPacket('Notice', { id: 1 }))
    .metadata('trace-id', 'one')
    .metadata(
      framework.zlinkMessageMetadata({
        'trace-id': 'two',
        tenant: 'blue'
      })
    );
  const second = client
    .sendToChannel('api', typedPacket('Notice', { id: 2 }))
    .metadata('tenant', 'green');

  assert.equal(await first.submit(), undefined);
  await assert.rejects(async () => first.submit(), /already been submitted/);
  assert.equal(await second.submit(), undefined);
  assert.deepEqual(
    calls.map(({ kind, meshName, channelName, metadata }) => ({
      kind,
      meshName,
      channelName,
      metadata
    })),
    [
      {
        kind: 'async',
        meshName: 'mesh',
        channelName: 'api',
        metadata: [
          ['trace-id', 'two'],
          ['tenant', 'blue']
        ]
      },
      {
        kind: 'async',
        meshName: 'mesh',
        channelName: 'api',
        metadata: [['tenant', 'green']]
      }
    ]
  );
});

test('application metadata exposes an immutable copied snapshot', () => {
  const source = new Map([['trace-id', 'one']]);
  const metadata = framework.zlinkMessageMetadata(source);
  source.set('trace-id', 'changed');
  source.set('tenant', 'blue');

  assert.deepEqual([...metadata.values], [['trace-id', 'one']]);
  assert.equal(metadata.find('trace-id'), 'one');
  assert.equal(metadata.values.set, undefined);
  assert.throws(() => metadata.values.set('trace-id', 'mutated'), TypeError);
  assert.deepEqual(
    [...framework.zlinkMessageMetadata(metadata.values).values],
    [['trace-id', 'one']]
  );
});

test('one-way clients reject when their registered runtime is not started', async () => {
  const registration = framework.createFrameworkRegistration({
    channels: {
      api: { client: { manualConnections: ['inproc://api'] } },
      events: { publisher: { bind: 'inproc://events' } }
    },
    routeChannels: [{ routerChannelId: 'route', manualConnections: ['inproc://route'] }]
  });

  await assert.rejects(
    () =>
      new framework.DefaultZLinkChannelClient(registration)
        .sendToChannel('api', typedPacket('Ping'))
        .submit(),
    /runtime is not started/i
  );
  await assert.rejects(
    () =>
      new framework.DefaultZLinkFanoutClient(registration)
        .publish('events', typedPacket('Event'))
        .submit(),
    /runtime is not started/i
  );
  await assert.rejects(
    () =>
      new framework.DefaultZLinkRouteClient(registration)
        .sendToNode('route', 'target', typedPacket('Ping'))
        .submit(),
    /runtime is not started/i
  );
});

test('ZLinkRouteClient one-way calls report asynchronous transport admission', async () => {
  const calls = [];
  const registration = framework.createFrameworkRegistration({
    routeChannels: [{ routerChannelId: 'route', manualConnections: ['inproc://route'] }]
  });
  const client = new framework.DefaultZLinkRouteClient(registration, {
    submit(routerChannelId, targetNodeRid, packetName, message) {
      calls.push({ routerChannelId, targetNodeRid, packetName, message });
    },
    request() {
      return prepareZLinkRequestReply(
        (async () => {
          return undefined;
        })(),
        identityRequestReply
      );
    }
  });
  const packet = typedPacket('Ping', { value: 1 });

  const result = await client.sendToNode('route', 'target', packet).submit();

  assert.equal(result, undefined);
  assert.deepEqual(calls, [
    {
      routerChannelId: 'route',
      targetNodeRid: 'target',
      packetName: undefined,
      message: packet
    }
  ]);
});

test('ZLinkRouteClient uses one SpotHandle snapshot and does not retry a stale request', async () => {
  const oldTarget = {
    meshName: 'play',
    nodeRid: 'node-old',
    spotId: 'spot-1',
    spotKind: framework.ZLinkSpotKind.User
  };
  const newTarget = { ...oldTarget, nodeRid: 'node-new' };
  let refreshCount = 0;
  const handle = framework.createSpotHandle('spot-1', oldTarget, async () => {
    refreshCount += 1;
    return newTarget;
  });
  const sends = [];
  const requests = [];
  const client = new framework.DefaultZLinkRouteClient(
    framework.createFrameworkRegistration({
      routeChannels: [{ routerChannelId: 'play.route', manualConnections: ['inproc://play'] }]
    }),
    {
      submit() {},
      request() {
        return prepareZLinkRequestReply((async () => {})(), identityRequestReply);
      },
      async sendToSpot(target, message, options) {
        sends.push({ target, message, options });
      },
      requestToSpot(target, request, options) {
        requests.push({ target, request, options });
        return prepareZLinkRequestReply(
          Promise.reject(
            new framework.ZLinkFrameworkException(
              framework.ZLinkFrameworkErrorKind.NotFound,
              'stale spot route'
            )
          ),
          identityRequestReply
        );
      }
    },
    (meshName) => `${meshName}.route`
  );

  await client.sendToSpot(handle, typedPacket('Notice', { id: 1 })).submit();
  await assert.rejects(
    () =>
      client
        .requestToSpot(handle, typedPacket('Lookup', { id: 2 }))
        .timeout(250)
        .submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );

  assert.equal(sends.length, 1);
  assert.equal(String(sends[0].target.targetNodeRid), 'node-old');
  assert.equal(sends[0].target.routerChannelId, 'play.route');
  assert.equal(sends[0].options.packetName, 'Notice');
  assert.deepEqual(
    requests.map((entry) => String(entry.target.targetNodeRid)),
    ['node-old']
  );
  assert.deepEqual(
    requests.map((entry) => entry.target.routerChannelId),
    ['play.route']
  );
  assert.deepEqual(
    requests.map((entry) => entry.options.timeoutMs),
    [250]
  );
  assert.equal(refreshCount, 0);
});

test('ZLinkRouteClient does not refresh or retry a Spot send rejected on a stale route', async () => {
  const oldTarget = {
    meshName: 'play',
    nodeRid: 'node-old',
    spotId: 'spot-1',
    spotKind: framework.ZLinkSpotKind.User
  };
  const newTarget = { ...oldTarget, nodeRid: 'node-new' };
  let refreshCount = 0;
  const handle = framework.createSpotHandle('spot-1', oldTarget, async () => {
    refreshCount += 1;
    return newTarget;
  });
  const targets = [];
  const client = new framework.DefaultZLinkRouteClient(framework.createFrameworkRegistration(), {
    submit() {},
    request() {
      return prepareZLinkRequestReply((async () => {})(), identityRequestReply);
    },
    async sendToSpot(target) {
      targets.push(String(target.targetNodeRid));
      return { status: ZLinkSubmitStatus.TargetNotFound };
    },
    requestToSpot() {
      return prepareZLinkRequestReply((async () => {})(), identityRequestReply);
    }
  });

  const result = await client.sendToSpot(handle, typedPacket('Notice', { id: 1 })).submit();
  assert.equal(result, undefined);
  assert.deepEqual(targets, ['node-old']);
  assert.equal(refreshCount, 0);
});

test('ZLinkRouteClient does not refresh or retry an uncertain Spot request failure', async () => {
  const target = {
    meshName: 'play.route',
    nodeRid: 'node-a',
    spotId: 'spot-1',
    spotKind: framework.ZLinkSpotKind.User
  };
  let refreshCount = 0;
  let requestCount = 0;
  const handle = framework.createSpotHandle('spot-1', target, async () => {
    refreshCount += 1;
    return target;
  });
  const client = new framework.DefaultZLinkRouteClient(framework.createFrameworkRegistration(), {
    submit() {},
    request() {
      return prepareZLinkRequestReply((async () => {})(), identityRequestReply);
    },
    async sendToSpot() {},
    requestToSpot() {
      return prepareZLinkRequestReply(
        (async () => {
          requestCount += 1;
          throw new framework.ZLinkFrameworkException(
            framework.ZLinkFrameworkErrorKind.Unavailable,
            'delivery outcome is uncertain'
          );
        })(),
        identityRequestReply
      );
    }
  });

  await assert.rejects(
    () => client.requestToSpot(handle, typedPacket('Lookup', { id: 3 })).submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(requestCount, 1);
  assert.equal(refreshCount, 0);
});

test('ZLinkRouteClient channel request call snapshots metadata and passes timeout to transport', async () => {
  const calls = [];
  const registration = meshChannelRegistration('mesh', 'api');
  const client = new framework.DefaultZLinkRouteClient(registration, {
    async submitToChannel() {},
    requestToChannel(
      meshName,
      channelName,
      packetName,
      request,
      timeoutMs,
      _signal,
      metadata,
      _admitted
    ) {
      calls.push({
        meshName,
        channelName,
        packetName,
        request,
        timeoutMs,
        metadata: [...metadata]
      });
      return prepareZLinkRequestReply(Promise.resolve({ ok: true }), identityRequestReply);
    },
    async submit() {},
    request() {
      return prepareZLinkRequestReply((async () => {})(), identityRequestReply);
    }
  });

  const reply = await client
    .requestToChannel('api', { id: 7 })
    .metadata('trace-id', 'one')
    .metadata(framework.zlinkMessageMetadata({ 'trace-id': 'two', tenant: 'blue' }))
    .timeout(250)
    .submit();

  assert.deepEqual(reply, { ok: true });
  assert.deepEqual(calls, [
    {
      meshName: 'mesh',
      channelName: 'api',
      packetName: undefined,
      request: { id: 7 },
      timeoutMs: 250,
      metadata: [
        ['trace-id', 'two'],
        ['tenant', 'blue']
      ]
    }
  ]);
});

test('ZLinkRouteClient applies registration request timeout when channel call timeout is omitted', async () => {
  const calls = [];
  const registration = meshChannelRegistration('mesh', 'api', { requestTimeoutMs: 7000 });
  const client = new framework.DefaultZLinkRouteClient(registration, {
    async submitToChannel() {},
    requestToChannel(
      meshName,
      channelName,
      packetName,
      request,
      timeoutMs,
      _signal,
      _metadata,
      _admitted
    ) {
      calls.push({ meshName, channelName, packetName, request, timeoutMs });
      return prepareZLinkRequestReply(Promise.resolve({ ok: true }), identityRequestReply);
    },
    async submit() {},
    request() {
      return prepareZLinkRequestReply((async () => {})(), identityRequestReply);
    }
  });

  const reply = await client.requestToChannel('api', { id: 7 }).submit();

  assert.deepEqual(reply, { ok: true });
  assert.deepEqual(calls, [
    {
      meshName: 'mesh',
      channelName: 'api',
      packetName: undefined,
      request: { id: 7 },
      timeoutMs: 7000
    }
  ]);
});

test('ZLinkRouteClient applies RouteMesh request timeout before registration default', async () => {
  const calls = [];
  const registration = meshChannelRegistration('mesh', 'api', {
    requestTimeoutMs: 7000,
    meshRequestTimeoutMs: 2000
  });
  const client = new framework.DefaultZLinkRouteClient(registration, {
    async submitToChannel() {},
    requestToChannel(
      meshName,
      channelName,
      packetName,
      request,
      timeoutMs,
      _signal,
      _metadata,
      _admitted
    ) {
      calls.push({ meshName, channelName, packetName, request, timeoutMs });
      return prepareZLinkRequestReply(Promise.resolve({ ok: true }), identityRequestReply);
    },
    async submit() {},
    request() {
      return prepareZLinkRequestReply((async () => {})(), identityRequestReply);
    }
  });

  const reply = await client.requestToChannel('api', { id: 7 }).submit();

  assert.deepEqual(reply, { ok: true });
  assert.deepEqual(calls, [
    {
      meshName: 'mesh',
      channelName: 'api',
      packetName: undefined,
      request: { id: 7 },
      timeoutMs: 2000
    }
  ]);
});

test('RouteMesh with only its own weight-zero server reports NotFound for send and request', async () => {
  class NoticeHandler {
    handle() {}
  }
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder
      .addRouteMesh('zero-mesh')
      .listen('tcp://127.0.0.1:0')
      .routingId('zero-node')
      .channel('zero-channel')
      .server()
      .setWeight(0)
      .addSendHandler(NoticeHandler);
  });
  const runtime = new framework.ZLinkFrameworkRuntimeHost({ registration });
  const client = new framework.DefaultZLinkRouteClient(
    registration,
    runtime.routeTransport,
    runtime.spotRouterChannelIdForMesh
  );
  try {
    await runtime.start();
    // Channel messaging §2 excludes the only server here: the requesting node.
    await assert.rejects(
      () => client.sendToChannel('zero-channel', typedPacket('Notice', { id: 1 })).submit(),
      { kind: framework.ZLinkFrameworkErrorKind.NotFound }
    );
    await assert.rejects(
      () => client.requestToChannel('zero-channel', typedPacket('Question', { id: 2 })).submit(),
      { kind: framework.ZLinkFrameworkErrorKind.NotFound }
    );
  } finally {
    await runtime.stop();
  }
});

test('RouteMesh ready remote weight-zero channel reports Unavailable for send and request without waiting', async () => {
  const runtime = new RawServiceMeshRuntime({
    descriptor: {
      meshName: 'zero-mesh',
      nodeRoutingId: 'zero-local',
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      advertisedEndpoint: 'tcp://127.0.0.1:0',
      channels: [],
      state: 'serving',
      securityIdentity: 'test',
      applicationVersion: 1n,
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      objectRole: 'client',
      placementWeight: 100,
      activeCapacityLimit: 100,
      pendingCapacityLimit: 10,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0
    },
    bindingPort: new ZLinkNodeRawBindingPort(),
    applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration())
  });
  runtime.start();
  try {
    const remoteRid = 'zero-remote';
    const connectionId = 'zero-connection';
    assert.equal(
      runtime.topology.admit(
        {
          ...runtime.topology.localDescriptor(),
          nodeRoutingId: remoteRid,
          advertisedEndpoint: 'tcp://127.0.0.1:1',
          objectRole: 'server',
          channels: [{ name: 'zero-channel', weight: 0 }]
        },
        connectionId,
        undefined,
        undefined,
        serviceWire.M6aServiceWireCommand.admit
      ),
      'admitted'
    );
    runtime.liveness.admit(remoteRid, connectionId, 0);
    const [probe] = runtime.liveness.tick(0).probes;
    assert.equal(runtime.liveness.acknowledge(remoteRid, connectionId, probe.probeId, 0), true);
    assert.equal(runtime.isPeerRouteReady(remoteRid), true);
    assert.equal(runtime.topology.hasKnownChannelTarget('zero-channel'), true);
    assert.equal(runtime.topology.selectChannel('zero-channel'), undefined);

    const payload = {
      packetName: 'Notice',
      contentType: 'application/json',
      payload: Buffer.from('{}')
    };
    const results = await Promise.race([
      Promise.all([
        runtime.sendToChannel('zero-channel', payload),
        runtime.requestToChannel('zero-channel', payload, 100).promise
      ]),
      new Promise((resolve) => setImmediate(() => resolve('waited for an event-loop turn')))
    ]);
    // Framework API §no-eligible-select-one-member: raw NotConnected maps to public Unavailable.
    assert.deepEqual(results, [
      zlink.SubmitResult.NotConnected,
      { terminalResult: zlink.RequestResult.NotConnected, failureCode: 0 }
    ]);
  } finally {
    runtime.close();
  }
});

for (const state of ['preparing', 'stopped', 'error', 'retiring', 'draining']) {
  test(`RouteMesh ${state} channel snapshot reports its selection result without waiting`, async () => {
    const runtime = new RawServiceMeshRuntime({
      descriptor: {
        meshName: 'selection-states',
        nodeRoutingId: 'local-selection',
        lifecycleGeneration: 1n,
        descriptorRevision: 1n,
        advertisedEndpoint: 'tcp://127.0.0.1:0',
        channels: [{ name: 'api', weight: 100 }],
        state: 'serving',
        securityIdentity: 'test',
        applicationVersion: 1n,
        protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
        objectRole: 'server',
        placementWeight: 100,
        activeCapacityLimit: 100,
        pendingCapacityLimit: 10,
        activeCapacityUsed: 0,
        pendingCapacityUsed: 0
      },
      bindingPort: new ZLinkNodeRawBindingPort(),
      applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration())
    });
    runtime.start();
    try {
      const current = runtime.topology.localDescriptor();
      // Channel messaging §2: the snapshot must describe a remote target.
      assert.equal(
        runtime.topology.admit(
          {
            ...current,
            nodeRoutingId: 'remote-selection',
            advertisedEndpoint: 'tcp://127.0.0.1:1',
            state
          },
          'remote-connection',
          undefined,
          undefined,
          serviceWire.M6aServiceWireCommand.admit
        ),
        'admitted'
      );
      const unavailable = state === 'retiring' || state === 'draining';
      const payload = {
        packetName: 'Notice',
        contentType: 'application/json',
        payload: Buffer.from('{}')
      };
      assert.equal(
        await runtime.sendToChannel('api', payload),
        unavailable ? zlink.SubmitResult.NotConnected : zlink.SubmitResult.NotFound
      );
      const reply = await runtime.requestToChannel('api', payload, 100).promise;
      assert.equal(
        reply.terminalResult,
        unavailable ? zlink.RequestResult.NotConnected : zlink.RequestResult.NotFound
      );
    } finally {
      runtime.close();
    }
  });
}

test('RouteMesh channel send with no selectable target reports NotFound', async () => {
  const meshName = `route-mesh-no-target-${process.pid}`;
  const channelName = 'work';
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder
      .addRouteMesh(meshName)
      .listen(`inproc://${meshName}`)
      .routingId(`route-mesh-no-target-node-${process.pid}`)
      .channel(channelName)
      .client();
  });
  const runtime = new framework.ZLinkFrameworkRuntimeHost({ registration });
  const client = new framework.DefaultZLinkRouteClient(
    registration,
    runtime.routeTransport,
    runtime.spotRouterChannelIdForMesh
  );

  try {
    await runtime.start();
    const notFound = (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.NotFound;

    await assert.rejects(
      () => client.sendToChannel(channelName, typedPacket('Notice', { id: 1 })).submit(),
      notFound
    );
    await assert.rejects(
      () => client.requestToChannel(channelName, typedPacket('Question', { id: 2 })).submit(),
      notFound
    );
  } finally {
    await runtime.stop();
  }
});

test('ZLinkRouteClient applies route channel request timeout before registration default', async () => {
  const calls = [];
  const registration = framework.createFrameworkRegistration({
    requestTimeoutMs: 7000,
    routeChannels: [
      {
        routerChannelId: 'route',
        requestTimeoutMs: 3000,
        manualConnections: ['inproc://route']
      }
    ]
  });
  const client = new framework.DefaultZLinkRouteClient(registration, {
    submit() {},
    request(
      routerChannelId,
      targetNodeRid,
      packetName,
      request,
      timeoutMs,
      _signal,
      _metadata,
      _admitted
    ) {
      calls.push({ routerChannelId, targetNodeRid, packetName, request, timeoutMs });
      return prepareZLinkRequestReply(Promise.resolve({ ok: true }), identityRequestReply);
    }
  });

  const reply = await client.requestToNode('route', 'target', { id: 7 }).submit();

  assert.deepEqual(reply, { ok: true });
  assert.deepEqual(calls, [
    {
      routerChannelId: 'route',
      targetNodeRid: 'target',
      packetName: undefined,
      request: { id: 7 },
      timeoutMs: 3000
    }
  ]);
  assert.equal('yield' in client.requestToNode('route', 'target', { id: 8 }), true);
});

test('route packet dispatcher sends channel envelopes to route handlers before Spot bridge fallback', async () => {
  let bridgeCalls = 0;
  const handledPayloads = [];
  const filterInvocations = [];
  const replyParts = [];
  const dispatcher = new framework.ZLinkRoutePacketDispatcher({
    routerChannelId: 'bingo.play',
    dispatchErrors: noDispatchErrorReporter(),
    filters: [
      {
        async invoke(invocation, next) {
          filterInvocations.push(invocation);
          return await next();
        }
      }
    ],
    spotRouteBridge: {
      handleRouterReceived() {
        bridgeCalls += 1;
        return true;
      }
    },
    handlers: [
      {
        kind: 'request',
        packetName: 'AllocateBingoRoomReq',
        handler: {
          handle(payload, context) {
            handledPayloads.push({
              payload,
              meshName: context.meshName,
              sourceNodeRid: String(context.sourceNodeRid),
              correlationId: context.correlationId,
              hasRouterAlias: 'routerChannelId' in context
            });
            return { roomId: 'room-1' };
          }
        }
      }
    ]
  });

  const parts = [
    zlink.Message.from(
      encodeChannelHeader({
        flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
        flowOrigin: 1,
        kind: 1,
        channelName: 'bingo.play',
        messageName: 'AllocateBingoRoomReq',
        contentType: 'application/json',
        correlationId: 'route-corr',
        deadline: null,
        topic: null,
        errorCode: null,
        errorMessage: null
      })
    ),
    zlink.Message.from(Buffer.from(JSON.stringify({ mode: 'two-player' })))
  ];
  const replyToken = {};
  const router = {
    reply(routingId, token) {
      assert.equal(String(routingId), 'api-node');
      assert.equal(token, replyToken);
      return {
        message(message) {
          replyParts.push(message);
          return this;
        },
        submit() {}
      };
    }
  };

  try {
    await dispatcher.dispatch(
      {
        parts,
        routingId: 'api-node',
        replyToken
      },
      router
    );

    assert.equal(bridgeCalls, 0);
    assert.deepEqual(handledPayloads, [
      {
        payload: { mode: 'two-player' },
        meshName: 'bingo.play',
        sourceNodeRid: 'api-node',
        correlationId: 'route-corr',
        hasRouterAlias: false
      }
    ]);
    assert.deepEqual(
      filterInvocations.map((context) => ({
        meshName: context.meshName,
        packetName: context.packetName,
        dispatchKind: context.dispatchKind,
        hasLegacyContext: 'context' in context,
        hasMessage: 'message' in context,
        hasSourceNodeRid: 'sourceNodeRid' in context
      })),
      [
        {
          meshName: 'bingo.play',
          packetName: 'AllocateBingoRoomReq',
          dispatchKind: framework.ZLinkHandlerDispatchKind.NodeDirectRequest,
          hasLegacyContext: false,
          hasMessage: false,
          hasSourceNodeRid: false
        }
      ]
    );
    assert.equal(replyParts.length, 2);
  } finally {
    parts.forEach((part) => part.close());
    replyParts.forEach((part) => part.close?.());
  }
});

test('Channel send has no cancellation while request and fanout retain pre-abort checks', async () => {
  const controller = new AbortController();
  controller.abort();
  const calls = [];
  const registration = framework.createFrameworkRegistration({
    channels: {
      api: { client: { manualConnections: ['inproc://api'] } },
      events: { publisher: { bind: 'inproc://events' } }
    }
  });
  const transport = {
    async send() {
      calls.push('send');
    },
    request() {
      return prepareZLinkRequestReply(
        (async () => {
          calls.push('request');
          return { ok: true };
        })(),
        identityRequestReply
      );
    },
    async publish() {
      calls.push('publish');
    }
  };
  const client = new framework.DefaultZLinkChannelClient(registration, transport);
  const fanout = new framework.DefaultZLinkFanoutClient(registration, transport);

  assert.equal(client.sendToChannel('api', 'hello').submit.length, 0);
  await client.sendToChannel('api', 'hello').submit();
  await assertAborted(() =>
    client.requestToChannel('api', typedPacket('Ping', 'ping')).submit(controller.signal)
  );
  await assertAborted(() =>
    fanout.publish('events', typedPacket('Event', 'event')).submit(controller.signal)
  );
  assert.deepEqual(calls, ['send']);
});

test('ZLinkFanoutClient preserves an explicitly supplied topic and derives packet name separately', async () => {
  const calls = [];
  const event = typedPacket('EventMsg', { value: 'payload' });
  const registration = framework.createFrameworkRegistration({
    channels: { events: { publisher: { bind: 'inproc://explicit-fanout-topic' } } }
  });
  const fanout = new framework.DefaultZLinkFanoutClient(registration, {
    async publish(channelName, topic, packetName, message, signal) {
      calls.push({ channelName, topic, packetName, message, signal });
      return { status: ZLinkSubmitStatus.Submitted };
    }
  });

  await fanout.publish('events', 'orders', event).submit();

  assert.equal(calls.length, 1);
  assert.equal(calls[0].channelName, 'events');
  assert.equal(calls[0].topic, 'orders');
  assert.equal(calls[0].packetName, 'EventMsg');
  assert.equal(calls[0].message, event);
});

test('one-way call validation wins over a pre-aborted signal', async () => {
  const controller = new AbortController();
  controller.abort();
  let transportAttempts = 0;
  const registration = framework.createFrameworkRegistration();
  const transport = {
    async submitToChannel() {
      transportAttempts += 1;
      return { status: ZLinkSubmitStatus.Submitted };
    },
    async publish() {
      transportAttempts += 1;
      return { status: ZLinkSubmitStatus.Submitted };
    }
  };

  const channel = new framework.DefaultZLinkChannelClient(registration, transport);
  const fanout = new framework.DefaultZLinkFanoutClient(registration, transport);

  await assert.rejects(
    () => channel.sendToChannel('missing-channel', 'hello').submit(controller.signal),
    (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );
  await assert.rejects(
    () => fanout.publish('missing-fanout', typedPacket('Event', 'event')).submit(controller.signal),
    framework.ZLinkConfigurationException
  );
  assert.equal(transportAttempts, 0);
});

test('Logical Multicast call object permits only one submit invocation', async () => {
  let attempts = 0;
  const registration = meshChannelRegistration('mesh', 'events');
  const client = new framework.DefaultZLinkSpotPublisherClient(registration, {
    async publish() {
      attempts += 1;
      return { status: ZLinkSubmitStatus.Submitted };
    }
  });
  const call = client.publish('mesh', 'events', 'topic', typedPacket('Event', 'event'));

  assert.equal(await call.submit(), undefined);
  await assert.rejects(
    () => call.submit(),
    (error) => {
      assert.equal(error instanceof framework.ZLinkFrameworkException, true);
      assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.InvalidOperation);
      return true;
    }
  );
  assert.equal(attempts, 1);
});

test('Logical Multicast completion does not expose target admission results', async () => {
  const registration = meshChannelRegistration('mesh', 'events');
  const client = new framework.DefaultZLinkSpotPublisherClient(registration, {
    async publish() {
      return { status: ZLinkSubmitStatus.Submitted };
    }
  });

  assert.equal(
    await client.publish('mesh', 'events', 'topic', typedPacket('Event', 'event')).submit(),
    undefined
  );
});

test('Logical Multicast pre-commit admission failure remains exceptional', async () => {
  const registration = meshChannelRegistration('mesh', 'events');
  const client = new framework.DefaultZLinkSpotPublisherClient(registration, {
    async publish() {
      return { status: ZLinkSubmitStatus.Backpressured };
    }
  });

  await assert.rejects(
    () => client.publish('mesh', 'events', 'topic', typedPacket('Event', 'event')).submit(),
    (error) => {
      assert.equal(error instanceof framework.ZLinkFrameworkException, true);
      assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.Unavailable);
      return true;
    }
  );
});

test('Logical Multicast call built before runtime disposal reports RuntimeShutdown on submit', async () => {
  const registration = meshChannelRegistration('mesh', 'events');
  let manager = {
    publish() {
      throw new Error('disposed runtime must not be called');
    }
  };
  const transport = new framework.ZLinkRuntimeSpotPublisherTransport(() => manager);
  const client = new framework.DefaultZLinkSpotPublisherClient(registration, transport);
  const call = client.publish('mesh', 'events', 'topic', typedPacket('Event', 'event'));
  manager = undefined;

  await assert.rejects(call.submit(), (error) => {
    assert.equal(error instanceof framework.ZLinkFrameworkException, true);
    assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.ShuttingDown);
    return true;
  });
});

test('ZLinkDealerChannelClientTransport sends without cancellation and rejects pre-aborted request/publish', async () => {
  const controller = new AbortController();
  controller.abort();
  const calls = [];
  const transport = new framework.ZLinkDealerChannelClientTransport(
    {
      send() {
        calls.push('dealer.send');
        return createMultipartSubmitOperation();
      },
      request() {
        calls.push('dealer.request');
        return createMultipartRequestOperation();
      }
    },
    {
      publish() {
        calls.push('pub.publish');
        return createMultipartSubmitOperation();
      }
    }
  );

  assert.deepEqual(await transport.send('api', 'Greeting', 'hello'), {
    status: ZLinkSubmitStatus.Submitted
  });
  await assertAborted(() =>
    mapZLinkRequestReply(transport.request('api', 'Ping', 'ping', 250, controller.signal))
  );
  await assertAborted(() =>
    transport.publish('events', 'topic', 'Event', 'event', controller.signal)
  );
  assert.deepEqual(calls, ['dealer.send']);
});

test('ZLinkDealerChannelClientTransport maps native request connectivity failures to public route error', async () => {
  const nativeError = Object.assign(new Error('dealerRequest failed: Connection refused'), {
    code: 5
  });
  const transport = new framework.ZLinkDealerChannelClientTransport({
    request() {
      return createMultipartRequestOperation({
        submit() {
          return {
            result: zlink.SubmitResult.Ok,
            admitted: Promise.resolve(),
            reply: Promise.reject(nativeError)
          };
        }
      });
    }
  });

  await assert.rejects(
    () => mapZLinkRequestReply(transport.request('api', 'Ping', 'ping', 100)),
    (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.Unavailable &&
      !('isRetriable' in error) &&
      error.cause === nativeError
  );
});

test('ZLinkModule.forRoot provides concrete channel and fanout clients', () => {
  const builder = nestjs.zlinkFramework();
  builder.addRouteMesh('api').peerConnections().connect('inproc://api');
  const module = nestjs.ZLinkModule.forRoot(
    builder.addFanoutChannel('events').enablePublisher('inproc://pub').build()
  );
  const channelProvider = module.providers.find(
    (provider) => provider.provide === nestjs.ZLINK_CHANNEL_CLIENT
  );
  const fanoutProvider = module.providers.find(
    (provider) => provider.provide === nestjs.ZLINK_FANOUT_CLIENT
  );

  assert.deepEqual(channelProvider.inject, [
    nestjs.ZLINK_FRAMEWORK_REGISTRATION,
    nestjs.ZLINK_FRAMEWORK_RUNTIME
  ]);
  assert.deepEqual(fanoutProvider.inject, [
    nestjs.ZLINK_FRAMEWORK_REGISTRATION,
    nestjs.ZLINK_FRAMEWORK_RUNTIME
  ]);
  assert.equal(typeof channelProvider.useFactory, 'function');
  assert.equal(typeof fanoutProvider.useFactory, 'function');
});

test('ZLinkChannelClient sends through public dealer/router binding sockets', async () => {
  const ctx = zlink.createContext();
  const router = zlink.createRouterSocket(ctx);
  const dealer = zlink.createDealerSocket(ctx);
  const endpoint = `inproc://framework-channel-send-${process.pid}-${Date.now()}`;

  try {
    router.bind(endpoint);
    dealer.connect(endpoint);

    const registration = framework.createFrameworkRegistration({
      channels: { api: { client: { manualConnections: [endpoint] } } }
    });
    const client = new framework.DefaultZLinkChannelClient(
      registration,
      new framework.ZLinkDealerChannelClientTransport(dealer)
    );

    const submit = client
      .sendToChannel('api', typedPacket('Greeting', 'hello'))
      .metadata('trace-id', 'send-1')
      .submit();
    assert.equal(await submit, undefined);

    const received = new zlink.Received();
    try {
      assert.equal(router.recv(received), true);
      const envelope = decodeClientServerEnvelope(received.parts);
      assert.equal(envelope.header.kind, 3);
      assert.equal(envelope.header.channelName, 'api');
      assert.equal(envelope.header.messageName, 'Greeting');
      assert.deepEqual(envelope.header.metadata, { 'trace-id': 'send-1' });
      assert.equal(envelope.body, 'hello');
    } finally {
      received.close();
    }
  } finally {
    dealer.close();
    router.close();
    ctx.close();
  }
});

test('ZLinkChannelClient request/reply round-trips through public binding sockets', async () => {
  const ctx = zlink.createContext();
  const router = zlink.createRouterSocket(ctx);
  const dealer = zlink.createDealerSocket(ctx);
  let routerMonitor;
  let dealerMonitor;
  const completionPoller = ownCompletions(ctx, dealer);

  try {
    routerMonitor = router.monitorOpen([zlink.MonitorEventType.ConnectionReady]);
    dealerMonitor = dealer.monitorOpen([zlink.MonitorEventType.ConnectionReady]);
    router.bind(ANY_LOOPBACK_PORT);
    const endpoint = router.options.lastEndpoint;
    dealer.connect(endpoint);
    await waitForMonitorConnectionReady(routerMonitor, 'channel client router connection');
    await waitForMonitorConnectionReady(dealerMonitor, 'channel client dealer connection');
    routerMonitor.close();
    routerMonitor = null;
    dealerMonitor.close();
    dealerMonitor = null;

    const registration = framework.createFrameworkRegistration({
      channels: { api: { client: { manualConnections: [endpoint] } } }
    });
    const client = new framework.DefaultZLinkChannelClient(
      registration,
      new framework.ZLinkDealerChannelClientTransport(dealer)
    );

    const replyPromise = client
      .requestToChannel('api', typedPacket('Ping', { value: 'ping' }))
      .timeout(1000)
      .submit();
    const request = await recvRouterMessage(router);
    let replied = false;
    void replyPromise.then(() => {
      replied = true;
    });
    await replyPromise.admitted;
    assert.equal(replied, false);
    const envelope = decodeClientServerEnvelope(request.parts);
    assert.equal(envelope.header.kind, 1);
    assert.equal(envelope.header.channelName, 'api');
    assert.equal(envelope.header.messageName, 'Ping');
    assert.deepEqual(envelope.body, { value: 'ping' });
    assert.notEqual(request.replyToken, null);
    submitRawReplyMultipart(
      router.reply(request.routingId, request.replyToken),
      encodeClientServerEnvelope(
        {
          ...envelope.header,
          kind: 2,
          deadline: null,
          topic: null,
          errorCode: null,
          errorMessage: null
        },
        { value: 'pong' }
      )
    );

    const reply = await withTimeout(replyPromise, 1000, 'framework channel request reply');
    assert.deepEqual(reply, { value: 'pong' });
    request.close();
  } finally {
    completionPoller.close();
    dealerMonitor?.close();
    routerMonitor?.close();
    dealer.close();
    router.close();
    ctx.close();
  }
});

test('ZLinkChannelClient keeps an unawaited request independent from a following send', async () => {
  const ctx = zlink.createContext();
  const router = zlink.createRouterSocket(ctx);
  const dealer = zlink.createDealerSocket(ctx);
  let routerMonitor;
  let dealerMonitor;
  let request;
  let send;
  const completionPoller = ownCompletions(ctx, dealer);

  try {
    routerMonitor = router.monitorOpen([zlink.MonitorEventType.ConnectionReady]);
    dealerMonitor = dealer.monitorOpen([zlink.MonitorEventType.ConnectionReady]);
    router.bind(ANY_LOOPBACK_PORT);
    const endpoint = router.options.lastEndpoint;
    dealer.connect(endpoint);
    await waitForMonitorConnectionReady(routerMonitor, 'mixed channel request router connection');
    await waitForMonitorConnectionReady(dealerMonitor, 'mixed channel request dealer connection');
    routerMonitor.close();
    routerMonitor = null;
    dealerMonitor.close();
    dealerMonitor = null;

    const registration = framework.createFrameworkRegistration({
      channels: { api: { client: { manualConnections: [endpoint] } } }
    });
    const client = new framework.DefaultZLinkChannelClient(
      registration,
      new framework.ZLinkDealerChannelClientTransport(dealer)
    );

    let requestSettled = false;
    const requestPromise = client
      .requestToChannel('api', typedPacket('Ping', { value: 'pending' }))
      .timeout(1000)
      .submit();
    void requestPromise.then(
      () => {
        requestSettled = true;
      },
      () => {
        requestSettled = true;
      }
    );
    await requestPromise.admitted;
    request = await recvRouterMessage(router);
    const requestEnvelope = decodeClientServerEnvelope(request.parts);
    assert.equal(requestEnvelope.header.kind, 1);
    assert.equal(requestEnvelope.header.messageName, 'Ping');
    assert.equal(requestSettled, false);

    await client.sendToChannel('api', typedPacket('Greeting', 'after-request')).submit();
    send = await recvRouterMessage(router);
    const sendEnvelope = decodeClientServerEnvelope(send.parts);
    assert.equal(sendEnvelope.header.kind, 3);
    assert.equal(sendEnvelope.header.messageName, 'Greeting');
    assert.equal(sendEnvelope.body, 'after-request');
    assert.equal(requestSettled, false);

    submitRawReplyMultipart(
      router.reply(request.routingId, request.replyToken),
      encodeClientServerEnvelope(
        {
          ...requestEnvelope.header,
          kind: 2,
          deadline: null,
          topic: null,
          errorCode: null,
          errorMessage: null
        },
        { value: 'completed' }
      )
    );
    assert.deepEqual(await withTimeout(requestPromise, 1000, 'mixed channel request reply'), {
      value: 'completed'
    });
  } finally {
    request?.close();
    send?.close();
    completionPoller.close();
    dealerMonitor?.close();
    routerMonitor?.close();
    dealer.close();
    router.close();
    ctx.close();
  }
});

test('route raw SPOT requests await independent binding request promises', async () => {
  let active = 0;
  let maxActive = 0;
  const calls = [];
  const releases = [];
  const fakeSpot = {
    requestToSpot: physicalRequest(function (targetNodeRid, targetSpot, request) {
      active += 1;
      maxActive = Math.max(maxActive, active);
      calls.push({
        targetNodeRid,
        spotId: targetSpot,
        request: request.data().toString()
      });
      const sequence = calls.length;
      return new Promise((resolve) =>
        releases.push(() => {
          active -= 1;
          resolve([zlink.Message.from(Buffer.from(`reply-${sequence}`))]);
        })
      );
    })
  };
  const registration = framework.createFrameworkRegistration({
    routeChannels: [{ routerChannelId: 'room.route' }],
    spotNodes: {
      play: {
        router: { bind: 'inproc://play', routingId: 'play-node' }
      }
    }
  });
  const manager = new framework.ZLinkChannelRuntimeManager(
    registration,
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer() }),
    fakeContext()
  );
  manager.setSpotNodes(
    new Map([
      [
        'play',
        {
          entrySpot() {
            return fakeSpot;
          }
        }
      ]
    ])
  );
  const remoteAddress = {
    routerChannelId: 'room.route',
    targetNodeRid: 'session-node',
    spotId: 'session-node',
    spotKind: framework.ZLinkSpotKind.Entry
  };

  const first = manager.routeRequestRawToSpot(
    remoteAddress,
    zlink.Message.from(Buffer.from('first')),
    1000
  );
  const second = manager.routeRequestRawToSpot(
    remoteAddress,
    zlink.Message.from(Buffer.from('second')),
    1000
  );

  await waitUntil(() => calls.length === 2);
  assert.equal(active, 2);
  assert.equal(calls[0].request, 'first');
  releases.shift()();
  assert.equal(active, 1);
  assert.equal(calls[1].request, 'second');
  releases.shift()();

  const [firstReply, secondReply] = await Promise.all([first, second]);
  assert.equal(firstReply[0].data().toString(), 'reply-1');
  assert.equal(secondReply[0].data().toString(), 'reply-2');
  firstReply[0].close();
  secondReply[0].close();
  assert.equal(maxActive, 2);
});

test('aborted raw SPOT request closes its late binding reply', async () => {
  const calls = [];
  const releases = [];
  const fakeSpot = {
    requestToSpot: physicalRequest(function (_targetNodeRid, _targetSpot, request) {
      calls.push(request.data().toString());
      return new Promise((resolve) => releases.push(resolve));
    })
  };
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration({
      routeChannels: [{ routerChannelId: 'room.route' }],
      spotNodes: { play: { router: { bind: 'inproc://play', routingId: 'play-node' } } }
    }),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer() }),
    fakeContext()
  );
  manager.setSpotNodes(
    new Map([
      [
        'play',
        {
          entrySpot() {
            return fakeSpot;
          }
        }
      ]
    ])
  );
  const address = {
    routerChannelId: 'room.route',
    targetNodeRid: 'session-node',
    spotId: 'session-node',
    spotKind: framework.ZLinkSpotKind.Entry
  };
  const abort = new AbortController();
  const first = manager.routeRequestRawToSpot(
    address,
    zlink.Message.from(Buffer.from('first')),
    1000,
    abort.signal
  );
  const second = manager.routeRequestRawToSpot(
    address,
    zlink.Message.from(Buffer.from('second')),
    1000
  );

  await waitUntil(() => calls.length === 2);
  abort.abort();
  await assert.rejects(first, /aborted/i);
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(calls, ['first', 'second']);

  let lateReplyClosed = 0;
  const lateReply = {
    close() {
      lateReplyClosed++;
    }
  };
  releases.shift()([lateReply]);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(lateReplyClosed, 1);
  releases.shift()([zlink.Message.from(Buffer.from('second-reply'))]);
  const secondReply = await second;
  assert.equal(secondReply[0].data().toString(), 'second-reply');
  secondReply[0].close();
});

test('raw SPOT request timeout is delegated to the binding request promise', async () => {
  const calls = [];
  const releases = [];
  const fakeSpot = {
    requestToSpot: physicalRequest(function (_targetNodeRid, _targetSpot, request) {
      calls.push(request.data().toString());
      return new Promise((resolve) => releases.push(resolve));
    })
  };
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration({
      requestTimeoutMs: 20,
      routeChannels: [{ routerChannelId: 'room.route' }],
      spotNodes: { play: { router: { bind: 'inproc://play', routingId: 'play-node' } } }
    }),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer() }),
    fakeContext()
  );
  manager.setSpotNodes(
    new Map([
      [
        'play',
        {
          entrySpot() {
            return fakeSpot;
          }
        }
      ]
    ])
  );
  const address = {
    routerChannelId: 'room.route',
    targetNodeRid: 'session-node',
    spotId: 'session-node',
    spotKind: framework.ZLinkSpotKind.Entry
  };
  const first = manager.routeRequestRawToSpot(address, zlink.Message.from(Buffer.from('first')));
  const second = manager.routeRequestRawToSpot(
    address,
    zlink.Message.from(Buffer.from('second')),
    1000
  );

  await waitUntil(() => calls.length === 2);
  releases.shift()([zlink.Message.from(Buffer.from('first-reply'))]);
  releases.shift()([zlink.Message.from(Buffer.from('second-reply'))]);
  const replies = await Promise.all([first, second]);
  replies.flat().forEach((part) => part.close());
});

test('SpotNode router is not classified as packet route channel', () => {
  const registration = framework.createFrameworkRegistration({
    routeChannels: [{ routerChannelId: 'play-node' }],
    spotNodes: {
      'play-node': {
        router: { bind: 'inproc://play-node', routingId: 'play-node' }
      }
    }
  });
  const manager = new framework.ZLinkChannelRuntimeManager(
    registration,
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer() }),
    fakeContext()
  );
  manager.setSpotNodes(
    new Map([
      [
        'play-node',
        {
          entrySpot() {
            return { routingId: 'play-node' };
          }
        }
      ]
    ])
  );

  assert.equal(manager.canRouteChannel('play-node'), true);
  assert.equal(manager.canRoutePacketChannel('play-node'), false);
});

test('route raw SPOT request awaits the binding request once', async () => {
  let attempts = 0;
  const fakeSpot = {
    requestToSpot: physicalRequest(async function () {
      attempts += 1;
      return [zlink.Message.from(Buffer.from('ready-reply'))];
    })
  };
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration({
      requestTimeoutMs: 1000,
      routeChannels: [{ routerChannelId: 'room.route' }],
      spotNodes: {
        play: {
          router: { bind: 'inproc://play', routingId: 'play-node' }
        }
      }
    }),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer() }),
    fakeContext()
  );
  manager.setSpotNodes(
    new Map([
      [
        'play',
        {
          entrySpot() {
            return fakeSpot;
          }
        }
      ]
    ])
  );

  const reply = await manager.routeRequestRawToSpot(
    {
      routerChannelId: 'room.route',
      targetNodeRid: 'session-node',
      spotId: 'session-node',
      spotKind: framework.ZLinkSpotKind.Entry
    },
    zlink.Message.from(Buffer.from('request')),
    1000
  );

  assert.equal(attempts, 1);
  assert.equal(reply[0].data().toString(), 'ready-reply');
  reply[0].close();
});

test('route raw SPOT request from a user spot awaits the binding request once', async () => {
  let attempts = 0;
  const sourceSpot = {
    requestToSpot: physicalRequest(async function () {
      attempts += 1;
      return [zlink.Message.from(Buffer.from('replacement-ready'))];
    })
  };
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration({ requestTimeoutMs: 1000 }),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer() }),
    fakeContext()
  );

  const reply = await manager.routeRequestRawFromSpotToSpot(
    sourceSpot,
    {
      routerChannelId: 'room.route',
      targetNodeRid: 'replacement-node',
      spotId: 'replacement-room',
      spotKind: framework.ZLinkSpotKind.User
    },
    zlink.Message.from(Buffer.from('request')),
    1000
  );

  assert.equal(attempts, 1);
  assert.equal(reply[0].data().toString(), 'replacement-ready');
  reply[0].close();
});

test('route raw SPOT request aborts its wait without resubmitting', async () => {
  let attempts = 0;
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration({
      requestTimeoutMs: 1000,
      routeChannels: [{ routerChannelId: 'room.route' }],
      spotNodes: {
        play: { router: { bind: 'inproc://play', routingId: 'play-node' } }
      }
    }),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer() }),
    fakeContext()
  );
  manager.setSpotNodes(
    new Map([
      [
        'play',
        {
          entrySpot() {
            return {
              requestToSpot: physicalRequest(function () {
                attempts += 1;
                return new Promise(() => undefined);
              })
            };
          }
        }
      ]
    ])
  );
  const abort = new AbortController();
  const request = zlink.Message.from(Buffer.from('request'));
  const pending = manager.routeRequestRawToSpot(
    {
      routerChannelId: 'room.route',
      targetNodeRid: 'session-node',
      spotId: 'session-node',
      spotKind: framework.ZLinkSpotKind.Entry
    },
    request,
    1000,
    abort.signal
  );

  await waitUntil(() => attempts > 0);
  abort.abort();
  await assert.rejects(pending, (error) => error === abort.signal.reason);
  const attemptsAtAbort = attempts;
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.equal(attempts, attemptsAtAbort);
  request.close();
});

test('source Spot raw request aborts after native submission and closes a late reply', async () => {
  let complete;
  const sourceSpot = {
    requestToSpot: physicalRequest(function () {
      return new Promise((resolve) => {
        complete = resolve;
      });
    })
  };
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration(),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer() }),
    fakeContext()
  );
  const abort = new AbortController();
  const request = zlink.Message.from(Buffer.from('request'));
  const pending = manager.routeRequestRawFromSpotToSpot(
    sourceSpot,
    {
      routerChannelId: 'room.route',
      targetNodeRid: 'play-node',
      spotId: 'room-1'
    },
    request,
    1000,
    abort.signal
  );

  abort.abort();
  await assert.rejects(pending, (error) => error === abort.signal.reason);
  let closeCount = 0;
  const lateReply = {
    close() {
      closeCount += 1;
    }
  };
  complete([lateReply]);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(closeCount, 1);
  request.close();
});

test('route channel request propagates binding route rejection', async () => {
  const router = fakeRouteRouter();
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration({
      routeChannels: [
        {
          routerChannelId: 'room.route',
          bind: 'inproc://session-route',
          routingId: 'session-node'
        }
      ]
    }),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer(), router }),
    fakeContext()
  );

  await assert.rejects(
    () =>
      manager.routeRequest(
        'room.route',
        'play-node',
        'EnsurePlayerActorReq',
        { actorId: 'player-1' },
        100
      ),
    /Route channel is not connected/
  );
  assert.equal(router.requestAttempts, 1);
});

for (const first of ['Framework visit', 'binding timeout']) {
  test(`route request deadline has one terminal when ${first} wins`, async (t) => {
    // Submit and completion §9 and §10.1: one deadline and one entry own timeout.
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 0 });
    try {
      t.mock.method(performance, 'now', () => Date.now());
      const {
        OperationRegistry
      } = require('../../packages/framework/dist/runtime/foundation/operation-registry');
      const {
        translateBindingResultError
      } = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-support');
      const originalFail = OperationRegistry.prototype.fail;
      let terminals = 0,
        registry;
      t.mock.method(OperationRegistry.prototype, 'fail', function (id, error) {
        const won = originalFail.call(this, id, error);
        if (won) terminals++;
        return won;
      });
      const register = OperationRegistry.prototype.register;
      t.mock.method(OperationRegistry.prototype, 'register', function (...args) {
        registry = this;
        return register.apply(this, args);
      });
      let entered;
      const submitted = new Promise((resolve) => {
        entered = resolve;
      });
      let rejectBinding;
      const binding = new Promise((_, reject) => {
        rejectBinding = reject;
      });
      const router = fakeRouteRouter();
      router.request = function () {
        this.requestAttempts++;
        entered();
        return binding;
      };
      const manager = new framework.ZLinkChannelRuntimeManager(
        framework.createFrameworkRegistration({
          routeChannels: [
            {
              routerChannelId: 'room.route',
              bind: 'inproc://session-route',
              routingId: 'session-node'
            }
          ]
        }),
        fakeChannelAdapter({ dealer: fakeBackpressuredDealer(), router }),
        fakeContext()
      );
      const pending = manager.routeRequest(
        'room.route',
        'play-node',
        'EnsurePlayerActorReq',
        { actorId: 'player-1' },
        30
      );
      let observed = 0;
      const terminal = assert.rejects(pending, (error) => {
        observed++;
        return error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded;
      });
      await submitted;
      const nativeTimeout = translateBindingResultError(
        new zlink.RequestError(zlink.RequestResult.TimedOut, 110)
      );
      if (first === 'Framework visit') {
        t.mock.timers.tick(30);
        await terminal;
        rejectBinding(nativeTimeout);
      } else {
        t.mock.timers.setTime(30);
        rejectBinding(nativeTimeout);
        await terminal;
        t.mock.timers.tick(0);
      }
      await Promise.resolve();
      assert.equal(router.requestAttempts, 1);
      assert.equal(registry.size, 0);
      assert.equal(terminals, 1);
      assert.equal(observed, 1);
    } finally {
      t.mock.timers.reset();
    }
  });
}

test('route channel with SPOT acceptance starts one route receive loop for shared router frames', async () => {
  const router = fakeRouteRouter();
  const taskNames = [];
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration({
      routeChannels: [
        {
          routerChannelId: 'room.route',
          bind: 'inproc://play-route',
          routingId: 'play-node'
        }
      ],
      spotNodes: {
        play: {
          router: { bind: 'inproc://play-spot', routingId: 'play-node' }
        }
      }
    }),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer(), router }),
    fakeContext()
  );
  const spotNode = {
    createRouteBridge() {
      return fakeSpotRouteBridge();
    },
    entrySpot() {
      return {
        requestToSpot: physicalRequest(function () {
          throw new Error('spot request not used');
        })
      };
    }
  };
  manager.setSpotNodes(new Map([['play', spotNode]]));

  manager.start({
    errorSink: { reportRuntimeTaskException() {} },
    run(name) {
      taskNames.push(name);
      return Promise.resolve();
    }
  });

  assert.deepEqual(taskNames, ['route:room.route']);
  await manager.dispose();
});

test('route bridge raw request awaits its binding Promise reply', async () => {
  const router = fakeRouteRouter();
  const bridge = {
    attachRouterChannel() {},
    request() {
      return {
        message() {
          return this;
        },
        timeout() {
          return this;
        },
        submit: physicalRequest(async function () {
          return [
            zlink.Message.from(
              Buffer.from(JSON.stringify({ ok: true, response: { value: 'reply' } }))
            )
          ];
        })
      };
    },
    handleRouterReceived() {
      return false;
    },
    async dispose() {}
  };
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration({
      routeChannels: [
        {
          routerChannelId: 'room.route',
          bind: 'inproc://play-route',
          routingId: 'play-node'
        }
      ],
      spotNodes: {
        play: {
          router: { bind: 'inproc://play-spot', routingId: 'play-node' }
        }
      }
    }),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer(), router }),
    fakeContext()
  );
  manager.setSpotNodes(
    new Map([
      [
        'play',
        {
          createRouteBridge() {
            return bridge;
          },
          entrySpot() {
            return {
              requestToSpot: physicalRequest(function () {
                throw new Error('spot request not used');
              })
            };
          }
        }
      ]
    ])
  );

  const stopLoop = new AbortController();
  manager.start({
    errorSink: { reportRuntimeTaskException() {} },
    run(_name, task) {
      void task(stopLoop.signal);
      return Promise.resolve();
    }
  });

  const request = manager.routeRequestRawToSpot(
    {
      routerChannelId: 'room.route',
      targetNodeRid: 'play-node',
      spotId: 'room-1'
    },
    zlink.Message.from(Buffer.from('request')),
    100
  );
  await new Promise((resolve) => setImmediate(resolve));
  const reply = await request;
  assert.deepEqual(JSON.parse(reply[0].data().toString()), {
    ok: true,
    response: { value: 'reply' }
  });
  reply[0].close();
  stopLoop.abort();
  await manager.dispose();
});

test('channel runtime disposal does not add a Framework request owner around the binding Promise', async () => {
  const bridge = {
    attachRouterChannel() {},
    request() {
      return {
        message() {
          return this;
        },
        timeout() {
          return this;
        },
        submit() {
          return new Promise(() => undefined);
        }
      };
    },
    handleRouterReceived() {
      return false;
    },
    async dispose() {}
  };
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration({
      routeChannels: [{ routerChannelId: 'room.route' }],
      spotNodes: { play: { router: { bind: 'inproc://play', routingId: 'play-node' } } }
    }),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer(), router: fakeRouteRouter() }),
    fakeContext()
  );
  manager.setSpotNodes(
    new Map([
      [
        'play',
        {
          createRouteBridge() {
            return bridge;
          },
          entrySpot() {
            return {
              requestToSpot: physicalRequest(function () {
                return false;
              })
            };
          }
        }
      ]
    ])
  );
  manager.start({
    errorSink: { reportRuntimeTaskException() {} },
    run() {
      return Promise.resolve();
    }
  });
  const request = zlink.Message.from(Buffer.from('request'));
  const pending = manager.routeRequestRawToSpot(
    {
      routerChannelId: 'room.route',
      targetNodeRid: 'play-node',
      spotId: 'room-1'
    },
    request,
    undefined
  );

  await new Promise((resolve) => setImmediate(resolve));
  await manager.dispose();
  void pending.catch(() => undefined);
  request.close();
});

test('route bridge sends await each binding Promise directly', async () => {
  const router = fakeRouteRouter();
  const submittedTargets = [];
  const bridge = {
    attachRouterChannel() {},
    send(_channelName, targetNodeRid) {
      return {
        message() {
          return this;
        },
        flags() {
          return this;
        },
        async submit() {
          submittedTargets.push(String(targetNodeRid));
        }
      };
    },
    request() {
      throw new Error('request not used');
    },
    handleRouterReceived() {
      return false;
    },
    async dispose() {}
  };
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration({
      routeChannels: [
        {
          routerChannelId: 'room.route',
          bind: 'inproc://play-route',
          routingId: 'play-node'
        }
      ],
      spotNodes: {
        play: {
          router: { bind: 'inproc://play-spot', routingId: 'play-node' }
        }
      }
    }),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer(), router }),
    fakeContext()
  );
  manager.setSpotNodes(
    new Map([
      [
        'play',
        {
          createRouteBridge() {
            return bridge;
          },
          entrySpot() {
            return {
              requestToSpot: physicalRequest(function () {
                throw new Error('spot request not used');
              })
            };
          }
        }
      ]
    ])
  );

  manager.start({
    errorSink: { reportRuntimeTaskException() {} },
    run() {
      return Promise.resolve();
    }
  });

  const first = manager.routeSendToSpot(
    {
      routerChannelId: 'room.route',
      targetNodeRid: 'session-node-a',
      spotId: 'session-node-a'
    },
    'Notify',
    { value: 1 }
  );
  const second = manager.routeSendToSpot(
    {
      routerChannelId: 'room.route',
      targetNodeRid: 'session-node-b',
      spotId: 'session-node-b'
    },
    'Notify',
    { value: 2 }
  );

  await Promise.all([first, second]);

  assert.deepEqual(submittedTargets, ['session-node-a', 'session-node-b']);
  await manager.dispose();
});

test('route raw SPOT request uses route bridge before SpotNode router fallback', async () => {
  const router = fakeRouteRouter();
  const bridgeCalls = [];
  let spotNodeRouterUsed = false;
  const bridge = {
    attachRouterChannel(channelName, socket, options) {
      bridgeCalls.push({ kind: 'attach', channelName, socket, options });
    },
    request(channelName, targetNodeRid, spotId) {
      const call = { kind: 'request', channelName, targetNodeRid, spotId };
      bridgeCalls.push(call);
      return {
        message(message) {
          call.message = message.data().toString();
          return this;
        },
        timeout(timeoutMs) {
          call.timeoutMs = timeoutMs;
          return this;
        },
        submit: physicalRequest(async function () {
          call.submitted = true;
          return [zlink.Message.from(Buffer.from('bridge-reply'))];
        })
      };
    },
    handleRouterReceived() {
      return false;
    },
    async dispose() {}
  };
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration({
      routeChannels: [
        {
          routerChannelId: 'room.route',
          bind: 'inproc://play-route',
          routingId: 'play-node'
        }
      ],
      spotNodes: {
        play: {
          router: { bind: 'inproc://play-spot', routingId: 'play-node' }
        }
      }
    }),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer(), router }),
    fakeContext()
  );
  const spotNode = {
    routingId: 'play-node',
    createRouteBridge() {
      return bridge;
    },
    entrySpot() {
      return {
        requestToSpot: physicalRequest(function () {
          spotNodeRouterUsed = true;
          throw new Error('SpotNode router fallback must not be used when bridge is available');
        })
      };
    }
  };
  manager.setSpotNodes(new Map([['play', spotNode]]));

  manager.start({
    errorSink: { reportRuntimeTaskException() {} },
    run() {
      return Promise.resolve();
    }
  });
  const reply = await manager.routeRequestRawToSpot(
    {
      routerChannelId: 'room.route',
      targetNodeRid: 'session-node',
      spotId: 'session-node',
      spotKind: framework.ZLinkSpotKind.Entry
    },
    zlink.Message.from(Buffer.from('bridge-request')),
    700
  );

  assert.equal(spotNodeRouterUsed, false);
  assert.equal(router.requestAttempts, 0);
  assert.equal(reply[0].data().toString(), 'bridge-reply');
  reply[0].close();
  assert.equal(bridgeCalls[0].kind, 'attach');
  assert.equal(bridgeCalls[0].channelName, 'room.route');
  assert.deepEqual(bridgeCalls[1], {
    kind: 'request',
    channelName: 'room.route',
    targetNodeRid: 'session-node',
    spotId: 'session-node',
    message: 'bridge-request',
    timeoutMs: 700,
    submitted: true
  });
  await manager.dispose();
});

test('route raw SPOT request prefers the named Spot mesh when route and Spot mesh names match', async () => {
  let spotRequests = 0;
  const manager = new framework.ZLinkChannelRuntimeManager(
    framework.createFrameworkRegistration({
      routeChannels: [
        {
          routerChannelId: 'delivery-couriers',
          bind: 'inproc://courier-route',
          routingId: 'courier-node-1'
        }
      ],
      spotNodes: {
        'delivery-couriers': {
          router: { bind: 'inproc://courier-spot', routingId: 'courier-node-1' }
        }
      }
    }),
    fakeChannelAdapter({ dealer: fakeBackpressuredDealer(), router: fakeRouteRouter() }),
    fakeContext()
  );
  manager.setSpotNodes(
    new Map([
      [
        'delivery-couriers',
        {
          routingId: 'courier-node-1',
          createRouteBridge() {
            return {
              ...fakeSpotRouteBridge(),
              request() {
                throw new Error(
                  'same-name actor/session traffic must not use the external route bridge'
                );
              }
            };
          },
          entrySpot() {
            return {
              requestToSpot: physicalRequest(async function () {
                spotRequests += 1;
                return [zlink.Message.from(Buffer.from('spot-reply'))];
              })
            };
          }
        }
      ]
    ])
  );
  manager.start({
    errorSink: { reportRuntimeTaskException() {} },
    run() {
      return Promise.resolve();
    }
  });

  const request = zlink.Message.from(Buffer.from('spot-request'));
  const reply = await manager.routeRequestRawToSpot(
    {
      routerChannelId: 'delivery-couriers',
      targetNodeRid: 'courier-session',
      spotId: 'courier-session',
      spotKind: framework.ZLinkSpotKind.Entry
    },
    request,
    700
  );

  assert.equal(spotRequests, 1);
  assert.equal(reply[0].data().toString(), 'spot-reply');
  reply[0].close();
  request.close();
  await manager.dispose();
});

test('ZLinkModule channel client uses runtime host channel transport after bootstrap', async () => {
  const bindEndpoint = 'tcp://127.0.0.1:0';
  const serverRegistration = framework.createFrameworkRegistration({
    channels: {
      api: {
        server: { bind: bindEndpoint, routingId: 'nestjs-transport-server' },
        requestHandlers: [
          {
            packetName: 'Ping',
            handler: {
              handle(payload, context) {
                assert.equal(context.channelName, 'api');
                assert.equal(context.packetName, 'Ping');
                assert.deepEqual(payload, { value: 'ping' });
                return { value: 'pong' };
              }
            }
          }
        ]
      }
    }
  });
  const serverRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: serverRegistration
  });
  await serverRuntime.start();
  const endpoint = serverRuntime.getListenerStatus('clientServer', 'api').endpoint;
  const builder = nestjs.zlinkFramework();
  builder.addClientServerChannel('api').client().connect(endpoint);
  const module = nestjs.ZLinkModule.forRoot(builder.build());
  const container = await resolveModuleProviders(module, [
    nestjs.ZLINK_FRAMEWORK_RUNTIME,
    nestjs.ZLINK_CHANNEL_CLIENT
  ]);
  const runtime = container.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
  const client = container.get(nestjs.ZLINK_CHANNEL_CLIENT);

  try {
    await runtime.start();
    await waitForClientServerTargets(runtime.clientServerRuntime, 'api', 1);

    const reply = await client
      .requestToChannel('api', typedPacket('Ping', { value: 'ping' }))
      .timeout(1000)
      .submit();
    assert.deepEqual(reply, { value: 'pong' });
  } finally {
    await runtime.stop();
    await serverRuntime.stop();
  }
});

test('CH-001 ZLinkFrameworkRuntimeHost dispatches client-server channel request handlers', async () => {
  let endpoint = 'tcp://127.0.0.1:0';
  const calls = [];
  const serverRegistration = framework.createFrameworkRegistration({
    channels: {
      play: {
        server: { bind: endpoint },
        requestHandlers: [
          {
            packetName: 'CreateGame',
            handler: {
              handle(payload, context) {
                assert.equal(context.channelName, 'play');
                assert.equal(context.packetName, 'CreateGame');
                const reply = { created: payload.gameName };
                calls.push(reply);
                return reply;
              }
            }
          }
        ]
      }
    }
  });
  const serverRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: serverRegistration
  });
  await serverRuntime.start();
  endpoint = serverRuntime.getListenerStatus('clientServer', 'play').endpoint;
  const clientRegistration = framework.createFrameworkRegistration({
    channels: {
      play: { client: { manualConnections: [endpoint] } }
    }
  });
  const clientRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: clientRegistration
  });

  try {
    await clientRuntime.start();
    const client = new framework.DefaultZLinkChannelClient(
      clientRegistration,
      clientRuntime.channelTransport
    );
    await waitForClientServerTargets(clientRuntime.clientServerRuntime, 'play', 1);
    const reply = await client
      .requestToChannel('play', typedPacket('CreateGame', { gameName: 'sample' }))
      .timeout(1000)
      .submit();

    assert.deepEqual(calls, [{ created: 'sample' }]);
    assert.deepEqual(reply, { created: 'sample' });
  } finally {
    await clientRuntime.stop();
    await serverRuntime.stop();
  }
});

test('ZLinkFrameworkRuntimeHost waits for in-flight channel dispatch before closing router', async () => {
  const calls = [];
  let releaseHandler;
  const handlerStarted = new Promise((resolve) => {
    releaseHandler = resolve;
  });
  let handlerCanFinish;
  const handlerRelease = new Promise((resolve) => {
    handlerCanFinish = resolve;
  });
  const router = fakeRuntimeRouter(calls, {
    parts: encodeClientServerEnvelope(
      {
        kind: 1,
        channelName: 'api',
        messageName: 'SlowReq',
        contentType: 'application/json',
        correlationId: 'slow-1',
        deadline: null,
        topic: null,
        errorCode: null,
        errorMessage: null
      },
      { value: 'wait' }
    ).map(fakeMessagePart),
    routingId: 'client-node',
    replyToken: {},
    close() {
      calls.push('received:close');
      this.parts.forEach((part) => part.close());
    }
  });
  const runtime = new framework.ZLinkFrameworkRuntimeHost(
    {
      registration: framework.createFrameworkRegistration({
        channels: {
          api: {
            server: { bind: 'inproc://slow-api' },
            requestHandlers: [
              {
                packetName: 'SlowReq',
                handler: {
                  async handle(payload) {
                    calls.push(`handler:start:${payload.value}`);
                    releaseHandler();
                    await handlerRelease;
                    calls.push('handler:finish');
                    return { ok: true };
                  }
                }
              }
            ]
          }
        }
      })
    },
    {
      backendAdapterFactory: fakeRuntimeBackendAdapterFactory(calls, router)
    }
  );

  await runtime.start();
  await handlerStarted;
  const stop = runtime.stop();
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(calls.includes('router:dispose'), false);
  handlerCanFinish();
  await stop;
  assert.deepEqual(
    calls.filter((call) => call === 'router:reply' || call === 'router:dispose'),
    ['router:reply', 'router:dispose']
  );
});

test('ZLinkFrameworkRuntimeHost applies server socket maxMessageSize', async () => {
  const calls = [];
  const router = fakeRuntimeRouter(calls);
  const runtime = new framework.ZLinkFrameworkRuntimeHost(
    {
      registration: framework.createFrameworkRegistration({
        channels: {
          api: {
            server: {
              bind: 'inproc://max-message-size-api',
              maxMessageSize: 2048
            },
            requestHandlers: [
              {
                packetName: 'Ping',
                handler: {
                  handle() {
                    return { ok: true };
                  }
                }
              }
            ]
          }
        }
      })
    },
    {
      backendAdapterFactory: fakeRuntimeBackendAdapterFactory(calls, router)
    }
  );

  try {
    await runtime.start();
    assert.equal(router.maxMessageSize, 2048);
  } finally {
    await runtime.stop();
  }
});

test('CH-006 ZLinkFrameworkRuntimeHost dispatches client-server send handlers', async () => {
  const channelName = 'play-send';
  let endpoint = 'tcp://127.0.0.1:0';
  const calls = [];
  const serverRegistration = framework.createFrameworkRegistration({
    channels: {
      [channelName]: {
        server: { bind: endpoint },
        sendHandlers: [
          {
            packetName: 'RecordCommand',
            handler: {
              handle(payload, context) {
                assert.equal(context.channelName, channelName);
                assert.equal(context.packetName, 'RecordCommand');
                calls.push(payload.gameName);
              }
            }
          }
        ]
      }
    }
  });
  const serverRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: serverRegistration
  });
  await serverRuntime.start();
  endpoint = serverRuntime.getListenerStatus('clientServer', channelName).endpoint;
  const clientRegistration = framework.createFrameworkRegistration({
    channels: {
      [channelName]: { client: { manualConnections: [endpoint] } }
    }
  });
  const clientRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: clientRegistration
  });

  try {
    await clientRuntime.start();
    const client = new framework.DefaultZLinkChannelClient(
      clientRegistration,
      clientRuntime.channelTransport
    );
    await waitForClientServerTargets(clientRuntime.clientServerRuntime, channelName, 1);
    await client
      .sendToChannel(channelName, typedPacket('RecordCommand', { gameName: 'sample' }))
      .submit();

    await waitFor(() => calls.length === 1, 'CH-006 channel send handler evidence');
    assert.deepEqual(calls, ['sample']);
  } finally {
    await clientRuntime.stop();
    await serverRuntime.stop();
  }
});

test('DERR-001 ZLinkFrameworkRuntimeHost replies error and reports provider record for missing channel request handler', async () => {
  let endpoint = 'tcp://127.0.0.1:0';
  await telemetry.observed();
  telemetry.reset();
  const dispatchEvents = telemetry.records;
  const serverRegistration = framework.createFrameworkRegistration({
    dispatch: dispatchOptions(),
    channels: {
      play: {
        server: { bind: endpoint },
        requestHandlers: [
          {
            packetName: 'KnownReq',
            handler: {
              handle(payload, context) {
                assert.equal(context.channelName, 'play');
                assert.equal(context.packetName, 'KnownReq');
                return { value: `known:${payload.value}` };
              }
            }
          }
        ]
      }
    }
  });
  const serverRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: serverRegistration
  });
  await serverRuntime.start();
  endpoint = serverRuntime.getListenerStatus('clientServer', 'play').endpoint;
  const clientRegistration = framework.createFrameworkRegistration({
    channels: {
      play: { client: { manualConnections: [endpoint] } }
    }
  });
  const clientRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: clientRegistration
  });

  try {
    await clientRuntime.start();
    const client = new framework.DefaultZLinkChannelClient(
      clientRegistration,
      clientRuntime.channelTransport
    );

    await waitForClientServerTargets(clientRuntime.clientServerRuntime, 'play', 1);
    const knownBefore = await client
      .requestToChannel('play', typedPacket('KnownReq', { value: 'before' }))
      .timeout(1000)
      .submit();
    assert.deepEqual(knownBefore, { value: 'known:before' });

    await assert.rejects(
      () =>
        client
          .requestToChannel('play', typedPacket('UnknownReq', { value: 'missing' }))
          .timeout(1000)
          .submit(),
      /No channel request handler is registered for 'play:UnknownReq'/
    );

    await telemetry.observed();
    await waitUntil(() => dispatchEvents.length === 1, 1000);
    assert.equal(dispatchEvents[0].surface, 'channel');
    assert.equal(dispatchEvents[0].messageKind, 'request');
    assert.equal(dispatchEvents[0].outcome, 'failed');
    assert.equal(dispatchEvents[0].reason, 'no_handler');
    assert.equal(dispatchEvents[0].action, 'reply_error');
    assert.equal(dispatchEvents[0].packetName, 'UnknownReq');
    assert.equal(dispatchEvents[0].channelName, 'play');

    const knownAfter = await client
      .requestToChannel('play', typedPacket('KnownReq', { value: 'after' }))
      .timeout(1000)
      .submit();
    assert.deepEqual(knownAfter, { value: 'known:after' });
  } finally {
    await clientRuntime.stop();
    await serverRuntime.stop();
  }
});

test('DERR-002 ZLinkFrameworkRuntimeHost reports provider record for missing channel send handler', async (t) => {
  const channelName = 'play-missing-send';
  let endpoint = 'tcp://127.0.0.1:0';
  await telemetry.observed();
  telemetry.reset();
  const dispatchEvents = telemetry.records;
  const serverRegistration = framework.createFrameworkRegistration({
    dispatch: dispatchOptions(),
    channels: {
      [channelName]: {
        server: { bind: endpoint },
        requestHandlers: [
          {
            packetName: 'KnownReq',
            handler: {
              handle(payload, context) {
                assert.equal(context.channelName, channelName);
                assert.equal(context.packetName, 'KnownReq');
                return { value: `known:${payload.value}` };
              }
            }
          }
        ]
      }
    }
  });
  const serverRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: serverRegistration
  });
  await serverRuntime.start();
  endpoint = serverRuntime.getListenerStatus('clientServer', channelName).endpoint;
  const clientRegistration = framework.createFrameworkRegistration({
    channels: {
      [channelName]: { client: { manualConnections: [endpoint] } }
    }
  });
  const clientRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: clientRegistration
  });
  const runtimeFailures = [];

  try {
    serverRuntime.errorSink.onRuntimeTaskException((failure) =>
      runtimeFailures.push({ host: 'server', ...failure })
    );
    await clientRuntime.start();
    clientRuntime.errorSink.onRuntimeTaskException((failure) =>
      runtimeFailures.push({ host: 'client', ...failure })
    );
    const client = new framework.DefaultZLinkChannelClient(
      clientRegistration,
      clientRuntime.channelTransport
    );

    await waitForClientServerTargets(clientRuntime.clientServerRuntime, channelName, 1);
    const knownBefore = await client
      .requestToChannel(channelName, typedPacket('KnownReq', { value: 'before-send-error' }))
      .timeout(1000)
      .submit();
    assert.deepEqual(knownBefore, { value: 'known:before-send-error' });

    client
      .sendToChannel(channelName, typedPacket('UnknownCommand', { value: 'missing-send' }))
      .submit();

    await telemetry.observed();
    await waitUntil(() => dispatchEvents.length === 1, 1000);
    assert.equal(dispatchEvents[0].surface, 'channel');
    assert.equal(dispatchEvents[0].messageKind, 'send');
    assert.equal(dispatchEvents[0].outcome, 'failed');
    assert.equal(dispatchEvents[0].reason, 'no_handler');
    assert.equal(dispatchEvents[0].action, 'drop');
    assert.equal(dispatchEvents[0].packetName, 'UnknownCommand');
    assert.equal(dispatchEvents[0].channelName, channelName);

    const knownAfter = await client
      .requestToChannel(channelName, typedPacket('KnownReq', { value: 'after-send-error' }))
      .timeout(1000)
      .submit();
    assert.deepEqual(knownAfter, { value: 'known:after-send-error' });
  } catch (error) {
    // Admission failures reach the task error sink before a channel dispatch exists.
    // Preserve those causes and the existing flow records without retrying the operation.
    await telemetry.observed();
    t.diagnostic(inspect({ runtimeFailures, flow: telemetry.records }, { depth: 6 }));
    throw error;
  } finally {
    await clientRuntime.stop();
    await serverRuntime.stop();
  }
});

test('REG-003 ZLinkFrameworkRuntimeHost dispatches manual channel handlers and reports missing packets', async () => {
  const bindEndpoint = 'tcp://127.0.0.1:0';
  await telemetry.observed();
  telemetry.reset();
  const dispatchEvents = telemetry.records;
  const sendCalls = [];
  const publishCalls = [];
  const serverRegistration = framework.createFrameworkRegistration({
    dispatch: dispatchOptions(),
    channels: {
      'manual-reg': {
        server: { bind: bindEndpoint },
        requestHandlers: [
          {
            packetName: 'ManualRegisteredReq',
            handler: {
              handle(payload, context) {
                assert.equal(context.channelName, 'manual-reg');
                assert.equal(context.packetName, 'ManualRegisteredReq');
                return { value: `manual:${payload.value}` };
              }
            }
          }
        ],
        sendHandlers: [
          {
            packetName: 'ManualRegisteredCommand',
            handler: {
              handle(payload, context) {
                sendCalls.push({
                  payload,
                  channelName: context.channelName,
                  packetName: context.packetName
                });
              }
            }
          }
        ]
      }
    }
  });
  const serverRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: serverRegistration
  });
  await serverRuntime.start();
  const endpoint = serverRuntime.getListenerStatus('clientServer', 'manual-reg').endpoint;
  const clientRegistration = framework.createFrameworkRegistration({
    channels: {
      'manual-reg': { client: { manualConnections: [endpoint] } }
    }
  });
  const publisherRegistration = framework.createFrameworkRegistration({
    channels: {
      'manual-events': { publisher: { bind: bindEndpoint } }
    }
  });
  const publisherRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: publisherRegistration
  });
  await publisherRuntime.start();
  const fanoutEndpoint = publisherRuntime.getListenerStatus('fanout', 'manual-events').endpoint;
  const subscriberRegistration = framework.createFrameworkRegistration({
    dispatch: dispatchOptions(),
    channels: {
      'manual-events': {
        subscriber: { manualConnections: [fanoutEndpoint] },
        publishHandlers: [
          {
            packetName: 'ManualRegisteredEvent',
            handler: {
              handle(payload, context) {
                publishCalls.push({
                  payload,
                  channelName: context.channelName,
                  packetName: context.packetName,
                  topic: context.topic
                });
              }
            }
          }
        ]
      }
    }
  });
  const clientRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: clientRegistration
  });
  const subscriberRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: subscriberRegistration
  });

  try {
    await clientRuntime.start();
    await subscriberRuntime.start();
    const client = new framework.DefaultZLinkChannelClient(
      clientRegistration,
      clientRuntime.channelTransport
    );
    const fanout = new framework.DefaultZLinkFanoutClient(
      publisherRegistration,
      publisherRuntime.channelTransport
    );

    await waitForClientServerTargets(clientRuntime.clientServerRuntime, 'manual-reg', 1);
    const reply = await client
      .requestToChannel('manual-reg', typedPacket('ManualRegisteredReq', { value: 'registered' }))
      .timeout(1000)
      .submit();
    assert.deepEqual(reply, { value: 'manual:registered' });

    await client
      .sendToChannel('manual-reg', typedPacket('ManualRegisteredCommand', { value: 'command' }))
      .submit();
    await waitFor(() => sendCalls.length === 1, 'REG-003 manual send handler');
    assert.deepEqual(sendCalls, [
      {
        payload: { value: 'command' },
        channelName: 'manual-reg',
        packetName: 'ManualRegisteredCommand'
      }
    ]);

    await publishUntilHandled(
      fanout,
      'manual-events',
      'manual',
      'ManualRegisteredEvent',
      { value: 'published' },
      () => publishCalls.length > 0
    );
    // publishUntilHandled repeats the publish until a subscriber is joined, so
    // more than one copy can be handled before the check; each must be the same.
    for (const call of publishCalls) {
      assert.deepEqual(call, {
        payload: { value: 'published' },
        channelName: 'manual-events',
        packetName: 'ManualRegisteredEvent',
        topic: 'ManualRegisteredEvent'
      });
    }

    await assert.rejects(
      () =>
        client
          .requestToChannel('manual-reg', typedPacket('ManualMissingReq', { value: 'missing' }))
          .timeout(1000)
          .submit(),
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind === framework.ZLinkFrameworkErrorKind.NotFound &&
        /No channel request handler is registered for 'manual-reg:ManualMissingReq'/.test(
          error.message
        )
    );

    await client
      .sendToChannel(
        'manual-reg',
        typedPacket('ManualMissingCommand', { value: 'missing-command' })
      )
      .submit();

    await telemetry.observed();
    await publishUntilHandled(
      fanout,
      'manual-events',
      'manual',
      'ManualMissingEvent',
      { value: 'missing-event' },
      () =>
        hasDispatchEvent(
          dispatchEvents,
          'send',
          'no_handler',
          'drop',
          'ManualMissingEvent',
          'manual-events',
          'classic_fanout'
        )
    );

    await waitUntil(
      () =>
        hasDispatchEvent(
          dispatchEvents,
          'request',
          'no_handler',
          'reply_error',
          'ManualMissingReq',
          'manual-reg'
        ) &&
        hasDispatchEvent(
          dispatchEvents,
          'send',
          'no_handler',
          'drop',
          'ManualMissingCommand',
          'manual-reg'
        ) &&
        hasDispatchEvent(
          dispatchEvents,
          'send',
          'no_handler',
          'drop',
          'ManualMissingEvent',
          'manual-events',
          'classic_fanout'
        ),
      1000
    );
  } finally {
    await subscriberRuntime.stop();
    await publisherRuntime.stop();
    await clientRuntime.stop();
    await serverRuntime.stop();
  }
});

test('DERR-007 ZLinkFrameworkRuntimeHost replies error and reports provider record for handler exception', async () => {
  let endpoint = 'tcp://127.0.0.1:0';
  await telemetry.observed();
  telemetry.reset();
  const dispatchEvents = telemetry.records;
  const serverRegistration = framework.createFrameworkRegistration({
    dispatch: dispatchOptions(),
    channels: {
      play: {
        server: { bind: endpoint },
        requestHandlers: [
          {
            packetName: 'KnownReq',
            handler: {
              handle(payload, context) {
                assert.equal(context.channelName, 'play');
                assert.equal(context.packetName, 'KnownReq');
                return { value: `known:${payload.value}` };
              }
            }
          },
          {
            packetName: 'ThrowReq',
            handler: {
              handle() {
                throw new Error('DERR-007 handler exception');
              }
            }
          }
        ]
      }
    }
  });
  const serverRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: serverRegistration
  });
  await serverRuntime.start();
  endpoint = serverRuntime.getListenerStatus('clientServer', 'play').endpoint;
  const clientRegistration = framework.createFrameworkRegistration({
    channels: {
      play: { client: { manualConnections: [endpoint] } }
    }
  });
  const clientRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: clientRegistration
  });

  try {
    await clientRuntime.start();
    const client = new framework.DefaultZLinkChannelClient(
      clientRegistration,
      clientRuntime.channelTransport
    );

    await waitForClientServerTargets(clientRuntime.clientServerRuntime, 'play', 1);
    const knownBefore = await client
      .requestToChannel('play', typedPacket('KnownReq', { value: 'before-handler-error' }))
      .timeout(1000)
      .submit();
    assert.deepEqual(knownBefore, { value: 'known:before-handler-error' });

    await assert.rejects(
      () =>
        client
          .requestToChannel('play', typedPacket('ThrowReq', { value: 'boom' }))
          .timeout(1000)
          .submit(),
      (error) =>
        error.kind === framework.ZLinkFrameworkErrorKind.InternalFailure &&
        error.message === 'The request failed.' &&
        !error.message.includes('DERR-007 handler exception')
    );

    await telemetry.observed();
    await waitUntil(() => dispatchEvents.length === 1, 1000);
    assert.equal(dispatchEvents[0].surface, 'channel');
    assert.equal(dispatchEvents[0].messageKind, 'request');
    assert.equal(dispatchEvents[0].outcome, 'failed');
    assert.equal(dispatchEvents[0].reason, 'handler_exception');
    assert.equal(dispatchEvents[0].action, 'reply_error');
    assert.equal(dispatchEvents[0].packetName, 'ThrowReq');
    assert.equal(dispatchEvents[0].channelName, 'play');
    assert.equal(dispatchEvents[0].errorType, 'Error');
    assert.equal(dispatchEvents[0].errorMessage, 'DERR-007 handler exception');

    const knownAfter = await client
      .requestToChannel('play', typedPacket('KnownReq', { value: 'after-handler-error' }))
      .timeout(1000)
      .submit();
    assert.deepEqual(knownAfter, { value: 'known:after-handler-error' });
  } finally {
    await clientRuntime.stop();
    await serverRuntime.stop();
  }
});

test('CH-002 manual endpoint round-robin distributes requests across three servers', async () => {
  const servers = [
    createRoundRobinServer('tcp://127.0.0.1:0', 'server-a'),
    createRoundRobinServer('tcp://127.0.0.1:0', 'server-b'),
    createRoundRobinServer('tcp://127.0.0.1:0', 'server-c')
  ];
  for (const server of servers) await server.runtime.start();
  const endpoints = servers.map(
    (server) => server.runtime.getListenerStatus('clientServer', 'round-robin').endpoint
  );
  const clientRegistration = framework.createFrameworkRegistration({
    channels: {
      'round-robin': { client: { manualConnections: endpoints } }
    }
  });
  const clientRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: clientRegistration
  });

  try {
    await clientRuntime.start();
    const client = new framework.DefaultZLinkChannelClient(
      clientRegistration,
      clientRuntime.channelTransport
    );
    await waitForClientServerTargets(clientRuntime.clientServerRuntime, 'round-robin', 3);
    const seenServers = new Set();
    for (let i = 0; i < 30 && seenServers.size < 3; i++) {
      const reply = await client
        .requestToChannel(
          'round-robin',
          typedPacket('RoundRobinProbe', { requestId: `warmup-${i}` })
        )
        .timeout(1000)
        .submit();
      seenServers.add(reply.serverId);
    }
    assert.deepEqual([...seenServers].sort(), ['server-a', 'server-b', 'server-c']);

    const replies = [];
    for (let i = 0; i < 90; i++) {
      replies.push(
        await client
          .requestToChannel(
            'round-robin',
            typedPacket('RoundRobinProbe', { requestId: `verify-${i}` })
          )
          .timeout(1000)
          .submit()
      );
    }

    assertRoundRobinCounts(countBy(replies.map((reply) => reply.serverId)));
    assertRoundRobinCounts(
      Object.fromEntries(
        servers.map((server) => [
          server.serverId,
          server.evidence.filter((requestId) => requestId.startsWith('verify-')).length
        ])
      )
    );
  } finally {
    await clientRuntime.stop();
    for (const server of [...servers].reverse()) {
      await server.runtime.stop();
    }
  }
});

test('DSC-008 requestToChannel traffic survives location scale-out and scale-in', async () => {
  const locationProvider = createEmptyInMemoryLocationStoreForTesting();
  const locationQuery = new framework.ZLinkLocationStoreRepository(locationProvider);
  const providerA = createScaleoutProvider(locationProvider, 'tcp://127.0.0.1:0', 'provider-a');
  const providerB = createScaleoutProvider(locationProvider, 'tcp://127.0.0.1:0', 'provider-b');
  const providerC = createScaleoutProvider(locationProvider, 'tcp://127.0.0.1:0', 'provider-c');
  let providerAEndpoint;
  let providerBEndpoint;
  let providerCEndpoint;
  let clientAppA;
  let clientAppB;

  try {
    await providerA.runtime.start();
    const firstDescriptors = await waitForScaleoutPeers(
      locationQuery,
      (entries) => entries.length === 1
    );
    providerAEndpoint = firstDescriptors[0].endpoint;
    await waitForReadyEndpoints(locationQuery, [providerAEndpoint]);
    clientAppA = await createScaleoutClientApp(locationProvider);
    clientAppB = await createScaleoutClientApp(locationProvider);
    const clientA = clientAppA.get(nestjs.ZLINK_CHANNEL_CLIENT);
    const clientB = clientAppB.get(nestjs.ZLINK_CHANNEL_CLIENT);
    const clientRuntimeA = clientAppA.get(nestjs.ZLINK_CLIENT_SERVER_RUNTIME);
    const clientRuntimeB = clientAppB.get(nestjs.ZLINK_CLIENT_SERVER_RUNTIME);
    await waitForClientServerTargets(clientRuntimeA, 'scaleout-api', 1);
    await waitForClientServerTargets(clientRuntimeB, 'scaleout-api', 1);

    const first = await requestScaleoutProbe(clientA, 'node-warmup-a');
    assert.equal(first.providerId, 'provider-a');
    assert.equal(providerA.evidence.includes('node-warmup-a'), true);

    const singleProviderTraffic = await runScaleoutTrafficBatch(
      [clientA, clientB],
      'node-traffic-a',
      10
    );
    for (const providerId of singleProviderTraffic.observedProviders) {
      assert.equal(providerId, 'provider-a');
    }

    await providerB.runtime.start();
    const second = await waitForScaleoutPeers(locationQuery, (entries) => entries.length === 2);
    providerBEndpoint = second.find((entry) => entry.endpoint !== providerAEndpoint).endpoint;
    await waitForReadyEndpoints(locationQuery, [providerAEndpoint, providerBEndpoint]);
    await providerC.runtime.start();
    const third = await waitForScaleoutPeers(locationQuery, (entries) => entries.length === 3);
    providerCEndpoint = third.find(
      (entry) => entry.endpoint !== providerAEndpoint && entry.endpoint !== providerBEndpoint
    ).endpoint;
    await waitForReadyEndpoints(locationQuery, [
      providerAEndpoint,
      providerBEndpoint,
      providerCEndpoint
    ]);
    await waitForClientServerTargets(clientRuntimeA, 'scaleout-api', 3);
    await waitForClientServerTargets(clientRuntimeB, 'scaleout-api', 3);
    const scaleoutTraffic = await waitForScaleoutTrafficProviders(
      [clientA, clientB],
      'node-scaleout',
      ['provider-b', 'provider-c']
    );
    assertRequestIdsHandledOnce(
      scaleoutTraffic.completedRequestIds,
      providerA,
      providerB,
      providerC
    );

    await providerA.runtime.stop();
    await waitUntilEndpointIsNotReady(locationQuery, providerAEndpoint);
    await waitForClientServerTargets(clientRuntimeA, 'scaleout-api', 2);
    await waitForClientServerTargets(clientRuntimeB, 'scaleout-api', 2);

    const providerACountBeforeScaleIn = providerA.evidence.length;
    const scaleinTraffic = await runScaleoutTrafficBatch(
      [clientA, clientB],
      'node-scalein-traffic',
      10
    );
    assertRequestIdsHandledOnce(
      scaleinTraffic.completedRequestIds,
      providerA,
      providerB,
      providerC
    );
    for (const providerId of scaleinTraffic.observedProviders) {
      assert.notEqual(providerId, 'provider-a');
    }
    const scaleinRequestIds = [];
    const scaleinProviders = new Set();
    for (let i = 0; i < 10; i += 1) {
      const requestId = `node-scalein-${i}`;
      scaleinRequestIds.push(requestId);
      const client = i % 2 === 0 ? clientA : clientB;
      const reply = await requestScaleoutProbe(client, requestId);
      scaleinProviders.add(reply.providerId);
      assert.notEqual(reply.providerId, 'provider-a');
    }
    assert.equal(providerA.evidence.length, providerACountBeforeScaleIn);
    for (const providerId of scaleinProviders) {
      assert.equal(providerId === 'provider-b' || providerId === 'provider-c', true);
    }
    assertRequestIdsHandledOnce(scaleinRequestIds, providerA, providerB, providerC);
  } finally {
    await clientAppB?.close();
    await clientAppA?.close();
    await Promise.allSettled([
      providerC.runtime.stop(),
      providerB.runtime.stop(),
      providerA.runtime.stop()
    ]);
  }
});

test('DSC-009 same routing id different endpoint replaces located provider', async () => {
  const locationStore = new framework.ZLinkInMemoryLocationRepository();
  // Location rows only; no socket binds or connects these endpoints.
  const providerV1Endpoint = 'tcp://127.0.0.1:9431';
  const providerV2Endpoint = 'tcp://127.0.0.1:9432';
  const providerRid = 'api-a';

  const providerV1Lease = await locationStore.claimOwnerLease('provider-v1', 30000);
  assert.equal(providerV1Lease.kind, 'claimed');
  await locationStore.updateClientServer(
    scaleoutPeer(providerV1Lease.token, providerRid, providerV1Endpoint),
    framework.ZLinkLocationWriteIntent.NewClaim
  );
  await waitForSingleReadyEndpoint(locationStore, providerRid, providerV1Endpoint);

  await locationStore.removeAllByOwner(providerV1Lease.token);
  await locationStore.releaseOwnerLease(providerV1Lease.token);
  const providerV2Lease = await locationStore.claimOwnerLease('provider-v2', 30000);
  assert.equal(providerV2Lease.kind, 'claimed');
  await locationStore.updateClientServer(
    scaleoutPeer(providerV2Lease.token, providerRid, providerV2Endpoint),
    framework.ZLinkLocationWriteIntent.NewClaim
  );

  await waitForSingleReadyEndpoint(locationStore, providerRid, providerV2Endpoint);
});

test('ZLinkFrameworkRuntimeHost uses channel serializer registry for typed request replies', async () => {
  let endpoint = 'tcp://127.0.0.1:0';
  const contentType = 'application/x-test-codec';
  const calls = [];
  const serializer = {
    serialize(value) {
      return zlink.Message.from(Buffer.from(JSON.stringify({ wrapped: value })));
    },
    deserialize(message) {
      return JSON.parse(Buffer.from(message.data()).toString()).wrapped;
    }
  };
  const registrationOptions = {
    codecs: {
      serializers: [{ contentType, serializer }]
    }
  };
  const serverRegistration = framework.createFrameworkRegistration({
    ...registrationOptions,
    channels: {
      play: {
        server: { bind: endpoint },
        requestHandlers: [
          {
            packetName: 'CreateGame',
            handler: {
              handle(payload, context) {
                assert.equal(context.contentType, contentType);
                assert.equal(Buffer.isBuffer(payload), false);
                assert.deepEqual(payload, { gameName: 'sample' });
                const reply = { created: payload.gameName };
                calls.push(reply);
                return reply;
              }
            }
          }
        ]
      }
    }
  });
  const serverRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: serverRegistration
  });
  await serverRuntime.start();
  endpoint = serverRuntime.getListenerStatus('clientServer', 'play').endpoint;
  const clientRegistration = framework.createFrameworkRegistration({
    ...registrationOptions,
    channels: {
      play: { client: { manualConnections: [endpoint] } }
    }
  });
  const clientRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: clientRegistration
  });

  try {
    await clientRuntime.start();
    const client = new framework.DefaultZLinkChannelClient(
      clientRegistration,
      clientRuntime.channelTransport
    );
    await waitForClientServerTargets(clientRuntime.clientServerRuntime, 'play', 1);
    const reply = await client
      .requestToChannel('play', typedPacket('CreateGame', { gameName: 'sample' }))
      .timeout(1000)
      .submit();

    assert.deepEqual(calls, [{ created: 'sample' }]);
    assert.deepEqual(reply, { created: 'sample' });
  } finally {
    await clientRuntime.stop();
    await serverRuntime.stop();
  }
});

test('CDC-001 ZLinkFrameworkRuntimeHost JSON codec round-trips nested arrays and nullable fields', async () => {
  let endpoint = 'tcp://127.0.0.1:0';
  const request = {
    name: 'root',
    revision: 42,
    optionalLabel: null,
    tags: ['alpha', 'beta'],
    children: [
      { name: 'first', rank: 1 },
      { name: 'second', rank: 2 }
    ],
    nested: { name: 'nested', rank: 3 }
  };
  const serverRegistration = framework.createFrameworkRegistration({
    channels: {
      codec: {
        server: { bind: endpoint },
        requestHandlers: [
          {
            packetName: 'JsonCodecProbe',
            handler: {
              handle(payload, context) {
                assert.equal(context.channelName, 'codec');
                assert.equal(context.packetName, 'JsonCodecProbe');
                assert.deepEqual(payload, request);
                return payload;
              }
            }
          }
        ]
      }
    }
  });
  const serverRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: serverRegistration
  });
  await serverRuntime.start();
  endpoint = serverRuntime.getListenerStatus('clientServer', 'codec').endpoint;
  const clientRegistration = framework.createFrameworkRegistration({
    channels: {
      codec: { client: { manualConnections: [endpoint] } }
    }
  });
  const clientRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: clientRegistration
  });

  try {
    await clientRuntime.start();
    const client = new framework.DefaultZLinkChannelClient(
      clientRegistration,
      clientRuntime.channelTransport
    );
    await waitForClientServerTargets(clientRuntime.clientServerRuntime, 'codec', 1);
    const reply = await client
      .requestToChannel('codec', typedPacket('JsonCodecProbe', request))
      .timeout(1000)
      .submit();

    assert.deepEqual(reply, request);
    assert.equal(reply.optionalLabel, null);
    assert.deepEqual(reply.tags, ['alpha', 'beta']);
    assert.deepEqual(reply.nested, { name: 'nested', rank: 3 });
  } finally {
    await clientRuntime.stop();
    await serverRuntime.stop();
  }
});

test('ZLinkFrameworkRuntimeHost sends generated protobuf messages for channels without codec registration', async () => {
  const { root } = require('protobufjs').parse(`
    syntax = "proto3";
    package zlink.channel.test;
    message CreateGame { string gameName = 1; repeated string players = 2; }
  `);
  root.resolveAll();
  const CreateGame = root.lookupType('zlink.channel.test.CreateGame').ctor;
  // The packet name comes from the constructor name; reflection-built constructors are anonymous.
  Object.defineProperty(CreateGame, 'name', { value: 'CreateGame' });
  let endpoint = 'tcp://127.0.0.1:0';
  const calls = [];
  const serverRegistration = framework.createFrameworkRegistration({
    channels: {
      play: {
        server: { bind: endpoint },
        requestHandlers: [
          {
            packetName: 'CreateGame',
            messageType: { type: CreateGame },
            handler: {
              handle(payload, context) {
                assert.equal(context.contentType, 'application/x-protobuf');
                assert.ok(payload instanceof CreateGame);
                calls.push([payload.gameName, [...payload.players]]);
                // The request channel client has no declared reply type, so the reply is JSON.
                return { created: payload.gameName, players: [...payload.players] };
              }
            }
          }
        ]
      }
    }
  });
  const serverRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: serverRegistration
  });
  await serverRuntime.start();
  endpoint = serverRuntime.getListenerStatus('clientServer', 'play').endpoint;
  const clientRegistration = framework.createFrameworkRegistration({
    channels: {
      play: { client: { manualConnections: [endpoint] } }
    }
  });
  const clientRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: clientRegistration
  });

  try {
    await clientRuntime.start();
    const client = new framework.DefaultZLinkChannelClient(
      clientRegistration,
      clientRuntime.channelTransport
    );
    await waitForClientServerTargets(clientRuntime.clientServerRuntime, 'play', 1);
    const reply = await client
      .requestToChannel('play', CreateGame.create({ gameName: 'sample', players: ['p1', 'p2'] }))
      .timeout(1000)
      .submit();

    assert.deepEqual(calls, [['sample', ['p1', 'p2']]]);
    assert.deepEqual(reply, { created: 'sample', players: ['p1', 'p2'] });
  } finally {
    await clientRuntime.stop();
    await serverRuntime.stop();
  }
});

test('PUB-001 ZLinkFrameworkRuntimeHost delivers the same sequence to three fanout subscribers', async () => {
  const topic = 'ProfileChanged';
  const first = [];
  const second = [];
  const third = [];
  const publisherRegistration = framework.createFrameworkRegistration({
    channels: {
      events: { publisher: { bind: ANY_LOOPBACK_PORT } }
    }
  });
  const createSubscriberRegistration = (calls, endpoint) =>
    framework.createFrameworkRegistration({
      channels: {
        events: {
          subscriber: { manualConnections: [endpoint] },
          publishHandlers: [
            {
              packetName: 'ProfileChanged',
              handler: {
                handle(payload, context) {
                  calls.push({
                    payload,
                    channelName: context.channelName,
                    packetName: context.packetName,
                    topic: context.topic,
                    contentType: context.contentType
                  });
                }
              }
            }
          ]
        }
      }
    });
  const publisherRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: publisherRegistration
  });
  let firstRuntime;
  let secondRuntime;
  let thirdRuntime;

  try {
    await publisherRuntime.start();
    const fanout = new framework.DefaultZLinkFanoutClient(
      publisherRegistration,
      publisherRuntime.channelTransport
    );
    const endpoint = publisherRuntime.getListenerStatus('fanout', 'events').endpoint;
    firstRuntime = new framework.ZLinkFrameworkRuntimeHost({
      registration: createSubscriberRegistration(first, endpoint)
    });
    secondRuntime = new framework.ZLinkFrameworkRuntimeHost({
      registration: createSubscriberRegistration(second, endpoint)
    });
    thirdRuntime = new framework.ZLinkFrameworkRuntimeHost({
      registration: createSubscriberRegistration(third, endpoint)
    });
    await firstRuntime.start();
    await secondRuntime.start();
    await thirdRuntime.start();

    const common = await publishUntilCommonFanoutSequence(fanout, topic, first, second, third);
    for (const calls of [first, second, third]) {
      assert.ok(
        calls.some(
          (call) =>
            call.payload.sequence === common &&
            call.channelName === 'events' &&
            call.packetName === 'ProfileChanged' &&
            call.topic === topic &&
            call.contentType === 'application/json'
        )
      );
    }
  } finally {
    await thirdRuntime?.stop();
    await secondRuntime?.stop();
    await firstRuntime?.stop();
    await publisherRuntime.stop();
  }
});

test('fanout publisher binds during runtime start before the first publish', async () => {
  const calls = [];
  const publisherRegistration = framework.createFrameworkRegistration({
    channels: {
      events: { publisher: { bind: ANY_LOOPBACK_PORT } }
    }
  });
  const publisherRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: publisherRegistration
  });
  const fanout = new framework.DefaultZLinkFanoutClient(
    publisherRegistration,
    publisherRuntime.channelTransport
  );
  let subscriberRuntime;

  try {
    await publisherRuntime.start();
    const endpoint = publisherRuntime.getListenerStatus('fanout', 'events').endpoint;
    const subscriberRegistration = framework.createFrameworkRegistration({
      channels: {
        events: {
          subscriber: { manualConnections: [endpoint] },
          publishHandlers: [
            {
              packetName: 'ProfileChanged',
              handler: {
                handle(payload) {
                  calls.push(payload);
                }
              }
            }
          ]
        }
      }
    });
    subscriberRuntime = new framework.ZLinkFrameworkRuntimeHost({
      registration: subscriberRegistration
    });
    await subscriberRuntime.start();
    await new Promise((resolve) => setTimeout(resolve, 200));

    await fanout.publish('events', typedPacket('ProfileChanged', { sequence: 1 })).submit();

    await waitFor(() => calls.length === 1, 'first fanout publish after runtime start');
    assert.deepEqual(calls[0], { sequence: 1 });
  } finally {
    await subscriberRuntime?.stop();
    await publisherRuntime.stop();
  }
});

test('fanout subscriberConnections changes the live manual receive set', async () => {
  const calls = [];
  const firstPublisherRegistration = framework.createFrameworkRegistration({
    channels: { events: { publisher: { bind: ANY_LOOPBACK_PORT } } }
  });
  const secondPublisherRegistration = framework.createFrameworkRegistration({
    channels: { events: { publisher: { bind: ANY_LOOPBACK_PORT } } }
  });
  const firstPublisherRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: firstPublisherRegistration
  });
  const secondPublisherRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: secondPublisherRegistration
  });
  const firstFanout = new framework.DefaultZLinkFanoutClient(
    firstPublisherRegistration,
    firstPublisherRuntime.channelTransport
  );
  const secondFanout = new framework.DefaultZLinkFanoutClient(
    secondPublisherRegistration,
    secondPublisherRuntime.channelTransport
  );
  await firstPublisherRuntime.start();
  try {
    await secondPublisherRuntime.start();
  } catch (error) {
    await firstPublisherRuntime.stop();
    throw error;
  }
  const firstEndpoint = firstPublisherRuntime.getListenerStatus('fanout', 'events').endpoint;
  const secondEndpoint = secondPublisherRuntime.getListenerStatus('fanout', 'events').endpoint;

  let subscriberConnections;
  const subscriberOptions = framework.createFrameworkOptions((builder) => {
    const channel = builder.addFanoutChannel('events');
    channel.connect(firstEndpoint);
    subscriberConnections = channel.subscriberConnections();
  });
  subscriberOptions.channels.events.publishHandlers = [
    {
      packetName: 'ProfileChanged',
      handler: {
        handle(payload) {
          calls.push(payload);
        }
      }
    }
  ];
  const subscriberRegistration = framework.createFrameworkRegistration(subscriberOptions);
  const subscriberRuntime = new framework.ZLinkFrameworkRuntimeHost({
    registration: subscriberRegistration
  });

  try {
    await subscriberRuntime.start();

    await publishUntilHandled(
      firstFanout,
      'events',
      'ProfileChanged',
      'ProfileChanged',
      { source: 'first' },
      () => calls.some((payload) => payload.source === 'first')
    );

    subscriberConnections.connect(secondEndpoint);
    assert.deepEqual(subscriberConnections.listConnections(), [firstEndpoint, secondEndpoint]);
    await publishUntilHandled(
      secondFanout,
      'events',
      'ProfileChanged',
      'ProfileChanged',
      { source: 'second-before-disconnect' },
      () => calls.some((payload) => payload.source === 'second-before-disconnect')
    );

    subscriberConnections.disconnect(secondEndpoint);
    assert.deepEqual(subscriberConnections.listConnections(), [firstEndpoint]);
    const beforeDisconnect = calls.length;
    for (let attempt = 0; attempt < 3; attempt += 1) {
      await secondFanout
        .publish('events', typedPacket('ProfileChanged', { source: 'second-after-disconnect' }))
        .submit();
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    assert.equal(calls.length, beforeDisconnect);
  } finally {
    await secondPublisherRuntime.stop();
    await subscriberRuntime.stop();
    await firstPublisherRuntime.stop();
  }
});

test('fanout builder and subscriber handle share the manual endpoint set', () => {
  const firstEndpoint = 'tcp://127.0.0.1:9511';
  const secondEndpoint = 'tcp://127.0.0.1:9512';
  let subscriberConnections;
  const options = framework.createFrameworkOptions((builder) => {
    const channel = builder.addFanoutChannel('events');
    subscriberConnections = channel.subscriberConnections();
    channel.connect(firstEndpoint);
    subscriberConnections.connect(secondEndpoint);
    channel.connect(secondEndpoint);
  });

  assert.deepEqual(subscriberConnections.listConnections(), [firstEndpoint, secondEndpoint]);
  assert.deepEqual(options.channels.events.subscriber.manualConnections, [
    firstEndpoint,
    secondEndpoint
  ]);
});

test('RouteMesh send uses the started node RID after configured RID changes and restart', async () => {
  const startRuntime = async (routingId) => {
    const builder = nestjs.zlinkFramework();
    const nodeBuilder = builder.addRouteMesh('mesh').listen(ANY_LOOPBACK_PORT).routingId(routingId);
    const module = nestjs.ZLinkModule.forRoot(builder.build());
    const container = await resolveModuleProviders(module, [nestjs.ZLINK_FRAMEWORK_RUNTIME]);
    const runtime = container.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
    await runtime.start();
    return { runtime, nodeBuilder, node: runtime.requireMeshNode(undefined) };
  };
  const createTransport = (node, localSubmissions) =>
    new framework.ZLinkRuntimeRouteTransport(
      () => undefined,
      undefined,
      () => ({ meshNode: () => node, meshCompletionTable: () => undefined }),
      undefined,
      undefined,
      (meshName, sourceNodeRid) => {
        localSubmissions.push({ meshName, sourceNodeRid: String(sourceNodeRid) });
        return { status: ZLinkSubmitStatus.Submitted };
      }
    );

  let first;
  try {
    first = await startRuntime('node-lifecycle-started');
    const localSubmissions = [];
    const transport = createTransport(first.node, localSubmissions);
    first.nodeBuilder.routingId('node-lifecycle-configured');

    assert.equal(String(first.node.routingId), 'node-lifecycle-started');
    assert.throws(
      () => first.node.setRoutingId('node-lifecycle-configured'),
      /immutable after construction/
    );
    assert.deepEqual(
      await transport.submit(
        'mesh',
        'node-lifecycle-started',
        undefined,
        typedPacket('LifecycleNotice', { value: 'running' })
      ),
      { status: ZLinkSubmitStatus.Submitted }
    );
    assert.deepEqual(localSubmissions, [
      { meshName: 'mesh', sourceNodeRid: 'node-lifecycle-started' }
    ]);
    assert.deepEqual(
      await transport.submit(
        'mesh',
        'node-lifecycle-configured',
        undefined,
        typedPacket('LifecycleNotice', { value: 'configured' })
      ),
      { status: ZLinkSubmitStatus.RouteNotConnected }
    );
    assert.equal(localSubmissions.length, 1);
  } finally {
    await first?.runtime.stop();
  }

  let restarted;
  try {
    restarted = await startRuntime('node-lifecycle-configured');
    const localSubmissions = [];
    const transport = createTransport(restarted.node, localSubmissions);

    assert.equal(String(restarted.node.routingId), 'node-lifecycle-configured');
    assert.deepEqual(
      await transport.submit(
        'mesh',
        'node-lifecycle-configured',
        undefined,
        typedPacket('LifecycleNotice', { value: 'restarted' })
      ),
      { status: ZLinkSubmitStatus.Submitted }
    );
    assert.deepEqual(localSubmissions, [
      { meshName: 'mesh', sourceNodeRid: 'node-lifecycle-configured' }
    ]);
    assert.deepEqual(
      await transport.submit(
        'mesh',
        'node-lifecycle-started',
        undefined,
        typedPacket('LifecycleNotice', { value: 'retired' })
      ),
      { status: ZLinkSubmitStatus.RouteNotConnected }
    );
    assert.equal(localSubmissions.length, 1);
  } finally {
    await restarted?.runtime.stop();
  }
});

test('ZLinkModule route client uses runtime host route transport after bootstrap', async () => {
  const previousDebug = process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION;
  process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION = '1';
  const builder = nestjs.zlinkFramework();
  if (process.env.ZLINK_NODE_BOOTSTRAP_FLOW_DIR !== undefined) {
    builder.configureDispatch().messageFlow('normal');
  }
  builder.addRouteMesh('mesh').listen(ANY_LOOPBACK_PORT).routingId('node-a');
  const module = nestjs.ZLinkModule.forRoot(builder.build());
  const container = await resolveModuleProviders(module, [
    nestjs.ZLINK_FRAMEWORK_RUNTIME,
    nestjs.ZLINK_ROUTE_MESH_RUNTIME,
    nestjs.ZLINK_ROUTE_CLIENT
  ]);
  const runtime = container.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
  const routeClient = container.get(nestjs.ZLINK_ROUTE_CLIENT);
  let remote;

  try {
    await runtime.start();
    remote = await startRouteMeshPeer(
      'server-direct',
      ANY_LOOPBACK_PORT,
      boundMeshEndpoint(runtime)
    );
    await waitForRouteMeshPeerReady(runtime, 'mesh', 'node-b');
    const reply = await routeClient
      .requestToNode('mesh', 'node-b', typedPacket('RoutePing', { value: 'ping' }))
      .timeout(1000)
      .submit();
    assert.deepEqual(reply, { value: 'pong' });

    routeClient
      .sendToNode('mesh', 'node-b', typedPacket('RouteNotice', { value: 'one-way' }))
      .submit();
    const notice = await remote.next('notice');
    assert.equal(notice.value, 'one-way');
  } finally {
    // The deadline record is written while the request runs, so diagnostics stay on until here.
    if (previousDebug === undefined) delete process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION;
    else process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION = previousDebug;
    await remote?.stop();
    await runtime.stop();
  }
});

test('Node direct deadline reports the last route request stage once', async (t) => {
  const previousDebug = process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION;
  const createRuntime = async (debugValue) => {
    process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION = debugValue;
    const builder = nestjs.zlinkFramework();
    builder.addRouteMesh('mesh').listen(ANY_LOOPBACK_PORT).routingId('node-a');
    const container = await resolveModuleProviders(nestjs.ZLinkModule.forRoot(builder.build()), [
      nestjs.ZLINK_FRAMEWORK_RUNTIME,
      nestjs.ZLINK_ROUTE_CLIENT
    ]);
    return {
      runtime: container.get(nestjs.ZLINK_FRAMEWORK_RUNTIME),
      client: container.get(nestjs.ZLINK_ROUTE_CLIENT)
    };
  };
  let disabled;
  let enabled;
  let runtime;
  let client;
  try {
    disabled = await createRuntime('0');
    enabled = await createRuntime('1');
    ({ runtime, client } = enabled);
  } catch (error) {
    if (previousDebug === undefined) delete process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION;
    else process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION = previousDebug;
    throw error;
  }
  const request = (timeoutMs) =>
    client
      .requestToNode('mesh', 'node-b', typedPacket('RoutePing', { value: 'ping' }))
      .timeout(timeoutMs)
      .submit();
  const isDeadline = (error) => error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded;
  let remote;

  try {
    await runtime.start();
    remote = await startRouteMeshPeer(
      'server-direct',
      ANY_LOOPBACK_PORT,
      boundMeshEndpoint(runtime)
    );
    await waitForRouteMeshPeerReady(runtime, 'mesh', 'node-b');
    const node = runtime.requireMeshNode(undefined);
    const raw = node.requireRuntime();
    const generation = raw.selectedRoutes.get('node-b');
    assert.equal(typeof generation, 'bigint');
    const socket = raw.router.socket;
    const debug = observeDiagnosticSubmissions(() => {}, t.mock);
    const records = () =>
      debug.mock.calls
        .filter(({ arguments: [, record] }) => record.message === 'node_request_deadline')
        .map(({ arguments: [, record] }) => record.detail);

    const stages = {
      route_unselected: 0,
      peer_admission: 1,
      binding_submit: 2,
      binding_admission: 3,
      reply_wait: 4,
      reply_completion: 5
    };
    for (const [stage, reached] of Object.entries(stages)) {
      await t.test(stage, async (stageTest) => {
        debug.mock.resetCalls();
        let bindingCalls = 0;
        if (stage === 'route_unselected' || stage === 'peer_admission') {
          const readyPeer = raw.topology.readyPeer;
          stageTest.mock.method(raw.topology, 'readyPeer', function (rid) {
            return rid === 'node-b' ? undefined : readyPeer.call(this, rid);
          });
          stageTest.mock.method(raw, 'observePeerRoute', () => ({
            ready: false,
            selected: stage === 'peer_admission',
            generation: stage === 'peer_admission' ? generation : undefined
          }));
        } else {
          const bindingRequest = socket.request;
          stageTest.mock.method(socket, 'request', function (rid, ...args) {
            if (String(rid) !== 'node-b') return bindingRequest.call(this, rid, ...args);
            bindingCalls++;
            const never = new Promise(() => {});
            let correlation;
            return {
              message(part) {
                if (correlation !== undefined) return this;
                correlation = require('./helpers/route-mesh-wire').decodeNodeRequestHeader(serviceHead([part]));
                if (stage === 'binding_submit')
                  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 100);
                return this;
              },
              timeout() {
                return this;
              },
              submit() {
                assert.notEqual(stage, 'binding_submit');
                const reply =
                  stage === 'reply_completion'
                    ? Promise.resolve([
                        zlink.Message.from(
                          serviceRecord([require('./helpers/route-mesh-wire').encodeReplyHeader(correlation, zlink.RequestResult.TimedOut)])[0]
                        )
                      ])
                    : never;
                return {
                  result:
                    stage === 'binding_admission'
                      ? zlink.SubmitResult.Backpressured
                      : zlink.SubmitResult.Ok,
                  admitted: stage === 'binding_admission' ? never : Promise.resolve(),
                  reply
                };
              }
            };
          });
        }
        const pending = request(80);
        if (stage === 'reply_wait') await pending.admitted;
        await assert.rejects(pending, isDeadline);
        assert.equal(bindingCalls, ['route_unselected', 'peer_admission'].includes(stage) ? 0 : 1);
        const evidence = records();
        assert.equal(evidence.length, 1);
        const [record] = evidence;
        assert.equal(record.stage, stage);
        assert.equal(record.meshName, 'mesh');
        assert.equal(record.targetRid, 'node-b');
        assert.equal(record.routeGeneration, stage === 'route_unselected' ? undefined : generation);
        assert.ok(record.elapsedMs >= 0);
        assert.match(record.correlationId, /.+/);
        const times = [
          record.routeSelectedMs,
          record.peerAdmittedMs,
          record.bindingSubmittedMs,
          record.bindingAdmittedMs,
          record.replyReceivedMs
        ];
        for (const [index, time] of times.entries()) {
          if (index < reached) {
            assert.ok(time >= (times[index - 1] ?? 0) && time <= record.elapsedMs);
          } else {
            assert.equal(time, undefined);
          }
        }
      });
    }

    debug.mock.resetCalls();
    assert.deepEqual(await request(1000), { value: 'pong' });
    assert.deepEqual(records(), []);

    await disabled.runtime.start();
    t.mock.method(disabled.runtime.requireMeshNode(undefined), 'requestToNode', () => undefined);
    await assert.rejects(
      disabled.client
        .requestToNode('mesh', 'node-b', typedPacket('RoutePing', { value: 'ping' }))
        .timeout(80)
        .submit(),
      isDeadline
    );
    assert.deepEqual(records(), []);
  } finally {
    if (previousDebug === undefined) delete process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION;
    else process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION = previousDebug;
    await remote?.stop();
    await disabled.runtime.stop();
    await runtime.stop();
  }
});

test('ZLinkRoutePacketDispatcher invokes routed send and request handlers', async () => {
  const ctx = zlink.createContext();
  const localRouter = zlink.createRouterSocket(ctx);
  const remoteDealer = zlink.createDealerSocket(ctx);
  const endpoint = `inproc://route-dispatch-${process.pid}-${Date.now()}`;
  const events = [];
  await telemetry.observed();
  telemetry.reset();
  const dispatchEvents = telemetry.records;
  const completionPoller = ownCompletions(ctx, remoteDealer);

  try {
    localRouter.setRoutingId(zlink.RoutingId.from('node-a'));
    remoteDealer.setRoutingId(zlink.RoutingId.from('node-b'));
    localRouter.bind(endpoint);
    remoteDealer.connect(endpoint);
    const dispatcher = new framework.ZLinkRoutePacketDispatcher({
      routerChannelId: 'mesh',
      dispatchErrors: dispatchErrorReporter(),
      handlers: [
        {
          kind: 'send',
          packetName: 'RouteNotice',
          handler: {
            async handle(payload, context) {
              events.push(`send:${context.meshName}:${context.packetName}:${payload.value}`);
            }
          }
        },
        {
          kind: 'request',
          packetName: 'RoutePing',
          handler: {
            async handle(payload, context) {
              events.push(`request:${context.meshName}:${context.packetName}:${payload.value}`);
              return { value: 'pong' };
            }
          }
        },
        {
          kind: 'request',
          packetName: 'RouteFail',
          handler: {
            handle() {
              throw new Error('route mesh handler failure');
            }
          }
        }
      ]
    });

    await submitAsyncMultipart(
      remoteDealer.send(),
      encodeDotnetEnvelope(
        {
          kind: 3,
          channelName: 'mesh',
          messageName: 'RouteNotice',
          contentType: 'application/json',
          correlationId: null,
          deadline: null,
          topic: null,
          errorCode: null,
          errorMessage: null
        },
        { value: 'one-way' }
      )
    );
    const sent = await recvRouterMessage(localRouter);
    await dispatcher.dispatch(sent, localRouter);
    sent.close();

    const replyPromise = submitRequestMultipart(
      remoteDealer.request(),
      encodeDotnetEnvelope(
        {
          kind: 1,
          channelName: 'mesh',
          messageName: 'RoutePing',
          contentType: 'application/json',
          correlationId: 'route-request',
          deadline: null,
          topic: null,
          errorCode: null,
          errorMessage: null
        },
        { value: 'ping' }
      )
    );
    const request = await recvRouterMessage(localRouter);
    assert.notEqual(request.replyToken, null);
    await dispatcher.dispatch(request, {
      reply() {
        return request.reply();
      }
    });
    assert.match(events[1], /^request:mesh:RoutePing:ping$/);

    const reply = await withTimeout(replyPromise, 1000, 'route dispatcher reply');
    request.close();
    const envelope = decodeDotnetEnvelope(reply);
    assert.equal(envelope.header.kind, 2);
    assert.deepEqual(envelope.body, { value: 'pong' });
    assert.equal(events[0], 'send:mesh:RouteNotice:one-way');
    assert.match(events[1], /^request:mesh:RoutePing:ping$/);
    reply.forEach((part) => part.close());

    const failedReplyPromise = submitRequestMultipart(
      remoteDealer.request(),
      encodeDotnetEnvelope(
        {
          kind: 1,
          channelName: 'mesh',
          messageName: 'RouteFail',
          contentType: 'application/json',
          correlationId: 'route-failed-request',
          deadline: null,
          topic: null,
          errorCode: null,
          errorMessage: null
        },
        { value: 'boom' }
      )
    );
    const failedRequest = await recvRouterMessage(localRouter);
    await dispatcher.dispatch(failedRequest, {
      reply() {
        return failedRequest.reply();
      }
    });
    const failedReply = await withTimeout(failedReplyPromise, 1000, 'route dispatcher error reply');
    failedRequest.close();
    const failedEnvelope = decodeDotnetEnvelope(failedReply);
    assert.equal(failedEnvelope.header.kind, 5);
    assert.equal(failedEnvelope.header.errorCode, 'internal_failure');
    assert.equal(failedEnvelope.header.errorMessage, 'The request failed.');
    await telemetry.observed();
    assert.equal(dispatchEvents.length, 1);
    assert.equal(dispatchEvents[0].surface, 'channel');
    assert.equal(dispatchEvents[0].reason, 'handler_exception');
    assert.equal(dispatchEvents[0].errorMessage, 'route mesh handler failure');
    failedReply.forEach((part) => part.close());
  } finally {
    completionPoller.close();
    remoteDealer.close();
    localRouter.close();
    ctx.close();
  }
});

test('ZLinkRoutePacketDispatcher drops route requests without a reply token without throwing', async () => {
  const reported = [];
  const dispatcher = new framework.ZLinkRoutePacketDispatcher({
    routerChannelId: 'mesh',
    dispatchErrors: {
      flow: {
        flowCreationEnabled() {
          return false;
        }
      },
      report(event) {
        reported.push(event);
      }
    },
    handlers: [
      {
        kind: 'request',
        packetName: 'RoutePing',
        handler: {
          async handle() {
            throw new Error('handler must not run without a reply path');
          }
        }
      }
    ]
  });

  const parts = encodeDotnetEnvelope(
    {
      kind: 1,
      channelName: 'mesh',
      messageName: 'RoutePing',
      contentType: 'application/json',
      correlationId: 'missing-seq',
      deadline: null,
      topic: null,
      errorCode: null,
      errorMessage: null
    },
    { value: 'ping' }
  ).map((part) => fakeMessagePart(part));

  await dispatcher.dispatch(
    {
      parts,
      routingId: 'node-b',
      replyToken: null,
      send() {
        throw new Error('send path must not be used for request');
      }
    },
    {
      reply() {
        throw new Error('reply path must not be used without a reply token');
      }
    }
  );

  assert.equal(reported.length, 1);
  assert.equal(reported[0].reason, 'reply_path_missing');
  assert.equal(reported[0].action, 'drop');
  assert.equal(reported[0].packetName, 'RoutePing');
  parts.forEach((part) => part.close());
});

test('ZLinkRoutePacketDispatcher forwards SPOT-addressed route frames to local SPOT delivery', async () => {
  const forwarded = [];
  let releaseSubmit;
  const submitted = new Promise((resolve) => {
    releaseSubmit = resolve;
  });
  const dispatcher = new framework.ZLinkRoutePacketDispatcher({
    routerChannelId: 'mesh',
    dispatchErrors: noDispatchErrorReporter(),
    handlers: []
  });
  const parts = [
    fakeMessagePart(Buffer.from('spot-header')),
    fakeMessagePart(Buffer.from('spot-body'))
  ];

  const consumed = dispatcher.dispatch(
    {
      parts,
      routingId: 'node-b',
      spotId: 'room-1',
      replyToken: null,
      send() {
        return captureRawMultipart(forwarded, () => submitted);
      }
    },
    {
      reply() {
        throw new Error('reply path must not be used for SPOT-addressed frame');
      }
    }
  );

  let settled = false;
  void consumed.then(() => {
    settled = true;
  });
  await Promise.resolve();
  assert.equal(settled, false);
  releaseSubmit();

  assert.equal(forwarded.length, 2);
  assert.equal(forwarded[0].data().toString(), 'spot-header');
  assert.equal(forwarded[1].data().toString(), 'spot-body');
  assert.equal(await consumed, true);
});

test('ZLinkChannelRequestDispatcher propagates SPOT delivery submit failure', async () => {
  const failure = new Error('spot delivery failed');
  const dispatcher = new framework.ZLinkChannelRequestDispatcher({
    channelName: 'api',
    dispatchErrors: noDispatchErrorReporter(),
    handlers: new Map()
  });

  await assert.rejects(
    dispatcher.dispatch(
      {
        parts: [fakeMessagePart(Buffer.from('spot-frame'))],
        routingId: 'node-b',
        spotId: 'room-1',
        replyToken: null,
        send() {
          return captureRawMultipart([], async () => {
            throw failure;
          });
        }
      },
      {
        reply() {
          throw new Error('reply path must not be used for SPOT-addressed frame');
        }
      }
    ),
    failure
  );
});

test('route receive loop keeps receiving while an earlier SPOT forward awaits admission', async () => {
  let resolveFirstAdmission;
  let rejectFirstAdmission;
  const firstAdmission = new Promise((resolve, reject) => {
    resolveFirstAdmission = resolve;
    rejectFirstAdmission = reject;
  });
  let observeSecondSubmit;
  const secondSubmitted = new Promise((resolve) => {
    observeSecondSubmit = resolve;
  });
  const reported = [];
  const firstRecord = spotForwardRecord('first', () => firstAdmission);
  const secondRecord = spotForwardRecord('second', async () => {
    observeSecondSubmit();
  });
  const records = [firstRecord, secondRecord];
  const dispatcher = new framework.ZLinkRoutePacketDispatcher({
    routerChannelId: 'mesh',
    dispatchErrors: noDispatchErrorReporter(),
    handlers: []
  });
  const router = {
    recv() {
      return records.shift();
    },
    reply() {
      throw new Error('SPOT forward must not use the reply path.');
    }
  };
  const loop = new framework.ZLinkRouteReceiveLoop(
    router,
    dispatcher,
    {
      wait() {
        return records.length > 0;
      },
      waitForReadable(signal) {
        return new Promise((resolve) => {
          if (signal?.aborted === true) resolve(false);
          else signal?.addEventListener('abort', () => resolve(false), { once: true });
        });
      },
      markDrained() {},
      dispose() {}
    },
    new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
    undefined,
    (error) => reported.push(error)
  );
  const running = loop.run();

  try {
    await withTimeout(secondSubmitted, 1_000, 'second SPOT forward behind pending admission');
    const failure = new Error('first SPOT admission failed');
    rejectFirstAdmission(failure);
    await waitFor(() => reported.length === 1, 'pending SPOT admission failure reporting');
    assert.deepEqual(reported, [failure]);
    assert.equal(firstRecord.closed, true);
    assert.equal(secondRecord.closed, false);
  } finally {
    resolveFirstAdmission();
    await loop.stop();
    await running;
  }
});

test('ZLinkRoutePacketDispatcher lets route bridge handle SPOT-addressed bridge frames first', async () => {
  const handled = [];
  const dispatcher = new framework.ZLinkRoutePacketDispatcher({
    routerChannelId: 'mesh',
    dispatchErrors: noDispatchErrorReporter(),
    handlers: [],
    spotRouteBridge: {
      handleRouterReceived(channelName, sourceNodeRid, correlation, parts) {
        handled.push({
          channelName,
          sourceNodeRid,
          correlation,
          parts: parts.map((part) => part.data().toString())
        });
        return true;
      }
    }
  });
  const parts = [
    fakeMessagePart(Buffer.from('__zlink.routed_spot.egress.request')),
    fakeMessagePart(Buffer.from('room-1')),
    fakeMessagePart(Buffer.from('payload'))
  ];

  await dispatcher.dispatch(
    {
      parts,
      routingId: 'node-b',
      spotId: 'room-1',
      replyToken: {},
      send() {
        throw new Error('direct SPOT delivery must not run for bridge frames');
      }
    },
    {
      reply() {
        throw new Error('reply path must not be used directly');
      }
    }
  );

  assert.deepEqual(handled, [
    {
      channelName: 'mesh',
      sourceNodeRid: 'node-b',
      correlation: 0n,
      parts: ['__zlink.routed_spot.egress.request', 'room-1', 'payload']
    }
  ]);
});

test('ZLinkModule route channel dispatches inbound routed handlers after bootstrap', async () => {
  const events = [];
  const filterContexts = [];
  class NodeDirectFilter {
    async invoke(context, next) {
      filterContexts.push(context);
      return next();
    }
  }
  class RouteNoticeHandler {
    async handle(payload, context) {
      events.push(`send:${context.meshName}:${context.packetName}:${payload.value}`);
    }
  }
  class RoutePingHandler {
    async handle(payload, context) {
      events.push(`request:${context.meshName}:${context.packetName}:${payload.value}`);
      return { value: 'pong' };
    }
  }
  class HandlerModule {}
  const builder = nestjs.zlinkFramework().options({ filters: [NodeDirectFilter] });
  if (process.env.ZLINK_NODE_BOOTSTRAP_FLOW_DIR !== undefined) {
    builder.configureDispatch().messageFlow('normal');
  }
  const mesh = builder.addRouteMesh('mesh').listen(ANY_LOOPBACK_PORT).routingId('node-a');
  mesh.addSendHandler('RouteNotice', RouteNoticeHandler);
  mesh.addRequestHandler('RoutePing', RoutePingHandler);
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [NodeDirectFilter, RouteNoticeHandler, RoutePingHandler]
  })(HandlerModule);
  const app = await NestFactory.createApplicationContext(HandlerModule, {
    logger: false,
    abortOnError: false
  });
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false });
  let remote;

  try {
    await runtime.start();
    remote = await startRouteMeshPeer(
      'client-direct',
      ANY_LOOPBACK_PORT,
      boundMeshEndpoint(runtime)
    );
    await waitForRouteMeshPeerReady(runtime, 'mesh', 'node-b');
    remote.send({ type: 'run', mode: 'direct' });
    const reply = (await remote.next('result')).result;
    assert.deepEqual(reply, { value: 'pong' });
    assert.equal(events.includes('send:mesh:RouteNotice:one-way'), true);
    assert.equal(events.includes('request:mesh:RoutePing:ping'), true);
    const dispatchKinds = filterContexts.map((context) => context.dispatchKind);
    assert.equal(
      dispatchKinds.includes(framework.ZLinkHandlerDispatchKind.NodeDirectRequest),
      true
    );
    assert.equal(dispatchKinds.includes(framework.ZLinkHandlerDispatchKind.NodeDirectSend), true);
    assert.equal(
      dispatchKinds.every(
        (kind) =>
          kind === framework.ZLinkHandlerDispatchKind.NodeDirectRequest ||
          kind === framework.ZLinkHandlerDispatchKind.NodeDirectSend
      ),
      true
    );
    assert.equal(
      filterContexts.every((context) => context.channelName === undefined),
      true
    );
  } finally {
    await remote?.stop();
    await runtime.stop();
    await app.close();
  }
});

test('ZLinkModule routeMesh channel option dispatches inbound routed handlers after bootstrap', async () => {
  const events = [];
  const filterContexts = [];
  class ChannelOnlyFilter {
    async invoke(context, next) {
      filterContexts.push(context);
      return next();
    }
  }
  class RoutePingHandler {
    async handle(payload, context) {
      events.push(`request:${context.meshName}:${context.packetName}:${payload.value}`);
      return { value: 'pong' };
    }
  }
  class HandlerModule {}
  const builder = nestjs.zlinkFramework().options({ filters: [ChannelOnlyFilter] });
  if (process.env.ZLINK_NODE_BOOTSTRAP_FLOW_DIR !== undefined) {
    builder.configureDispatch().messageFlow('normal');
  }
  const mesh = builder.addRouteMesh('mesh').listen(ANY_LOOPBACK_PORT).routingId('node-a');
  mesh.channel('mesh').server().addRequestHandler('RoutePing', RoutePingHandler);
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [ChannelOnlyFilter, RoutePingHandler]
  })(HandlerModule);
  const app = await NestFactory.createApplicationContext(HandlerModule, {
    logger: false,
    abortOnError: false
  });
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false });
  let remote;

  try {
    await runtime.start();
    remote = await startRouteMeshPeer(
      'client-channel',
      ANY_LOOPBACK_PORT,
      boundMeshEndpoint(runtime)
    );
    await waitForRouteMeshPeerReady(runtime, 'mesh', 'node-b');
    remote.send({ type: 'run', mode: 'channel' });
    const reply = (await remote.next('result')).result;
    assert.deepEqual(reply, { value: 'pong' });
    assert.equal(events[0], 'request:mesh:RoutePing:ping');
    assert.equal(filterContexts.length, 1);
    assert.equal(filterContexts[0].dispatchKind, framework.ZLinkHandlerDispatchKind.ChannelRequest);
    assert.equal(filterContexts[0].meshName, 'mesh');
    assert.equal(filterContexts[0].channelName, 'mesh');
  } finally {
    await remote?.stop();
    await runtime.stop();
    await app.close();
  }
});

test('PUB-001 partial ZLinkFanoutClient publishes through public pub/sub binding sockets', async () => {
  const ctx = zlink.createContext();
  const pub = zlink.createPubSocket(ctx);
  const sub = zlink.createSubSocket(ctx);
  const dealer = zlink.createDealerSocket(ctx);
  const endpoint = `inproc://framework-channel-publish-${process.pid}-${Date.now()}`;
  const topic = 'Event';

  try {
    pub.bind(endpoint);
    sub.setSubscription(topic);
    sub.recvTimeout = 20;
    sub.connect(endpoint);

    const registration = framework.createFrameworkRegistration({
      channels: { events: { publisher: { bind: endpoint } } }
    });
    const fanout = new framework.DefaultZLinkFanoutClient(
      registration,
      new framework.ZLinkDealerChannelClientTransport(dealer, pub)
    );

    const received = new zlink.TopicMessage();
    try {
      await publishUntilSubscribed(fanout, sub, received, topic, 'Event', 'published');
      assert.equal(received.topic, topic);
      const envelope = decodeDotnetEnvelope(received.parts);
      assert.equal(envelope.header.kind, 4);
      assert.equal(envelope.header.channelName, 'events');
      assert.equal(envelope.header.messageName, 'Event');
      assert.equal(envelope.header.topic, topic);
      assert.equal(envelope.body, 'published');
    } finally {
      received.close();
    }
  } finally {
    dealer.close();
    sub.close();
    pub.close();
    ctx.close();
  }
});

test('classic fanout filters receive a minimal context and isolate each handler invocation', async () => {
  const filterContexts = [];
  const handled = [];
  const dispatcher = new framework.ZLinkChannelPublishDispatcher({
    // Classic fanout is not a MeshNode member. Even a stale internal value
    // must not leak through the public filter context.
    meshName: 'internal-fanout-placeholder',
    channelName: 'events',
    dispatchErrors: noDispatchErrorReporter(),
    handlers: new Map([
      [
        'Event',
        {
          handler: {
            async handle(payload) {
              handled.push(payload.value);
            }
          }
        }
      ]
    ]),
    filters: [
      {
        async invoke(context, next) {
          filterContexts.push(context);
          await next();
        }
      }
    ]
  });
  const parts = encodeDotnetEnvelope(
    {
      kind: 4,
      channelName: 'events',
      messageName: 'Event',
      contentType: 'application/json',
      correlationId: null,
      deadline: null,
      topic: 'room',
      source: 'publisher-a',
      errorCode: null,
      errorMessage: null
    },
    { value: 'first' }
  ).map(fakeMessagePart);
  const nextParts = encodeDotnetEnvelope(
    {
      kind: 4,
      channelName: 'events',
      messageName: 'Event',
      contentType: 'application/json',
      correlationId: null,
      deadline: null,
      topic: 'room',
      source: 'publisher-a',
      errorCode: null,
      errorMessage: null
    },
    { value: 'second' }
  ).map(fakeMessagePart);

  try {
    await dispatcher.dispatch({ topic: 'room', parts });
    await dispatcher.dispatch({ topic: 'room', parts: nextParts });
    assert.deepEqual(handled, ['first', 'second']);
    assert.equal(filterContexts.length, 2);
    assert.notEqual(filterContexts[0], filterContexts[1]);
    assert.equal(filterContexts[0].dispatchKind, framework.ZLinkHandlerDispatchKind.ClassicFanout);
    assert.equal(filterContexts[0].meshName, undefined);
    assert.equal(filterContexts[0].channelName, 'events');
    assert.equal('topic' in filterContexts[0], false);
    assert.equal('source' in filterContexts[0], false);
  } finally {
    parts.forEach((part) => part.close?.());
    nextParts.forEach((part) => part.close?.());
  }
});

test('ZLinkChannelRequestDispatcher invokes request handler and replies through router', async () => {
  const ctx = zlink.createContext();
  const router = zlink.createRouterSocket(ctx);
  const dealer = zlink.createDealerSocket(ctx);
  const filterEvents = [];
  let routerMonitor;
  let dealerMonitor;
  const completionPoller = ownCompletions(ctx, dealer);

  try {
    routerMonitor = router.monitorOpen([zlink.MonitorEventType.ConnectionReady]);
    dealerMonitor = dealer.monitorOpen([zlink.MonitorEventType.ConnectionReady]);
    router.bind(ANY_LOOPBACK_PORT);
    const endpoint = router.options.lastEndpoint;
    dealer.connect(endpoint);
    await waitForMonitorConnectionReady(routerMonitor, 'channel dispatcher router connection');
    await waitForMonitorConnectionReady(dealerMonitor, 'channel dispatcher dealer connection');
    routerMonitor.close();
    routerMonitor = null;
    dealerMonitor.close();
    dealerMonitor = null;

    const registration = framework.createFrameworkRegistration({
      channels: { api: { client: { manualConnections: [endpoint] } } }
    });
    const client = new framework.DefaultZLinkChannelClient(
      registration,
      new framework.ZLinkDealerChannelClientTransport(dealer)
    );
    let sendMetadata;
    const dispatcher = new framework.ZLinkChannelRequestDispatcher({
      channelName: 'api',
      dispatchErrors: noDispatchErrorReporter(),
      handlers: new Map([
        [
          'Ping',
          {
            handler: {
              async handle(payload, context) {
                assert.equal(payload, 'ping');
                assert.equal(context.metadata.find('tenant-id'), 'tenant-42');
                return context.metadata.find('tenant-id');
              }
            }
          }
        ]
      ]),
      sendHandlers: new Map([
        [
          'Notice',
          {
            handler: {
              handle(payload, context) {
                assert.equal(payload, 'notice');
                sendMetadata = context.metadata.find('tenant-id');
              }
            }
          }
        ]
      ]),
      filters: [
        {
          async invoke(_invocation, next) {
            filterEvents.push('before');
            const result = await next();
            filterEvents.push('after');
            return result;
          }
        }
      ]
    });

    const replyPromise = client
      .requestToChannel('api', typedPacket('Ping', 'ping'))
      .metadata('tenant-id', 'tenant-42')
      .timeout(1000)
      .submit();
    const received = await recvRouterMessage(router);
    const dispatchRouter = {
      reply: router.reply.bind(router)
    };
    await dispatcher.dispatch(received, dispatchRouter);

    const reply = await withTimeout(replyPromise, 1000, 'framework dispatcher reply');
    assert.equal(reply, 'tenant-42');
    assert.deepEqual(filterEvents, ['before', 'after']);
    received.close();
    await client
      .sendToChannel('api', typedPacket('Notice', 'notice'))
      .metadata('tenant-id', 'tenant-42')
      .submit();
    const sent = await recvRouterMessage(router);
    await dispatcher.dispatch(sent, dispatchRouter);
    assert.equal(sendMetadata, 'tenant-42');
    sent.close();
  } finally {
    completionPoller.close();
    dealerMonitor?.close();
    routerMonitor?.close();
    dealer.close();
    router.close();
    ctx.close();
  }
});

test('ClientServer malformed protobuf metadata replies ProtocolError before handlers', async () => {
  const invalidCases = [
    {
      name: 'duplicate metadata key',
      metadata: [
        { key: 'k', value: 'first' },
        { key: 'k', value: 'last' }
      ]
    },
    {
      name: 'metadata protobuf encoding exceeds 1024 bytes',
      metadata: [{ key: 'k', value: 'v'.repeat(1020) }]
    }
  ];
  for (const scenario of invalidCases) {
    let invocations = 0;
    const replies = [];
    const dispatcher = new framework.ZLinkChannelRequestDispatcher({
      channelName: 'api',
      dispatchErrors: noDispatchErrorReporter(),
      handlers: new Map([
        [
          'Ping',
          {
            handler: {
              handle() {
                invocations++;
              }
            }
          }
        ]
      ]),
      sendHandlers: new Map()
    });
    const header = encodeChannelHeader({
      kind: 1,
      channelName: 'api',
      messageName: 'Ping',
      contentType: 'application/json',
      correlationId: 'invalid-metadata',
      metadata: scenario.metadata
    });
    const parts = channelRecord([header, Buffer.from('{}')]).map(fakeMessagePart);
    await dispatcher.dispatch(
      { parts, routingId: 'client-1', replyToken: {} },
      {
        reply() {
          return captureMultipart(replies);
        }
      }
    );
    assert.equal(invocations, 0, scenario.name);
    const channelCodec = require('../../packages/framework/dist/runtime/channels/channel-envelope');
    assert.throws(
      () => channelCodec.decodeChannelReply(replies, undefined, undefined, undefined, true),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError,
      scenario.name
    );
    parts.forEach((part) => part.close());
  }
});

test('ZLinkChannelRequestDispatcher preserves source node identity for RouteMesh channels', async () => {
  let invocation;
  const dispatcher = new framework.ZLinkChannelRequestDispatcher({
    meshName: 'zone-mesh',
    channelName: 'report',
    routeMesh: true,
    dispatchErrors: noDispatchErrorReporter(),
    handlers: new Map(),
    sendHandlers: new Map([
      [
        'NodeStatus',
        {
          handler: {
            async handle(payload, context) {
              invocation = { payload, context };
            }
          }
        }
      ]
    ])
  });
  const parts = encodeDotnetEnvelope(
    {
      kind: 3,
      channelName: 'report',
      messageName: 'NodeStatus',
      contentType: 'application/json',
      correlationId: null,
      deadline: null,
      topic: null,
      errorCode: null,
      errorMessage: null
    },
    { nodeId: 'zone-node-1' }
  ).map(fakeMessagePart);

  await dispatcher.dispatchMesh({
    parts,
    sourceNodeRid: 'node-rid-1'
  });

  assert.deepEqual(invocation.payload, { nodeId: 'zone-node-1' });
  assert.equal(invocation.context.meshName, 'zone-mesh');
  assert.equal(invocation.context.channelName, 'report');
  assert.equal(invocation.context.sourceNodeRid, 'node-rid-1');
  parts.forEach((part) => part.close());
});

test('ZLinkChannelRequestDispatcher replies error and reports provider record for missing request handler', async () => {
  await telemetry.observed();
  telemetry.reset();
  const events = telemetry.records;
  const replies = [];
  const dispatcher = new framework.ZLinkChannelRequestDispatcher({
    channelName: 'api',
    dispatchErrors: dispatchErrorReporter(),
    handlers: new Map(),
    sendHandlers: new Map()
  });
  const parts = encodeClientServerEnvelope(
    {
      kind: 1,
      channelName: 'api',
      messageName: 'MissingReq',
      contentType: 'application/json',
      correlationId: 'corr-1',
      deadline: null,
      topic: null,
      errorCode: null,
      errorMessage: null
    },
    { value: 'request' }
  ).map(fakeMessagePart);
  const router = {
    reply() {
      return captureMultipart(replies);
    }
  };

  await dispatcher.dispatch(
    {
      parts,
      routingId: 'client-1',
      replyToken: {}
    },
    router
  );
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(replies.length, 1);
  const replyEnvelope = decodeClientServerEnvelope(replies);
  assert.equal(replyEnvelope.header.kind, 5);
  assert.equal(replyEnvelope.header.correlationId, 'corr-1');
  await telemetry.observed();
  assert.equal(events.length, 1);
  assert.equal(events[0].surface, 'channel');
  assert.equal(events[0].messageKind, 'request');
  assert.equal(events[0].outcome, 'failed');
  assert.equal(events[0].reason, 'no_handler');
  assert.equal(events[0].action, 'reply_error');
  assert.equal(events[0].packetName, 'MissingReq');
  assert.equal(events[0].channelName, 'api');
  assert.equal(events[0].correlationId, 'corr-1');
});

test('ZLinkChannelRequestDispatcher rejects filter short circuit without serializing its return value', async () => {
  let handlerInvocations = 0;
  const filterContexts = [];
  const replies = [];
  const dispatcher = new framework.ZLinkChannelRequestDispatcher({
    meshName: 'mesh-a',
    channelName: 'api',
    dispatchErrors: noDispatchErrorReporter(),
    handlers: new Map([
      [
        'Ping',
        {
          handler: {
            handle() {
              handlerInvocations += 1;
              return 'handler-reply';
            }
          }
        }
      ]
    ]),
    filters: [
      {
        async invoke(context) {
          filterContexts.push(context);
          return 'filter-reply';
        }
      }
    ]
  });
  const parts = encodeClientServerEnvelope(
    {
      kind: 1,
      channelName: 'api',
      messageName: 'Ping',
      contentType: 'application/json',
      correlationId: 'corr-filter-stop',
      deadline: null,
      topic: null,
      errorCode: null,
      errorMessage: null
    },
    { value: 'request' }
  ).map(fakeMessagePart);

  await dispatcher.dispatch(
    {
      parts,
      routingId: 'client-1',
      replyToken: {}
    },
    {
      reply() {
        return captureMultipart(replies);
      }
    }
  );

  assert.equal(handlerInvocations, 0);
  assert.equal(filterContexts.length, 1);
  assert.equal(filterContexts[0].dispatchKind, framework.ZLinkHandlerDispatchKind.ChannelRequest);
  assert.equal(filterContexts[0].meshName, 'mesh-a');
  assert.equal('sourceNodeRid' in filterContexts[0], false);
  const replyEnvelope = decodeClientServerEnvelope(replies);
  assert.equal(replyEnvelope.header.kind, 5);
  assert.equal(replyEnvelope.header.errorCode, 'rejected');
  assert.notEqual(replyEnvelope.body, 'filter-reply');
});

test('ZLinkChannelRequestDispatcher drops requests without a reply token without invoking handlers', async () => {
  await telemetry.observed();
  telemetry.reset();
  const events = telemetry.records;
  let handlerInvocations = 0;
  const dispatcher = new framework.ZLinkChannelRequestDispatcher({
    channelName: 'api',
    dispatchErrors: dispatchErrorReporter(),
    handlers: new Map([
      [
        'Ping',
        {
          handler: {
            handle() {
              handlerInvocations += 1;
              return 'pong';
            }
          }
        }
      ]
    ])
  });
  const parts = encodeClientServerEnvelope(
    {
      kind: 1,
      channelName: 'api',
      messageName: 'Ping',
      contentType: 'application/json',
      correlationId: 'corr-no-seq',
      deadline: null,
      topic: null,
      errorCode: null,
      errorMessage: null
    },
    'ping'
  ).map(fakeMessagePart);

  await dispatcher.dispatch(
    {
      parts,
      routingId: 'client-1',
      replyToken: null
    },
    {
      reply() {
        assert.fail('request without a reply token must not create a reply operation');
      }
    }
  );
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(handlerInvocations, 0);
  await telemetry.observed();
  assert.equal(events.length, 1);
  assert.equal(events[0].surface, 'channel');
  assert.equal(events[0].messageKind, 'request');
  assert.equal(events[0].reason, 'reply_path_missing');
  assert.equal(events[0].action, 'drop');
  assert.equal(events[0].packetName, 'Ping');
  assert.equal(events[0].correlationId, 'corr-no-seq');
});

test('DERR-006 ZLinkChannelRequestDispatcher replies error and reports provider record for payload decode failure', async () => {
  await telemetry.observed();
  telemetry.reset();
  const events = telemetry.records;
  const runtimeFailures = [];
  let handlerInvocations = 0;
  const replies = [];
  const dispatcher = new framework.ZLinkChannelRequestDispatcher({
    channelName: 'api',
    dispatchErrors: dispatchErrorReporter(),
    handlers: new Map([
      [
        'BrokenReq',
        {
          handler: {
            handle() {
              handlerInvocations += 1;
              return { value: 'unexpected' };
            }
          }
        }
      ],
      [
        'KnownReq',
        {
          handler: {
            handle(payload) {
              return { value: `known:${payload.value}` };
            }
          }
        }
      ]
    ]),
    sendHandlers: new Map()
  });
  const parts = channelRecord([encodeChannelHeader({
        flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
        flowOrigin: 1,
        kind: 1,
        channelName: 'api',
        messageName: 'BrokenReq',
        contentType: 'application/json',
        correlationId: 'corr-decode',
        deadline: null,
        topic: null,
        errorCode: null,
        errorMessage: null
      }), Buffer.from('{')]).map(fakeMessagePart);
  const router = {
    reply() {
      return captureMultipart(replies);
    }
  };

  await dispatcher.dispatch(
    {
      parts,
      routingId: 'client-1',
      replyToken: {}
    },
    router
  );
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(handlerInvocations, 0);
  assert.equal(replies.length, 1);
  const replyEnvelope = decodeClientServerEnvelope(replies);
  assert.equal(replyEnvelope.header.kind, 5);
  assert.equal(replyEnvelope.header.correlationId, 'corr-decode');
  assert.match(replyEnvelope.header.errorMessage, /PayloadDecodeFailed/);
  await telemetry.observed();
  assert.equal(events.length, 1);
  assert.equal(events[0].surface, 'channel');
  assert.equal(events[0].messageKind, 'request');
  assert.equal(events[0].outcome, 'failed');
  assert.equal(events[0].reason, 'decode_error');
  assert.equal(events[0].action, 'reply_error');
  assert.equal(events[0].packetName, 'BrokenReq');
  assert.equal(events[0].channelName, 'api');
  assert.equal(events[0].correlationId, 'corr-decode');
  assert.equal(events[0].errorType, 'ZLinkFrameworkException');
  assert.match(events[0].errorMessage, /PayloadDecodeFailed/);
  assert.equal(runtimeFailures.length, 0);

  replies.length = 0;
  await dispatcher.dispatch(
    {
      parts: encodeClientServerEnvelope(
        {
          kind: 1,
          channelName: 'api',
          messageName: 'KnownReq',
          contentType: 'application/json',
          correlationId: 'corr-after-decode',
          deadline: null,
          topic: null,
          errorCode: null,
          errorMessage: null
        },
        { value: 'after-decode-error' }
      ).map(fakeMessagePart),
      routingId: 'client-1',
      replyToken: {}
    },
    router
  );
  const afterEnvelope = decodeClientServerEnvelope(replies);
  assert.equal(afterEnvelope.header.kind, 2);
  assert.deepEqual(afterEnvelope.body, { value: 'known:after-decode-error' });
});

test('ZLinkChannelRequestDispatcher submits error replies directly to the completion lane', async () => {
  const replies = [];
  const dispatcher = new framework.ZLinkChannelRequestDispatcher({
    channelName: 'api',
    dispatchErrors: noDispatchErrorReporter(),
    handlers: new Map([
      [
        'ThrowReq',
        {
          handler: {
            handle() {
              throw new Error('deterministic handler failure');
            }
          }
        }
      ]
    ]),
    sendHandlers: new Map()
  });
  const router = {
    attempts: 0,
    routingId: undefined,
    replyToken: undefined,
    reply(routingId, replyToken) {
      this.attempts += 1;
      this.routingId = routingId;
      this.replyToken = replyToken;
      return captureMultipart(replies);
    }
  };

  const replyToken = {};
  await dispatcher.dispatch(
    {
      parts: encodeClientServerEnvelope(
        {
          kind: 1,
          channelName: 'api',
          messageName: 'ThrowReq',
          contentType: 'application/json',
          correlationId: 'corr-backpressured-error',
          deadline: null,
          topic: null,
          errorCode: null,
          errorMessage: null
        },
        { value: 'boom' }
      ).map(fakeMessagePart),
      routingId: 'client-1',
      replyToken
    },
    router
  );

  assert.equal(router.attempts, 1);
  assert.equal(router.routingId, 'client-1');
  assert.equal(router.replyToken, replyToken);
  assert.equal(replies.length, 1);
  const replyEnvelope = decodeClientServerEnvelope(replies);
  assert.equal(replyEnvelope.header.kind, 5);
  assert.equal(replyEnvelope.header.correlationId, 'corr-backpressured-error');
  assert.equal(replyEnvelope.header.errorMessage, 'The request failed.');
});

test('self-RID RouteMesh waits on the shared application job queue without local backpressure', async () => {
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration({
      applicationJobQueue: { maxQueuedApplicationJobs: 1n }
    })
  });
  const scheduled = [];
  let handled = 0;
  let releaseFirstHandler;
  const firstHandlerGate = new Promise((resolve) => {
    releaseFirstHandler = resolve;
  });
  host.admission.register('mesh');
  host.executionState = {
    abortController: new AbortController(),
    taskRunner: {
      runDetached(_name, callback) {
        scheduled.push(callback);
      }
    }
  };
  host.channelRuntime = {
    canDispatchLocalMeshRoute: () => true,
    async dispatchLocalMeshRoute() {
      handled += 1;
      if (handled === 1) await firstHandlerGate;
    }
  };
  Object.assign(hostMesh, {
    meshNode: () => ({ status: () => ({ routingId: zlink.RoutingId.from('self-node') }) }),
    meshCompletionTable: () => undefined
  });

  const first = host.routeTransport.submit('mesh', 'self-node', 'Notice', { sequence: 1 });
  assert.deepEqual(await first, { status: ZLinkSubmitStatus.Submitted });
  assert.equal(scheduled.length, 1);

  const second = host.routeTransport.submit('mesh', 'self-node', 'Notice', { sequence: 2 });
  assert.deepEqual(await second, { status: ZLinkSubmitStatus.Submitted });
  assert.equal(scheduled.length, 2);

  const third = host.routeTransport.submit('mesh', 'self-node', 'Notice', { sequence: 3 });
  assert.deepEqual(await third, { status: ZLinkSubmitStatus.Submitted });
  assert.equal(scheduled.length, 3);

  const firstDispatch = scheduled.shift()();
  await waitUntil(() => handled === 1);
  // Only job memory holds a same-host job back; the job count does not.
  const memory = holdJobMemory(host.applicationJobQueue);
  const secondDispatch = scheduled.shift()();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(handled, 1);
  assert.equal(host.status.capacity.applicationJobQueue.capacityWaiters, 1n);
  memory.releaseAfterInternalProcessing();
  await waitUntil(() => handled === 2);
  releaseFirstHandler();
  await Promise.all([firstDispatch, secondDispatch]);
  assert.equal(scheduled.length, 1);
  await scheduled.shift()();
  assert.equal(scheduled.length, 0);

  const recovered = host.routeTransport.submit('mesh', 'self-node', 'Notice', { sequence: 4 });
  assert.deepEqual(await recovered, { status: ZLinkSubmitStatus.Submitted });
  assert.equal(scheduled.length, 1);
  await scheduled.shift()();
  assert.equal(handled, 4);
  assert.equal(host.status.capacity.applicationJobQueue.permitsInUse, 0n);
});

test('DERR-009 ZLinkChannelRequestDispatcher writes structured dispatch errors to the logger provider', async () => {
  await telemetry.observed();
  telemetry.reset();
  const events = telemetry.records;
  const dispatcher = new framework.ZLinkChannelRequestDispatcher({
    channelName: 'api',
    dispatchErrors: dispatchErrorReporter(),
    handlers: new Map([
      [
        'DecodeReq',
        {
          handler: {
            handle() {
              return { value: 'unexpected' };
            }
          }
        }
      ],
      [
        'ThrowReq',
        {
          handler: {
            handle() {
              throw new Error('DERR-007 handler exception');
            }
          }
        }
      ]
    ]),
    sendHandlers: new Map()
  });
  const router = {
    reply() {
      return captureMultipart([]);
    }
  };

  await dispatcher.dispatch(
    {
      parts: encodeClientServerEnvelope(
        {
          kind: 1,
          channelName: 'api',
          messageName: 'MissingReq',
          contentType: 'application/json',
          correlationId: 'corr-missing',
          deadline: null,
          topic: null,
          errorCode: null,
          errorMessage: null
        },
        { value: 'missing' }
      ).map(fakeMessagePart),
      routingId: 'client-1',
      replyToken: {}
    },
    router
  );
  await dispatcher.dispatch(
    {
      parts: channelRecord([encodeChannelHeader({
            flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
            flowOrigin: 1,
            kind: 1,
            channelName: 'api',
            messageName: 'DecodeReq',
            contentType: 'application/json',
            correlationId: 'corr-decode',
            deadline: null,
            topic: null,
            errorCode: null,
            errorMessage: null
          }), Buffer.from('{')]).map(fakeMessagePart),
      routingId: 'client-1',
      replyToken: {}
    },
    router
  );
  await dispatcher.dispatch(
    {
      parts: encodeClientServerEnvelope(
        {
          kind: 1,
          channelName: 'api',
          messageName: 'ThrowReq',
          contentType: 'application/json',
          correlationId: 'corr-throw',
          deadline: null,
          topic: null,
          errorCode: null,
          errorMessage: null
        },
        { value: 'boom' }
      ).map(fakeMessagePart),
      routingId: 'client-1',
      replyToken: {}
    },
    router
  );
  await telemetry.observed();
  assert.equal(events.length, 3);
  assert.deepEqual(
    events.map((event) => event.eventId),
    ['zlink.dispatch_error', 'zlink.dispatch_error', 'zlink.dispatch_error']
  );
  assert.deepEqual(
    events.map((event) => event.reason),
    ['no_handler', 'decode_error', 'handler_exception']
  );
  assert.deepEqual(
    events.map((event) => event.packetName),
    ['MissingReq', 'DecodeReq', 'ThrowReq']
  );
  assert.equal(events[1].correlationId, 'corr-decode');
});

test('channel dispatch failures emit one logger-provider record per failure', async () => {
  await telemetry.observed();
  telemetry.reset();
  const reporter = noDispatchErrorReporter();
  reporter.report({
    surface: 'channel',
    messageKind: 'send',
    reason: 'no_handler',
    action: 'drop',
    packetName: 'MissingSend'
  });
  reporter.report({
    surface: 'channel',
    messageKind: 'send',
    reason: 'decode_error',
    action: 'drop',
    packetName: 'BrokenPublish'
  });
  reporter.report({
    surface: 'channel',
    messageKind: 'send',
    reason: 'handler_exception',
    action: 'drop',
    packetName: 'ThrowingPublish',
    error: new Error('application failure')
  });

  await telemetry.observed();
  assert.equal(telemetry.records.length, 3);
  assert.deepEqual(
    telemetry.records.map((event) => event.packetName),
    ['MissingSend', 'BrokenPublish', 'ThrowingPublish']
  );
  assert.equal(telemetry.records[2].reason, 'handler_exception');
});

async function recvRouterMessage(router) {
  const deadline = Date.now() + 1000;
  while (Date.now() < deadline) {
    const received = new zlink.Received();
    if (router.recv(received, zlink.RecvFlags.DontWait)) {
      return received;
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.fail('router did not receive request');
}

async function recvRoutedEnvelopeMessage(router) {
  const deadline = Date.now() + 1000;
  while (Date.now() < deadline) {
    const received = new zlink.Received();
    if (router.recv(received, zlink.RecvFlags.DontWait)) {
      if (received.parts.length >= 2 && received.parts[0].data().length > 0) {
        return received;
      }
      received.close();
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.fail('router did not receive routed envelope');
}

/** The endpoint a started runtime's RouteMesh node bound and advertises. */
function boundMeshEndpoint(runtime) {
  return runtime.requireMeshNode(undefined).status().localEndpoint;
}

async function startRouteMeshPeer(mode, bind, peer) {
  const child = fork(
    path.join(__dirname, 'helpers', 'route-mesh-peer.js'),
    [JSON.stringify({ mode, bind, peer })],
    { stdio: ['ignore', 'pipe', 'pipe', 'ipc'] }
  );
  let stderr = '';
  const queued = [];
  const waiters = [];
  child.stderr.on('data', (chunk) => {
    stderr += chunk.toString();
  });
  child.on('message', (message) => {
    const waiterIndex = waiters.findIndex((waiter) => waiter.type === message?.type);
    if (waiterIndex >= 0) {
      const [waiter] = waiters.splice(waiterIndex, 1);
      waiter.resolve(message);
      return;
    }
    if (message?.type === 'error') {
      const error = new Error(message.message);
      for (const waiter of waiters.splice(0)) waiter.reject(error);
      return;
    }
    queued.push(message);
  });
  child.on('exit', (code, signal) => {
    if (code === 0 && waiters.length === 0) return;
    const error = new Error(
      `RouteMesh peer exited code=${code} signal=${signal}.${stderr.length === 0 ? '' : `\n${stderr}`}`
    );
    for (const waiter of waiters.splice(0)) waiter.reject(error);
  });

  const next = (type, timeoutMs = 10000) => {
    const queuedIndex = queued.findIndex((message) => message?.type === type);
    if (queuedIndex >= 0) {
      return Promise.resolve(queued.splice(queuedIndex, 1)[0]);
    }
    return new Promise((resolve, reject) => {
      const waiter = { type, resolve, reject };
      waiters.push(waiter);
      const timer = setTimeout(() => {
        const index = waiters.indexOf(waiter);
        if (index >= 0) waiters.splice(index, 1);
        reject(
          new Error(
            `Timed out waiting for RouteMesh peer '${type}'.${stderr.length === 0 ? '' : `\n${stderr}`}`
          )
        );
      }, timeoutMs);
      waiter.resolve = (message) => {
        clearTimeout(timer);
        resolve(message);
      };
      waiter.reject = (error) => {
        clearTimeout(timer);
        reject(error);
      };
    });
  };

  await next('ready');
  return {
    send(message) {
      child.send(message);
    },
    next,
    async stop() {
      if (child.exitCode !== null || child.signalCode !== null) return;
      child.send({ type: 'stop' });
      await once(child, 'exit');
    }
  };
}

async function waitForRouteMeshPeerReady(runtime, meshName, peerRid) {
  for (;;) {
    const status = runtime.routeMeshRuntime.snapshot(meshName);
    if (
      status.peers.some(
        (peer) => String(peer.nodeRid) === peerRid && peer.state === framework.ZLinkPeerState.Ready
      )
    )
      return;
    await new Promise((resolve) => setImmediate(resolve));
  }
}

function createScaleoutProvider(locationStore, bindEndpoint, providerId, routingId) {
  const evidence = [];
  const registration = framework.createFrameworkRegistration({
    locations: { storeInstance: locationStore, options: scaleoutLocationOptions() },
    channels: {
      'scaleout-api': {
        server: {
          bind: bindEndpoint,
          routingId
        },
        requestHandlers: [
          {
            packetName: 'ScaleoutProbe',
            handler: {
              handle(payload) {
                evidence.push(payload.requestId);
                return {
                  requestId: payload.requestId,
                  providerId
                };
              }
            }
          }
        ]
      }
    }
  });
  return {
    evidence,
    runtime: new framework.ZLinkFrameworkRuntimeHost({ registration })
  };
}

function createRoundRobinServer(bindEndpoint, serverId) {
  const evidence = [];
  const registration = framework.createFrameworkRegistration({
    channels: {
      'round-robin': {
        server: { bind: bindEndpoint, routingId: serverId },
        requestHandlers: [
          {
            packetName: 'RoundRobinProbe',
            handler: {
              handle(payload, context) {
                assert.equal(context.channelName, 'round-robin');
                assert.equal(context.packetName, 'RoundRobinProbe');
                evidence.push(payload.requestId);
                return { requestId: payload.requestId, serverId };
              }
            }
          }
        ]
      }
    }
  });
  return {
    serverId,
    evidence,
    runtime: new framework.ZLinkFrameworkRuntimeHost({ registration })
  };
}

function countBy(values) {
  const counts = {};
  for (const value of values) {
    counts[value] = (counts[value] ?? 0) + 1;
  }
  return counts;
}

function assertRoundRobinCounts(counts) {
  assert.deepEqual(counts, {
    'server-a': 30,
    'server-b': 30,
    'server-c': 30
  });
}

async function createScaleoutClientApp(locationStore) {
  class ScaleoutClientModule {}
  const builder = nestjs.zlinkFramework().addLocationStore(locationStore);
  const options = scaleoutLocationOptions();
  builder
    .configureLocations()
    .pollingIntervalMs(options.pollingIntervalMs)
    .ownerLeaseRenewIntervalMs(options.ownerLeaseRenewIntervalMs)
    .ownerLeaseTtlMs(options.ownerLeaseTtlMs);
  builder.addClientServerChannel('scaleout-api').client();
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())]
  })(ScaleoutClientModule);
  return NestFactory.createApplicationContext(ScaleoutClientModule, { logger: false });
}

function scaleoutLocationOptions() {
  return {
    pollingIntervalMs: 20,
    ownerLeaseRenewIntervalMs: 5000,
    ownerLeaseTtlMs: 30000
  };
}

function requestScaleoutProbe(client, requestId) {
  return withAbortTimeout(
    (signal) =>
      client
        .requestToChannel('scaleout-api', typedPacket('ScaleoutProbe', { requestId }))
        .timeout(10_000)
        .submit(signal),
    15_000,
    `scaleout probe ${requestId}`
  );
}

async function runScaleoutTrafficBatch(clients, label, count) {
  const traffic = {
    completedRequestIds: [],
    observedProviders: new Set()
  };
  for (let index = 0; index < count; index += 1) {
    const client = clients[index % clients.length];
    const requestId = `${label}-${index}`;
    const reply = await requestScaleoutProbe(client, requestId);
    traffic.completedRequestIds.push(requestId);
    traffic.observedProviders.add(reply.providerId);
  }
  return traffic;
}

async function waitForScaleoutTrafficProviders(clients, label, providers) {
  const deadline = Date.now() + 5000;
  const traffic = {
    completedRequestIds: [],
    observedProviders: new Set()
  };
  let index = 0;
  while (Date.now() < deadline) {
    const client = clients[index % clients.length];
    const requestId = `${label}-${index}`;
    index += 1;
    const reply = await requestScaleoutProbe(client, requestId);
    traffic.completedRequestIds.push(requestId);
    traffic.observedProviders.add(reply.providerId);
    if (providers.every((provider) => traffic.observedProviders.has(provider))) {
      return traffic;
    }
  }
  assert.fail(
    `HAR-007 classification-required labels=core-capi,bindings,framework,sample,harness: transition traffic did not observe providers ${providers.join(',')}`
  );
}

function scaleoutPeer(owner, nodeRid, endpoint) {
  return {
    channelName: 'scaleout-api',
    serverRid: zlink.RoutingId.from(nodeRid),
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    endpoint,
    weight: 100,
    state: framework.ZLinkFrameworkRuntimeState.Serving,
    securityIdentity: 'scaleout',
    ownerId: owner.ownerId,
    leaseGeneration: owner.leaseGeneration,
    updatedAt: new Date(0)
  };
}

function assertRequestIdsHandledOnce(requestIds, ...providers) {
  for (const requestId of requestIds) {
    const count = providers.reduce(
      (sum, provider) =>
        sum + provider.evidence.filter((observed) => observed === requestId).length,
      0
    );
    assert.equal(count, 1, `${requestId} should be handled exactly once`);
  }
}

async function waitForReadyEndpoints(store, endpoints) {
  const expected = new Set(endpoints);
  await waitForScaleoutPeers(store, (entries) =>
    [...expected].every((endpoint) => entries.some((entry) => entry.endpoint === endpoint))
  );
}

async function waitUntilEndpointIsNotReady(store, endpoint) {
  await waitForScaleoutPeers(store, (entries) =>
    entries.every((entry) => entry.endpoint !== endpoint)
  );
}

async function waitForSingleReadyEndpoint(store, routingId, endpoint) {
  await waitForScaleoutPeers(
    store,
    (entries) =>
      entries.length === 1 &&
      String(entries[0].serverRid) === routingId &&
      entries[0].endpoint === endpoint,
    routingId
  );
}

async function waitForScaleoutPeers(store, predicate, routingId) {
  const deadline = Date.now() + 5000;
  let lastEntries = [];
  while (Date.now() < deadline) {
    const page = await store.listClientServers('scaleout-api', { pageSize: 1000 });
    lastEntries = page.items.filter(
      (entry) => routingId === undefined || String(entry.serverRid) === routingId
    );
    if (predicate(lastEntries)) {
      return lastEntries;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  assert.fail(
    `HAR-007 classification-required labels=core-capi,bindings,framework,sample,harness: location peers did not converge: ${JSON.stringify(lastEntries)}`
  );
}

async function waitFor(predicate, label) {
  const deadline = Date.now() + 1000;
  while (Date.now() < deadline) {
    if (predicate()) {
      return;
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.fail(`${label} did not complete`);
}

async function waitForMonitorConnectionReady(monitor, label) {
  const deadline = Date.now() + 1000;
  while (Date.now() < deadline) {
    try {
      const event = monitor.recv(zlink.RecvFlags.DontWait);
      if (event?.event === zlink.MonitorEventType.ConnectionReady) {
        return;
      }
    } catch (error) {
      if (!(error instanceof zlink.RecvError && error.result === zlink.RecvResult.NoData)) {
        throw error;
      }
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.fail(`${label} did not complete`);
}

async function publishUntilCommonFanoutSequence(fanout, _topic, first, second, third) {
  const deadline = Date.now() + 3000;
  let sequence = 0;
  while (Date.now() < deadline) {
    const common = commonFanoutSequence(first, second, third);
    if (common !== undefined) {
      return common;
    }
    await fanout
      .publish('events', typedPacket('ProfileChanged', { sequence, profileId: `p${sequence}` }))
      .submit();
    sequence += 1;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  const common = commonFanoutSequence(first, second, third);
  if (common !== undefined) {
    return common;
  }
  assert.fail(
    `fanout sequence did not reach all subscribers: first=${JSON.stringify(first)}, second=${JSON.stringify(second)}, third=${JSON.stringify(third)}`
  );
}

async function publishUntilHandled(fanout, channelName, _topic, packetName, payload, predicate) {
  const deadline = Date.now() + 3000;
  while (Date.now() < deadline) {
    await fanout.publish(channelName, typedPacket(packetName, payload)).submit();
    if (predicate()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.fail(`publish handler evidence did not appear for ${channelName}:${packetName}`);
}

function commonFanoutSequence(first, second, third) {
  const secondSequences = new Set(second.map((call) => call.payload.sequence));
  const thirdSequences = new Set(third.map((call) => call.payload.sequence));
  return first
    .map((call) => call.payload.sequence)
    .find((sequence) => secondSequences.has(sequence) && thirdSequences.has(sequence));
}

//  surface 기본값은 channel이다. Classic fanout subscriber의 handler 부재는
//  surface=classic_fanout, message_kind=send로 기록한다 — Message flow tracing 3.1과
//  그 뒤의 Classic fanout 규정. message_kind 허용 값에 publish는 없다.
function hasDispatchEvent(
  events,
  messageKind,
  reason,
  action,
  packetName,
  channelName,
  surface = 'channel'
) {
  return events.some(
    (event) =>
      event.surface === surface &&
      event.messageKind === messageKind &&
      event.outcome === 'failed' &&
      event.reason === reason &&
      event.action === action &&
      event.packetName === packetName &&
      event.channelName === channelName
  );
}

async function publishUntilSubscribed(fanout, subscriber, received, _topic, packetName, payload) {
  const deadline = Date.now() + 1000;
  while (Date.now() < deadline) {
    await fanout.publish('events', typedPacket(packetName, payload)).submit();
    try {
      if (subscriber.subscribe(received)) {
        return;
      }
    } catch (error) {
      if (!(error instanceof zlink.RecvError && error.result === zlink.RecvResult.NoData)) {
        throw error;
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.fail('fanout pub/sub socket proof did not receive a publish before timeout');
}

function subscribeMaybe(socket, received) {
  try {
    return socket.subscribe(received, zlink.RecvFlags.DontWait);
  } catch (error) {
    if (error instanceof zlink.RecvError && error.result === zlink.RecvResult.NoData) {
      return false;
    }
    throw error;
  }
}

function decodeClientServerEnvelope(parts) {
  const [head, payload] = channelFields(parts);
  return {
    header: decodeProtobufChannelHeader(head),
    body: JSON.parse(payload.toString())
  };
}

function encodeClientServerEnvelope(header, body) {
  return channelRecord(encodeDotnetEnvelope(header, body));
}

function decodeDotnetEnvelope(parts) {
  assert.equal(parts.length, 2);
  return {
    header: decodeProtobufChannelHeader(parts[0].data()),
    body: JSON.parse(parts[1].data().toString())
  };
}

function encodeDotnetEnvelope(header, body) {
  return [
    encodeChannelHeader({
      flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
      flowOrigin: 1,
      ...header
    }),
    Buffer.from(JSON.stringify(body))
  ];
}

function appendMultipart(operation, parts) {
  let current = operation.message(parts[0]);
  for (let index = 1; index < parts.length; index++) {
    current = current.message(parts[index]);
  }
  return current;
}

function submitRawReplyMultipart(operation, parts) {
  appendMultipart(operation, parts).submit();
}

async function submitAsyncMultipart(operation, parts) {
  await appendMultipart(operation, parts).submit().admitted;
}

function noDispatchErrorReporter() {
  return new framework.ZLinkDispatchErrorReporter();
}

function dispatchErrorReporter() {
  return new framework.ZLinkDispatchErrorReporter({
    diagnostics: {
      messageFlow: 'errors',
      sampleRate: 1,
      includeMessageSizes: false
    },
    liveMode: { mode: 'errors' }
  });
}

function captureMultipart(parts) {
  return {
    message(part) {
      parts.push(fakeMessagePart(part));
      return this;
    },
    submit() {}
  };
}

function captureRawMultipart(parts, submit = async () => undefined) {
  return {
    message(part) {
      parts.push(part);
      return this;
    },
    // 바인딩 계약: submit()은 제출 스냅샷을 돌려주고 admission은 .admitted다.
    // admission 전 terminal 실패도 .admitted로 전달된다(bindings-node G4).
    submit: () => ({
      admitted: (async () => {
        await submit();
      })()
    })
  };
}

function spotForwardRecord(label, submit) {
  return {
    closed: false,
    parts: [fakeMessagePart(Buffer.from(label))],
    routingId: 'source-node',
    spotId: `spot-${label}`,
    replyToken: null,
    send() {
      return captureRawMultipart([], submit);
    },
    close() {
      this.closed = true;
    }
  };
}

function submitRequestMultipart(operation, parts) {
  let current = operation.message(parts[0]);
  for (let index = 1; index < parts.length; index++) {
    current = current.message(parts[index]);
  }
  return current.timeout(1000).submit().reply;
}

function withTimeout(promise, timeoutMs, label) {
  let timeout;
  const guard = new Promise((_, reject) => {
    timeout = setTimeout(() => reject(new Error(`${label} timed out`)), timeoutMs);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timeout));
}

function withAbortTimeout(action, timeoutMs, label) {
  const controller = new AbortController();
  let timeout;
  const guard = new Promise((_, reject) => {
    timeout = setTimeout(() => {
      controller.abort();
      reject(new Error(`${label} timed out`));
    }, timeoutMs);
  });
  return Promise.race([action(controller.signal), guard]).finally(() => {
    clearTimeout(timeout);
    controller.abort();
  });
}

async function assertAborted(action) {
  await assert.rejects(
    action,
    (error) => error instanceof Error && error.message === 'The operation was aborted.'
  );
}

function assertAbortedSync(action) {
  assert.throws(
    action,
    (error) => error instanceof Error && error.message === 'The operation was aborted.'
  );
}

function createMultipartSubmitOperation() {
  return {
    message() {
      return this;
    },
    async submit() {}
  };
}

function createMultipartRequestOperation(overrides = {}) {
  return {
    message() {
      return this;
    },
    timeout() {
      return this;
    },
    async submit() {
      return [];
    },
    ...overrides
  };
}

function fakeRuntimeBackendAdapterFactory(calls, router) {
  return {
    createChannelAdapter() {
      return {
        createContext() {
          calls.push('context:create');
          return {
            nativeInstance: {},
            configureCoreHwm() {},
            getCoreHwmBudgetSnapshot() {
              return { resolvedMemoryLimitBytes: 0n };
            },
            resetCoreHwmBudgetMetrics() {},
            shutdown() {
              calls.push('context:shutdown');
            },
            async dispose() {
              calls.push('context:dispose');
            }
          };
        },
        createRouterSocket() {
          return router;
        },
        createReadablePoller() {
          return readyPoller();
        }
      };
    },
    createMonitoringAdapter() {
      return {
        openSocketMonitor() {
          return {
            nativeInstance: {},
            onEvent() {},
            recv() {
              return null;
            },
            async dispose() {}
          };
        }
      };
    }
  };
}

function fakeRuntimeRouter(calls, received) {
  let nextReceived = received;
  return {
    nativeInstance: {},
    peerWeight: 0,
    sendHighWaterMark: 0,
    receiveHighWaterMark: 0,
    sendTimeoutMs: 0,
    maxMessageSize: 0,
    disposed: false,
    setReceiveFlowState() {},
    setChannelName(channelName) {
      calls.push(`router:setChannelName:${channelName}`);
    },
    setRoutingId(routingId) {
      calls.push(`router:setRoutingId:${routingId}`);
    },
    bind(endpoint) {
      calls.push(`router:bind:${endpoint}`);
    },
    connect(endpoint) {
      calls.push(`router:connect:${endpoint}`);
    },
    disconnect(endpoint) {
      calls.push(`router:disconnect:${endpoint}`);
    },
    recv() {
      const current = nextReceived;
      nextReceived = undefined;
      return current;
    },
    send() {
      return true;
    },
    request() {
      return true;
    },
    sendToSpot() {
      return true;
    },
    requestToSpot() {
      return true;
    },
    reply() {
      if (this.disposed) {
        throw new Error('router replied after dispose');
      }
      calls.push('router:reply');
      return captureMultipart([]);
    },
    async dispose() {
      this.disposed = true;
      calls.push('router:dispose');
    }
  };
}

function fakeContext() {
  return {
    nativeInstance: {},
    shutdown() {},
    async dispose() {}
  };
}

async function waitUntil(predicate, timeoutMs = 1000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  throw new Error('Timed out waiting for condition.');
}

function fakeChannelAdapter({ dealer, router }) {
  if (dealer?.request) dealer.request = physicalRequest(dealer.request);
  if (router?.request) router.request = physicalRequest(router.request);

  return {
    createDealerSocket() {
      return dealer;
    },
    createPublisherSocket() {
      throw new Error('publisher not used');
    },
    createRouterSocket() {
      if (router === undefined) {
        throw new Error('router not used');
      }
      return router;
    },
    createReadablePoller() {
      return readyPoller();
    }
  };
}

function readyPoller() {
  let ready = true;
  return {
    wait() {
      return ready;
    },
    waitForReadable() {
      return new Promise((resolve) =>
        setImmediate(() => {
          ready = true;
          resolve(true);
        })
      );
    },
    markDrained() {
      ready = false;
    },
    dispose() {
      ready = false;
    }
  };
}

function fakeBackpressuredDealer() {
  return {
    nativeInstance: {},
    sendHighWaterMark: 1000,
    sendTimeoutMs: -1,
    writable: false,
    sendAttempts: 0,
    requestAttempts: 0,
    sentParts: undefined,
    replyParts: undefined,
    setChannelName(channelName) {
      this.channelName = channelName;
    },
    connect(endpoint) {
      this.endpoint = endpoint;
    },
    async send(parts) {
      this.sendAttempts++;
      if (!this.writable) {
        throw new Error('dealer is not connected');
      }
      this.sentParts = parts.map(fakeMessagePart);
    },
    async request(parts) {
      this.requestAttempts++;
      if (!this.writable) {
        throw new Error('dealer is not connected');
      }
      void parts;
      return this.replyParts;
    },
    async dispose() {}
  };
}

function fakeRouteRouter(options = {}) {
  return {
    nativeInstance: {},
    sendHighWaterMark: 1000,
    sendTimeoutMs: -1,
    writable: true,
    requestAttempts: 0,
    recvAttempts: 0,
    recvQueue: [],
    setReceiveFlowState() {},
    setChannelName(channelName) {
      this.channelName = channelName;
    },
    setRoutingId(routingId) {
      this.routingId = routingId;
    },
    bind(endpoint) {
      this.endpoint = endpoint;
    },
    connect(endpoint) {
      this.connectedEndpoint = endpoint;
    },
    attachDiscovery(discovery) {
      this.discovery = discovery;
    },
    request(_targetNodeRid, _parts, timeoutMs) {
      this.requestAttempts++;
      return options.acceptWithoutReply === true
        ? new Promise((_, reject) =>
            setTimeout(() => reject(new Error('binding request timed out')), timeoutMs ?? 30)
          )
        : Promise.reject(new Error('Route channel is not connected'));
    },
    recv() {
      this.recvAttempts++;
      return this.recvQueue.shift();
    },
    async dispose() {}
  };
}

function fakeMessagePart(part) {
  const payload = Buffer.from(
    part instanceof Uint8Array || typeof part === 'string' ? part : part.data()
  );
  return {
    data() {
      return payload;
    },
    size() {
      return payload.byteLength;
    },
    close() {}
  };
}
function physicalRequest(work) {
  return function (...args) {
    const receiver = args.at(-1);
    const result = work.apply(this, args);
    if (typeof receiver?.operationCompleted !== 'function') return result;
    const entry = args.at(-2);
    void Promise.resolve(result).then(
      (value) => receiver.operationCompleted(entry.id, value, undefined),
      (error) => receiver.operationFailed(entry.id, error, undefined)
    );
    return entry.promise;
  };
}

// Provider bootstrap is test setup; message handling itself never waits for it.
test.beforeEach(async () => telemetry.observed());
test.after(() => telemetry.close());

test('RouteMesh Channel send reuses the completed Promise after immediate admission', async () => {
  const registration = meshChannelRegistration('mesh', 'api');
  let submissions = 0;
  const transport = new framework.ZLinkRuntimeRouteTransport(
    () => undefined,
    undefined,
    () => ({
      meshNode: () => ({
        sendToChannel() {
          submissions++;
          return 0;
        }
      })
    })
  );
  const client = new framework.DefaultZLinkRouteClient(registration, transport);
  const first = client.sendToChannel('api', typedPacket('Notice', { id: 1 })).submit();
  const second = client.sendToChannel('api', typedPacket('Notice', { id: 2 })).submit();
  assert.equal(await first, undefined);
  assert.equal(await second, undefined);
  assert.equal(submissions, 2);
  assert.equal(first, second);
});

test('RouteMesh Channel send packs the envelope only for a mesh node that declares the capability', async () => {
  const registration = meshChannelRegistration('mesh', 'api');
  const received = [];
  const node = (capable) => ({
    ...(capable ? { acceptsPackedChannelFrames: true } : {}),
    sendToChannel(_channel, parts) {
      received.push({ capable, count: parts.length });
      return 0;
    }
  });
  for (const capable of [true, false]) {
    const transport = new framework.ZLinkRuntimeRouteTransport(
      () => undefined,
      undefined,
      () => ({ meshNode: () => node(capable) })
    );
    const client = new framework.DefaultZLinkRouteClient(registration, transport);
    await client.sendToChannel('api', typedPacket('Notice', { id: 1 })).submit();
  }
  assert.deepEqual(received, [
    { capable: true, count: 1 },
    { capable: false, count: 2 }
  ]);
});

test('remote Channel requests decode protobuf replies with an optional reply class', async (t) => {
  const { root } = require('protobufjs').parse('syntax = "proto3"; message Reply { string value = 1; }');
  const Reply = root.lookupType('Reply').ctor;
  const { ZLinkSpotSerialTurnExecutor } = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
  const serial = new ZLinkSpotSerialTurnExecutor(true);
  class ProtobufQuery {}
  class DefaultQuery {}
  class JsonQuery {}
  class OtherReply {}
  const server = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration({
      channels: {
        play: {
          server: { bind: 'tcp://127.0.0.1:0' },
          requestHandlers: [
            {
              packetName: 'ProtobufQuery',
              messageType: { type: ProtobufQuery },
              handler: { handle: () => Reply.create({ value: 'protobuf' }) }
            },
            {
              packetName: 'DefaultQuery',
              messageType: { type: DefaultQuery },
              handler: { handle: () => Reply.create() }
            },
            {
              packetName: 'JsonQuery',
              messageType: { type: JsonQuery },
              handler: { handle: () => ({ value: 'json' }) }
            }
          ]
        }
      }
    })
  });
  await server.start();
  const registration = framework.createFrameworkRegistration({
    channels: {
      play: { client: { manualConnections: [server.getListenerStatus('clientServer', 'play').endpoint] } }
    }
  });
  const runtime = new framework.ZLinkFrameworkRuntimeHost({ registration });
  try {
    await runtime.start();
    await waitForClientServerTargets(runtime.clientServerRuntime, 'play', 1);
    const client = new framework.DefaultZLinkChannelClient(registration, runtime.channelTransport);
    const call = () => client.requestToChannel('play', new ProtobufQuery()).timeout(1000);
    const typeMismatch = (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.TypeMismatch &&
      error.message.includes('protobuf reply needs submit(ReplyClass)');
    await assert.rejects(call().submit(), typeMismatch);
    await assert.rejects(call().submit(new AbortController().signal), typeMismatch);
    await assert.rejects(call().submit(OtherReply), typeMismatch);
    for (const reply of [
      await call().submit(Reply),
      await serial.execute(() => call().yield(Reply))
    ]) {
      assert.ok(reply instanceof Reply);
      assert.equal(reply.value, 'protobuf');
    }
    await assert.rejects(call().submit(Reply, AbortSignal.abort()), { name: 'AbortError' });
    assert.deepEqual(await client.requestToChannel('play', new JsonQuery()).submit(), { value: 'json' });
    await assert.rejects(
      client.requestToChannel('play', new JsonQuery()).submit(Reply),
      (error) =>
        error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError &&
        /cannot decode Protobuf message 'Reply'.*reply arrived as JSON/.test(error.message)
    );
    const defaultCall = () => client.requestToChannel('play', new DefaultQuery()).timeout(1000);
    await t.test('empty protobuf reply decodes as a default Reply instance', async () => {
      assert.equal(Reply.encode(Reply.create()).finish().length, 0);
      const reply = await defaultCall().submit(Reply);
      assert.ok(reply instanceof Reply);
      assert.equal(reply.value, '');
    });
    await t.test('empty protobuf reply requires a protobuf reply class', async () => {
      await assert.rejects(defaultCall().submit(), typeMismatch);
      await assert.rejects(defaultCall().submit(OtherReply), typeMismatch);
    });
  } finally {
    serial.closeAdmission();
    await runtime.stop();
    await server.stop();
  }
});
