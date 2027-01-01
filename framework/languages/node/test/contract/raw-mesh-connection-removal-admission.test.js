// SPDX-License-Identifier: Elastic-2.0
'use strict';

const { serviceRecord } = require('./helpers/framework-record');
const assert = require('node:assert/strict');
const test = require('node:test');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const {
  SubmitResult,
  ZLinkBackendResultError
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  encodeRouteMeshAdmission,
  serviceRecordCommand
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  decodeServiceWireRecord,
  encodeServiceRecord
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');

// MeshNode §7.1: admission belongs to the selected route generation.

const PROBE_INTERVAL_MS = 100;
const ROUTE = 11n;
const payloadDescriptor = { packetName: 'Ping', contentType: 'application/octet-stream' };

function descriptor(nodeRoutingId) {
  return {
    meshName: 'connection-removal',
    nodeRoutingId,
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    advertisedEndpoint: `inproc://connection-removal-${nodeRoutingId}`,
    channels: [{ name: 'alpha', weight: 100 }],
    state: 'serving',
    securityIdentity: 'default',
    applicationVersion: 1n,
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    objectRole: 'server',
    placementWeight: 100,
    activeCapacityLimit: 100,
    pendingCapacityLimit: 16,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0
  };
}

const peer = descriptor('peer');

// `keepsRoute` is the peer's own connection: Core keeps the route when this node disconnects.
function fakeCore(options = {}) {
  const routes = new Map([['peer', ROUTE]]);
  const sent = [];
  const refused = [];
  const records = [];
  const disconnectedRids = [];
  let complete;
  const router = {
    setRoutingId() {},
    setReceiveFlowState() {},
    setReadableHandler() {},
    bind() {},
    localEndpoint: () => descriptor('local').advertisedEndpoint,
    connect() {},
    connectToRoutingId() {},
    disconnect() {
      options.disconnect?.();
      if (options.keepsRoute === false) routes.delete('peer');
      if (options.promote) routes.set('peer', ROUTE + 1n);
    },
    disconnectRid(rid) {
      disconnectedRids.push(rid);
      routes.delete(rid);
    },
    routesSnapshot: () =>
      [...routes].map(([routingId, routeGeneration]) => ({ routingId, routeGeneration })),
    submitSend(target, parts) {
      const command = serviceRecordCommand(decodeServiceWireRecord(parts).value);
      if (!routes.has(target)) {
        refused.push(command);
        throw new ZLinkBackendResultError('submit', SubmitResult.NotConnected, undefined, {
          phase: 'submit'
        });
      }
      sent.push(command);
      if (options.deferred === true && command === ServiceWireCommand.hello) {
        return {
          result: SubmitResult.Backpressured,
          admitted: new Promise((resolve) => {
            complete = resolve;
          })
        };
      }
      return { result: SubmitResult.Ok, admitted: Promise.resolve() };
    },
    receive: () => records.shift(),
    close() {}
  };
  const count = (list, command) => list.filter((value) => value === command).length;
  return {
    bindingPort: { createHost: () => ({ createRouter: () => router, shutdown() {}, close() {} }) },
    routes,
    disconnectedRids,
    hellos: () => count(sent, ServiceWireCommand.hello),
    rejects: () => count(sent, ServiceWireCommand.reject),
    refusedHellos: () => count(refused, ServiceWireCommand.hello),
    async completeHello() {
      complete?.();
      await new Promise(setImmediate);
    },
    // Delivers one record of the selected route through the runtime's receive turn.
    deliver(runtime, parts, extra = {}) {
      records.push({
        sourceRid: 'peer',
        sourceRoute: Buffer.from('peer'),
        routeGeneration: routes.get('peer'),
        parts,
        close() {},
        ...extra
      });
      return runtime.pumpOne();
    }
  };
}

function fixture(options = {}) {
  const core = fakeCore(options);
  const runtime = new RawServiceMeshRuntime({
    descriptor: descriptor('local'),
    probeIntervalMs: PROBE_INTERVAL_MS,
    peerAdmissionSealed: options.peerAdmissionSealed,
    onPeerDisconnected: options.onPeerDisconnected,
    applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
    bindingPort: core.bindingPort
  });
  runtime.start();
  return {
    ...core,
    runtime,
    receive: (command, remote = peer) =>
      core.deliver(runtime, serviceRecord([encodeRouteMeshAdmission(command, remote)])),
    receiveReject: () =>
      core.deliver(runtime, serviceRecord([encodeServiceRecord('reject', { reason: 2 })])),
    receiveRequest: () =>
      core.deliver(
        runtime,
        serviceRecord([
          encodeServiceRecord('nodeRequest', { correlation: 1n, payloadDescriptor }),
          Buffer.from([0])
        ]),
        { requestSeq: 1n, reply() {} }
      ),
    // Both sides connected: HELLO and ADMIT crossed in both directions.
    async becomeReady(securityIdentity) {
      runtime.connectPeerByRoutingId(peer.advertisedEndpoint, 'peer', securityIdentity, 1n);
      await runtime.observeSelectedRoutes();
      await core.completeHello();
      await this.receive(ServiceWireCommand.hello);
      await this.receive(ServiceWireCommand.admit);
    },
    removeConnection: () => runtime.disconnectPeerEndpoint(peer.advertisedEndpoint, 'peer', 1n)
  };
}

for (const deferred of [false, true]) {
  test(`MeshNode preserves admission on the selected route (deferred=${deferred})`, async () => {
    const ended = [];
    const f = fixture({ deferred, onPeerDisconnected: (...args) => ended.push(args) });
    let dispatched = 0;
    f.runtime.setServiceIngress(() => {
      dispatched++;
      return 'infrastructure';
    });
    try {
      await f.becomeReady();
      const admitted = f.runtime.topology.peer('peer');
      assert.notEqual(await f.receiveRequest(), 'dropped');
      f.removeConnection();
      assert.equal(f.runtime.isPeerRouteReady('peer'), true);
      assert.equal(f.runtime.topology.peer('peer')?.connectionId, admitted.connectionId);
      assert.notEqual(await f.receiveRequest(), 'dropped');
      assert.equal(dispatched, 2);
      assert.equal(f.hellos(), 1);
      assert.deepEqual(ended, []);
    } finally {
      f.runtime.close();
    }
  });

  test(`MeshNode follows the promoted route (deferred=${deferred})`, async (t) => {
    let now = 1000;
    t.mock.method(performance, 'now', () => now);
    const ended = [];
    const f = fixture({
      deferred,
      promote: true,
      onPeerDisconnected: (...args) => ended.push(args)
    });
    let dispatched = 0;
    f.runtime.setServiceIngress(() => {
      dispatched++;
      return 'infrastructure';
    });
    try {
      await f.becomeReady();
      assert.equal(f.runtime.isPeerRouteReady('peer'), true);
      assert.equal(f.hellos(), 1);
      now = 1040;

      f.removeConnection();
      await f.runtime.observeSelectedRoutes();
      assert.equal(f.runtime.isPeerRouteReady('peer'), false);
      assert.deepEqual(ended, [['peer', peer.advertisedEndpoint, peer.lifecycleGeneration]]);
      assert.equal(f.hellos(), 2, 'the new generation starts its own HELLO');
      await f.completeHello();
      await f.receive(ServiceWireCommand.hello, { ...peer, meshName: 'other' });
      assert.equal(f.rejects(), 1);
      await f.receiveReject();
      now = 1040 + PROBE_INTERVAL_MS - 1;
      f.runtime.tickLiveness(now);
      assert.equal(f.hellos(), 2);
      now = 1040 + PROBE_INTERVAL_MS;
      f.runtime.tickLiveness(now);
      assert.equal(f.hellos(), 3, 'the new HELLO follows the existing retry cadence');
      await f.completeHello();

      // MeshNode §7.1: the receive rule is the same before and after the new ADMIT.
      assert.equal(await f.receiveRequest(), 'dropped');
      assert.equal(dispatched, 0);

      await f.receive(ServiceWireCommand.admit);
      assert.equal(f.runtime.isPeerRouteReady('peer'), true);
      assert.equal(f.runtime.topology.peer('peer')?.connectionId, `route:${ROUTE + 1n}`);
      assert.notEqual(await f.receiveRequest(), 'dropped');
      assert.equal(dispatched, 1);

      now += PROBE_INTERVAL_MS;
      f.runtime.tickLiveness(now);
      assert.equal(f.hellos(), 3, 'ADMIT ends the exchange');
    } finally {
      await f.completeHello();
      f.runtime.close();
    }
  });
}

test('a removal while HELLO awaits ADMIT keeps the one exchange and its cadence', async (t) => {
  let now = 1000;
  t.mock.method(performance, 'now', () => now);
  const f = fixture();
  try {
    f.runtime.connectPeerByRoutingId(peer.advertisedEndpoint, 'peer', undefined, 1n);
    await f.runtime.observeSelectedRoutes();
    await f.receive(ServiceWireCommand.hello);
    assert.ok(f.runtime.topology.peer('peer'), 'the peer HELLO is admitted');
    assert.equal(f.runtime.isPeerRouteReady('peer'), false);
    now = 1040;

    f.removeConnection();
    assert.ok(f.runtime.topology.peer('peer'));
    now = 1000 + PROBE_INTERVAL_MS - 1;
    f.runtime.tickLiveness(now);
    assert.equal(f.hellos(), 1, 'the HELLO already sent still owns this management period');

    now = 1000 + PROBE_INTERVAL_MS;
    f.runtime.tickLiveness(now);
    assert.equal(f.hellos(), 2, 'retransmission stays on the management cadence');

    await f.receive(ServiceWireCommand.admit);
    assert.equal(f.runtime.isPeerRouteReady('peer'), true);
    now += PROBE_INTERVAL_MS;
    f.runtime.tickLiveness(now);
    assert.equal(f.hellos(), 2);
  } finally {
    f.runtime.close();
  }
});

test('a removal after the peer sent REJECT waits for the management cadence', async (t) => {
  let now = 1000;
  t.mock.method(performance, 'now', () => now);
  const f = fixture();
  try {
    f.runtime.connectPeerByRoutingId(peer.advertisedEndpoint, 'peer', undefined, 1n);
    await f.runtime.observeSelectedRoutes();
    await f.receiveReject();
    // The peer's own HELLO is admitted while this node's HELLO stays rejected.
    await f.receive(ServiceWireCommand.hello);
    assert.ok(f.runtime.topology.peer('peer'));
    now = 1040;

    f.removeConnection();
    assert.ok(f.runtime.topology.peer('peer'));
    now = 1000 + PROBE_INTERVAL_MS - 1;
    f.runtime.tickLiveness(now);
    assert.equal(f.hellos(), 1, 'REJECT leaves retransmission to the management cadence');

    now = 1000 + PROBE_INTERVAL_MS;
    f.runtime.tickLiveness(now);
    assert.equal(f.hellos(), 2);
  } finally {
    f.runtime.close();
  }
});

test('a removal after this node sent REJECT waits for the management cadence', async (t) => {
  let now = 1000;
  t.mock.method(performance, 'now', () => now);
  const f = fixture();
  try {
    await f.becomeReady('another-identity');
    assert.equal(f.rejects(), 2, 'the peer HELLO and ADMIT are both rejected');
    assert.equal(f.runtime.topology.peer('peer'), undefined);
    now = 1040;

    f.removeConnection();
    now = 1000 + PROBE_INTERVAL_MS - 1;
    f.runtime.tickLiveness(now);
    assert.equal(f.hellos(), 1, 'this node keeps its rejection until the management cadence');

    now = 1000 + PROBE_INTERVAL_MS;
    f.runtime.tickLiveness(now);
    assert.equal(f.hellos(), 2);
  } finally {
    f.runtime.close();
  }
});

test('a removal under the shutdown admission seal sends no HELLO', async (t) => {
  let now = 1000;
  t.mock.method(performance, 'now', () => now);
  let sealed = false;
  const f = fixture({ peerAdmissionSealed: () => sealed });
  try {
    await f.becomeReady();
    sealed = true;
    now = 1040;

    f.removeConnection();
    assert.equal(f.runtime.isPeerRouteReady('peer'), true);
    assert.equal(f.hellos(), 1);
    for (let period = 1; period <= 2; period++) {
      now = 1000 + period * PROBE_INTERVAL_MS;
      f.runtime.tickLiveness(now);
    }
    assert.equal(f.hellos(), 1, 'the seal closes HELLO for the rest of the shutdown');
  } finally {
    f.runtime.close();
  }
});

for (const observedFirst of [true, false]) {
  test(`a removal whose route ended sends no HELLO (observedFirst=${observedFirst})`, async (t) => {
    let now = 1000;
    t.mock.method(performance, 'now', () => now);
    // Only this node connected, so its disconnect ends the route.
    const f = fixture({ keepsRoute: false });
    try {
      await f.becomeReady();
      if (observedFirst) {
        f.routes.delete('peer');
        await f.runtime.observeSelectedRoutes();
        assert.equal(f.runtime.topology.peer('peer'), undefined);
      }
      now = 1040;

      f.removeConnection();
      assert.equal(f.hellos(), 1, 'no HELLO reaches the ended route');
      assert.equal(f.refusedHellos(), 0);
      await f.runtime.observeSelectedRoutes();
      assert.equal(f.runtime.controlSends.size, 0, 'no HELLO exchange outlives the route');
      f.runtime.tickLiveness(now);
      assert.equal(f.runtime.nextMaintenanceDeadlineMs(now), Infinity);

      now = 1000 + 2 * PROBE_INTERVAL_MS;
      const refused = f.refusedHellos();
      f.runtime.tickLiveness(now);
      assert.equal(f.hellos(), 1);
      assert.equal(f.refusedHellos(), refused, 'the ended route gets no retransmission');
    } finally {
      f.runtime.close();
    }
  });
}

test('a removal by routing id ends the route and the next route begins with HELLO', async (t) => {
  t.mock.method(performance, 'now', () => 1000);
  const f = fixture();
  try {
    await f.becomeReady();

    f.runtime.disconnectPeer(peer.advertisedEndpoint, 'peer', 1n);
    assert.equal(f.runtime.isPeerRouteReady('peer'), false);
    assert.equal(f.hellos() + f.refusedHellos(), 1, 'the ended route gets no HELLO');

    await f.runtime.observeSelectedRoutes();
    assert.equal(f.hellos() + f.refusedHellos(), 1);

    // The peer connects again: a new selected route.
    f.routes.set('peer', ROUTE + 1n);
    await f.runtime.observeSelectedRoutes();
    assert.equal(f.hellos(), 2);
  } finally {
    f.runtime.close();
  }
});

// The MeshNode backend: an intent removal takes the endpoint path, a peer without an intent
// takes the routing id path.
const {
  ZLinkNodeRawMeshBackend
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');

async function backendFixture(connects, options) {
  const core = fakeCore(options);
  const node = new ZLinkNodeRawMeshBackend(
    'connection-removal',
    'local',
    core.bindingPort,
    new ApplicationJobQueue(resolveApplicationJobQueueConfiguration())
  );
  node.setBind(descriptor('local').advertisedEndpoint);
  node.start();
  const remote = {
    ...node.runtime.topology.localDescriptor(),
    nodeRoutingId: 'peer',
    lifecycleGeneration: 9n,
    advertisedEndpoint: peer.advertisedEndpoint
  };
  const intent = connects
    ? await node.connectPeer({ endpoint: remote.advertisedEndpoint, expectedRid: 'peer' })
    : undefined;
  await node.runtime.observeSelectedRoutes();
  for (const command of [ServiceWireCommand.hello, ServiceWireCommand.admit]) {
    await core.deliver(node.runtime, serviceRecord([encodeRouteMeshAdmission(command, remote)]));
  }
  assert.equal(node.isPeerRouteReady('peer'), true);
  assert.equal(core.hellos(), 1);
  return { ...core, node, intent, lifecycle: remote.lifecycleGeneration };
}

for (const entry of ['removePeerConnection', 'disconnectPeer']) {
  test(`MeshNode ${entry} preserves the selected peer route`, async () => {
    const f = await backendFixture(true);
    try {
      if (entry === 'removePeerConnection') f.node.removePeerConnection(f.intent);
      else f.node.disconnectPeer('peer', f.lifecycle);
      assert.equal(f.node.isPeerRouteReady('peer'), true);
      assert.deepEqual(f.disconnectedRids, [], 'the intent owner disconnects its endpoint only');
      assert.equal(f.hellos(), 1);
    } finally {
      await f.node.close();
    }
  });
}

test('MeshNode disconnectPeer of a peer without an intent ends its route by routing id', async () => {
  const f = await backendFixture(false);
  try {
    f.node.disconnectPeer('peer', f.lifecycle);
    assert.equal(f.node.isPeerRouteReady('peer'), false);
    assert.deepEqual(f.disconnectedRids, ['peer']);
    assert.equal(f.hellos() + f.refusedHellos(), 1, 'the ended route gets no HELLO');
  } finally {
    await f.node.close();
  }
});

// Two nodes on real sockets. When both connect, Core selects the outbound connection of the
// smaller routing id, so the keeper's connection is the selected route throughout.
const {
  admitServiceRequest
} = require('../../packages/framework/dist/runtime/foundation/durable-service-request');
const { ConnectionAttemptState } = require('@zlink-systems/zlink');
const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ZLinkNodeRawBindingPort
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const meshWire = require('./helpers/route-mesh-wire');
const { setImmediate: turn } = require('node:timers/promises');

const MANAGEMENT_PERIOD_MS = 60 * 60 * 1000;
const LIFECYCLE = 7n;
const requestPayload = {
  packetName: 'Question',
  contentType: 'application/octet-stream',
  payload: Buffer.from('question')
};

function nativeNode(binding, nodeRoutingId, failures) {
  const runtime = new RawServiceMeshRuntime({
    descriptor: {
      ...descriptor(nodeRoutingId),
      lifecycleGeneration: LIFECYCLE,
      advertisedEndpoint: 'tcp://127.0.0.1:0'
    },
    // No management tick falls inside the test.
    probeIntervalMs: MANAGEMENT_PERIOD_MS,
    peerTimeoutMs: 2 * MANAGEMENT_PERIOD_MS,
    applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
    bindingPort: binding
  });
  runtime.start();
  let checkRouteEnd;
  function bounded(promise, what) {
    let timer;
    const timeout = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`${nodeRoutingId}: ${what}`)), 5000);
    });
    return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
  }
  let pumping = Promise.resolve();
  let beforeRoute;
  const pump = (receive, route, connect) => {
    const observation = route ? beforeRoute : undefined;
    if (observation) beforeRoute = undefined;
    pumping = pumping
      .then(async () => {
        observation?.before?.();
        // Retain receive readiness across the runtime's bounded batches, as the backend does.
        for (
          let more = await runtime.pumpBatch(receive, route, connect);
          more;
          more = await runtime.pumpBatch(true)
        ) {
          await turn();
        }
      })
      .catch((error) => failures.push(error))
      .finally(() => {
        observation?.resolve();
        checkRouteEnd?.();
      });
  };
  runtime.setReadableHandler(pump);
  const local = runtime.topology.localDescriptor();
  return {
    runtime,
    rid: nodeRoutingId,
    endpoint: local.advertisedEndpoint,
    connect(peer) {
      runtime.connectPeerByRoutingId(peer.endpoint, peer.rid, 'default', LIFECYCLE);
      // Connect registration makes POLLCONNECT ready; consume it in the existing observer.
      pump(false, true, true);
    },
    // Resolves on the route notification that makes `accept` true.
    route(peer, accept, what) {
      let stop;
      let timer;
      return new Promise((resolve, reject) => {
        const check = () => {
          const observed = runtime.observePeerRoute(peer.rid);
          if (accept(observed)) resolve(observed);
        };
        stop = runtime.observePeerRouteChanged((changed) => {
          if (changed === peer.rid) check();
        });
        timer = setTimeout(() => reject(new Error(`${nodeRoutingId}: ${what}`)), 5000);
        check();
      }).finally(() => {
        clearTimeout(timer);
        stop();
      });
    },
    routeEnded(peer) {
      // A pump can observe the end of a route without selecting a replacement.
      const ended = new Promise((resolve) => {
        checkRouteEnd = () => {
          if (!runtime.observePeerRoute(peer.rid).ready) resolve();
        };
        checkRouteEnd();
      });
      return bounded(ended, `route end for ${peer.rid}`).finally(() => {
        checkRouteEnd = undefined;
      });
    },
    beforeNextRoute(observe) {
      const ended = new Promise((resolve) => {
        beforeRoute = { before: observe, resolve };
      });
      return bounded(ended, 'route pump after disconnect').finally(() => {
        beforeRoute = undefined;
      });
    },
    idle: () => bounded(pumping, 'pending socket pumps'),
    close: () => runtime.close()
  };
}

const ready = (route) => route.ready;
const readyAfter = (previous) => (route) => route.ready && route.generation !== previous.generation;

function nativePair(t, keeperRid, removerRid) {
  const failures = [];
  const binding = new ZLinkNodeRawBindingPort();
  const keeper = nativeNode(binding, keeperRid, failures);
  const remover = nativeNode(binding, removerRid, failures);
  t.after(async () => {
    await Promise.allSettled([keeper.idle(), remover.idle()]);
    keeper.close();
    remover.close();
  });
  let answered = 0;
  remover.runtime.setServiceIngress((record) => {
    if (record.command !== ServiceWireCommand.nodeRequest) return undefined;
    answered++;
    remover.runtime.replyService(record, [
      meshWire.encodeReplyHeader(
        meshWire.decodeNodeRequestHeader(record.parts[0]),
        0,
        0,
        requestPayload
      ),
      requestPayload.payload
    ]);
    return 'infrastructure';
  });
  return {
    keeper,
    remover,
    failures,
    async request(timeout = 5000) {
      const result = await keeper.runtime.requestToNode(remover.rid, requestPayload, timeout)
        .promise;
      return { terminalResult: result.terminalResult, answered };
    }
  };
}

test('MeshNode request results follow route observation', { timeout: 15000 }, async (t) => {
  const mesh = nativePair(t, 'results-a', 'results-b');
  const { keeper, remover } = mesh;
  keeper.connect(remover);
  await keeper.route(remover, ready, 'first admission');
  await remover.route(keeper, ready, 'first admission');
  await Promise.all([keeper.idle(), remover.idle()]);
  let first;
  const ended = keeper.beforeNextRoute(() => {
    assert.equal(keeper.runtime.isPeerRouteReady(remover.rid), true);
    first = mesh.request();
    first.catch(() => {});
  });
  keeper.runtime.disconnectPeerEndpoint(remover.endpoint, remover.rid, LIFECYCLE);
  await ended;
  assert.equal(keeper.runtime.observePeerRoute(remover.rid).ready, false);
  assert.ok(first);
  await assert.rejects(first, { operation: 'submit', result: SubmitResult.NotConnected });
  await remover.routeEnded(keeper);
  const second = keeper.runtime.beginInfrastructureRequest(5000);
  let submitted = false;
  admitServiceRequest(
    keeper.runtime,
    remover.rid,
    second,
    (remaining, finished) => {
      submitted = true;
      void mesh
        .request(remaining)
        .finally(finished)
        .then(
          (result) => second.complete(result),
          (error) => second.fail(error)
        );
    },
    (error) => second.fail(error)
  );
  assert.equal(submitted, false);
  keeper.connect(remover);
  assert.deepEqual(await second.promise, { terminalResult: RequestResult.Ok, answered: 1 });
  assert.deepEqual(mesh.failures, []);
});

test(
  'a peer that keeps its connection is answered after this node removes its own',
  { timeout: 30000 },
  async (t) => {
    const mesh = nativePair(t, 'removal-a-keeper', 'removal-b-remover');
    const { keeper, remover } = mesh;
    keeper.connect(remover);
    const first = {
      keeper: await keeper.route(remover, ready, 'first admission'),
      remover: await remover.route(keeper, ready, 'first admission')
    };
    remover.connect(keeper);
    await remover.route(
      keeper,
      (route) =>
        route.connectionAttempts.some(
          (row) =>
            row.endpoint === keeper.endpoint && row.state === ConnectionAttemptState.Connected
        ),
      'second connection'
    );
    assert.equal(remover.runtime.observePeerRoute(keeper.rid).generation, first.remover.generation);
    assert.deepEqual(await mesh.request(), { terminalResult: RequestResult.Ok, answered: 1 });
    remover.runtime.disconnectPeerEndpoint(keeper.endpoint, keeper.rid, LIFECYCLE);
    assert.equal(remover.runtime.isPeerRouteReady(keeper.rid), true);
    assert.equal(remover.runtime.observePeerRoute(keeper.rid).generation, first.remover.generation);
    assert.equal(keeper.runtime.observePeerRoute(remover.rid).generation, first.keeper.generation);
    assert.equal(keeper.runtime.isPeerRouteReady(remover.rid), true);

    assert.deepEqual(await mesh.request(), { terminalResult: RequestResult.Ok, answered: 2 });
    assert.deepEqual(mesh.failures, []);
  }
);

test(
  'a peer whose route this node ends by routing id is answered on its next route',
  { timeout: 30000 },
  async (t) => {
    const mesh = nativePair(t, 'removal-rid-keeper', 'removal-rid-remover');
    const { keeper, remover } = mesh;
    keeper.connect(remover);
    const first = {
      keeper: await keeper.route(remover, ready, 'first admission'),
      remover: await remover.route(keeper, ready, 'first admission')
    };
    const startedMs = performance.now();

    remover.runtime.disconnectPeer(keeper.endpoint, keeper.rid, LIFECYCLE);
    await remover.route(keeper, readyAfter(first.remover), 'admission on the next route');
    t.diagnostic(`readmitted in ${(performance.now() - startedMs).toFixed(1)} ms`);
    await keeper.route(remover, readyAfter(first.keeper), 'admission on the next route');

    assert.deepEqual(await mesh.request(), { terminalResult: RequestResult.Ok, answered: 1 });
    assert.deepEqual(mesh.failures, []);
  }
);

test('MeshNode endpoint registration follows §7.1', async () => {
  let attempts = 0;
  const f = await backendFixture(true, {
    disconnect() {
      if (++attempts === 1) throw new Error('disconnect failed');
    }
  });
  try {
    const expected = f.node.runtime.expectedPeers.get('peer');
    assert.ok(expected);
    assert.throws(() => f.node.removePeerConnection(f.intent), /disconnect failed/);
    assert.equal(f.node.runtime.expectedPeers.get('peer'), expected);
    f.node.removePeerConnection(f.intent);
    assert.equal(attempts, 2);
    assert.equal(f.node.runtime.expectedPeers.has('peer'), false);
    assert.equal(f.node.isPeerRouteReady('peer'), true);
  } finally {
    await f.node.close();
  }
});

test('MeshNode endpoint removal is idempotent', async () => {
  let attempts = 0;
  const f = await backendFixture(true, {
    disconnect() {
      attempts++;
      throw Object.assign(new Error('absent'), {
        nativeErrno: require('node:os').constants.errno.ENOENT
      });
    }
  });
  try {
    f.node.removePeerConnection(f.intent);
    f.node.removePeerConnection(f.intent);
    assert.equal(attempts, 1);
    assert.equal(f.node.runtime.expectedPeers.has('peer'), false);
    assert.equal(f.node.isPeerRouteReady('peer'), true);
  } finally {
    await f.node.close();
  }
});
