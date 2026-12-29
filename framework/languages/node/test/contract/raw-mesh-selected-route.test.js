const { recordBytes, serviceRecord } = require('./helpers/framework-record');
const { ServiceWireFrameworkErrorCode: code } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/internal');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  RequestResult,
  SubmitResult,
  ZLinkBackendResultError
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  encodeRouteMeshAdmission,
  routeMeshDescriptor,
  serviceRecordCommand
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  decodeServiceWireRecord,
  encodeServiceRecord
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const { SERVICE_WIRE_REQUIRED_CAPABILITY, ServiceWireCommand } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');

const zlink = require('@zlink-systems/zlink');
const {
  ZLinkNodeRawBindingPort
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const { setImmediate: turn } = require('node:timers/promises');
const payloadDescriptor = { packetName: 'Ping', contentType: 'application/octet-stream' };

//  Core ROUTER §10.1 selects one route per RID; the Framework observes that
//  selection through its snapshot (transport liveness §5).

function descriptor(nodeRoutingId) {
  return {
    meshName: 'selected-route-mesh',
    nodeRoutingId,
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    advertisedEndpoint: `inproc://selected-route-${nodeRoutingId}`,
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

function selectedRouteRuntime(routes, submit, options = {}) {
  const sent = [];
  const records = [];
  const requested = [];
  const disconnected = [];
  const admissionsEnded = [];
  let monitorOpened = false;
  const router = {
    setRoutingId() {},
    setReceiveFlowState() {},
    setReadableHandler() {},
    bind() {},
    localEndpoint: () => 'inproc://selected-route-local',
    connect() {},
    connectToRoutingId() {},
    disconnect() {},
    disconnectRid(rid) {
      disconnected.push(rid);
      routes.delete(rid);
    },
    monitor() {
      monitorOpened = true;
      return { drain: () => 0, statusReady: () => true, close() {} };
    },
    routesSnapshot: () =>
      [...routes].map(([routingId, routeGeneration]) => ({ routingId, routeGeneration })),
    submitSend(target, parts) {
      sent.push([target, serviceRecordCommand(decodeServiceWireRecord(parts).value), Buffer.from(recordBytes(parts[0]))]);
      if (submit) return submit(target, parts);
      return { result: SubmitResult.Ok, admitted: Promise.resolve() };
    },
    async send(target, parts) {
      sent.push([target, serviceRecordCommand(decodeServiceWireRecord(parts).value), Buffer.from(recordBytes(parts[0]))]);
    },
    request(target) {
      //  Core decides whether the selected route carries the request.
      requested.push(target);
      throw new ZLinkBackendResultError('request', RequestResult.Busy);
    },
    receive: () => records.shift(),
    close() {}
  };
  const runtime = new RawServiceMeshRuntime({
    ...options,
    descriptor: descriptor('local'),
    onPeerDisconnected: (rid) => {
      admissionsEnded.push(rid);
      options.onPeerDisconnected?.(rid);
    },
    applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
    bindingPort: { createHost: () => ({ createRouter: () => router, shutdown() {}, close() {} }) }
  });
  runtime.start();
  return {
    runtime,
    router,
    sent,
    requested,
    disconnected,
    admissionsEnded,
    monitorOpened: () => monitorOpened,
    admit(peer, routeGeneration, nowMs) {
      return this.processReceived(
        {
          sourceRid: peer.nodeRoutingId,
          routeGeneration,
          parts: serviceRecord([encodeRouteMeshAdmission(ServiceWireCommand.hello, peer)])
        },
        nowMs
      );
    },
    processReceived(record, nowMs = performance.now()) {
      records.push({ ...record, sourceRoute: Buffer.from(record.sourceRid), close() {} });
      return runtime.pumpOne(nowMs);
    }
  };
}

for (const deferred of [false, true]) {
  test(`HELLO retains its first bytes until ADMIT and then publishes UPDATE (deferred=${deferred})`, async (t) => {
    t.mock.method(performance, 'now', () => 0);
    let complete;
    const h = selectedRouteRuntime(
      new Map([['peer', 11n]]),
      deferred
        ? (_target, parts) =>
            serviceRecordCommand(decodeServiceWireRecord(parts).value) === ServiceWireCommand.hello
              ? {
                  result: SubmitResult.Backpressured,
                  admitted: new Promise((resolve) => {
                    complete = resolve;
                  })
                }
              : { result: SubmitResult.Ok, admitted: Promise.resolve() }
        : undefined
    );
    const receive = (command) =>
      h.processReceived({
        sourceRid: 'peer',
        routeGeneration: 11n,
        parts: serviceRecord([encodeRouteMeshAdmission(command, descriptor('peer'))])
      });
    try {
      h.runtime.connectPeerByRoutingId(descriptor('peer').advertisedEndpoint, 'peer');
      await h.runtime.observeSelectedRoutes();
      const first = h.sent[0][2];
      const revision = routeMeshDescriptor(decodeServiceWireRecord([first]).value, 'local').descriptorRevision;
      await h.runtime.updateLocalDescriptor({ channelName: 'alpha', channelWeight: 50 });
      if (deferred) {
        h.runtime.tickLiveness(0);
        assert.equal(h.sent.length, 1, 'pending submission is not submitted twice');
        complete();
        await turn();
      }
      h.runtime.tickLiveness(5000);
      await turn();
      const hellos = h.sent.filter(([, command]) => command === ServiceWireCommand.hello);
      assert.equal(hellos.length, 2);
      assert.deepEqual(hellos[1][2], first);
      complete?.();
      await turn();
      // A crossed HELLO must respond with the same admission snapshot.
      await receive(ServiceWireCommand.hello);
      const admit = h.sent.find(([, command]) => command === ServiceWireCommand.admit)[2];
      assert.equal(
        routeMeshDescriptor(decodeServiceWireRecord([admit]).value, 'local')
          .descriptorRevision,
        revision
      );
      complete?.();
      await turn();
      const unsubscribe = h.runtime.observePeerRouteChanged((rid) => {
        void h.runtime.announcePeer(rid);
      });
      await receive(ServiceWireCommand.admit);
      unsubscribe();
      const update = h.sent.find(
        ([, command]) => command === ServiceWireCommand.update
      )?.[2];
      assert.ok(update, 'ADMIT publishes the current descriptor through UPDATE');
      assert.equal(
        routeMeshDescriptor(decodeServiceWireRecord([update]).value, 'local')
          .descriptorRevision,
        revision + 1n
      );
      complete?.();
      await turn();
      h.runtime.tickLiveness(0);
      assert.equal(
        h.sent.filter(([, command]) => command === ServiceWireCommand.hello).length,
        2
      );
    } finally {
      complete?.();
      h.runtime.close();
    }
  });
}

for (const command of [ServiceWireCommand.hello, ServiceWireCommand.admit]) {
  test(`an increased revision updates a ready peer for command ${command}`, async () => {
    const h = selectedRouteRuntime(new Map([['peer', 11n]]));
    const receive = (receivedCommand, descriptorRevision, change) =>
      h.processReceived({
        sourceRid: 'peer',
        routeGeneration: 11n,
        parts: serviceRecord([
          encodeRouteMeshAdmission(receivedCommand, {
            ...descriptor('peer'),
            descriptorRevision,
            ...change
          })
        ])
      });
    try {
      await h.runtime.observeSelectedRoutes();
      assert.equal(await receive(ServiceWireCommand.admit, 1n), 'infrastructure');
      assert.ok(h.runtime.topology.selectChannel('alpha'));
      const { liveness } = h.runtime.topology.admittedPeer('peer');
      const routeChanges = [];
      const unsubscribe = h.runtime.observePeerRouteChanged((rid) => routeChanges.push(rid));
      const drained = { channels: [{ name: 'alpha', weight: 0 }] };
      // The UPDATE of the same revision can arrive after the handshake record.
      for (const next of [command, ServiceWireCommand.update]) {
        assert.equal(await receive(next, 2n, drained), 'infrastructure');
        const peer = h.runtime.topology.readyPeer('peer');
        assert.equal(peer.descriptor.descriptorRevision, 2n);
        assert.equal(peer.liveness, liveness);
        assert.equal(h.runtime.topology.selectChannel('alpha'), undefined);
      }
      await receive(command, 3n, { applicationVersion: 2n });
      assert.equal(h.sent.at(-1)[1], ServiceWireCommand.reject);
      assert.equal(h.runtime.topology.readyPeer('peer').descriptor.descriptorRevision, 2n);
      unsubscribe();
      assert.deepEqual(routeChanges, []);
    } finally {
      h.runtime.close();
    }
  });
}

test('an ADMIT with a newer revision than HELLO makes the native peer ready before its UPDATE', async () => {
  const context = zlink.createContext();
  const start = (nodeRoutingId) => {
    const host = new ZLinkNodeRawBindingPort(context).createHost();
    const createRouter = host.createRouter.bind(host);
    let router;
    host.createRouter = (...args) => (router = createRouter(...args));
    const runtime = new RawServiceMeshRuntime({
      descriptor: descriptor(nodeRoutingId),
      applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
      bindingPort: { createHost: () => host }
    });
    runtime.start();
    return { runtime, router };
  };
  const source = start('source');
  const receiver = start('receiver');
  const results = [];
  const pumpUntil = async (condition, message) => {
    const deadline = performance.now() + 2000;
    while (!condition()) {
      assert.ok(performance.now() < deadline, message);
      for (const { runtime } of [source, receiver]) {
        await runtime.observeSelectedRoutes();
        results.push(await runtime.pumpOne());
      }
      await turn();
    }
  };
  // The native routers send every record; these two sends wait for their release.
  let releaseHello;
  const submitSend = receiver.router.submitSend.bind(receiver.router);
  receiver.router.submitSend = (target, parts) => {
    const { value } = decodeServiceWireRecord(parts);
    if (serviceRecordCommand(value) !== ServiceWireCommand.hello) return submitSend(target, parts);
    const admitted = new Promise((resolve) => (releaseHello = resolve)).then(
      () => submitSend(target, parts).admitted
    );
    return { result: SubmitResult.Backpressured, admitted };
  };
  let releaseUpdate;
  const updateReleased = new Promise((resolve) => (releaseUpdate = resolve));
  const send = source.router.send.bind(source.router);
  source.router.send = (target, parts) => updateReleased.then(() => send(target, parts));
  let published;
  try {
    source.runtime.connectPeerByRoutingId(
      receiver.runtime.topology.localDescriptor().advertisedEndpoint,
      'receiver'
    );
    await pumpUntil(
      () => source.runtime.isPeerRouteReady('receiver'),
      'the receiver admits the source'
    );
    assert.equal(receiver.runtime.isPeerRouteReady('source'), false);
    const { descriptorRevision } = source.runtime.topology.localDescriptor();

    published = source.runtime.updateLocalDescriptor({ channelName: 'alpha', channelWeight: 50 });
    releaseHello();
    await pumpUntil(
      () => receiver.runtime.isPeerRouteReady('source'),
      'the ADMIT with the newer revision makes the source ready'
    );
    const { liveness, descriptor: admitted } = receiver.runtime.topology.admittedPeer('source');
    assert.equal(admitted.descriptorRevision, descriptorRevision + 1n);
    assert.equal(admitted.channels[0].weight, 50);

    releaseUpdate();
    await published;
    await source.runtime.updateLocalDescriptor({ channelName: 'alpha', channelWeight: 75 });
    const current = () => receiver.runtime.topology.readyPeer('source');
    await pumpUntil(
      () => current()?.descriptor.descriptorRevision === descriptorRevision + 2n,
      'the later UPDATE applies'
    );
    assert.equal(current().liveness, liveness);
    assert.equal(results.includes('protocolError'), false);
  } finally {
    releaseHello?.();
    releaseUpdate();
    await published;
    source.runtime.close();
    receiver.runtime.close();
    context.close();
  }
});

test('route replacement retires a pending HELLO snapshot before its send completes', async () => {
  const routes = new Map([['peer', 11n]]);
  let complete;
  let submitted = 0;
  const h = selectedRouteRuntime(routes, () =>
    ++submitted === 1
      ? {
          result: SubmitResult.Backpressured,
          admitted: new Promise((resolve) => {
            complete = resolve;
          })
        }
      : { result: SubmitResult.Ok, admitted: Promise.resolve() }
  );
  try {
    await h.runtime.observeSelectedRoutes();
    await h.runtime.updateLocalDescriptor({ channelName: 'alpha', channelWeight: 50 });
    routes.set('peer', 12n);
    await h.runtime.observeSelectedRoutes();
    const replacement = h.sent.at(-1)[2];
    assert.notDeepEqual(replacement, h.sent[0][2]);
    complete();
    await turn();
    h.runtime.tickLiveness(0);
    assert.deepEqual(
      h.sent.at(-1)[2],
      replacement,
      'old completion cannot retire the new exchange'
    );
    routes.clear();
    await h.runtime.observeSelectedRoutes();
    assert.equal(h.runtime[inspectRuntime]().pendingControlSends, 0);
  } finally {
    complete?.();
    h.runtime.close();
  }
  assert.equal(h.runtime[inspectRuntime]().pendingControlSends, 0);
});

test('RouteMesh admission follows the observed Core selected route (FW01)', async () => {
  const peer = descriptor('peer');
  const routes = new Map([['peer', 11n]]);
  const harness = selectedRouteRuntime(routes);
  const { runtime, sent, processReceived } = harness;
  const admit = (routeGeneration) =>
    processReceived({
      sourceRid: 'peer',
      routeGeneration,
      parts: serviceRecord([Buffer.from(encodeRouteMeshAdmission(ServiceWireCommand.admit, peer))])
    });
  try {
    runtime.connectPeerByRoutingId(peer.advertisedEndpoint, 'peer');
    await runtime.observeSelectedRoutes();
    assert.equal(
      sent.filter(
        ([target, command]) => target === 'peer' && command === ServiceWireCommand.hello
      ).length,
      1
    );

    // Core delivers the handshake of the selected route.
    assert.equal(await admit(11n), 'infrastructure');
    assert.equal(runtime.topology.peer('peer')?.connectionId, 'route:11');
    for (let round = 0; round < 3; round++) await runtime.pumpBatch(false, true);
    assert.equal(
      sent.filter(
        ([target, command]) => target === 'peer' && command === ServiceWireCommand.hello
      ).length,
      1
    );

    // Core replaces the route: the admission ends and the new route handshakes.
    routes.set('peer', 12n);
    sent.length = 0;
    await runtime.observeSelectedRoutes();
    assert.equal(runtime.topology.peer('peer'), undefined);
    assert.ok(
      sent.some(
        ([target, command]) => target === 'peer' && command === ServiceWireCommand.hello
      )
    );
    assert.equal(await admit(12n), 'infrastructure');
    assert.equal(runtime.topology.peer('peer')?.connectionId, 'route:12');
    for (let round = 0; round < 3; round++) await runtime.pumpBatch(false, true);
    assert.equal(
      sent.filter(
        ([target, command]) => target === 'peer' && command === ServiceWireCommand.hello
      ).length,
      1
    );

    // The route disappears: nothing stays admitted on it.
    routes.delete('peer');
    await runtime.pumpBatch(false, true);
    assert.equal(runtime.topology.peer('peer'), undefined);
    assert.equal(runtime.isPeerRouteReady('peer'), false);

    // Route state never came from a ROUTER monitor.
    assert.equal(harness.monitorOpened(), false);
  } finally {
    runtime.close();
  }
});

test('liveness expiry ends admission and removes the physical target once', async () => {
  const h = selectedRouteRuntime(new Map([['peer', 11n]]));
  try {
    assert.equal(await h.admit(descriptor('peer'), 11n, 0), 'infrastructure');
    assert.deepEqual(h.runtime.tickLiveness(15000).timedOutNodes, ['peer']);
    assert.equal(h.runtime.topology.peer('peer'), undefined);
    assert.deepEqual(h.admissionsEnded, ['peer']);
    assert.deepEqual(h.disconnected, ['peer']);
    h.runtime.tickLiveness(15001);
    assert.deepEqual(h.admissionsEnded, ['peer']);
    assert.deepEqual(h.disconnected, ['peer']);
  } finally {
    h.runtime.close();
  }
});

test('current receive refreshes liveness without removing the target', async () => {
  const h = selectedRouteRuntime(new Map([['peer', 11n]]));
  try {
    assert.equal(await h.admit(descriptor('peer'), 11n, 0), 'infrastructure');
    h.runtime.topology.peer('peer').liveness.recordReceived(14000);
    assert.deepEqual(h.runtime.tickLiveness(15000).timedOutNodes, []);
    assert.ok(h.runtime.topology.peer('peer'));
    assert.deepEqual(h.disconnected, []);
    assert.deepEqual(h.admissionsEnded, []);
  } finally {
    h.runtime.close();
  }
});

test('expiry notification can admit a replacement without closing its target', async () => {
  const routes = new Map([['peer', 11n]]);
  let replacement;
  const h = selectedRouteRuntime(routes, undefined, {
    onPeerDisconnected: () => {
      routes.set('peer', 12n);
      replacement = h.admit(descriptor('peer'), 12n, 14000);
    }
  });
  try {
    assert.equal(await h.admit(descriptor('peer'), 11n, 0), 'infrastructure');
    h.runtime.tickLiveness(15000);
    assert.equal(await replacement, 'infrastructure');
    assert.equal(routes.get('peer'), 12n);
    assert.equal(h.runtime.topology.peer('peer').connectionId, 'route:12');
    assert.deepEqual(h.disconnected, ['peer']);
  } finally {
    h.runtime.close();
  }
});

test('native target removal settles pending admission once on liveness expiry', async () => {
  const context = zlink.createContext();
  context.options.autoHwmEnabled = false;
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  let admissionEnds = 0;
  const bindingHost = new ZLinkNodeRawBindingPort(context).createHost();
  const createRouter = bindingHost.createRouter.bind(bindingHost);
  let router;
  bindingHost.createRouter = (...args) => (router = createRouter(...args));
  const runtime = new RawServiceMeshRuntime({
    descriptor: descriptor('local'),
    applicationJobQueue: queue,
    onPeerDisconnected: () => admissionEnds++,
    bindingPort: { createHost: () => bindingHost }
  });
  const target = zlink.createDealerSocket(context);
  let monitor;
  try {
    runtime.start();
    const recordBytes = 65536;
    const recordHwm = BigInt(recordBytes + 64);
    router.socket.options.sendHwm = recordHwm;
    target.setRoutingId(zlink.RoutingId.from('peer'));
    target.options.recvHwm = recordHwm;
    target.setReceiveFlowState(zlink.ReceiveFlowState.PAUSED);
    monitor = router.monitor();
    target.connect(router.localEndpoint());
    const selectedBy = performance.now() + 2000;
    let route;
    while (!route && performance.now() < selectedBy) {
      route = router.routesSnapshot().find((value) => value.routingId === 'peer');
      await turn();
    }
    assert.ok(route);
    const receive = router.receive.bind(router);
    let hello = {
      sourceRid: 'peer',
      sourceRoute: Buffer.from('peer'),
      routeGeneration: route.routeGeneration,
      parts: serviceRecord([encodeRouteMeshAdmission(ServiceWireCommand.hello, descriptor('peer'))]),
      close() {}
    };
    router.receive = () => {
      const record = hello;
      hello = undefined;
      return record;
    };
    assert.equal(await runtime.pumpOne(0), 'infrastructure');
    router.receive = receive;
    const pending = [];
    let terminal;
    let terminalCount = 0;
    for (let record = 0; record < 16; record++) {
      const submission = router.submitSend('peer', [Buffer.alloc(recordBytes)]);
      // Observe every filler, including faults from the same target removal.
      pending.push(
        submission.admitted.then(
          () => 'admitted',
          (error) => error
        )
      );
    }
    pending.at(-1).then((value) => {
      terminal = value;
      terminalCount++;
    });
    await turn();
    assert.equal(terminalCount, 0, 'fixture must retain a native admission');
    runtime.tickLiveness(15000);
    runtime.tickLiveness(15001);
    const settledBy = performance.now() + 2000;
    while (terminalCount === 0 && performance.now() < settledBy) await turn();
    assert.equal(terminalCount, 1);
    assert.ok(terminal instanceof ZLinkBackendResultError);
    assert.equal(terminal.result, SubmitResult.NotFound);
    assert.equal(admissionEnds, 1);
    let physicalEnds = 0;
    while (physicalEnds === 0 && performance.now() < settledBy) {
      monitor.drain((event) => {
        if (event.event === zlink.MonitorEventType.Disconnected) physicalEnds++;
      });
      await turn();
    }
    assert.equal(physicalEnds, 1);
    await Promise.all(pending);
  } finally {
    monitor?.close();
    target.close();
    runtime.close();
    context.close();
  }
});

test('a retired liveness receipt cannot expire the replacement admission', async () => {
  const routes = new Map([['peer', 11n]]);
  const h = selectedRouteRuntime(routes);
  try {
    assert.equal(await h.admit(descriptor('peer'), 11n, 0), 'infrastructure');
    const retired = h.runtime.topology.peer('peer').liveness;
    routes.set('peer', 12n);
    assert.equal(await h.admit(descriptor('peer'), 12n, 14000), 'infrastructure');
    assert.equal(retired.isExpired(15000), true);
    assert.deepEqual(h.runtime.tickLiveness(15000).timedOutNodes, []);
    assert.equal(h.runtime.topology.peer('peer').connectionId, 'route:12');
    assert.deepEqual(h.disconnected, []);
  } finally {
    h.runtime.close();
  }
});

test('a direct RID request selects only the logical target and leaves route acceptance to Core (FW02)', async () => {
  const peer = descriptor('peer');
  const { runtime, requested } = selectedRouteRuntime(new Map([['peer', 21n]]));
  const payload = {
    packetName: 'DirectQuestion',
    contentType: 'application/json',
    payload: Buffer.from('question')
  };
  try {
    // An RID that is not an admitted peer is no target: the requester's selection.
    assert.deepEqual(await runtime.requestToNode('unknown', payload, 1_000).promise, {
      terminalResult: RequestResult.NotFound,
      failureCode: code.requestTargetNotFound
    });
    assert.equal(runtime.topology.admit(peer, 'route:20'), 'admitted');
    assert.equal(runtime.topology.disconnect('peer', 'route:20'), true);
    assert.notEqual(runtime.topology.knownDescriptor('peer'), undefined);
    assert.deepEqual(await runtime.requestToNode('peer', payload, 1_000).promise, {
      terminalResult: RequestResult.NotFound,
      failureCode: code.requestTargetNotFound
    });
    assert.deepEqual(requested, []);

    // An admitted target is submitted to Core even before its first liveness
    // ACK; Core's REQUEST result is the terminal, not a Framework copy.
    assert.equal(
      runtime.topology.admit(
        peer,
        'route:21',
        undefined,
        undefined,
        ServiceWireCommand.admit
      ),
      'admitted'
    );
    runtime.liveness.admit('peer', 'route:21', performance.now());
    // 05-transport-liveness.ko.md:228 (§5): handshake readiness does not wait for ACK.
    assert.equal(runtime.isPeerRouteReady('peer'), true);
    await assert.rejects(
      runtime.requestToNode('peer', payload, 1_000).promise,
      (error) =>
        error instanceof ZLinkBackendResultError &&
        error.operation === 'request' &&
        error.result === RequestResult.Busy
    );
    assert.deepEqual(requested, ['peer']);
  } finally {
    runtime.close();
  }
});

for (const admittedGeneration of [undefined, 11n]) {
  test(`unadmitted route records are discarded without processing or replies (${admittedGeneration})`, async () => {
    const routes = new Map([['peer', admittedGeneration ?? 12n]]);
    const h = selectedRouteRuntime(routes);
    let dispatches = 0;
    let replies = 0;
    h.runtime.setServiceIngress(() => {
      dispatches++;
      return 'infrastructure';
    });
    try {
      if (admittedGeneration !== undefined)
        assert.equal(await h.admit(descriptor('peer'), admittedGeneration, 0), 'infrastructure');
      routes.set('peer', 12n);
      const update = serviceRecord([encodeRouteMeshAdmission(ServiceWireCommand.update, descriptor('peer'))]);
      const request = serviceRecord([
        encodeServiceRecord('nodeRequest', { correlation: 1n, payloadDescriptor }),
        Buffer.from([0])
      ]);
      for (const { parts, requestSeq, expected } of [
        { parts: [], requestSeq: 1n, expected: 'dropped' },
        { parts: [Buffer.alloc(0)], requestSeq: 1n, expected: 'dropped' },
        { parts: [Buffer.from([0])], requestSeq: 1n, expected: 'dropped' },
        { parts: update, requestSeq: 1n, expected: 'dropped' },
        { parts: update, expected: 'dropped' },
        { parts: request, requestSeq: 1n, expected: 'dropped' },
        { parts: [...request, Buffer.alloc(0)], requestSeq: 1n, expected: 'dropped' }
      ]) {
        const result = await h.processReceived({
          sourceRid: 'peer',
          routeGeneration: 12n,
          parts,
          requestSeq,
          reply() {
            replies++;
          }
        });
        assert.equal(result, expected);
      }
      assert.equal(dispatches, 0);
      assert.equal(replies, 0);
    } finally {
      h.runtime.close();
    }
  });
}

test('inbound selected route sends HELLO without an outbound intent', async () => {
  const h = selectedRouteRuntime(new Map([['peer', 11n]]));
  try {
    await h.runtime.observeSelectedRoutes();
    assert.equal(
      h.sent.filter(([, command]) => command === ServiceWireCommand.hello).length,
      1
    );
  } finally {
    h.runtime.close();
  }
});
// MeshNode §7.1 and hot-path §4.2: an inbound-only route must retain its
// management wake until ADMIT, even after a crossed HELLO admits its descriptor.
for (const crossedHello of [false, true]) {
  test(`maintenance follows the probe cadence until inbound selected route receives ADMIT (crossedHello=${crossedHello})`, async (t) => {
    const now = 1000;
    t.mock.method(performance, 'now', () => now);
    const h = selectedRouteRuntime(new Map([['peer', 11n]]));
    const receive = (command) =>
      h.processReceived({
        sourceRid: 'peer',
        routeGeneration: 11n,
        parts: serviceRecord([encodeRouteMeshAdmission(command, descriptor('peer'))])
      });
    try {
      await h.runtime.observeSelectedRoutes();
      if (crossedHello) await receive(ServiceWireCommand.hello);
      h.runtime.liveness.tick(now);
      assert.equal(h.runtime.nextMaintenanceDeadlineMs(now), now + 5000);
      const hellos = () =>
        h.sent.filter(([, command]) => command === ServiceWireCommand.hello).length;
      const initial = hellos();
      h.runtime.tickLiveness(now + 5000);
      assert.equal(hellos(), initial + 1);
      await receive(ServiceWireCommand.admit);
      h.runtime.liveness.tick(now);
      assert.ok(h.runtime.nextMaintenanceDeadlineMs(now) > now);
      h.runtime.tickLiveness(now);
      assert.equal(hellos(), initial + 1);
    } finally {
      h.runtime.close();
    }
  });
}

test('liveness maintenance resends HELLO until the selected route receives ADMIT', async (t) => {
  t.mock.method(performance, 'now', () => 0);
  const h = selectedRouteRuntime(new Map([['peer', 11n]]));
  try {
    h.runtime.connectPeerByRoutingId(descriptor('peer').advertisedEndpoint, 'peer');
    await h.runtime.observeSelectedRoutes();
    const initial = h.sent.filter(
      ([, command]) => command === ServiceWireCommand.hello
    ).length;
    h.runtime.tickLiveness(5000);
    await turn();
    assert.equal(
      h.sent.filter(([, command]) => command === ServiceWireCommand.hello).length,
      initial + 1
    );
  } finally {
    h.runtime.close();
  }
});

for (const beforeSnapshot of [false, true]) {
  test(`remote ADMIT stops HELLO and resets only on route replacement (beforeSnapshot=${beforeSnapshot})`, async (t) => {
    let now = 0;
    t.mock.method(performance, 'now', () => now);
    const routes = new Map([['peer', 11n]]);
    const h = selectedRouteRuntime(routes);
    const receive = (command, routeGeneration) =>
      h.processReceived({
        sourceRid: 'peer',
        routeGeneration,
        parts: serviceRecord([encodeRouteMeshAdmission(command, descriptor('peer'))])
      });
    const hellos = () =>
      h.sent.filter(([, command]) => command === ServiceWireCommand.hello).length;
    try {
      await h.runtime.observeSelectedRoutes();
      await receive(ServiceWireCommand.admit, 11n);
      await h.runtime.observeSelectedRoutes();
      const accepted = hellos();
      await receive(ServiceWireCommand.hello, 11n);
      await receive(ServiceWireCommand.update, 11n);
      h.runtime.tickLiveness();
      assert.equal(hellos(), accepted, 'HELLO and UPDATE must preserve the received ADMIT');
      routes.set('peer', 12n);
      // The reply to route 11's HELLO arrives on route 12 before its first HELLO.
      if (beforeSnapshot) {
        await receive(ServiceWireCommand.admit, 12n);
        assert.equal(h.runtime.isPeerRouteReady('peer'), false);
        h.runtime.tickLiveness(now);
      }
      await h.runtime.observeSelectedRoutes();
      assert.equal(hellos(), accepted + 1);
      if (!beforeSnapshot) {
        await receive(ServiceWireCommand.hello, 12n);
        now += 5000;
        h.runtime.tickLiveness();
        assert.equal(
          hellos(),
          accepted + 2,
          'receiving HELLO alone must not stop HELLO submission'
        );
      }
      await receive(ServiceWireCommand.admit, 12n);
      assert.equal(h.runtime.isPeerRouteReady('peer'), true);
      const completed = hellos();
      h.runtime.tickLiveness();
      assert.equal(hellos(), completed);
    } finally {
      h.runtime.close();
    }
  });
}

for (const accepted of [false, true]) {
  test(`early ADMIT prompts a HELLO after pending submission (accepted=${accepted})`, async (t) => {
    t.mock.method(performance, 'now', () => 0);
    const routes = new Map([['peer', 11n]]);
    let complete;
    const h = selectedRouteRuntime(routes, () => {
      if (routes.get('peer') === 12n && complete === undefined) {
        return {
          result: SubmitResult.Backpressured,
          admitted: new Promise((resolve, reject) => {
            complete = () => {
              if (accepted) resolve();
              else reject(new ZLinkBackendResultError('submit', SubmitResult.NotConnected));
            };
          })
        };
      }
      return { result: SubmitResult.Ok, admitted: Promise.resolve() };
    });
    const admit = () =>
      h.processReceived({
        sourceRid: 'peer',
        routeGeneration: 12n,
        parts: serviceRecord([
          encodeRouteMeshAdmission(ServiceWireCommand.admit, descriptor('peer'))
        ])
      });
    try {
      await h.runtime.observeSelectedRoutes();
      routes.set('peer', 12n);
      await h.runtime.observeSelectedRoutes();
      await admit();
      assert.equal(h.runtime.isPeerRouteReady('peer'), false);
      const pending = [...h.runtime.controlSends.values()][0].task;
      complete();
      assert.equal(await pending, accepted);
      assert.equal(h.runtime.isPeerRouteReady('peer'), false);
      h.runtime.tickLiveness(0);
      assert.deepEqual(
        h.sent.map(([, command]) => command),
        [ServiceWireCommand.hello, ServiceWireCommand.hello, ServiceWireCommand.hello]
      );
      await admit();
      assert.equal(h.runtime.isPeerRouteReady('peer'), true);
    } finally {
      h.runtime.close();
    }
  });
}

test('peer route readiness wait uses existing admission notifications and removes listeners', async () => {
  const h = selectedRouteRuntime(new Map([['peer', 11n]]));
  const peer = descriptor('peer');
  try {
    const ready = h.runtime.waitForPeerRoute('peer', 1n, BigInt(Date.now() + 10000));
    assert.equal(h.runtime.pendingOperationCount, 1);
    h.runtime.connectPeerByRoutingId(peer.advertisedEndpoint, 'peer');
    await h.runtime.observeSelectedRoutes();
    await h.processReceived({
      sourceRid: 'peer',
      routeGeneration: 11n,
      parts: serviceRecord([Buffer.from(encodeRouteMeshAdmission(ServiceWireCommand.admit, peer))])
    });
    await ready;
    assert.equal(h.runtime.pendingOperationCount, 0);
    assert.equal(h.runtime[inspectRuntime]().peerRouteObservers, 0);
    // A different lifecycle must wait even when the RID has a ready route.
    const stale = h.runtime.waitForPeerRoute('peer', 2n, BigInt(Date.now() + 10000));
    const rejected = assert.rejects(stale, (error) => {
      assert.ok(error instanceof framework.ZLinkFrameworkException);
      assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
      return true;
    });
    h.runtime.expireOperations(performance.now() + 20000, performance.now() + 1000);
    await rejected;
    assert.equal(h.runtime.pendingOperationCount, 0);
    assert.equal(h.runtime[inspectRuntime]().peerRouteObservers, 0);
  } finally {
    h.runtime.close();
  }
});

for (const terminal of ['deadline', 'cancel', 'close']) {
  test(`peer route readiness ends on ${terminal} without a relocation timer`, async () => {
    const h = selectedRouteRuntime(new Map());
    const controller = new AbortController();
    try {
      const wait = h.runtime.waitForPeerRoute(
        'missing',
        1n,
        BigInt(Date.now() + 10000),
        controller.signal
      );
      const rejected = assert.rejects(wait);
      if (terminal === 'deadline')
        h.runtime.expireOperations(performance.now() + 20000, performance.now() + 1000);
      if (terminal === 'cancel') controller.abort(new Error('target stopped'));
      if (terminal === 'close') h.runtime.close();
      await rejected;
      assert.equal(h.runtime.pendingOperationCount, 0);
      assert.equal(h.runtime[inspectRuntime]().peerRouteObservers, 0);
    } finally {
      h.runtime.close();
    }
  });
}

// Hot-path §4.2: the registry owns the deadline; an admitted route has no
// HELLO exchange to maintain between probe/timeout deadlines.
test('idle liveness maintenance does not enumerate routes or control sends', async (t) => {
  t.mock.method(performance, 'now', () => 0);
  const h = selectedRouteRuntime(new Map([['peer', 11n]]));
  try {
    await h.runtime.observeSelectedRoutes();
    await h.processReceived({
      sourceRid: 'peer',
      routeGeneration: 11n,
      parts: serviceRecord([encodeRouteMeshAdmission(ServiceWireCommand.admit, descriptor('peer'))])
    });
    assert.equal(h.runtime.tickLiveness(0).probes.length, 1);
    assert.equal(h.runtime.liveness.nextDeadlineMs(), 5000);
    assert.equal(h.runtime[inspectRuntime]().pendingControlSends, 0);
    const routes = t.mock.method(h.runtime.selectedRoutes, 'keys');
    const controls = t.mock.method(h.runtime.controlSends, 'values');
    const peers = t.mock.method(h.runtime.liveness.peers, Symbol.iterator);
    for (const now of [1, 1000, 4999]) {
      assert.deepEqual(h.runtime.tickLiveness(now), { probes: [], timedOutNodes: [] });
      assert.equal(h.runtime.nextMaintenanceDeadlineMs(now), 5000);
    }
    assert.equal(routes.mock.callCount(), 0);
    assert.equal(controls.mock.callCount(), 0);
    assert.equal(peers.mock.callCount(), 0);
  } finally {
    h.runtime.close();
  }
});

for (const requestCount of [1, 64]) {
  test(`a receive rotation maintains liveness once for ${requestCount} requests and once when idle`, async (t) => {
    t.mock.method(performance, 'now', () => 0);
    const h = selectedRouteRuntime(new Map([['peer', 11n]]));
    let received = 0;
    let closedRecords = 0;
    try {
      await h.runtime.observeSelectedRoutes();
      await h.processReceived({
        sourceRid: 'peer',
        routeGeneration: 11n,
        parts: serviceRecord([encodeRouteMeshAdmission(ServiceWireCommand.admit, descriptor('peer'))])
      });
      h.runtime.tickLiveness(0);
      t.mock.method(performance, 'now', () => 1000);
      h.runtime.setServiceIngress(() => {
        received++;
        return 'infrastructure';
      });
      t.mock.method(h.router, 'receive', () =>
        received < requestCount
          ? {
              sourceRid: 'peer',
              sourceRoute: Buffer.from('peer'),
              routeGeneration: 11n,
              requestSeq: BigInt(received + 1),
              parts: serviceRecord([encodeServiceRecord('nodeRequest', { correlation: BigInt(received + 1), payloadDescriptor }), Buffer.from([0])]),
              close() {
                closedRecords++;
              }
            }
          : undefined
      );
      const ticks = t.mock.method(h.runtime, 'tickLiveness');
      const routes = t.mock.method(h.runtime.selectedRoutes, 'keys');
      assert.equal(await h.runtime.pumpBatch(true), requestCount === 64);
      assert.equal(received, requestCount);
      assert.equal(closedRecords, requestCount);
      assert.equal(ticks.mock.callCount(), 1);
      assert.equal(await h.runtime.pumpBatch(true), false);
      assert.equal(ticks.mock.callCount(), 2);
      assert.equal(await h.runtime.pumpBatch(false), false);
      assert.equal(ticks.mock.callCount(), 3);
      assert.equal(routes.mock.callCount(), 0);
      h.runtime.close();
      await h.runtime.pumpBatch(false);
      assert.equal(ticks.mock.callCount(), 3);
    } finally {
      h.runtime.close();
    }
  });
}

test('maintenance preserves probe boundaries, ACK expiry and replacement admission', async (t) => {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const routes = new Map([['peer', 11n]]);
  const h = selectedRouteRuntime(routes);
  const admit = (generation) =>
    h.processReceived({
      sourceRid: 'peer',
      routeGeneration: generation,
      parts: serviceRecord([encodeRouteMeshAdmission(ServiceWireCommand.admit, descriptor('peer'))])
    });
  try {
    await h.runtime.observeSelectedRoutes();
    await admit(11n);
    const probesSent = () =>
      h.sent.filter(([, command]) => command === ServiceWireCommand.livenessProbe).length;
    const first = h.runtime.tickLiveness(0).probes[0];
    assert.equal(probesSent(), 1);
    assert.equal(h.runtime.tickLiveness(4999).probes.length, 0);
    assert.equal(probesSent(), 1);
    assert.equal(h.runtime.tickLiveness(5000).probes[0].probeId, first.probeId);
    assert.equal(probesSent(), 2);
    now = 6000;
    await h.processReceived({
      sourceRid: 'peer',
      routeGeneration: 11n,
      parts: serviceRecord([
        encodeServiceRecord('livenessAck', { probeId: first.probeId })
      ])
    });
    assert.equal(h.runtime.tickLiveness(9999).probes.length, 0);
    assert.notEqual(h.runtime.tickLiveness(10000).probes[0].probeId, first.probeId);
    assert.equal(probesSent(), 3);
    assert.deepEqual(h.runtime.tickLiveness(20999).timedOutNodes, []);
    assert.deepEqual(h.runtime.tickLiveness(21000).timedOutNodes, ['peer']);
    h.runtime.tickLiveness(21001);
    assert.deepEqual(h.disconnected, ['peer']);
    assert.deepEqual(h.admissionsEnded, ['peer']);
    now = 22000;
    routes.set('peer', 12n);
    await h.runtime.observeSelectedRoutes();
    await admit(12n);
    assert.equal(h.runtime.tickLiveness(now).probes[0].connectionId, 12n);
    assert.deepEqual(h.runtime.tickLiveness(36999).timedOutNodes, []);
    assert.deepEqual(h.runtime.tickLiveness(37000).timedOutNodes, ['peer']);
    assert.deepEqual(h.disconnected, ['peer', 'peer']);
  } finally {
    h.runtime.close();
  }
});

for (const initiallySealed of [false, true]) {
  test(`HELLO maintenance resumes after admission reopens (initiallySealed=${initiallySealed})`, async (t) => {
    let now = 0;
    t.mock.method(performance, 'now', () => now);
    let sealed = initiallySealed;
    const h = selectedRouteRuntime(new Map([['peer', 11n]]), undefined, {
      peerAdmissionSealed: () => sealed
    });
    const hellos = () =>
      h.sent.filter(([, command]) => command === ServiceWireCommand.hello);
    try {
      await h.runtime.observeSelectedRoutes();
      const before = hellos().length;
      sealed = true;
      await h.runtime.updateLocalDescriptor({ channelName: 'alpha', channelWeight: 42 });
      h.runtime.tickLiveness(0);
      assert.equal(hellos().length, before);
      assert.equal(h.runtime.nextMaintenanceDeadlineMs(0), Infinity);
      sealed = false;
      now = 1000;
      assert.equal(h.runtime.nextMaintenanceDeadlineMs(now), 6000);
      const initial = initiallySealed ? 1 : 0;
      assert.equal(
        hellos().length,
        before + initial,
        'only an unsubmitted first HELLO starts immediately'
      );
      now = 5999;
      h.runtime.tickLiveness(now);
      assert.equal(hellos().length, before + initial);
      now = 6000;
      h.runtime.tickLiveness(now);
      assert.equal(hellos().length, before + initial + 1);
      if (before !== 0) assert.deepEqual(hellos()[1][2], hellos()[0][2]);
    } finally {
      h.runtime.close();
    }
  });
}

test('a HELLO submission completed while admission is sealed remains resumable', async (t) => {
  t.mock.method(performance, 'now', () => 0);
  let sealed = false;
  let complete;
  const h = selectedRouteRuntime(
    new Map([['peer', 11n]]),
    () => ({
      result: SubmitResult.Backpressured,
      admitted: new Promise((resolve) => {
        complete = resolve;
      })
    }),
    { peerAdmissionSealed: () => sealed }
  );
  try {
    await h.runtime.observeSelectedRoutes();
    sealed = true;
    const pending = [...h.runtime.controlSends.values()][0].task;
    h.runtime.tickLiveness(0);
    assert.equal([...h.runtime.controlSends.values()][0]?.task, pending);
    assert.equal(h.sent.length, 1);
    complete();
    await Promise.resolve();
    await Promise.resolve();
    sealed = false;
    assert.equal(h.runtime.nextMaintenanceDeadlineMs(1000), 6000);
    h.runtime.tickLiveness(6000);
    assert.equal(h.sent.length, 2);
  } finally {
    h.runtime.close();
    complete?.();
    await Promise.resolve();
  }
});

test('a pending non-HELLO control with a current route waits for completion readiness', async (t) => {
  const now = 1000;
  t.mock.method(performance, 'now', () => now);
  const h = selectedRouteRuntime(new Map());
  let complete;
  let attempts = 0;
  try {
    h.runtime.startControlSend(
      'peer',
      ServiceWireCommand.livenessProbe,
      () => {
        attempts++;
        return new Promise((resolve) => {
          complete = resolve;
        });
      },
      () => true
    );
    const pending = [...h.runtime.controlSends.values()][0].task;
    assert.equal(
      h.runtime.nextMaintenanceDeadlineMs(now),
      Infinity,
      'a current route is not readiness for an outstanding Core submission'
    );
    h.runtime.tickLiveness(now);
    assert.equal(attempts, 1);
    complete(true);
    await pending;
    assert.equal(h.runtime[inspectRuntime]().pendingControlSends, 0);
    assert.equal(h.runtime.nextMaintenanceDeadlineMs(now), Infinity);
  } finally {
    complete?.(true);
    h.runtime.close();
  }
});

// MeshNode §7.1: REJECT ends logical admission, retaining the selected route and intent.
for (const phase of ['unadmitted', 'hello', 'admit']) {
  test(`REJECT resumes the existing HELLO cadence after ${phase}`, async (t) => {
    let now = 1000;
    t.mock.method(performance, 'now', () => now);
    const routes = new Map([['peer', 11n]]);
    const h = selectedRouteRuntime(routes, undefined, { probeIntervalMs: 100 });
    const helloCount = () => h.sent.filter(([, command]) => command === ServiceWireCommand.hello).length;
    const receive = (command) => h.processReceived({
      sourceRid: 'peer', routeGeneration: 11n,
      parts: serviceRecord([command === ServiceWireCommand.reject
        ? encodeServiceRecord('reject', { reason: 2 })
        : encodeRouteMeshAdmission(command, descriptor('peer'))])
    });
    let intentRemoved = 0;
    const stop = h.runtime.observePeerConnectionIntentRemoved(() => intentRemoved++);
    try {
      h.runtime.connectPeer(descriptor('peer').advertisedEndpoint, descriptor('peer'));
      await h.runtime.observeSelectedRoutes();
      if (phase !== 'unadmitted') {
        await receive(ServiceWireCommand[phase]);
        assert.ok(h.runtime.topology.admittedPeer('peer'));
        assert.ok(h.runtime.liveness.peers.has('peer'));
      }
      h.runtime.tickLiveness(now);
      assert.equal(helloCount(), 1);
      now = 1020;
      assert.equal(await receive(ServiceWireCommand.reject), 'infrastructure');
      assert.equal(h.runtime.topology.admittedPeer('peer'), undefined, 'REJECT removes admission');
      assert.equal(h.runtime.liveness.peers.has('peer'), false, 'REJECT removes liveness admission');
      assert.equal(h.runtime.isPeerRouteReady('peer'), false);
      assert.equal(h.runtime.expectedPeers.size, 1, 'connection intent remains');
      assert.deepEqual([...routes], [['peer', 11n]], 'Core selected route remains');
      assert.deepEqual(h.disconnected, []);
      assert.equal(intentRemoved, 0);
      assert.equal(helloCount(), 1, 'REJECT does not send an immediate retry');
      // An already pending HELLO keeps its period; a completed admission starts at REJECT.
      const due = phase === 'admit' ? 1120 : 1100;
      const deadline = h.runtime.nextMaintenanceDeadlineMs(now);
      assert.ok(deadline > now && deadline <= due);
      now += 10;
      await receive(ServiceWireCommand.reject);
      assert.equal(h.runtime.nextMaintenanceDeadlineMs(now), deadline, 'repeated REJECT does not restart a timer');
      now = due - 1;
      assert.deepEqual(h.runtime.tickLiveness(now), { probes: [], timedOutNodes: [] });
      assert.equal(helloCount(), 1);
      assert.equal(h.runtime.nextMaintenanceDeadlineMs(now), due);
      now = due;
      assert.deepEqual(h.runtime.tickLiveness(now), { probes: [], timedOutNodes: [] });
      assert.equal(helloCount(), 2, 'the normal management period resends HELLO');
      now += 100;
      h.runtime.tickLiveness(now);
      assert.equal(helloCount(), 3);
      await receive(ServiceWireCommand.admit);
      assert.equal(h.runtime.isPeerRouteReady('peer'), true);
      now += 100;
      h.runtime.tickLiveness(now);
      assert.equal(helloCount(), 3, 'ADMIT stops retransmission');
      assert.deepEqual(h.admissionsEnded, phase === 'unadmitted' ? [] : ['peer']);
    } finally {
      stop();
      h.runtime.close();
    }
  });
}

for (const invalid of ['ended-route', 'malformed']) {
  test(`REJECT from ${invalid} preserves current admission`, async (t) => {
    t.mock.method(performance, 'now', () => 1000);
    const h = selectedRouteRuntime(new Map([['peer', 11n]]));
    try {
      await h.runtime.observeSelectedRoutes();
      await h.processReceived({
        sourceRid: 'peer', routeGeneration: 11n,
        parts: serviceRecord([encodeRouteMeshAdmission(ServiceWireCommand.admit, descriptor('peer'))])
      });
      const [frame] = serviceRecord([encodeServiceRecord('reject', { reason: 2 })]);
      const result = await h.processReceived({
        sourceRid: 'peer', routeGeneration: invalid === 'ended-route' ? 10n : 11n,
        parts: [invalid === 'malformed' ? frame.subarray(0, frame.length - 1) : frame]
      });
      assert.equal(result, invalid === 'malformed' ? 'protocolError' : 'dropped');
      assert.equal(h.runtime.isPeerRouteReady('peer'), true);
      assert.ok(h.runtime.liveness.peers.has('peer'));
      assert.deepEqual(h.admissionsEnded, []);
    } finally {
      h.runtime.close();
    }
  });
}
