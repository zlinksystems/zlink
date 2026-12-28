'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');

const { RequestResult } = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const nest = require('../../packages/nestjs/dist');
const {
  requestDurableService
} = require('../../packages/framework/dist/runtime/foundation/durable-service-request');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  ZLinkNodeRawBindingPort
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const {
  ZLinkFrameworkErrorKind: ErrorKind,
  ZLinkFrameworkRelocationMode: RelocationMode,
  ZLinkFrameworkRelocationOutcome: RelocationOutcome,
  ZLinkFrameworkRelocationReason: RelocationReason,
  ZLinkFrameworkRuntimeState: RuntimeState,
  ZLinkFrameworkTerminationOutcome: TerminationOutcome,
  ZLinkFrameworkTerminationReason: TerminationReason,
  ZLinkInMemoryProviderLocationStore,
  ZLinkLocationStoreRepository
} = framework;

const NAME = 'draining-presubmit';
const SERVER_RID = 'draining-presubmit-server';
const CLIENT_RID = 'draining-presubmit-client';
const LONG_TIMEOUT_MS = 30_000;
const SHUTDOWN_DEADLINE_MS = 3_000;
const FAST_SHUTDOWN_BOUND_MS = 1_500;
const READY_TIMEOUT_MS = 10_000;
const GUARD = { timeout: 30_000 };

class Echo {
  constructor(step) {
    this.step = step;
  }
}

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

async function waitUntil(predicate, description, timeoutMs = READY_TIMEOUT_MS) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.fail(description);
}

function observeRouteWait(t) {
  const originalCreateHost = ZLinkNodeRawBindingPort.prototype.createHost;
  const originalObserveRoute = RawServiceMeshRuntime.prototype.observePeerRouteChanged;
  const originalObserveIntent = RawServiceMeshRuntime.prototype.observePeerConnectionIntentRemoved;
  const originalRequestService = RawServiceMeshRuntime.prototype.requestService;

  let armed = false;
  let routeSubscriptions = 0;
  let routeUnsubscriptions = 0;
  let activeRouteSubscriptions = 0;
  let intentSubscriptions = 0;
  let intentUnsubscriptions = 0;
  let activeIntentSubscriptions = 0;
  let serviceRequests = 0;
  let routerRequests = 0;
  const waitEntered = deferred();

  t.mock.method(ZLinkNodeRawBindingPort.prototype, 'createHost', function (...args) {
    const hostPort = originalCreateHost.apply(this, args);
    const originalCreateRouter = hostPort.createRouter.bind(hostPort);
    hostPort.createRouter = function (...routerArgs) {
      const router = originalCreateRouter(...routerArgs);
      const originalRequest = router.request.bind(router);
      router.request = function (...reqArgs) {
        if (armed) routerRequests += 1;
        return originalRequest(...reqArgs);
      };
      return router;
    };
    return hostPort;
  });

  t.mock.method(RawServiceMeshRuntime.prototype, 'observePeerRouteChanged', function (listener) {
    const unobserve = originalObserveRoute.call(this, listener);
    if (!armed) return unobserve;
    routeSubscriptions += 1;
    activeRouteSubscriptions += 1;
    let removed = false;
    return () => {
      if (removed) return;
      removed = true;
      routeUnsubscriptions += 1;
      activeRouteSubscriptions -= 1;
      unobserve();
    };
  });

  t.mock.method(
    RawServiceMeshRuntime.prototype,
    'observePeerConnectionIntentRemoved',
    function (listener) {
      const unobserve = originalObserveIntent.call(this, listener);
      if (!armed) return unobserve;
      intentSubscriptions += 1;
      activeIntentSubscriptions += 1;
      waitEntered.resolve();
      let removed = false;
      return () => {
        if (removed) return;
        removed = true;
        intentUnsubscriptions += 1;
        activeIntentSubscriptions -= 1;
        unobserve();
      };
    }
  );

  t.mock.method(RawServiceMeshRuntime.prototype, 'requestService', function (...args) {
    if (armed) serviceRequests += 1;
    return originalRequestService.apply(this, args);
  });

  return {
    arm() {
      armed = true;
    },
    async waitUntilSubscribed(isSettled) {
      await Promise.race([
        waitEntered.promise,
        new Promise((_, reject) =>
          setTimeout(
            () => reject(new Error('request did not enter route wait before timeout')),
            READY_TIMEOUT_MS
          )
        )
      ]);
      assert.equal(routeSubscriptions, 1);
      assert.equal(intentSubscriptions, 1);
      assert.equal(activeRouteSubscriptions, 1);
      assert.equal(activeIntentSubscriptions, 1);
      assert.equal(serviceRequests, 0);
      assert.equal(routerRequests, 0);
      assert.equal(isSettled(), false);
    },
    async waitUntilIntentSubscribed(isSettled) {
      await Promise.race([
        waitEntered.promise,
        new Promise((_, reject) =>
          setTimeout(
            () => reject(new Error('request did not enter connection intent wait before timeout')),
            READY_TIMEOUT_MS
          )
        )
      ]);
      assert.equal(intentSubscriptions, 1);
      assert.equal(activeIntentSubscriptions, 1);
      assert.equal(serviceRequests, 0);
      assert.equal(routerRequests, 0);
      assert.equal(isSettled(), false);
    },
    assertReleasedWithoutSend() {
      assert.equal(routeUnsubscriptions, 1);
      assert.equal(intentUnsubscriptions, 1);
      assert.equal(activeRouteSubscriptions, 0);
      assert.equal(activeIntentSubscriptions, 0);
      assert.equal(serviceRequests, 0);
      assert.equal(routerRequests, 0);
    },
    assertStillWaiting() {
      assert.equal(activeRouteSubscriptions, 1);
      assert.equal(activeIntentSubscriptions, 1);
      assert.equal(serviceRequests, 0);
    },
    assertIntentStillWaiting() {
      assert.equal(activeIntentSubscriptions, 1);
      assert.equal(serviceRequests, 0);
    },
    assertIntentReleasedWithoutSend() {
      assert.equal(intentUnsubscriptions, 1);
      assert.equal(activeIntentSubscriptions, 0);
      assert.equal(serviceRequests, 0);
      assert.equal(routerRequests, 0);
    }
  };
}

async function startHost(configure) {
  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions(configure)
  );
  const host = new framework.ZLinkFrameworkRuntimeHost({
    registration,
    providerResolver: { resolve: (type) => new type() }
  });
  await host.start();
  const client = new framework.DefaultZLinkRouteClient(
    registration,
    host.routeTransport,
    host.spotRouterChannelIdForMesh,
    host.channelTransport
  );
  return {
    host,
    client,
    node: host.requirePrimaryMeshNode(),
    completions: host.spotNodeRuntime.meshCompletionTable(NAME),
    requestToNode(step, timeoutMs = LONG_TIMEOUT_MS) {
      return client.requestToNode(NAME, SERVER_RID, new Echo(step)).timeout(timeoutMs).submit();
    },
    shutdown: (deadlineMs = SHUTDOWN_DEADLINE_MS) => host.shutdown({ deadlineMs })
  };
}

async function startHosts(t, { connect = false } = {}) {
  const entered = deferred();
  const released = deferred();
  const EchoHandler = class Echo {
    async handle({ step }) {
      if (step === 'hold') {
        entered.resolve();
        await released.promise;
      }
      return { value: 'done' };
    }
  };
  const server = await startHost((builder) => {
    const node = builder.addRouteMesh(NAME).listen('tcp://127.0.0.1:0').routingId(SERVER_RID);
    node.addRouteRequestHandler(EchoHandler);
  });
  t.after(async () => {
    released.resolve();
    await client?.host.stop();
    await server.host.stop();
  });
  const { endpoint } = server.host.getListenerStatus('routeMesh', NAME);
  const client = await startHost((builder) => {
    const node = builder.addRouteMesh(NAME).listen('tcp://127.0.0.1:0').routingId(CLIENT_RID);
    if (connect) node.peerConnections().connect(SERVER_RID, endpoint);
  });
  if (connect) {
    await waitUntil(
      () =>
        client.host.routeMeshRuntime
          .snapshot(NAME)
          .peers.some(({ state }) => state === framework.ZLinkPeerState.Ready),
      'client did not reach ready peer state'
    );
  } else {
    const { lifecycleGeneration } = server.node.status();
    client.node.expectPeer({
      endpoint,
      nodeRoutingId: SERVER_RID,
      securityIdentity: 'default',
      lifecycleGeneration
    });
  }
  return { server, client, entered, released };
}

function assertStopped(result) {
  assert.deepEqual(result, {
    outcome: TerminationOutcome.Stopped,
    reason: TerminationReason.None
  });
}

test('draining cancels an unsent mesh node request without delaying shutdown', GUARD, async (t) => {
  const routeWait = observeRouteWait(t);
  const { client } = await startHosts(t, { connect: false });
  const claim = client.host.admission.claim(NAME, 'unsent-mesh-request');
  let settled = false;
  routeWait.arm();
  const outcome = client
    .requestToNode('echo')
    .then(
      (reply) => ({ ok: true, value: reply.value }),
      (error) => ({ ok: false, kind: error.kind ?? error.name })
    )
    .finally(() => {
      settled = true;
      claim.close();
    });
  await routeWait.waitUntilSubscribed(() => settled);

  const startedAt = performance.now();
  const result = await client.shutdown(SHUTDOWN_DEADLINE_MS);
  const elapsedMs = performance.now() - startedAt;

  assertStopped(result);
  assert.ok(elapsedMs < FAST_SHUTDOWN_BOUND_MS, `shutdown took ${Math.round(elapsedMs)}ms`);
  assert.deepEqual(await outcome, { ok: false, kind: ErrorKind.ShuttingDown });
  routeWait.assertReleasedWithoutSend();
});

test('draining cancels an unsent actor request without delaying shutdown', GUARD, async (t) => {
  const routeWait = observeRouteWait(t);
  const { server, client } = await startHosts(t, { connect: false });
  const targetNodeGeneration = server.node.status().lifecycleGeneration;
  const targetActor = {
    meshName: NAME,
    nodeRid: SERVER_RID,
    actorId: 'target-actor',
    generation: 1n
  };
  const claim = client.host.admission.claim(NAME, 'unsent-actor-request');
  let settled = false;
  routeWait.arm();
  const completionPromise = client.completions
    .submit(() =>
      client.node.requestToActor(targetActor, [Buffer.from('payload')], {
        timeoutMs: LONG_TIMEOUT_MS,
        routeFence: {
          actor: targetActor,
          targetNodeGeneration,
          authorityOwnerGeneration: 1n,
          ownerLeaseGeneration: 1n
        }
      })
    )
    .finally(() => {
      settled = true;
      claim.close();
    });
  await routeWait.waitUntilSubscribed(() => settled);

  const startedAt = performance.now();
  const result = await client.shutdown(SHUTDOWN_DEADLINE_MS);
  const elapsedMs = performance.now() - startedAt;

  assertStopped(result);
  assert.ok(elapsedMs < FAST_SHUTDOWN_BOUND_MS, `shutdown took ${Math.round(elapsedMs)}ms`);
  const completion = await completionPromise;
  assert.equal(completion.terminalResult, RequestResult.Terminated);
  assert.equal(completion.failureCode, 0);
  routeWait.assertReleasedWithoutSend();
});

test(
  'draining leaves an unsent remote entry spot join waiting until shutdown',
  GUARD,
  async (t) => {
    const routeWait = observeRouteWait(t);
    const { server, client } = await startHosts(t, { connect: false });
    const targetStatus = server.node.status();
    const targetEntrySpotId = server.node.entrySpot().routingId;
    const targetSpotGeneration = server.node.entrySpot().status().lifecycleGeneration;
    const sourceActor = client.node.createActor('moving-actor');
    const claim = client.host.admission.claim(NAME, 'unsent-entry-join');
    let settled = false;
    routeWait.arm();
    const completionPromise = client.completions
      .submit(() =>
        client.node.joinActorEntrySpot(
          sourceActor,
          SERVER_RID,
          {
            packetName: 'ZLinkFrameworkActorJoinRequest',
            contentType: 'application/octet-stream',
            payload: Buffer.from('join')
          },
          LONG_TIMEOUT_MS,
          {
            spot: { spotId: String(targetEntrySpotId), generation: targetSpotGeneration },
            targetNodeRid: SERVER_RID,
            targetNodeGeneration: targetStatus.lifecycleGeneration,
            authorityOwnerGeneration: 1n,
            ownerLeaseGeneration: 1n
          }
        )
      )
      .finally(() => {
        settled = true;
        claim.close();
      });
    await routeWait.waitUntilIntentSubscribed(() => settled);

    await client.node.publishDraining();
    await Promise.resolve();
    assert.equal(settled, false);
    routeWait.assertIntentStillWaiting();
    assertStopped(await client.shutdown(SHUTDOWN_DEADLINE_MS));
    await completionPromise;
    routeWait.assertIntentReleasedWithoutSend();
  }
);

test('a requested shutdown ends an unsent mesh node request before draining', GUARD, async (t) => {
  const routeWait = observeRouteWait(t);
  const { client } = await startHosts(t, { connect: false });
  let settled = false;
  routeWait.arm();
  const outcome = client
    .requestToNode('echo')
    .then(
      (reply) => ({ ok: true, value: reply.value }),
      (error) => ({ ok: false, kind: error.kind ?? error.name })
    )
    .finally(() => {
      settled = true;
    });
  await routeWait.waitUntilSubscribed(() => settled);

  client.host.shutdownRequested.abort(new Error('Shutdown requested.'));

  await waitUntil(() => settled, 'request still waits after shutdown was requested', 5_000);
  assert.equal(client.host.outboundDrainingSignal.aborted, false);
  assert.deepEqual(await outcome, { ok: false, kind: ErrorKind.ShuttingDown });
  routeWait.assertReleasedWithoutSend();
});

test('draining waits for an already-sent request to receive its reply', GUARD, async (t) => {
  const { client, entered, released } = await startHosts(t, { connect: true });
  const request = client.requestToNode('hold', LONG_TIMEOUT_MS);
  await request.admitted;
  await entered.promise;

  const shutdown = client.shutdown(5_000);
  const early = await Promise.race([
    shutdown.then(() => 'ended'),
    new Promise((resolve) => setTimeout(() => resolve('waiting'), 300))
  ]);
  assert.equal(early, 'waiting');

  released.resolve();
  assert.equal((await request).value, 'done');
  assertStopped(await shutdown);
});

test('publishing draining cancels a pending unsent mesh request immediately', GUARD, async (t) => {
  const routeWait = observeRouteWait(t);
  const { client } = await startHosts(t, { connect: false });
  let settled = false;
  routeWait.arm();
  const outcome = client
    .requestToNode('echo')
    .then(
      (reply) => ({ ok: true, value: reply.value }),
      (error) => ({ ok: false, kind: error.kind ?? error.name })
    )
    .finally(() => {
      settled = true;
    });
  await routeWait.waitUntilSubscribed(() => settled);

  await client.node.publishDraining();
  const result = await Promise.race([
    outcome,
    new Promise((resolve) => setTimeout(() => resolve('still-pending'), FAST_SHUTDOWN_BOUND_MS))
  ]);
  assert.deepEqual(result, { ok: false, kind: ErrorKind.ShuttingDown });
  routeWait.assertReleasedWithoutSend();
});

test('draining still sends control requests to an already-connected peer', GUARD, async (t) => {
  const originalRequestService = RawServiceMeshRuntime.prototype.requestService;
  let armed = false;
  let serviceRequests = 0;
  t.mock.method(RawServiceMeshRuntime.prototype, 'requestService', function (...args) {
    if (armed) serviceRequests += 1;
    return originalRequestService.apply(this, args);
  });

  const { client } = await startHosts(t, { connect: true });
  const runtime = client.node.stateful.raw;
  assert.equal(runtime.isPeerRouteReady(SERVER_RID), true);

  await client.node.publishDraining();
  assert.equal(runtime.preSubmitAbortSignal.aborted, false);
  assert.equal(runtime.applicationPreSubmitSignal?.aborted, true);
  assert.equal(runtime.isPeerRouteReady(SERVER_RID), true);

  armed = true;
  const cases = [
    [
      'requestInfrastructureControlFrames',
      () =>
        client.node.requestInfrastructureControlFrames(
          SERVER_RID,
          [Buffer.from('draining-control')],
          { timeoutMs: 250 }
        )
    ],
    [
      'boundSessionClose',
      () => {
        const pending = runtime.beginInfrastructureRequest(250);
        return requestDurableService(
          runtime,
          SERVER_RID,
          [Buffer.from('draining-bound-session-close')],
          pending,
          'boundSessionClose'
        ).then(
          (reply) => {
            pending.complete(reply);
            return reply;
          },
          (error) => {
            pending.fail(error);
            throw error;
          }
        );
      }
    ],
    [
      'spot message follow',
      () => {
        const pending = runtime.beginInfrastructureRequest(250);
        return requestDurableService(
          runtime,
          SERVER_RID,
          [Buffer.from('draining-spot-message-follow')],
          pending,
          'spot message follow'
        ).then(
          (reply) => {
            pending.complete(reply);
            return reply;
          },
          (error) => {
            pending.fail(error);
            throw error;
          }
        );
      }
    ]
  ];

  let expectedCalls = 0;
  for (const [label, invoke] of cases) {
    expectedCalls += 1;
    const startedAt = performance.now();
    const outcome = await invoke().then(
      () => ({ ok: true }),
      (error) => ({ ok: false, kind: error.kind ?? error.name, message: error.message })
    );
    const elapsedMs = performance.now() - startedAt;
    assert.equal(
      serviceRequests,
      expectedCalls,
      `${label} should call RawServiceMeshRuntime.requestService once on a ready peer during draining`
    );
    assert.notEqual(
      outcome.kind,
      ErrorKind.ShuttingDown,
      `${label} must not abort with ShuttingDown on a ready peer (elapsed ${Math.round(elapsedMs)}ms): ${outcome.message ?? ''}`
    );
  }
});

test(
  'relocation in progress finishes with ShutdownRequested when shutdown enters draining without aborting ready-peer control requests',
  GUARD,
  async (t) => {
    const originalRequestService = RawServiceMeshRuntime.prototype.requestService;
    let drainingProbeArmed = false;
    let drainingProbeCalls = 0;
    t.mock.method(RawServiceMeshRuntime.prototype, 'requestService', function (...args) {
      if (drainingProbeArmed) drainingProbeCalls += 1;
      return originalRequestService.apply(this, args);
    });

    const mesh = `draining-reloc-${randomUUID()}`;
    const sourceRid = 'source';
    const targetRid = 'target';
    const spotId = 'room';
    const key = encodeAuthorityKey('user_spot', spotId);
    const provider = new ZLinkInMemoryProviderLocationStore();
    const reader = new ZLinkLocationStoreRepository(provider);
    const heldCommit = deferred();
    const releaseCommit = deferred();
    const preserveEntered = deferred();
    const releasePreserve = deferred();
    const committed = deferred();
    let preserved;
    let holdPreserveOnce = true;
    const apps = [];
    let moving;

    t.after(async () => {
      releasePreserve.resolve();
      releaseCommit.resolve();
      try {
        await moving;
      } catch {
        // Ignore teardown failures after assertions.
      } finally {
        for (const app of apps.reverse()) await app.close();
      }
    });

    const write = provider.write.bind(provider);
    t.mock.method(provider, 'write', async (request, signal) => {
      const marker = request.mutations.find(
        (mutation) =>
          mutation.kind === 'put' && mutation.key.value.startsWith('zlink:v11:aggregate:')
      );
      if (marker === undefined) return write(request, signal);
      const { state } = JSON.parse(Buffer.from(marker.bytes).toString());
      if (state === 'committed') {
        heldCommit.resolve(marker.key);
        await releaseCommit.promise;
      }
      if (state === 'aborted' && holdPreserveOnce) {
        holdPreserveOnce = false;
        preserveEntered.resolve();
        await releasePreserve.promise;
      }
      const result = await write(request, signal);
      if (state === 'aborted' && result.kind === 'applied') {
        preserved = await reader.readAuthority(key);
      }
      return result;
    });

    class Room {
      onCreate() {
        return { accepted: true };
      }
    }
    Injectable()(Room);

    async function startRelocationHost(rid) {
      const builder = nest.zlinkFramework().addLocationStore(provider);
      builder
        .configureLocations()
        .pollingIntervalMs(20)
        .ownerLeaseRenewIntervalMs(100)
        .ownerLeaseTtlMs(5_000)
        .ownerLeaseFencingMarginMs(1_100)
        .ownerLeaseRenewTimeoutMs(500);
      const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').routingId(rid);
      route.channel(mesh).server();
      route
        .objects()
        .server()
        .addSpotFactory('room', Room, (factory) => factory.recreateOnRelocation());
      class App {}
      Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers: [Room] })(App);
      const app = await NestFactory.createApplicationContext(App, {
        logger: false,
        abortOnError: false
      });
      apps.push(app);
      const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
      const query = app.get(nest.ZLINK_LOCATION_RUNTIME_QUERY);
      await waitUntil(async () => {
        const list = await query.listMeshNodeDescriptors(mesh);
        return list.items.some(
          (item) => String(item.rid) === rid && item.state === RuntimeState.Serving
        );
      }, `descriptor for ${rid} did not reach Serving`);
      return { app, host, node: host.spotNodeRuntime.meshNode(mesh) };
    }

    const source = await startRelocationHost(sourceRid);
    await source.app.get(nest.ZLINK_SPOT_MANAGER).getOrCreate(spotId, 'room').inMesh(mesh).submit();
    const target = await startRelocationHost(targetRid);
    await waitUntil(
      () =>
        source.node.stateful.raw.isPeerRouteReady(targetRid) &&
        target.node.stateful.raw.isPeerRouteReady(sourceRid),
      'source and target peer route did not become ready'
    );

    const targetStore = target.host.serviceRelocation.options.locationStore();
    const commitAggregate = targetStore.commitAggregate.bind(targetStore);
    t.mock.method(targetStore, 'commitAggregate', (...args) => {
      const result = commitAggregate(...args);
      committed.resolve(result);
      return result;
    });

    moving = source.host.relocate({
      mode: RelocationMode.PlannedMaintenance,
      deadlineMs: 15_000
    });
    await Promise.race([
      heldCommit.promise,
      moving.then((result) =>
        assert.fail(`relocation ended before target commit: ${JSON.stringify(result)}`)
      )
    ]);

    const shutdownPromise = source.host.shutdown({ deadlineMs: 3_000 });
    await preserveEntered.promise;
    assert.equal(source.node.stateful.raw.preSubmitAbortSignal.aborted, true);
    assert.equal(source.node.stateful.raw.isPeerRouteReady(targetRid), true);

    drainingProbeArmed = true;
    const probeOutcome = await source.node
      .requestInfrastructureControlFrames(targetRid, [Buffer.from('relocation-barrier-probe')], {
        timeoutMs: 250
      })
      .then(
        () => ({ ok: true }),
        (error) => ({ ok: false, kind: error.kind ?? error.name, message: error.message })
      );
    drainingProbeArmed = false;

    releasePreserve.resolve();
    const shutdown = await shutdownPromise;
    const relocation = await moving;
    releaseCommit.resolve();

    assert.equal(
      drainingProbeCalls,
      1,
      'relocation control request on a ready peer during draining shutdown must call requestService once'
    );
    assert.notEqual(
      probeOutcome.kind,
      ErrorKind.ShuttingDown,
      `relocation control request must not abort with ShuttingDown during draining shutdown: ${probeOutcome.message ?? ''}`
    );
    assertStopped(shutdown);
    assert.equal(relocation.outcome, RelocationOutcome.Blocked);
    assert.equal(relocation.reason, RelocationReason.ShutdownRequested);
    assert.equal(preserved?.kind, 'snapshot');
    assert.equal(preserved.relocation.phase, 'aborted');
    assert.equal((await committed.promise).kind, 'stale');
  }
);
