'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');

const { RequestResult } = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkNodeRawBindingPort
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const {
  ZLinkFrameworkErrorKind: ErrorKind,
  ZLinkFrameworkTerminationOutcome: TerminationOutcome,
  ZLinkFrameworkTerminationReason: TerminationReason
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
    assertReleasedWithoutSend() {
      assert.equal(routeUnsubscriptions, 1);
      assert.equal(intentUnsubscriptions, 1);
      assert.equal(activeRouteSubscriptions, 0);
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
  'draining cancels an unsent remote entry spot join without delaying shutdown',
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
  }
);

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
