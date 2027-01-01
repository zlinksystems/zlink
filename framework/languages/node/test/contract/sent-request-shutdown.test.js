'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');

const framework = require('../../packages/framework/dist/internal');
const {
  OperationRegistry
} = require('../../packages/framework/dist/runtime/foundation/operation-registry');
const {
  createZLinkRequest,
  identityRequestReply
} = require('../../packages/framework/dist/runtime/messaging/request-result');

const NAME = 'work';
const SERVER_RID = 'sent-request-server';
const { ZLinkFrameworkErrorKind: ErrorKind } = framework;

// Neither is reached unless the shutdown waits for something that cannot end.
const LONG_DEADLINE_MS = 60_000;
const GUARD = { timeout: 90_000 };

class Work {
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

async function waitUntil(predicate) {
  while (!predicate()) await new Promise((resolve) => setTimeout(resolve, 10));
}

const outcomeOf = (request) =>
  request.then(
    (reply) => reply.value,
    (error) => error.kind ?? error.name
  );

// A shutdown that ignores the request ends here and fails it. One that waits stays pending,
// however long this takes.
const giveTimeToEndEarly = (shutdown) =>
  Promise.race([shutdown, new Promise((resolve) => setTimeout(resolve, 1000))]);

/** One host. `configure` adds its routes; its requests go out through `request`. */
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
    request(route, step, timeoutMs = LONG_DEADLINE_MS, signal) {
      const call =
        route === 'mesh node'
          ? client.requestToNode(NAME, SERVER_RID, new Work(step))
          : client.requestToChannel(NAME, new Work(step));
      return call.timeout(timeoutMs).submit(signal);
    },
    send(step) {
      return client.sendToChannel(NAME, new Work(step)).submit();
    },
    shutdown: (deadlineMs = LONG_DEADLINE_MS) => host.shutdown({ deadlineMs })
  };
}

/** The host that asks and the one that answers, connected unless `connect` is false. */
async function startHosts(t, route, { connect = true, ownHost = false } = {}) {
  const entered = deferred();
  const released = deferred();
  let asking;
  const WorkHandler = class Work {
    async handle({ step }) {
      if (step === 'fail') throw new Error('handler failure');
      if (step === 'echo') return { value: 'done' };
      entered.resolve();
      await released.promise;
      if (step !== 'ask own host') return { value: 'done' };
      // The stopping ClientServer server takes no new request, so this one is never sent.
      const nested = asking.request(route, 'echo', mesh ? LONG_DEADLINE_MS : 2000);
      return { value: `own host: ${await outcomeOf(nested)}` };
    }
  };
  const mesh = route !== 'ClientServer';
  const addServer = (builder) => {
    if (mesh) {
      const node = builder.addRouteMesh(NAME).listen('tcp://127.0.0.1:0').routingId(SERVER_RID);
      node.addRouteRequestHandler(WorkHandler);
      node.channel(NAME).server().addRequestHandler(WorkHandler);
    } else {
      const server = builder.addClientServerChannel(NAME).server().listen(0);
      server.setWeight(connect ? 100 : 0).addRequestHandler(WorkHandler);
      if (ownHost) builder.addClientServerChannel(NAME).client();
    }
  };
  const answering = await startHost(addServer);
  t.after(async () => {
    released.resolve();
    await asking?.host.stop();
    await answering.host.stop();
  });
  const hosts = { entered, released, answering, connect: undefined };
  const ready = () =>
    mesh
      ? asking.host.routeMeshRuntime
          .snapshot(NAME)
          .peers.some(({ state }) => state === framework.ZLinkPeerState.Ready)
      : asking.host.clientServerRuntime
          .snapshot(NAME)
          .targets.some(({ state }) => state === framework.ZLinkPeerState.Ready);
  if (ownHost) {
    asking = answering;
    if (!mesh) await waitUntil(ready);
    return Object.assign(hosts, { asking });
  }
  if (!mesh) {
    const { endpoint } = answering.host.getListenerStatus('clientServer', NAME);
    asking = await startHost((builder) =>
      builder.addClientServerChannel(NAME).client().connect(endpoint)
    );
    await waitUntil(ready);
    hosts.connect = () => {
      answering.host.channelRuntimeOptions.serverChannel(NAME).weight = 100;
    };
    return Object.assign(hosts, { asking });
  }
  const { endpoint } = answering.host.getListenerStatus('routeMesh', NAME);
  asking = await startHost((builder) => {
    const node = builder
      .addRouteMesh(NAME)
      .listen('tcp://127.0.0.1:0')
      .routingId('sent-request-client');
    node.channel(NAME).client();
    if (connect) node.peerConnections().connect(SERVER_RID, endpoint);
  });
  if (connect) await waitUntil(ready);
  else {
    // A peer that is known but not connected yet is what keeps a request waiting to be sent.
    const node = asking.host.requireMeshNode(undefined);
    const { lifecycleGeneration } = answering.host.requireMeshNode(undefined).status();
    const securityIdentity = 'default';
    node.expectPeer({ endpoint, nodeRoutingId: SERVER_RID, securityIdentity, lifecycleGeneration });
    hosts.connect = () =>
      node.connectPeer({
        endpoint,
        expectedRid: SERVER_RID,
        expectedSecurityIdentity: securityIdentity,
        expectedLifecycleGeneration: lifecycleGeneration
      });
  }
  return Object.assign(hosts, { asking });
}

const ROUTES = ['ClientServer', 'mesh channel', 'mesh node'];
// A mesh channel request with no peer to go to ends at once instead of waiting to be sent.
const WAITING_ROUTES = ['ClientServer', 'mesh node'];

function assertStopped(result) {
  assert.deepEqual(result, {
    outcome: framework.ZLinkFrameworkTerminationOutcome.Stopped,
    reason: framework.ZLinkFrameworkTerminationReason.None
  });
}

for (const route of ROUTES) {
  for (const sentLate of WAITING_ROUTES.includes(route) ? [false, true] : [false]) {
    const late = sentLate ? ' late' : '';
    test(`shutdown waits for the reply to a ${route} request it sent${late}`, GUARD, async (t) => {
      const hosts = await startHosts(t, route, { connect: !sentLate });
      const request = hosts.asking.request(route, 'hold');
      const outcome = outcomeOf(request);
      if (sentLate) await hosts.connect();
      await request.admitted;
      await hosts.entered.promise;

      const shutdown = hosts.asking.shutdown();
      await giveTimeToEndEarly(shutdown);
      hosts.released.resolve();

      assert.equal(await outcome, 'done');
      assertStopped(await shutdown);
    });
  }

  for (const [peer, expected] of [
    ['disconnected', ErrorKind.Unavailable],
    ['silent', ErrorKind.DeadlineExceeded],
    ['silent past the shutdown deadline', ErrorKind.ShuttingDown]
  ]) {
    test(`shutdown ends when the peer of a ${route} request is ${peer}`, GUARD, async (t) => {
      const hosts = await startHosts(t, route);
      const outcome = outcomeOf(
        hosts.asking.request(route, 'hold', peer === 'silent' ? 2000 : LONG_DEADLINE_MS)
      );
      await hosts.entered.promise;

      const shutdownExpiresFirst = expected === ErrorKind.ShuttingDown;
      const shutdown = hosts.asking.shutdown(shutdownExpiresFirst ? 2000 : LONG_DEADLINE_MS);
      // Disconnect the transport independently of the answering application's lifetime.
      if (peer === 'disconnected') {
        if (route === 'ClientServer') {
          const socket = hosts.answering.host.channelRuntime.clientServerServerSocket(NAME);
          socket.lingerMs = 0;
          socket.close();
        } else {
          await hosts.answering.host.requireMeshNode(undefined).close();
        }
      }

      assert.equal(await outcome, expected);
      const { reason } = await shutdown;
      assert.equal(
        reason,
        shutdownExpiresFirst
          ? framework.ZLinkFrameworkTerminationReason.DeadlineExceeded
          : framework.ZLinkFrameworkTerminationReason.None
      );
    });
  }

  for (const result of ['answered', 'failed', 'expired', 'cancelled']) {
    test(`a ${route} request that was ${result} is not waited for`, GUARD, async (t) => {
      const hosts = await startHosts(t, route);
      const step = { answered: 'echo', failed: 'fail' }[result] ?? 'hold';
      const cancellation = new AbortController();
      const outcome = outcomeOf(
        hosts.asking.request(
          route,
          step,
          result === 'expired' ? 1000 : LONG_DEADLINE_MS,
          cancellation.signal
        )
      );
      if (step === 'hold') await hosts.entered.promise;
      if (result === 'cancelled') cancellation.abort();
      assert.equal(
        await outcome,
        {
          answered: 'done',
          failed: ErrorKind.InternalFailure,
          expired: ErrorKind.DeadlineExceeded,
          cancelled: 'AbortError'
        }[result]
      );

      assertStopped(await hosts.asking.shutdown());
    });
  }
}

for (const route of WAITING_ROUTES) {
  test(`shutdown does not wait for a ${route} request that could not be sent`, GUARD, async (t) => {
    const hosts = await startHosts(t, route, { connect: false });
    const outcome = outcomeOf(hosts.asking.request(route, 'echo', 10_000));

    // Waiting for it would have ended it at its own deadline instead.
    assertStopped(await hosts.asking.shutdown());
    assert.equal(await outcome, ErrorKind.ShuttingDown);
  });

  test(`a handler asking its own host over ${route} does not stall shutdown`, GUARD, async (t) => {
    const hosts = await startHosts(t, route, { ownHost: true });
    const outcome = outcomeOf(hosts.asking.request(route, 'ask own host'));
    await hosts.entered.promise;

    const shutdown = hosts.asking.shutdown();
    await giveTimeToEndEarly(shutdown);
    hosts.released.resolve();

    // The outer request is answered, whatever the shutdown made of the nested one.
    assert.match(String(await outcome), /^own host: /);
    assertStopped(await shutdown);
  });
}

test('a real host shuts down before its deadline with ClientServer send and request waiting', GUARD, async (t) => {
  const hosts = await startHosts(t, 'ClientServer', { connect: false });
  const send = outcomeOf(hosts.asking.send('echo'));
  const request = outcomeOf(hosts.asking.request('ClientServer', 'echo'));
  const shutdown = hosts.asking.shutdown(1_000);

  assert.equal(await send, ErrorKind.ShuttingDown);
  assert.equal(await request, ErrorKind.ShuttingDown);
  assertStopped(await shutdown);
});

test('a request admitted after it ended is not waited for', async () => {
  const requests = new OperationRegistry();
  const operation = requests.register(LONG_DEADLINE_MS);
  let admit;
  const request = createZLinkRequest(
    (onAdmitted) => {
      admit = onAdmitted;
      return {
        operation,
        pending: operation.promise,
        decode: identityRequestReply,
        mapFailure: identityRequestReply
      };
    },
    undefined,
    true
  );
  requests.complete(operation.id, 'done');
  assert.equal(await request, 'done');

  admit();

  const nextTurn = new Promise((resolve) => setImmediate(resolve, 'still waiting'));
  const answered = requests.sentRequests.answered().then(() => 'answered');
  assert.equal(await Promise.race([answered, nextTurn]), 'answered');
});
