const assert = require('node:assert/strict');
const test = require('node:test');
const { setImmediate: turn } = require('node:timers/promises');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkNodeRawBindingPort
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const {
  requestDurableService
} = require('../../packages/framework/dist/runtime/foundation/durable-service-request');
const {
  RequestRuntime
} = require('../../packages/framework/dist/runtime/foundation/request-runtime');

const ANY_LOOPBACK_PORT = 'tcp://127.0.0.1:*';
const LONG_MS = 30_000;
const WITHDRAW = Symbol.for('@zlink-systems/zlink/withdraw-request');

class Work {
  constructor(id) {
    this.id = id;
  }
}

/** Starts a target host and a client host; the target's ROUTER can be paused. */
async function startHosts(t, path) {
  const arrived = [];
  class WorkHandler {
    async handle(message) {
      arrived.push(message.id);
      return { id: message.id };
    }
  }
  const handlers = [{ packetName: 'Work', handlerType: WorkHandler }];
  const routers = [];
  const createRouterSocket = zlink.createRouterSocket;
  t.mock.method(zlink, 'createRouterSocket', (context) => {
    const router = createRouterSocket(context);
    routers.push(router);
    return router;
  });
  const hosts = [];
  t.after(async () => {
    for (const host of hosts.reverse()) await host.stop();
  });
  const start = async (options) => {
    const registration = framework.createFrameworkRegistration(options);
    const host = new framework.ZLinkFrameworkRuntimeHost({
      registration,
      providerResolver: { resolve: (type) => new type() }
    });
    hosts.push(host);
    await host.start();
    return { host, registration };
  };
  if (path === 'ClientServer') {
    const target = await start({
      channels: { work: { server: { bind: ANY_LOOPBACK_PORT }, requestHandlers: handlers } }
    });
    const [router] = routers;
    const { endpoint } = target.host.getListenerStatus('clientServer', 'work');
    const { host, registration } = await start({
      channels: { work: { client: { manualConnections: [endpoint] } } }
    });
    const client = new framework.DefaultZLinkChannelClient(registration, host.channelTransport);
    return { arrived, router, call: (work) => client.requestToChannel('work', work) };
  }
  const target = await start({
    spotNodes: {
      mesh: {
        router: { bind: ANY_LOOPBACK_PORT },
        routeRequestHandlers: handlers,
        meshChannels: { work: { server: true, requestHandlers: handlers } }
      }
    }
  });
  const [router] = routers;
  const status = target.host.requirePrimaryMeshNode().status();
  const targetRid = String(status.routingId);
  const { host, registration } = await start({
    spotNodes: {
      mesh: {
        router: {
          bind: ANY_LOOPBACK_PORT,
          manualPeerConnections: [{ peerRid: targetRid, endpoint: status.localEndpoint }]
        },
        meshChannels: { work: { client: true } }
      }
    }
  });
  while (host.routeMeshRuntime.snapshot('mesh').readyPeerCount !== 1)
    await new Promise((resolve) => setTimeout(resolve, 5));
  const client = new framework.DefaultZLinkRouteClient(
    registration,
    host.routeTransport,
    host.spotRouterChannelIdForMesh
  );
  return {
    arrived,
    router,
    call: (work) =>
      path === 'RouteMesh node'
        ? client.requestToNode('mesh', targetRid, work)
        : client.requestToChannel('work', work)
  };
}

for (const path of ['RouteMesh node', 'RouteMesh channel', 'ClientServer']) {
  for (const end of ['deadline', 'cancellation']) {
    test(
      `${path} requests that ended by ${end} before they were sent never arrive`,
      { timeout: 60_000 },
      async (t) => {
        const { arrived, router, call } = await startHosts(t, path);
        const request = (id, timeoutMs, signal) =>
          call(new Work(id)).timeout(timeoutMs).submit(signal);
        assert.deepEqual(await request('first', LONG_MS), { id: 'first' });

        // The sender hears of the pause on its own time. Until then a request is admitted.
        router.setReceiveFlowState(zlink.ReceiveFlowState.PAUSED);
        for (let admitted = true; admitted; ) {
          const probe = request('probe', 200);
          const ended = probe.then(
            () => {},
            () => {}
          );
          admitted = await probe.admitted.then(
            () => true,
            () => false
          );
          await ended;
        }
        arrived.length = 0;

        const controller = new AbortController();
        const ended = Array.from({ length: 10 }, (_, index) =>
          request(`ended-${index}`, end === 'deadline' ? 200 : LONG_MS, controller.signal)
        );
        const results = ended.flatMap((pending) => [
          assert.rejects(pending, isEndedBy(end)),
          assert.rejects(pending.admitted, isEndedBy(end))
        ]);
        await turn();
        if (end === 'cancellation') controller.abort();
        await Promise.all(results);

        const live = request('live', LONG_MS);
        router.setReceiveFlowState(zlink.ReceiveFlowState.RUNNING);
        assert.deepEqual(await live, { id: 'live' });
        // The ended requests came first. One more round trip lets any of them arrive.
        assert.deepEqual(await request('after', LONG_MS), { id: 'after' });
        assert.deepEqual(arrived, ['live', 'after']);
      }
    );
  }
}

function isEndedBy(end) {
  return (error) =>
    end === 'deadline'
      ? error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
      : error.name === 'AbortError';
}

test('a durable request that is withdrawn ends with the result of its operation', async (t) => {
  let rejectAdmitted;
  let rejectReply;
  let withdrawals = 0;
  const submission = {
    result: zlink.SubmitResult.Backpressured,
    admitted: new Promise((_resolve, reject) => {
      rejectAdmitted = reject;
    }),
    reply: new Promise((_resolve, reject) => {
      rejectReply = reject;
    }),
    [WITHDRAW]() {
      withdrawals += 1;
      const error = new DOMException('withdrawn', 'AbortError');
      rejectAdmitted(error);
      rejectReply(error);
      return true;
    }
  };
  const createRouterSocket = zlink.createRouterSocket;
  t.mock.method(zlink, 'createRouterSocket', (context) => {
    const socket = createRouterSocket(context);
    t.mock.method(socket, 'request', () => ({
      message() {
        return this;
      },
      timeout() {
        return this;
      },
      submit: () => submission
    }));
    return socket;
  });
  const context = zlink.createContext();
  const host = new ZLinkNodeRawBindingPort(context).createHost();
  const requests = new RequestRuntime();
  t.after(() => {
    requests.close();
    host.close();
    context.close();
  });
  const router = host.createRouter();
  const port = {
    observePeerRoute: () => ({ ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved: () => () => {},
    requestService: (target, parts, timeoutMs, onAdmitted, existing) =>
      router.request(
        target,
        parts,
        timeoutMs,
        (reply) => reply,
        (error) => {
          throw error;
        },
        undefined,
        onAdmitted,
        existing
      )
  };
  const pending = requests.begin(20);
  const reply = requestDurableService(port, 'target', [Buffer.from('x')], pending, 'control');
  await assert.rejects(reply, { kind: framework.ZLinkFrameworkErrorKind.DeadlineExceeded });
  assert.equal(withdrawals, 1);
  // An admission rejection that nobody handles would fail this test here.
  await turn();
});
