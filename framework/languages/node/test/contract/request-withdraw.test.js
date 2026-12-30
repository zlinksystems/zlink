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
const {
  ZLinkChannelOutboundOperations
} = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');

const ANY_LOOPBACK_PORT = 'tcp://127.0.0.1:*';
const LONG_MS = 30_000;
const WITHDRAW = Symbol.for('@zlink-systems/zlink:withdraw-request');

class Work {
  constructor(id, encoding) {
    this.id = id;
    Object.defineProperty(this, 'encoding', { value: encoding });
  }
}

/** An application codec. A request can carry a callback that runs while it is encoded. */
const WORK_CONTENT_TYPE = 'application/x-test-work';
const workSerializer = {
  serialize(value) {
    value.encoding?.();
    return framework.ZLinkEncodedPayload.from(Buffer.from(JSON.stringify(value)));
  },
  deserialize(payload) {
    return JSON.parse(Buffer.from(payload.data()).toString());
  }
};

/**
 * Starts a target host and a client host; the target's ROUTER can be paused.
 * `submitted` has the result of every request given to the binding.
 */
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
  const submitted = [];
  for (const factory of ['createRouterSocket', 'createDealerSocket']) {
    const create = zlink[factory];
    t.mock.method(zlink, factory, (context) => {
      const socket = create(context);
      if (factory === 'createRouterSocket') routers.push(socket);
      const request = socket.request;
      t.mock.method(socket, 'request', (...target) => {
        const operation = request.apply(socket, target);
        const submit = operation.submit;
        operation.submit = () => {
          const submission = submit.call(operation);
          submitted.push(submission.result);
          return submission;
        };
        return operation;
      });
      return socket;
    });
  }
  const hosts = [];
  t.after(async () => {
    for (const host of hosts.reverse()) await host.stop();
  });
  const start = async (options) => {
    const registration = framework.createFrameworkRegistration({
      ...options,
      codecs: { serializers: [{ contentType: WORK_CONTENT_TYPE, serializer: workSerializer }] }
    });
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
    return { arrived, submitted, router, call: (work) => client.requestToChannel('work', work) };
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
  const status = target.host.requireMeshNode(undefined).status();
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
    submitted,
    router,
    call: (work) =>
      path === 'RouteMesh node'
        ? client.requestToNode('mesh', targetRid, work)
        : client.requestToChannel('work', work)
  };
}

for (const path of ['RouteMesh node', 'RouteMesh channel', 'ClientServer']) {
  for (const end of ['deadline', 'cancellation', 'cancellation in its codec']) {
    test(
      `${path} requests that ended by ${end} before they were sent never arrive`,
      { timeout: 60_000 },
      async (t) => {
        const { arrived, submitted, router, call } = await startHosts(t, path);
        const request = (id, timeoutMs, signal, encoding) =>
          call(new Work(id, encoding)).timeout(timeoutMs).submit(signal);
        assert.deepEqual(await request('first', LONG_MS), { id: 'first' });

        // The sender hears of the pause on its own time. Until then the binding sends a request.
        router.setReceiveFlowState(zlink.ReceiveFlowState.PAUSED);
        do {
          const probe = request('probe', 200);
          probe.admitted.catch(() => {});
          await probe.catch(() => {});
        } while (submitted.at(-1) !== zlink.SubmitResult.Backpressured);
        arrived.length = 0;
        submitted.length = 0;

        const inCodec = end === 'cancellation in its codec';
        const controller = new AbortController();
        const results = Array.from({ length: 10 }, (_, index) => {
          const own = inCodec ? new AbortController() : controller;
          const pending = request(
            `ended-${index}`,
            end === 'deadline' ? 1_000 : LONG_MS,
            own.signal,
            inCodec ? () => own.abort() : undefined
          );
          return [
            assert.rejects(pending, isEndedBy(end)),
            assert.rejects(pending.admitted, isEndedBy(end))
          ];
        }).flat();
        if (!inCodec) while (submitted.length < 10) await turn();
        if (end === 'cancellation') controller.abort();
        await Promise.all(results);
        const waited = submitted.splice(0);

        const live = request('live', LONG_MS);
        router.setReceiveFlowState(zlink.ReceiveFlowState.RUNNING);
        assert.deepEqual(await live, { id: 'live' });
        // The ended requests came first. One more round trip lets any of them arrive.
        assert.deepEqual(await request('after', LONG_MS), { id: 'after' });
        assert.deepEqual(arrived, ['live', 'after']);
        assert.deepEqual(
          waited,
          inCodec ? [] : Array(10).fill(zlink.SubmitResult.Backpressured),
          'every request that reached the binding waited there for room'
        );
      }
    );
  }
}

test('a route channel request that its codec cancels is not submitted', async () => {
  const requests = new RequestRuntime();
  let submissions = 0;
  const outbound = new ZLinkChannelOutboundOperations(
    {
      routeRouter: () => ({ request: () => (submissions += 1) }),
      routeMemberStatus: () => 'connected'
    },
    { serializers: new Map([[WORK_CONTENT_TYPE, workSerializer]]) },
    { flowCreationEnabled: () => false, beginOutbound: () => undefined },
    requests
  );
  const controller = new AbortController();
  const work = new Work('canceled', () => controller.abort());
  try {
    await assert.rejects(
      outbound.routeRequest('route', 'target', 'Work', work, LONG_MS, controller.signal),
      { name: 'AbortError' }
    );
    assert.equal(submissions, 0);
  } finally {
    requests.close();
  }
});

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
