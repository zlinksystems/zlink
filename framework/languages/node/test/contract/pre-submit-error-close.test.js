'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const zlink = require('@zlink-systems/zlink');
const {
  wrapSocket
} = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');
const {
  ZLinkNodeRawBindingPort
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const {
  SERVICE_WIRE_REQUIRED_CAPABILITY
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  RequestRuntime
} = require('../../packages/framework/dist/runtime/foundation/request-runtime');
const {
  ZLinkChannelOutboundOperations
} = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist/contracts');

function makeCountingAllocator(nativeAllocate) {
  const allocated = [];
  const allocateRecord = (byteLength) => {
    const message = nativeAllocate(byteLength);
    const entry = { closes: 0 };
    const close = message.close.bind(message);
    message.close = () => {
      entry.closes += 1;
      close();
    };
    allocated.push(entry);
    return message;
  };
  return { allocateRecord, allocated };
}

function testDescriptor(nodeRoutingId) {
  return {
    meshName: 'pre-submit-mesh',
    nodeRoutingId,
    advertisedEndpoint: `inproc://${nodeRoutingId}`,
    securityIdentity: 'sec',
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    applicationVersion: 1n,
    placementWeight: 100,
    activeCapacityLimit: 10,
    pendingCapacityLimit: 10,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0,
    channels: [],
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY]
  };
}

test('ClientServer closes allocated native message once and reports timeout once when deadline expires before submit', async (t) => {
  let now = 100;
  t.mock.method(performance, 'now', () => now);
  const { allocateRecord, allocated } = makeCountingAllocator((n) => zlink.Message.allocate(n));

  let submitCalls = 0;
  const socket = wrapSocket({
    request() {
      // Advance clock past deadline inside adapter request(), BEFORE submitBindingRequest checks remainingRequestTimeout.
      now = 200;
      return {
        message() {
          return this;
        },
        timeout() {
          return this;
        },
        submit() {
          submitCalls += 1;
          throw new Error('submit must not be reached after deadline expired');
        }
      };
    },
    close() {}
  });
  socket.allocateRecord = allocateRecord;

  const runtime = new RequestRuntime();
  t.after(() => {
    runtime.close();
    return socket.dispose();
  });

  const existing = runtime.begin(10);

  const outbound = new ZLinkChannelOutboundOperations(
    {
      async awaitClientDealerForOutbound() {
        return socket;
      },
      selectedClientServerRid() {
        return 'server';
      }
    },
    { serializers: new Map() },
    {
      flowCreationEnabled() {
        return false;
      },
      beginOutbound() {
        return undefined;
      }
    },
    runtime
  );

  const errors = [];
  try {
    await outbound.request('orders', 'req', { ok: true }, 10, undefined, undefined, undefined, existing);
  } catch (error) {
    errors.push(error);
  }

  assert.equal(submitCalls, 0);
  assert.equal(allocated.length, 1);
  assert.equal(allocated[0].closes, 1, 'allocated native message must be closed exactly once');
  assert.equal(errors.length, 1);
  assert.equal(errors[0].kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
});

test('wrapSocket.request with receiver throws synchronously on pre-submit failure without notifying receiver', (t) => {
  let now = 100;
  t.mock.method(performance, 'now', () => now);
  let submitCalls = 0;
  const socket = wrapSocket({
    request() {
      return {
        message() {
          return this;
        },
        timeout() {
          return this;
        },
        submit() {
          submitCalls += 1;
          throw new Error('should not submit');
        }
      };
    },
    close() {}
  });
  const runtime = new RequestRuntime();
  t.after(() => {
    runtime.close();
    return socket.dispose();
  });

  const existing = runtime.begin(5);
  existing.promise.catch(() => {});
  now = 200;
  let notified = 0;
  assert.throws(
    () =>
      socket.request([Buffer.from('x')], 5, undefined, existing, {
        operationCompleted() {
          notified += 1;
        },
        operationFailed() {
          notified += 1;
        }
      }),
    (error) => error.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
  );
  assert.equal(submitCalls, 0);
  assert.equal(notified, 0, 'receiver must not be notified on pre-submit failure');
});

for (const mode of ['receiver', 'promise']) {
  for (const withExisting of [true, false]) {
    test(`RouteMesh requestService (${mode}, existing=${withExisting}) closes native message once on pre-submit timeout`, async (t) => {
      let now = 100;
      t.mock.method(performance, 'now', () => now);
      const { allocateRecord, allocated } = makeCountingAllocator((n) => zlink.Message.allocate(n));

      const originalCreateRouter = zlink.createRouterSocket;
      let submitCalls = 0;
      t.mock.method(zlink, 'createRouterSocket', (context) => {
        const native = originalCreateRouter(context);
        t.mock.method(native, 'request', () => {
          if (!withExisting) {
            now = 200;
          }
          return {
            message() {
              return this;
            },
            timeout() {
              return this;
            },
            submit() {
              submitCalls += 1;
              throw new Error('submit must not be reached after deadline expired');
            }
          };
        });
        return native;
      });

      const context = zlink.createContext();
      const basePort = new ZLinkNodeRawBindingPort(context);
      const mesh = new RawServiceMeshRuntime({
        descriptor: testDescriptor('node-a'),
        applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
        bindingPort: {
          createHost() {
            const host = basePort.createHost();
            return {
              createRouter() {
                const router = host.createRouter();
                router.allocateRecord = allocateRecord;
                return router;
              },
              shutdown: () => host.shutdown(),
              close: () => host.close()
            };
          }
        }
      });
      mesh.start();
      t.after(() => {
        mesh.close();
        context.close();
      });

      const requestRuntime = new RequestRuntime();
      t.after(() => requestRuntime.close());
      let existing;
      if (withExisting) {
        existing = requestRuntime.begin(10);
        existing.promise.catch(() => {});
        now = 200;
      }

      const errors = [];
      if (mode === 'receiver') {
        mesh.requestService(
          'node-b',
          [Buffer.from('payload')],
          10,
          undefined,
          existing,
          {
            operationCompleted() {
              errors.push(new Error('unexpected completion'));
            },
            operationFailed(_id, error) {
              errors.push(error);
            }
          }
        );
      } else {
        try {
          await mesh.requestService('node-b', [Buffer.from('payload')], 10, undefined, existing);
        } catch (error) {
          errors.push(error);
        }
      }

      assert.equal(submitCalls, 0);
      assert.equal(allocated.length, 1);
      assert.equal(allocated[0].closes, 1, 'allocated native message must be closed exactly once');
      assert.equal(errors.length, 1);
      assert.equal(errors[0].kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
    });
  }
}

test('NodeRawRouterPort.request (existing=undefined) throws synchronously on pre-submit failure without calling onFailed', (t) => {
  let now = 100;
  t.mock.method(performance, 'now', () => now);
  const originalCreateRouter = zlink.createRouterSocket;
  t.mock.method(zlink, 'createRouterSocket', (context) => {
    const native = originalCreateRouter(context);
    t.mock.method(native, 'request', () => {
      now = 200;
      return {
        message() {
          return this;
        },
        timeout() {
          return this;
        },
        submit() {
          throw new Error('should not submit');
        }
      };
    });
    return native;
  });

  const context = zlink.createContext();
  const host = new ZLinkNodeRawBindingPort(context).createHost();
  const router = host.createRouter();
  t.after(() => {
    host.close();
    context.close();
  });

  let failed = 0;
  assert.throws(
    () =>
      router.request(
        'target',
        [Buffer.from('x')],
        10,
        () => {},
        () => {
          failed += 1;
        }
      ),
    (error) => error.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
  );
  assert.equal(failed, 0, 'onFailed must not be called on pre-submit failure');
});
