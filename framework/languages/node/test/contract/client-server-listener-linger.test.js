const assert = require('node:assert/strict');
const test = require('node:test');

const framework = require('../../packages/framework/dist/internal');

function createCapturingBackend(onRouterDispose) {
  return {
    createMonitoringAdapter() {
      return {
        openSocketMonitor() {
          return {
            nativeInstance: {},
            async dispose() {},
            drain() {
              return 0;
            },
            onEvent() {}
          };
        }
      };
    },
    createChannelAdapter() {
      return {
        createContext() {
          return {
            async dispose() {},
            configureCoreHwm() {},
            getCoreHwmBudgetSnapshot() {
              return { resolvedMemoryLimitBytes: 0n };
            }
          };
        },
        createRouterSocket() {
          const router = {
            nativeInstance: {},
            lastEndpoint: 'tcp://127.0.0.1:9400',
            peerWeight: 100,
            lingerMs: 0,
            bind() {},
            setChannelName() {},
            setRoutingId() {},
            setReceiveFlowState() {},
            recv() {
              return null;
            },
            async dispose() {
              onRouterDispose(router.lingerMs);
            }
          };
          return router;
        },
        createReadablePoller() {
          return {
            wait() {
              return false;
            },
            async waitForReadable(signal) {
              if (signal?.aborted) return false;
              await new Promise((resolve) => {
                signal?.addEventListener('abort', () => resolve(), { once: true });
              });
              return false;
            },
            markDrained() {},
            dispose() {}
          };
        }
      };
    }
  };
}

test('Graceful host.shutdown sets ClientServer listener lingerMs to remaining deadline before close', async () => {
  const observedLinger = [];
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-linger-graceful', weight: 100 },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    }
  });
  const host = new framework.ZLinkFrameworkRuntimeHost(
    { registration },
    { backendAdapterFactory: createCapturingBackend((linger) => observedLinger.push(linger)) }
  );
  await host.start();
  await host.shutdown({ deadlineMs: 4_000 });
  assert.equal(observedLinger.length, 1);
  assert.ok(
    observedLinger[0] > 500 && observedLinger[0] <= 4_000,
    `expected remaining deadline linger in (500, 4000], got ${observedLinger[0]}`
  );
});

test('Expired deadline shutdown and direct host.stop set ClientServer listener lingerMs to 0 before close', async () => {
  const {
    ZLinkChannelSocketRegistry
  } = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');

  // 1. Direct host.stop() -> lingerMs === 0.
  const directLinger = [];
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-linger-stop', weight: 100 },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    }
  });
  const host = new framework.ZLinkFrameworkRuntimeHost(
    { registration },
    { backendAdapterFactory: createCapturingBackend((linger) => directLinger.push(linger)) }
  );
  await host.start();
  const router = host.channelRuntime.clientServerServerSocket('orders');
  router.lingerMs = 1234;
  await host.stop();
  assert.deepEqual(directLinger, [0]);

  // 2. Expired deadline passed to sockets.dispose() -> lingerMs === 0.
  const expiredLinger = [];
  const adapter = createCapturingBackend((linger) => expiredLinger.push(linger)).createChannelAdapter();
  const sockets = new ZLinkChannelSocketRegistry(registration, adapter, {});
  const router2 = sockets.channelRouter('orders');
  router2.lingerMs = 9999;
  const expiredController = new AbortController();
  expiredController.abort();
  await sockets.dispose({
    wallTime: new Date(Date.now() - 1_000),
    signal: expiredController.signal
  });
  assert.deepEqual(expiredLinger, [0]);
});
