const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkNodeBackendAdapterFactory
} = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-factory');

test('monitor adapter forwards an explicit queue budget and preserves the binding default', async () => {
  const calls = [];
  const adapter = new ZLinkNodeBackendAdapterFactory().createMonitoringAdapter();
  const socket = {
    nativeInstance: {
      monitorOpen(...args) {
        calls.push(args);
        return {
          close() {},
          recv() {
            return null;
          }
        };
      }
    }
  };

  const streamMonitor = adapter.openSocketMonitor(socket, 128n * 1024n * 1024n);
  const defaultMonitor = adapter.openSocketMonitor(socket);

  try {
    assert.deepEqual(calls, [
      [undefined, 128n * 1024n * 1024n],
      [undefined, undefined]
    ]);
  } finally {
    await Promise.all([streamMonitor.dispose(), defaultMonitor.dispose()]);
  }
});
