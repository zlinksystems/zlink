const assert = require('node:assert/strict');
const test = require('node:test');

const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkChannelSocketRegistry
} = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
const {
  ZLinkNodeBackendAdapterFactory
} = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-factory');

test('Server ROUTER applies exact 0..10000 peerWeight and 5 TCP liveness options before bind', async () => {
  const backend = new ZLinkNodeBackendAdapterFactory().createChannelAdapter();
  const context = backend.createContext();
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-weight', weight: 300 },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    }
  });
  const sockets = new ZLinkChannelSocketRegistry(registration, backend, context);
  try {
    const router = sockets.channelRouter('orders');
    assert.equal(router.peerWeight, 300, 'startup weight must not be squashed to 100');
    assert.equal(router.tcpKeepalive, 1);
    assert.equal(router.tcpKeepaliveIdle, 5);
    assert.equal(router.tcpKeepaliveInterval, 5);
    assert.equal(router.tcpKeepaliveCount, 2);
    assert.equal(router.tcpMaxrt, 15000);

    sockets.setClientServerServerWeight('orders', 10_000);
    assert.equal(router.peerWeight, 10_000);

    sockets.setClientServerServerWeight('orders', 0);
    assert.equal(router.peerWeight, 0);

    sockets.setClientServerServerWeight('orders', 450);
    assert.equal(router.peerWeight, 450);

    // Fencing sets 0 and recovery restores exact 450.
    sockets.setClientServerServersFenced(true);
    assert.equal(router.peerWeight, 0);
    sockets.setClientServerServersFenced(false);
    assert.equal(router.peerWeight, 450);
  } finally {
    await sockets.dispose();
    await context.dispose();
  }
});

test('Server ROUTER configures TCP liveness options before calling bind()', async () => {
  let optionsAtBind;
  const fakeRouter = {
    nativeInstance: {},
    lastEndpoint: 'tcp://127.0.0.1:9300',
    peerWeight: 100,
    tcpKeepalive: -1,
    tcpKeepaliveIdle: -1,
    tcpKeepaliveInterval: -1,
    tcpKeepaliveCount: -1,
    tcpMaxrt: 0,
    bind() {
      optionsAtBind = {
        peerWeight: this.peerWeight,
        tcpKeepalive: this.tcpKeepalive,
        tcpKeepaliveIdle: this.tcpKeepaliveIdle,
        tcpKeepaliveInterval: this.tcpKeepaliveInterval,
        tcpKeepaliveCount: this.tcpKeepaliveCount,
        tcpMaxrt: this.tcpMaxrt
      };
    },
    setChannelName() {},
    setRoutingId() {},
    async dispose() {}
  };
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-order', weight: 750 },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    }
  });
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    { createRouterSocket: () => fakeRouter },
    {}
  );
  try {
    sockets.channelRouter('orders');
    assert.deepEqual(optionsAtBind, {
      peerWeight: 750,
      tcpKeepalive: 1,
      tcpKeepaliveIdle: 5,
      tcpKeepaliveInterval: 5,
      tcpKeepaliveCount: 2,
      tcpMaxrt: 15000
    });
  } finally {
    await sockets.dispose();
  }
});
