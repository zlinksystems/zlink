const { Worker, isMainThread, parentPort, workerData } = require('node:worker_threads');

// The clients run on their own thread because the server opens its monitor and its address in one
// turn of the event loop.
if (!isMainThread) {
  void runClients();
  return;
}

const assert = require('node:assert/strict');
const net = require('node:net');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { badPortsSet } = require('undici/lib/web/fetch/constants');
const nestjs = require('../../packages/nestjs/dist');
const {
  ZLinkNodeBackendAdapterFactory
} = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-factory');
const { ZLinkStreamRuntimeManager } = require('../../packages/framework/dist/runtime/streams');

// STREAM session §2: the node opens the socket monitor before it binds the first address, so a
// connection made the moment the address opens still gets its session (#836, #806).
test('connections made when the addresses open get their sessions', async (t) => {
  const ports = [await freePort(), await freePort()];
  const clients = [startClients(ports[0], 1), startClients(ports[1], 1)];
  await Promise.all(clients.map((client) => client.started));
  const connectedBeforeMonitor = [];
  const create = ZLinkNodeBackendAdapterFactory.prototype.createMonitoringAdapter;
  t.mock.method(ZLinkNodeBackendAdapterFactory.prototype, 'createMonitoringAdapter', function () {
    const adapter = create.call(this);
    return {
      openSocketMonitor(socket) {
        // Nodes start in registration order. One that opened its address first lets its client in here.
        const { connected } = clients[connectedBeforeMonitor.length];
        Atomics.wait(connected, 0, 0, 1000);
        connectedBeforeMonitor.push(Atomics.load(connected, 0));
        return adapter.openSocketMonitor(socket);
      }
    };
  });
  const app = await startServer(ports);
  try {
    assert.deepEqual(await Promise.all(clients.map((client) => client.outcomes)), [['ok'], ['ok']]);
    assert.deepEqual(connectedBeforeMonitor, [0, 0]);
  } finally {
    await app.close();
  }
});

test('first requests of clients that wait for the address are answered', async () => {
  const port = await freePort();
  const clients = startClients(port, 48);
  await clients.started;
  const app = await startServer([port]);
  try {
    assert.deepEqual(await clients.outcomes, Array(48).fill('ok'));
  } finally {
    await app.close();
  }
});

// The manager owns the monitor from the moment it opens. The bind failure test in
// startup-validation.test.js covers the native monitor: an open one keeps the context alive.
test('a bind failure closes the monitor that was open', async () => {
  const calls = [];
  const failure = new Error('bind failed');
  const manager = new ZLinkStreamRuntimeManager({
    context: {},
    applicationJobQueue: {},
    registration: {
      streamNodes: new Map([['only', { bind: 'tcp://127.0.0.1:1', session: class {} }]]),
      spotNodes: new Map(),
      messageSerializers: new Map()
    },
    backendAdapterFactory: {
      createStreamAdapter: () => ({
        createStreamSocket: () => ({
          bind() {
            calls.push('bind');
            throw failure;
          },
          async dispose() {
            calls.push('socket closed');
          }
        })
      }),
      createMonitoringAdapter: () => ({
        openSocketMonitor() {
          calls.push('monitor');
          return {
            async dispose() {
              calls.push('monitor closed');
            }
          };
        }
      })
    }
  });
  assert.throws(() => manager.start(), failure);
  await manager.dispose();
  assert.deepEqual(calls, ['monitor', 'bind', 'monitor closed', 'socket closed']);
});

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((onResolve, onReject) => {
    resolve = onResolve;
    reject = onReject;
  });
  return { promise, resolve, reject };
}

function startClients(port, count) {
  const connected = new Int32Array(new SharedArrayBuffer(4));
  const worker = new Worker(__filename, {
    workerData: { endpoint: `ws://127.0.0.1:${port}`, count, connected }
  });
  const started = deferred();
  const outcomes = deferred();
  worker.on('message', (message) => {
    if (message === 'started') started.resolve();
    else outcomes.resolve(message);
  });
  worker.once('error', (error) => {
    started.reject(error);
    outcomes.reject(error);
  });
  return { connected, started: started.promise, outcomes: outcomes.promise };
}

async function startServer(ports) {
  class SessionFactory {
    async create(context) {
      return {
        context,
        async onDispatch() {
          await context.client.reply({ pong: true }).submit();
        }
      };
    }
  }
  const builder = nestjs.zlinkFramework();
  ports.forEach((port, index) => {
    builder
      .addStreamNode(`clients-${index}`)
      .bind(`ws://127.0.0.1:${port}`)
      .registerSession(SessionFactory);
  });
  class AppModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [SessionFactory]
  })(AppModule);
  return NestFactory.createApplicationContext(AppModule, { logger: false, abortOnError: false });
}

// Clients retry a closed address here. Below the ephemeral range, none of their own ports can take
// it or connect to itself.
async function freePort() {
  for (;;) {
    const port = 20000 + Math.floor(Math.random() * 12000);
    if (badPortsSet.has(String(port))) continue;
    const server = net.createServer();
    const free = await new Promise((resolve) => {
      server.once('error', () => resolve(false));
      server.listen(port, '127.0.0.1', () => resolve(true));
    });
    if (!free) continue;
    await new Promise((resolve) => server.close(resolve));
    return port;
  }
}

async function runClients() {
  const connector = require('../../packages/stream-connector/dist');
  const { endpoint, count, connected } = workerData;
  const limit = Date.now() + 60_000;
  const outcomes = Array.from({ length: count }, runClient);
  parentPort.postMessage('started');
  parentPort.postMessage(await Promise.all(outcomes));

  async function runClient() {
    for (;;) {
      const client = connector.zlinkStreamConnectorFactory.create({
        endpoint,
        requestTimeoutMs: 10_000,
        reconnect: { enabled: false },
        dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
      });
      try {
        await client.connect();
      } catch (error) {
        await client.close();
        if (Date.now() > limit) return `never connected: ${error.message}`;
        await new Promise((resolve) => setTimeout(resolve, 2));
        continue;
      }
      Atomics.store(connected, 0, 1);
      Atomics.notify(connected, 0);
      try {
        await client.request({}).packetName('Ping').submit();
        return 'ok';
      } catch (error) {
        return `${error.name}: ${error.message}`;
      } finally {
        await client.close();
      }
    }
  }
}
