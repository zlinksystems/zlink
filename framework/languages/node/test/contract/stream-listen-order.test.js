const { Worker, isMainThread, parentPort, workerData } = require('node:worker_threads');

// The clients run on their own thread because the server opens its monitor and its address in one
// turn of the event loop.
if (!isMainThread) {
  void runClients();
  return;
}

const assert = require('node:assert/strict');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { badPortsSet } = require('undici/lib/web/fetch/constants');
const nestjs = require('../../packages/nestjs/dist');
const {
  ZLinkNodeBackendAdapterFactory
} = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-factory');

// STREAM session §2: the node opens the socket monitor before it binds the first address, so a
// connection made the moment the address opens still gets its session (#836, #806).
test('connections made when the addresses open get their sessions', async (t) => {
  const excluded = new Set();
  const ports = [await leasePort(t, excluded), await leasePort(t, excluded)];
  const clients = [startClients(ports[0], 1), startClients(ports[1], 1)];
  await Promise.all(clients.map((client) => client.started));
  const connectedBeforeMonitor = [];
  const monitorHwmBytes = [];
  const create = ZLinkNodeBackendAdapterFactory.prototype.createMonitoringAdapter;
  t.mock.method(ZLinkNodeBackendAdapterFactory.prototype, 'createMonitoringAdapter', function () {
    const adapter = create.call(this);
    return {
      openSocketMonitor(socket, hwmBytes) {
        // Nodes start in registration order. One that opened its address first lets its client in here.
        const { connected } = clients[connectedBeforeMonitor.length];
        Atomics.wait(connected, 0, 0, 1000);
        connectedBeforeMonitor.push(Atomics.load(connected, 0));
        monitorHwmBytes.push(hwmBytes);
        return adapter.openSocketMonitor(socket, hwmBytes);
      }
    };
  });
  const app = await startServer(ports);
  try {
    assert.deepEqual(await Promise.all(clients.map((client) => client.outcomes)), [['ok'], ['ok']]);
    assert.deepEqual(connectedBeforeMonitor, [0, 0]);
    assert.deepEqual(monitorHwmBytes, [128n * 1024n * 1024n, 128n * 1024n * 1024n]);
  } finally {
    await app.close();
  }
});

test('first requests of clients that wait for the address are answered', async (t) => {
  const port = await leasePort(t);
  const clients = startClients(port, 48);
  await clients.started;
  const app = await startServer([port]);
  try {
    assert.deepEqual(await clients.outcomes, Array(48).fill('ok'));
  } finally {
    await app.close();
  }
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
  // Each STREAM node needs its own session type, and the type name identifies it.
  const factories = ports.map((_port, index) => {
    const name = `SessionFactory${index}`;
    return {
      [name]: class {
        async create(context) {
          return {
            context,
            async onDispatch() {
              await context.client.reply({ pong: true }).submit();
            }
          };
        }
      }
    }[name];
  });
  const builder = nestjs.zlinkFramework();
  ports.forEach((port, index) => {
    builder
      .addStreamNode(`clients-${index}`)
      .bind(`ws://127.0.0.1:${port}`)
      .registerSession(factories[index]);
  });
  class AppModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: factories
  })(AppModule);
  return NestFactory.createApplicationContext(AppModule, { logger: false, abortOnError: false });
}

// Clients retry a closed address here. Lease from the reserved non-ephemeral range so neither
// outbound client sockets nor parallel tests can claim the port before the server binds.
async function leasePort(t, exclude = new Set()) {
  const { applicationPortRange, leaseLoopbackPort, releasePortLease } = await import(
    '../../samples/port-lease.mjs'
  );
  for (;;) {
    const lease = await leaseLoopbackPort(applicationPortRange, { exclude });
    assert.ok(lease !== undefined, 'expected a leased loopback port');
    if (badPortsSet.has(String(lease.port))) {
      releasePortLease(lease.leasePath);
      exclude.add(lease.port);
      continue;
    }
    t.after(() => releasePortLease(lease.leasePath));
    exclude.add(lease.port);
    return lease.port;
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
