const { Worker, isMainThread, parentPort, workerData } = require('node:worker_threads');

// The clients run on their own thread because the server opens its address and its monitor in one
// turn of the event loop.
if (!isMainThread) {
  runClients();
  return;
}

const assert = require('node:assert/strict');
const fs = require('node:fs');
const net = require('node:net');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { badPortsSet } = require('undici/lib/web/fetch/constants');
const nestjs = require('../../packages/nestjs/dist');
const {
  ZLinkNodeBackendAdapterFactory
} = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-factory');

// STREAM session §2: the node opens the socket monitor before it binds the first address, so a
// connection made the moment the address opens still gets its session (#836).
test('a connection made when the address opens gets its session', { timeout: 60000 }, async () => {
  const port = await freePort();
  const connected = new Int32Array(new SharedArrayBuffer(4));
  let clientWasIn = false;
  const create = ZLinkNodeBackendAdapterFactory.prototype.createMonitoringAdapter;
  ZLinkNodeBackendAdapterFactory.prototype.createMonitoringAdapter = function () {
    const adapter = create.call(this);
    const open = adapter.openSocketMonitor.bind(adapter);
    adapter.openSocketMonitor = (socket) => {
      // A node that opened its address first lets the client in here.
      Atomics.wait(connected, 0, 0, 2000);
      clientWasIn = Atomics.load(connected, 0) === 1;
      return open(socket);
    };
    return adapter;
  };
  let app;
  try {
    const clients = startClients(port, 1, connected);
    app = await startServer(port);
    const [result] = await clients;
    report(
      `@@836 node clientConnectedBeforeMonitor=${clientWasIn} result=${result.outcome} afterMs=${result.elapsedMs}`
    );
    assert.equal(result.outcome, 'ok');
    assert.equal(clientWasIn, false);
  } finally {
    ZLinkNodeBackendAdapterFactory.prototype.createMonitoringAdapter = create;
    await app?.close();
  }
});

test('first requests of clients that wait for the address are answered', {
  timeout: 300000
}, async () => {
  const rounds = Number(process.env.DREP_ROUNDS ?? 3);
  const results = [];
  for (let round = 0; round < rounds; round++) {
    const port = await freePort();
    const clients = startClients(port, 48, new Int32Array(new SharedArrayBuffer(4)));
    const app = await startServer(port);
    results.push(...(await clients));
    await app.close();
  }
  const lost = results.filter((result) => result.outcome !== 'ok');
  const kinds = new Map();
  for (const { outcome } of lost) kinds.set(outcome, (kinds.get(outcome) ?? 0) + 1);
  report(
    `@@806 node gapMs=${process.env.DREP_GAP_MS ?? 0} monitorFirst=${process.env.DREP_MONITOR_FIRST ?? 0} rounds=${rounds} lost=${lost.length}/${results.length} | ${[...kinds].map(([kind, count]) => `${count}x ${kind}`).join(' ; ')}`
  );
  assert.equal(lost.length, 0);
});

function report(text) {
  console.log(text);
  if (process.env.DREP_OUT) fs.appendFileSync(process.env.DREP_OUT, `${text}\n`);
}

function startClients(port, count, connected) {
  return new Promise((resolve, reject) => {
    const worker = new Worker(__filename, {
      workerData: { endpoint: `ws://127.0.0.1:${port}`, count, connected }
    });
    worker.once('message', resolve);
    worker.once('error', reject);
  });
}

async function startServer(port) {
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
  builder.addStreamNode('clients').bind(`ws://127.0.0.1:${port}`).registerSession(SessionFactory);
  class AppModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [SessionFactory]
  })(AppModule);
  // Give the client thread time to load and start its first attempts.
  await new Promise((resolve) => setTimeout(resolve, 500));
  return NestFactory.createApplicationContext(AppModule, { logger: false, abortOnError: false });
}

async function freePort() {
  for (;;) {
    const server = net.createServer();
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    const { port } = server.address();
    await new Promise((resolve) => server.close(resolve));
    if (!badPortsSet.has(String(port))) return port;
  }
}

async function runClients() {
  const connector = require('../../packages/stream-connector/dist');
  const { endpoint, count, connected } = workerData;
  parentPort.postMessage(await Promise.all(Array.from({ length: count }, runClient)));

  async function runClient() {
    const until = Date.now() + 30000;
    for (;;) {
      const client = connector.zlinkStreamConnectorFactory.create({
        endpoint,
        requestTimeoutMs: 3000,
        reconnect: { enabled: false },
        dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
      });
      try {
        await client.connect();
      } catch (error) {
        await client.close().catch(() => {});
        if (Date.now() > until) return { outcome: `never connected: ${error}`, elapsedMs: 0 };
        await new Promise((resolve) => setTimeout(resolve, 2));
        continue;
      }
      Atomics.store(connected, 0, 1);
      Atomics.notify(connected, 0);
      const at = Date.now();
      let outcome = 'ok';
      try {
        await client.request({}).packetName('Ping').submit();
      } catch (error) {
        outcome = `${error.name}(${error.code ?? error.error?.code ?? ''}): ${error.message}`;
      }
      const elapsedMs = Date.now() - at;
      await client.close().catch(() => {});
      return { outcome, elapsedMs };
    }
  }
}
