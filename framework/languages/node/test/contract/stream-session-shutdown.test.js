'use strict';

const assert = require('node:assert/strict');
const { EventEmitter, once } = require('node:events');
const { appendFileSync } = require('node:fs');
const { setImmediate: nextTurn } = require('node:timers/promises');
const test = require('node:test');
const { BroadcastChannel } = require('node:worker_threads');
const binding = require('@zlink-systems/zlink');
const { logs, SeverityNumber } = require('@opentelemetry/api-logs');
const { LoggerProvider } = require('@opentelemetry/sdk-logs');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkTerminationOutcome,
  ZLinkFrameworkTerminationReason
} = require('../../packages/framework/dist');
const nest = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

test(
  'STREAM session factory failure replies, logs, and closes only its connection',
  { timeout: 15000 },
  async (t) => {
    const nodeName = 'creation-failure';
    const packetName = 'FirstRequest';
    const exception = new TypeError('session factory refused this connection');
    const diagnostics = [];
    const flowEvents = [];
    const telemetryReady = deferred();
    const telemetry = new EventEmitter();
    const channelName = `zlink-session-creation-${process.pid}`;
    const previousOptions = process.env.NODE_OPTIONS;
    const previousChannel = process.env.ZLINK_TEST_MESSAGE_FLOW_CHANNEL;
    const preload = require.resolve('./fixtures/message-flow-provider.cjs').replace(/\\/g, '/');
    process.env.NODE_OPTIONS = `${previousOptions ?? ''} --require "${preload}"`;
    process.env.ZLINK_TEST_MESSAGE_FLOW_CHANNEL = channelName;
    const channel = new BroadcastChannel(channelName);
    channel.onmessage = ({ data }) => {
      if (data.kind === 'ready') telemetryReady.resolve();
      if (data.kind === 'log' && data.record.attributes.packet_name === packetName) {
        flowEvents.push(data.record.attributes);
        if (data.record.attributes.outcome === 'failed') telemetry.emit('failed');
      }
    };
    const logger = new LoggerProvider({
      processors: [
        {
          onEmit(record) {
            diagnostics.push(record);
            if (process.env.ZLINK_TEST_SESSION_CREATION_LOG) {
              const { eventName, severityNumber, body, attributes } = record;
              appendFileSync(
                process.env.ZLINK_TEST_SESSION_CREATION_LOG,
                `${JSON.stringify({ eventName, severityNumber, body, attributes })}\n`
              );
            }
          },
          forceFlush() {
            return Promise.resolve();
          },
          shutdown() {
            return Promise.resolve();
          }
        }
      ]
    });
    logs.setGlobalLoggerProvider(logger);
    t.after(async () => {
      channel.close();
      logs.disable();
      await logger.shutdown();
      if (previousOptions === undefined) delete process.env.NODE_OPTIONS;
      else process.env.NODE_OPTIONS = previousOptions;
      if (previousChannel === undefined) delete process.env.ZLINK_TEST_MESSAGE_FLOW_CHANNEL;
      else process.env.ZLINK_TEST_MESSAGE_FLOW_CHANNEL = previousChannel;
    });

    const factoryAttempts = [];
    const disconnects = [];
    let monitorPaused = false;
    const createStreamSocket = binding.createStreamSocket;
    let monitorCount = 0;
    // Defer observation through the server's existing public binding monitor.
    // The native socket queues the original events in their original order.
    t.mock.method(binding, 'createStreamSocket', function (...args) {
      const socket = createStreamSocket.apply(this, args);
      const monitorOpen = socket.monitorOpen;
      t.mock.method(socket, 'monitorOpen', function (...openArgs) {
        const monitor = monitorOpen.apply(this, openArgs);
        const recv = monitor.recv;
        monitorCount++;
        t.mock.method(monitor, 'recv', function (...recvArgs) {
          if (monitorPaused) return null;
          const event = recv.apply(this, recvArgs);
          if (
            event?.event === binding.MonitorEventType.ConnectionReady &&
            (event.flags & binding.MonitorEventFlag.ConnectionReadyEdge) !== 0 &&
            event.routingId?.toHex() === factoryAttempts[1]
          ) {
            telemetry.emit('failedPeerReady');
          }
          return event;
        });
        return monitor;
      });
      return socket;
    });
    class SessionFactory {
      async create(context) {
        factoryAttempts.push(context.sessionId);
        if (factoryAttempts.length === 2) throw exception;
        return {
          context,
          async onDispatch({ packetName: name }) {
            assert.equal(name, 'Echo');
            await context.client.reply({ ok: true }).submit();
          },
          onDisconnected() {
            disconnects.push(context.sessionId);
          }
        };
      }
    }

    const builder = nest.zlinkFramework();
    builder.configureDispatch().messageFlow('normal');
    builder.addStreamNode(nodeName).bind('ws://127.0.0.1:*').registerSession(SessionFactory);
    class AppModule {}
    Module({ imports: [nest.ZLinkModule.forRoot(builder.build())] })(AppModule);
    const app = await NestFactory.createApplicationContext(AppModule, {
      logger: false,
      abortOnError: false
    });
    const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    const endpoint = host.getListenerStatus('stream', nodeName).endpoint;
    const clients = [];
    t.after(async () => {
      monitorPaused = false;
      try {
        for (const client of clients) await client.close();
      } finally {
        await app.close();
      }
    });
    async function connect() {
      const client = connector.zlinkStreamConnectorFactory.create({
        endpoint,
        dispatchMode: connector.ZlinkStreamDispatchMode.Immediate,
        heartbeat: { enabled: false },
        reconnect: { enabled: false }
      });
      clients.push(client);
      await client.connect();
      return client;
    }
    const echo = (client) => client.request({}).packetName('Echo').timeout(2000).submit();
    const existing = await connect();
    assert.deepEqual(await echo(existing), { ok: true });
    await telemetryReady.promise;
    assert.equal(monitorCount, 1);

    monitorPaused = true;
    const failing = await connect();
    failing.onDisconnected(() => telemetry.emit('disconnected'));
    const deadline = AbortSignal.timeout(2000);
    const observedFailure = Promise.allSettled([
      once(telemetry, 'disconnected', { signal: deadline }),
      once(telemetry, 'failed', { signal: deadline }),
      assert.rejects(
        failing.request({}).packetName(packetName).timeout(2000).submit(),
        (error) =>
          error.error?.code === connector.ZlinkStreamErrorCode.RemoteError &&
          error.error.cause?.code === 'internal_failure'
      )
    ]);
    const outcomes = await observedFailure;
    const failures = [];
    for (const [index, step] of ['disconnect', 'flow outcome', 'InternalFailure reply'].entries()) {
      if (outcomes[index].status === 'rejected')
        failures.push(`${step}: ${outcomes[index].reason}`);
    }
    assert.deepEqual(failures, [], JSON.stringify(flowEvents));
    assert.equal(failing.closeReason, 'TransportError');
    assert.equal(failing.isConnected, false);
    const lateReady = once(telemetry, 'failedPeerReady', { signal: deadline });
    monitorPaused = false;
    await lateReady;
    assert.deepEqual(
      flowEvents
        .filter((event) => event.outcome === 'failed')
        .map((event) => ({
          surface: event.surface,
          reason: event.reason,
          errorType: event.error_type,
          errorMessage: event.error_message
        })),
      [
        {
          surface: 'stream',
          reason: 'session_creation_failed',
          errorType: exception.name,
          errorMessage: exception.message
        }
      ]
    );

    const errors = diagnostics.filter(
      (record) =>
        record.severityNumber >= SeverityNumber.ERROR &&
        JSON.stringify([record.body, record.attributes]).includes(exception.message)
    );
    assert.equal(errors.length, 1);
    assert.match(JSON.stringify([errors[0].body, errors[0].attributes]), /creation-failure/);
    assert.match(JSON.stringify([errors[0].body, errors[0].attributes]), /SessionFactory/);
    assert.deepEqual(await echo(existing), { ok: true });
    assert.deepEqual(await echo(await connect()), { ok: true });
    assert.equal(factoryAttempts.length, 3, JSON.stringify({ factoryAttempts, disconnects }));
  }
);

async function connectSession(t) {
  const entered = deferred();
  const release = deferred();
  const finished = deferred();
  const callbacks = [];

  class SessionFactory {
    async create(context) {
      return {
        context,
        async onConnected() {
          entered.resolve(context);
          await release.promise;
          callbacks.push('connected');
          finished.resolve();
        },
        async onDispatch({ packetName }) {
          callbacks.push(packetName);
        },
        async onDisconnected() {
          callbacks.push('disconnected');
        },
        async onError() {
          callbacks.push('error');
        }
      };
    }
  }

  const builder = nest.zlinkFramework();
  builder.configureDispatch().messageFlow('normal');
  builder.addStreamNode('probe').bind('ws://127.0.0.1:*').registerSession(SessionFactory);
  class AppModule {}
  Module({ imports: [nest.ZLinkModule.forRoot(builder.build())] })(AppModule);
  const app = await NestFactory.createApplicationContext(AppModule, {
    logger: false,
    abortOnError: false
  });
  const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
  const client = connector.zlinkStreamConnectorFactory.create({
    endpoint: host.getListenerStatus('stream', 'probe').endpoint,
    dispatchMode: connector.ZlinkStreamDispatchMode.Immediate,
    heartbeat: { enabled: false },
    reconnect: { enabled: false }
  });
  const disconnected = deferred();
  client.onDisconnected(disconnected.resolve);
  t.after(async () => {
    release.resolve();
    try {
      await client.close();
    } finally {
      await app.close();
    }
  });

  await client.connect();
  // An unaddressed WebSocket readiness event needs a packet to identify its session.
  await client.send({}).packetName('Prime').submit();
  const context = await entered.promise;
  assert.deepEqual(callbacks, callbacks.length === 0 ? [] : ['Prime']);
  const startupCallbacks = [...callbacks];
  await client.send({}).packetName('Probe').submit();
  return { host, context, release, finished, disconnected, callbacks, startupCallbacks };
}

test('STREAM-only host shuts down while onConnected is pending', { timeout: 15000 }, async (t) => {
  const { host, context, release, finished, disconnected, callbacks, startupCallbacks } =
    await connectSession(t);
  const deadlineMs = 2000;
  const startedAt = performance.now();
  let watchdog;
  try {
    const shutdown = host.shutdown({ deadlineMs });
    const result = await Promise.race([
      shutdown,
      new Promise((_, reject) => {
        watchdog = setTimeout(() => {
          const elapsedMs = Math.round(performance.now() - startedAt);
          reject(
            new Error(`Shutdown still pending after ${elapsedMs}ms with deadlineMs=${deadlineMs}`)
          );
        }, deadlineMs + 500);
      })
    ]);
    assert.deepEqual(result, {
      outcome: ZLinkFrameworkTerminationOutcome.ForceStopped,
      reason: ZLinkFrameworkTerminationReason.DeadlineExceeded
    });
    assert.deepEqual(callbacks, startupCallbacks);
  } finally {
    clearTimeout(watchdog);
  }

  await disconnected.promise;
  release.resolve();
  await finished.promise;
  class AfterShutdown {}
  await assert.rejects(context.client.send(new AfterShutdown()).submit(), {
    kind: ZLinkFrameworkErrorKind.ShuttingDown
  });
  await context.close();
  await nextTurn();
  assert.deepEqual(callbacks, [...startupCallbacks, 'connected']);
});

test(
  'STREAM-only host drains when onConnected finishes before the deadline',
  { timeout: 15000 },
  async (t) => {
    const { host, release, disconnected, callbacks, startupCallbacks } = await connectSession(t);
    const shutdown = host.shutdown({ deadlineMs: 2000 });
    release.resolve();
    assert.deepEqual(await shutdown, {
      outcome: ZLinkFrameworkTerminationOutcome.Stopped,
      reason: ZLinkFrameworkTerminationReason.None
    });
    await disconnected.promise;
    const drainedCallbacks = callbacks.slice(startupCallbacks.length);
    assert.equal(drainedCallbacks[0], 'connected');
    assert.equal(drainedCallbacks.at(-1), 'disconnected');
    assert.equal(callbacks.filter((callback) => callback === 'disconnected').length, 1);
  }
);

const net = require('node:net');
const {
  wrapSocket
} = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const { submitStreamRaw } = require('../../packages/framework/dist/runtime/streams/managed-stream');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');

async function startDrainNode(t, protocol, expected = 1) {
  let received = 0;
  const submitted = deferred();
  class Factory {
    async create(context) {
      return {
        context,
        async onDispatch() {
          await context.client.send({ ok: true }).packetName('Final').submit();
          if (++received === expected) submitted.resolve();
        }
      };
    }
  }
  const builder = nest.zlinkFramework();
  const node = builder.addStreamNode('drain').bind(`${protocol}://127.0.0.1:*`);
  if (protocol === 'tls' || protocol === 'wss') {
    const { resolve } = require('node:path');
    const certs = resolve(__dirname, '../../../../../core/tests/certs/gen');
    node.setTlsServer(resolve(certs, 'server.crt'), resolve(certs, 'server.key'));
  }
  node.registerSession(Factory);
  class AppModule {}
  Module({ imports: [nest.ZLinkModule.forRoot(builder.build())] })(AppModule);
  const app = await NestFactory.createApplicationContext(AppModule, {
    logger: false,
    abortOnError: false
  });
  t.after(() => app.close());
  const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
  return { host, submitted, endpoint: host.getListenerStatus('stream', 'drain').endpoint };
}

function drainRequest() {
  const wire = require('../../packages/framework/dist/internal');
  return wire.encodeStreamFrame(
    {
      kind: wire.ZLinkStreamMessageKind.Send,
      codec: wire.ZLinkStreamCodec.Json,
      flags: wire.ZLinkStreamHeaderFlags.None,
      name: 'Prime',
      metadata: new Map()
    },
    Buffer.from('{}')
  );
}

async function primeDrainClient(t, endpoint) {
  const closed = deferred();
  const url = new URL(endpoint);
  if (url.protocol === 'tcp:' || url.protocol === 'tls:') {
    const wire = require('../../packages/framework/dist/internal');
    const options = { host: url.hostname, port: Number(url.port) };
    const socket =
      url.protocol === 'tcp:'
        ? net.connect(options)
        : require('node:tls').connect({
            ...options,
            servername: 'localhost',
            ca: require('node:fs').readFileSync(
              require('node:path').resolve(__dirname, '../../../../../core/tests/certs/gen/ca.crt')
            )
          });
    t.after(() => socket.destroy());
    await once(socket, url.protocol === 'tcp:' ? 'connect' : 'secureConnect');
    const packets = [];
    let buffered = Buffer.alloc(0);
    socket.on('data', (chunk) => {
      buffered = Buffer.concat([buffered, chunk]);
      while (buffered.length >= 6) {
        const size = 6 + buffered.readUInt16BE(0) + buffered.readUInt32BE(2);
        if (buffered.length < size) return;
        const frame = wire.decodeStreamFrame(buffered.subarray(0, size));
        buffered = buffered.subarray(size);
        const header = wire.decodeStreamHeader(frame.header);
        if (header.name === 'session-closing') {
          assert.equal(header.kind, wire.ZLinkStreamMessageKind.Control);
          const { decodeStreamWireSessionClosing } = require('../../packages/stream-wire/dist');
          packets.push(decodeStreamWireSessionClosing(frame.payload).closeReason);
        } else {
          packets.push(header.name);
        }
      }
    });
    socket.on('end', () => {
      socket.end();
      closed.resolve(packets);
    });
    socket.write(drainRequest());
    return closed;
  }
  if (url.protocol === 'wss:') {
    const { Agent, getGlobalDispatcher, setGlobalDispatcher } = require('undici');
    const previous = getGlobalDispatcher();
    const agent = new Agent({
      connect: {
        ca: require('node:fs').readFileSync(
          require('node:path').resolve(__dirname, '../../../../../core/tests/certs/gen/ca.crt')
        )
      }
    });
    setGlobalDispatcher(agent);
    t.after(async () => {
      setGlobalDispatcher(previous);
      await agent.destroy();
    });
  }
  const client = connector.zlinkStreamConnectorFactory.create({
    endpoint,
    dispatchMode: connector.ZlinkStreamDispatchMode.Immediate,
    heartbeat: { enabled: false },
    reconnect: { enabled: false }
  });
  t.after(() => client.close());
  const received = [];
  client.on('Final', () => received.push('Final'));
  client.onDisconnected(() => {
    received.push(client.closeReason);
    closed.resolve(received);
  });
  await client.connect();
  await client.send({}).packetName('Prime').submit();
  return closed;
}

for (const protocol of ['tcp', 'tls', 'ws', 'wss']) {
  test(
    `STREAM ${protocol} submits the final packet before ServerDrain`,
    { timeout: 15000 },
    async (t) => {
      const create = binding.createStreamSocket;
      const values = [];
      t.mock.method(binding, 'createStreamSocket', function (...args) {
        const socket = create.apply(this, args);
        const close = socket.close;
        t.mock.method(socket, 'close', function () {
          values.push(socket.options.linger);
          return close.call(socket);
        });
        values.push(() => socket.options.linger);
        return socket;
      });
      const { host, endpoint, submitted } = await startDrainNode(t, protocol);
      assert.equal(values[0](), 1000);
      const closed = await primeDrainClient(t, endpoint);
      await submitted.promise;
      const result = await host.shutdown({ deadlineMs: 5000 });
      assert.deepEqual(result, {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
      assert.equal(values[1], 1000);
      assert.deepEqual(await closed.promise, ['Final', 'ServerDrain']);
    }
  );
}

test('STREAM startup rollback clears the configured socket', async (t) => {
  const create = binding.createStreamSocket;
  const observed = [];
  t.mock.method(binding, 'createStreamSocket', function (...args) {
    const socket = create.apply(this, args);
    const close = socket.close;
    t.mock.method(socket, 'bind', function () {
      observed.push(socket.options.linger);
      throw new Error('bind declined');
    });
    t.mock.method(socket, 'close', function () {
      observed.push(socket.options.linger);
      return close.call(socket);
    });
    return socket;
  });
  await assert.rejects(startDrainNode(t, 'tcp'));
  assert.deepEqual(observed, [1000, 0]);
});

test('STREAM direct stop clears linger on the bound socket', async (t) => {
  const create = binding.createStreamSocket;
  const observed = [];
  t.mock.method(binding, 'createStreamSocket', function (...args) {
    const socket = create.apply(this, args);
    const close = socket.close;
    t.mock.method(socket, 'close', function () {
      observed.push(socket.options.linger);
      return close.call(socket);
    });
    return socket;
  });
  const { host } = await startDrainNode(t, 'tcp');
  await host.stop();
  assert.deepEqual(observed, [0]);
});

for (const [mode, budget] of [
  ['rollback', undefined],
  ['expired', -1],
  ['bounded', 350],
  ['forced', 350]
]) {
  test(`STREAM ${mode} applies the stream deadline to sessions and the socket`, async (t) => {
    const { ZLinkStreamRuntimeManager } = require('../../packages/framework/dist/runtime/streams');
    const manager = new ZLinkStreamRuntimeManager({});
    const observed = [];
    const now = 1_700_000_000_000;
    let current = now;
    t.mock.method(Date, 'now', () => current);
    const newContext = binding.createContext();
    const socket = binding.createStreamSocket(newContext);
    let backend;
    try {
      socket.options.recvMode = binding.StreamRecvMode.Packet;
      socket.options.sendTimeout = 10000;
      socket.bind('tcp://127.0.0.1:*');
      backend = wrapSocket(socket);
      manager.attachNodeForTesting('drain', {
        socket: {
          get lingerMs() {
            return backend.lingerMs;
          },
          set lingerMs(value) {
            backend.lingerMs = value;
          },
          async dispose() {
            observed.push(socket.options.linger);
          }
        },
        meshName: 'drain',
        nativeSessionServices: [],
        runtime: {
          async dispose() {
            observed.push(socket.options.linger);
          }
        },
        monitor: {
          async dispose() {
            if (mode !== 'forced') socket.options.linger = 1000;
            if (mode === 'bounded') current += 100;
          }
        }
      });
      socket.options.linger = 1000;
      if (mode === 'forced') manager.clearMeshLinger('drain');
      const deadline =
        budget === undefined
          ? undefined
          : {
              wallTime: new Date(now + budget),
              signal: new AbortController().signal
            };
      await manager.dispose(undefined, deadline);
      assert.deepEqual(observed, mode === 'bounded' ? [350, 250] : [0, 0]);
    } finally {
      (backend ?? socket).close();
      newContext.close();
    }
  });
}

for (const [scope, budget, expected] of [
  ['scoped', 350, 350],
  ['scoped', -1, 0],
  ['scoped', undefined, 0],
  ['unscoped', 350, 350],
  ['unscoped', -1, 0],
  ['unscoped', undefined, 0]
]) {
  test(`STREAM ${scope} drain limits linger before closing sessions (budget=${budget})`, async (t) => {
    const { ZLinkStreamRuntimeManager } = require('../../packages/framework/dist/runtime/streams');
    const manager = new ZLinkStreamRuntimeManager({});
    const observed = [];
    const now = 1_700_000_000_000;
    t.mock.method(Date, 'now', () => now);
    const newContext = binding.createContext();
    const socket = binding.createStreamSocket(newContext);
    let backend;
    try {
      socket.options.recvMode = binding.StreamRecvMode.Packet;
      socket.options.sendTimeout = 10000;
      socket.bind('tcp://127.0.0.1:*');
      backend = wrapSocket(socket);
      socket.options.linger = 1000;
      manager.attachNodeForTesting('drain', {
        socket: {
          get lingerMs() {
            return backend.lingerMs;
          },
          set lingerMs(value) {
            backend.lingerMs = value;
          },
          async dispose() {}
        },
        meshName: scope === 'scoped' ? 'drain' : undefined,
        nativeSessionServices: [],
        runtime: {
          async drainCloseSessions() {
            observed.push(socket.options.linger);
          }
        }
      });
      const signal = new AbortController().signal;
      const deadline =
        budget === undefined
          ? undefined
          : {
              wallTime: new Date(now + budget),
              signal
            };
      if (scope === 'scoped') await manager.notifyServerDrain('drain', deadline);
      else await manager.notifyUnscopedServerDrain(signal, deadline);
      assert.deepEqual(observed, [expected]);
    } finally {
      (backend ?? socket).close();
      newContext.close();
    }
  });
}

test('STREAM dispose shares one deadline across two nodes', async (t) => {
  const { ZLinkStreamRuntimeManager } = require('../../packages/framework/dist/runtime/streams');
  const manager = new ZLinkStreamRuntimeManager({});
  const observed = [];
  const now = 1_700_000_000_000;
  let current = now;
  t.mock.method(Date, 'now', () => current);
  const newContext = binding.createContext();
  const sockets = [binding.createStreamSocket(newContext), binding.createStreamSocket(newContext)];
  const backends = [];
  try {
    for (const [index, name] of ['drain-a', 'drain-b'].entries()) {
      const socket = sockets[index];
      socket.options.recvMode = binding.StreamRecvMode.Packet;
      socket.options.sendTimeout = 10000;
      socket.bind('tcp://127.0.0.1:*');
      const backend = wrapSocket(socket);
      backends.push(backend);
      socket.options.linger = 1000;
      manager.attachNodeForTesting(name, {
        socket: {
          get lingerMs() {
            return backend.lingerMs;
          },
          set lingerMs(value) {
            backend.lingerMs = value;
          },
          async dispose() {
            observed.push([name, socket.options.linger]);
          }
        },
        nativeSessionServices: [],
        runtime: {
          async dispose() {
            if (name === 'drain-b') current += 100;
          }
        }
      });
    }
    await manager.dispose(undefined, {
      wallTime: new Date(now + 350),
      signal: new AbortController().signal
    });
    assert.deepEqual(observed, [
      ['drain-b', 250],
      ['drain-a', 250]
    ]);
  } finally {
    for (let index = 0; index < sockets.length; index++) {
      (backends[index] ?? sockets[index]).close();
    }
    newContext.close();
  }
});

test(
  'STREAM host shutdown limits linger before disconnecting a session',
  { timeout: 15000 },
  async (t) => {
    const { Worker } = require('node:worker_threads');
    const create = binding.createStreamSocket;
    const observed = [];
    t.mock.method(binding, 'createStreamSocket', function (...args) {
      const socket = create.apply(this, args);
      const disconnectRid = socket.disconnectRid;
      t.mock.method(socket, 'disconnectRid', function (...disconnectArgs) {
        observed.push(socket.options.linger);
        return disconnectRid.apply(this, disconnectArgs);
      });
      return socket;
    });
    const { host, endpoint, submitted } = await startDrainNode(t, 'tcp');
    const url = new URL(endpoint);
    const worker = new Worker(
      `
      const net = require('node:net');
      const { workerData, parentPort } = require('node:worker_threads');
      const sock = net.createConnection(workerData.port, workerData.host);
      sock.on('connect', () => {
        sock.write(Buffer.from(workerData.payload));
        parentPort.postMessage('connected');
      });
      sock.on('data', () => {});
      sock.on('end', () => sock.end());
      sock.on('close', () => parentPort.postMessage('closed'));
      `,
      {
        eval: true,
        workerData: {
          host: url.hostname,
          port: Number(url.port),
          payload: [...drainRequest()]
        }
      }
    );
    t.after(() => worker.terminate());
    await once(worker, 'message');
    await submitted.promise;
    const result = await host.shutdown({ deadlineMs: 350 });
    assert.deepEqual(result, {
      outcome: ZLinkFrameworkTerminationOutcome.Stopped,
      reason: ZLinkFrameworkTerminationReason.None
    });
    assert.equal(observed.length, 1);
    assert.ok(observed[0] <= 350, `linger=${observed[0]}`);
  }
);

test('STREAM shutdown with two nodes completes within deadline', { timeout: 15000 }, async (t) => {
  let received = 0;
  const submitted = deferred();
  class FactoryA {
    async create(context) {
      return {
        context,
        async onDispatch() {
          await context.client.send({ ok: true }).packetName('Final').submit();
          if (++received === 2) submitted.resolve();
        }
      };
    }
  }
  class FactoryB {
    async create(context) {
      return {
        context,
        async onDispatch() {
          await context.client.send({ ok: true }).packetName('Final').submit();
          if (++received === 2) submitted.resolve();
        }
      };
    }
  }
  const builder = nest.zlinkFramework();
  builder.addStreamNode('drain-a').bind('tcp://127.0.0.1:*').registerSession(FactoryA);
  builder.addStreamNode('drain-b').bind('tcp://127.0.0.1:*').registerSession(FactoryB);
  class AppModule {}
  Module({ imports: [nest.ZLinkModule.forRoot(builder.build())] })(AppModule);
  const app = await NestFactory.createApplicationContext(AppModule, {
    logger: false,
    abortOnError: false
  });
  t.after(() => app.close());
  const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
  const clients = [
    new net.Socket({ allowHalfOpen: true }),
    new net.Socket({ allowHalfOpen: true })
  ];
  t.after(() => {
    for (const client of clients) client.destroy();
  });
  for (const [index, name] of ['drain-a', 'drain-b'].entries()) {
    const endpoint = host.getListenerStatus('stream', name).endpoint;
    const ready = once(clients[index], 'connect');
    clients[index].connect(Number(new URL(endpoint).port), '127.0.0.1');
    await ready;
    clients[index].write(drainRequest());
  }
  await submitted.promise;
  const start = performance.now();
  const result = await host.shutdown({ deadlineMs: 5000 });
  const elapsed = performance.now() - start;
  assert.deepEqual(result, {
    outcome: ZLinkFrameworkTerminationOutcome.Stopped,
    reason: ZLinkFrameworkTerminationReason.None
  });
  assert.ok(elapsed <= 5000, `elapsed=${elapsed}`);
});

test('STREAM shutdown budget with 100 clients', { timeout: 20000 }, async (t) => {
  const durations = [];
  for (const count of [0, 100]) {
    const { host, endpoint, submitted } = await startDrainNode(t, 'tcp', count);
    const clients = Array.from({ length: count }, () => new net.Socket({ allowHalfOpen: true }));
    t.after(() => {
      for (const client of clients) client.destroy();
    });
    await Promise.all(
      clients.map((client) => {
        const ready = once(client, 'connect');
        client.connect(Number(new URL(endpoint).port), '127.0.0.1');
        return ready;
      })
    );
    if (count > 0) {
      const request = drainRequest();
      for (const client of clients) client.write(request);
      await submitted.promise;
    }
    let previous = performance.now();
    let longest = 0;
    function tick() {
      const now = performance.now();
      longest = Math.max(longest, now - previous);
      previous = now;
      timer = setImmediate(tick);
    }
    let timer;
    tick();
    const start = performance.now();
    try {
      const result = await host.shutdown({ deadlineMs: 5000 });
      durations.push(performance.now() - start);
      assert.deepEqual(result, {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
      await nextTurn();
      t.diagnostic(JSON.stringify({ count, shutdownMs: durations.at(-1), eventLoopMs: longest }));
      assert.ok(longest <= 2000);
    } finally {
      clearImmediate(timer);
    }
  }
  assert.ok(durations[1] - durations[0] <= 2000);
});

test('STREAM submission completes promptly after peer disconnect', { timeout: 5000 }, async (t) => {
  const context = binding.createContext();
  const socket = binding.createStreamSocket(context);
  const packet = new binding.StreamPacket();
  const message = ZLinkBufferMessage.from('frame');
  let client;
  let backend;
  try {
    socket.options.recvMode = binding.StreamRecvMode.Packet;
    socket.options.sendTimeout = 10_000;
    socket.bind('tcp://127.0.0.1:*');
    client = net.createConnection(Number(new URL(socket.options.lastEndpoint).port), '127.0.0.1');
    await once(client, 'connect');
    client.write(Buffer.from([0, 1, 0, 0, 0, 1, 65, 66]));
    while (!socket.recvPacket(packet, binding.RecvFlags.DontWait)) {
      t.signal.throwIfAborted();
      await nextTurn();
    }
    const rid = packet.routingId;
    const closed = once(client, 'close');
    socket.disconnectRid(rid);
    await closed;

    backend = wrapSocket(socket, true);
    const start = performance.now();
    const result = await submitStreamRaw(backend, rid, message);
    // A blocking send stops the event loop, so the timeout of the test cannot end it.
    assert.ok(performance.now() - start < 5000);
    assert.equal(result.status, ZLinkSubmitStatus.RouteNotConnected);
  } finally {
    message.close();
    packet.close();
    client?.destroy();
    (backend ?? socket).close();
    context.close();
  }
});
