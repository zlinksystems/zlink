const assert = require('node:assert/strict');
const { once } = require('node:events');
const net = require('node:net');
const test = require('node:test');
const deferred = require('./helpers/deferred.cjs');
const { FakeLivenessClock } = require('./helpers/stream-liveness-clock');
const { logs, SeverityNumber } = require('@opentelemetry/api-logs');
const { LoggerProvider } = require('@opentelemetry/sdk-logs');
const observation = require('./fixtures/message-flow-observation.cjs')(
  require('../../packages/framework/dist/runtime/diagnostics/message-flow-delivery'));
const telemetryRecords = observation.telemetryRecords;
const streamControlLogRecords = [];
const handshakeRecords = [];
let minimumStreamControlLogSeverity = SeverityNumber.INFO;
logs.setGlobalLoggerProvider(new LoggerProvider({ processors: [{
  onEmit(record) {
    if (record.attributes.state === 'handshakeFailed') handshakeRecords.push(record);
    if (
      record.eventName === 'zlink.stream.control_ignored' &&
      record.severityNumber >= minimumStreamControlLogSeverity
    ) streamControlLogRecords.push(record);
  },
  forceFlush() { return Promise.resolve(); },
  shutdown() { return Promise.resolve(); }
}] }));
test.beforeEach(async () => observation.observed());
test.after(() => observation.close());

const zlink = require('@zlink-systems/zlink');
const connector = require('../../packages/stream-connector/dist');
const wire = require('@zlink-systems/stream-wire');
const protocolCodecs = require('./helpers/stream-protocol-codecs');
const framework = require('../../packages/framework/dist/internal');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  ZLinkDispatchErrorReporter
} = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');
const flowContext = require('../../packages/framework/dist/runtime/diagnostics/flow-context');
const backend = require('../../packages/framework/dist/runtime/backend');
const nodeMonitorBackend = require('../../packages/framework/dist/runtime/backend/node/node-monitor-backend-adapter');

test('node monitor adapter preserves the opaque native session routing id', () => {
  let observed;
  const routingId = zlink.RoutingId.from(2);
  const events = [{
    event: zlink.MonitorEventType.Disconnected,
    value: 0,
    routingId,
    localAddr: 'tcp://127.0.0.1:9000',
    remoteAddr: 'tcp://127.0.0.1:50000'
  }];
  const monitor = nodeMonitorBackend.wrapMonitorSocket({
    close() {},
    recv() { return events.shift() ?? null; }
  });
  monitor.onEvent((event) => { observed = event; });
  monitor.drain();

  assert.equal(observed.routingId, routingId);
});

test('session retirement settles when shutdown discards the final turn', { timeout: 5000 }, async () => {
  const entered = deferred();
  const release = deferred();
  const socket = new FakeStreamSocket();
  const runtime = createStreamRuntime({
    socket,
    sessionFactory(context) {
      return {
        context,
        async onDispatch() {
          await context.close();
          entered.resolve(context);
          await release.promise;
        }
      };
    }
  });
  runtime.start();
  runtime.markConnected('discard-final', 'tcp://local', 'tcp://remote');
  await new Promise((resolve) => setImmediate(resolve));
  socket.emitPacket('discard-final', fakeHeader({ name: 'Hold' }), fakeMessage('p'));
  const context = await entered.promise;
  const shutdown = new AbortController();
  const disposal = runtime.dispose(shutdown.signal);
  shutdown.abort();
  try {
    assert.ok(context.acceptedPackets);
    assert.equal(await context.acceptedPackets, false);
  } finally {
    release.resolve();
    await disposal;
  }
});

test('session cleanup records the closed metric once', async (t) => {
  const counts = [];
  const closed = deferred();
  const runtime = createStreamRuntime({
    socket: new FakeStreamSocket(),
    metrics: {
      change() {},
      count(name, value, labels) {
        counts.push({ name, value, labels });
        if (name === 'zlink.stream.connections.closed') closed.resolve();
      }
    },
    sessionFactory(context) { return { context }; }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('close-metric-session', 'tcp://local', 'tcp://remote');
  await new Promise((resolve) => setImmediate(resolve));

  await runtime.findSession('close-metric-session').close();

  await closed.promise;
  assert.deepEqual(
    counts
      .filter((x) => x.name === 'zlink.stream.connections.closed')
      .map(({ name, value }) => ({ name, value })),
    [{ name: 'zlink.stream.connections.closed', value: 1 }]
  );
});

test('handler turn close starts disconnect and returns before final cleanup', { timeout: 5000 }, async (t) => {
  const counts = [];
  let recordClosed;
  const closedRecorded = new Promise((resolve) => { recordClosed = resolve; });
  let context;
  const returned = deferred();
  const transport = deferred();
  const socket = new FakeStreamSocket();
  const runtime = createStreamRuntime({
    socket,
    metrics: {
      change() {},
      count(name, value, labels) {
        counts.push({ name, value, labels });
        if (name === 'zlink.stream.connections.closed') recordClosed();
      }
    },
    sessionFactory(sessionContext) {
      context = sessionContext;
      return { context, async onDispatch() { await context.close(); returned.resolve(); } };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('handler-close-metric-session', 'tcp://local', 'tcp://remote');
  await new Promise((resolve) => setImmediate(resolve));
  const stream = runtime.findSession('handler-close-metric-session').stream;
  const submit = stream.close.bind(stream);
  stream.close = async () => {
    await transport.promise;
    await submit();
  };
  socket.emitPacket('handler-close-metric-session', fakeHeader({ name: 'Close' }), fakeMessage('p'));
  try {
    await returned.promise;
    assert.deepEqual(socket.disconnects, []);
  } finally {
    transport.resolve();
  }
  await closedRecorded;
  assert.deepEqual(socket.disconnects, ['handler-close-metric-session']);
  assert.equal(counts.some((x) => x.name === 'zlink.stream.connections.closed'), true);
});

test('onConnected turn close returns before final cleanup', { timeout: 5000 }, async (t) => {
  const counts = [];
  let recordClosed;
  const closedRecorded = new Promise((resolve) => { recordClosed = resolve; });
  let context;
  let closeReturned = false;
  const runtime = createStreamRuntime({
    socket: new FakeStreamSocket(),
    metrics: {
      change() {},
      count(name, value, labels) {
        counts.push({ name, value, labels });
        if (name === 'zlink.stream.connections.closed') recordClosed();
      }
    },
    sessionFactory(sessionContext) {
      context = sessionContext;
      return {
        context,
        async onConnected() { await context.close(); closeReturned = true; }
      };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('connected-close-metric-session', 'tcp://local', 'tcp://remote');
  await closedRecorded;
  assert.equal(closeReturned, true);
  assert.equal(counts.some((x) => x.name === 'zlink.stream.connections.closed'), true);
});

test('onDisconnected close returns before final cleanup', { timeout: 5000 }, async (t) => {
  const counts = [];
  let recordClosed;
  const closedRecorded = new Promise((resolve) => {
    recordClosed = resolve;
  });
  let context;
  let closeReturned = false;
  const runtime = createStreamRuntime({
    socket: new FakeStreamSocket(),
    metrics: {
      change() {},
      count(name, value, labels) {
        counts.push({ name, value, labels });
        if (name === 'zlink.stream.connections.closed') recordClosed();
      }
    },
    sessionFactory(sessionContext) {
      context = sessionContext;
      return {
        context,
        async onDisconnected() {
          await context.close();
          closeReturned = true;
        }
      };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('disconnected-close-metric-session', 'tcp://local', 'tcp://remote');
  await new Promise((resolve) => setImmediate(resolve));

  runtime.findSession('disconnected-close-metric-session').enqueueDisconnected();
  await closedRecorded;
  assert.equal(closeReturned, true);
  assert.equal(
    counts.some((x) => x.name === 'zlink.stream.connections.closed'),
    true
  );
});

test('onError close returns before final cleanup', { timeout: 5000 }, async (t) => {
  const counts = [];
  let recordClosed;
  const closedRecorded = new Promise((resolve) => {
    recordClosed = resolve;
  });
  let context;
  let closeReturned = false;
  const runtime = createStreamRuntime({
    socket: new FakeStreamSocket(),
    metrics: {
      change() {},
      count(name, value, labels) {
        counts.push({ name, value, labels });
        if (name === 'zlink.stream.connections.closed') recordClosed();
      }
    },
    sessionFactory(sessionContext) {
      context = sessionContext;
      return {
        context,
        async onError() {
          await context.close();
          closeReturned = true;
        }
      };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('error-close-metric-session', 'tcp://local', 'tcp://remote');
  await new Promise((resolve) => setImmediate(resolve));

  runtime.findSession('error-close-metric-session').enqueueDisconnected(new Error('closed'));
  await closedRecorded;
  assert.equal(closeReturned, true);
  assert.equal(
    counts.some((x) => x.name === 'zlink.stream.connections.closed'),
    true
  );
});

test('outside close submits disconnect before a held handler finishes', { timeout: 5000 }, async (t) => {
  const counts = [];
  let recordClosed;
  const closedRecorded = new Promise((resolve) => { recordClosed = resolve; });
  let context;
  let entered;
  const enteredPromise = new Promise((resolve) => { entered = resolve; });
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  let disconnectCount = 0;
  let disconnected;
  const disconnectedPromise = new Promise((resolve) => { disconnected = resolve; });
  const socket = new FakeStreamSocket();
  const runtime = createStreamRuntime({
    socket,
    metrics: {
      change() {},
      count(name, value, labels) {
        counts.push({ name, value, labels });
        if (name === 'zlink.stream.connections.closed') recordClosed();
      }
    },
    sessionFactory(sessionContext) {
      context = sessionContext;
      return {
        context,
        async onDispatch() { entered(); await held; },
        async onDisconnected() { disconnectCount++; disconnected(); }
      };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('outside-close-metric-session', 'tcp://local', 'tcp://remote');
  socket.emitPacket('outside-close-metric-session', fakeHeader({ name: 'Hold' }), fakeMessage('p'));
  await enteredPromise;
  const stream = runtime.findSession('outside-close-metric-session').stream;
  const submit = stream.close.bind(stream);
  const transport = deferred();
  const submitting = deferred();
  stream.close = async () => {
    submitting.resolve();
    await transport.promise;
    await submit();
  };
  try {
    let returned = false;
    const closing = context.close().then(() => { returned = true; });
    await submitting.promise;
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(returned, false);
    transport.resolve();
    await closing;
    assert.equal(disconnectCount, 0);
    assert.deepEqual(socket.disconnects, ['outside-close-metric-session']);
    assert.equal(counts.some((x) => x.name === 'zlink.stream.connections.closed'), false);
  } finally {
    transport.resolve();
    release();
  }
  await closedRecorded;
  assert.equal(counts.some((x) => x.name === 'zlink.stream.connections.closed'), true);
  await disconnectedPromise;
  assert.equal(disconnectCount, 1);
});

test('STREAM monitor ready snapshots do not create phantom sessions', async (t) => {
  const nativeEvents = [];
  const monitor = nodeMonitorBackend.wrapMonitorSocket({
    close() {},
    recv() { return nativeEvents.shift() ?? null; }
  });
  const clock = new FakeLivenessClock();
  const sessions = [];
  const runtime = createStreamRuntime({
    socket: new FakeStreamSocket(),
    monitor,
    livenessClock: clock,
    sessionFactory(context) {
      sessions.push(context.sessionId);
      return { context };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  const emitReady = (routingId, flags) => {
    nativeEvents.push({
      event: zlink.MonitorEventType.ConnectionReady,
      routingId,
      flags,
      value: 1n,
      localAddr: 'tcp://local',
      remoteAddr: 'tcp://remote'
    });
    monitor.drain();
  };
  emitReady('snapshot-only', 0);
  await clock.flush();
  assert.deepEqual(sessions, []);
  emitReady('edge-session', zlink.MonitorEventFlag.ConnectionReadyEdge);
  await clock.flush();
  assert.deepEqual(sessions, ['edge-session']);
  emitReady('another-snapshot', 0);
  await clock.flush();
  assert.deepEqual(sessions, ['edge-session']);
  nativeEvents.push({
    event: zlink.MonitorEventType.Disconnected,
    routingId: 'edge-session',
    flags: 0,
    value: 0n,
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://remote'
  });
  monitor.drain();
  await clock.flush();
  emitReady('replacement-edge', zlink.MonitorEventFlag.ConnectionReadyEdge);
  await clock.flush();
  assert.deepEqual(sessions, ['edge-session', 'replacement-edge']);
});

test('ConnectionReady ends detached session admission exactly once and preserves its replacement', async (t) => {
  const disconnectStarted = deferred();
  const finishDisconnect = deferred();
  const connection = { nodeName: 'node', sessionRid: 'session-rid' };
  const endedConnections = [];
  const createdSessions = [];
  const runtime = createStreamRuntime({
    socket: new FakeStreamSocket(),
    admissionQueue: {
      sessionEnded(ended) { endedConnections.push(ended); }
    },
    sessionFactory(context) {
      const session = {
        context,
        async onDisconnected() {
          if (createdSessions.length === 1) {
            disconnectStarted.resolve();
            await finishDisconnect.promise;
          }
        }
      };
      createdSessions.push(session);
      return session;
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();

  runtime.markConnected('ready-replacement', 'tcp://local', 'tcp://old');
  const oldSession = runtime.findSession('ready-replacement');
  oldSession.admissionQueueConnection = connection;
  runtime.markDisconnected('ready-replacement');
  await disconnectStarted.promise;

  runtime.markConnected('ready-replacement', 'tcp://local', 'tcp://new');
  const replacement = runtime.findSession('ready-replacement');
  assert.notEqual(replacement, oldSession);
  assert.deepEqual(endedConnections, [connection]);

  finishDisconnect.resolve();
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(runtime.findSession('ready-replacement'), replacement);
  assert.deepEqual(endedConnections, [connection]);
});

test('STREAM runtime registers its monitor handler once across repeated starts', async () => {
  let monitorRegistrations = 0;
  const runtime = createStreamRuntime({
    socket: new FakeStreamSocket(),
    monitor: {
      onEvent() {
        monitorRegistrations += 1;
      }
    }
  });

  runtime.start();
  runtime.start();
  assert.equal(monitorRegistrations, 1);
  await runtime.dispose();
  runtime.start();
  assert.equal(monitorRegistrations, 1);
});

test('ConnectionReady before the first packet keeps the native routing id for replies', async () => {
  const socket = new FakeStreamSocket();
  const routingId = zlink.RoutingId.from(2);
  const flowRecords = [];
  let monitorHandler;
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: {
      createTextMessage(payload) { return zlink.Message.from(Buffer.from(payload)); },
      createBinaryMessage(payload) { return zlink.Message.from(Buffer.from(payload)); }
    }
  });
  const replied = new Promise((resolve) => {
    const runtime = createStreamRuntime({
      socket,
      bindingRuntime,
      dispatchErrors: {
        flow: {
          flowCreationEnabled: () => true,
          begin: () => ({
            trace(event) {
              flowRecords.push({
                ...event,
                sessionId: flowContext.currentFlowContext()?.streamSessionId
              });
            }
          })
        },
        report() {}
      },
      monitor: { onEvent(handler) { monitorHandler = handler; } },
      headerDecoder: (header) => protocolCodecs.ZlinkStreamHeaderCodec.decode(header.data()),
      sessionFactory(context) {
        return {
          context,
          async onDispatch() {
            await context.client.reply('ready-first').submit();
            resolve(runtime);
          }
        };
      }
    });
    runtime.start();
    monitorHandler({
      nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
      readyEdge: true,
      routingId,
      localAddr: 'tcp://local',
      remoteAddr: 'tcp://remote',
      value: 0
    });
    socket.emitPacket(routingId, fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Request,
      requestSeq: 1n,
      name: 'ReadyFirst'
    }), fakeJsonMessage('payload'));
  });

  const runtime = await replied;
  assert.equal(socket.sent.length, 1);
  assert.equal(socket.sent[0].routingId, routingId);
  assert.equal(
    flowRecords.find((event) => event.outcome === 'received')?.sessionId,
    routingId.toHex()
  );
  assert.equal(
    flowRecords.find((event) => event.outcome === 'replied')?.streamSessionId,
    routingId.toHex()
  );
  await runtime.dispose();
});

test('actor session lifecycle serializes disconnect and replacement bind for the same actor', async () => {
  const lifecycle = new framework.ZLinkActorSessionLifecycleCoordinator();
  const events = [];
  let releaseDisconnect;
  const disconnectCanFinish = new Promise((resolve) => { releaseDisconnect = resolve; });
  let disconnectStarted;
  const disconnectDidStart = new Promise((resolve) => { disconnectStarted = resolve; });

  const disconnect = lifecycle.run('actor-1', async () => {
    events.push('disconnect:start');
    disconnectStarted();
    await disconnectCanFinish;
    events.push('disconnect:end');
  });
  await disconnectDidStart;
  const bind = lifecycle.run('actor-1', async () => {
    events.push('bind');
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, ['disconnect:start']);

  releaseDisconnect();
  await Promise.all([disconnect, bind]);
  assert.deepEqual(events, ['disconnect:start', 'disconnect:end', 'bind']);
});

test('session handler registry uses packet metadata and closes registration after session creation', async () => {
  const socket = new FakeStreamSocket();
  const handled = [];
  class RenamedHandler {
    async handle(_context, dispatch, message) {
      handled.push([dispatch.packetName, message.decode()]);
    }
  }
  class DuplicateHandler {
    async handle() {}
  }
  class LateHandler {
    async handle() {}
  }
  framework.ZLinkPacket('session.contract')(RenamedHandler);
  framework.ZLinkPacket('session.contract')(DuplicateHandler);
  framework.ZLinkPacket('session.late')(LateHandler);

  const runtime = new framework.ZLinkStreamSessionRuntime({
    socket,
    sessionFactory(context) {
      context.handlers.addHandler(RenamedHandler);
      return { context };
    }
  }, zlink.RoutingId.from(9));

  await runtime.session;
  assert.equal(await runtime.context.handlers.tryHandle({
    packetName: 'session.contract',
    metadata: new Map(),
    canReply: false
  }, { decode: () => 'payload' }), true);
  assert.deepEqual(handled, [['session.contract', 'payload']]);
  assert.throws(
    () => runtime.context.handlers.addHandler(DuplicateHandler),
    /registration is closed/i
  );
  assert.throws(
    () => runtime.context.handlers.addHandler(LateHandler),
    /registration is closed/i
  );

  await runtime.dispose();

  assert.throws(() => {
    new framework.ZLinkStreamSessionRuntime({
      socket: new FakeStreamSocket(),
      sessionFactory(context) {
        context.handlers.addHandler(RenamedHandler);
        context.handlers.addHandler(DuplicateHandler);
        return { context };
      }
    }, zlink.RoutingId.from(10));
  }, /already registered/i);
});

test('session handler registry resolves handler instances through the runtime provider resolver', async () => {
  const handled = [];
  const dependency = { value: 'resolved' };
  class InjectedHandler {
    constructor(value) {
      this.value = value;
    }
    async handle(_context, _dispatch, message) {
      handled.push([this.value.value, message.decode()]);
    }
  }
  framework.ZLinkPacket('session.injected')(InjectedHandler);
  let createCount = 0;
  const runtime = new framework.ZLinkStreamSessionRuntime({
    socket: new FakeStreamSocket(),
    providerResolver: {
      create(type) {
        createCount += 1;
        assert.equal(type, InjectedHandler);
        return new InjectedHandler(dependency);
      }
    },
    sessionFactory(context) {
      context.handlers.addHandler(InjectedHandler);
      return { context };
    }
  }, zlink.RoutingId.from(11));

  await runtime.session;
  assert.equal(await runtime.context.handlers.tryHandle({
    packetName: 'session.injected',
    metadata: new Map(),
    canReply: false
  }, { decode: () => 'payload' }), true);
  assert.deepEqual(handled, [['resolved', 'payload']]);
  await runtime.context.handlers.tryHandle({
    packetName: 'session.injected',
    metadata: new Map(),
    canReply: false
  }, { decode: () => 'again' });
  assert.equal(createCount, 1);
  assert.deepEqual(handled, [['resolved', 'payload'], ['resolved', 'again']]);
  await runtime.dispose();
});

test('stream session node runtime dispatches framed packets through one session context', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let dispatchCount = 0;
  let dispatchesDone;
  const dispatchesDonePromise = new Promise((resolve) => {
    dispatchesDone = resolve;
  });
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onConnected(ctx) {
          events.push(['connected', ctx.sessionId, ctx.localAddr, ctx.remoteAddr]);
        },
        async onDispatch(header, payload) {
          events.push(['dispatch', header.packetName, payload.decode()]);
          dispatchCount += 1;
          if (dispatchCount === 2) {
            dispatchesDone();
          }
        },
        async onDisconnected(ctx) {
          events.push(['disconnected', ctx.sessionId]);
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-a', 'tcp://local', 'tcp://remote');
  socket.emitPacket('session-a', fakeHeader({ name: 'Ready' }), fakeJsonMessage('one'));
  socket.emitPacket('session-a', fakeHeader({ name: 'Move' }), fakeJsonMessage('two'));
  await dispatchesDonePromise;
  await runtime.dispose();

  assert.deepEqual(events, [
    ['connected', 'session-a', 'tcp://local', 'tcp://remote'],
    ['dispatch', 'Ready', 'one'],
    ['dispatch', 'Move', 'two'],
    ['disconnected', 'session-a']
  ]);
});

for (const outcome of ['connected', 'timeout', 'shutdown', 'disconnected']) {
  test(`STREAM session admission lifecycle: ${outcome}`, async (t) => {
    const socket = new FakeStreamSocket();
    const clock = new FakeLivenessClock();
    const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
    const events = [];
    let report;
    let pending;
    const runtime = createStreamRuntime({
      socket, livenessClock: clock, applicationJobQueue: queue,
      onError() { events.push('runtime-error'); },
      monitor: {
        onEvent(handler) { report = handler; },
        drain() {
          if (!pending) return 0;
          report(pending);
          pending = undefined;
          return 1;
        }
      },
      sessionFactory(context) {
        events.push(context.sessionId);
        return {
          context,
          async onDispatch(dispatch) { events.push(dispatch.packetName); },
          async onDisconnected() { if (context.sessionId === 'peer') events.push('closed'); },
          async onError() { events.push('error'); }
        };
      }
    });
    t.after(() => runtime.dispose());
    runtime.start();
    const ready = {
      nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady, readyEdge: true,
      routingId: 'peer', localAddr: 'tcp://local', remoteAddr: 'tcp://remote', value: 1n
    };
    const disconnected = {
      ...ready, nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected, value: 0n
    };
    if (outcome === 'timeout') {
      report(ready);
      await clock.flush();
      report(disconnected);
      await waitForCondition(() => !runtime.findSession('peer'), 'session retirement');
      for (let i = 0; i < 4097; ++i) report({ ...disconnected, routingId: String(i) });
      events.length = 0;
    }
    socket.emitPacket('peer', fakeHeader({ name: 'One' }), fakeJsonMessage('1'));
    socket.emitPacket('peer', fakeHeader({ name: 'Two' }), fakeJsonMessage('2'));
    await waitForReceive(socket);
    assert.equal(queue.snapshot().queuedApplicationJobs, 2n);
    assert.deepEqual(events, []);
    if (outcome === 'connected') {
      report({ ...ready, routingId: 'other' });
      socket.emitPacket('other', fakeHeader({ name: 'Other' }), fakeJsonMessage('3'));
      await waitForCondition(() => events.includes('Other'), 'independent dispatch');
      assert.equal(queue.snapshot().permitsInUse, 2n);
      events.length = 0;
      pending = ready;
      clock.current = 12001;
      await clock.advance(0);
      await waitForCondition(() => events.includes('Two'), 'ordered dispatch');
      assert.deepEqual(events, ['peer', 'One', 'Two']);
    } else {
      if (outcome === 'timeout') {
        const before = handshakeRecords.length;
        await clock.advance(5000);
        assert.equal(handshakeRecords.length, before + 1);
        assert.equal(handshakeRecords.at(-1).attributes.peer_session_rid, 'peer');
        assert.match(handshakeRecords.at(-1).body, /ConnectionReady/);
        assert.deepEqual(socket.disconnects, ['peer']);
        report(ready);
      } else if (outcome === 'shutdown') await runtime.dispose();
      else report(disconnected);
      assert.deepEqual(events, []);
    }
    assert.equal(queue.snapshot().permitsInUse, 0n);
  });
}

test('STREAM admission progresses between monitor turns', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  let flood = false;
  let reads = 0;
  let dispatched = false;
  const monitor = nodeMonitorBackend.wrapMonitorSocket({
    close() {},
    recv() {
      if (!flood || ++reads > 4096) return null;
      if (reads === 1) {
        socket.emitPacket('live', fakeHeader({ name: 'Other' }), fakeJsonMessage('3'));
        socket.emitPacket('live', fakeHeader({
          kind: connector.ZlinkStreamMessageKind.Control,
          codec: connector.ZlinkStreamCodec.Raw,
          flags: connector.ZlinkStreamHeaderFlags.None,
          name: '$zlink.heartbeat.ping'
        }), fakeMessage(''));
      }
      return { event: zlink.MonitorEventType.Disconnected, routingId: 'unrelated',
        value: 0n, localAddr: 'tcp://local', remoteAddr: 'tcp://remote' };
    }
  });
  const runtime = createStreamRuntime({
    socket, monitor, livenessClock: clock, applicationJobQueue: queue,
    sessionFactory(context) {
      return { context, onDispatch() { dispatched = true; } };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  for (const id of ['first', 'second']) {
    socket.emitPacket(id, fakeHeader({ name: 'One' }), fakeJsonMessage('1'));
    await waitForReceive(socket);
    clock.current++;
  }
  clock.current = 4999;
  runtime.markConnected('live', 'tcp://local', 'tcp://remote');
  flood = true;
  await clock.advance(1);
  await waitForCondition(() => dispatched && socket.sent.length > 0, 'independent control');
  assert.equal(controlHeader(socket.sent[0]).name, '$zlink.heartbeat.pong');
  assert.ok(reads <= 4096);
  await clock.advance(1);
  await clock.advance(2499);
  socket.emitPacket('live', fakeHeader({ name: 'More' }), fakeJsonMessage('4'));
  await waitForReceive(socket);
  await clock.advance(2500);
  assert.deepEqual(socket.disconnects, ['first']);
  assert.equal(queue.snapshot().permitsInUse, 1n);
  await clock.advance(1);
  assert.deepEqual(socket.disconnects, ['first', 'second']);
  assert.equal(queue.snapshot().permitsInUse, 0n);
  assert.ok(reads <= 4096);
  flood = false;
});

test('STREAM admission preserves pending decisions', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  let reads = 0;
  let report;
  const runtime = createStreamRuntime({
    socket, livenessClock: clock, applicationJobQueue: queue,
    monitor: {
      onEvent(handler) { report = handler; },
      drain() {
        if (clock.current < 5000) return 0;
        if (++reads === 2) report({
          nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady, readyEdge: true,
          routingId: 'one', localAddr: 'tcp://local', remoteAddr: 'tcp://remote', value: 1n
        });
        throw new Error('monitor read');
      }
    },
    onError() {},
    sessionFactory(context) { return { context }; }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  for (const id of ['one', 'two']) {
    socket.emitPacket(id, fakeHeader({ name: 'One' }), fakeJsonMessage('1'));
    await waitForReceive(socket);
  }
  await clock.advance(5000);
  assert.deepEqual(socket.disconnects, []);
  await waitForCondition(() => runtime.findSession('one'), 'monitor resumed');
  await clock.advance(4999);
  assert.deepEqual(socket.disconnects, []);
  socket.emitPacket('one', fakeHeader({ name: 'More' }), fakeJsonMessage('2'));
  await waitForReceive(socket);
  await clock.advance(1);
  assert.deepEqual(socket.disconnects, ['two']);
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

test('STREAM admission observes the monitor clock', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const events = [];
  const monitor = nodeMonitorBackend.wrapMonitorSocket({
    close() {},
    recv() {
      if (!events.length) return null;
      clock.current += 2500;
      return events.shift();
    }
  });
  const created = [];
  const runtime = createStreamRuntime({
    socket, monitor, livenessClock: clock, applicationJobQueue: queue,
    sessionFactory(context) { created.push(context.sessionId); return { context }; }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  socket.emitPacket('peer', fakeHeader({ name: 'One' }), fakeJsonMessage('1'));
  await waitForReceive(socket);
  assert.equal(queue.snapshot().queuedApplicationJobs, 1n);
  for (const routingId of ['one', 'two', 'peer']) events.push({
    event: zlink.MonitorEventType.ConnectionReady, routingId,
    flags: zlink.MonitorEventFlag.ConnectionReadyEdge, value: 1n,
    localAddr: 'tcp://local', remoteAddr: 'tcp://remote'
  });
  await clock.advance(5000);
  monitor.drain();
  assert.deepEqual(created, ['one','two']);
  assert.deepEqual(socket.disconnects, ['peer']);
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

test('STREAM admission checks each monitor turn', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const received = [];
  let report;
  let pending = false;
  const runtime = createStreamRuntime({
    socket, livenessClock: clock,
    monitor: {
      onEvent(handler) { report = handler; },
      drain() {
        if (pending) {
          pending = false;
          report({
            nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady, readyEdge: true,
            routingId: 'second', localAddr: 'tcp://local', remoteAddr: 'tcp://remote', value: 1n
          });
          return 1;
        }
        if (clock.current === 5000) {
          // The next deadline crosses immediately after observing an empty monitor.
          clock.current = 5001;
          pending = true;
        }
        return 0;
      }
    },
    sessionFactory(context) {
      return { context, onDispatch() { received.push(context.sessionId); } };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  socket.emitPacket('first', fakeHeader({ name: 'One' }), fakeJsonMessage('1'));
  await waitForReceive(socket);
  clock.current = 1;
  socket.emitPacket('second', fakeHeader({ name: 'Two' }), fakeJsonMessage('2'));
  await waitForReceive(socket);
  await clock.advance(5000);
  assert.deepEqual(socket.disconnects, ['first']);
  assert.deepEqual(received, ['second']);
});

test('STREAM admission settles the factory result', async (t) => {
  const socket = new FakeStreamSocket();
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const creation = deferred();
  const errors = [];
  let attempts = 0;
  let authentications = 0;
  const runtime = createStreamRuntime({
    socket,
    applicationJobQueue: queue,
    authenticationAdmission: {
      isAuthentication() { authentications++; return false; }
    },
    onError(error) { errors.push(error); },
    sessionFactory() { attempts++; return creation.promise; }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  const login = () => socket.emitPacket('peer', fakeHeader({
    name: 'Login', kind: connector.ZlinkStreamMessageKind.Request, requestSeq: 1n
  }), fakeJsonMessage('login'));
  login();
  await waitForReceive(socket);
  runtime.markConnected('peer', 'tcp://local', 'tcp://remote');
  login();
  await waitForReceive(socket);
  assert.equal(attempts, 1);
  assert.equal(queue.snapshot().queuedApplicationJobs, 2n);
  runtime.markDisconnected('peer');
  const failure = new Error('creation failed');
  creation.reject(failure);
  await waitForCondition(() => errors.includes(failure), 'factory logging');
  assert.equal(authentications, 0);
  assert.equal(queue.snapshot().permitsInUse, 0n);
  assert.deepEqual(socket.sent, []);
});

test('STREAM ingress and lifecycle execution retain ordered admission', async (t) => {
  const socket = new FakeStreamSocket();
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const events = [];
  let monitorHandler;
  let connectedStarted;
  let releaseConnected;
  let packetHandled;
  const connectedStartedPromise = new Promise((resolve) => { connectedStarted = resolve; });
  const connectedGate = new Promise((resolve) => { releaseConnected = resolve; });
  const packetHandledPromise = new Promise((resolve) => { packetHandled = resolve; });
  const runtime = createStreamRuntime({
    socket,
    monitor: { onEvent(handler) { monitorHandler = handler; } },
    applicationJobQueue: queue,
    sessionFactory(context) {
      return {
        context,
        async onConnected() {
          events.push('connected:start');
          connectedStarted();
          await connectedGate;
          events.push('connected:end');
        },
        async onDispatch() {
          events.push('packet');
          packetHandled();
        }
      };
    }
  });

  t.after(() => runtime.dispose());
  runtime.start();
  socket.emitPacket('first-packet-peer', fakeHeader({ name: 'First' }), fakeJsonMessage('first'));
  try {
    await waitForReceive(socket);
    assert.equal(runtime.findSession('first-packet-peer'), undefined);
    monitorHandler({
      nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
      readyEdge: true,
      value: 1n,
      routingId: 'first-packet-peer',
      localAddr: 'tcp://local',
      remoteAddr: 'tcp://remote'
    });
    await connectedStartedPromise;
    assert.equal(queue.snapshot().queuedApplicationJobs, 1n);
    assert.equal(queue.snapshot().permitsInUse, 1n);

    releaseConnected();
    await packetHandledPromise;
    assert.deepEqual(events, ['connected:start', 'connected:end', 'packet']);
    assert.equal(queue.snapshot().queuedApplicationJobs, 0n);
    assert.equal(queue.snapshot().permitsInUse, 0n);
  } finally {
    releaseConnected();
  }
});

test('STREAM lifecycle shutdown releases pending application admission', async () => {
  const socket = new FakeStreamSocket();
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  let monitorHandler;
  let connectedStarted;
  let releaseConnected;
  let packetHandled = 0;
  const connectedStartedPromise = new Promise((resolve) => { connectedStarted = resolve; });
  const connectedGate = new Promise((resolve) => { releaseConnected = resolve; });
  const runtime = createStreamRuntime({
    socket,
    monitor: { onEvent(handler) { monitorHandler = handler; } },
    applicationJobQueue: queue,
    sessionFactory(context) {
      return {
        context,
        async onConnected() {
          connectedStarted();
          await connectedGate;
        },
        async onDispatch() { packetHandled += 1; }
      };
    }
  });

  runtime.start();
  socket.emitPacket('shutdown-peer', fakeHeader({ name: 'First' }), fakeJsonMessage('first'));
  try {
    await waitForReceive(socket);
    assert.equal(runtime.findSession('shutdown-peer'), undefined);
    monitorHandler({
      nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
      readyEdge: true,
      value: 1n,
      routingId: 'shutdown-peer',
      localAddr: 'tcp://local',
      remoteAddr: 'tcp://remote'
    });
    await connectedStartedPromise;
    assert.equal(queue.snapshot().queuedApplicationJobs, 1n);
    assert.equal(queue.snapshot().permitsInUse, 1n);

    const closing = runtime.dispose();
    releaseConnected();
    await closing;
    assert.equal(packetHandled, 1);
    assert.equal(queue.snapshot().queuedApplicationJobs, 0n);
    assert.equal(queue.snapshot().permitsInUse, 0n);
  } finally {
    releaseConnected();
    await runtime.dispose();
  }
});

test('ConnectionReady-first STREAM lifecycle retains the packet permit', async (t) => {
  const socket = new FakeStreamSocket();
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const events = [];
  let monitorHandler;
  let connectedStarted;
  let releaseConnected;
  let packetHandled;
  const connectedStartedPromise = new Promise((resolve) => { connectedStarted = resolve; });
  const connectedGate = new Promise((resolve) => { releaseConnected = resolve; });
  const packetHandledPromise = new Promise((resolve) => { packetHandled = resolve; });
  const runtime = createStreamRuntime({
    socket,
    monitor: { onEvent(handler) { monitorHandler = handler; } },
    applicationJobQueue: queue,
    sessionFactory(context) {
      return {
        context,
        async onConnected() {
          events.push('connected:start');
          connectedStarted();
          await connectedGate;
          events.push('connected:end');
        },
        async onDispatch() { events.push('packet'); packetHandled(); }
      };
    }
  });
  runtime.start();
  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
    readyEdge: true,
    value: 1n,
    routingId: 'ready-first-peer',
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://remote'
  });
  await connectedStartedPromise;
  try {
    socket.emitPacket('ready-first-peer', fakeHeader({ name: 'First' }), fakeJsonMessage('first'));
    await waitForReceive(socket);
    assert.equal(queue.snapshot().queuedApplicationJobs, 1n);
    assert.equal(queue.snapshot().permitsInUse, 1n);

    releaseConnected();
    await packetHandledPromise;
    assert.deepEqual(events, ['connected:start', 'connected:end', 'packet']);
    assert.equal(queue.snapshot().queuedApplicationJobs, 0n);
    assert.equal(queue.snapshot().permitsInUse, 0n);
  } finally {
    releaseConnected();
    await runtime.dispose();
  }
});

test('STREAM admission lifecycle handles routing ids', async (t) => {
  const socket = new FakeStreamSocket();
  const events = [];
  let monitorHandler;
  const runtime = createStreamRuntime({
    socket,
    monitor: {
      onEvent(handler) {
        monitorHandler = handler;
      }
    },
    sessionFactory(context) {
      events.push(['factory', context.sessionId]);
      return {
        context,
        async onConnected() {
          events.push(['connected', context.sessionId]);
        },
        async onDispatch() {
          events.push(['packet', context.sessionId]);
        }
      };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();

  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0n,
    routingId: 'reused-routing-id',
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://remote'
  });
  socket.emitPacket('reused-routing-id', fakeHeader({ name: 'Late' }), fakeJsonMessage('late'));
  await waitForReceive(socket);
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, []);
  assert.equal(runtime.findSession('reused-routing-id'), undefined);

  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
    readyEdge: true,
    value: 1n,
    routingId: 'reused-routing-id',
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://remote'
  });
  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
    readyEdge: true, value: 1n, localAddr: 'tcp://local', remoteAddr: 'tcp://remote'
  });
  socket.emitPacket('other-id', fakeHeader({ name: 'New' }), fakeJsonMessage('new'));
  await waitForReceive(socket);
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(events, []);
  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
    readyEdge: true, value: 1n, routingId: 'other-id',
    localAddr: 'tcp://local', remoteAddr: 'tcp://remote'
  });
  await waitForCondition(
    () => events.some(([kind]) => kind === 'packet'),
    'packet after new ConnectionReady'
  );
  assert.deepEqual(events, [
    ['factory', 'other-id'],
    ['connected', 'other-id'],
    ['packet', 'other-id']
  ]);
});

test('STREAM creation rejection survives disconnected and Ready admission edges', async (t) => {
  const socket = new FakeStreamSocket();
  let monitorHandler;
  let factoryCalls = 0;
  const runtime = createStreamRuntime({
    socket,
    monitor: {
      onEvent(handler) { monitorHandler = handler; }
    },
    sessionFactory() {
      factoryCalls += 1;
      throw new Error('factory failed');
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();

  runtime.markConnected('factory-fails', 'tcp://local', 'tcp://remote');
  await waitForCondition(() => runtime.findSession('factory-fails') === undefined, 'failed session retirement');
  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0n,
    routingId: 'factory-fails',
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://remote'
  });
  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
    readyEdge: true,
    value: 1n,
    routingId: 'factory-fails',
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://remote'
  });
  socket.emitPacket('factory-fails', fakeHeader({ name: 'AfterReady' }), fakeJsonMessage('{}'));
  await waitForReceive(socket);
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(factoryCalls, 1);
  assert.equal(runtime.findSession('factory-fails'), undefined);
});

test('STREAM retired admissions use a mixed 4096 entry FIFO bound', async (t) => {
  const socket = new FakeStreamSocket();
  let monitorHandler;
  let rejectedFactoryCalls = 0;
  let retainedFactoryCalls = 0;
  const runtime = createStreamRuntime({
    socket,
    monitor: {
      onEvent(handler) { monitorHandler = handler; }
    },
    sessionFactory(context) {
      if (context.sessionId === 'rejected-old') {
        rejectedFactoryCalls += 1;
        if (rejectedFactoryCalls === 1) throw new Error('factory failed');
      }
      if (context.sessionId === 'disconnected-next') retainedFactoryCalls += 1;
      return { context };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();

  runtime.markConnected('rejected-old', 'tcp://local', 'tcp://rejected');
  await waitForCondition(() => runtime.findSession('rejected-old') === undefined, 'first creation rejection');
  const disconnect = (routingId) => monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0n,
    routingId,
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://remote'
  });
  disconnect('disconnected-next');
  for (let index = 2; index < 4096; index += 1) {
    disconnect(`retired-${index}`);
  }
  disconnect('overflow');

  socket.emitPacket('disconnected-next', fakeHeader({ name: 'BeforeReady' }), fakeJsonMessage('{}'));
  await waitForReceive(socket);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(retainedFactoryCalls, 0);

  runtime.markConnected('rejected-old', 'tcp://local', 'tcp://new');
  assert.equal(rejectedFactoryCalls, 2);
});


test('reserved STREAM metadata reaches the handler only as an application snapshot', async (t) => {
  const socket = new FakeStreamSocket();
  let resolveDispatch;
  const dispatched = new Promise(resolve => { resolveDispatch = resolve; });
  let snapshot;
  const runtime = createStreamRuntime({
    socket,
    sessionFactory(context) {
      return {
        context,
        async onDispatch(dispatch) {
          snapshot = dispatch.metadata;
          resolveDispatch();
        }
      };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('metadata-session', 'tcp://local', 'tcp://remote');
  socket.emitPacket('metadata-session', fakeHeader({
    name: 'Metadata',
    metadata: new Map([
      ['__zlink.a', 'internal'],
      ['$zlink.b', 'control'],
      ['zlink.x', 'application'],
      ['__zlinkx', 'application']
    ])
  }), fakeJsonMessage('payload'));

  await dispatched;
  assert.deepEqual([...snapshot], [
    ['zlink.x', 'application'],
    ['__zlinkx', 'application']
  ]);
});

test('session error and disconnect follow accepted packet callbacks', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let firstStarted;
  let releaseFirst;
  let disconnected;
  const firstStartedPromise = new Promise((resolve) => { firstStarted = resolve; });
  const firstTerminal = new Promise((resolve) => { releaseFirst = resolve; });
  const disconnectedPromise = new Promise((resolve) => { disconnected = resolve; });
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onConnected() { events.push('connected'); },
        async onDispatch(header) {
          events.push(header.packetName);
          if (header.packetName === 'First') {
            firstStarted();
            await firstTerminal;
          }
        },
        async onError() { events.push('error'); },
        async onDisconnected() {
          events.push('disconnected');
          disconnected();
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-ordered', 'tcp://local', 'tcp://remote');
  socket.emitPacket('session-ordered', fakeHeader({ name: 'First' }), fakeJsonMessage('one'));
  await firstStartedPromise;
  const session = runtime.findSession('session-ordered');
  session.enqueuePacket(fakeJsonMessage('two'), streamHeader({ name: 'Second' }));
  session.enqueueDisconnected(new Error('closed'));
  releaseFirst();
  await disconnectedPromise;
  assert.deepEqual(events, ['connected', 'First', 'Second', 'error', 'disconnected']);
  await runtime.dispose();
});

test('stream session dispatch resolves only current Actor slots for sends and requests', async (t) => {
  const socket = new FakeStreamSocket();
  const dispatches = [];
  await observation.observed();
  telemetryRecords.length = 0;
  const dispatch = {
    diagnostics: { messageFlow: 'normal', sampleRate: 1, includeMessageSizes: false }
  };
  const cell = framework.createMessageFlowModeCell(dispatch);
  const diagnostics = framework.createDiagnosticsContext(dispatch, undefined, cell);
  const reporter = new ZLinkDispatchErrorReporter(diagnostics);
  let boundActor;
  let bindingReady;
  const bindingReadyPromise = new Promise((resolve) => { bindingReady = resolve; });
  const runtime = createStreamRuntime({
    socket,
    dispatchErrors: reporter,
    bindingRuntime: new framework.ZLinkStreamBindingRuntime({
      messageFactory: {
        createTextMessage(payload) { return zlink.Message.from(Buffer.from(payload)); },
        createBinaryMessage(payload) { return zlink.Message.from(Buffer.from(payload)); }
      }
    }),
    sessionFactory(context) {
      return {
        context,
        async onConnected() {
          boundActor = await context.actors.bind({
            nodeRid: 'node-a',
            actorId: 'actor-slot-a',
            generation: 1n
          });
          bindingReady();
        },
        async onDispatch(dispatch) {
          dispatches.push({ packetName: dispatch.packetName, actor: dispatch.actor });
          if (dispatch.canReply) {
            await context.client.reply({ accepted: true }).submit();
          }
        }
      };
    }
  });
  t.after(() => runtime.dispose());

  runtime.start();
  runtime.markConnected('session-actor-slots', 'tcp://local', 'tcp://remote');
  await bindingReadyPromise;
  socket.emitPacket(
    'session-actor-slots',
    fakeHeader({ name: 'CurrentSend', actorSlot: 1 }),
    fakeJsonMessage('current-send')
  );
  socket.emitPacket(
    'session-actor-slots',
    fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Request,
      requestSeq: 1n,
      name: 'CurrentRequest',
      actorSlot: 1
    }),
    fakeJsonMessage('current-request')
  );
  socket.emitPacket(
    'session-actor-slots',
    fakeHeader({ name: 'StaleSend', actorSlot: 99 }),
    fakeJsonMessage('stale-send')
  );
  socket.emitPacket(
    'session-actor-slots',
    fakeHeader({ name: 'NoSlotSend' }),
    fakeJsonMessage('no-slot-send')
  );
  socket.emitPacket(
    'session-actor-slots',
    fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Request,
      requestSeq: 2n,
      name: 'StaleRequest',
      actorSlot: 99
    }),
    fakeJsonMessage('stale-request')
  );
  await waitForCondition(() => socket.sent.length === 4, 'stale slot error reply');
  await waitForCondition(() => telemetryRecords.some((record) =>
    record.eventName === 'zlink.dispatch_error' && record.attributes.packet_name === 'StaleRequest'
  ), 'stale slot diagnostics');

  assert.deepEqual(dispatches.map((dispatch) => dispatch.packetName), [
    'CurrentSend',
    'CurrentRequest',
    'NoSlotSend'
  ]);
  assert.equal(dispatches[0].actor, boundActor);
  assert.equal(dispatches[1].actor, boundActor);
  assert.equal(dispatches[2].actor, undefined);
  assert.equal(socket.sent.length, 4);
  assert.equal(decodeServerSentFrame(socket.sent[0]).header.name, '$zlink.actor.bound');
  const generation = decodeServerSentFrame(socket.sent[1]);
  assert.equal(generation.header.name, '$zlink.actor.generation');
  assert.deepEqual([...generation.payload], [1, 0, 1, 0, 1]);
  assert.equal(decodeServerSentFrame(socket.sent[2]).header.actorSlot, 1);
  const staleReply = decodeServerSentFrame(socket.sent[3]);
  assert.equal(staleReply.header.kind, connector.ZlinkStreamMessageKind.Error);
  assert.equal(staleReply.header.requestSeq, 2n);
  assert.equal(JSON.parse(new TextDecoder().decode(staleReply.payload)).code, 'invalid_operation');
  await observation.observed();
  const staleRecords = telemetryRecords.filter((record) =>
    (record.attributes.packet_name === 'StaleRequest' ||
      record.attributes.packet_name === 'StaleSend') &&
    (record.eventName === 'zlink.dispatch_error' || record.attributes.outcome === 'dropped')
  );
  assert.deepEqual(staleRecords.map((record) => ({
    eventName: record.eventName,
    surface: record.attributes.surface,
    messageKind: record.attributes.message_kind,
    outcome: record.attributes.outcome,
    reason: record.attributes.reason,
    action: record.attributes.action
  })), [
    {
      eventName: 'zlink.message_flow', surface: 'stream', messageKind: 'send',
      outcome: 'dropped', reason: 'stale_target', action: undefined
    },
    {
      eventName: 'zlink.dispatch_error', surface: 'stream', messageKind: 'request',
      outcome: 'failed', reason: 'stale_target', action: 'reply_error'
    }
  ]);
});

test('Actor binding replacement callback can send before close and does not block another session lane', async () => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const events = [];
  const errors = [];
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    onError(error) {
      errors.push(error);
    },
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onActorBindingReplaced(ctx, actorId) {
          events.push(['replacement:start', actorId]);
          await ctx.client.send({ actorId, notice: true }).packetName('ActorReplaced').submit();
          events.push(['replacement:end', actorId, ctx.sessionId]);
        },
        async onDispatch(header) {
          events.push(['dispatch', context.sessionId, header.packetName]);
        }
      };
    }
  });
  runtime.start();
  runtime.markConnected('session-a', 'tcp://local', 'tcp://remote');
  runtime.markConnected('session-b', 'tcp://local', 'tcp://remote');
  const sessionA = runtime.findSession('session-a');
  assert.ok(sessionA);
  const retired = {
    sessionOwnerNodeRid: 'session-owner',
    sessionOwnerNodeGeneration: 1n,
    sessionOwnerId: 'session-runtime',
    sessionOwnerLeaseGeneration: 1n,
    sessionRid: 'session-a',
    retiredBindingGeneration: 7n
  };
  sessionA.enqueueActorBindingReplaced(
    { nodeRid: 'actor-owner', actorId: 'actor-a', generation: 1n },
    retired
  );
  await waitForCondition(
    () => events.some((event) => event[0] === 'replacement:start'),
    'replacement callback start'
  );

  // The callback is allowed to use the client send surface before the timer
  // closes the transport, while new application dispatch for that session is
  // rejected after the closing state is recorded.
  socket.emitPacket('session-a', fakeHeader({ name: 'RejectedAfterReplacement' }), fakeJsonMessage('a'));
  socket.emitPacket('session-b', fakeHeader({ name: 'OtherSession' }), fakeJsonMessage('b'));
  await waitForCondition(
    () => events.some((event) => event[0] === 'replacement:end')
      && events.some((event) => event[0] === 'dispatch' && event[1] === 'session-b'),
    'replacement terminal and independent session dispatch'
  );
  assert.equal(events.some((event) => event[0] === 'dispatch' && event[1] === 'session-a'), false);
  assert.equal(socket.sent.some((entry) => entry.routingId === 'session-a'), true);
  assert.deepEqual(socket.disconnects, []);

  await clock.flush();
  await clock.advance(99);
  assert.deepEqual(socket.disconnects, []);
  await clock.advance(1);
  assert.deepEqual(socket.disconnects, ['session-a']);
  assert.equal(errors.some((error) => /closing after its Actor binding was replaced/i.test(String(error))), true);
  await runtime.dispose();
});

test('Actor replacement retains the session turn until callback terminal', async (t) => {
  const { ZLINK_DEFAULT_SERIAL_SCHEDULER_OPTIONS } = require(
    '../../packages/framework/dist/runtime/execution/serial-execution-queue'
  );
  let schedulerNow = 0;
  t.mock.method(performance, 'now', () => schedulerNow);
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const actorA = { nodeRid: 'owner', actorId: 'actor-a', generation: 1n };
  const actorB = { nodeRid: 'owner', actorId: 'actor-b', generation: 1n };
  const events = [];
  let release;
  let entered;
  let secondEntered;
  const terminal = new Promise(resolve => { release = resolve; });
  const started = new Promise(resolve => { entered = resolve; });
  const secondStarted = new Promise(resolve => { secondEntered = resolve; });
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    sessionFactory(context) {
      return {
        context,
        async onActorBindingReplaced(ctx, actorId) {
          events.push(actorId);
          if (actorId === actorA.actorId) { entered(); await terminal; }
          if (actorId === actorB.actorId) secondEntered();
        }
      };
    }
  });
  runtime.start();
  runtime.markConnected('replacement-turn', 'tcp://local', 'tcp://remote');
  const session = runtime.findSession('replacement-turn');
  const retired = {
    sessionOwnerNodeRid: 'session-owner', sessionOwnerNodeGeneration: 1n,
    sessionOwnerId: 'session-runtime', sessionOwnerLeaseGeneration: 1n,
    sessionRid: 'replacement-turn', retiredBindingGeneration: 7n
  };
  session.enqueueActorBindingReplaced(actorA, retired);
  await started;
  // Exercise the existing fairness boundary after the first callback's terminal.
  schedulerNow += ZLINK_DEFAULT_SERIAL_SCHEDULER_OPTIONS.ownerTimeBudget;
  session.enqueueActorBindingReplaced(actorB, retired);
  try {
    await clock.flush();
    assert.deepEqual(events, [actorA.actorId]);
    await clock.advance(99);
    assert.deepEqual(socket.disconnects, []);
    release();
    // A clock flush does not complete work that yields at the session gate.
    await secondStarted;
    await clock.flush();
    assert.deepEqual(events, [actorA.actorId, actorB.actorId]);
    await clock.advance(99);
    assert.deepEqual(socket.disconnects, []);
    await clock.advance(1);
    assert.deepEqual(socket.disconnects, ['replacement-turn']);
  } finally {
    release();
    await runtime.dispose();
  }
});

test('stalled Actor binding replacement callback is force-closed at its lifecycle deadline', async (t) => {
  const { ZLINK_DEFAULT_SERIAL_SCHEDULER_OPTIONS } = require(
    '../../packages/framework/dist/runtime/execution/serial-execution-queue'
  );
  let schedulerNow = 0;
  t.mock.method(performance, 'now', () => schedulerNow);
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  let dispatchOtherSession;
  const otherSessionDispatched = new Promise(resolve => { dispatchOtherSession = resolve; });
  let physicalClose;
  const physicallyClosed = new Promise(resolve => { physicalClose = resolve; });
  t.mock.method(socket, 'disconnectPeer', (routingId) => {
    socket.disconnects.push(routingId);
    if (routingId === 'session-a') physicalClose();
  });
  let callbackStarted;
  const callbackDidStart = new Promise((resolve) => {
    callbackStarted = resolve;
  });
  let releaseCallback;
  const callbackTerminal = new Promise((resolve) => { releaseCallback = resolve; });
  let disconnected = false;
  let notifyDisconnected;
  const didDisconnect = new Promise(resolve => { notifyDisconnected = resolve; });
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    replacementCallbackTimeoutMs: 50,
    sessionFactory(context) {
      return {
        context,
        async onActorBindingReplaced() {
          callbackStarted();
          await callbackTerminal;
        },
        async onDisconnected() {
          disconnected = true;
          notifyDisconnected();
        },
        async onDispatch() {
          if (context.sessionId === 'session-b') dispatchOtherSession();
        }
      };
    }
  });
  t.after(async () => {
    releaseCallback();
    await runtime.dispose();
  });
  runtime.start();
  runtime.markConnected('session-a', 'tcp://local', 'tcp://remote');
  runtime.markConnected('session-b', 'tcp://local', 'tcp://remote');
  const sessionA = runtime.findSession('session-a');
  assert.ok(sessionA);
  sessionA.enqueueActorBindingReplaced(
    { nodeRid: 'actor-owner', actorId: 'actor-a', generation: 1n },
    {
      sessionOwnerNodeRid: 'session-owner',
      sessionOwnerNodeGeneration: 1n,
      sessionOwnerId: 'session-runtime',
      sessionOwnerLeaseGeneration: 1n,
      sessionRid: 'session-a',
      retiredBindingGeneration: 7n
    }
  );
  await callbackDidStart;

  socket.emitPacket('session-b', fakeHeader({ name: 'OtherSession' }), fakeJsonMessage('b'));
  await otherSessionDispatched;
  assert.deepEqual(socket.disconnects, []);

  await clock.advance(49);
  assert.deepEqual(socket.disconnects, []);
  await clock.advance(1);
  await physicallyClosed;
  assert.deepEqual(socket.disconnects, ['session-a']);
  assert.equal(disconnected, false);
  schedulerNow += ZLINK_DEFAULT_SERIAL_SCHEDULER_OPTIONS.ownerTimeBudget;
  releaseCallback();
  await didDisconnect;
  assert.equal(disconnected, true);
});

test('STREAM application claim remains active through async handler terminal cleanup', async () => {
  const socket = new FakeStreamSocket();
  const gate = new framework.ZLinkRuntimeAdmissionGate();
  gate.register('game');
  let entered;
  const didEnter = new Promise((resolve) => { entered = resolve; });
  let release;
  const canFinish = new Promise((resolve) => { release = resolve; });
  const runtime = createStreamRuntime({
    socket,
    claimApplicationWork: () => gate.claim('game', 'STREAM dispatch'),
    sessionFactory(context) {
      return {
        context,
        async onDispatch() {
          entered();
          await canFinish;
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-a', 'tcp://local', 'tcp://remote');
  socket.emitPacket('session-a', fakeHeader({ name: 'Work' }), fakeJsonMessage('payload'));
  await didEnter;
  gate.seal('game');
  assert.equal(gate.pending('game'), 1);
  let zero = false;
  const drained = gate.awaitZero('game').then(() => { zero = true; });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(zero, false);
  release();
  await drained;
  assert.equal(gate.pending('game'), 0);
  await runtime.dispose();
});

test('stream session runtime sends heartbeat ping and consumes pong outside application dispatch', async () => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  let dispatches = 0;
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    sessionFactory(context) {
      return {
        context,
        async onDispatch() { dispatches += 1; }
      };
    }
  });

  runtime.start();
  runtime.markConnected('heartbeat-session', 'tcp://local', 'tcp://remote');
  await clock.flush();
  await clock.advance(1000);
  assert.equal(controlHeader(socket.sent[0]).name, '$zlink.heartbeat.ping');

  socket.emitPacket('heartbeat-session', fakeHeader({
    kind: connector.ZlinkStreamMessageKind.Control,
    codec: connector.ZlinkStreamCodec.Raw,
    flags: connector.ZlinkStreamHeaderFlags.None,
    name: '$zlink.heartbeat.pong'
  }), fakeMessage(''));
  await clock.flush();
  await waitForReceive(socket);

  socket.emitPacket('heartbeat-session', fakeHeader({
    kind: connector.ZlinkStreamMessageKind.Control,
    codec: connector.ZlinkStreamCodec.Raw,
    flags: connector.ZlinkStreamHeaderFlags.None,
    name: '$zlink.heartbeat.ping'
  }), fakeMessage(''));
  await clock.flush();
  await waitForReceive(socket);

  assert.equal(dispatches, 0);
  const pong = decodeServerSentFrame(socket.sent.at(-1));
  assert.equal(pong.header.name, '$zlink.heartbeat.pong');
  assert.equal(pong.payload.length, 0);
  assert.deepEqual(socket.disconnects, []);
  await runtime.dispose();
});

test('stream server ignores future controls without message-flow and logs them at debug', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  await observation.observed();
  telemetryRecords.length = 0;
  streamControlLogRecords.length = 0;
  minimumStreamControlLogSeverity = SeverityNumber.INFO;
  const reporter = new ZLinkDispatchErrorReporter();
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    dispatchErrors: reporter,
    sessionFactory(context) {
      return { context, async onDispatch() {} };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('control-peer-rid', 'tcp://local', 'tcp://remote');

  const emitControl = (name, payload) =>
    socket.emitPacket(
      'control-peer-rid',
      fakeHeader({
        kind: connector.ZlinkStreamMessageKind.Control,
        codec: connector.ZlinkStreamCodec.Raw,
        flags: connector.ZlinkStreamHeaderFlags.None,
        name
      }),
      fakeMessage(payload)
    );
  const receiveCallsBefore = socket.recvCalls;
  for (let index = 0; index < 1000; index++)
    emitControl('$zlink.future.control', Buffer.from([7, 8, 9]));
  emitControl('$zlink.heartbeat.ping', Buffer.from([2, 3]));
  await waitForCondition(
    () => socket.recvCalls >= receiveCallsBefore + 1001 && socket.received.length === 0,
    'ignored controls received'
  );
  await clock.flush();
  await observation.observed();

  assert.deepEqual(socket.disconnects, []);
  const pong = decodeServerSentFrame(socket.sent.at(-1));
  assert.equal(pong.header.name, '$zlink.heartbeat.pong');
  assert.equal(pong.payload.length, 0);
  assert.deepEqual(telemetryRecords, []);
  assert.deepEqual(streamControlLogRecords, []);

  minimumStreamControlLogSeverity = SeverityNumber.DEBUG;
  emitControl('$zlink.future.control', Buffer.from([4, 5, 6]));
  emitControl('$zlink.heartbeat.ping', Buffer.from([2, 3]));
  emitControl('$zlink.heartbeat.pong', Buffer.from([2]));
  await waitForCondition(
    () => streamControlLogRecords.length === 3 && socket.received.length === 0,
    'debug control records'
  );
  assert.deepEqual(
    streamControlLogRecords.map(({ eventName, severityNumber, attributes }) => [
      eventName,
      severityNumber,
      attributes.control_name,
      attributes.payload_bytes,
      attributes.peer_session_rid
    ]),
    [
      ['zlink.stream.control_ignored', SeverityNumber.DEBUG, '$zlink.future.control', 3,
        runtime.findSession('control-peer-rid').stream.sessionId],
      ['zlink.stream.control_ignored', SeverityNumber.DEBUG, '$zlink.heartbeat.ping', 2,
        runtime.findSession('control-peer-rid').stream.sessionId],
      ['zlink.stream.control_ignored', SeverityNumber.DEBUG, '$zlink.heartbeat.pong', 1,
        runtime.findSession('control-peer-rid').stream.sessionId]
    ]
  );
  await observation.observed();
  assert.deepEqual(telemetryRecords, []);
});

test('stream server closes peers for unprefixed unknown controls and malformed control headers', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    sessionFactory(context) {
      return { context, async onDispatch() {} };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('control-name-peer', 'tcp://local', 'tcp://remote');
  socket.emitPacket(
    'control-name-peer',
    fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Control,
      codec: connector.ZlinkStreamCodec.Raw,
      flags: connector.ZlinkStreamHeaderFlags.None,
      name: 'future.control'
    }),
    fakeMessage('')
  );
  await clock.flush();
  await waitForReceive(socket);
  assert.deepEqual(socket.disconnects, ['control-name-peer']);

  const malformedHeader = streamProtocol.encodeStreamHeader(
    streamHeader({
      kind: connector.ZlinkStreamMessageKind.Control,
      codec: connector.ZlinkStreamCodec.Raw,
      flags: connector.ZlinkStreamHeaderFlags.None,
      name: '$zlink.future.header'
    })
  );
  malformedHeader[0] = 0;
  socket.emitRaw('control-header-peer', [rawStreamFrame(malformedHeader, [])]);
  await clock.flush();
  await waitForReceive(socket);
  assert.deepEqual(socket.disconnects, ['control-name-peer', 'control-header-peer']);

  runtime.markConnected('known-control-peer', 'tcp://local', 'tcp://remote');
  socket.emitPacket(
    'known-control-peer',
    fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Control,
      codec: connector.ZlinkStreamCodec.Raw,
      flags: connector.ZlinkStreamHeaderFlags.None,
      name: '$zlink.actor.bound'
    }),
    fakeMessage('')
  );
  await clock.flush();
  await waitForReceive(socket);
  assert.deepEqual(socket.disconnects, [
    'control-name-peer',
    'control-header-peer',
    'known-control-peer'
  ]);
});

test('inbound heartbeat control frames release their application job permits', async () => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const jobQueue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    applicationJobQueue: jobQueue,
    sessionFactory(context) {
      return { context, async onDispatch() {} };
    }
  });

  runtime.start();
  runtime.markConnected('heartbeat-permit-session', 'tcp://local', 'tcp://remote');
  await clock.flush();

  for (let round = 0; round < 3; round += 1) {
    socket.emitPacket('heartbeat-permit-session', fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Control,
      codec: connector.ZlinkStreamCodec.Raw,
      flags: connector.ZlinkStreamHeaderFlags.None,
      name: '$zlink.heartbeat.pong'
    }), fakeMessage(''));
    await clock.flush();
    await waitForReceive(socket);
    socket.emitPacket('heartbeat-permit-session', fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Control,
      codec: connector.ZlinkStreamCodec.Raw,
      flags: connector.ZlinkStreamHeaderFlags.None,
      name: '$zlink.heartbeat.ping'
    }), fakeMessage(''));
    await clock.flush();
    await waitForReceive(socket);
  }

  // Every consumed Control frame must return its ingress capacity; a leak
  // here starves the host-wide application job queue over long connections.
  assert.equal(jobQueue.snapshot().reservedSupplyPermits, 0n);
  await runtime.dispose();
});

test('stream ingress acquires managed queue capacity before pulling a Core packet', async () => {
  const socket = new FakeStreamSocket();
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n })
  );
  const runtime = createStreamRuntime({
    socket,
    applicationJobQueue: queue,
    sessionFactory(context) {
      return { context, async onDispatch() {} };
    }
  });
  socket.emitPacket('permit-before-pull', fakeHeader({ name: 'PermitFirst' }), fakeJsonMessage('body'));

  const held = await queue.acquire(undefined, 'unpausable');
  runtime.start();
  await waitForCondition(() => queue.snapshot().capacityWaiters === 1n, 'reader waiting for permit');
  assert.equal(socket.recvCalls, 0);

  held.releaseAfterInternalProcessing();
  await waitForCondition(() => socket.recvCalls > 0, 'permit-gated packet pull');
  await runtime.dispose();
});

test('stream ingress reuses packet storage after handler terminal cleanup', async (t) => {
  const socket = new FakeStreamSocket();
  const receivedPackets = [];
  const recvPacket = socket.recvPacket.bind(socket);
  socket.recvPacket = (packet) => {
    const received = recvPacket(packet);
    if (received) receivedPackets.push(packet);
    return received;
  };
  const readablePoller = {
    ...idlePoller(),
    wait() { return socket.received.length > 0; }
  };
  const firstStarted = deferred();
  const finishFirst = deferred();
  const firstClosed = deferred();
  const secondClosed = deferred();
  let firstRecordClosed = false;
  const dispatches = [];
  const runtime = createStreamRuntime({
    socket,
    readablePoller,
    sessionFactory(context) {
      return {
        context,
        async onDispatch(header) {
          dispatches.push(header.packetName);
          if (header.packetName === 'First') {
            firstStarted.resolve();
            await finishFirst.promise;
          }
        }
      };
    }
  });
  t.after(() => runtime.dispose());

  function emitTrackedPacket(name, onClose) {
    socket.emitTrackedRaw('packet-pool', [
      rawStreamFrame(fakeHeader({ name }).data(), Buffer.from(JSON.stringify(name)))
    ], onClose);
    readablePoller.wake();
  }

  runtime.start();
  runtime.markConnected('packet-pool', 'tcp://local', 'tcp://remote');
  emitTrackedPacket('First', () => {
    firstRecordClosed = true;
    firstClosed.resolve();
  });
  try {
    await withTimeout(firstStarted.promise, 1000, 'first pooled packet dispatch');
    assert.equal(firstRecordClosed, false);
  } finally {
    finishFirst.resolve();
  }
  await withTimeout(firstClosed.promise, 1000, 'first pooled record close');

  emitTrackedPacket('Second', secondClosed.resolve);
  await withTimeout(secondClosed.promise, 1000, 'second pooled record close');
  assert.deepEqual(dispatches, ['First', 'Second']);
  assert.equal(receivedPackets.length, 2);
  assert.equal(receivedPackets[1], receivedPackets[0], 'second receive reuses the first packet wrapper');
});

test('stream request dispatch emits exactly one replied terminal record (spec 26 §2.2)', async () => {
  const socket = new FakeStreamSocket();
  const dispatch = {
    diagnostics: { messageFlow: 'normal', sampleRate: 1, includeMessageSizes: false }
  };
  const cell = framework.createMessageFlowModeCell(dispatch);
  const ctx = framework.createDiagnosticsContext(dispatch, undefined, cell);
  const reporter = new ZLinkDispatchErrorReporter(ctx);
  let repliedResolve;
  const replied = new Promise((resolve) => { repliedResolve = resolve; });
  const runtime = createStreamRuntime({
    socket,
    dispatchErrors: reporter,
    sessionFactory(context) {
      return {
        context,
        async onDispatch() {
          await context.client.reply('done').submit();
          repliedResolve();
        }
      };
    }
  });
  runtime.start();
  runtime.markConnected('replied-session', 'tcp://local', 'tcp://remote');
  socket.emitPacket('replied-session', fakeHeader({
    kind: connector.ZlinkStreamMessageKind.Request,
    requestSeq: 1n,
    name: 'Work'
  }), fakeJsonMessage('payload'));
  await replied;
  // received + admitted + dispatched + replied: the reply write is the
  // surface's single terminal record.
  assert.equal(reporter.flow.tracedCount, 4);
  await runtime.dispose();
});

for (const [controlName, controlPayload] of [
  ['future.control', ''],
  ['$zlink.actor.bound', '']
]) {
  test(`stream rejects malformed ${controlName} before application handler terminal`, async () => {
    const socket = new FakeStreamSocket();
    let entered;
    let release;
    const started = new Promise(resolve => { entered = resolve; });
    const terminal = new Promise(resolve => { release = resolve; });
    let disconnected = false;
    const runtime = createStreamRuntime({
      socket,
      sessionFactory(context) {
        return {
          context,
          async onDispatch() { entered(); await terminal; },
          async onDisconnected() { disconnected = true; }
        };
      }
    });
    runtime.start();
    runtime.markConnected('blocked-control', 'tcp://local', 'tcp://remote');
    socket.emitPacket('blocked-control', fakeHeader({ name: 'SlowWork' }), fakeMessage(''));
    await started;
    try {
      socket.emitPacket('blocked-control', fakeHeader({
        kind: connector.ZlinkStreamMessageKind.Control,
        codec: connector.ZlinkStreamCodec.Raw,
        flags: connector.ZlinkStreamHeaderFlags.None,
        name: controlName
      }), fakeMessage(controlPayload));
      await waitForReceive(socket);
      assert.deepEqual(socket.disconnects, ['blocked-control']);
      assert.equal(disconnected, false);
      assert.equal(decodeSessionClosing(socket.sent.at(-1)).payload[1],
        streamProtocol.ZLinkStreamCloseReasonCode.ProtocolError);
    } finally {
      release();
      await runtime.dispose();
    }
    assert.equal(disconnected, true);
  });
}

test('scheduled heartbeat and transport timeout progress before handler terminal', async () => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  let entered;
  let release;
  const started = new Promise(resolve => { entered = resolve; });
  const terminal = new Promise(resolve => { release = resolve; });
  let disconnected = false;
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    sessionFactory(context) {
      return {
        context,
        async onDispatch() { entered(); await terminal; },
        async onDisconnected() { disconnected = true; }
      };
    }
  });
  runtime.start();
  runtime.markConnected('blocked-liveness', 'tcp://local', 'tcp://remote');
  await clock.flush();
  socket.emitPacket('blocked-liveness', fakeHeader({ name: 'SlowWork' }), fakeMessage(''));
  await started;
  try {
    await clock.advance(1000);
    assert.equal(socket.sent.length, 1);
    assert.equal(controlHeader(socket.sent[0]).name, '$zlink.heartbeat.ping');
    await clock.advance(4000);
    assert.deepEqual(socket.disconnects, ['blocked-liveness']);
    assert.equal(disconnected, false);
  } finally {
    release();
    await runtime.dispose();
  }
  assert.equal(disconnected, true);
});

test('scheduled heartbeat pings progress during receive activity', async (t) => {
  const socket = new FakeStreamSocket();
  let receiveErrors = 0;
  socket.recvPacket = () => {
    socket.recvCalls += 1;
    throw new Error('receive error');
  };
  const clock = new FakeLivenessClock();
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    heartbeatIntervalMs: 1000,
    heartbeatTimeoutMs: 5000,
    sessionFactory(context) {
      return { context };
    },
    onError() {
      receiveErrors += 1;
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('receive-error-heartbeat', 'tcp://local', 'tcp://remote');
  await clock.flush();

  await waitForCondition(() => receiveErrors >= 1, 'first stream receive error');
  await clock.advance(999);
  assert.equal(socket.sent.length, 0);

  let previousErrors = receiveErrors;
  await clock.advance(1);
  await waitForCondition(() => receiveErrors > previousErrors, 'receive error at first heartbeat');
  await waitForCondition(() => socket.sent.length >= 1, 'first heartbeat submission');
  assert.equal(socket.sent.length, 1);
  assert.equal(controlHeader(socket.sent[0]).name, '$zlink.heartbeat.ping');

  previousErrors = receiveErrors;
  await clock.advance(1000);
  await waitForCondition(() => receiveErrors > previousErrors, 'receive error at second heartbeat');
  await waitForCondition(() => socket.sent.length >= 2, 'second heartbeat submission');
  assert.equal(socket.sent.length, 2);
  assert.deepEqual(
    socket.sent.map((sent) => controlHeader(sent).name),
    ['$zlink.heartbeat.ping', '$zlink.heartbeat.ping']
  );

  previousErrors = receiveErrors;
  await clock.advance(3000);
  await waitForCondition(() => receiveErrors > previousErrors, 'receive error at timeout boundary');
  await waitForCondition(() => socket.sent.length >= 3, 'timeout-boundary heartbeat submission');
  assert.ok(socket.sent.length >= 3);
  assert.ok(socket.sent.every((sent) => controlHeader(sent).name === '$zlink.heartbeat.ping'));
  assert.deepEqual(socket.disconnects, []);
  assert.equal(socket.recvCalls, receiveErrors);
});

test('STREAM reader receives packets while heartbeat submission is pending', async () => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const poller = idlePoller();
  poller.wait = () => socket.received.length > 0;
  let releasePing;
  let pingStarted;
  let dispatchReceived;
  let pingSettled = false;
  const pendingPing = new Promise((resolve) => { releasePing = resolve; });
  const pingStartedPromise = new Promise((resolve) => { pingStarted = resolve; });
  const received = new Promise((resolve) => { dispatchReceived = resolve; });
  const submit = socket.submit.bind(socket);
  socket.submit = (routingId, payload, timeoutMs) => {
    if (routingId === 'pending-heartbeat') {
      socket.sent.push({
        routingId,
        payload,
        bytes: Uint8Array.from(payload.toBytes()),
        timeoutMs
      });
      pingStarted();
      return pendingPing.then(() => { pingSettled = true; });
    }
    return submit(routingId, payload, timeoutMs);
  };
  const runtime = createStreamRuntime({
    socket,
    readablePoller: poller,
    livenessClock: clock,
    heartbeatIntervalMs: 1000,
    heartbeatTimeoutMs: 5000,
    sessionFactory(context) {
      return {
        context,
        onDispatch(header) {
          if (header.packetName === 'Received') dispatchReceived();
        }
      };
    }
  });
  try {
    runtime.start();
    runtime.markConnected('pending-heartbeat', 'tcp://local', 'tcp://pending');
    runtime.markConnected('receiving-session', 'tcp://local', 'tcp://receiving');
    await clock.flush();
    await clock.advance(1000);
    await withTimeout(pingStartedPromise, 1000, 'heartbeat submission start');

    socket.emitPacket('receiving-session', fakeHeader({ name: 'Received' }), fakeMessage(''));
    poller.wake();
    await withTimeout(received, 1000, 'packet dispatch during heartbeat submission');
    assert.equal(pingSettled, false);
    assert.deepEqual(socket.disconnects, []);
  } finally {
    releasePing();
    await runtime.dispose();
  }
});

for (const state of ['absent', 'pre-ready', 'closing']) {
  for (const name of ['$zlink.heartbeat.ping', '$zlink.actor.bound', '$zlink.actor.unbound', 'unknown.control']) {
    test(`issue4345 control ${name} with session ${state}`, async () => {
      const socket = new FakeStreamSocket();
      const clock = new FakeLivenessClock();
      const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
      let release;
      const held = new Promise(resolve => { release = resolve; });
      const created = [];
      const runtime = createStreamRuntime({
        socket, livenessClock: clock, applicationJobQueue: queue,
        sessionFactory(context) {
          created.push(context);
          const session = { context, async onDisconnected() { await held; } };
          return state === 'pre-ready' ? held.then(() => session) : session;
        }
      });
      try {
        runtime.start();
        if (state !== 'absent') {
          runtime.markConnected('state-control', 'tcp://local', 'tcp://remote');
          await clock.flush();
          if (state === 'closing') {
            runtime.markDisconnected('state-control');
            await clock.flush();
            assert.equal(runtime.findSession('state-control').isDisconnected, true);
          }
        }
        const existing = runtime.findSession('state-control');
        socket.emitPacket('state-control', fakeHeader({
          kind: connector.ZlinkStreamMessageKind.Control,
          codec: connector.ZlinkStreamCodec.Raw,
          flags: connector.ZlinkStreamHeaderFlags.None, name
        }), fakeMessage(''));
        await waitForCondition(() => socket.sent.length > 0, 'state-independent control dispatch');
        await waitForCondition(() => queue.snapshot().reservedSupplyPermits === 0n, 'control permit returned');
        assert.equal(created.length, state === 'absent' ? 0 : 1);
        assert.equal(runtime.findSession('state-control'), existing);
        if (name === '$zlink.heartbeat.ping') {
          assert.equal(controlHeader(socket.sent[0]).name, '$zlink.heartbeat.pong');
          assert.deepEqual(socket.disconnects, []);
        } else {
          assert.equal(decodeSessionClosing(socket.sent[0]).payload[1], streamProtocol.ZLinkStreamCloseReasonCode.ProtocolError);
          assert.deepEqual(socket.disconnects, ['state-control']);
        }
      } finally {
        release();
        await runtime.dispose();
      }
    });
  }
}

test('STREAM control returns its permit while the same session application turn awaits', async () => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  let entered;
  let release;
  let completed = false;
  const started = new Promise(resolve => { entered = resolve; });
  const held = new Promise(resolve => { release = resolve; });
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    applicationJobQueue: queue,
    sessionFactory(context) {
      return { context, async onDispatch() { entered(); await held; completed = true; } };
    }
  });
  try {
    runtime.start();
    runtime.markConnected('control-permit-held-turn', 'tcp://local', 'tcp://remote');
    await clock.flush();
    socket.emitPacket('control-permit-held-turn', fakeHeader({ name: 'Held' }), fakeMessage(''));
    await started;
    await waitForCondition(() => queue.snapshot().reservedSupplyPermits === 0n, 'handler entry returns permit');
    assert.equal(completed, false);
    socket.emitPacket('control-permit-held-turn', fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Control,
      codec: connector.ZlinkStreamCodec.Raw,
      flags: connector.ZlinkStreamHeaderFlags.None,
      name: '$zlink.heartbeat.ping'
    }), fakeMessage(''));
    await waitForCondition(() => socket.sent.some(sent => controlHeader(sent).name === '$zlink.heartbeat.pong'), 'control before handler completion');
    await waitForCondition(() => queue.snapshot().reservedSupplyPermits === 0n, 'control returns permit');
    assert.equal(completed, false);
    assert.equal(queue.snapshot().queuedApplicationJobs, 0n);
  } finally {
    release();
    await runtime.dispose();
  }
  assert.equal(completed, true);
});

test('stream heartbeat control bypasses a blocked application handler', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  let handlerStarted;
  let releaseHandler;
  const started = new Promise(resolve => { handlerStarted = resolve; });
  const release = new Promise(resolve => { releaseHandler = resolve; });
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    sessionFactory(context) {
      return {
        context,
        async onDispatch() {
          handlerStarted();
          await release;
        }
      };
    }
  });

  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('heartbeat-blocked-handler', 'tcp://local', 'tcp://remote');
  await clock.flush();
  await clock.advance(1000);
  assert.equal(controlHeader(socket.sent[0]).name, '$zlink.heartbeat.ping');

  socket.emitPacket('heartbeat-blocked-handler', fakeHeader({ name: 'SlowWork' }), fakeMessage(''));
  await started;
  socket.emitPacket('heartbeat-blocked-handler', fakeHeader({
    kind: connector.ZlinkStreamMessageKind.Control,
    codec: connector.ZlinkStreamCodec.Raw,
    flags: connector.ZlinkStreamHeaderFlags.None,
    name: '$zlink.heartbeat.pong'
  }), fakeMessage(''));
  await waitForReceive(socket);
  socket.emitPacket('heartbeat-blocked-handler', fakeHeader({
    kind: connector.ZlinkStreamMessageKind.Control,
    codec: connector.ZlinkStreamCodec.Raw,
    flags: connector.ZlinkStreamHeaderFlags.None,
    name: '$zlink.heartbeat.ping'
  }), fakeMessage(''));
  await waitForReceive(socket);
  assert.equal(controlHeader(socket.sent.at(-1)).name, '$zlink.heartbeat.pong');
  await clock.advance(4999);
  releaseHandler();
  await clock.flush();
  await waitForCondition(
    () => controlHeader(socket.sent.at(-1)).name === '$zlink.heartbeat.ping',
    'heartbeat scheduling after blocked application'
  );

  assert.deepEqual(socket.disconnects, []);
  assert.equal(controlHeader(socket.sent.at(-1)).name, '$zlink.heartbeat.ping');
  await clock.advance(1);
  assert.equal(decodeSessionClosing(socket.sent.at(-1)).payload[1], streamProtocol.ZLinkStreamCloseReasonCode.HeartbeatTimeout);
  assert.deepEqual(socket.disconnects, ['heartbeat-blocked-handler']);
  await runtime.dispose();
});

test('stream session runtime closes without a first inbound frame at the heartbeat deadline', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    sessionFactory(context) { return { context }; }
  });

  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('heartbeat-timeout-session', 'tcp://local', 'tcp://remote');
  await clock.flush();
  await clock.advance(4999);
  assert.deepEqual(socket.disconnects, []);
  await clock.advance(1);

  const closing = decodeSessionClosing(socket.sent.at(-1));
  assert.equal(closing.header.name, 'session-closing');
  assert.equal(closing.payload[1], streamProtocol.ZLinkStreamCloseReasonCode.HeartbeatTimeout);
  assert.deepEqual(socket.disconnects, ['heartbeat-timeout-session']);
  await runtime.dispose();
});

async function expiryReader(t, idleTimeoutMs = 0, onDisconnected) {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const poller = idlePoller();
  poller.wait = () => socket.received.length > 0;
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    heartbeatIntervalMs: 1000,
    heartbeatTimeoutMs: 5000,
    idleTimeoutMs,
    readablePoller: poller,
    sessionFactory(context) { return { context, onDisconnected, async onDispatch() {} }; }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('target', 'tcp://local', 'tcp://target');
  await clock.flush();
  await clock.advance(1);
  runtime.markConnected('busy', 'tcp://local', 'tcp://busy');
  await clock.flush();
  await clock.advance(4998);
  const target = runtime.findSession('target');
  const states = [];
  let frames = 0;
  const receive = socket.recvPacket.bind(socket);
  socket.recvPacket = (packet) => {
    states.push(target.isDisconnected);
    const received = receive(packet);
    if (received) frames++;
    return received;
  };
  function pong(peer) {
    socket.emitPacket(peer, fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Control,
      codec: connector.ZlinkStreamCodec.Raw,
      name: '$zlink.heartbeat.pong'
    }), fakeMessage(''));
  }
  function busy(count) {
    for (let i = 0; i < count; i++) pong('busy');
  }
  async function drain(advanceMs = 1) {
    const count = socket.received.length;
    const expected = frames + count;
    if (advanceMs > 0) await clock.advance(advanceMs);
    else poller.wake();
    for (let turn = 0; turn < count && frames < expected; turn++) {
      await clock.flush();
    }
    assert.equal(frames, expected);
    assert.equal(socket.received.length, 0);
    await clock.flush();
  }
  function reason() {
    const closing = socket.sent.find((sent) => controlHeader(sent).name === 'session-closing');
    return decodeSessionClosing(closing).payload[1];
  }
  return { runtime, socket, clock, poller, states, busy, pong, drain, reason };
}

test('STREAM reader sends scheduled heartbeat pings between batches', async (t) => {
  const { socket, clock, states, busy, pong, drain } = await expiryReader(t);
  socket.sent.length = 0;
  const receive = socket.recvPacket;
  const pings = () => socket.sent.filter((sent) =>
    sent.routingId === 'target' && controlHeader(sent).name === '$zlink.heartbeat.ping'
  );
  let sentAtBoundary;
  socket.recvPacket = (packet) => {
    if (states.length === 64) sentAtBoundary = pings().length;
    return receive(packet);
  };
  busy(65);
  pong('target');
  await drain();
  assert.equal(sentAtBoundary, 1);
  assert.deepEqual(socket.disconnects, []);
  await clock.advance(1000);
  assert.equal(pings().length, 2);
});

test('STREAM heartbeat at frame 66 renews the deadline across receive batches', async (t) => {
  const { socket, clock, busy, pong, drain } = await expiryReader(t);
  busy(65);
  pong('target');
  await drain();
  assert.deepEqual(socket.disconnects, []);
  await clock.advance(4999);
  assert.deepEqual(socket.disconnects, []);
  busy(1);
  await drain(0);
  await clock.advance(1);
  assert.deepEqual(socket.disconnects, ['target']);
});

test('STREAM heartbeat expiry is confirmed on frame 128 with two connections', async (t) => {
  const { socket, states, busy, drain, reason } = await expiryReader(t);
  busy(129);
  await drain();
  assert.equal(states[127], false);
  assert.equal(states[128], true);
  assert.deepEqual(socket.disconnects, ['target']);
  assert.equal(reason(), streamProtocol.ZLinkStreamCloseReasonCode.HeartbeatTimeout);
});

test('STREAM heartbeat expiry follows the reader clock across batches', async (t) => {
  const { socket, clock, states, busy, drain, reason } = await expiryReader(t);
  const receive = socket.recvPacket;
  socket.recvPacket = (packet) => {
    if (states.length === 1) clock.current = 5000;
    return receive(packet);
  };
  busy(130);
  await drain(0);
  assert.equal(states[128], false);
  assert.equal(states[129], true);
  assert.deepEqual(socket.disconnects, ['target']);
  assert.equal(reason(), streamProtocol.ZLinkStreamCloseReasonCode.HeartbeatTimeout);
});

test('STREAM heartbeat expiry uses the connection count at the deadline', async (t) => {
  const { runtime, socket, clock, states, busy, drain, reason } = await expiryReader(t);
  clock.current = 5000;
  runtime.markConnected('third', 'tcp://local', 'tcp://third');
  await clock.flush();
  busy(129);
  await drain(0);
  assert.equal(states[127], false);
  assert.equal(states[128], true);
  assert.deepEqual(socket.disconnects, ['target']);
  assert.equal(reason(), streamProtocol.ZLinkStreamCloseReasonCode.HeartbeatTimeout);
});

test('STREAM heartbeat expiry counts active connections during cleanup', async (t) => {
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  const reader = await expiryReader(t, 0, () => held);
  const { runtime, socket, clock, states, busy, drain, reason } = reader;
  try {
    runtime.markConnected('third', 'tcp://local', 'tcp://third');
    await clock.flush();
    runtime.markDisconnected('third');
    await clock.flush();
    assert.equal(runtime.findSession('third').isDisconnected, true);
    busy(129);
    await drain();
    assert.equal(states[127], false);
    assert.equal(states[128], true);
    assert.deepEqual(socket.disconnects, ['target']);
    assert.equal(reason(), streamProtocol.ZLinkStreamCloseReasonCode.HeartbeatTimeout);
  } finally {
    release();
  }
});

test('STREAM empty receive confirms only deadlines reached before the attempt', async (t) => {
  const { socket, clock, poller, states, busy, reason } = await expiryReader(t);
  const receive = socket.recvPacket;
  const wait = poller.wait;
  poller.wait = () => true;
  socket.recvPacket = (packet) => {
    poller.wait = wait;
    socket.recvPacket = receive;
    clock.current = 5000;
    return receive(packet);
  };
  poller.wake();
  await clock.flush();
  assert.deepEqual(states, [false]);
  assert.deepEqual(socket.disconnects, []);
  busy(1);
  await clock.advance(0);
  assert.deepEqual(states, [false, false, false]);
  assert.deepEqual(socket.disconnects, ['target']);
  assert.equal(reason(), streamProtocol.ZLinkStreamCloseReasonCode.HeartbeatTimeout);
});

test('STREAM empty receive defers newly expired sessions to the next receive', async (t) => {
  const { runtime, socket, clock, poller, drain } = await expiryReader(t);
  const receive = socket.recvPacket;
  let firstEmpty = true;
  poller.wait = () => true;
  socket.recvPacket = (packet) => {
    if (firstEmpty) {
      firstEmpty = false;
      const received = receive(packet);
      clock.current = 5002;
      socket.emitPacket('busy', fakeHeader({
        kind: connector.ZlinkStreamMessageKind.Control,
        codec: connector.ZlinkStreamCodec.Raw,
        name: '$zlink.heartbeat.ping'
      }), fakeMessage(''));
      return received;
    }
    return receive(packet);
  };
  clock.current = 5000;
  poller.wake();
  await clock.flush();
  assert.deepEqual(socket.disconnects, ['target']);
  assert.equal(runtime.findSession('busy').isDisconnected, false);
  await drain(0);
  assert.equal(runtime.findSession('busy').isDisconnected, false);
  assert.deepEqual(socket.disconnects, ['target']);
});

test('STREAM heartbeat preserves the pending application idle deadline', async (t) => {
  const { socket, busy, pong, drain, reason } = await expiryReader(t, 5000);
  busy(65);
  pong('target');
  await drain();
  assert.deepEqual(socket.disconnects, ['target']);
  assert.equal(reason(), streamProtocol.ZLinkStreamCloseReasonCode.IdleTimeout);
});

for (const complete of [true, false]) {
  test(`STREAM reader expiry with a ${complete ? 'complete' : 'partial'} ping`, async (t) => {
    const socket = new FakeStreamSocket();
    const clock = new FakeLivenessClock();
    const runtime = createStreamRuntime({
      socket,
      livenessClock: clock,
      heartbeatIntervalMs: 1000,
      heartbeatTimeoutMs: 5000,
      readablePoller: {
        ...idlePoller(),
        wait() { return socket.received.length > 0; }
      },
      sessionFactory(context) { return { context }; }
    });
    t.after(() => runtime.dispose());
    runtime.start();
    runtime.markConnected('peer', 'tcp://local', 'tcp://remote');
    await clock.flush();
    await clock.advance(4999);

    const header = fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Control,
      codec: connector.ZlinkStreamCodec.Raw,
      name: '$zlink.heartbeat.ping'
    });
    const frame = rawStreamFrame(header.data(), []);
    header.close();
    // Leave the reader parked until the deadline timer runs.
    socket.emitRaw('peer', [complete ? frame : frame.subarray(0, -1)]);
    assert.equal(socket.received.length, complete ? 1 : 0);
    await clock.advance(1);

    const names = socket.sent.map((sent) => controlHeader(sent).name);
    t.diagnostic(JSON.stringify({
      names,
      closeReason: names.includes('session-closing')
        ? decodeSessionClosing(socket.sent.at(-1)).payload[1]
        : undefined
    }));
    if (complete) {
      assert.deepEqual(socket.disconnects, []);
      assert.ok(names.includes('$zlink.heartbeat.pong'));
    } else {
      assert.deepEqual(socket.disconnects, ['peer']);
      assert.equal(decodeSessionClosing(socket.sent.at(-1)).payload[1],
        streamProtocol.ZLinkStreamCloseReasonCode.HeartbeatTimeout);
    }
  });
}

for (const inboundKind of ['data', 'pong']) {
  test(`stream heartbeat stays connected with inbound ${inboundKind} before each timeout`, async (t) => {
    const socket = new FakeStreamSocket();
    const clock = new FakeLivenessClock();
    const runtime = createStreamRuntime({
      socket,
      livenessClock: clock,
      sessionFactory(context) { return { context, async onDispatch() {} }; }
    });
    t.after(() => runtime.dispose());
    runtime.start();
    runtime.markConnected('active-heartbeat-session', 'tcp://local', 'tcp://remote');
    await clock.flush();
    for (let frame = 0; frame < 3; frame += 1) {
      await clock.advance(4999);
      socket.emitPacket('active-heartbeat-session', fakeHeader(
        inboundKind === 'data'
          ? { name: 'Work' }
          : {
            kind: connector.ZlinkStreamMessageKind.Control,
            codec: connector.ZlinkStreamCodec.Raw,
            flags: connector.ZlinkStreamHeaderFlags.None,
            name: '$zlink.heartbeat.pong'
          }
      ), fakeMessage(''));
      await clock.flush();
      assert.deepEqual(socket.disconnects, []);
    }
    await clock.advance(4999);
    assert.deepEqual(socket.disconnects, []);
    await clock.advance(1);
    assert.equal(decodeSessionClosing(socket.sent.at(-1)).payload[1], streamProtocol.ZLinkStreamCloseReasonCode.HeartbeatTimeout);
    assert.deepEqual(socket.disconnects, ['active-heartbeat-session']);
    await runtime.dispose();
  });
}

test('stream session replies to ping while active heartbeat checks are stopped', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    sessionFactory(context) { return { context }; }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('passive-heartbeat-session', 'tcp://local', 'tcp://remote');
  await clock.flush();
  for (const timer of clock.timers.keys()) clock.clearTimer(timer);
  await clock.advance(6000);
  assert.equal(socket.sent.length, 0);
  socket.emitPacket('passive-heartbeat-session', fakeHeader({
    kind: connector.ZlinkStreamMessageKind.Control,
    codec: connector.ZlinkStreamCodec.Raw,
    flags: connector.ZlinkStreamHeaderFlags.None,
    name: '$zlink.heartbeat.ping'
  }), fakeMessage(''));
  await clock.flush();
  assert.equal(clock.timers.size, 0);
  await clock.advance(6000);
  assert.deepEqual(socket.sent.map((sent) => controlHeader(sent).name), ['$zlink.heartbeat.pong']);
  assert.deepEqual(socket.disconnects, []);
  await runtime.dispose();
});

for (const wallJumpMs of [60_000, -60_000]) {
  test(`default STREAM liveness clock ignores a ${wallJumpMs} ms wall-clock jump`, async (t) => {
    let elapsedMs = 0;
    t.mock.method(performance, 'now', () => elapsedMs);
    const wallNow = Date.now();
    const timers = new Map();
    t.mock.method(globalThis, 'setTimeout', (callback, delayMs) => {
      const timer = { unref() {} };
      timers.set(timer, { callback, delayMs });
      return timer;
    });
    t.mock.method(globalThis, 'clearTimeout', timer => timers.delete(timer));
    const tick = async () => {
      assert.equal(timers.size, 1);
      const [timer, scheduled] = [...timers][0];
      timers.delete(timer);
      scheduled.callback();
      await new Promise(resolve => setImmediate(resolve));
    };
    const socket = new FakeStreamSocket();
    const runtime = createStreamRuntime({
      socket,
      sessionFactory(context) { return { context }; }
    });
    t.after(() => runtime.dispose());
    runtime.start();
    runtime.markConnected('monotonic-heartbeat', 'tcp://local', 'tcp://remote');
    await new Promise(resolve => setImmediate(resolve));
    elapsedMs = 1000;
    await tick();
    assert.equal(controlHeader(socket.sent.at(-1)).name, '$zlink.heartbeat.ping');

    t.mock.method(Date, 'now', () => wallNow + wallJumpMs);
    elapsedMs = 4999;
    await tick();
    assert.deepEqual(socket.disconnects, []);
    elapsedMs = 5000;
    await tick();
    assert.equal(decodeSessionClosing(socket.sent.at(-1)).payload[1], streamProtocol.ZLinkStreamCloseReasonCode.HeartbeatTimeout);
    assert.deepEqual(socket.disconnects, ['monotonic-heartbeat']);
  });
}

test('configured heartbeat interval and timeout control session liveness', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const runtime = createStreamRuntime({
    socket, livenessClock: clock, heartbeatIntervalMs: 2500, heartbeatTimeoutMs: 6500,
    sessionFactory(context) { return { context }; }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('configured-heartbeat', 'tcp://local', 'tcp://remote');
  await clock.flush();
  await clock.advance(2499);
  assert.equal(socket.sent.length, 0);
  await clock.advance(1);
  assert.equal(controlHeader(socket.sent[0]).name, '$zlink.heartbeat.ping');
  await clock.advance(3999);
  assert.deepEqual(socket.disconnects, []);
  await clock.advance(1);
  assert.equal(decodeSessionClosing(socket.sent.at(-1)).payload[1], streamProtocol.ZLinkStreamCloseReasonCode.HeartbeatTimeout);
  assert.deepEqual(socket.disconnects, ['configured-heartbeat']);
});

test('staggered STREAM heartbeats keep their phase when a timer runs late', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const runtime = createStreamRuntime({
    socket, livenessClock: clock, heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 5000,
    sessionFactory(context) { return { context }; }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('early', 'tcp://local', 'tcp://remote');
  await clock.advance(100);
  await clock.advance(300);
  runtime.markConnected('late', 'tcp://local', 'tcp://remote');
  await clock.flush();

  await clock.advance(599);
  assert.equal(socket.sent.length, 0);
  await clock.advance(1);
  assert.deepEqual(socket.sent.map((frame) => frame.routingId), ['early']);
  await clock.advance(400);
  assert.deepEqual(socket.sent.map((frame) => frame.routingId), ['early', 'late']);

  const delayed = [...clock.timers.entries()].find(([, timer]) => timer.due === 2000);
  assert.ok(delayed);
  const [id, timer] = delayed;
  clock.timers.delete(id);
  clock.current = 3250;
  timer.callback();
  await clock.flush();
  const earlyPings = () => socket.sent.filter((frame) => frame.routingId === 'early').length;
  assert.equal(earlyPings(), 2);
  await clock.advance(749);
  assert.equal(earlyPings(), 2);
  await clock.advance(1);
  assert.equal(earlyPings(), 3);
});

test('heartbeat timeout takes precedence when STREAM idle and inbound deadlines coincide', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const runtime = createStreamRuntime({
    socket, livenessClock: clock, heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 5000,
    idleTimeoutMs: 5000, sessionFactory(context) { return { context }; }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('silent', 'tcp://local', 'tcp://remote');
  await clock.flush();
  await clock.advance(4999);
  assert.deepEqual(socket.disconnects, []);
  await clock.advance(1);
  assert.equal(decodeSessionClosing(socket.sent.at(-1)).payload[1],
    streamProtocol.ZLinkStreamCloseReasonCode.HeartbeatTimeout);
  assert.deepEqual(socket.disconnects, ['silent']);
});

test('configured idle deadline shorter than heartbeat interval closes at that deadline', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const runtime = createStreamRuntime({
    socket, livenessClock: clock, idleTimeoutMs: 250,
    sessionFactory(context) { return { context }; }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('short-idle', 'tcp://local', 'tcp://remote');
  await clock.flush();
  await clock.advance(249);
  assert.deepEqual(socket.disconnects, []);
  await clock.advance(1);
  assert.equal(decodeSessionClosing(socket.sent.at(-1)).payload[1], streamProtocol.ZLinkStreamCloseReasonCode.IdleTimeout);
  assert.deepEqual(socket.disconnects, ['short-idle']);
});

test('default idle is disabled beyond 30 seconds with heartbeat traffic', async (t) => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    sessionFactory(context) { return { context }; }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('default-idle-session', 'tcp://local', 'tcp://remote');
  await clock.flush();
  for (let second = 1; second <= 35; second += 1) {
    socket.emitPacket('default-idle-session', fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Control,
      codec: connector.ZlinkStreamCodec.Raw,
      flags: connector.ZlinkStreamHeaderFlags.None,
      name: '$zlink.heartbeat.pong'
    }), fakeMessage(''));
    await waitForReceive(socket);
    await clock.advance(1000);
    assert.deepEqual(socket.disconnects, []);
  }
});

test('stream session runtime closes application-idle sessions with idle_timeout', async () => {
  const socket = new FakeStreamSocket();
  const clock = new FakeLivenessClock();
  const runtime = createStreamRuntime({
    socket,
    livenessClock: clock,
    idleTimeoutMs: 30_000,
    sessionFactory(context) { return { context }; }
  });

  runtime.start();
  runtime.markConnected('idle-timeout-session', 'tcp://local', 'tcp://remote');
  await clock.flush();
  for (let second = 0; second < 29; second += 1) {
    await clock.advance(1000);
    socket.emitPacket('idle-timeout-session', fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Control,
      codec: connector.ZlinkStreamCodec.Raw,
      flags: connector.ZlinkStreamHeaderFlags.None,
      name: '$zlink.heartbeat.pong'
    }), fakeMessage(''));
    await clock.flush();
    await waitForReceive(socket);
  }
  await clock.advance(1000);

  const closing = decodeSessionClosing(socket.sent.at(-1));
  assert.equal(closing.payload[1], 2);
  assert.deepEqual(socket.disconnects, ['idle-timeout-session']);
  await runtime.dispose();
});

test('stream session node runtime completes accepted packets before disconnect', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let releaseFirst;
  const firstCanFinish = new Promise((resolve) => {
    releaseFirst = resolve;
  });
  let firstStarted;
  const firstStartedPromise = new Promise((resolve) => {
    firstStarted = resolve;
  });
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onDispatch(header, payload) {
          events.push(['dispatch:start', header.packetName, payload.decode()]);
          if (header.packetName === 'First') {
            firstStarted();
            await firstCanFinish;
          }
          events.push(['dispatch:end', header.packetName]);
        },
        async onDisconnected(ctx) {
          events.push(['disconnected', ctx.sessionId]);
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-serial', 'tcp://local', 'tcp://remote');
  socket.emitPacket('session-serial', fakeHeader({ name: 'First' }), fakeJsonMessage('one'));
  await firstStartedPromise;
  socket.emitPacket('session-serial', fakeHeader({ name: 'Second' }), fakeJsonMessage('two'));
  await waitForReceive(socket);
  runtime.markDisconnected('session-serial');
  assert.deepEqual(events, [['dispatch:start', 'First', 'one']]);

  releaseFirst();
  await runtime.dispose();

  assert.deepEqual(events, [
    ['dispatch:start', 'First', 'one'],
    ['dispatch:end', 'First'],
    ['dispatch:start', 'Second', 'two'],
    ['dispatch:end', 'Second'],
    ['disconnected', 'session-serial']
  ]);
});

test('stream session node runtime ignores unmatched monitor disconnect when multiple sessions exist', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let monitorHandler;
  const runtime = createStreamRuntime({
    socket,
    monitor: {
      onEvent(handler) {
        monitorHandler = handler;
      }
    },
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onConnected(ctx) {
          events.push(['connected', ctx.sessionId]);
        },
        async onDisconnected(ctx) {
          events.push(['disconnected', ctx.sessionId]);
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-stale-a', 'tcp://local-a', 'tcp://remote-a');
  runtime.markConnected('session-stale-b', 'tcp://local-b', 'tcp://remote-b');
  await new Promise((resolve) => setImmediate(resolve));

  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0,
    localAddr: undefined,
    remoteAddr: undefined,
    routingId: undefined
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, [
    ['connected', 'session-stale-a'],
    ['connected', 'session-stale-b']
  ]);
  await runtime.dispose();
});

test('public disconnect reason enum preserves Core numeric values', () => {
  const { ZLinkDisconnectReason } = require('../../packages/framework/dist');
  assert.deepEqual([
    ZLinkDisconnectReason.Unknown, ZLinkDisconnectReason.HandshakeFailed,
    ZLinkDisconnectReason.TransportError, ZLinkDisconnectReason.ContextTerminated
  ], [0, 3, 4, 5]);
});

for (const reason of [0, 3, 4, 5]) {
  for (const addressing of ['routingId', 'endpoint', 'deferred', 'readyQueue']) {
    test(`DISCONNECTED preserves reason ${reason} (addressing=${addressing}) once before close`, async (t) => {
      const callbacks = [];
      const counts = [];
      let monitorHandler;
      const socket = new FakeStreamSocket();
      const runtime = createStreamRuntime({
        socket,
        monitor: { onEvent(handler) { monitorHandler = handler; } },
        metrics: {
          change() {},
          count(name, value, labels) { counts.push({ name, value, labels }); }
        },
        sessionFactory(context) {
          return {
            context,
            async onError(ctx, error) { callbacks.push(error); },
            async onDisconnected() { callbacks.push('disconnected'); }
          };
        }
      });
      t.after(() => runtime.dispose());
      runtime.start();
      // A failed handshake has no session to notify.
      const event = {
        nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
        value: BigInt(reason),
        routingId: addressing === 'routingId' ? 'reason-session' : undefined,
        localAddr: addressing === 'endpoint' ? 'tcp://local-reason' : undefined,
        remoteAddr: addressing === 'endpoint' ? 'tcp://remote-reason' : undefined
      };
      monitorHandler({ ...event, routingId: 'handshake' });
      await new Promise(resolve => setImmediate(resolve));
      assert.deepEqual(callbacks, []);
      if (addressing === 'readyQueue') {
        monitorHandler({
          nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
          readyEdge: true, value: 1n, routingId: 'reason-session',
          localAddr: 'tcp://local-reason', remoteAddr: 'tcp://remote-reason'
        });
        socket.emitPacket('reason-session', fakeHeader({ name: 'Ready' }), fakeJsonMessage('ready'));
        await waitForCondition(() => runtime.findSession('reason-session')?.stream.localAddr === 'tcp://local-reason', 'ready metadata');
      } else {
        runtime.markConnected('reason-session',
          'tcp://local-reason',
          addressing === 'endpoint' ? 'tcp://remote-reason' : undefined);
      }
      await new Promise(resolve => setImmediate(resolve));
      monitorHandler(event);
      monitorHandler(event);
      await new Promise(resolve => setImmediate(resolve));
      await new Promise(resolve => setImmediate(resolve));
      assert.equal(callbacks.length, 2);
      assert.equal(callbacks[0].error, 'transportError');
      assert.equal(Object.hasOwn(callbacks[0], 'disconnectReason'), true);
      assert.equal(callbacks[0].disconnectReason, reason);
      assert.equal(callbacks[1], 'disconnected');
      assert.deepEqual(counts.filter(x => x.name === 'zlink.stream.connections.closed'), [{
        name: 'zlink.stream.connections.closed', value: 1,
        labels: { transport: 'tcp', close_reason: 'transport_error' }
      }]);
    });
  }
}

for (const rawReason of [6, 999, (1n << 32n) + 3n]) {
  for (const addressing of ['routingId', 'endpoint', 'deferred', 'readyQueue']) {
    test(`DISCONNECTED maps unknown reason ${rawReason} to Unknown (addressing=${addressing}) once before close`, async (t) => {
      const { ZLinkDisconnectReason } = require('../../packages/framework/dist');
      const callbacks = [];
      const counts = [];
      let monitorHandler;
      const socket = new FakeStreamSocket();
      const runtime = createStreamRuntime({
        socket,
        monitor: { onEvent(handler) { monitorHandler = handler; } },
        metrics: {
          change() {},
          count(name, value, labels) { counts.push({ name, value, labels }); }
        },
        sessionFactory(context) {
          return {
            context,
            async onError(ctx, error) { callbacks.push(error); },
            async onDisconnected() { callbacks.push('disconnected'); }
          };
        }
      });
      t.after(() => runtime.dispose());
      runtime.start();
      const event = {
        nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
        value: BigInt(rawReason),
        routingId: addressing === 'routingId' ? 'reason-session' : undefined,
        localAddr: addressing === 'endpoint' ? 'tcp://local-reason' : undefined,
        remoteAddr: addressing === 'endpoint' ? 'tcp://remote-reason' : undefined
      };
      if (addressing === 'readyQueue') {
        monitorHandler({
          nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
          readyEdge: true, value: 1n, routingId: 'reason-session',
          localAddr: 'tcp://local-reason', remoteAddr: 'tcp://remote-reason'
        });
        socket.emitPacket('reason-session', fakeHeader({ name: 'Ready' }), fakeJsonMessage('ready'));
        await waitForCondition(() => runtime.findSession('reason-session')?.stream.localAddr === 'tcp://local-reason', 'ready metadata');
      } else {
        runtime.markConnected('reason-session',
          'tcp://local-reason',
          addressing === 'endpoint' ? 'tcp://remote-reason' : undefined);
      }
      await new Promise(resolve => setImmediate(resolve));
      monitorHandler(event);
      monitorHandler(event);
      await new Promise(resolve => setImmediate(resolve));
      await new Promise(resolve => setImmediate(resolve));
      assert.equal(callbacks.length, 2);
      assert.equal(callbacks[0].error, 'transportError');
      assert.equal(Object.hasOwn(callbacks[0], 'disconnectReason'), true);
      assert.equal(callbacks[0].disconnectReason, ZLinkDisconnectReason.Unknown);
      assert.equal(callbacks[1], 'disconnected');
      assert.equal(runtime.findSession('reason-session'), undefined);
      assert.deepEqual(counts.filter(x => x.name === 'zlink.stream.connections.closed'), [{
        name: 'zlink.stream.connections.closed', value: 1,
        labels: { transport: 'tcp', close_reason: 'transport_error' }
      }]);
    });
  }
}

test('ConnectionReady without a local endpoint closes the unresolved session without dispatch', async (t) => {
  const socket = new FakeStreamSocket();
  const errors = [];
  const events = [];
  let monitorHandler;
  const runtime = createStreamRuntime({
    socket,
    monitor: { onEvent(handler) { monitorHandler = handler; } },
    onError(error) { errors.push(error); },
    sessionFactory(context) {
      return {
        context,
        async onConnected() { events.push('connected'); },
        async onDispatch() { events.push('dispatch'); },
        async onDisconnected() { events.push('disconnected'); }
      };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  socket.emitPacket('missing-local', fakeHeader({ name: 'Ready' }), fakeJsonMessage('ready'));
  await waitForReceive(socket);
  assert.equal(runtime.findSession('missing-local'), undefined);
  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
    readyEdge: true,
    value: 1n,
    routingId: 'missing-local',
    remoteAddr: 'tcp://remote'
  });
  await waitForCondition(() => runtime.findSession('missing-local') === undefined, 'unresolved session closed');
  assert.match(errors[0]?.message, /local endpoint 'undefined'/);
  assert.deepEqual(events, ['disconnected']);
  assert.deepEqual(socket.disconnects, ['missing-local']);
});

test('non-DISCONNECTED transport error has no disconnectReason property', async (t) => {
  const errors = [];
  const runtime = createStreamRuntime({
    socket: new FakeStreamSocket(),
    sessionFactory(context) {
      return { context, async onError(ctx, error) { errors.push(error); } };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('ordinary-error', 'tcp://local', 'tcp://remote');
  await new Promise(resolve => setImmediate(resolve));
  runtime.markDisconnected('ordinary-error', new Error('ordinary transport failure'));
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(errors.length, 1);
  assert.equal(Object.hasOwn(errors[0], 'disconnectReason'), false);
  assert.equal(errors[0].disconnectReason, undefined);
});

test('stream session node runtime uses monitor routing id to disconnect exactly one of multiple sessions', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let monitorHandler;
  const runtime = createStreamRuntime({
    socket,
    monitor: { onEvent(handler) { monitorHandler = handler; } },
    sessionFactory(context) {
      return {
        context,
        async onConnected(ctx) { events.push(['connected', ctx.sessionId]); },
        async onDisconnected(ctx) { events.push(['disconnected', ctx.sessionId]); }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-a', 'tcp://local', 'tcp://remote-a');
  runtime.markConnected('session-b', 'tcp://local', 'tcp://remote-b');
  await new Promise((resolve) => setImmediate(resolve));
  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0,
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://remote-a',
    routingId: 'session-a'
  });
  await new Promise((resolve) => setImmediate(resolve));

  assert.deepEqual(events, [
    ['connected', 'session-a'],
    ['connected', 'session-b'],
    ['disconnected', 'session-a']
  ]);
  assert.equal(runtime.findSession('session-b').isDisconnected, false);
  await runtime.dispose();
});

test('stream session node runtime maps a unique endpoint when a disconnect lacks routing id', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let monitorHandler;
  const runtime = createStreamRuntime({
    socket,
    monitor: { onEvent(handler) { monitorHandler = handler; } },
    sessionFactory(context) {
      return {
        context,
        async onDisconnected(ctx) { events.push(['disconnected', ctx.sessionId]); }
      };
    }
  });

  runtime.start();
  runtime.markConnected('old-session', 'tcp://local', 'tcp://old');
  runtime.markConnected('fresh-session', 'tcp://local', 'tcp://fresh');
  await new Promise((resolve) => setImmediate(resolve));
  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0,
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://fresh',
    routingId: undefined
  });
  await new Promise((resolve) => setImmediate(resolve));

  assert.deepEqual(events, [['disconnected', 'fresh-session']]);
  await runtime.dispose();
});

test('stream session node runtime maps endpointless monitor disconnect to a single session', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let monitorHandler;
  const runtime = createStreamRuntime({
    socket,
    monitor: {
      onEvent(handler) {
        monitorHandler = handler;
      }
    },
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onConnected(ctx) {
          events.push(['connected', ctx.sessionId]);
        },
        async onDisconnected(ctx) {
          events.push(['disconnected', ctx.sessionId]);
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-live', 'tcp://local-live', 'tcp://remote-live');
  await new Promise((resolve) => setImmediate(resolve));

  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0,
    localAddr: undefined,
    remoteAddr: undefined,
    routingId: undefined
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, [
    ['connected', 'session-live'],
    ['disconnected', 'session-live']
  ]);
  await runtime.dispose();
});

// Spec server 04-session §2/§7: a session exists once the handshake succeeds,
// and its connect/disconnect callbacks are the base surface. A peer that
// connects and never sends - a push-only console - must still be admitted and
// released, so the socket monitor has to be drained while the data socket stays
// idle. The poller here never reports readable, which is what a real stream
// node sees between packets.
test('stream session node runtime observes connect and disconnect while the data socket stays idle', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  const queued = [];
  let monitorHandler;
  const runtime = createStreamRuntime({
    socket,
    readablePoller: idlePoller(),
    monitor: {
      onEvent(handler) { monitorHandler = handler; },
      drain() {
        let count = 0;
        while (queued.length > 0) {
          monitorHandler(queued.shift());
          count += 1;
        }
        return count;
      }
    },
    sessionFactory(context) {
      return {
        context,
        async onConnected(ctx) { events.push(['connected', ctx.sessionId]); },
        async onDisconnected(ctx) { events.push(['disconnected', ctx.sessionId]); }
      };
    }
  });

  runtime.start();
  // Negative control: with nothing queued the runtime must report nothing. A
  // drain loop that invented sessions would make the assertions below vacuous.
  await new Promise((resolve) => setTimeout(resolve, 120));
  assert.deepEqual(events, []);

  queued.push({
    nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
    readyEdge: true,
    value: 0,
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://remote-idle',
    routingId: 'session-idle'
  });
  await waitForCondition(() => events.length === 1, 'idle connect observed', 2000);
  assert.deepEqual(events, [['connected', 'session-idle']]);

  queued.push({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0,
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://remote-idle',
    routingId: 'session-idle'
  });
  await waitForCondition(() => events.length === 2, 'idle disconnect observed', 2000);
  assert.deepEqual(events, [
    ['connected', 'session-idle'],
    ['disconnected', 'session-idle']
  ]);
  await runtime.dispose();
});

test('stream session node runtime checks monitor identity', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let monitorHandler;
  const runtime = createStreamRuntime({
    socket,
    monitor: { onEvent(handler) { monitorHandler = handler; } },
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onDispatch(header) { events.push(['dispatch', context.sessionId, header.packetName]); },
        async onDisconnected(ctx) { events.push(['disconnected', ctx.sessionId]); }
      };
    }
  });

  runtime.start();
  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
    readyEdge: true,
    value: 0,
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://old',
    routingId: 'session-old'
  });
  socket.emitPacket('session-old', fakeHeader({ name: 'Old' }), fakeMessage('old'));
  await waitForReceive(socket);
  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0,
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://old',
    routingId: 'session-old'
  });
  await new Promise((resolve) => setImmediate(resolve));

  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
    readyEdge: true,
    value: 0,
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://fresh',
    routingId: 'session-fresh'
  });
  socket.emitPacket('session-fresh', fakeHeader({ name: 'Fresh' }), fakeMessage('fresh'));
  await waitForReceive(socket);
  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0,
    localAddr: undefined,
    remoteAddr: undefined,
    routingId: 'session-old'
  });
  await new Promise((resolve) => setImmediate(resolve));

  assert.deepEqual(events, [
    ['dispatch', 'session-old', 'Old'],
    ['disconnected', 'session-old'],
    ['dispatch', 'session-fresh', 'Fresh']
  ]);
  assert.equal(runtime.findSession('session-fresh').isDisconnected, false);
  await runtime.dispose();
});

test('stream session node runtime cancels endpointless disconnect when connection-ready follows immediately', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let monitorHandler;
  const runtime = createStreamRuntime({
    socket,
    monitor: {
      onEvent(handler) {
        monitorHandler = handler;
      }
    },
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onConnected(ctx) {
          events.push(['connected', ctx.sessionId]);
        },
        async onDisconnected(ctx) {
          events.push(['disconnected', ctx.sessionId]);
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-live', 'tcp://local', 'tcp://remote');
  await new Promise((resolve) => setImmediate(resolve));

  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0,
    localAddr: undefined,
    remoteAddr: undefined,
    routingId: undefined
  });
  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
    readyEdge: true,
    value: 0,
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://remote',
    routingId: 'session-live'
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, [
    ['connected', 'session-live']
  ]);
  await runtime.dispose();
});

test('stream session node runtime cancels endpointless disconnect when another packet arrives before it is applied', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let monitorHandler;
  const runtime = createStreamRuntime({
    socket,
    monitor: {
      onEvent(handler) {
        monitorHandler = handler;
      }
    },
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onConnected(ctx) {
          events.push(['connected', ctx.sessionId]);
        },
        async onDispatch(header, payload) {
          events.push(['dispatch', context.sessionId, header.packetName, payload.decode()]);
        },
        async onDisconnected(ctx) {
          events.push(['disconnected', ctx.sessionId]);
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-live', 'tcp://local', 'tcp://remote');
  await new Promise((resolve) => setImmediate(resolve));

  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0,
    localAddr: undefined,
    remoteAddr: undefined,
    routingId: undefined
  });
  socket.emitPacket('session-next', fakeHeader({ name: 'Ready' }), fakeJsonMessage('next'));
  await waitForReceive(socket);
  assert.deepEqual(events, [['connected', 'session-live']]);
  runtime.markConnected('session-next', 'tcp://local-next', 'tcp://remote-next');
  await waitForCondition(() => events.length === 3, 'next session ready and dispatched');
  assert.deepEqual(events, [
    ['connected', 'session-live'],
    ['connected', 'session-next'],
    ['dispatch', 'session-next', 'Ready', 'next']
  ]);
  await runtime.dispose();
});

test('stream session node runtime ignores monitor disconnect whose endpoint does not match the single session', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let monitorHandler;
  const runtime = createStreamRuntime({
    socket,
    monitor: {
      onEvent(handler) {
        monitorHandler = handler;
      }
    },
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onConnected(ctx) {
          events.push(['connected', ctx.sessionId]);
        },
        async onDisconnected(ctx) {
          events.push(['disconnected', ctx.sessionId]);
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-live', 'tcp://local-live', 'tcp://remote-live');
  await new Promise((resolve) => setImmediate(resolve));

  monitorHandler({
    nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected,
    value: 0,
    localAddr: 'tcp://local-stale',
    remoteAddr: 'tcp://remote-stale',
    routingId: undefined
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, [
    ['connected', 'session-live']
  ]);
  await runtime.dispose();
});

test('stream session node runtime does not invoke user callbacks inside transport callback', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onDispatch(header, payload) {
          events.push(['dispatch', header.packetName, payload.decode()]);
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-deferred', 'tcp://local', 'tcp://remote');
  socket.emitPacket('session-deferred', fakeHeader({ name: 'Deferred' }), fakeJsonMessage('body'));
  assert.deepEqual(events, []);
  await waitForReceive(socket);
  await waitForCondition(() => events.length === 1, 'deferred stream dispatch');

  await runtime.dispose();
  assert.deepEqual(events, [['dispatch', 'Deferred', 'body']]);
});

test('stream receive loop yields between bounded batches', async () => {
  const socket = new FakeStreamSocket();
  const totalFrames = 256;
  let dispatches = 0;
  for (let index = 0; index < totalFrames; index += 1) {
    socket.emitRaw('unlimited-peer', [
      rawStreamFrame(fakeHeader({ name: `Unlimited${index}` }).data(), Buffer.from('payload'))
    ]);
  }
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onDispatch() {
          dispatches += 1;
        }
      };
    }
  });

  let observerRan = false;
  const observer = new Promise((resolve) => {
    setImmediate(() => {
      observerRan = true;
      resolve();
    });
  });
  runtime.markConnected('unlimited-peer', 'tcp://local', 'tcp://remote');
  runtime.start();
  await observer;
  assert.equal(observerRan, true);
  assert.equal(socket.received.length > 0, true);

  await waitForCondition(() => dispatches === totalFrames, 'unlimited stream dispatch');
  await runtime.dispose();
});

test('stream session node runtime preserves multipart raw parts while assembling a frame', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onDispatch(header, payload) {
          events.push([header.packetName, payload.decode()]);
        }
      };
    }
  });

  runtime.start();
  const frame = rawStreamFrame(
    fakeHeader({ name: 'Multipart' }).data(),
    Buffer.from(JSON.stringify('multipart-payload'))
  );
  runtime.markConnected('multipart-peer', 'tcp://local', 'tcp://remote');
  socket.emitRaw('multipart-peer', [frame.subarray(0, 6), frame.subarray(6)]);
  await waitForReceive(socket);
  await waitForCondition(() => events.length === 1, 'multipart stream dispatch');

  assert.deepEqual(events, [['Multipart', 'multipart-payload']]);
  await runtime.dispose();
});

test('STREAM receive readiness cycles retain a bounded number of pending promises', async (t) => {
  const { createHook } = require('node:async_hooks');
  const waits = Array.from({ length: 34 }, () => {
    let enter;
    const entered = new Promise(resolve => { enter = resolve; });
    return { entered, enter };
  });
  let index = 0;
  let wake;
  const pending = new Set();
  const hook = createHook({
    init(id, type) { if (type === 'PROMISE') pending.add(id); },
    promiseResolve(id) { pending.delete(id); }
  });
  const runtime = createStreamRuntime({
    socket: new FakeStreamSocket(),
    readablePoller: {
      wait() { return false; },
      waitForReadable(signal) {
        return new Promise(resolve => {
          const done = () => {
            signal.removeEventListener('abort', done);
            resolve(false);
          };
          signal.addEventListener('abort', done, { once: true });
          wake = done;
          waits[index++].enter(done);
        });
      },
      wake() { wake?.(); },
      markDrained() {},
      dispose() {}
    }
  });
  t.after(async () => {
    hook.disable();
    await runtime.dispose();
  });
  hook.enable();
  runtime.start();
  let release = await waits[0].entered;
  const initialPending = pending.size;
  for (let cycle = 1; cycle < waits.length; cycle += 1) {
    release();
    release = await waits[cycle].entered;
  }
  assert.ok(pending.size <= initialPending,
    `pending promises grew from ${initialPending} to ${pending.size}`);
});

test('stream session node runtime checks Poller readiness before Framework recv', async () => {
  const socket = new FakeStreamSocket();
  const waits = [];
  let ready = false;
  let disposed = false;
  const runtime = createStreamRuntime({
    socket,
    readablePoller: {
      wait(timeoutMs) {
        waits.push(timeoutMs);
        return ready;
      },
      waitForReadable() {
        return new Promise((resolve) => setImmediate(() => resolve(true)));
      },
      markDrained() {
        ready = false;
      },
      wake() {},
      dispose() {
        disposed = true;
      }
    },
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onDispatch(header, payload) {
          assert.equal(header.packetName, 'PollerReady');
          assert.equal(payload.decode(), 'payload');
        }
      };
    }
  });

  runtime.start();
  await waitForCondition(() => waits.length > 0, 'stream Poller probe');
  assert.deepEqual([...new Set(waits)], [0]);
  assert.equal(socket.recvCalls, 0);

  ready = true;
  socket.emitRaw('poller-peer', [
    rawStreamFrame(
      fakeHeader({ name: 'PollerReady' }).data(),
      Buffer.from(JSON.stringify('payload'))
    )
  ]);
  await waitForCondition(() => socket.recvCalls > 0, 'Poller-gated stream recv');
  await runtime.dispose();

  assert.equal(disposed, true);
});

test('stream session node runtime isolates a malformed peer from another peer', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let malformedOwnerCloses = 0;
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      return {
        context,
        async onDispatch(header, payload) {
          events.push(['dispatch', context.sessionId, header.packetName, payload.decode()]);
        },
        async onDisconnected(ctx) {
          events.push(['disconnected', ctx.sessionId]);
        }
      };
    }
  });

  runtime.start();
  socket.emitTrackedRaw(
    'malformed-peer',
    [rawStreamFrame(Buffer.from([0xff]), Buffer.alloc(0))],
    () => { malformedOwnerCloses += 1; }
  );
  await waitForReceive(socket);
  runtime.markConnected('healthy-peer', 'tcp://local', 'tcp://remote');
  socket.emitRaw('healthy-peer', [
    rawStreamFrame(
      fakeHeader({ name: 'Healthy' }).data(),
      Buffer.from(JSON.stringify('ok'))
    )
  ]);
  await waitForReceive(socket);
  await waitForCondition(() => events.some((event) => event[0] === 'dispatch'), 'healthy stream dispatch');

  assert.deepEqual(socket.disconnects, ['malformed-peer']);
  assert.deepEqual(events, [
    ['dispatch', 'healthy-peer', 'Healthy', 'ok']
  ]);
  assert.equal(malformedOwnerCloses, 1);
  await runtime.dispose();
});

test('stream receive loop survives a recv error and a peer session factory error', async () => {
  const socket = new FakeStreamSocket();
  const errors = [];
  const events = [];
  let failNextRecv = true;
  const recvPacket = socket.recvPacket.bind(socket);
  socket.recvPacket = (packet) => {
    if (failNextRecv) {
      failNextRecv = false;
      throw new Error('transient recv failure');
    }
    return recvPacket(packet);
  };
  const runtime = createStreamRuntime({
    socket,
    onError(error) {
      errors.push(error.message);
    },
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      if (context.sessionId === 'factory-error-peer') {
        throw new Error('session factory failure');
      }
      return {
        context,
        async onDispatch(header, payload) {
          events.push([header.packetName, payload.decode()]);
        },
        async onDisconnected() {}
      };
    }
  });

  runtime.start();
  await waitForCondition(() => errors.includes('transient recv failure'), 'recv error report');
  socket.emitRaw('factory-error-peer', [
    rawStreamFrame(fakeHeader({ name: 'Rejected' }).data(), Buffer.from('bad'))
  ]);
  await waitForReceive(socket);
  runtime.markConnected('factory-error-peer', 'tcp://local', 'tcp://remote');
  await waitForCondition(() => socket.disconnects.includes('factory-error-peer'), 'factory error isolation');
  runtime.markConnected('healthy-after-error-peer', 'tcp://local', 'tcp://remote');
  socket.emitRaw('healthy-after-error-peer', [
    rawStreamFrame(
      fakeHeader({ name: 'HealthyAfterError' }).data(),
      Buffer.from(JSON.stringify('ok'))
    )
  ]);
  await waitForCondition(() => events.length === 1, 'recv loop recovery dispatch');
  await runtime.dispose();

  assert.deepEqual(events, [['HealthyAfterError', 'ok']]);
  assert.deepEqual(socket.disconnects, ['factory-error-peer']);
  assert.deepEqual(errors, ['transient recv failure', 'session factory failure']);
});

test('stream session runtime rejects sessions that do not expose provided context', () => {
  const socket = new FakeStreamSocket();

  assert.throws(
    () => new framework.ZLinkStreamSessionRuntime({
      socket,
      sessionFactory() {
        return { context: {} };
      }
    }, 'session-b'),
    /provided by the stream runtime/
  );
});

test('stream session cleanup removes actor bindings without closing the stream again', async () => {
  const socket = new FakeStreamSocket();
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime();
  const runtime = new framework.ZLinkStreamSessionRuntime({
    socket,
    bindingRuntime,
    sessionFactory(context) {
      return {
        context,
        async onConnected(ctx) {
          await ctx.actors.bind({
            nodeRid: 'node-a',
            actorId: 'actor-a',
            objectGeneration: 1n,
            meshName: 'session-test'
          });
        },
        async onDisconnected() {}
      };
    }
  }, 'session-c');

  runtime.enqueueConnected('tcp://local', 'tcp://remote');
  await runtime.dispose();

  assert.equal(await bindingRuntime.find('actor-a'), undefined);
  assert.equal(socket.disconnects.length, 0);
});

test('logical Actor disconnect before physical Session disconnect notifies once', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let boundActor;
  let finishConnected;
  const connected = new Promise((resolve) => { finishConnected = resolve; });
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime({
    async notifyDisconnected(actor) {
      events.push(['actor-disconnected', actor.actorId]);
    }
  });
  const runtime = new framework.ZLinkStreamSessionRuntime({
    socket,
    bindingRuntime,
    sessionFactory(context) {
      return {
        context,
        async onConnected(ctx) {
          boundActor = await ctx.actors.bind({ nodeRid: 'node-a', actorId: 'actor-a', generation: 1 });
          finishConnected();
        },
        async onDisconnected() {
          events.push(['session-disconnected']);
        }
      };
    }
  }, 'session-disconnect');

  runtime.enqueueConnected('tcp://local', 'tcp://remote');
  await connected;
  assert.notEqual(await bindingRuntime.find('actor-a'), undefined);
  await boundActor.notifyDisconnected();
  assert.equal(socket.disconnects.length, 0);
  runtime.enqueueDisconnected();
  await runtime.dispose();

  assert.deepEqual(events, [
    ['actor-disconnected', 'actor-a'],
    ['session-disconnected']
  ]);
  assert.equal(await bindingRuntime.find('actor-a'), undefined);
});

const disconnectShutdownStressIterations = 100;
for (const termination of ['logical', 'physical', 'disconnect-then-shutdown']) {
  test(`actor unbound submission follows ${termination} session termination`, async () => {
    const physical = termination !== 'logical';
    const iterations =
      termination === 'disconnect-then-shutdown' ? disconnectShutdownStressIterations : 1;
    for (let iteration = 0; iteration < iterations; iteration++) {
      const sessionId = 'unbound-termination-contract';
      const socket = new FakeStreamSocket();
      const bindingRuntime = new framework.ZLinkStreamBindingRuntime({
        async notifyDisconnected() {}
      });
      let notifyConnected;
      const connected = new Promise((resolve) => {
        notifyConnected = resolve;
      });
      let context;
      const runtime = new framework.ZLinkStreamSessionRuntime(
        {
          socket,
          bindingRuntime,
          sessionFactory(ctx) {
            context = ctx;
            return {
              context: ctx,
              onConnected() {
                notifyConnected();
              }
            };
          }
        },
        sessionId
      );
      try {
        runtime.enqueueConnected('tcp://local', 'tcp://remote');
        await connected;
        const actor = await context.actors.bind({
          nodeRid: 'actor-node',
          actorId: 'actor-a',
          objectGeneration: 1n,
          meshName: 'actors'
        });
        if (physical) {
          if (termination === 'disconnect-then-shutdown') runtime.enqueueDisconnected();
          await runtime.drainClose();
          await runtime.dispose();
          assert.deepEqual(socket.disconnects, [sessionId]);
        } else {
          await actor.notifyDisconnected();
          assert.deepEqual(socket.disconnects, []);
        }
        const unbound = socket.sent.filter(({ bytes }) => {
          return decodeServerSentFrame({ bytes }).header.name === '$zlink.actor.unbound';
        });
        assert.equal(unbound.length, physical ? 0 : 1);
        assert.equal(await bindingRuntime.find('actor-a'), undefined);
      } finally {
        await runtime.dispose();
      }
    }
  });
}


test('physical stream disconnect automatically notifies every captured actor and always cleans up', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  let finishConnected;
  const connected = new Promise((resolve) => { finishConnected = resolve; });
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime({
    async notifyDisconnected(actor) {
      events.push(actor.actorId);
      if (actor.actorId === 'actor-a') {
        throw new Error('actor-a callback failed');
      }
    }
  });
  const runtime = new framework.ZLinkStreamSessionRuntime({
    socket,
    bindingRuntime,
    sessionFactory(context) {
      return {
        context,
        async onConnected(ctx) {
          await ctx.actors.bind({
            nodeRid: 'node-a',
            actorId: 'actor-a',
            objectGeneration: 1n,
            meshName: 'session-test'
          });
          await ctx.actors.bind({
            nodeRid: 'node-b',
            actorId: 'actor-b',
            objectGeneration: 1n,
            meshName: 'session-test'
          });
          finishConnected();
        },
        async onDisconnected() {}
      };
    }
  }, 'session-auto-disconnect');

  runtime.enqueueConnected('tcp://local', 'tcp://remote');
  await connected;
  assert.notEqual(await bindingRuntime.find('actor-a'), undefined);
  assert.notEqual(await bindingRuntime.find('actor-b'), undefined);
  runtime.enqueueDisconnected();
  await runtime.dispose();

  assert.deepEqual(events.sort(), ['actor-a', 'actor-b']);
  assert.equal(await bindingRuntime.find('actor-a'), undefined);
  assert.equal(await bindingRuntime.find('actor-b'), undefined);
});

test('physical stream disconnect bounds a stalled actor callback by the lifecycle deadline', async () => {
  const socket = new FakeStreamSocket();
  let callbacks = 0;
  let finishConnected;
  const connected = new Promise((resolve) => { finishConnected = resolve; });
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime({
    actorBindTimeoutMs: 5,
    async notifyDisconnected() {
      callbacks++;
      await new Promise(() => {});
    }
  });
  const runtime = new framework.ZLinkStreamSessionRuntime({
    socket,
    bindingRuntime,
    sessionFactory(context) {
      return {
        context,
        async onConnected(ctx) {
          await ctx.actors.bind({
            nodeRid: 'node-a',
            actorId: 'actor-stalled',
            objectGeneration: 1n,
            meshName: 'session-test'
          });
          finishConnected();
        },
        async onDisconnected() {}
      };
    }
  }, 'session-stalled-disconnect');

  runtime.enqueueConnected('tcp://local', 'tcp://remote');
  await connected;
  assert.notEqual(await bindingRuntime.find('actor-stalled'), undefined);
  runtime.enqueueDisconnected();
  await runtime.dispose();

  assert.equal(await bindingRuntime.find('actor-stalled'), undefined);
  assert.equal(callbacks, 1);
});

test('stream session node runtime does not pull packets after dispose', async () => {
  const socket = new FakeStreamSocket();
  const runtime = createStreamRuntime({
    socket,
    sessionFactory(context) {
      return { context };
    }
  });
  const header = fakeMessage('h');
  const payload = fakeMessage('p');

  runtime.start();
  await runtime.dispose();
  socket.emitPacket('session-d', header, payload);

  assert.equal(header.closed, false);
  assert.equal(payload.closed, false);
});

test('stream session runtime replies to dispatch errors without session onError callback', async () => {
  const socket = new FakeStreamSocket();
  const errors = [];
  let ownerCloses = 0;
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => JSON.parse(header.getString(), streamHeaderReviver),
    onError(error) {
      errors.push(['sink', error.message]);
    },
    sessionFactory(context) {
      return {
        context,
        async onDispatch() {
          throw new Error('dispatch failed');
        },
        async onError(_context, error) {
          errors.push(['session', error.error]);
        }
      };
    }
  });

  runtime.start();
  const failedHeader = fakeHeader({
    kind: connector.ZlinkStreamMessageKind.Request,
    requestSeq: 7n,
    name: 'Move'
  });
  const failedFrame = rawStreamFrame(failedHeader.data(), Buffer.from('p'));
  failedHeader.close();
  runtime.markConnected('session-e', 'tcp://local', 'tcp://remote');
  socket.emitTrackedRaw(
    'session-e',
    [failedFrame],
    () => { ownerCloses += 1; }
  );
  await waitForReceive(socket);
  await waitForCondition(() => ownerCloses === 1, 'failed handler retained release');
  await runtime.dispose();

  assert.deepEqual(errors, [['sink', 'dispatch failed']]);
  assert.equal(socket.sent.length, 1);
  const frame = protocolCodecs.ZlinkStreamFrameCodec.decode(socket.sent[0].payload.data());
  const header = protocolCodecs.ZlinkStreamHeaderCodec.decode(frame.header);
  assert.equal(header.kind, connector.ZlinkStreamMessageKind.Error);
  assert.equal(header.requestSeq, 7n);
  assert.equal(header.name, '');
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), {
    code: 'internal_failure',
    message: 'The request failed.'
  });
  assert.equal(ownerCloses, 1);
});

test('stream session runtime encodes Framework error kinds as string error codes', async () => {
  const socket = new FakeStreamSocket();
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => JSON.parse(header.getString(), streamHeaderReviver),
    sessionFactory(context) {
      return {
        context,
        async onDispatch() {
          throw new framework.ZLinkFrameworkException(
            framework.ZLinkFrameworkErrorKind.NotFound,
            'spot route is not ready'
          );
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-framework-error', 'tcp://local', 'tcp://remote');
  socket.emitPacket('session-framework-error', fakeHeader({
    kind: connector.ZlinkStreamMessageKind.Request,
    requestSeq: 8n,
    name: 'Probe'
  }), fakeMessage('p'));
  await waitForReceive(socket);
  await runtime.dispose();

  const frame = protocolCodecs.ZlinkStreamFrameCodec.decode(socket.sent[0].payload.data());
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), {
    code: 'not_found',
    message: 'spot route is not ready'
  });
});

test('stream session runtime replies with the admission error when a new request is sealed', async () => {
  const socket = new FakeStreamSocket();
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => JSON.parse(header.getString(), streamHeaderReviver),
    claimApplicationWork() {
      throw new framework.ZLinkFrameworkException(
        framework.ZLinkFrameworkErrorKind.ShuttingDown,
        'STREAM dispatch was rejected because the framework is draining.'
      );
    },
    sessionFactory(context) {
      return { context };
    }
  });

  runtime.start();
  runtime.markConnected('session-sealed', 'tcp://local', 'tcp://remote');
  socket.emitPacket('session-sealed', fakeHeader({
    kind: connector.ZlinkStreamMessageKind.Request,
    requestSeq: 10n,
    name: 'Probe'
  }), fakeMessage('p'));
  await waitForReceive(socket);
  await runtime.dispose();

  assert.equal(socket.sent.length, 1);
  const frame = protocolCodecs.ZlinkStreamFrameCodec.decode(socket.sent[0].payload.data());
  const header = protocolCodecs.ZlinkStreamHeaderCodec.decode(frame.header);
  assert.equal(header.kind, connector.ZlinkStreamMessageKind.Error);
  assert.equal(header.requestSeq, 10n);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), {
    code: 'shutting_down',
    message: 'STREAM dispatch was rejected because the framework is draining.'
  });
});

test('route disconnect on a one-way packet completes session close', { timeout: 5000 }, async (t) => {
  const socket = new FakeStreamSocket();
  let disconnected;
  const disconnectedPromise = new Promise((resolve) => { disconnected = resolve; });
  let recordClosed;
  const closedRecorded = new Promise((resolve) => { recordClosed = resolve; });
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => JSON.parse(header.getString(), streamHeaderReviver),
    metrics: {
      change() {},
      count(name) { if (name === 'zlink.stream.connections.closed') recordClosed(); }
    },
    sessionFactory(context) {
      return {
        context,
        async onDispatch() {
          throw new framework.ZLinkRouteDisconnectedError('test.route', 512, 4);
        },
        async onDisconnected() { disconnected(); }
      };
    }
  });
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('session-route-disconnect', 'tcp://local', 'tcp://remote');
  await new Promise((resolve) => setImmediate(resolve));
  socket.emitPacket('session-route-disconnect', fakeHeader({ name: 'OneWay' }), fakeMessage('p'));
  await disconnectedPromise;
  await closedRecorded;
});

test('stream session runtime keeps request streams open after route disconnect error replies', async () => {
  const socket = new FakeStreamSocket();
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => JSON.parse(header.getString(), streamHeaderReviver),
    sessionFactory(context) {
      return {
        context,
        async onDispatch() {
          throw new framework.ZLinkRouteDisconnectedError('yield.spot.route', 512, 4);
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-route-error', 'tcp://local', 'tcp://remote');
  socket.emitPacket('session-route-error', fakeHeader({
    kind: connector.ZlinkStreamMessageKind.Request,
    requestSeq: 9n,
    name: 'YieldShutdownScenarioReq'
  }), fakeMessage('p'));
  await waitForReceive(socket);
  await runtime.dispose();

  assert.deepEqual(socket.disconnects, []);
  assert.equal(socket.sent.length, 1);
  const frame = protocolCodecs.ZlinkStreamFrameCodec.decode(socket.sent[0].payload.data());
  const header = protocolCodecs.ZlinkStreamHeaderCodec.decode(frame.header);
  assert.equal(header.kind, connector.ZlinkStreamMessageKind.Error);
  assert.equal(header.requestSeq, 9n);
  assert.equal(header.name, '');
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), {
    code: 'unavailable',
    message: 'yield.spot.route'
  });
});

test('stream session runtime decompresses dispatch payloads before session handlers', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => JSON.parse(header.getString(), streamHeaderReviver),
    sessionFactory(context) {
      return {
        context,
        async onDispatch(header, payload) {
          events.push([
            'dispatch',
            header.packetName,
            payload.toEncodedPayload().getString('utf8')
          ]);
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-compressed-dispatch', 'tcp://local', 'tcp://remote');
  socket.emitPacket('session-compressed-dispatch', fakeHeader({
    kind: connector.ZlinkStreamMessageKind.Send,
    codec: connector.ZlinkStreamCodec.Raw,
    flags: connector.ZlinkStreamHeaderFlags.PayloadCompressed,
    name: 'Move'
  }), fakeMessageBytes(Buffer.from('40551F41010047504141414141', 'hex')));
  await waitForReceive(socket);
  await runtime.dispose();

  assert.deepEqual(events, [['dispatch', 'Move', 'A'.repeat(96)]]);
});

// LZ4-pickled run of `length` 'A' bytes: one literal, one long match, then the five closing
// literals. The pickle is a few hundred bytes however large the result is.
function lz4PickledRun(length) {
  const matchExtra = length - 6 - 4 - 15;
  const block = [0x1f, 0x41, 0x01, 0x00];
  for (let rest = matchExtra; ; rest -= 255) {
    block.push(Math.min(rest, 255));
    if (rest < 255) break;
  }
  block.push(0x50, 0x41, 0x41, 0x41, 0x41, 0x41);
  const diff = length - block.length;
  return Uint8Array.from([0xc0, diff & 0xff, (diff >>> 8) & 0xff, (diff >>> 16) & 0xff, diff >>> 24, ...block]);
}

test('stream session runtime judges a compressed payload against the node MaxMessageSize after decompression', async () => {
  const socket = new FakeStreamSocket();
  socket.maxMessageSize = 128 * 1024;
  const errors = [];
  const events = [];
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => JSON.parse(header.getString(), streamHeaderReviver),
    onError(error) {
      errors.push(error);
    },
    sessionFactory(context) {
      return {
        context,
        async onDispatch(header, payload) {
          events.push(['dispatch', header.packetName, payload.toEncodedPayload().size()]);
        }
      };
    }
  });
  const compressedHeader = () =>
    fakeHeader({
      kind: connector.ZlinkStreamMessageKind.Send,
      codec: connector.ZlinkStreamCodec.Raw,
      flags: connector.ZlinkStreamHeaderFlags.PayloadCompressed,
      name: 'Move'
    });
  const under = lz4PickledRun(100 * 1024);
  const over = lz4PickledRun(130 * 1024);
  assert.ok(over.length < 128 * 1024, 'the over-limit message is under the limit on the wire');

  runtime.start();
  runtime.markConnected('session-compressed-under', 'tcp://local', 'tcp://remote');
  socket.emitPacket('session-compressed-under', compressedHeader(), fakeMessageBytes(under));
  await waitForReceive(socket);
  await waitForCondition(() => events.length === 1, 'under-limit dispatch');
  assert.deepEqual(events, [['dispatch', 'Move', 100 * 1024]]);
  assert.deepEqual(socket.disconnects, []);

  runtime.markConnected('session-compressed-over', 'tcp://local', 'tcp://remote');
  socket.emitPacket('session-compressed-over', compressedHeader(), fakeMessageBytes(over));
  await waitForReceive(socket);
  await waitForCondition(() => socket.disconnects.length === 1, 'over-limit close');
  await runtime.dispose();

  assert.deepEqual(events, [['dispatch', 'Move', 100 * 1024]]);
  assert.equal(errors.length, 1);
  assert.match(errors[0].message, /EMSGSIZE/);
  assert.equal(socket.sent.length, 0, 'no reply is sent for the closed connection');
});

test('stream session runtime dispatches unmatched response frames to the session', async () => {
  const socket = new FakeStreamSocket();
  const events = [];
  const runtime = createStreamRuntime({
    socket,
    headerDecoder: (header) => JSON.parse(header.getString(), streamHeaderReviver),
    sessionFactory(context) {
      return {
        context,
        async onDispatch(header, payload) {
          events.push(['dispatch', header.packetName, payload.decode()]);
        }
      };
    }
  });

  runtime.start();
  runtime.markConnected('session-g', 'tcp://local', 'tcp://remote');
  socket.emitPacket('session-g', fakeHeader({
    kind: connector.ZlinkStreamMessageKind.Response,
    requestSeq: 99n,
    name: 'Move'
  }), fakeJsonMessage('unmatched'));
  await waitForReceive(socket);
  await runtime.dispose();

  assert.deepEqual(events, [['dispatch', '', 'unmatched']]);
});

test('stream session node runtime receives framed packets from public binding stream socket', async () => {
  const factory = new backend.ZLinkNodeBackendAdapterFactory();
  const context = factory.createChannelAdapter().createContext();
  const streamAdapter = factory.createStreamAdapter();
  const socket = streamAdapter.createStreamSocket(context);
  let client;
  let runtime;
  let monitor;
  let resolveDispatched;
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: {
      createTextMessage(payload) {
        return zlink.Message.from(Buffer.from(payload));
      },
      createBinaryMessage(payload) {
        return zlink.Message.from(Buffer.from(payload));
      }
    }
  });

  const dispatched = new Promise((resolve) => {
    resolveDispatched = resolve;
  });

  try {
    // Bind an OS-assigned port and connect to the port the socket bound.
    socket.bind('tcp://127.0.0.1:*');
    const port = Number(socket.lastEndpoint.split(':').pop());
    monitor = factory.createMonitoringAdapter().openSocketMonitor(socket);
    runtime = createStreamRuntime({
      socket,
      monitor,
      readablePoller: streamAdapter.createReadablePoller(socket),
      createPacket: () => streamAdapter.createStreamPacket(),
      bindingRuntime,
      headerDecoder: (header) => protocolCodecs.ZlinkStreamHeaderCodec.decode(header.data()),
      sessionFactory(sessionContext) {
        return {
          context: sessionContext,
          async onDispatch(header, payload) {
            resolveDispatched({
              sessionId: sessionContext.sessionId,
              routingId: sessionContext.routingId,
              header: header.packetName,
              payload: payload.decode()
            });
            await sessionContext.client.reply('NativeReply').submit();
          }
        };
      }
    });
    runtime.start();
    client = net.createConnection({ host: '127.0.0.1', port });
    await once(client, 'connect');
    const response = once(client, 'data').then(([chunk]) => chunk);
    const requestHeader = protocolCodecs.ZlinkStreamHeaderCodec.encode({
      kind: connector.ZlinkStreamMessageKind.Request,
      codec: connector.ZlinkStreamCodec.Json,
      flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq,
      requestSeq: 7n,
      name: 'NativeHeader',
      metadata: connector.ZlinkStreamMetadataMap.empty
    });
    client.write(protocolCodecs.ZlinkStreamFrameCodec.encode(
      requestHeader,
      new TextEncoder().encode('"NativePayload"')
    ));

    const received = await withTimeout(dispatched, 1000, 'native stream session dispatch');
    assert.equal(received.header, 'NativeHeader');
    assert.equal(received.payload, 'NativePayload');
    assert.equal(typeof received.sessionId, 'string');
    assert.equal(received.sessionId.length > 0, true);
    assert.equal(received.routingId, received.sessionId);
    const responseFrame = protocolCodecs.ZlinkStreamFrameCodec.decode(
      await withTimeout(response, 1000, 'native stream session reply')
    );
    const responseHeader = protocolCodecs.ZlinkStreamHeaderCodec.decode(responseFrame.header);
    assert.equal(responseHeader.kind, connector.ZlinkStreamMessageKind.Response);
    assert.equal(responseHeader.requestSeq, 7n);
    assert.equal(new TextDecoder().decode(responseFrame.payload), '"NativeReply"');
  } finally {
    await closeClient(client);
    await runtime?.dispose();
    await monitor?.dispose();
    await socket.dispose();
    await context.dispose();
  }
});

function createStreamRuntime(options) {
  const runtimeOptions = options.monitor !== undefined && options.monitor.drain === undefined
    ? { ...options, monitor: { drain() { return 0; }, ...options.monitor } }
    : options;
  return new framework.ZLinkStreamSessionNodeRuntime({
    readablePoller: readyPoller(),
    createPacket: () => new FakeStreamPacket(),
    applicationJobQueue: new ApplicationJobQueue(
      resolveApplicationJobQueueConfiguration()
    ),
    ...runtimeOptions
  });
}

class FakeStreamSocket {
  constructor() {
    this.disconnects = [];
    this.sent = [];
    this.received = [];
    this.recvCalls = 0;
    this.sendReadyHandler = undefined;
    // ZLinkBackendStreamSocket declares sendTimeoutMs and sendHighWaterMark as
    // required numbers. The runtime derives its outbound admission budget from
    // them, so a fake that omits them is not a backend socket.
    this.sendTimeoutMs = 0;
    this.sendHighWaterMark = 0;
    this.maxMessageSize = 64 * 1024;
  }

  recvPacket(packet) {
    this.recvCalls += 1;
    const received = this.received.shift();
    if (received === undefined) return false;
    packet.fill(received);
    return true;
  }

  onSendReady(handler) {
    this.sendReadyHandler = handler;
  }

  send(routingId, payload, flags) {
    this.sent.push({ routingId, payload, bytes: Uint8Array.from(payload.toBytes()), flags });
    return true;
  }

  async submit(routingId, payload, timeoutMs) {
    this.sent.push({
      routingId,
      payload,
      bytes: Uint8Array.from(payload.toBytes()),
      timeoutMs
    });
  }

  disconnectPeer(routingId) {
    this.disconnects.push(routingId);
  }

  emitPacket(routingId, header, payload) {
    this.received.push({ routingId, header, body: payload });
  }

  emitRaw(routingId, parts) {
    this.received.push(...decodeRawPackets(routingId, parts));
  }

  emitTrackedRaw(routingId, parts, onClose) {
    const packets = decodeRawPackets(routingId, parts);
    let remaining = packets.length;
    for (const packet of packets) {
      packet.close = () => {
        remaining -= 1;
        if (remaining === 0) onClose();
      };
    }
    this.received.push(...packets);
  }

  async dispose() {}
  async bindActor() {}
  async unbindActor() {}
  sendBoundActor() { return true; }
}

class FakeStreamPacket {
  constructor() {
    this.current = undefined;
  }

  get routingId() { return this.current?.routingId ?? null; }
  get header() { return this.current?.header ?? null; }
  get body() { return this.current?.body ?? null; }

  fill(received) {
    this.close();
    this.current = received;
  }

  close() {
    const current = this.current;
    this.current = undefined;
    current?.header?.close();
    current?.body?.close();
    current?.close?.();
  }
}

function decodeRawPackets(routingId, parts) {
  const bytes = Buffer.concat(parts.map((part) => Buffer.from(part)));
  const packets = [];
  let offset = 0;
  while (offset + 6 <= bytes.length) {
    const headerLength = bytes.readUInt16BE(offset);
    const bodyLength = bytes.readUInt32BE(offset + 2);
    const end = offset + 6 + headerLength + bodyLength;
    if (end > bytes.length) break;
    packets.push({
      routingId,
      header: zlink.Message.from(bytes.subarray(offset + 6, offset + 6 + headerLength)),
      body: zlink.Message.from(bytes.subarray(offset + 6 + headerLength, end))
    });
    offset = end;
  }
  return packets;
}

function readyPoller() {
  return {
    wait() { return true; },
    waitForReadable() {
      return new Promise((resolve) => setImmediate(() => resolve(true)));
    },
    wake() {},
    markDrained() {},
    dispose() {}
  };
}

// A data socket that never becomes readable: the receive loop parks and only an
// independent monitor drain can still report connection lifecycle events.
function idlePoller() {
  let wake;
  return {
    wait() { return false; },
    waitForReadable(signal) {
      return new Promise((resolve) => {
        if (signal === undefined) return;
        const done = () => {
          signal.removeEventListener('abort', done);
          wake = undefined;
          resolve(false);
        };
        signal.addEventListener('abort', done, { once: true });
        wake = done;
      });
    },
    wake() { wake?.(); },
    markDrained() {},
    dispose() {}
  };
}

function controlHeader(sent) {
  return decodeSessionClosing(sent).header;
}

function decodeSessionClosing(sent) {
  const frame = protocolCodecs.ZlinkStreamFrameCodec.decode(sent.payload.data());
  return {
    header: protocolCodecs.ZlinkStreamHeaderCodec.decode(frame.header),
    payload: frame.payload
  };
}

function decodeServerSentFrame(sent) {
  const frame = streamProtocol.decodeStreamFrame(sent.bytes ?? sent.payload.data());
  return {
    header: streamProtocol.decodeStreamHeader(frame.header),
    payload: frame.payload
  };
}

function fakeMessage(text) {
  const payload = Buffer.from(text);
  return {
    closed: false,
    data() {
      return payload;
    },
    size() {
      return payload.length;
    },
    toBytes() {
      return new Uint8Array(payload);
    },
    getString() {
      return text;
    },
    close() {
      this.closed = true;
    }
  };
}

function fakeJsonMessage(value) {
  return fakeMessage(JSON.stringify(value));
}

function fakeMessageBytes(bytes) {
  const payload = new Uint8Array(bytes);
  return {
    closed: false,
    bytes: payload,
    toBytes() {
      return new Uint8Array(payload);
    },
    data() {
      return payload;
    },
    size() {
      return payload.byteLength;
    },
    getString() {
      return new TextDecoder().decode(payload);
    },
    close() {
      this.closed = true;
    }
  };
}


async function closeClient(client) {
  if (client === undefined) {
    return;
  }
  if (client.destroyed) {
    return;
  }
  const closed = once(client, 'close');
  client.destroy();
  await closed;
}

function withTimeout(promise, timeoutMs, label) {
  let timeout;
  const guard = new Promise((_, reject) => {
    timeout = setTimeout(() => reject(new Error(`${label} timed out`)), timeoutMs);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timeout));
}

async function waitForReceive(socket) {
  await waitForCondition(() => socket.received.length === 0, 'stream recv');
  await new Promise((resolve) => setImmediate(resolve));
}

async function waitForCondition(predicate, label, timeoutMs = 1000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() >= deadline) {
      throw new Error(`${label} timed out`);
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
}

function fakeHeader(overrides) {
  return fakeMessageBytes(streamProtocol.encodeStreamHeader(streamHeader(overrides)));
}

function rawStreamFrame(header, payload) {
  const headerBytes = Buffer.from(header);
  const payloadBytes = Buffer.from(payload);
  const frame = Buffer.alloc(6 + headerBytes.length + payloadBytes.length);
  frame.writeUInt16BE(headerBytes.length, 0);
  frame.writeUInt32BE(payloadBytes.length, 2);
  headerBytes.copy(frame, 6);
  payloadBytes.copy(frame, 6 + headerBytes.length);
  return frame;
}

function receivedEnvelope(routingId, parts) {
  return {
    routingId,
    parts,
    close() {
      for (const part of parts) part.close();
    }
  };
}

function streamHeader(overrides) {
  return {
    kind: connector.ZlinkStreamMessageKind.Send,
    codec: connector.ZlinkStreamCodec.Json,
    flags: (overrides.requestSeq === undefined
      ? connector.ZlinkStreamHeaderFlags.None
      : connector.ZlinkStreamHeaderFlags.HasRequestSeq) |
      (overrides.actorSlot === undefined
        ? connector.ZlinkStreamHeaderFlags.None
        : connector.ZlinkStreamHeaderFlags.HasActorSlot),
    name: 'Packet',
    metadata: new Map(),
    ...overrides
  };
}

function streamHeaderReviver(key, value) {
  if (key === 'requestSeq' && typeof value === 'string') {
    return BigInt(value);
  }
  if (key === 'metadata' && value?.values !== undefined) {
    return { values: new Map(value.values) };
  }
  return value;
}

test('stream session runtime records a shutdown drop for frames the closed serial lane rejects', async () => {
  // Carry-over: a frame discarded because the session serial lane refused it
  // at shutdown must leave a phase=dropped record with the closed reason
  // `shutdown` (spec 26 §2.1/§3.1); Errors level records drops.
  const dispatch = {
    diagnostics: { messageFlow: 'errors', sampleRate: 1, includeMessageSizes: false }
  };
  const cell = framework.createMessageFlowModeCell(dispatch);
  const ctx = framework.createDiagnosticsContext(dispatch, undefined, cell);
  const reporter = new ZLinkDispatchErrorReporter(ctx);
  const runtime = new framework.ZLinkStreamSessionRuntime({
    socket: new FakeStreamSocket(),
    dispatchErrors: reporter,
    sessionFactory(context) {
      return { context, async onDisconnected() {} };
    }
  }, 'session-shutdown-drop');
  await runtime.session;
  await runtime.dispose();
  assert.equal(reporter.flow.tracedCount, 0);

  runtime.enqueuePacket(
    fakeJsonMessage('late'),
    streamHeader({ kind: connector.ZlinkStreamMessageKind.Send, name: 'LatePacket' })
  );
  assert.equal(reporter.flow.tracedCount, 1);

  // Off keeps the drop unrecorded (spec 26 §4: no trace-only work at Off).
  cell.mode = 'off';
  runtime.enqueuePacket(
    fakeJsonMessage('late-off'),
    streamHeader({ kind: connector.ZlinkStreamMessageKind.Send, name: 'LatePacket' })
  );
  assert.equal(reporter.flow.tracedCount, 1);
});

const loginAdmission = require('../../../../runtime/conformance/login-admission-v1.json');
const {
  normalizeStreamAuthenticationAdmission,
  toStreamNodeMap
} = require('../../packages/framework/dist/contracts/Configuration/RegistrationNormalizers');
const {
  ZLinkAuthenticationAdmission
} = require('../../packages/framework/dist/runtime/streams/authentication-admission');
const processorCount = require('../../packages/framework/dist/contracts/Configuration/InternalDefaults');

function admissionMetrics(enabled) {
  const observations = new Map();
  const prefix = 'zlink.host.authentication_admission.';
  const observeWith = (name, { unit }) => ({
    addCallback(callback) { observations.set(name, { callback, unit }); }
  });
  const metrics = new framework.ZLinkRuntimeMetrics({
    getMeter() {
      return {
        createCounter() { return { add() {} }; },
        createUpDownCounter() { return { add() {} }; },
        createHistogram() { return { record() {} }; },
        createObservableGauge: observeWith,
        createObservableCounter: observeWith
      };
    }
  });
  const read = (name) => {
    const observation = observations.get(prefix + name);
    assert.equal(observation.unit, '{request}');
    const values = [];
    observation.callback({ observe(value, attributes) {
      assert.equal(attributes, undefined);
      values.push(value);
    } });
    assert.equal(values.length, enabled ? 1 : 0);
    return values[0] ?? 0;
  };
  return {
    metrics,
    inFlight: () => read('in_flight'),
    rejections: () => read('rejections')
  };
}

function instrumentAdmissionPermits(queue, socket, counts, onQueued) {
  const acquireOrResume = queue.acquireOrResume.bind(queue);
  const instrument = (permit) => {
    const release = permit.releaseAfterInternalProcessing.bind(permit);
    const markQueued = permit.markApplicationQueued.bind(permit);
    // Attribute the real permit operations only to the packet pulled with this permit.
    const received = socket.received[0];
    if (received !== undefined && received.admissionRequestId !== undefined) {
      const stats = counts.get(received.admissionRequestId);
      stats.reservations += 1;
      permit.releaseAfterInternalProcessing = () => {
        stats.returns += 1;
        release();
      };
      permit.markApplicationQueued = (payloadBytes) => {
        stats.posts += 1;
        markQueued(payloadBytes);
        onQueued(received.admissionRequestId);
      };
    }
    return permit;
  };
  queue.acquireOrResume = (resume, reject, signal, origin) => {
    const permit = acquireOrResume((granted) => resume(instrument(granted)), reject, signal, origin);
    return permit === undefined ? undefined : instrument(permit);
  };
}

// The v1 fixture covers stage 1. Instance Spot, ticket and queue scenarios
// belong to stage 2 and are outside this runtime driver.
for (const { name, given, steps, expectedEffectiveLimit } of loginAdmission.serverScenarios) {
  test(`login admission server fixture: ${name}`, async (t) => {
    t.mock.method(processorCount, 'nodeEffectiveProcessorCount', () => BigInt(given.effectiveCpuCores));
    const settings = normalizeStreamAuthenticationAdmission({
      authenticationPacketName: given.authenticationPacketName ?? undefined,
      maxConcurrentAuthentications: given.maxConcurrentAuthentications ?? undefined,
      authenticationRetryDelayMs: given.authenticationRetryDelayMs
    });
    assert.equal(settings.maxConcurrentAuthentications, expectedEffectiveLimit);
    const observations = admissionMetrics(given.authenticationPacketName !== null);
    const admission = given.authenticationPacketName === null
      ? undefined : new ZLinkAuthenticationAdmission(settings, observations.metrics);
    const requests = new Map();
    const counts = new Map();
    const actorCreates = [];
    const storeReads = [];
    const storeWrites = [];
    const handlerCalls = [];
    const sessions = [];
    const socket = new FakeStreamSocket();
    const clock = new FakeLivenessClock();
    const gate = new framework.ZLinkRuntimeAdmissionGate();
    gate.register('authentication');
    const enqueueRejected = steps.some(({ reason }) => reason === 'enqueueRejected');
    if (enqueueRejected) gate.seal('authentication');
    let rejectNext = enqueueRejected;
    let beforeEnqueueRejected;
    const listeners = [];
    let shutdown;
    let client;
    let clientResult;
    const timeoutRequest = steps.find(({ action }) => action === 'clientTimeout');
    const applicationJobQueue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
    instrumentAdmissionPermits(applicationJobQueue, socket, counts, () => {
      if (rejectNext) {
        beforeEnqueueRejected = [observations.inFlight(), Number(applicationJobQueue.snapshot().queuedApplicationJobs)];
      }
    });
    const startListener = () => {
      const listener = createStreamRuntime({
        socket,
        readablePoller: { ...readyPoller(), wait: () => socket.received.length > 0 },
        authenticationAdmission: admission,
        applicationJobQueue,
        livenessClock: clock,
        claimApplicationWork() {
          if (!rejectNext) return;
          rejectNext = false;
          return gate.claim('authentication', 'STREAM dispatch');
        },
        sessionFactory(context) {
          sessions.push(context.routingId);
          const request = [...requests.values()].find(({ step }) => step.sessionId === context.routingId);
          if (request === undefined) return { context };
          return {
            context,
            onConnected() { return request.start.promise; },
            async onDispatch() {
              const { requestId } = request.step;
              handlerCalls.push(requestId);
              actorCreates.push(requestId);
              storeReads.push(requestId);
              await request.startWork.promise;
              storeWrites.push(requestId);
              try {
                const reason = await request.end.promise;
                if (reason === 'handlerException') throw new Error('Login handler failed.');
                if (reason === 'replySuccess') await context.client.reply('ok').submit();
                if (reason === 'replyFailure') {
                  context.claimReply(context.dispatchHeader);
                  const result = await context.submitReply(
                    context.dispatchHeader,
                    connector.ZlinkStreamMessageKind.Error,
                    new Map(), false, loginAdmission.contract.errorBody
                  );
                  assert.equal(result.status, 'submitted');
                }
                request.replied.resolve();
                if (reason === 'replySuccess' || reason === 'replyFailure') {
                  await request.releaseCallback.promise;
                  if (reason === 'replySuccess') {
                    await assert.rejects(context.client.reply('duplicate').submit(), /already has a reply submission/);
                  }
                }
              } finally {
                request.finished.resolve();
              }
            }
          };
        }
      });
      listeners.push(listener);
      listener.start();
      return listener;
    };
    let runtime = startListener();

    try {
      for (const step of steps) {
        const { action, expect, requestId } = step;
        const heldPermits = () => Number(applicationJobQueue.snapshot().queuedApplicationJobs);
        if (action === 'receive') {
          const request = {
            step,
            start: deferred(),
            startWork: deferred(),
            end: deferred(),
            replied: deferred(),
            releaseCallback: deferred(),
            finished: deferred()
          };
          requests.set(requestId, request);
          counts.set(requestId, { reservations: 0, returns: 0, posts: 0 });
          if (step.kind !== 'Heartbeat') runtime.markConnected(step.sessionId, 'tcp://local', 'tcp://remote');
          if (timeoutRequest?.requestId === requestId) {
            client = connector.zlinkStreamConnectorFactory.create({
              endpoint: 'ws://127.0.0.1:19000',
              heartbeat: { enabled: false },
              transportFactory: {
                async connect() {
                  return {
                    async write(frame) {
                      socket.emitRaw(step.sessionId, [frame]);
                      socket.received.at(-1).admissionRequestId = requestId;
                    },
                    async close() {}
                  };
                }
              }
            });
            await client.connect();
            clientResult = client.request({ requestId }).packetName(step.packetName)
              .timeout(1).submitEncoded().catch((error) => error.error.code);
          } else {
            const heartbeat = step.kind === 'Heartbeat';
            socket.emitPacket(step.sessionId, fakeHeader({
              name: heartbeat ? '$zlink.heartbeat.ping' : step.packetName,
              kind: connector.ZlinkStreamMessageKind[heartbeat ? 'Control' : step.kind],
              codec: heartbeat ? connector.ZlinkStreamCodec.Raw : connector.ZlinkStreamCodec.Json,
              requestSeq: step.requestSeq === null ? undefined : BigInt(step.requestSeq)
            }), heartbeat ? fakeMessage('') : fakeJsonMessage(requestId));
            socket.received.at(-1).admissionRequestId = requestId;
          }
          await waitForReceive(socket);
          if (expect.decision === 'rejected') {
            const expected = expect.error;
            const sent = socket.sent.find(({ routingId }) => routingId === step.sessionId);
            assert.ok(sent, 'ingress sends an Error frame');
            const { header, payload } = decodeServerSentFrame(sent);
            assert.equal(header.kind, connector.ZlinkStreamMessageKind[expected.kind]);
            assert.equal(header.name, expected.packetName);
            assert.equal(String(header.requestSeq), expected.requestSeq);
            const rawFrame = streamProtocol.decodeStreamFrame(sent.bytes ?? sent.payload.data());
            assert.deepEqual(
              Object.fromEntries(wire.decodeStreamWireHeader(rawFrame.header).metadata),
              expected.metadata
            );
            assert.deepEqual(Object.fromEntries(header.metadata), {});
            assert.deepEqual(JSON.parse(Buffer.from(payload).toString()), expected.body);
            assert.equal(socket.disconnects.includes(step.sessionId), expected.connectionClosed);
            assert.equal(sessions.includes(step.sessionId), true);
            assert.deepEqual(counts.get(requestId), {
              reservations: expect.permitReservations,
              returns: expect.permitReturns,
              posts: expect.applicationQueuedJobs
            });
            assert.equal(actorCreates.filter((id) => id === requestId).length, expect.actorCreates);
            assert.equal(storeReads.filter((id) => id === requestId).length, 0);
            assert.equal(storeWrites.filter((id) => id === requestId).length, expect.storeWrites);
            assert.equal(handlerCalls.filter((id) => id === requestId).length, expect.handlerCallsForRequest);
            assert.equal(observations.rejections(), 1);
            admission.resetMetrics();
            assert.equal(observations.rejections(), 0);
            assert.equal(observations.inFlight(), expect.inFlight);
          } else if (expect.decision === 'accepted') {
            assert.equal(sessions.includes(step.sessionId), true);
            assert.equal(counts.get(requestId).posts, 1);
          }
          if (enqueueRejected && requestId === 'a') {
            // Posting fails synchronously in Node. The real permit records
            // the accepted ingress state immediately before that failure.
            assert.deepEqual(beforeEnqueueRejected, [expect.inFlight, expect.heldPermits]);
            assert.equal(handlerCalls.length, expect.handlerCalls);
            continue;
          }
        } else {
          const request = requests.get(requestId);
          if (action === 'handlerStart') {
            request.start.resolve();
            await waitForCondition(() => handlerCalls.includes(requestId), 'authentication handler start');
          } else if (action === 'clientTimeout') {
            assert.equal(await clientResult, connector.ZlinkStreamErrorCode.RequestTimeout);
          } else if (action === 'await') {
            request.startWork.resolve();
            await clock.flush();
          } else if (action === 'terminal') {
            const { reason } = step;
            if (reason === 'cancellation') {
              runtime.markDisconnected(request.step.sessionId);
            } else if (reason === 'shutdown') {
              // Shut down the owning listener with its callback still blocked.
              // The second registered listener uses the same node admission.
              shutdown ??= runtime.dispose();
            } else if (reason !== 'enqueueRejected') {
              request.end.resolve(reason);
              if (reason === 'replySuccess' || reason === 'replyFailure') {
                await request.replied.promise;
              } else {
                await request.finished.promise;
              }
            }
            await clock.flush();
            assert.equal(expect.leaseReturns, 1);
            assert.equal(observations.inFlight(), 0, 'the terminal returned exactly one slot');
            if (reason === 'replySuccess' || reason === 'replyFailure') {
              const sent = socket.sent.find(({ routingId }) => routingId === request.step.sessionId);
              const { header } = decodeServerSentFrame(sent);
              assert.equal(header.kind, connector.ZlinkStreamMessageKind[
                reason === 'replySuccess' ? 'Response' : 'Error']);
              assert.equal(header.metadata.has(loginAdmission.contract.retryMetadataKey), false);
              assert.equal(runtime.findSession(request.step.sessionId).context.dispatchHeader.name,
                request.step.packetName);
            }
          }
        }
        assert.equal(observations.inFlight(), expect.inFlight, `${action} ${requestId} in-flight`);
        assert.equal(heldPermits(), expect.heldPermits, `${action} ${requestId} held permits`);
        assert.equal(handlerCalls.length, expect.handlerCalls, `${action} ${requestId} handlers`);
        if (action === 'terminal' && step.reason === 'shutdown' &&
          steps[steps.indexOf(step) + 1]?.action === 'receive') {
          runtime = startListener();
        }
      }
    } finally {
      for (const request of requests.values()) {
        request.start.resolve();
        request.startWork.resolve();
        request.end.resolve();
        request.releaseCallback.resolve();
      }
      await client?.close();
      await Promise.all([shutdown, ...listeners.map((listener) => listener.dispose())]);
      assert.equal(observations.inFlight(), 0, 'callback and cancellation overlap returns each slot once');
      admission?.dispose();
    }
  });
}

test('login admission validates STREAM settings before startup', (t) => {
  let effectiveProcessors = 2n;
  t.mock.method(processorCount, 'nodeEffectiveProcessorCount', () => effectiveProcessors);
  const options = { authenticationPacketName: 'Login' };
  const network = { bindHost: '127.0.0.1' };
  const registration = toStreamNodeMap({
    a: options,
    b: { ...options, maxConcurrentAuthentications: 16, authenticationRetryDelayMs: 500 }
  }, network);
  assert.equal(registration.get('a').maxConcurrentAuthentications, 16);
  assert.equal(registration.get('a').authenticationRetryDelayMs, 500);
  for (const key of ['maxConcurrentAuthentications', 'authenticationRetryDelayMs']) {
    for (const value of [0, -1, 1.5, 2_147_483_648, Infinity, null]) {
      assert.throws(() => toStreamNodeMap({ a: { ...options, [key]: value } }, network), /1\.\.2147483647/);
    }
    assert.throws(() => toStreamNodeMap({ a: options, b: { ...options, [key]: 1 } }, network), /must match/);
    assert.equal(toStreamNodeMap({ a: { [key]: 2_147_483_647 } }, network).get('a')[key], 2_147_483_647);
  }
  assert.throws(() => toStreamNodeMap({ a: options, b: {} }, network), /must match/);
  assert.throws(() => toStreamNodeMap({ a: options, b: { authenticationPacketName: 'Other' } }, network), /must match/);
  assert.throws(() => toStreamNodeMap({ a: { maxConcurrentAuthentications: 0 } }, network), /1\.\.2147483647/);
  effectiveProcessors = 2_147_483_647n;
  assert.equal(normalizeStreamAuthenticationAdmission(options).maxConcurrentAuthentications, 2_147_483_647);
});

test('login admission default uses the runtime affinity and cgroup quota', (t) => {
  t.mock.method(require('node:os'), 'availableParallelism', () => 4);
  const fs = require('node:fs');
  const original = fs.readFileSync.bind(fs);
  let quota = '200000 100000';
  t.mock.method(fs, 'readFileSync', (path, ...args) =>
    path === '/sys/fs/cgroup/cpu.max' ? quota : original(path, ...args));
  const options = { authenticationPacketName: 'Login' };
  assert.equal(normalizeStreamAuthenticationAdmission(options).maxConcurrentAuthentications, 16);
  quota = '800000 100000';
  assert.equal(normalizeStreamAuthenticationAdmission(options).maxConcurrentAuthentications, 32);
});

test('login admission lease returns its slot once', () => {
  const admission = new ZLinkAuthenticationAdmission(
    normalizeStreamAuthenticationAdmission({
      authenticationPacketName: 'Login',
      maxConcurrentAuthentications: 1
    })
  );
  const release = admission.tryAcquire();
  assert.equal(typeof release, 'function');
  release();
  release();
  assert.equal(typeof admission.tryAcquire(), 'function');
  assert.equal(admission.tryAcquire(), undefined, 'a repeated release must not raise the limit');
});
