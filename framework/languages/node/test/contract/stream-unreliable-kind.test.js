const assert = require('node:assert/strict');
const test = require('node:test');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');

// Server receive side of an Unreliable (kind 6) packet (spec stream-connector 32 §4.5, §5.1, §5.6):
// it takes the Send handler path with channel and binding generation from the header, the same
// generation decision as the UDP prefix; on a UDP connection kind 6 is a decode error whether or
// not the Core prefix is present; a session whose ConnectionReady is late waits alone.

function unreliableHeader({ channel = 0, generation = 0, slot, name = 'Move' } = {}) {
  return streamProtocol.encodeStreamHeader({
    kind: streamProtocol.ZLinkStreamMessageKind.Unreliable,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: slot === undefined ? 0 : streamProtocol.ZLinkStreamHeaderFlags.HasActorSlot,
    name,
    metadata: new Map(),
    actorSlot: slot,
    channel,
    bindingGeneration: generation
  });
}

function sendHeader(name = 'Move', actorSlot) {
  return streamProtocol.encodeStreamHeader({
    kind: streamProtocol.ZLinkStreamMessageKind.Send,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: 0,
    name,
    metadata: new Map(),
    actorSlot
  });
}

function message(bytes) {
  const payload = new Uint8Array(bytes);
  return {
    data() { return payload; },
    size() { return payload.byteLength; },
    toBytes() { return new Uint8Array(payload); },
    getString() { return new TextDecoder().decode(payload); },
    close() {}
  };
}

class FakeSocket {
  constructor() {
    this.received = [];
    this.disconnects = [];
    this.sendTimeoutMs = 0;
    this.sendHighWaterMark = 0;
    this.maxMessageSize = 64 * 1024;
  }
  recvPacket(packet) {
    const next = this.received.shift();
    if (next === undefined) return false;
    packet.current = next;
    return true;
  }
  onSendReady() {}
  send() { return true; }
  async submit() {}
  disconnectPeer(rid) { this.disconnects.push(rid); }
  emit(routingId, header, body, unreliable) {
    this.received.push({ routingId, header: message(header), body: message(Buffer.from(body)), unreliable });
  }
  async dispose() {}
  async bindActor() {}
  async unbindActor() {}
  sendBoundActor() { return true; }
}

class FakePacket {
  get routingId() { return this.current?.routingId ?? null; }
  get header() { return this.current?.header ?? null; }
  get body() { return this.current?.body ?? null; }
  get unreliable() { return this.current?.unreliable; }
  close() { this.current = undefined; }
}

function createRuntime(socket, events, metrics, onError, initializeSession, liveness) {
  const readyPoller = {
    wait() { return true; },
    waitForReadable() { return new Promise((resolve) => setImmediate(() => resolve(true))); },
    wake() {},
    markDrained() {},
    dispose() {}
  };
  return new framework.ZLinkStreamSessionNodeRuntime({
    socket,
    readablePoller: readyPoller,
    createPacket: () => new FakePacket(),
    applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
    ...liveness,
    metrics,
    onError,
    headerDecoder: (header) => ({ name: header.getString() }),
    sessionFactory(context) {
      initializeSession?.(context);
      return {
        context,
        async onDispatch(header, payload) {
          events.push(['dispatch', context.sessionId, header.packetName, payload.decode()]);
        },
        async onConnected() { events.push(['connected', context.sessionId]); },
        async onDisconnected() { events.push(['disconnected', context.sessionId]); }
      };
    }
  });
}

async function until(predicate, label, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`timeout waiting for ${label}`);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

const settle = () => new Promise((resolve) => setTimeout(resolve, 100));

test('kind 6 on TCP reaches the Send handler', async () => {
  const socket = new FakeSocket();
  const events = [];
  const runtime = createRuntime(socket, events);
  runtime.start();
  runtime.markConnected('a', 'tcp://local', 'tcp://remote');
  socket.emit('a', unreliableHeader({ channel: 7 }), JSON.stringify('payload'));
  await until(() => events.some(([kind]) => kind === 'dispatch'), 'dispatch');
  assert.deepEqual(events.find(([kind]) => kind === 'dispatch'), ['dispatch', 'a', 'Move', 'payload']);
  assert.deepEqual(socket.disconnects, []);
  await runtime.dispose();
});

test('kind 6 with a stale or unknown binding generation is dropped and counted, connection stays', async () => {
  const socket = new FakeSocket();
  const events = [];
  const counted = [];
  const runtime = createRuntime(socket, events, {
    count(name, value, tags) { counted.push([name, tags?.reason]); },
    change() {}
  });
  runtime.start();
  runtime.markConnected('a', 'tcp://local', 'tcp://remote');
  // A slot the session never bound has no generation, so generation 5 differs.
  socket.emit('a', unreliableHeader({ slot: 9, generation: 5 }), JSON.stringify('stale'));
  socket.emit('a', unreliableHeader({ channel: 1 }), JSON.stringify('current'));
  await until(() => events.some(([kind]) => kind === 'dispatch'), 'dispatch');
  await settle();
  assert.deepEqual(events.filter(([kind]) => kind === 'dispatch').map((event) => event[3]), ['current']);
  assert.ok(counted.some(([, reason]) => reason === 'stale_binding'));
  assert.deepEqual(socket.disconnects, []);
  await runtime.dispose();
});

test('kind 6 on a UDP connection is a decode error with or without the Core prefix', async () => {
  for (const prefix of [undefined, { channel: 1, sequence: 1, bindingGeneration: 0 }]) {
    const socket = new FakeSocket();
    const events = [];
    const runtime = createRuntime(socket, events);
    runtime.start();
    runtime.markConnected('a', 'udp://local', 'udp://remote');
    socket.emit('a', unreliableHeader({ channel: 1 }), JSON.stringify('x'), prefix);
    await until(() => events.some(([kind]) => kind === 'disconnected') || socket.disconnects.length > 0,
      `connection closed (prefix ${prefix !== undefined})`);
    assert.equal(events.some(([kind]) => kind === 'dispatch'), false);
    await runtime.dispose();
  }
});

test('Send with the Core UDP prefix still goes through the same generation decision', async () => {
  const socket = new FakeSocket();
  const events = [];
  const counted = [];
  const runtime = createRuntime(socket, events, {
    count(name, value, tags) { if (tags?.reason === 'stale_binding') counted.push([name, value]); },
    change() {}
  }, undefined, (context) => context.bindLocal({ actorId: 'A' }, 'token', 9, 3));
  runtime.start();
  try {
    runtime.markConnected('a', 'udp://local', 'udp://remote');
    socket.emit('a', sendHeader('Move', 9), JSON.stringify('stale'), {
      channel: 2, sequence: 1, bindingGeneration: 5
    });
    socket.emit('a', sendHeader(), JSON.stringify('prefixed'), {
      channel: 2, sequence: 2, bindingGeneration: 0
    });
    await until(() => events.some((event) => event[3] === 'prefixed'), 'valid UDP Send');
    assert.deepEqual(events.filter(([kind]) => kind === 'dispatch').map((event) => event[3]), ['prefixed']);
    assert.deepEqual(counted, [['zlink.stream.unreliable.dropped', 1]]);
    assert.deepEqual(socket.disconnects, []);
  } finally {
    await runtime.dispose();
  }
});

test('an unknown transport scheme in ConnectionReady closes only that session', async () => {
  const socket = new FakeSocket();
  const events = [];
  const errors = [];
  const runtime = createRuntime(socket, events, undefined, (error) => errors.push(error));
  runtime.start();
  runtime.markConnected('bad', 'carrier-pigeon://local', 'x');
  runtime.markConnected('good', 'tcp://local', 'tcp://remote');
  socket.emit('good', sendHeader(), JSON.stringify('ok'));
  await until(() => events.some(([kind, id]) => kind === 'dispatch' && id === 'good'), 'good dispatch');
  await until(() => events.some(([kind, id]) => kind === 'disconnected' && id === 'bad'), 'bad closed');
  assert.equal(runtime.findSession('good')?.stream.shutdownTransportClosed, false);
  await runtime.dispose();
});

test('a session whose ConnectionReady is late waits alone; other sessions keep receiving', async (t) => {
  const socket = new FakeSocket();
  const events = [];
  const runtime = createRuntime(socket, events);
  t.after(() => runtime.dispose());
  runtime.start();
  runtime.markConnected('fast', 'tcp://local', 'tcp://remote');
  socket.emit('late', sendHeader(), JSON.stringify('late-1'));
  socket.emit('late', unreliableHeader({ channel: 1 }), JSON.stringify('late-2'));
  socket.emit('fast', sendHeader(), JSON.stringify('fast-1'));
  socket.emit('fast', unreliableHeader({ channel: 2 }), JSON.stringify('fast-2'));
  await until(() => events.filter(([kind, id]) => kind === 'dispatch' && id === 'fast').length === 2, 'fast dispatches');
  assert.deepEqual(events.filter(([, id]) => id === 'late'), []);
  runtime.markConnected('late', 'tcp://local', 'tcp://remote');
  await until(() => events.filter(([kind, id]) => kind === 'dispatch' && id === 'late').length === 2, 'late dispatches');
  assert.deepEqual(events.filter(([, id]) => id === 'late'), [
    ['connected', 'late'],
    ['dispatch', 'late', 'Move', 'late-1'],
    ['dispatch', 'late', 'Move', 'late-2']
  ]);
  assert.deepEqual(socket.disconnects, []);
});

for (const terminal of ['disconnect', 'dispose', 'drain', 'timeout', 'unknown transport']) {
  test(`a pending ConnectionReady releases queued packets on ${terminal}`, { timeout: 3000 }, async (t) => {
    const socket = new FakeSocket();
    const events = [];
    const errors = [];
    const queue = new ApplicationJobQueue(
      resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 4n })
    );
    let expire;
    let now = 0;
    const liveness = {
      applicationJobQueue: queue,
      ...(terminal === 'timeout' && {
        livenessClock: {
          now: () => now,
          setTimer(callback, delayMs) {
            assert.equal(delayMs, 5000);
            expire = callback;
            return callback;
          },
          clearTimer() {}
        }
      })
    };
    let finishClose;
    if (terminal === 'unknown transport') {
      socket.submit = () => new Promise((resolve) => { finishClose = resolve; });
      t.after(() => finishClose?.());
    }
    const runtime = createRuntime(socket, events, undefined, (error) => errors.push(error), undefined, liveness);
    t.after(() => runtime.dispose());
    runtime.start();
    socket.emit('pending', unreliableHeader({ channel: 1 }), JSON.stringify('pending-1'));
    socket.emit('pending', sendHeader(), JSON.stringify('pending-2'));
    await until(() => queue.snapshot().queuedApplicationJobs === 2n && socket.received.length === 0, 'queued packets');
    assert.equal(runtime.findSession('pending'), undefined);
    if (terminal === 'disconnect') runtime.markDisconnected('pending');
    if (terminal === 'dispose') await runtime.dispose();
    if (terminal === 'drain') await runtime.drainCloseSessions();
    if (terminal === 'unknown transport') {
      runtime.markConnected('pending', 'unknown://local', 'unknown://remote');
      await until(() => finishClose !== undefined, 'blocked closing frame');
      // Ingress can already own a packet when applying pending monitor metadata closes the Session.
      const session = runtime.findSession('pending');
      const released = new Promise((resolve) => {
        session.enqueuePacket(
          message(Buffer.from(JSON.stringify('arrived during close'))),
          streamProtocol.decodeStreamHeader(sendHeader()),
          { close: resolve }
        );
      });
      await released;
      assert.deepEqual(events, []);
      assert.equal(session.shutdownSnapshot().serialClosed, true);
      finishClose();
      await until(() => events.some(([kind]) => kind === 'disconnected'), 'pending session closed');
      assert.deepEqual(events, [['disconnected', 'pending']]);
    } else {
      if (terminal === 'timeout') {
        now = 5000;
        expire();
      }
      assert.deepEqual(events, []);
    }
    assert.equal(queue.snapshot().queuedApplicationJobs, 0n);
    if (terminal === 'timeout') {
      assert.deepEqual(errors, []);
      assert.deepEqual(socket.disconnects, ['pending']);
    }
  });
}
