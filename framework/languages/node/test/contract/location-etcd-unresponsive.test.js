const assert = require('node:assert/strict');
const { execFile } = require('node:child_process');
const { once } = require('node:events');
const http2 = require('node:http2');
const net = require('node:net');
const test = require('node:test');
const { setTimeout: delay } = require('node:timers/promises');
const { promisify } = require('node:util');
const grpc = require('@grpc/grpc-js');
const { ZLinkEtcdLocationStore } = require('../../packages/framework-locations-etcd/dist');
const { protoDefinition } = require('../../packages/framework-locations-etcd/dist/internal/client');
const { encodeClock } = require('../../packages/framework-locations-etcd/dist/internal/encoding');
const execFileAsync = promisify(execFile);

const key = { value: 'probe' };
const now = () => performance.now();

async function fixture(t, mode = 'forward', operationTimeoutMs = 2000) {
  const server = new grpc.Server();
  const definitions = grpc.loadPackageDefinition(protoDefinition()).etcdserverpb;
  const state = { mode, connections: [], writes: 0, dropWrite: false, holdRead: false };
  server.addService(definitions.KV.service, {
    txn(call, callback) {
      const header = { cluster_id: '1', revision: '7' };
      if (call.request.compare.length > 0) {
        state.writes++;
        if (state.dropWrite) state.connections[0].drop = true;
        callback(null, { header, succeeded: true });
        return;
      }
      const response = {
        header,
        responses: call.request.success.map((_, index) => ({
          response_range: {
            kvs: index === 0 ? [{ value: encodeClock(1n), mod_revision: '7' }] : []
          }
        }))
      };
      if (state.holdRead) {
        state.holdRead = false;
        state.heldRead = () => callback(null, response);
      } else callback(null, response);
    }
  });
  const port = await new Promise((resolve, reject) =>
    server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (error, bound) =>
      error ? reject(error) : resolve(bound)
    )
  );
  const proxy = net.createServer((socket) => {
    const peer = {
      socket,
      start: now(),
      last: 0,
      pings: [],
      headers: 0,
      drop: state.mode !== 'forward'
    };
    state.connections.push(peer);
    socket.on('error', () => socket.destroy());
    socket.once('close', () => {
      peer.closed = now();
      peer.upstream?.destroy();
    });
    let preface = 24;
    let frames = Buffer.alloc(0);
    socket.on('data', (bytes) => {
      const skip = Math.min(preface, bytes.length);
      preface -= skip;
      frames = Buffer.concat([frames, bytes.subarray(skip)]);
      while (frames.length >= 9) {
        const size = 9 + frames.readUIntBE(0, 3);
        if (frames.length < size) break;
        if (frames[3] === 6 && frames[4] === 0) {
          peer.pings.push(now());
          if (peer.mismatchAck) {
            socket.write(
              Buffer.from([0, 0, 8, 6, 1, 0, 0, 0, 0, 119, 114, 111, 110, 103, 33, 33, 33])
            );
          }
        }
        if (frames[3] === 1) peer.headers++;
        frames = frames.subarray(size);
      }
      if (!peer.drop) peer.upstream.write(bytes);
    });
    if (peer.drop) {
      if (state.mode === 'partial') {
        // An incomplete SETTINGS frame must not extend the setup deadline.
        const partial = setTimeout(() => socket.write(Buffer.from([0, 0, 6, 4])), 6000);
        socket.once('close', () => clearTimeout(partial));
      }
      state.mode = 'forward';
      state.onConnection?.(peer);
      return;
    }
    state.onConnection?.(peer);
    const upstream = net.connect(port, '127.0.0.1');
    peer.upstream = upstream;
    upstream.on('error', () => socket.destroy());
    upstream.once('close', () => socket.destroy());
    upstream.on('data', (bytes) => {
      if (peer.drop) return;
      peer.last = now();
      socket.write(bytes);
    });
  });
  proxy.listen(0, '127.0.0.1');
  await once(proxy, 'listening');
  const store = new ZLinkEtcdLocationStore({
    endpoints: [`http://127.0.0.1:${proxy.address().port}`],
    namespace: 'unresponsive',
    operationTimeoutMs
  });
  t.after(async () => {
    try {
      await store.dispose();
    } finally {
      for (const peer of state.connections) peer.socket.destroy();
      server.forceShutdown();
      if (proxy.listening) await new Promise((resolve) => proxy.close(resolve));
    }
  });
  return { store, state, endpoint: `http://127.0.0.1:${proxy.address().port}` };
}

test('etcd drains in-flight calls after a NO_ERROR GOAWAY', async (t) => {
  let markGoaway;
  const goawayProcessed = new Promise((resolve) => {
    markGoaway = resolve;
  });
  const connectHttp2 = http2.connect;
  t.mock.method(http2, 'connect', function (...args) {
    const session = connectHttp2.apply(this, args);
    session.once('goaway', () => queueMicrotask(markGoaway));
    return session;
  });
  const { store, state } = await fixture(t);
  state.holdRead = true;
  const heldRead = store.read(key);
  const deadline = now() + 2000;
  while (state.heldRead === undefined && now() < deadline) await delay(10);
  assert.equal(typeof state.heldRead, 'function', 'the first read is in flight');
  const [drainingPeer] = state.connections;
  drainingPeer.socket.write(
    Buffer.from([0, 0, 8, 7, 0, 0, 0, 0, 0, 127, 255, 255, 255, 0, 0, 0, 0])
  );
  await goawayProcessed;
  assert.equal(drainingPeer.closed, undefined, 'the draining connection stays open for its call');

  const replacementRead = store.read(key);
  await waitFor(
    () => state.connections.length === 2 && state.connections[1].headers > 0,
    5000,
    'the replacement connection receives request HEADERS'
  );
  assert.equal((await replacementRead).kind, 'missing');
  assert.equal(state.connections.length, 2, 'a new connection serves calls after GOAWAY');

  state.heldRead();
  assert.equal((await heldRead).kind, 'missing');
  if (drainingPeer.closed === undefined) await closeWithin(drainingPeer, 5000);
  assert.ok(drainingPeer.closed !== undefined, 'the drained connection closes after its call');
});

test('etcd closes immediately after an error GOAWAY', async (t) => {
  const { store, state } = await fixture(t, 'forward', 5000);
  state.holdRead = true;
  const heldRead = store.read(key);
  await waitFor(() => state.heldRead !== undefined, 2000, 'the read is in flight');
  const [peer] = state.connections;
  const started = now();
  const failed = assert.rejects(heldRead, /Location Store operation failed/);
  peer.socket.write(Buffer.from([0, 0, 8, 7, 0, 0, 0, 0, 0, 127, 255, 255, 255, 0, 0, 0, 2]));
  await Promise.all([closeWithin(peer, 2000), failed]);
  assert.ok(peer.closed !== undefined, 'the connection closes after error GOAWAY');
  assert.ok(peer.closed - started < 2000, 'the connection closes before the call deadline');
});

async function waitFor(predicate, timeout, message) {
  const deadline = now() + timeout;
  while (!predicate() && now() < deadline) await delay(10);
  assert.ok(predicate(), message);
}

async function closeWithin(peer, timeout) {
  await once(peer.socket, 'close', { signal: AbortSignal.timeout(timeout) });
}

async function probe(store) {
  try {
    const result = await store.read(key);
    assert.equal(result.kind, 'missing');
    return now();
  } catch (error) {
    assert.equal(error.message, 'Location Store operation failed');
    return undefined;
  }
}

async function recover(store, deadline) {
  const calls = [];
  let success;
  while (now() < deadline && success === undefined) {
    calls.push(
      probe(store).then((time) => {
        success ??= time;
      })
    );
    await delay(1000);
  }
  await Promise.all(calls);
  assert.ok(success <= deadline, 'a new read succeeded within the recovery bound');
}

test('idle etcd sends no PING until a new read starts', { timeout: 16000 }, async (t) => {
  const { store, state } = await fixture(t);
  await store.read(key);
  const [peer] = state.connections;
  await delay(11000);
  assert.equal(peer.pings.length, 0);
  const start = now();
  await store.read(key);
  assert.equal(peer.pings.length, 1);
  assert.ok(peer.pings[0] - start < 500);
});

test('etcd keeps the PING deadline when the ACK payload does not match', { timeout: 22000 }, async (t) => {
  const { store, state } = await fixture(t, 'forward', 15000);
  await store.read(key);
  const [peer] = state.connections;
  peer.drop = true;
  peer.mismatchAck = true;
  const request = probe(store);
  const pingDeadline = now() + 14000;
  while (peer.pings.length === 0 && peer.closed === undefined && now() < pingDeadline)
    await delay(25);
  assert.equal(peer.pings.length, 1, 'the connection sends PING before the observation deadline');
  const pingStart = peer.pings[0];
  await once(peer.socket, 'close');
  await request;
  assert.equal(peer.pings.length, 1);
  assert.ok(peer.closed - pingStart >= 2500);
  assert.ok(peer.closed - pingStart <= 3500);
});

test('an idle etcd store does not keep the process alive after a read', async (t) => {
  const { endpoint } = await fixture(t);
  const dist = require.resolve('../../packages/framework-locations-etcd/dist');
  const childScript = `
    process.exitCode = 1;
    const { ZLinkEtcdLocationStore } = require(process.argv[1]);
    const store = new ZLinkEtcdLocationStore({
      endpoints: [process.argv[2]],
      namespace: 'unref'
    });
    store.read({ value: 'probe' }).then((result) => {
      if (result.kind === 'missing') process.exitCode = 0;
    });
  `;
  await execFileAsync(
    process.execPath,
    ['-e', childScript, dist, endpoint],
    { timeout: 5000, windowsHide: true }
  );
});

for (const serial of [true, false]) {
  test(`etcd detects lost traffic during ${serial ? 'serial' : 'overlapping'} reads`, {
    timeout: 22000
  }, async (t) => {
    const { store, state } = await fixture(t, 'forward', serial ? 500 : 3000);
    await store.read(key);
    const [peer] = state.connections;
    peer.drop = true;
    if (serial) {
      const deadline = peer.last + 16000;
      let success;
      while (now() < deadline && success === undefined) {
        if (deadline - now() <= 500) break;
        success = await probe(store);
        if (success === undefined) await delay(Math.min(1000, deadline - now()));
      }
      assert.ok(success !== undefined && success <= deadline);
    } else await recover(store, peer.last + 16000);
    assert.equal(peer.pings.length, 1);
    assert.ok(peer.pings[0] - peer.last >= 9900);
    assert.ok(peer.closed - peer.pings[0] >= 2500);
    assert.ok(peer.closed - peer.last <= 14000);
  });
}

for (const mode of ['silent', 'partial']) {
  test(`etcd limits HTTP/2 preparation with ${mode} input`, { timeout: 21000 }, async (t) => {
    const { store, state } = await fixture(t, mode);
    let acceptPeer;
    const peerAccepted = new Promise((resolve) => {
      acceptPeer = resolve;
    });
    state.onConnection = (peer) => {
      state.onConnection = undefined;
      acceptPeer(peer);
    };
    let markConnected;
    const clientConnected = new Promise((resolve) => {
      markConnected = resolve;
    });
    let markPartial;
    const partialReceived = new Promise((resolve) => {
      markPartial = resolve;
    });
    const dial = net.Socket.prototype.connect;
    const dialMock = t.mock.method(net.Socket.prototype, 'connect', function (...args) {
      dialMock.mock.restore();
      this.once('connect', () => queueMicrotask(markConnected));
      if (mode === 'partial') this.once('data', () => queueMicrotask(markPartial));
      return dial.apply(this, args);
    });
    const baseNow = Date.now();
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: baseNow });
    t.mock.method(performance, 'now', () => Date.now() - baseNow);
    try {
      const initial = probe(store);
      const [peer] = await Promise.all([peerAccepted, clientConnected]);
      if (mode === 'partial') {
        t.mock.timers.tick(6000);
        await partialReceived;
        t.mock.timers.tick(6999);
      } else {
        t.mock.timers.tick(12999);
      }
      await new Promise(setImmediate);
      assert.equal(peer.closed, undefined, 'connection stays open before the 13s setup deadline');
      const closed = once(peer.socket, 'close');
      t.mock.timers.tick(1);
      await closed;
      await initial;
      assert.equal(peer.pings.length, 0);
      assert.ok(peer.closed - peer.start >= 12900);
      assert.ok(peer.closed - peer.start < 13500);
      t.mock.timers.tick(1000);
    } finally {
      t.mock.timers.reset();
    }
    assert.equal((await store.read(key)).kind, 'missing');
  });
}

test('etcd never replays a write after losing its reply', { timeout: 22000 }, async (t) => {
  const { store, state } = await fixture(t);
  state.dropWrite = true;
  await assert.rejects(
    store.write({
      conditions: [],
      mutations: [{ kind: 'put', key, bytes: Buffer.from('value') }]
    }),
    /Location Store operation failed/
  );
  await recover(store, state.connections[0].last + 16000);
  assert.equal(state.writes, 1);
});

test('etcd recovers after 60 seconds of unanswered TCP attempts', { timeout: 73000 }, async (t) => {
  const { store, state } = await fixture(t);
  await store.read(key);
  const [peer] = state.connections;
  peer.drop = true;
  const dial = net.Socket.prototype.connect;
  const attempts = [];
  const port = peer.socket.localPort;
  // A listening TCP proxy cannot suppress SYN ACK. Hold only its outbound client dials.
  const mock = t.mock.method(net.Socket.prototype, 'connect', function (...args) {
    const options = Array.isArray(args[0]) ? args[0][0] : args[0];
    if (options.port !== port) return dial.apply(this, args);
    const attempt = { start: now() };
    attempts.push(attempt);
    this.once('close', () => {
      attempt.end = now();
    });
    return this;
  });
  t.after(() => mock.mock.restore());
  const end = now() + 60000;
  const calls = [];
  while (now() < end) {
    calls.push(probe(store));
    await delay(Math.min(1000, end - now()));
  }
  mock.mock.restore();
  await recover(store, now() + 6000);
  assert.ok((await Promise.all(calls)).every((time) => time === undefined));
  assert.ok(attempts.length >= 11);
  for (const attempt of attempts) assert.ok(attempt.end - attempt.start <= 3500);
  assert.ok(peer.closed - peer.last <= 14000);
});
