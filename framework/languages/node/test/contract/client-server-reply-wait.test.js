'use strict';

const assert = require('node:assert/strict');
const { once } = require('node:events');
const net = require('node:net');
const path = require('node:path');
const test = require('node:test');
const { Worker } = require('node:worker_threads');

const { RequestResult } = require('@zlink-systems/zlink');

const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkDispatchErrorReporter
} = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');
const deferred = require('./helpers/deferred.cjs');

const REPLY_BYTES = 1400 * 1024;
const UNREACHED_TIMEOUT_MS = 60_000;

class Ask {
  constructor(id) {
    this.id = id;
  }
}

async function startHost(t, channels) {
  const registration = framework.createFrameworkRegistration({ channels });
  const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
  t.after(() => host.stop());
  await host.start();
  return { host, registration };
}

async function startServer(t, handle) {
  const { host } = await startHost(t, {
    work: {
      server: { bind: 'tcp://127.0.0.1:0' },
      requestHandlers: [{ packetName: 'Ask', handler: { handle } }]
    }
  });
  return { host, endpoint: host.channelRuntime.clientServerServerSocket('work').lastEndpoint };
}

async function startClient(t, endpoint) {
  const { host, registration } = await startHost(t, {
    work: { client: { manualConnections: [endpoint] } }
  });
  const client = new framework.DefaultZLinkChannelClient(registration, host.channelTransport);
  return (id) =>
    client.requestToChannel('work', new Ask(id)).timeout(UNREACHED_TIMEOUT_MS).submit();
}

/** Starts a Client that keeps its connection and reads nothing until `resume()`. */
async function startPausedReader(t, endpoint, options) {
  const gate = new Int32Array(new SharedArrayBuffer(4));
  const paused = deferred();
  const done = deferred();
  const replies = [];
  const answered = deferred();
  const again = 1_000;
  const worker = new Worker(path.join(__dirname, 'fixtures', 'client-server-paused-reader.js'), {
    workerData: {
      endpoint,
      channelName: 'work',
      packetName: 'Ask',
      routingId: 'paused-reader',
      gate,
      ...options
    }
  });
  worker.on('message', (message) => {
    if (message === 'paused') paused.resolve();
    else if (message === 'done') done.resolve();
    else {
      replies.push(message);
      if (message.id === again) answered.resolve(message);
    }
  });
  const wake = (value) => {
    Atomics.store(gate, 0, value);
    Atomics.notify(gate, 0);
  };
  const resume = () => wake(1);
  const exited = once(worker, 'exit');
  t.after(async () => {
    if (Atomics.load(gate, 0) !== 2) {
      resume();
      worker.postMessage('close');
    }
    await exited;
  });
  return {
    replies,
    done: done.promise,
    resume,
    disconnect: () => wake(2),
    ask() {
      worker.postMessage(again);
      return answered.promise;
    },
    pause() {
      worker.postMessage('pause');
      return paused.promise;
    }
  };
}

/** A handler that gives its large replies when `count` requests have arrived. */
function replyTogether(count) {
  const allStarted = deferred();
  let started = 0;
  return async ({ id }) => {
    started += 1;
    if (started === count) allStarted.resolve();
    await allStarted.promise;
    return { id, body: 'x'.repeat(REPLY_BYTES) };
  };
}

test('ClientServer Server and Client in one process finish large replies requested together', async (t) => {
  const { endpoint } = await startServer(t, replyTogether(16));
  const ask = await startClient(t, endpoint);
  const replies = await Promise.all(Array.from({ length: 16 }, (_, id) => ask(id)));
  assert.deepEqual(
    replies.map((reply) => [reply.id, reply.body.length]),
    Array.from({ length: 16 }, (_, id) => [id, REPLY_BYTES])
  );
});

/** Holds `count` large replies until `release()`, for a Client that does not read. */
async function startHeldReplies(t, count, options) {
  const release = deferred();
  const allStarted = deferred();
  const order = [];
  const { host, endpoint } = await startServer(t, async ({ id }) => {
    if (id < 0 || id >= count) return { id };
    order.push(id);
    if (order.length === count) allStarted.resolve();
    await release.promise;
    return { id, body: 'x'.repeat(REPLY_BYTES) };
  });
  const reader = await startPausedReader(t, endpoint, { count, ...options });
  const ask = await startClient(t, endpoint);
  await allStarted.promise;
  await reader.pause();
  return { host, reader, ask, order, release: release.resolve };
}

/** The same with the replies released, so all but the first ones wait for room. */
async function startWaitingReplies(t, count, options) {
  const { host, reader, ask, order, release } = await startHeldReplies(t, count, options);
  release();
  assert.deepEqual(await ask(-1), { id: -1 });
  assert.deepEqual(reader.replies, []);
  assert.ok(waitingReplies(host) > 0);
  return { host, reader, ask, order };
}

/** Counts from job memory, which holds twice the bytes of each waiting reply. */
function waitingReplies(host) {
  return Math.round(host.applicationJobQueue.jobMemoryBytes / (2 * REPLY_BYTES));
}

/** Keeps every later record, and how many replies waited when the first one came. */
function watchRecords(t, host) {
  const watch = { waiting: undefined, outcomes: [] };
  const { report } = ZLinkDispatchErrorReporter.prototype;
  t.mock.method(ZLinkDispatchErrorReporter.prototype, 'report', function (event) {
    watch.waiting ??= waitingReplies(host);
    watch.outcomes.push([event.reason, event.action]);
    report.call(this, event);
  });
  return watch;
}

/** The replies leave in the order in which the Server took the requests. */
const allReplies = (order) => order.map((id) => ({ id, bytes: REPLY_BYTES }));

test('A Client that does not read keeps its replies waiting while the Server answers another Client', async (t) => {
  const { reader, order } = await startWaitingReplies(t, 16);
  reader.resume();
  await reader.done;
  assert.deepEqual(reader.replies, allReplies(order));
});

test('Shutdown sends the waiting replies and does not wait for its deadline', async (t) => {
  const { host, reader, order } = await startWaitingReplies(t, 16);
  const startedAt = performance.now();
  const shutdown = host.shutdown({ deadlineMs: UNREACHED_TIMEOUT_MS });
  reader.resume();
  await reader.done;
  await shutdown;
  assert.ok(performance.now() - startedAt < UNREACHED_TIMEOUT_MS / 2);
  assert.deepEqual(reader.replies, allReplies(order));
});

test('Shutdown drops the replies that still wait at its deadline and records each one', async (t) => {
  const { host } = await startWaitingReplies(t, 16);
  const records = watchRecords(t, host);
  await host.shutdown({ deadlineMs: 300 });
  assert.ok(records.waiting > 0);
  assert.deepEqual(records.outcomes, Array(records.waiting).fill(['shutdown', 'drop']));
  assert.equal(host.applicationJobQueue.jobMemoryBytes, 0);
});

test('Waiting replies of a Client that disconnects are dropped and each one is recorded', async (t) => {
  const { host, reader } = await startWaitingReplies(t, 16);
  const records = watchRecords(t, host);
  reader.disconnect();
  await until(() => host.applicationJobQueue.jobMemoryBytes === 0);
  await host.shutdown({ deadlineMs: UNREACHED_TIMEOUT_MS });
  assert.ok(records.waiting > 0);
  assert.deepEqual(records.outcomes, Array(records.waiting).fill(['stale_target', 'drop']));
});

test('Replies that wait past the request deadline arrive as DeadlineExceeded', async (t) => {
  const realNow = performance.now.bind(performance);
  let passedMs = 0;
  t.mock.method(performance, 'now', () => realNow() + passedMs);
  const report = t.mock.method(ZLinkDispatchErrorReporter.prototype, 'report');
  const { host, reader, order } = await startWaitingReplies(t, 16, {
    deadlineUnixMs: Date.now() + 30_000
  });
  // The next round replaces every reply that waits now.
  const waiting = waitingReplies(host);
  passedMs = 32_000;
  await until(() => report.mock.callCount() > 0);
  assert.equal(report.mock.callCount(), waiting);
  reader.resume();
  await reader.done;
  const { DeadlineExceeded } = framework.ZLinkFrameworkErrorKind;
  assert.deepEqual(
    reader.replies,
    allReplies(order).map((reply, index) =>
      index < 16 - waiting ? reply : { id: reply.id, failed: DeadlineExceeded }
    )
  );
  assert.equal(report.mock.callCount(), waiting);
});

test('A connection that takes no reply for 60 seconds is ended and its Client connects again', async (t) => {
  const realNow = performance.now.bind(performance);
  let passedMs = 0;
  t.mock.method(performance, 'now', () => realNow() + passedMs);
  const report = t.mock.method(ZLinkDispatchErrorReporter.prototype, 'report');
  const { host, reader, ask } = await startWaitingReplies(t, 16);
  // A reply that still leaves starts the 60 seconds again.
  while (report.mock.callCount() === 0) {
    passedMs += 60_000;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  for (const { arguments: [record] } of report.mock.calls)
    assert.deepEqual([record.reason, record.action], ['stale_target', 'drop']);
  assert.equal(host.applicationJobQueue.jobMemoryBytes, 0);
  assert.deepEqual(await ask(-2), { id: -2 });
  const dropped = report.mock.callCount();
  reader.resume();
  await reader.done;
  const failures = reader.replies.flatMap(({ failed }) => (failed === undefined ? [] : [failed]));
  assert.ok(failures.length >= dropped);
  for (const failed of failures)
    assert.ok(failed.startsWith(`RequestError ${RequestResult.NotConnected} `), failed);
  assert.equal((await reader.ask()).failed, undefined);
});

/** One waiting large reply is over this limit. */
function limitJobMemory(host) {
  host.applicationJobQueue.configureJobMemoryLimit(BigInt(REPLY_BYTES) * 20n);
}

async function unusedEndpoint() {
  const server = net.createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address();
  server.close();
  await once(server, 'close');
  return `tcp://127.0.0.1:${port}`;
}

/** Two hosts, each a Client of the other. They start again if another process took a port first. */
async function startHostPair(t, handler) {
  for (;;) {
    const endpoints = [await unusedEndpoint(), await unusedEndpoint()];
    try {
      return await Promise.all(
        endpoints.map((bind, index) =>
          startHost(t, {
            [`work-${index}`]: {
              server: { bind },
              requestHandlers: [{ packetName: 'Ask', handler }]
            },
            [`work-${1 - index}`]: { client: { manualConnections: [endpoints[1 - index]] } }
          })
        )
      );
    } catch (error) {
      if (error.name !== 'BindError') throw error;
    }
  }
}

async function until(predicate) {
  while (!predicate()) await new Promise((resolve) => setTimeout(resolve, 2));
}

test('Replies that alone fill job memory leave when their Client reads, and new requests are received again', async (t) => {
  const { host, reader, ask, order, release } = await startHeldReplies(t, 16);
  const jobs = host.applicationJobQueue;
  limitJobMemory(host);
  release();
  await until(() => jobs.jobMemoryBytes > REPLY_BYTES && jobs.snapshot().capacityWaiters > 0n);
  let answered = false;
  const next = ask(-1).then((reply) => {
    answered = true;
    return reply;
  });
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.equal(answered, false);
  reader.resume();
  await reader.done;
  assert.deepEqual(reader.replies, allReplies(order));
  assert.deepEqual(await next, { id: -1 });
  await until(() => jobs.jobMemoryBytes === 0);
});

test('Two hosts that are Client and Server of each other finish while waiting replies fill both job memories', async (t) => {
  const hosts = await startHostPair(t, { handle: replyTogether(32) });
  const queues = hosts.map(({ host }) => host.applicationJobQueue);
  let bothFull = false;
  for (const [index, { host }] of hosts.entries()) {
    limitJobMemory(host);
    const { addReplyMemory } = queues[index];
    t.mock.method(queues[index], 'addReplyMemory', function (bytes) {
      addReplyMemory.call(this, bytes);
      bothFull ||= queues.every((queue) => queue.jobMemoryBytes > REPLY_BYTES);
    });
  }
  const replies = await Promise.all(
    hosts.flatMap(({ host, registration }, index) => {
      const client = new framework.DefaultZLinkChannelClient(registration, host.channelTransport);
      return Array.from({ length: 16 }, (_, id) =>
        client
          .requestToChannel(`work-${1 - index}`, new Ask(id))
          .timeout(UNREACHED_TIMEOUT_MS)
          .submit()
      );
    })
  );
  assert.deepEqual(
    replies.map((reply) => reply.body.length),
    Array(32).fill(REPLY_BYTES)
  );
  assert.equal(bothFull, true);
  for (const queue of queues) assert.equal(queue.jobMemoryBytes, 0);
});
