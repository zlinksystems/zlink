'use strict';

const assert = require('node:assert/strict');
const { once } = require('node:events');
const path = require('node:path');
const test = require('node:test');
const { Worker } = require('node:worker_threads');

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

/** Holds `count` large replies for a Client that does not read, and another Client. */
async function startWaitingReplies(t, count, options) {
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
  release.resolve();
  assert.deepEqual(await ask(-1), { id: -1 });
  assert.deepEqual(reader.replies, []);
  return { host, reader, ask, order };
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
  const shutdown = host.shutdown({ deadlineMs: UNREACHED_TIMEOUT_MS });
  reader.resume();
  await reader.done;
  await shutdown;
  assert.deepEqual(reader.replies, allReplies(order));
});

test('Shutdown drops the replies that still wait at its deadline and records each one', async (t) => {
  const report = t.mock.method(ZLinkDispatchErrorReporter.prototype, 'report');
  const { host } = await startWaitingReplies(t, 16);
  await host.shutdown({ deadlineMs: 300 });
  const records = report.mock.calls.map((call) => call.arguments[0]);
  assert.ok(records.length > 0 && records.length <= 16);
  for (const { reason, action } of records)
    assert.deepEqual([reason, action], ['shutdown', 'drop']);
});

test('Waiting replies of a Client that disconnects are dropped and each one is recorded', async (t) => {
  const report = t.mock.method(ZLinkDispatchErrorReporter.prototype, 'report');
  const { host, reader } = await startWaitingReplies(t, 16);
  reader.disconnect();
  while (report.mock.callCount() === 0) await new Promise((resolve) => setTimeout(resolve, 5));
  await host.shutdown({ deadlineMs: UNREACHED_TIMEOUT_MS });
  for (const { arguments: [record] } of report.mock.calls)
    assert.deepEqual([record.reason, record.action], ['stale_target', 'drop']);
});

test('Replies that wait past the request deadline arrive as DeadlineExceeded', async (t) => {
  const realNow = performance.now.bind(performance);
  let passedMs = 0;
  t.mock.method(performance, 'now', () => realNow() + passedMs);
  const report = t.mock.method(ZLinkDispatchErrorReporter.prototype, 'report');
  const { reader, order } = await startWaitingReplies(t, 16, {
    deadlineUnixMs: Date.now() + 30_000
  });
  passedMs = 32_000;
  while (report.mock.callCount() === 0) await new Promise((resolve) => setTimeout(resolve, 5));
  const replaced = report.mock.callCount();
  reader.resume();
  await reader.done;
  const { DeadlineExceeded } = framework.ZLinkFrameworkErrorKind;
  assert.deepEqual(
    reader.replies,
    allReplies(order).map((reply, index) =>
      index < 16 - replaced ? reply : { id: reply.id, failed: DeadlineExceeded }
    )
  );
  assert.equal(report.mock.callCount(), replaced);
});

test('A connection that takes no reply for 60 seconds is ended and its Client connects again', async (t) => {
  const realNow = performance.now.bind(performance);
  let passedMs = 0;
  t.mock.method(performance, 'now', () => realNow() + passedMs);
  const report = t.mock.method(ZLinkDispatchErrorReporter.prototype, 'report');
  const { reader, ask } = await startWaitingReplies(t, 16);
  // A reply that still leaves starts the 60 seconds again.
  while (report.mock.callCount() === 0) {
    passedMs += 60_000;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  for (const { arguments: [record] } of report.mock.calls)
    assert.deepEqual([record.reason, record.action], ['stale_target', 'drop']);
  assert.deepEqual(await ask(-2), { id: -2 });
  reader.resume();
  await reader.done;
  assert.equal((await reader.ask()).failed, undefined);
});
