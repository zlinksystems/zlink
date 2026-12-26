'use strict';

const assert = require('node:assert/strict');
const { constants: osConstants } = require('node:os');
const test = require('node:test');
const { logs } = require('@opentelemetry/api-logs');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkNodeBackendAdapterFactory
} = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-factory');
const {
  ClientServerReplyQueue,
  ZLinkWaitingReply
} = require('../../packages/framework/dist/runtime/channels/client-server-reply-queue');
const {
  decodeChannelReply
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { ownCompletions } = require('./helpers/completion-poller');

const ACCEPT = undefined;
const refuse = (result, nativeErrno = 0) =>
  Object.assign(new Error('refused'), { result, nativeErrno });
const FULL = refuse(SubmitResult.Backpressured);

/** A queue over a ROUTER whose `answer(rid, token)` gives an error to refuse the reply with. */
function fakeQueue(t, answer) {
  let nowMs = 1_000;
  t.mock.method(performance, 'now', () => nowMs);
  const attempts = [];
  const sent = [];
  const closed = [];
  const disconnected = [];
  const reports = [];
  let writable;
  const router = {
    reply(routingId, replyToken) {
      return {
        message(part) {
          return {
            submit() {
              attempts.push(replyToken);
              const refusal = answer(routingId, replyToken, part);
              if (refusal !== ACCEPT) throw refusal;
              sent.push({ replyToken, part });
            }
          };
        }
      };
    },
    retainReply: (parts) =>
      parts.map((part) => ({
        data: () => part,
        size: () => part.byteLength,
        close: () => closed.push(String(part))
      })),
    setWritableHandler(handler) {
      writable = handler;
    },
    disconnectRoute(routingId, routeGeneration) {
      disconnected.push([routingId, routeGeneration]);
      return routeGeneration === 1n;
    }
  };
  const jobs = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const queue = new ClientServerReplyQueue(
    'work',
    { report: (event) => reports.push(event) },
    jobs
  );
  t.after(() => queue.close());
  const receivedAt = new Date('2026-01-01T00:00:00Z');
  return {
    queue,
    jobs,
    attempts,
    sent,
    closed,
    disconnected,
    reports: () =>
      reports.map(({ correlationId, reason, action }) => [correlationId, reason, action]),
    causes: () => reports.map(({ error }) => error),
    tokens: () => sent.map(({ replyToken }) => replyToken),
    errorKind(token) {
      const { part } = sent.find(({ replyToken }) => replyToken === token);
      try {
        decodeChannelReply(
          [{ data: () => part, close() {} }],
          undefined,
          undefined,
          undefined,
          true
        );
      } catch (error) {
        return error.kind;
      }
      return undefined;
    },
    router,
    writable: () => writable?.(),
    watched: () => writable !== undefined,
    advance: (ms) => {
      nowMs += ms;
    },
    /** Lets the retry timer run at least once. */
    async rounds() {
      const before = attempts.length;
      let empty = false;
      void queue.whenEmpty().then(() => {
        empty = true;
      });
      while (attempts.length === before && !empty)
        await new Promise((resolve) => setTimeout(resolve, 1));
    },
    submit(replyToken, { routingId = 'a', routeGeneration = 1n, deadline = null } = {}) {
      const written = queue.submit(
        {
          router,
          routingId,
          replyToken,
          routeGeneration,
          header: {
            channelName: 'work',
            messageName: 'Ask',
            correlationId: String(replyToken).padStart(32, '0'),
            deadline
          },
          receivedAt,
          receivedAtMs: 1_000
        },
        [Buffer.from(`reply-${replyToken}`)]
      );
      return written;
    }
  };
}

const id = (token) => String(token).padStart(32, '0');

test('Waiting replies leave in order, once each, and nothing is scheduled afterwards', async (t) => {
  let full = true;
  const fake = fakeQueue(t, () => (full ? FULL : ACCEPT));
  const timers = t.mock.method(globalThis, 'setTimeout');
  const told = [];
  for (const token of [1, 2, 3]) {
    const written = fake.submit(token);
    assert.ok(written instanceof ZLinkWaitingReply);
    written.onSent = () => told.push(token);
  }
  assert.deepEqual(fake.attempts, [1]);
  assert.equal(fake.watched(), true);
  await fake.rounds();
  assert.deepEqual(told, []);
  full = false;
  await fake.queue.whenEmpty();
  assert.deepEqual(fake.tokens(), [1, 2, 3]);
  assert.deepEqual(told, [1, 2, 3]);
  assert.deepEqual(fake.reports(), []);
  assert.equal(fake.watched(), false);

  timers.mock.resetCalls();
  assert.equal(fake.submit(4), undefined);
  assert.deepEqual(fake.tokens(), [1, 2, 3, 4]);
  assert.equal(timers.mock.callCount(), 0);
});

test('A writable signal submits at once, but not again before the timer when nothing left', (t) => {
  let full = true;
  const fake = fakeQueue(t, () => (full ? FULL : ACCEPT));
  fake.submit(1);
  fake.writable();
  assert.equal(fake.attempts.length, 2);
  fake.writable();
  assert.equal(fake.attempts.length, 2);
  full = false;
});

test('Replies to another connection and to a reconnected Client do not wait', (t) => {
  const fake = fakeQueue(t, (_rid, token) => (token < 10 ? FULL : ACCEPT));
  fake.submit(1);
  assert.equal(fake.submit(10, { routingId: 'b' }), undefined);
  assert.equal(fake.submit(11, { routeGeneration: 2n }), undefined);
  assert.ok(fake.submit(12) instanceof ZLinkWaitingReply);
  assert.deepEqual(fake.tokens(), [10, 11]);
});

test('A connection whose replies keep coming does not hold back another connection', (t) => {
  let full = true;
  const fake = fakeQueue(t, () => (full ? FULL : ACCEPT));
  const submitNext = (token) => {
    const written = fake.submit(token);
    if (written !== undefined) written.onSent = () => submitNext(token + 1);
  };
  submitNext(1);
  fake.submit(100, { routingId: 'b' });
  full = false;
  fake.writable();
  assert.deepEqual(fake.tokens(), [1, 100]);
  fake.writable();
  assert.deepEqual(fake.tokens(), [1, 100, 2]);
});

test('A reply past its request deadline becomes a DeadlineExceeded reply in its place', async (t) => {
  let full = true;
  const fake = fakeQueue(t, () => (full ? FULL : ACCEPT));
  fake.submit(1);
  fake.submit(2, { deadline: '2026-01-01T09:00:03.5+09:00' });
  fake.submit(3, { deadline: '2025-12-31T23:59:59Z' });
  fake.submit(4, { deadline: 'soon' });
  fake.submit(6, { deadline: '2026-01-01T00:00:03Z' });
  // Only the time that passes after the arrival counts, whatever the wall clock says.
  t.mock.method(Date, 'now', () => Date.parse('2027-01-01T00:00:00Z'));
  fake.advance(4_999);
  await fake.rounds();
  assert.deepEqual(fake.reports(), []);
  fake.advance(501);
  await fake.rounds();
  assert.deepEqual(fake.reports(), [
    [id(2), 'backpressure', 'reply_error'],
    [id(6), 'backpressure', 'reply_error']
  ]);
  assert.deepEqual(fake.closed, ['reply-2', 'reply-6']);
  // One that comes after its deadline is replaced when it has to wait.
  fake.submit(5, { deadline: '2026-01-01T00:00:01Z' });
  assert.equal(fake.reports().length, 3);
  full = false;
  await fake.queue.whenEmpty();
  assert.deepEqual(fake.tokens(), [1, 2, 3, 4, 6, 5]);
  assert.deepEqual(
    fake.sent.map(({ part }) => (Buffer.isBuffer(part) ? 'error' : String(part.data()))),
    ['reply-1', 'error', 'reply-3', 'reply-4', 'error', 'error']
  );
  assert.equal(fake.errorKind(2), framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
  assert.equal(fake.reports().length, 3);
});

test('A reply whose request deadline passes while the one before it leaves is replaced', (t) => {
  let full = true;
  const fake = fakeQueue(t, (_rid, token) => {
    if (full) return FULL;
    if (token === 1) fake.advance(3_000);
    return ACCEPT;
  });
  fake.submit(1);
  fake.submit(2, { deadline: '2026-01-01T00:00:01Z' });
  full = false;
  fake.writable();
  assert.deepEqual(fake.tokens(), [1, 2]);
  assert.equal(fake.errorKind(2), framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
  assert.deepEqual(fake.reports(), [[id(2), 'backpressure', 'reply_error']]);
});

test('A reply that has room leaves unchanged after its request deadline', (t) => {
  const fake = fakeQueue(t, () => ACCEPT);
  fake.advance(60_000);
  assert.equal(fake.submit(1, { deadline: '2026-01-01T00:00:01Z' }), undefined);
  assert.equal(String(fake.sent[0].part), 'reply-1');
  assert.deepEqual(fake.reports(), []);
});

test('A reply whose connection or socket has ended is dropped with one record', async (t) => {
  const { NotConnected, NotFound, Terminated } = SubmitResult;
  for (const [result, reason] of [
    [NotConnected, 'stale_target'],
    [NotFound, 'stale_target'],
    [Terminated, 'shutdown']
  ]) {
    let refusal = FULL;
    const fake = fakeQueue(t, () => refusal);
    fake.submit(1).onSent = () => assert.fail('a dropped reply is not sent');
    refusal = refuse(result);
    await fake.queue.whenEmpty();
    assert.deepEqual(fake.closed, ['reply-1']);
    fake.submit(2);
    assert.deepEqual(fake.reports(), [
      [id(1), reason, 'drop'],
      [id(2), reason, 'drop']
    ]);
    t.mock.restoreAll();
  }
});

test('A reply that Core refuses for another reason is answered with a small error and one record', async (t) => {
  const { InvalidArgument, OutOfMemory } = SubmitResult;
  const { InternalFailure, Rejected } = framework.ZLinkFrameworkErrorKind;
  for (const [refusal, kind] of [
    [refuse(OutOfMemory), InternalFailure],
    [refuse(InvalidArgument, osConstants.errno.EMSGSIZE), Rejected]
  ]) {
    const once = [[id(1), 'reply_path_missing', 'reply_error']];
    // The first refusal comes at once, while the reply waits, or again for the small error.
    for (const answers of [[refusal], [FULL, refusal], [refusal, refusal, FULL, refusal]]) {
      const fake = fakeQueue(t, () => answers.shift());
      const written = fake.submit(1);
      assert.ok(written instanceof ZLinkWaitingReply);
      written.onSent = () => assert.fail('the reply of the handler is not sent');
      await fake.queue.whenEmpty();
      assert.deepEqual(answers, []);
      assert.deepEqual(fake.tokens(), [1]);
      assert.equal(fake.errorKind(1), kind);
      assert.deepEqual(fake.reports(), once);
      assert.deepEqual(fake.causes(), [refusal]);
      t.mock.restoreAll();
    }
  }
});

test('Closing drops the waiting replies and every later one', async (t) => {
  const fake = fakeQueue(t, () => FULL);
  fake.submit(1);
  fake.submit(2);
  const empty = fake.queue.whenEmpty();
  fake.queue.close();
  await empty;
  fake.submit(3);
  assert.equal(fake.attempts.length, 1);
  assert.equal(fake.watched(), false);
  assert.deepEqual(
    fake.reports(),
    [1, 2, 3].map((token) => [id(token), 'shutdown', 'drop'])
  );
});

test('Nothing is left waiting when submit throws', async (t) => {
  const fake = fakeQueue(t, () => FULL);
  t.mock.method(fake.router, 'retainReply', () => {
    throw new RangeError('no storage');
  });
  assert.throws(() => fake.submit(1), RangeError);
  assert.equal(fake.watched(), false);
  await fake.queue.whenEmpty(AbortSignal.timeout(1_000));
});

test('The 60 seconds count from the first waiting reply or the last one that left', async (t) => {
  const emitted = [];
  t.mock.method(logs, 'getLogger', () => ({ emit: (record) => emitted.push(record) }));
  let room = 0;
  const fake = fakeQueue(t, () => (room-- > 0 ? ACCEPT : FULL));
  for (const token of [1, 2, 3]) fake.submit(token);
  fake.advance(50_000);
  room = 1;
  await fake.rounds();
  assert.deepEqual(fake.tokens(), [1]);
  fake.advance(59_999);
  fake.submit(4);
  await fake.rounds();
  assert.deepEqual(fake.disconnected, []);
  fake.advance(1);
  await fake.queue.whenEmpty();
  assert.deepEqual(fake.disconnected, [['a', 1n]]);
  assert.deepEqual(
    emitted.map(({ eventName }) => eventName),
    ['zlink.runtime.client_server.reply_wait_stalled']
  );
  assert.deepEqual(
    fake.reports(),
    [2, 3, 4].map((token) => [id(token), 'stale_target', 'drop'])
  );

  fake.advance(60_000);
  fake.submit(5);
  await fake.rounds();
  assert.equal(fake.disconnected.length, 1);
  fake.advance(60_000);
  await fake.queue.whenEmpty();
  assert.equal(fake.disconnected.length, 2);
});

test('A stalled connection whose Client has already connected again ends without an error log', async (t) => {
  const emitted = [];
  t.mock.method(logs, 'getLogger', () => ({ emit: (record) => emitted.push(record) }));
  const fake = fakeQueue(t, () => FULL);
  fake.submit(1, { routeGeneration: 2n });
  fake.advance(60_000);
  await fake.queue.whenEmpty();
  assert.deepEqual(fake.reports(), [[id(1), 'stale_target', 'drop']]);
  assert.deepEqual(emitted, []);
});

test('The 60 seconds after a reply that left count from when Core took it', async (t) => {
  let full = true;
  const fake = fakeQueue(t, (_rid, token) => {
    if (full || token === 3) return FULL;
    if (token === 1) fake.advance(40_000);
    return ACCEPT;
  });
  fake.submit(1);
  fake.submit(2, { routingId: 'b' });
  fake.submit(3, { routingId: 'b' });
  full = false;
  fake.writable();
  assert.deepEqual(fake.tokens(), [1, 2]);
  fake.advance(59_999);
  await fake.rounds();
  assert.deepEqual(fake.disconnected, []);
  fake.advance(1);
  await fake.queue.whenEmpty();
  assert.deepEqual(fake.disconnected, [['b', 1n]]);
});

test('Replies stay until their stalled connection has really been ended', async (t) => {
  const emitted = [];
  t.mock.method(logs, 'getLogger', () => ({ emit: (record) => emitted.push(record) }));
  const fake = fakeQueue(t, () => FULL);
  const disconnect = t.mock.method(fake.router, 'disconnectRoute', () => {
    throw new Error('busy');
  });
  fake.submit(1);
  fake.advance(60_000);
  while (disconnect.mock.callCount() < 2) await fake.rounds();
  assert.deepEqual(fake.reports(), []);
  assert.deepEqual(emitted, []);
  disconnect.mock.restore();
  await fake.queue.whenEmpty();
  assert.deepEqual(fake.disconnected, [['a', 1n]]);
  assert.deepEqual(fake.reports(), [[id(1), 'stale_target', 'drop']]);
  assert.equal(emitted.length, 1);
});

test('Every stalled connection is ended whatever the log provider does', async (t) => {
  t.mock.method(logs, 'getLogger', () => ({
    emit() {
      throw new Error('provider');
    }
  }));
  const fake = fakeQueue(t, () => FULL);
  fake.submit(1);
  fake.submit(2, { routingId: 'b' });
  fake.advance(60_000);
  assert.doesNotThrow(fake.writable);
  await fake.queue.whenEmpty(AbortSignal.timeout(1_000));
  assert.deepEqual(fake.disconnected, [
    ['a', 1n],
    ['b', 1n]
  ]);
  assert.equal(fake.reports().length, 2);
});

test('A ROUTER ends only the connection with the given route generation', async (t) => {
  const adapter = new ZLinkNodeBackendAdapterFactory().createChannelAdapter();
  const context = adapter.createContext();
  const router = adapter.createRouterSocket(context);
  router.bind('tcp://127.0.0.1:0');
  const clientContext = zlink.createContext();
  const dealer = zlink.createDealerSocket(clientContext);
  t.after(async () => {
    completions.close();
    dealer.close();
    clientContext.close();
    await router.dispose();
    await context.dispose();
  });
  dealer.options.linger = 0;
  const routingId = zlink.RoutingId.from('client');
  dealer.setRoutingId(routingId);
  const completions = ownCompletions(clientContext, dealer);
  dealer.connect(router.lastEndpoint);
  await dealer.send().message(Buffer.from('hello')).submit().admitted;
  let received;
  while ((received = router.recv(1)) == null)
    await new Promise((resolve) => setTimeout(resolve, 2));
  const { routeGeneration } = received;
  received.close();
  while (router.nativeInstance.routesSnapshot().length === 0)
    await new Promise((resolve) => setTimeout(resolve, 2));
  assert.equal(router.disconnectRoute(routingId, routeGeneration + 1n), false);
  assert.equal(router.disconnectRoute(routingId, routeGeneration), true);
});

test('A waiting reply counts as job memory, not as a job, until it leaves or is replaced', async (t) => {
  let full = true;
  const fake = fakeQueue(t, () => (full ? FULL : ACCEPT));
  const waiting = 4096 + 2 * Buffer.byteLength('reply-1');
  fake.submit(1);
  fake.submit(2, { deadline: '2026-01-01T00:00:01Z' });
  assert.equal(fake.jobs.jobMemoryBytes, 2 * waiting);
  assert.equal(fake.jobs.snapshot().queuedApplicationJobs, 0n);
  fake.advance(4_000);
  await fake.rounds();
  const counted = fake.jobs.jobMemoryBytes;
  full = false;
  await fake.queue.whenEmpty();
  const replacement = fake.sent.find(({ replyToken }) => replyToken === 2).part;
  assert.equal(counted, waiting + 4096 + 2 * replacement.byteLength);
  assert.equal(fake.jobs.jobMemoryBytes, 0);

  full = true;
  fake.submit(3);
  fake.submit(4, { deadline: '2026-01-01T00:00:01Z' });
  assert.equal(fake.jobs.jobMemoryBytes, waiting + 4096 + 2 * replacement.byteLength);
  fake.queue.close();
  assert.equal(fake.jobs.jobMemoryBytes, 0);
});
