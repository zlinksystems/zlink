'use strict';

const assert = require('node:assert/strict');
const asyncHooks = require('node:async_hooks');
const test = require('node:test');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  ChannelDispatchQueue,
  ZLinkChannelReceiveLoop
} = require('../../packages/framework/dist/runtime/channels/channel-receive-loops');
const {
  ZLinkChannelRequestDispatcher
} = require('../../packages/framework/dist/runtime/channels/channel-dispatchers');
const {
  ZLinkDispatchErrorReporter
} = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  encodeChannelEnvelopeParts,
  decodeChannelReply
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const CHANNEL_KIND_REQUEST = 1;
const CHANNEL_KIND_COMMAND = 3;

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function makeSilentReporter() {
  return {
    errors: [],
    reporter: new ZLinkDispatchErrorReporter()
  };
}

function makeRequestRecord(seq, payload, routingId = 'client-1') {
  const parts = encodeChannelEnvelopeParts(
    CHANNEL_KIND_REQUEST,
    'orders',
    'echo',
    payload,
    undefined,
    undefined,
    undefined,
    seq.toString(16).padStart(32, '0'),
    false,
    undefined,
    'record'
  );
  return {
    parts: [ZLinkBufferMessage.fromOwned(parts[0])],
    routingId,
    replyToken: `tok-${seq}`,
    close() {}
  };
}

function makeSendRecord(seq, payload, routingId = 'client-1') {
  const parts = encodeChannelEnvelopeParts(
    CHANNEL_KIND_COMMAND,
    'orders',
    'note',
    payload,
    undefined,
    undefined,
    undefined,
    undefined,
    false,
    undefined,
    'record'
  );
  return {
    parts: [ZLinkBufferMessage.fromOwned(parts[0])],
    routingId,
    replyToken: null,
    close() {}
  };
}

test('64 sync request+send messages in one batch create 0 Framework Promises in dispatch', async (t) => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 128n }, () => 1n)
  );
  const records = [];
  for (let i = 0; i < 32; i += 1) {
    records.push(makeRequestRecord(i, { seq: i }));
    records.push(makeSendRecord(i, { seq: i }));
  }

  let handled = 0;
  let replied = 0;
  const { reporter } = makeSilentReporter();
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors: reporter,
    handlers: new Map([
      [
        'echo',
        {
          handler: {
            handle(payload) {
              handled += 1;
              return payload;
            }
          }
        }
      ]
    ]),
    sendHandlers: new Map([
      [
        'note',
        {
          handler: {
            handle() {
              handled += 1;
            }
          }
        }
      ]
    ])
  });

  const router = {
    recv() {
      return records.shift();
    },
    reply() {
      const msgs = [];
      return {
        message(m) {
          msgs.push(m);
          return this;
        },
        submit() {
          replied += 1;
          for (const m of msgs) m.close?.();
        }
      };
    }
  };
  const poller = {
    wait() {
      return records.length > 0;
    },
    waitForReadable() {
      return Promise.resolve(false);
    },
    markDrained() {},
    dispose() {}
  };

  const dispatchQueue = new ChannelDispatchQueue();
  let inDispatch = false;
  let promisesInDispatch = 0;
  const origDispatch = dispatcher.dispatch.bind(dispatcher);
  dispatcher.dispatch = (...args) => {
    inDispatch = true;
    try {
      return origDispatch(...args);
    } finally {
      inDispatch = false;
    }
  };
  const loop = new ZLinkChannelReceiveLoop(
    'orders',
    router,
    dispatcher,
    undefined,
    undefined,
    poller,
    queue,
    undefined,
    undefined,
    dispatchQueue
  );

  let totalPromises = 0;
  const hook = asyncHooks.createHook({
    init(_asyncId, type) {
      if (type === 'PROMISE') {
        totalPromises += 1;
        if (inDispatch) promisesInDispatch += 1;
      }
    }
  });
  hook.enable();
  try {
    await loop.run();
    await loop.stop();
  } finally {
    hook.disable();
  }

  assert.equal(handled, 64);
  assert.equal(replied, 32);
  t.diagnostic(`promisesInDispatch=${promisesInDispatch} totalPromises=${totalPromises}`);
  assert.equal(
    promisesInDispatch,
    0,
    `expected 0 PROMISE allocations inside sync dispatch for 64 messages, got ${promisesInDispatch}`
  );
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

test('async handler 1 waiting does not block handler 2 and keeps payload/reply intact', async () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 32n }, () => 1n)
  );
  const gate1 = deferred();
  const h1Entered = deferred();
  const h2Done = deferred();
  const order = [];
  const replies = new Map();

  const records = [
    makeRequestRecord(1, { id: 'one', body: 'alpha-111' }, 'c1'),
    makeRequestRecord(2, { id: 'two', body: 'beta-222' }, 'c2')
  ];

  const { reporter } = makeSilentReporter();
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors: reporter,
    handlers: new Map([
      [
        'echo',
        {
          handler: {
            async handle(payload) {
              order.push(`enter:${payload.id}`);
              if (payload.id === 'one') {
                h1Entered.resolve();
                await gate1.promise;
              }
              order.push(`exit:${payload.id}`);
              return { echoed: payload.id, body: payload.body };
            }
          }
        }
      ]
    ])
  });

  const router = {
    recv() {
      return records.shift();
    },
    reply(rid, tok) {
      const msgs = [];
      return {
        message(m) {
          msgs.push(m);
          return this;
        },
        submit() {
          replies.set(tok, {
            rid,
            value: decodeChannelReply(msgs, undefined, undefined, undefined, true)
          });
          if (tok === 'tok-2') h2Done.resolve();
        }
      };
    }
  };
  let waiterResolve;
  const poller = {
    wait() {
      return records.length > 0;
    },
    waitForReadable(signal) {
      if (signal.aborted) return Promise.resolve(false);
      return new Promise((resolve) => {
        waiterResolve = resolve;
        signal.addEventListener('abort', () => resolve(false), { once: true });
      });
    },
    markDrained() {},
    dispose() {
      waiterResolve?.(false);
    }
  };

  const loop = new ZLinkChannelReceiveLoop(
    'orders',
    router,
    dispatcher,
    undefined,
    undefined,
    poller,
    queue
  );
  const running = loop.run();
  await h1Entered.promise;
  await h2Done.promise;

  assert.deepEqual(order, ['enter:one', 'enter:two', 'exit:two']);
  assert.deepEqual(replies.get('tok-2').value, { echoed: 'two', body: 'beta-222' });
  assert.equal(replies.get('tok-2').rid, 'c2');
  assert.equal(replies.has('tok-1'), false);

  gate1.resolve();
  await loop.stop();
  await running;

  assert.deepEqual(replies.get('tok-1').value, { echoed: 'one', body: 'alpha-111' });
  assert.equal(replies.get('tok-1').rid, 'c1');
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

test('stop() waits until all received and queued records finish and returns all permits', async () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 32n }, () => 1n)
  );
  const gate = deferred();
  const entered = deferred();
  const completed = [];
  const records = [
    makeSendRecord(1, { seq: 1 }),
    makeSendRecord(2, { seq: 2 }),
    makeSendRecord(3, { seq: 3 })
  ];

  const { reporter } = makeSilentReporter();
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors: reporter,
    handlers: new Map(),
    sendHandlers: new Map([
      [
        'note',
        {
          handler: {
            async handle(payload) {
              if (payload.seq === 1) {
                entered.resolve();
                await gate.promise;
              }
              completed.push(payload.seq);
            }
          }
        }
      ]
    ])
  });

  const router = {
    recv() {
      return records.shift();
    },
    reply() {
      throw new Error('unexpected reply');
    }
  };
  let waiterResolve;
  const poller = {
    wait() {
      return records.length > 0;
    },
    waitForReadable(signal) {
      if (signal.aborted) return Promise.resolve(false);
      return new Promise((resolve) => {
        waiterResolve = resolve;
        signal.addEventListener('abort', () => resolve(false), { once: true });
      });
    },
    markDrained() {},
    dispose() {
      waiterResolve?.(false);
    }
  };

  const loop = new ZLinkChannelReceiveLoop(
    'orders',
    router,
    dispatcher,
    undefined,
    undefined,
    poller,
    queue
  );
  const running = loop.run();
  await entered.promise;

  let stopFinished = false;
  const stopping = loop.stop().then(() => {
    stopFinished = true;
  });
  await new Promise((r) => setImmediate(r));
  assert.equal(stopFinished, false, 'stop() must wait for in-flight async handler');

  gate.resolve();
  await stopping;
  await running;

  assert.equal(stopFinished, true);
  assert.deepEqual(
    completed.sort((a, b) => a - b),
    [1, 2, 3]
  );
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

test('130 records drain across 3 rotations without any new waitForReadable event after budget hit', async () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 128n }, () => 1n)
  );
  const TOTAL = 130;
  const records = [];
  for (let i = 0; i < TOTAL; i += 1) records.push(makeSendRecord(i, { seq: i }));

  let handled = 0;
  let allDoneResolve;
  const allDone = new Promise((resolve) => {
    allDoneResolve = resolve;
  });
  const { reporter } = makeSilentReporter();
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors: reporter,
    handlers: new Map(),
    sendHandlers: new Map([
      [
        'note',
        {
          handler: {
            handle() {
              handled += 1;
              if (handled === TOTAL) allDoneResolve();
            }
          }
        }
      ]
    ])
  });

  const router = {
    recv() {
      return records.shift();
    },
    reply() {
      throw new Error('unexpected reply');
    }
  };
  let waitForReadableWhileNonEmpty = 0;
  let waiterResolve;
  const poller = {
    wait() {
      return records.length > 0;
    },
    waitForReadable(signal) {
      if (records.length > 0) waitForReadableWhileNonEmpty += 1;
      if (signal.aborted) return Promise.resolve(false);
      return new Promise((resolve) => {
        waiterResolve = resolve;
        signal.addEventListener('abort', () => resolve(false), { once: true });
      });
    },
    markDrained() {},
    dispose() {
      waiterResolve?.(false);
    }
  };

  const loop = new ZLinkChannelReceiveLoop(
    'orders',
    router,
    dispatcher,
    undefined,
    undefined,
    poller,
    queue
  );
  const running = loop.run();
  await allDone;
  await loop.stop();
  await running;

  assert.equal(handled, TOTAL);
  assert.equal(
    waitForReadableWhileNonEmpty,
    0,
    'budget yield must resume without new readable event'
  );
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

test('permits return once on normal, sync throw, async rejection, and stop paths', async () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 8n }, () => 1n)
  );
  const records = [
    makeSendRecord(1, { mode: 'ok' }),
    makeSendRecord(2, { mode: 'sync-throw' }),
    makeSendRecord(3, { mode: 'async-reject' })
  ];
  let releaseCalls = 0;
  const origRelease = queue.releaseQueued.bind(queue);
  const originalCreateRotation = queue.createReceiveRotation.bind(queue);
  queue.createReceiveRotation = (...args) => {
    const rot = originalCreateRotation(...args);
    const origTake = rot.take.bind(rot);
    rot.take = () => {
      const permit = origTake();
      if (permit !== undefined) {
        const origBefore = permit.releaseBeforeHandler.bind(permit);
        permit.releaseBeforeHandler = () => {
          releaseCalls += 1;
          origBefore();
        };
      }
      return permit;
    };
    return rot;
  };
  let realReleases = 0;
  queue.releaseQueued = (...args) => {
    realReleases += 1;
    origRelease(...args);
  };

  let seen = 0;
  let allSeenResolve;
  const allSeen = new Promise((resolve) => {
    allSeenResolve = resolve;
  });
  const { reporter } = makeSilentReporter();
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors: reporter,
    handlers: new Map(),
    sendHandlers: new Map([
      [
        'note',
        {
          handler: {
            handle(payload) {
              seen += 1;
              if (seen === 3) allSeenResolve();
              if (payload.mode === 'sync-throw') throw new Error('boom-sync');
              if (payload.mode === 'async-reject') return Promise.reject(new Error('boom-async'));
            }
          }
        }
      ]
    ])
  });

  const router = {
    recv() {
      return records.shift();
    },
    reply() {
      throw new Error('unexpected reply');
    }
  };
  const poller = {
    wait() {
      return records.length > 0;
    },
    waitForReadable() {
      return Promise.resolve(false);
    },
    markDrained() {},
    dispose() {}
  };

  const loop = new ZLinkChannelReceiveLoop(
    'orders',
    router,
    dispatcher,
    undefined,
    undefined,
    poller,
    queue
  );
  await loop.run();
  await allSeen;
  await loop.stop();

  assert.equal(seen, 3);
  assert.equal(releaseCalls, 3);
  assert.equal(queue.snapshot().permitsInUse, 0n);
  assert.equal(realReleases, 3, 'every waiting job leaves the count once');
});

test('10ms dispatch time budget yields via setImmediate before finishing all 10x3ms sync handlers', async (t) => {
  let now = performance.now();
  t.mock.method(performance, 'now', () => now);
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 32n }, () => 1n)
  );
  const records = [];
  for (let i = 0; i < 10; i += 1) records.push(makeSendRecord(i, { seq: i }));

  let handled = 0;
  let immediateRanAt = -1;
  let allDoneResolve;
  const allDone = new Promise((resolve) => {
    allDoneResolve = resolve;
  });
  const { reporter } = makeSilentReporter();
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors: reporter,
    handlers: new Map(),
    sendHandlers: new Map([
      [
        'note',
        {
          handler: {
            handle() {
              if (handled === 0)
                setImmediate(() => {
                  immediateRanAt = handled;
                });
              now += 3;
              handled += 1;
              if (handled === 10) allDoneResolve();
            }
          }
        }
      ]
    ])
  });

  const router = {
    recv() {
      return records.shift();
    },
    reply() {
      throw new Error('unexpected reply');
    }
  };
  let waiterResolve;
  const poller = {
    wait() {
      return records.length > 0;
    },
    waitForReadable(signal) {
      if (signal.aborted) return Promise.resolve(false);
      return new Promise((resolve) => {
        waiterResolve = resolve;
        signal.addEventListener('abort', () => resolve(false), { once: true });
      });
    },
    markDrained() {},
    dispose() {
      waiterResolve?.(false);
    }
  };

  const loop = new ZLinkChannelReceiveLoop(
    'orders',
    router,
    dispatcher,
    undefined,
    undefined,
    poller,
    queue
  );
  const running = loop.run();
  await allDone;
  await loop.stop();
  await running;

  assert.equal(handled, 10);
  assert.ok(
    immediateRanAt > 0 && immediateRanAt < 10,
    `expected setImmediate to run between budget yields (0 < ${immediateRanAt} < 10)`
  );
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

test('cleanup throw in first item finish() reports once, returns permit once, processes second item, and stop() returns', async () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 32n }, () => 1n)
  );
  const finishError = new Error('finish-boom');
  const first = makeSendRecord(1, { seq: 1 });
  first.close = () => {
    throw finishError;
  };
  const second = makeSendRecord(2, { seq: 2 });
  const records = [first, second];
  const handled = [];
  const reported = [];
  const secondDone = deferred();
  const { reporter } = makeSilentReporter();
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors: reporter,
    handlers: new Map(),
    sendHandlers: new Map([
      [
        'note',
        {
          handler: {
            handle(payload) {
              handled.push(payload.seq);
              if (payload.seq === 2) secondDone.resolve();
            }
          }
        }
      ]
    ])
  });
  const router = {
    recv() {
      return records.shift();
    },
    reply() {
      throw new Error('unexpected reply');
    }
  };
  let waiterResolve;
  const poller = {
    wait() {
      return records.length > 0;
    },
    waitForReadable(signal) {
      if (signal.aborted) return Promise.resolve(false);
      return new Promise((resolve) => {
        waiterResolve = resolve;
        signal.addEventListener('abort', () => resolve(false), { once: true });
      });
    },
    markDrained() {},
    dispose() {
      waiterResolve?.(false);
    }
  };

  const loop = new ZLinkChannelReceiveLoop(
    'orders',
    router,
    dispatcher,
    undefined,
    undefined,
    poller,
    queue,
    (error) => reported.push(error)
  );
  const running = loop.run();
  await Promise.race([
    secondDone.promise,
    new Promise((_, reject) =>
      setTimeout(() => reject(new Error('second item was not processed')), 2000).unref()
    )
  ]);
  await loop.stop();
  await running;

  assert.deepEqual(handled, [1, 2]);
  assert.equal(reported.length, 1);
  assert.equal(reported[0], finishError);
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

test('cleanup throw in permit release or releaseStorage reports once, returns permit once, processes next item, and resolves waitForIdle()', async () => {
  const dispatchQueue = new ChannelDispatchQueue();
  const releaseError = new Error('release-boom');
  const storageError = new Error('storage-boom');
  const handled = [];
  const reported = [];
  const counts = {
    release1: 0,
    storage1: 0,
    release2: 0,
    storage2: 0,
    release3: 0,
    storage3: 0
  };

  dispatchQueue.enqueue({
    permit: {
      detachedForHandlerTurn: false,
      releaseAfterInternalProcessing() {
        counts.release1 += 1;
        throw releaseError;
      },
      releaseStorage() {
        counts.storage1 += 1;
      }
    },
    reportError: (error) => reported.push(error),
    run() {
      handled.push(1);
    },
    finish() {}
  });
  dispatchQueue.enqueue({
    permit: {
      detachedForHandlerTurn: false,
      releaseAfterInternalProcessing() {
        counts.release2 += 1;
      },
      releaseStorage() {
        counts.storage2 += 1;
        throw storageError;
      }
    },
    reportError: (error) => reported.push(error),
    run() {
      handled.push(2);
    },
    finish() {}
  });
  dispatchQueue.enqueue({
    permit: {
      detachedForHandlerTurn: false,
      releaseAfterInternalProcessing() {
        counts.release3 += 1;
      },
      releaseStorage() {
        counts.storage3 += 1;
      }
    },
    reportError: (error) => reported.push(error),
    run() {
      handled.push(3);
    },
    finish() {}
  });

  await Promise.race([
    dispatchQueue.close(),
    new Promise((_, reject) =>
      setTimeout(() => reject(new Error('waitForIdle hung')), 2000).unref()
    )
  ]);

  assert.deepEqual(handled, [1, 2, 3]);
  assert.deepEqual(reported, [releaseError, storageError]);
  assert.deepEqual(counts, {
    release1: 1,
    storage1: 1,
    release2: 1,
    storage2: 1,
    release3: 1,
    storage3: 1
  });
});

test('ChannelDispatchQueue reuses end clock as next item start clock, preserves per-item budget, and records started only for async items', async (t) => {
  let now = 1000;
  let nowCalls = 0;
  t.mock.method(performance, 'now', () => {
    nowCalls += 1;
    return now;
  });

  const dispatchQueue = new ChannelDispatchQueue();
  const noopPermit = {
    detachedForHandlerTurn: false,
    releaseAfterInternalProcessing() {},
    releaseStorage() {}
  };
  const releases = [];
  const items = [];

  for (let i = 0; i < 4; i += 1) {
    const isAsync = i === 1 || i === 3;
    const item = {
      permit: noopPermit,
      run() {
        now += 2;
        if (isAsync) {
          return new Promise((resolve) => {
            releases.push(resolve);
          });
        }
      },
      finish() {}
    };
    items.push(item);
    dispatchQueue.enqueue(item);
  }

  // Wait for the microtask drain to run all 4 items (total elapsed 8ms < 10ms budget).
  await new Promise((resolve) => setImmediate(resolve));

  // 1 drain start + 3 post-item budget checks (when queuedCount > 0) = 4 calls total (not 2*4=8).
  assert.equal(nowCalls, 4);
  assert.equal(items[0].started, undefined);
  assert.equal(items[2].started, undefined);

  const runningStarted = [];
  dispatchQueue.visitRunning((started) => runningStarted.push(started));
  // Linked list prepends, so item 3 (started at 1006) precedes item 1 (started at 1002).
  assert.deepEqual(runningStarted, [1006, 1002]);

  for (const release of releases) release();
  await dispatchQueue.close();

  // Verify a slow sync item still triggers immediate yield after that item.
  const slowQueue = new ChannelDispatchQueue();
  const order = [];
  let sawYieldBeforeSecond = false;
  now = 2000;
  nowCalls = 0;

  slowQueue.enqueue({
    permit: noopPermit,
    run() {
      order.push('item1');
      now += 15;
    },
    finish() {}
  });
  slowQueue.enqueue({
    permit: noopPermit,
    run() {
      order.push('item2');
    },
    finish() {}
  });

  queueMicrotask(() => {
    if (order.length === 1 && order[0] === 'item1') {
      sawYieldBeforeSecond = true;
    }
  });

  await slowQueue.close();
  assert.equal(sawYieldBeforeSecond, true);
  assert.deepEqual(order, ['item1', 'item2']);
  // Turn 1: 1 start + 1 post-item1 check (yields); Turn 2: 1 start (queuedCount=0 after item2). Total = 3.
  assert.equal(nowCalls, 3);
});
