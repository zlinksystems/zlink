const assert = require('node:assert/strict');
const test = require('node:test');

const framework = require('../../packages/framework/dist/internal');
const { ZLinkRuntimeMessageFlowOutcome } = require('../../packages/framework/dist/contracts/Dispatch/ZLinkDispatchOptions');
const {
  ZLinkChannelOutboundOperations
} = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');
const {
  RequestRuntime
} = require('../../packages/framework/dist/runtime/foundation/request-runtime');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const {
  createZLinkRequest
} = require('../../packages/framework/dist/runtime/messaging/request-result');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  encodeChannelReplyParts,
  JSON_CONTENT_TYPE
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');

const WITHDRAW = Symbol.for('@zlink-systems/zlink:withdraw-request');

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}

function createOutbound(options = {}) {
  const draining = options.draining ?? new AbortController();
  let drainListenersAdded = 0;
  let drainListenersRemoved = 0;
  const signal = options.observeSignal
    ? {
        get aborted() { return draining.signal.aborted; },
        addEventListener(type, listener, listenerOptions) {
          if (type === 'abort') drainListenersAdded += 1;
          draining.signal.addEventListener(type, listener, listenerOptions);
        },
        removeEventListener(type, listener) {
          if (type === 'abort') drainListenersRemoved += 1;
          draining.signal.removeEventListener(type, listener);
        }
      }
    : draining.signal;
  const admission = deferred();
  const reply = deferred();
  let targets = options.targets ?? [];
  let changed;
  let readHook;
  let observations = 0;
  let disposed = 0;
  let withdrawals = 0;
  const result = options.result ?? framework.SubmitResult.Backpressured;
  const admitted =
    result === framework.SubmitResult.Ok ? Promise.resolve() : admission.promise;
  let waiting = result === framework.SubmitResult.Backpressured;
  const endWait = () => { waiting = false; };
  void admission.promise.then(endWait, endWait);
  // As in the binding, only a submission that still waits for room can be withdrawn.
  const withdraw = (includesReply) => {
    if (!waiting) return false;
    withdrawals += 1;
    waiting = false;
    const failure = new DOMException('withdrawn', 'AbortError');
    admission.reject(failure);
    if (includesReply) reply.reject(failure);
    return true;
  };
  const acceptRetry = () => {
    if (!waiting) return false;
    waiting = false;
    admission.resolve();
    return true;
  };
  const failRetry = (failure, includesReply = false) => {
    if (!waiting) return false;
    waiting = false;
    admission.reject(failure);
    if (includesReply) reply.reject(failure);
    return true;
  };
  const sendSubmission = { result, admitted, withdraw: () => withdraw(false) };
  const requestSubmission = {
    result,
    admitted,
    reply: reply.promise
  };
  Object.defineProperty(requestSubmission, WITHDRAW, { value: () => withdraw(true) });
  const dealer = {
    submitSend: options.submitSend ?? (() => sendSubmission),
    submitRequest: options.submitRequest ?? (() => requestSubmission)
  };
  const sockets = {
    clientDealerForOutbound: () => dealer,
    clientServerActiveTargets: () => {
      readHook?.();
      return targets;
    },
    clientServerMonitoringSource: () => {
      observations += 1;
      return {
        onChange(handler) { changed = handler; },
        async dispose() { disposed += 1; }
      };
    }
  };
  const requests = new RequestRuntime();
  const outbound = new ZLinkChannelOutboundOperations(
    sockets,
    { serializers: new Map() },
    options.dispatchServices ?? { flowCreationEnabled: () => false, beginOutbound: () => undefined },
    requests,
    () => signal
  );
  return {
    admission,
    requestSubmission,
    reply,
    acceptRetry,
    failRetry,
    draining,
    outbound,
    requests,
    get observations() { return observations; },
    get disposed() { return disposed; },
    get drainListenersAdded() { return drainListenersAdded; },
    get drainListenersRemoved() { return drainListenersRemoved; },
    get withdrawals() { return withdrawals; },
    setTargets(value) { targets = value; },
    setReadHook(value) { readHook = value; },
    notifyTopologyChange() { changed?.(); },
    close() { requests.close(); }
  };
}

function servingServer() {
  return [{ state: 'serving', weight: 1 }];
}

function isShuttingDown(error) {
  return error instanceof framework.ZLinkFrameworkException &&
    error.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown;
}

test('Draining submits immediately when the ClientServer has a ready Server', async () => {
  const h = createOutbound({ result: framework.SubmitResult.Ok, targets: servingServer() });
  h.draining.abort();
  try {
    const result = h.outbound.send('orders', 'Ping', Buffer.from('send'));
    assert.equal(result.status, ZLinkSubmitStatus.Submitted);
    assert.equal(h.observations, 0, 'immediate admission does not subscribe to topology');
    assert.equal(h.withdrawals, 0);
  } finally {
    h.close();
  }
});

test('a backpressured send with no Server withdraws and cannot send later', async () => {
  const h = createOutbound();
  try {
    const pending = h.outbound.send('orders', 'Ping', Buffer.from('send'));
    h.draining.abort();
    await assert.rejects(pending, isShuttingDown);
    assert.equal(h.withdrawals, 1);
    assert.equal(h.disposed, 1);
    h.setTargets(servingServer());
    h.notifyTopologyChange();
    assert.equal(h.withdrawals, 1);
  } finally {
    h.close();
  }
});

test('a reentrant disconnected snapshot withdraws a waiting send only once', async () => {
  const h = createOutbound();
  let notified = false;
  h.setReadHook(() => {
    if (notified) return;
    notified = true;
    h.notifyTopologyChange();
  });
  try {
    const pending = h.outbound.send('orders', 'Ping', Buffer.from('send'));
    h.draining.abort();
    await assert.rejects(pending, isShuttingDown);
    assert.equal(h.withdrawals, 1);
    assert.equal(h.disposed, 1);
  } finally {
    h.close();
  }
});

test('a send started inside a withdrawal callback is checked during the same drain', async () => {
  let h;
  let submissions = 0;
  let withdrawals = 0;
  let second;
  h = createOutbound({
    submitSend: () => {
      submissions += 1;
      const admission = deferred();
      let waiting = true;
      return {
        result: framework.SubmitResult.Backpressured,
        admitted: admission.promise,
        withdraw: () => {
          if (!waiting) return false;
          waiting = false;
          withdrawals += 1;
          if (submissions === 1)
            second = h.outbound.send('orders', 'Ping2', Buffer.from('send'));
          admission.reject(new DOMException('withdrawn', 'AbortError'));
          return true;
        }
      };
    }
  });
  try {
    const first = h.outbound.send('orders', 'Ping1', Buffer.from('send'));
    h.draining.abort();
    await assert.rejects(first, isShuttingDown);
    await assert.rejects(second, isShuttingDown);
    assert.equal(withdrawals, 2);
  } finally {
    h.close();
  }
});

test('a new waiter added during notification is rechecked before the channel waits', async () => {
  let h;
  let withdrawals = 0;
  let nested;
  h = createOutbound({
    submitSend: () => {
      const admission = deferred();
      let waiting = true;
      return {
        result: framework.SubmitResult.Backpressured,
        admitted: admission.promise,
        withdraw: () => {
          if (!waiting) return false;
          waiting = false;
          withdrawals += 1;
          if (withdrawals === 1)
            nested = h.outbound.send('orders', 'Ping3', Buffer.from('send'));
          admission.reject(new DOMException('withdrawn', 'AbortError'));
          return true;
        }
      };
    }
  });
  try {
    const first = h.outbound.send('orders', 'Ping1', Buffer.from('send'));
    const second = h.outbound.send('orders', 'Ping2', Buffer.from('send'));
    h.draining.abort();
    await assert.rejects(first, isShuttingDown);
    await assert.rejects(second, isShuttingDown);
    const nestedResult = await Promise.race([
      nested.then(
        () => 'resolved',
        (error) => error
      ),
      new Promise((resolve) => setImmediate(() => resolve('pending')))
    ]);
    assert.ok(isShuttingDown(nestedResult));
    assert.equal(withdrawals, 3);
  } finally {
    h.close();
  }
});

test('a backpressured request with no Server ends ShuttingDown at Draining', async () => {
  const h = createOutbound();
  try {
    const pending = h.outbound.requestResult(
      'orders', 'Ping', Buffer.from('request'), 30_000
    ).pending;
    h.draining.abort();
    await assert.rejects(pending, isShuttingDown);
    assert.equal(h.withdrawals, 1);
    assert.equal(h.disposed, 1);
  } finally {
    h.close();
  }
});

test('drain listener and topology observation are shared by waiting calls', async () => {
  const h = createOutbound({ observeSignal: true, targets: servingServer() });
  try {
    const sends = Array.from({ length: 8 }, (_, index) =>
      h.outbound.send('orders', `Ping${index}`, Buffer.from('send'))
    );
    h.draining.abort();
    await Promise.resolve();
    assert.equal(h.drainListenersAdded, 1);
    assert.equal(h.observations, 1);
    assert.equal(h.withdrawals, 0);

    h.acceptRetry();
    await Promise.all(sends);
    assert.equal(h.disposed, 1);
    assert.equal(h.drainListenersRemoved, 1);
  } finally {
    h.close();
  }
});

test('an admitted existing request waits for its reply while Draining', async () => {
  const h = createOutbound({ result: framework.SubmitResult.Ok });
  const existing = h.requests.begin(30_000);
  h.draining.abort();
  try {
    const pending = h.outbound.requestResult(
      'orders', 'Ping', Buffer.from('request'), 30_000, undefined, undefined, undefined, existing
    ).pending;
    assert.equal(h.observations, 0);
    assert.equal(h.withdrawals, 0);
    const replyParts = encodeChannelReplyParts(
      {
        kind: 1, // ZLinkChannelMessageKind.Request
        channelName: 'orders',
        messageName: 'Ping',
        contentType: JSON_CONTENT_TYPE,
        correlationId: '00000000000000000000000000000001',
        deadline: null,
        topic: null,
        metadata: {}
      },
      { accepted: true },
      undefined,
      'record'
    );
    h.reply.resolve(replyParts.map((part) => ZLinkBufferMessage.from(part)));
    assert.deepEqual(await pending, { accepted: true });
  } finally {
    h.close();
  }
});

test('a ready Server keeps a capacity-backpressured send waiting until admission', async () => {
  const h = createOutbound({ targets: servingServer() });
  try {
    let settled = false;
    const pending = h.outbound.send('orders', 'Ping', Buffer.from('send')).then((value) => {
      settled = true;
      return value;
    });
    h.draining.abort();
    await Promise.resolve();
    assert.equal(h.observations, 1);
    assert.equal(settled, false);
    assert.equal(h.withdrawals, 0);
    h.admission.resolve();
    assert.equal((await pending).status, ZLinkSubmitStatus.Submitted);
    assert.equal(h.disposed, 1);
  } finally {
    h.close();
  }
});

test('a ready Server keeps a capacity-backpressured request waiting for reply', async () => {
  const h = createOutbound({ targets: servingServer() });
  try {
    let settled = false;
    const pending = h.outbound.requestResult(
      'orders', 'Ping', Buffer.from('request'), 30_000
    ).pending.then(
      (value) => {
        settled = true;
        return value;
      },
      (error) => {
        settled = true;
        throw error;
      }
    );
    h.draining.abort();
    await Promise.resolve();
    assert.equal(h.withdrawals, 0);
    h.admission.resolve();
    await Promise.resolve();
    assert.equal(settled, false, 'accepted request remains pending for its reply');
    const failure = new Error('reply received');
    h.reply.reject(failure);
    await assert.rejects(pending, (error) => error === failure);
    assert.equal(h.disposed, 1);
  } finally {
    h.close();
  }
});

test('a waiting send withdraws when its last ready Server disappears', async () => {
  const h = createOutbound({ targets: servingServer() });
  try {
    const pending = h.outbound.send('orders', 'Ping', Buffer.from('send'));
    h.draining.abort();
    await Promise.resolve();
    assert.equal(h.withdrawals, 0, 'the initial snapshot contains a serving Server');
    h.setTargets([]);
    h.notifyTopologyChange();
    await assert.rejects(pending, isShuttingDown);
    assert.equal(h.withdrawals, 1);
    assert.equal(h.disposed, 1);
  } finally {
    h.close();
  }
});

test('a retry accepted before Draining completes the send successfully', async () => {
  const h = createOutbound();
  try {
    const pending = h.outbound.send('orders', 'Ping', Buffer.from('send'));
    h.acceptRetry();
    h.draining.abort();
    assert.equal((await pending).status, ZLinkSubmitStatus.Submitted);
    assert.equal(h.withdrawals, 0);
  } finally {
    h.close();
  }
});

test('a send retry error is preserved', async () => {
  const h = createOutbound();
  try {
    const pending = h.outbound.send('orders', 'Ping', Buffer.from('send'));
    const failure = new Error('retry submit failed');
    h.failRetry(failure);
    await assert.rejects(pending, (error) => error === failure);
  } finally {
    h.close();
  }
});

test('an accepted request ends ShuttingDown and disposes its late reply once', async () => {
  const h = createOutbound();
  let closeCount = 0;
  try {
    const pending = h.outbound.requestResult(
      'orders', 'Ping', Buffer.from('request'), 30_000
    ).pending;
    h.acceptRetry();
    h.draining.abort();
    await assert.rejects(pending, isShuttingDown);
    assert.equal(h.withdrawals, 0);
    const replyParts = encodeChannelReplyParts(
      {
        kind: 1,
        channelName: 'orders',
        messageName: 'Ping',
        contentType: JSON_CONTENT_TYPE,
        correlationId: '00000000000000000000000000000001',
        deadline: null,
        topic: null,
        metadata: {}
      },
      { accepted: true },
      undefined,
      'late reply'
    ).map((part) => {
      const message = ZLinkBufferMessage.from(part);
      message.close = () => { closeCount += 1; };
      return message;
    });
    h.reply.resolve(replyParts);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(closeCount, replyParts.length);
    await assert.rejects(pending, isShuttingDown);
  } finally {
    h.close();
  }
});

test('a request retry error rejects admitted and reply without an unhandled rejection', async () => {
  const h = createOutbound();
  const unhandled = [];
  const onUnhandled = (reason) => unhandled.push(reason);
  process.on('unhandledRejection', onUnhandled);
  try {
    const pending = h.outbound.requestResult(
      'orders', 'Ping', Buffer.from('request'), 30_000
    ).pending;
    const failure = new Error('request retry failed');
    h.failRetry(failure, true);
    await assert.rejects(pending, (error) => error === failure);
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(unhandled, []);
  } finally {
    process.off('unhandledRejection', onUnhandled);
    h.close();
  }
});


test('Backpressured request disposes drain waiter and observation when admission fails', async () => {
  const h = createOutbound({ observeSignal: true, targets: servingServer() });
  try {
    const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('request'), 30_000);
    assert.equal(h.outbound.pendingRequestCount('orders'), 1);
    h.draining.abort();
    assert.equal(h.observations, 1);
    assert.equal(h.disposed, 0);
    const failure = new Error('admission rejected');
    h.failRetry(failure, true);
    await assert.rejects(res.pending, (err) => err === failure);
    assert.equal(h.outbound.pendingRequestCount('orders'), 0);
    assert.equal(h.disposed, 1);
    assert.equal(h.drainListenersAdded, 1);
    assert.equal(h.drainListenersRemoved, 1);
  } finally {
    h.close();
  }
});

test('Backpressured request disposes drain waiter and observation when onAdmitted throws', async () => {
  const h = createOutbound({ observeSignal: true, targets: servingServer() });
  try {
    const boom = new Error('onAdmitted failed');
    const res = h.outbound.requestResult(
      'orders',
      'Ping',
      Buffer.from('request'),
      30_000,
      undefined,
      undefined,
      () => {
        throw boom;
      }
    );
    assert.equal(h.outbound.pendingRequestCount('orders'), 1);
    h.draining.abort();
    assert.equal(h.observations, 1);
    assert.equal(h.disposed, 0);
    h.acceptRetry();
    await assert.rejects(res.pending, (err) => err === boom);
    assert.equal(h.outbound.pendingRequestCount('orders'), 0);
    assert.equal(h.disposed, 1);
    assert.equal(h.drainListenersAdded, 1);
    assert.equal(h.drainListenersRemoved, 1);
  } finally {
    h.close();
  }
});

test('Backpressured request registered after draining already started cleans up drain state', async () => {
  const draining = new AbortController();
  draining.abort();
  const h = createOutbound({ draining, targets: [] });
  try {
    const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('request'), 30_000);
    await assert.rejects(res.pending, isShuttingDown);
    assert.equal(h.withdrawals, 1);
    assert.equal(h.outbound.pendingRequestCount('orders'), 0);
    assert.equal(h.observations, 1);
    assert.equal(h.disposed, 1);
  } finally {
    h.close();
  }
});

test('Backpressured request mapCaller order decrements pending once even when trace or caller transform throws', async () => {
  const events = [];
  const replyRaw = encodeChannelReplyParts(
    {
      kind: 1,
      channelName: 'orders',
      messageName: 'Ping',
      contentType: JSON_CONTENT_TYPE,
      correlationId: '00000000000000000000000000000001',
      deadline: null,
      topic: null,
      metadata: {}
    },
    { ok: true },
    undefined,
    'record'
  );

  // Case 1: trace runs after pending decrement and before caller transform; caller transform throws
  {
    let traceCalls = 0;
    let h;
    h = createOutbound({
      dispatchServices: {
        flowCreationEnabled: () => false,
        beginOutbound(outcome) {
          if (outcome !== ZLinkRuntimeMessageFlowOutcome.ReplyReceived) return undefined;
          return {
            trace() {
              traceCalls += 1;
              events.push('trace:pending=' + h.outbound.pendingRequestCount('orders'));
            }
          };
        }
      }
    });
    try {
      const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('request'), 30_000);
      assert.equal(h.outbound.pendingRequestCount('orders'), 1);
      const transformError = new Error('caller transform failed');
      res.operation.mapCaller(
        () => {
          events.push('transform:pending=' + h.outbound.pendingRequestCount('orders'));
          throw transformError;
        },
        (err) => {
          throw err;
        }
      );
      h.acceptRetry();
      h.reply.resolve(replyRaw.map((part) => ZLinkBufferMessage.from(part)));
      await assert.rejects(res.pending, (err) => err === transformError);
      assert.equal(h.outbound.pendingRequestCount('orders'), 0);
      assert.equal(traceCalls, 1);
      assert.deepEqual(events, ['trace:pending=0', 'transform:pending=0']);
    } finally {
      h.close();
    }
  }

  // Case 2: trace throws on success -> pending count still decrements exactly once
  {
    const traceBoom = new Error('trace failed');
    let h;
    h = createOutbound({
      dispatchServices: {
        flowCreationEnabled: () => false,
        beginOutbound(outcome) {
          if (outcome !== ZLinkRuntimeMessageFlowOutcome.ReplyReceived) return undefined;
          return {
            trace() {
              assert.equal(h.outbound.pendingRequestCount('orders'), 0);
              throw traceBoom;
            }
          };
        }
      }
    });
    try {
      const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('request'), 30_000);
      assert.equal(h.outbound.pendingRequestCount('orders'), 1);
      h.acceptRetry();
      h.reply.resolve(replyRaw.map((part) => ZLinkBufferMessage.from(part)));
      await assert.rejects(res.pending, (err) => err === traceBoom);
      assert.equal(h.outbound.pendingRequestCount('orders'), 0);
    } finally {
      h.close();
    }
  }

  // Case 3: trace throws on failure -> pending count still decrements exactly once
  {
    const traceBoom = new Error('failure trace failed');
    let h;
    h = createOutbound({
      dispatchServices: {
        flowCreationEnabled: () => false,
        beginOutbound(outcome) {
          if (outcome !== ZLinkRuntimeMessageFlowOutcome.ReplyReceived) return undefined;
          return {
            trace() {
              assert.equal(h.outbound.pendingRequestCount('orders'), 0);
              throw traceBoom;
            }
          };
        }
      }
    });
    try {
      const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('request'), 30_000);
      assert.equal(h.outbound.pendingRequestCount('orders'), 1);
      h.failRetry(new Error('retry boom'), true);
      await assert.rejects(res.pending, (err) => err === traceBoom);
      assert.equal(h.outbound.pendingRequestCount('orders'), 0);
    } finally {
      h.close();
    }
  }
});


function createSpySignal() {
  const controller = new AbortController();
  let added = 0;
  let removed = 0;
  const signal = {
    get aborted() { return controller.signal.aborted; },
    get reason() { return controller.signal.reason; },
    addEventListener(type, listener, options) {
      if (type === 'abort') added += 1;
      controller.signal.addEventListener(type, listener, options);
    },
    removeEventListener(type, listener, options) {
      if (type === 'abort') removed += 1;
      controller.signal.removeEventListener(type, listener, options);
    }
  };
  return {
    controller,
    signal,
    abort(reason) { controller.abort(reason); },
    get added() { return added; },
    get removed() { return removed; }
  };
}

function makeTrackedReplyParts(payload = { ok: true }) {
  let closeCount = 0;
  const raw = encodeChannelReplyParts(
    {
      kind: 1,
      channelName: 'orders',
      messageName: 'Ping',
      contentType: JSON_CONTENT_TYPE,
      correlationId: '00000000000000000000000000000001',
      deadline: null,
      topic: null,
      metadata: {}
    },
    payload,
    undefined,
    'record'
  );
  const parts = raw.map((part) => {
    const msg = ZLinkBufferMessage.from(part);
    msg.close = () => { closeCount += 1; };
    return msg;
  });
  return { parts, get closeCount() { return closeCount; } };
}

test('Backpressured request: deadline vs reply closes late reply once, and reply wins before deadline', async () => {
  // Case A1: deadline expires before admission -> withdraws and removes signal listener
  {
    const h = createOutbound({ observeSignal: true, targets: servingServer() });
    const spy = createSpySignal();
    try {
      const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('req'), 50, spy.signal);
      assert.equal(spy.added, 1);
      h.requests.registry.expire(performance.now() + 1000, performance.now() + 2000);
      await assert.rejects(
        res.pending,
        (err) => err instanceof framework.ZLinkFrameworkException &&
          err.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
      );
      assert.equal(h.withdrawals, 1);
      assert.equal(h.outbound.pendingRequestCount('orders'), 0);
      assert.equal(spy.removed, 1);
    } finally {
      h.close();
    }
  }

  // Case A2: deadline expires after admission -> late reply closed once
  {
    const h = createOutbound({ observeSignal: true, targets: servingServer() });
    const spy = createSpySignal();
    try {
      const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('req'), 50, spy.signal);
      h.acceptRetry();
      h.requests.registry.expire(performance.now() + 1000, performance.now() + 2000);
      await assert.rejects(
        res.pending,
        (err) => err instanceof framework.ZLinkFrameworkException &&
          err.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
      );
      assert.equal(h.withdrawals, 0);
      assert.equal(h.outbound.pendingRequestCount('orders'), 0);
      assert.equal(spy.removed, 1);
      const tracked = makeTrackedReplyParts({ late: true });
      h.reply.resolve(tracked.parts);
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(tracked.closeCount, tracked.parts.length);
    } finally {
      h.close();
    }
  }

  // Case B: reply arrives first -> subsequent expire is ignored and signal listener removed
  {
    const h = createOutbound({ observeSignal: true, targets: servingServer() });
    const spy = createSpySignal();
    try {
      const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('req'), 50, spy.signal);
      assert.equal(spy.added, 1);
      h.acceptRetry();
      const tracked = makeTrackedReplyParts({ fast: true });
      h.reply.resolve(tracked.parts);
      assert.deepEqual(await res.pending, { fast: true });
      assert.equal(tracked.closeCount, tracked.parts.length);
      assert.equal(spy.removed, 1);
      h.requests.registry.expire(performance.now() + 1000, performance.now() + 2000);
      assert.equal(h.outbound.pendingRequestCount('orders'), 0);
    } finally {
      h.close();
    }
  }
});

test('Backpressured request: pre-aborted signal attaches no listener; mid-flight abort cleans up and closes late reply once', async () => {
  // Case A: pre-aborted signal attaches 0 listeners and rejects with signal.reason
  {
    const h = createOutbound();
    const spy = createSpySignal();
    const abortReason = new Error('already cancelled');
    spy.abort(abortReason);
    try {
      const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('req'), 30_000, spy.signal);
      await assert.rejects(res.pending, (err) => err === abortReason);
      assert.equal(spy.added, 0);
      assert.equal(spy.removed, 0);
      assert.equal(h.outbound.pendingRequestCount('orders'), 0);
    } finally {
      h.close();
    }
  }

  // Case B: abort while waiting withdraws, skips onAdmitted, rejects .admitted, closes late reply once
  {
    const h = createOutbound({ observeSignal: true, targets: servingServer() });
    const spy = createSpySignal();
    const abortReason = new Error('cancelled mid-flight');
    let admittedCalls = 0;
    try {
      const req = createZLinkRequest(
        (onAdmitted) => h.outbound.requestResult(
          'orders', 'Ping', Buffer.from('req'), 30_000, spy.signal, undefined, () => {
            admittedCalls += 1;
            onAdmitted();
          }
        ),
        undefined,
        true
      );
      assert.equal(spy.added, 1);
      spy.abort(abortReason);
      await assert.rejects(req, (err) => err === abortReason);
      await assert.rejects(req.admitted, (err) => err === abortReason);
      assert.equal(h.withdrawals, 1);
      assert.equal(admittedCalls, 0);
      assert.equal(h.outbound.pendingRequestCount('orders'), 0);
    } finally {
      h.close();
    }
  }

  // Case C: abort after admission -> late reply closed once
  {
    const h = createOutbound({ observeSignal: true, targets: servingServer() });
    const spy = createSpySignal();
    const abortReason = new Error('cancelled after admit');
    try {
      const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('req'), 30_000, spy.signal);
      h.acceptRetry();
      spy.abort(abortReason);
      await assert.rejects(res.pending, (err) => err === abortReason);
      assert.equal(h.outbound.pendingRequestCount('orders'), 0);
      const tracked = makeTrackedReplyParts({ late: true });
      h.reply.resolve(tracked.parts);
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(tracked.closeCount, tracked.parts.length);
    } finally {
      h.close();
    }
  }
});

test('Backpressured request: shutdown vs reply closes late reply once and removes signal listener', async () => {
  const h = createOutbound({ observeSignal: true, targets: servingServer() });
  const spy = createSpySignal();
  try {
    const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('req'), 30_000, spy.signal);
    assert.equal(spy.added, 1);
    h.acceptRetry();
    h.close();
    await assert.rejects(res.pending, isShuttingDown);
    assert.equal(h.withdrawals, 0);
    assert.equal(h.outbound.pendingRequestCount('orders'), 0);
    assert.equal(spy.removed, 1);
    const tracked = makeTrackedReplyParts({ late: true });
    h.reply.resolve(tracked.parts);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(tracked.closeCount, tracked.parts.length);
  } finally {
    h.close();
  }
});

test('Backpressured request: reply arriving before admitted confirms .admitted, invokes onAdmitted once, and keeps sentRequests balanced', async () => {
  const h = createOutbound({ observeSignal: true, targets: servingServer() });
  const events = [];
  let admittedCalls = 0;
  try {
    const req = createZLinkRequest(
      (onAdmitted) => h.outbound.requestResult(
        'orders', 'Ping', Buffer.from('req'), 30_000, undefined, undefined, () => {
          admittedCalls += 1;
          events.push('onAdmitted');
          onAdmitted();
        }
      ),
      undefined,
      true
    );
    const admittedPromise = req.admitted.then(() => { events.push('admitted.resolved'); });
    const tracked = makeTrackedReplyParts({ early: true });
    // Queue reply fulfillment before admission fulfillment in the same turn so
    // handleReply runs while state is still WaitingAdmission, followed by handleAdmitted.
    h.reply.resolve(tracked.parts);
    h.acceptRetry();
    assert.deepEqual(await req, { early: true });
    await admittedPromise;
    assert.equal(tracked.closeCount, tracked.parts.length);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(admittedCalls, 1);
    assert.deepEqual(events, ['onAdmitted', 'admitted.resolved']);
    await h.requests.registry.sentRequests.answered();
    assert.equal(h.outbound.pendingRequestCount('orders'), 0);
  } finally {
    h.close();
  }
});

test('Backpressured request: DrainDeferred races with onAdmitted throw, admitted rejection, and deadline/abort', async () => {
  // Case A: onAdmitted throws in DrainDeferred -> caller receives onAdmitted error (matches prior behavior)
  {
    const h = createOutbound();
    const boom = new Error('onAdmitted boom in DrainDeferred');
    try {
      const res = h.outbound.requestResult(
        'orders', 'Ping', Buffer.from('req'), 30_000, undefined, undefined, () => { throw boom; }
      );
      h.acceptRetry();
      h.draining.abort();
      await assert.rejects(res.pending, (err) => err === boom);
      assert.equal(h.withdrawals, 0);
      assert.equal(h.outbound.pendingRequestCount('orders'), 0);
    } finally {
      h.close();
    }
  }

  // Case B: DrainDeferred + admitted rejection preserves retry error (not ShuttingDown)
  {
    const h = createOutbound();
    const retryErr = new Error('retry failed before drain');
    try {
      const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('req'), 30_000);
      h.failRetry(retryErr, true);
      h.draining.abort();
      await assert.rejects(res.pending, (err) => err === retryErr);
      assert.equal(h.outbound.pendingRequestCount('orders'), 0);
    } finally {
      h.close();
    }
  }

  // Case C: DrainDeferred + abort before admitted microtask -> abort wins, late reply closed once
  {
    const h = createOutbound();
    const spy = createSpySignal();
    const abortReason = new Error('abort beats DrainDeferred');
    try {
      const res = h.outbound.requestResult('orders', 'Ping', Buffer.from('req'), 30_000, spy.signal);
      h.acceptRetry();
      h.draining.abort();
      spy.abort(abortReason);
      await assert.rejects(res.pending, (err) => err === abortReason);
      assert.equal(h.outbound.pendingRequestCount('orders'), 0);
      const tracked = makeTrackedReplyParts({ late: true });
      h.reply.resolve(tracked.parts);
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(tracked.closeCount, tracked.parts.length);
    } finally {
      h.close();
    }
  }
});

test('Backpressured request: lazy .admitted produces no unhandledRejection when unobserved, and stays resolved on post-admit reply failure', async () => {
  const unhandled = [];
  const onUnhandled = (reason) => unhandled.push(reason);
  process.on('unhandledRejection', onUnhandled);
  try {
    // Case A: unobserved .admitted on failure -> no unhandledRejection
    {
      const h = createOutbound();
      try {
        const req = createZLinkRequest(
          (onAdmitted) => h.outbound.requestResult('orders', 'Ping', Buffer.from('req'), 30_000, undefined, undefined, onAdmitted),
          undefined,
          true
        );
        h.draining.abort();
        await assert.rejects(req, isShuttingDown);
        await new Promise((resolve) => setImmediate(resolve));
        assert.deepEqual(unhandled, []);
      } finally {
        h.close();
      }
    }

    // Case B: admitted succeeds, then reply fails -> .admitted stays resolved
    {
      const h = createOutbound({ targets: servingServer() });
      try {
        const req = createZLinkRequest(
          (onAdmitted) => h.outbound.requestResult('orders', 'Ping', Buffer.from('req'), 30_000, undefined, undefined, onAdmitted),
          undefined,
          true
        );
        h.acceptRetry();
        await req.admitted;
        const replyErr = new Error('server disconnected');
        h.reply.reject(replyErr);
        await assert.rejects(req, (err) => err === replyErr);
        await req.admitted;
        await h.requests.registry.sentRequests.answered();
        assert.deepEqual(unhandled, []);
      } finally {
        h.close();
      }
    }
  } finally {
    process.off('unhandledRejection', onUnhandled);
  }
});

test('Backpressured request: signal aborted during submission withdraws submission and rejects immediately', async () => {
  const spy = createSpySignal();
  const abortReason = new Error('aborted during submitRequest');
  let submitted = 0;
  let defaultSubmit;
  const h = createOutbound({
    submitRequest: () => {
      submitted += 1;
      spy.abort(abortReason);
      return defaultSubmit();
    }
  });
  // Capture the default backpressured submission from a fresh harness helper.
  const inner = createOutbound();
  defaultSubmit = () => inner.requestSubmission;
  try {
    const req = createZLinkRequest(
      (onAdmitted) =>
        h.outbound.requestResult(
          'orders',
          'Ping',
          Buffer.from('req'),
          30_000,
          spy.signal,
          undefined,
          onAdmitted
        ),
      undefined,
      true
    );
    assert.equal(submitted, 1);
    assert.equal(inner.withdrawals, 1);
    assert.equal(h.outbound.pendingRequestCount('orders'), 0);
    assert.equal(spy.added, 0);
    assert.equal(spy.removed, 0);
    await assert.rejects(req, (err) => err === abortReason);
    await assert.rejects(req.admitted, (err) => err === abortReason);
    await h.requests.registry.sentRequests.answered();
  } finally {
    h.close();
    inner.close();
  }

  // Case B: abort during payload encoding (property getter; framework-json-v1 rejects custom toJSON)
  {
    const encSpy = createSpySignal();
    const encReason = new Error('aborted during payload encoding');
    let encSubmitted = 0;
    const h2 = createOutbound({
      submitRequest: () => {
        encSubmitted += 1;
        return inner.requestSubmission;
      }
    });
    const payload = {
      get ping() {
        if (!encSpy.signal.aborted) encSpy.abort(encReason);
        return 1;
      }
    };
    try {
      const req = createZLinkRequest(
        (onAdmitted) =>
          h2.outbound.requestResult(
            'orders',
            'Ping',
            payload,
            30_000,
            encSpy.signal,
            undefined,
            onAdmitted
          ),
        undefined,
        true
      );
      assert.equal(encSubmitted, 0);
      assert.equal(h2.outbound.pendingRequestCount('orders'), 0);
      assert.equal(encSpy.added, 0);
      await assert.rejects(req, (err) => err === encReason);
      await assert.rejects(req.admitted, (err) => err === encReason);
    } finally {
      h2.close();
    }
  }
});
