const assert = require('node:assert/strict');
const test = require('node:test');

const framework = require('../../packages/framework/dist/internal');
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
    { flowCreationEnabled: () => false, beginOutbound: () => undefined },
    requests,
    () => signal
  );
  return {
    admission,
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
  let submissions = 0;
  let withdrawals = 0;
  let nested;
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
