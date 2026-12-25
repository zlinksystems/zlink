'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { setTimeout: delay } = require('node:timers/promises');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ClientServerReplyQueue
} = require('../../packages/framework/dist/runtime/channels/client-server-reply-queue');

function createHarness() {
  let writableHandler;
  const watchCalls = [];
  const sent = [];
  let acceptReplies = false;

  const router = {
    setWritableHandler(handler) {
      writableHandler = handler;
      watchCalls.push(handler === undefined ? 'clear' : 'set');
    },
    reply(routingId, replyToken) {
      const parts = [];
      const operation = {
        message(part) {
          parts.push(part);
          return operation;
        },
        submit() {
          if (!acceptReplies) {
            const error = new Error('send queue full');
            error.result = SubmitResult.Backpressured;
            throw error;
          }
          sent.push({ routingId, replyToken, body: parts[0].toString('utf8') });
          return true;
        }
      };
      return operation;
    }
  };

  const dispatchErrors = { report() {} };
  const queue = new ClientServerReplyQueue('orders', dispatchErrors);

  function submit(token, body) {
    return queue.submit(
      {
        router,
        routingId: 'client-1',
        replyToken: token,
        routeGeneration: 1n,
        header: { messageName: 'OrderReply', deadline: null },
        receivedAt: new Date(),
        receivedAtMs: performance.now()
      },
      [Buffer.from(body, 'utf8')]
    );
  }

  return {
    queue,
    submit,
    sent,
    watchCalls,
    get writableHandler() {
      return writableHandler;
    },
    setAcceptReplies(value) {
      acceptReplies = value;
    }
  };
}

test('does not watch send space while no reply progressed', async () => {
  const harness = createHarness();
  try {
    harness.submit(1n, 'first');
    assert.deepEqual(harness.watchCalls, ['set']);
    assert.equal(typeof harness.writableHandler, 'function');

    // First retry makes no progress, so the writable handler is cleared once.
    // Later retry intervals while still unchanged do not re-register or re-clear it.
    await delay(40);
    assert.deepEqual(harness.watchCalls, ['set', 'clear']);
    assert.equal(harness.writableHandler, undefined);
    assert.equal(harness.sent.length, 0);
  } finally {
    harness.queue.close();
  }
});

test('drains waiting replies in order once send space opens', async () => {
  const harness = createHarness();
  try {
    harness.submit(1n, 'one');
    harness.submit(2n, 'two');
    harness.submit(3n, 'three');

    await delay(25);
    assert.equal(harness.writableHandler, undefined);
    assert.equal(harness.sent.length, 0);

    harness.setAcceptReplies(true);
    await harness.queue.whenEmpty(AbortSignal.timeout(1_000));
    assert.deepEqual(
      harness.sent.map((entry) => [entry.replyToken, entry.body]),
      [
        [1n, 'one'],
        [2n, 'two'],
        [3n, 'three']
      ]
    );
    assert.equal(harness.writableHandler, undefined);
  } finally {
    harness.queue.close();
  }
});
