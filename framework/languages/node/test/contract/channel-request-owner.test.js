const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkChannelOutboundOperations
} = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');
const {
  encodeChannelRecordBufferAtDeadline,
  encodeChannelErrorReplyParts
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}

function reply(value) {
  let closes = 0;
  const record = encodeChannelRecordBufferAtDeadline(
    2,
    'orders',
    'Reply',
    value,
    undefined,
    undefined,
    undefined,
    'correlation',
    false,
    new Map()
  );
  return {
    parts: [
      {
        data: () => record,
        close: () => {
          closes += 1;
        }
      }
    ],
    get closes() {
      return closes;
    }
  };
}

function fixture(result, signal, requests) {
  const completion = deferred();
  const admission = deferred();
  const traces = [];
  const outbound = new ZLinkChannelOutboundOperations(
    {
      clientDealerForOutbound: () => ({
        submitRequest: () => ({
          result,
          reply: completion.promise,
          admitted: admission.promise
        })
      })
    },
    undefined,
    {
      flowCreationEnabled: () => false,
      beginOutbound: (outcome, terminalResult) => ({
        trace: (fields) => traces.push({ outcome, terminalResult, ...fields })
      })
    },
    requests
  );
  const request = () => outbound.requestResult('orders', 'Get', { key: 1 }, 10000, signal);
  return { outbound, completion, admission, traces, request };
}

for (const result of [SubmitResult.Ok, SubmitResult.Backpressured]) {
  test(`ClientServer ${result} succeeds once, traces once and closes reply`, async () => {
    const f = fixture(result);
    const call = f.request();
    assert.equal(f.outbound.pendingRequestCount('orders'), 1);
    const received = reply({ ok: true });
    f.completion.resolve(received.parts);
    assert.deepEqual(await call.pending, { ok: true });
    assert.equal(received.closes, 1);
    assert.equal(f.outbound.pendingRequestCount('orders'), 0);
    assert.deepEqual(
      f.traces.map((item) => item.terminalResult),
      [undefined, 'succeeded']
    );
    assert.equal(f.traces[1].channelName, 'orders');
    assert.equal(f.traces[1].messageKind, 'request');
    assert.equal(f.traces[1].surface, f.traces[0].surface);
    assert.equal(f.traces[1].channelRouteKind, 'client_server');
    assert.equal(f.traces[1].packetName, 'Get');
    assert.equal(f.traces[1].serverRid, undefined);
    assert.equal(f.traces[1].correlationId, f.traces[0].correlationId);
  });

  test(`ClientServer ${result} fails once and restores pending count`, async () => {
    const f = fixture(result);
    const call = f.request();
    f.completion.reject(new Error('reply failed'));
    await assert.rejects(call.pending, /reply failed/);
    assert.equal(f.outbound.pendingRequestCount('orders'), 0);
    assert.deepEqual(
      f.traces.map((item) => item.terminalResult),
      [undefined, 'failed']
    );
  });
}

test('ClientServer immediate cancel closes a late reply and traces cancellation once', async () => {
  const controller = new AbortController();
  const f = fixture(SubmitResult.Ok, controller.signal);
  const call = f.request();
  controller.abort(new Error('cancelled'));
  await assert.rejects(call.pending, /cancelled/);
  const late = reply({ ok: true });
  f.completion.resolve(late.parts);
  await new Promise(setImmediate);
  assert.equal(late.closes, 1);
  assert.equal(f.outbound.pendingRequestCount('orders'), 0);
  assert.deepEqual(
    f.traces.map((item) => item.terminalResult),
    [undefined, 'cancelled']
  );
});

test('ClientServer immediate cancel ignores a late binding failure', async () => {
  const controller = new AbortController();
  const f = fixture(SubmitResult.Ok, controller.signal);
  const call = f.request();
  controller.abort(new Error('cancelled'));
  await assert.rejects(call.pending, /cancelled/);
  f.completion.reject(new Error('late failure'));
  await new Promise(setImmediate);
  assert.equal(f.outbound.pendingRequestCount('orders'), 0);
  assert.deepEqual(
    f.traces.map((item) => item.terminalResult),
    [undefined, 'cancelled']
  );
});

test('ClientServer immediate reply wins over a later cancellation', async () => {
  const controller = new AbortController();
  const f = fixture(SubmitResult.Ok, controller.signal);
  const call = f.request();
  const received = reply({ ok: true });
  f.completion.resolve(received.parts);
  assert.deepEqual(await call.pending, { ok: true });
  controller.abort();
  assert.equal(received.closes, 1);
  assert.deepEqual(
    f.traces.map((item) => item.terminalResult),
    [undefined, 'succeeded']
  );
});

test('ClientServer admission callback failure closes abandoned reply', async () => {
  const f = fixture(SubmitResult.Ok);
  const call = f.outbound.requestResult('orders', 'Get', {}, 10000, undefined, undefined, () => {
    throw new Error('admission callback');
  });
  await assert.rejects(call.pending, /admission callback/);
  const late = reply({ ok: true });
  f.completion.resolve(late.parts);
  await new Promise(setImmediate);
  assert.equal(late.closes, 1);
  assert.equal(f.outbound.pendingRequestCount('orders'), 0);
  assert.deepEqual(
    f.traces.map((item) => item.terminalResult),
    [undefined, 'failed']
  );
});

test('ClientServer immediate admission preserves a backend-shaped caller exception', async () => {
  const {
    ZLinkBackendResultError
  } = require('../../packages/framework/dist/runtime/backend/runtime-values');
  const f = fixture(SubmitResult.Ok);
  const callerError = new ZLinkBackendResultError('submit', SubmitResult.InvalidState);
  const call = f.outbound.requestResult('orders', 'Get', {}, 10000, undefined, undefined, () => {
    throw callerError;
  });
  await assert.rejects(call.pending, (error) => error === callerError);
  const late = reply({ ok: true });
  f.completion.resolve(late.parts);
  await new Promise(setImmediate);
  assert.equal(late.closes, 1);
  assert.equal(f.outbound.pendingRequestCount('orders'), 0);
});

for (const result of [SubmitResult.Ok, SubmitResult.Backpressured]) {
  test(`ClientServer ${result} same-turn reply and cancellation choose cancellation once`, async () => {
    const controller = new AbortController();
    const f = fixture(result, controller.signal);
    const call = f.request();
    const received = reply({ ok: true });
    f.completion.resolve(received.parts);
    controller.abort(new Error('same turn'));
    await assert.rejects(call.pending, /same turn/);
    await new Promise(setImmediate);
    assert.equal(received.closes, 1);
    assert.equal(f.outbound.pendingRequestCount('orders'), 0);
    assert.deepEqual(
      f.traces.map((item) => item.terminalResult),
      [undefined, 'cancelled']
    );
  });
}

test('ClientServer backpressured cancellation closes a late reply', async () => {
  const controller = new AbortController();
  const f = fixture(SubmitResult.Backpressured, controller.signal);
  const call = f.request();
  controller.abort(new Error('cancelled'));
  await assert.rejects(call.pending, /cancelled/);
  const late = reply({ ok: true });
  f.completion.resolve(late.parts);
  await new Promise(setImmediate);
  assert.equal(late.closes, 1);
  assert.equal(f.outbound.pendingRequestCount('orders'), 0);
  assert.deepEqual(
    f.traces.map((item) => item.terminalResult),
    [undefined, 'cancelled']
  );
});

for (const result of [SubmitResult.Ok, SubmitResult.Backpressured]) {
  test(`ClientServer ${result} remote error preserves its kind and has no local terminal trace`, async () => {
    const {
      ZLinkFrameworkException,
      ZLinkFrameworkErrorKind
    } = require('../../packages/framework/dist/internal');
    const f = fixture(result);
    const call = f.request();
    const encoded = encodeChannelErrorReplyParts(
      { channelName: 'orders', messageName: 'Get', correlationId: 'correlation', metadata: {} },
      new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Rejected, 'remote rejection'),
      {},
      'record'
    );
    let closes = 0;
    f.completion.resolve([
      {
        data: () => encoded[0],
        close: () => {
          closes += 1;
        }
      }
    ]);
    await assert.rejects(
      call.pending,
      (error) =>
        error.kind === ZLinkFrameworkErrorKind.Rejected && error.message === 'remote rejection'
    );
    assert.equal(closes, 1);
    assert.equal(f.outbound.pendingRequestCount('orders'), 0);
    assert.deepEqual(
      f.traces.map((item) => item.terminalResult),
      [undefined]
    );
  });

  test(`ClientServer ${result} codec failure closes the reply and traces failure once`, async () => {
    const f = fixture(result);
    const call = f.request();
    let closes = 0;
    f.completion.resolve([
      {
        data: () => Buffer.from('invalid channel record'),
        close: () => {
          closes += 1;
        }
      }
    ]);
    await assert.rejects(call.pending, (error) => error instanceof Error);
    assert.equal(closes, 1);
    assert.equal(f.outbound.pendingRequestCount('orders'), 0);
    assert.deepEqual(
      f.traces.map((item) => item.terminalResult),
      [undefined, 'failed']
    );
  });
}

test('ClientServer request cancelled while it is submitted closes the late reply', async () => {
  const controller = new AbortController();
  const completion = deferred();
  const reason = new Error('cancelled during submit');
  const outbound = new ZLinkChannelOutboundOperations(
    {
      clientDealerForOutbound: () => ({
        submitRequest: () => {
          controller.abort(reason);
          return {
            result: SubmitResult.Backpressured,
            reply: completion.promise,
            admitted: Promise.resolve()
          };
        }
      })
    },
    undefined,
    { flowCreationEnabled: () => false, beginOutbound: () => undefined }
  );
  const call = outbound.requestResult('orders', 'Get', { key: 1 }, 10000, controller.signal);
  await assert.rejects(call.pending);
  const late = reply({ ok: true });
  completion.resolve(late.parts);
  await new Promise(setImmediate);
  assert.equal(late.closes, 1);
  assert.equal(outbound.pendingRequestCount('orders'), 0);
});

test('ClientServer backpressured request expires at its original deadline', async () => {
  const f = fixture(SubmitResult.Backpressured);
  const call = f.outbound.requestResult('orders', 'Get', { key: 1 }, 5);
  await assert.rejects(call.pending, (error) => error instanceof Error);
  assert.equal(f.outbound.pendingRequestCount('orders'), 0);
  assert.deepEqual(
    f.traces.map((item) => item.terminalResult),
    [undefined, 'failed']
  );
});

test('ClientServer backpressured decode failure keeps the exact error object', async () => {
  const f = fixture(SubmitResult.Backpressured);
  const call = f.request();
  const expected = new Error('record access failed');
  let closes = 0;
  f.completion.resolve([
    {
      data() {
        throw expected;
      },
      close() {
        closes += 1;
      }
    }
  ]);
  await assert.rejects(call.pending, (error) => error === expected);
  assert.equal(closes, 1);
  assert.equal(f.outbound.pendingRequestCount('orders'), 0);
  assert.deepEqual(
    f.traces.map((item) => item.terminalResult),
    [undefined, 'failed']
  );
});

test('ClientServer decode error goes through a mapper the caller already installed', async () => {
  const {
    RequestRuntime
  } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
  const requests = new RequestRuntime();
  const existing = requests.begin(10000);
  existing.mapCaller(
    (value) => value,
    (error) => new Error('prior mapper', { cause: error })
  );
  const f = fixture(SubmitResult.Backpressured, undefined, requests);
  const call = f.outbound.requestResult(
    'orders',
    'Get',
    { key: 1 },
    10000,
    undefined,
    undefined,
    undefined,
    existing
  );
  const expected = new Error('decode failure');
  let closes = 0;
  f.completion.resolve([
    {
      data() {
        throw expected;
      },
      close() {
        closes += 1;
      }
    }
  ]);
  await assert.rejects(
    call.pending,
    (error) => error.message === 'prior mapper' && error.cause === expected
  );
  assert.equal(closes, 1);
  assert.equal(f.outbound.pendingRequestCount('orders'), 0);
});
