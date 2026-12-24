const assert = require('node:assert/strict');
const { getEventListeners } = require('node:events');
const test = require('node:test');
const { setImmediate: nextTurn } = require('node:timers/promises');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkChannelOutboundOperations
} = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');
const {
  encodeChannelRecordBufferAtDeadline
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ZLinkBackendResultError
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  RequestRuntime
} = require('../../packages/framework/dist/runtime/foundation/request-runtime');
const {
  createZLinkRequest,
  mapZLinkRequestReply
} = require('../../packages/framework/dist/runtime/messaging/request-result');
const {
  wrapSocket
} = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');

const { SubmitResult, RequestResult } = zlink;
const { ZLinkFrameworkErrorKind, ZLinkFrameworkException } = framework;
const CONTENT_TYPE = 'application/x-request-end';
const TIMEOUT_MS = 100;

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}

// One ClientServer request on a fake binding. The test decides the clock and
// the order of every completion.
function start(
  t,
  result,
  {
    signalled = false,
    yielded = false,
    registryClosed = false,
    onSubmit,
    submitError,
    onDecode
  } = {}
) {
  let now = 1_000;
  t.mock.method(performance, 'now', () => now);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const unhandled = [];
  const onUnhandled = (reason) => unhandled.push(reason);
  process.on('unhandledRejection', onUnhandled);
  t.after(() => process.off('unhandledRejection', onUnhandled));

  const runtime = new RequestRuntime();
  t.after(() => runtime.close());
  if (registryClosed) runtime.registry.close();
  const controller = new AbortController();
  const completion = deferred();
  const admission = deferred();
  const state = { traces: [], codecs: 0, closes: 0, admissions: 0 };
  const serializer = {
    contentType: CONTENT_TYPE,
    serialize: (value) =>
      framework.ZLinkEncodedPayload.from(Buffer.from(JSON.stringify(value)), CONTENT_TYPE),
    deserialize(payload) {
      state.codecs += 1;
      onDecode?.(controller);
      return JSON.parse(Buffer.from(payload.data()).toString('utf8'));
    }
  };
  const codecs = { serializers: new Map([[CONTENT_TYPE, serializer]]) };
  const builder = {
    message: () => builder,
    timeout: () => builder,
    submit() {
      onSubmit?.(controller);
      if (submitError !== undefined) throw submitError;
      return {
        result,
        admitted: result === SubmitResult.Ok ? Promise.resolve() : admission.promise,
        reply: completion.promise
      };
    }
  };
  const socket = wrapSocket({ request: () => builder, close() {} });
  t.after(() => socket.dispose());
  const outbound = new ZLinkChannelOutboundOperations(
    { clientDealerForOutbound: () => socket },
    codecs,
    {
      flowCreationEnabled: () => false,
      beginOutbound: (_outcome, terminal) =>
        terminal === undefined ? undefined : { trace: () => state.traces.push(terminal) }
    },
    runtime
  );
  const submit = (onAdmitted) =>
    outbound.requestResult(
      'orders',
      'Get',
      { key: 1 },
      TIMEOUT_MS,
      signalled ? controller.signal : undefined,
      undefined,
      onAdmitted &&
        (() => {
          state.admissions += 1;
          onAdmitted();
        })
    );
  const request = yielded ? mapZLinkRequestReply(submit()) : createZLinkRequest(submit);
  const caller = request.then(
    (value) => ({ value }),
    (error) => ({ error })
  );
  const admitted = request.admitted?.then(
    () => ({ value: 'admitted' }),
    (error) => ({ error })
  );
  const record = encodeChannelRecordBufferAtDeadline(
    2,
    'orders',
    'Reply',
    { answer: 42 },
    undefined,
    undefined,
    codecs,
    'correlation',
    false,
    new Map()
  );
  const parts = [{ data: () => record, close: () => (state.closes += 1) }];
  return {
    state,
    runtime,
    controller,
    completion,
    admission,
    request,
    caller,
    admitted,
    unhandled,
    reply: () => completion.resolve(parts),
    expire() {
      now += TIMEOUT_MS;
      t.mock.timers.tick(TIMEOUT_MS);
    },
    async settled({ closes = 1, codecs: decoded = 1, trace }) {
      await nextTurn();
      await nextTurn();
      assert.deepEqual(state.traces, [trace]);
      assert.equal(outbound.pendingRequestCount('orders'), 0);
      assert.equal(runtime.registry.size, 0);
      assert.equal(state.closes, closes, 'the reply payload is released once');
      assert.equal(state.codecs, decoded, 'a delivered reply is decoded once');
      assert.deepEqual(unhandled, []);
      assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
    }
  };
}

const PATHS = [
  ['accepted', SubmitResult.Ok],
  ['waiting', SubmitResult.Backpressured]
];

// The events that can end a request, and what the caller must see when each is first.
const reason = new Error('caller cancelled');
const EVENTS = {
  reply: {
    run: (f) => f.reply(),
    trace: 'succeeded',
    check: (result) => assert.deepEqual(result.value, { answer: 42 })
  },
  deadline: {
    run: (f) => f.expire(),
    trace: 'failed',
    check: (result) => assert.equal(result.error.kind, ZLinkFrameworkErrorKind.DeadlineExceeded)
  },
  cancel: {
    run: (f) => f.controller.abort(reason),
    trace: 'cancelled',
    check: (result) => assert.equal(result.error, reason)
  },
  shutdown: {
    run: (f) => f.runtime.close(),
    trace: 'shutdown',
    check: (result) => assert.equal(result.error.kind, ZLinkFrameworkErrorKind.ShuttingDown)
  }
};

// A waiting request: every ordered pair, in the same turn and one turn apart.
for (const first of Object.keys(EVENTS)) {
  for (const second of Object.keys(EVENTS)) {
    if (first === second) continue;
    for (const apart of [true, false]) {
      // The binding hands a reply over in a microtask, so an event of the same turn precedes it.
      const winner = first === 'reply' && !apart ? second : first;
      test(`waiting request: ${first} then ${second} (${apart ? 'next turn' : 'same turn'}) ends as ${winner}`, async (t) => {
        const f = start(t, SubmitResult.Backpressured, { signalled: true });
        f.admission.resolve();
        await nextTurn();
        EVENTS[first].run(f);
        if (apart) await nextTurn();
        EVENTS[second].run(f);
        const result = await f.caller;
        if (first !== 'reply' && second !== 'reply') f.reply();
        EVENTS[winner].check(result);
        await f.settled({ trace: EVENTS[winner].trace });
      });
    }
  }
}

// An accepted request: Core and the binding deliver one reply or failure, so only the caller's
// cancellation competes with it.
const FAILURES = {
  deadline: [RequestResult.TimedOut, ZLinkFrameworkErrorKind.DeadlineExceeded, 'failed'],
  shutdown: [RequestResult.Terminated, ZLinkFrameworkErrorKind.ShuttingDown, 'shutdown']
};
for (const physical of ['reply', 'deadline', 'shutdown']) {
  for (const order of ['cancel first', 'cancel in the same turn', 'cancel later']) {
    test(`accepted request: ${physical}, ${order}`, async (t) => {
      const f = start(t, SubmitResult.Ok, { signalled: true });
      const deliver = () =>
        physical === 'reply'
          ? f.reply()
          : f.completion.reject(new zlink.RequestError(FAILURES[physical][0]));
      if (order === 'cancel first') f.controller.abort(reason);
      else deliver();
      if (order !== 'cancel in the same turn') await nextTurn();
      if (order === 'cancel first') deliver();
      else f.controller.abort(reason);
      const result = await f.caller;
      const counts = physical === 'reply' ? {} : { closes: 0, codecs: 0 };
      if (order !== 'cancel later') {
        assert.equal(result.error, reason);
        await f.settled({ trace: 'cancelled', ...counts });
      } else if (physical === 'reply') {
        assert.deepEqual(result.value, { answer: 42 });
        await f.settled({ trace: 'succeeded' });
      } else {
        assert.equal(result.error.kind, FAILURES[physical][1]);
        await f.settled({ trace: FAILURES[physical][2], ...counts });
      }
    });
  }
}

for (const [path, result] of PATHS) {
  test(`${path} request: a late reply that cannot be decoded changes nothing`, async (t) => {
    const f = start(t, result, {
      signalled: true,
      onDecode() {
        throw new Error('late decode failure');
      }
    });
    f.controller.abort(reason);
    f.reply();
    assert.equal((await f.caller).error, reason);
    await f.settled({ trace: 'cancelled' });
  });

  test(`${path} request: cancelled during its submit ends as cancelled`, async (t) => {
    const f = start(t, result, { signalled: true, onSubmit: (c) => c.abort(reason) });
    assert.equal((await f.caller).error, reason);
    f.reply();
    await f.settled({ trace: 'cancelled' });
  });

  test(`${path} request: cancelled while its reply is decoded ends as cancelled`, async (t) => {
    const f = start(t, result, { signalled: true, onDecode: (c) => c.abort(reason) });
    f.reply();
    assert.equal((await f.caller).error, reason);
    await f.settled({ trace: 'cancelled' });
  });
}

for (const [path, result] of PATHS) {
  for (const event of ['reply', 'cancel']) {
    test(`${path} request ended by yield: ${event}`, async (t) => {
      const f = start(t, result, { signalled: true, yielded: true });
      f.admission.resolve();
      EVENTS[event].run(f);
      EVENTS[event].check(await f.caller);
      if (event === 'cancel') f.reply();
      await f.settled({ trace: EVENTS[event].trace });
    });
  }
}

// A cancellation is recognised by its identity, whatever the application aborts with.
const REASONS = {
  'a remote error of another request': Object.assign(
    new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Rejected, 'remote'),
    { origin: 'framework' }
  ),
  NaN: Number.NaN,
  null: null
};
for (const [path, result] of PATHS) {
  for (const [name, cause] of Object.entries(REASONS)) {
    test(`${path} request: cancelled with ${name} is traced as cancelled`, async (t) => {
      const f = start(t, result, { signalled: true });
      f.controller.abort(cause);
      const { error } = await f.caller;
      if (cause === null) assert.equal(error.name, 'AbortError');
      else assert.ok(Object.is(error, cause));
      f.reply();
      await f.settled({ trace: 'cancelled' });
    });
  }
}

for (const late of ['reply', 'failure']) {
  test(`a submitted request that cannot be registered consumes its late ${late}`, async (t) => {
    const f = start(t, SubmitResult.Backpressured, { signalled: true, registryClosed: true });
    assert.match((await f.caller).error.message, /registry is closed/);
    if (late === 'reply') {
      f.admission.resolve();
      f.reply();
      await f.settled({ trace: 'failed' });
    } else {
      const terminated = new zlink.SubmitError(SubmitResult.Terminated, 0);
      f.admission.reject(terminated);
      f.completion.reject(terminated);
      await f.settled({ trace: 'failed', closes: 0, codecs: 0 });
    }
  });
}

test('a submit failure wins over a cancellation during the submit and reaches the caller as a public error', async (t) => {
  const f = start(t, SubmitResult.Ok, {
    signalled: true,
    onSubmit: (c) => c.abort(reason),
    submitError: new zlink.SubmitError(SubmitResult.NotConnected, 0)
  });
  const { error } = await f.caller;
  assert.ok(error instanceof ZLinkFrameworkException);
  assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
  assert.ok(error.cause instanceof ZLinkBackendResultError);
  await f.settled({ trace: 'failed', closes: 0, codecs: 0 });
});

test('a waiting request whose admission and reply fail together ends once with one error', async (t) => {
  const f = start(t, SubmitResult.Backpressured, { signalled: true });
  const terminated = new zlink.SubmitError(SubmitResult.Terminated, 0);
  f.admission.reject(terminated);
  f.completion.reject(terminated);
  const { error } = await f.caller;
  assert.ok(error instanceof ZLinkFrameworkException);
  assert.equal(error.kind, ZLinkFrameworkErrorKind.ShuttingDown);
  assert.equal((await f.admitted).error, error, 'both stages end with the same error');
  await f.settled({ trace: 'shutdown', closes: 0, codecs: 0 });
});

test('a finished admission is not resolved again by the reply', async (t) => {
  const repeated = [];
  const onRepeated = (type) => repeated.push(type);
  process.on('multipleResolves', onRepeated);
  t.after(() => process.off('multipleResolves', onRepeated));
  const f = start(t, SubmitResult.Backpressured);
  f.admission.resolve();
  assert.equal((await f.admitted).value, 'admitted');
  f.reply();
  assert.deepEqual((await f.caller).value, { answer: 42 });
  await f.settled({ trace: 'succeeded' });
  assert.deepEqual(repeated, []);
});

// client-server-hot-path-cost.test.js counts the admission of a waiting request.
for (const signalled of [false, true]) {
  test(`accepted request ${signalled ? 'with' : 'without'} a signal reports its admission once`, async (t) => {
    const f = start(t, SubmitResult.Ok, { signalled });
    assert.equal(f.state.admissions, 1, 'the admission is reported during the submit');
    f.reply();
    assert.deepEqual((await f.caller).value, { answer: 42 });
    assert.equal((await f.admitted).value, 'admitted');
    await f.settled({ trace: 'succeeded' });
    assert.equal(f.state.admissions, 1);
  });
}

// The caller's admission stage fails first; the binding then succeeds late.
const ADMISSION_FAILURES = {
  'the binding rejects the admission': {
    run: (f) => f.admission.reject(new zlink.SubmitError(SubmitResult.Terminated, 0)),
    trace: 'shutdown',
    admissions: 0
  },
  'the deadline ends the wait': { run: (f) => f.expire(), trace: 'failed', admissions: 1 }
};
for (const [name, { run, trace, admissions }] of Object.entries(ADMISSION_FAILURES)) {
  test(`waiting request: a late success changes nothing after ${name}`, async (t) => {
    const f = start(t, SubmitResult.Backpressured);
    run(f);
    const { error } = await f.caller;
    assert.ok(error instanceof ZLinkFrameworkException);
    assert.equal((await f.admitted).error, error);
    assert.equal(f.state.admissions, 0);
    f.admission.resolve();
    f.reply();
    await f.settled({ trace });
    assert.equal(f.state.admissions, admissions, 'the binding reports at most one admission');
    await assert.rejects(f.request.admitted, (late) => late === error);
  });
}
