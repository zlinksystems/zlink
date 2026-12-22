const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');
const { encodeChannelEnvelopeParts } = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const assert = require('node:assert/strict');
const test = require('node:test');
const { createHook } = require('node:async_hooks');
const framework = require('../../packages/framework/dist/internal');
const {
  createZLinkRequest, prepareZLinkRequestReply, identityRequestReply
} = require('../../packages/framework/dist/runtime/messaging/request-result');

class Probe {}

function deferred() {
  let resolve, reject;
  const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}

function fixture() {
  const terminal = deferred();
  const source = {
    ...terminal,
    resolve(value) {
      terminal.resolve({ terminalResult: 0, failureCode: 0,
        parts: encodeChannelEnvelopeParts(2 /* Response */, 'mesh', 'Reply', value, undefined, undefined, undefined, '11111111111111111111111111111111')
          .map(part => ZLinkBufferMessage.from(part)) });
    }
  };
  const codec = {
    serialize: value => ZLinkBufferMessage.from(JSON.stringify(value)),
    deserialize: message => JSON.parse(Buffer.from(message.data()).toString())
  };
  const node = {
    requestToNode: () => ({ high: 1n, low: 1n }),
    requestToChannel: () => ({ high: 1n, low: 1n })
  };
  const table = { submit(operation, _signal, entry, receiver) {
      operation();
      void source.promise.then(
        (value) => receiver.operationCompleted(entry.id, value),
        (error) => receiver.operationFailed(entry.id, error)
      );
      return entry.promise;
    } };
  const transport = new framework.ZLinkRuntimeRouteTransport(
    () => undefined, undefined,
    () => ({ meshNode: () => node, meshCompletionTable: () => table }),
    { serializers: new Map([['application/json', codec]]) }, undefined, undefined, undefined, () => false
  );
  const registration = framework.createFrameworkRegistration({
    spotNodes: { mesh: { router: { bind: 'tcp://127.0.0.1:0' } } }
  });
  const client = new framework.DefaultZLinkRouteClient(registration, transport);
  return { source, transport, node, client, codec };
}

// Spec 08 E5 and Submit §11 require one new caller turn. Typed decode and
// admission confirmation consume the same result within that turn.
test('typed completion and public admission execute one result reaction', async () => {
  const f = fixture();
  const reactions = new Set();
  let capture = false, callbacks = 0;
  const hook = createHook({
    init(id, type) { if (capture && type === 'PROMISE') reactions.add(id); },
    before(id) { if (reactions.has(id)) callbacks++; }
  });
  hook.enable();
  let request;
  try {
    capture = true;
    request = f.client.requestToNode('mesh', 'peer', new Probe()).submit();
    capture = false;
    f.source.resolve('reply');
    assert.equal(await request, 'reply');
    await request.admitted;
    assert.equal(callbacks, 1, 'one typed-result/admission reaction, with no wrapper forwarding');
  } finally { capture = false; hook.disable(); }
});

for (const cause of ['decode', 'submission', 'encode']) {
  test(`${cause} failure reaches both public stages with the same cause`, async () => {
    const f = fixture();
    const error = cause === 'submission'
      ? new framework.ZLinkBackendResultError(
        'submit', framework.SubmitResult.Terminated, 0, { phase: 'submit' })
      : new Error(cause);
    if (cause === 'decode') f.codec.deserialize = () => { throw error; };
    if (cause === 'encode') f.codec.serialize = () => { throw error; };
    const request = f.client.requestToNode('mesh', 'peer', new Probe()).submit();
    const observed = Promise.allSettled([request, request.admitted]);
    if (cause === 'submission') f.source.reject(error);
    else f.source.resolve('reply');
    const outcomes = await observed;
    assert.equal(outcomes[0].status, 'rejected');
    assert.equal(outcomes[1].status, 'rejected');
    assert.equal(outcomes[0].reason, outcomes[1].reason);
    if (cause === 'submission') {
      assert.equal(outcomes[0].reason.cause, error);
      assert.equal(outcomes[0].reason.kind, framework.ZLinkFrameworkErrorKind.ShuttingDown);
    }
    else assert.equal(outcomes[0].reason, error);
  });
}

for (const target of ['node', 'channel']) {
  test(`${target} request preserves caller failure identity at both public stages`, async () => {
    const { createAbortError } = require('../../packages/framework/dist/runtime/abort');
    for (const failure of [
      new TypeError('invalid argument'),
      new RangeError('invalid range'),
      new framework.ZLinkConfigurationException('invalid configuration'),
      createAbortError(),
      new DOMException('cancelled', 'AbortError'),
      new framework.ZLinkFrameworkException(framework.ZLinkFrameworkErrorKind.Rejected, 'classified')
    ]) {
      const f = fixture();
      const request = target === 'node'
        ? f.client.requestToNode('mesh', 'peer', new Probe()).submit()
        : createZLinkRequest((admitted) => f.transport.requestToChannel('mesh', 'channel', 'Probe', {}, 1000, undefined, undefined, admitted));
      const observed = Promise.allSettled([request, request.admitted]);
      f.source.reject(failure);
      const outcomes = await observed;
      for (const outcome of outcomes) {
        assert.equal(outcome.status, 'rejected');
        assert.equal(outcome.reason, failure);
      }
    }
  });
  test(`unclassified ${target} submission failure rejects both public stages with InternalFailure and its original cause`, async () => {
    const f = fixture();
    const error = new Error('unclassified submission');
    const request = target === 'node'
      ? f.client.requestToNode('mesh', 'peer', new Probe()).submit()
      : createZLinkRequest((admitted) => f.transport.requestToChannel('mesh', 'channel', 'Probe', {}, 1000, undefined, undefined, admitted));
    const observed = Promise.allSettled([request, request.admitted]);
    f.source.reject(error);
    const outcomes = await observed;
    assert.equal(outcomes[0].status, 'rejected');
    assert.equal(outcomes[1].status, 'rejected');
    assert.equal(outcomes[0].reason, outcomes[1].reason);
    assert.ok(outcomes[0].reason instanceof framework.ZLinkFrameworkException);
    assert.equal(outcomes[0].reason.kind, framework.ZLinkFrameworkErrorKind.InternalFailure);
    assert.equal(outcomes[0].reason.cause, error);
  });
}

for (const throws of [false, true]) {
  test(`failure mapping preserves admission when mapper throws=${throws}`, async () => {
    const source = deferred();
    const error = new Error('mapped failure');
    const request = createZLinkRequest((_admitted) => prepareZLinkRequestReply(source.promise, identityRequestReply, () => { if (throws) throw error; return error; }));
    const observed = Promise.allSettled([request, request.admitted]);
    source.reject(new Error('source failure'));
    const outcomes = await observed;
    assert.equal(outcomes[0].reason, outcomes[1].reason);
    assert.equal(outcomes[0].reason, error);
  });
}

test('typed decode and caller run after terminal publication returns', async () => {
  const f = fixture();
  let publishing = true;
  f.codec.deserialize = message => {
    assert.equal(publishing, false);
    return JSON.parse(Buffer.from(message.data()).toString());
  };
  const request = f.client.requestToNode('mesh', 'peer', new Probe()).submit();
  f.source.resolve('reply');
  publishing = false;
  assert.equal(await request, 'reply');
});

for (const kind of ['client-server', 'source-spot']) {
  test(`${kind} synchronous forwarding failure remains a rejected Promise`, async () => {
    const error = new Error('forward failed');
    let transport;
    if (kind === 'client-server') {
      const { ZLinkChannelRuntimeManager } = require('../../packages/framework/dist/runtime/channels/channel-runtime-manager');
      transport = new ZLinkChannelRuntimeManager(
        framework.createFrameworkRegistration({
          channels: {
            channel: {
              client: { manualConnections: ['tcp://127.0.0.1:1'] }
            }
          }
        }),
        {
          createDealerSocket() {
            throw error;
          }
        },
        {}
      );
    } else {
      transport = new framework.ZLinkRuntimeRouteTransport(() => { throw error; });
    }
    let pending;
    const request = createZLinkRequest((admitted) => {
      assert.doesNotThrow(() => {
        pending = kind === 'client-server'
          ? transport.request('channel', undefined, {}, 1000, undefined, undefined, admitted)
          : transport.requestFromSpotToSpot({}, {}, {}, { onAdmitted: admitted });
      });
      return pending;
    });
    assert.ok(pending.pending instanceof Promise);
    assert.ok(request instanceof Promise);
    const outcomes = await Promise.allSettled([request, request.admitted]);
    assert.equal(outcomes[0].reason, error);
    assert.equal(outcomes[1].reason, error);
  });
}

test('channel synchronous completion submission failure records the original metric outcome', async () => {
  const { createInternalFrameworkException, ZLinkFrameworkInternalErrorKind } = require('../../packages/framework/dist/runtime/framework-errors-internal');
  const error = createInternalFrameworkException(ZLinkFrameworkInternalErrorKind.RequestTargetNotFound, 'missing');
  const metrics = [];
  const transport = new framework.ZLinkRuntimeRouteTransport(
    () => undefined, undefined,
    () => ({ meshNode: () => ({}), meshCompletionTable: () => { throw error; } }),
    undefined, undefined, undefined,
    {
      startRequest: () => ({ complete: (outcome) => metrics.push(outcome) }),
      recordChannelSelectionFailure: (...args) => metrics.push(args)
    },
    () => false
  );
  const request = createZLinkRequest((admitted) =>
    transport.requestToChannel('mesh', 'channel', 'Probe', {}, 1000, undefined, undefined, admitted));
  const outcomes = await Promise.allSettled([request, request.admitted]);
  assert.equal(outcomes[0].reason, error);
  assert.equal(outcomes[1].reason, error);
  assert.equal(metrics.length, 2);
  assert.deepEqual(metrics[1], ['mesh', 'channel', 'no_ready_target']);
});

for (const failureAt of ['handle conversion', 'transport call']) {
  test(`SpotHandle ${failureAt} synchronous failure rejects admission`, async () => {
    const error = new Error(failureAt);
    const registration = framework.createFrameworkRegistration({
      spotNodes: { mesh: { router: { bind: 'inproc://reply-mapping' } } }
    });
    const client = new framework.DefaultZLinkRouteClient(registration, {
      sendToSpot() {},
      requestToSpot() { throw error; }
    }, failureAt === 'handle conversion' ? () => { throw error; } : undefined);
    const target = { meshName: 'mesh', nodeRid: 'peer', spotId: 'target', spotKind: framework.ZLinkSpotKind.Entry };
    const handle = framework.createSpotHandle('target', target, async () => target);
    class Query {}
    const request = client.requestToSpot(handle, new Query()).submit();
    const failure = await request.catch((cause) => cause);
    assert.equal(failure, error);
    let admissionFailure;
    void request.admitted.catch((cause) => { admissionFailure = cause; });
    // A settled admission callback precedes this marker; a missing rejection stays pending.
    await Promise.resolve();
    assert.equal(admissionFailure, failure);
  });
}

test('channel outbound codec failure preserves both public stages without source submission', async () => {
  const f = fixture();
  const reason = new Error('channel encode');
  let submissions = 0;
  f.codec.serialize = () => { throw reason; };
  f.node.requestToChannel = () => { submissions++; assert.fail('codec failure must prevent submission'); };
  const pending = createZLinkRequest(admitted => f.transport.requestToChannel('mesh', 'channel', 'Probe', new Probe(), 1000, undefined, undefined, admitted));
  const outcomes = await Promise.allSettled([pending, pending.admitted]);
  for (const result of outcomes) { assert.equal(result.status, 'rejected'); assert.equal(result.reason, reason); }
  assert.equal(submissions, 0);
});

for (const origin of ['upstream-value', 'source', 'own-value']) {
  for (const throwing of [false, true]) {
    test(`#2911 mapper composition/${origin}/failure-throw=${throwing}`, async () => {
      const { RequestRuntime } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
      const runtime = new RequestRuntime();
      const entry = runtime.begin(1000);
      const reason = new Error(origin);
      const mapped = new Error('mapped failure');
      const values = [0, 0, 0], failures = [0, 0, 0], errors = [];
      try {
        entry.mapCaller(value => {
          values[0]++;
          if (origin === 'upstream-value') throw reason;
          return value;
        }, error => { failures[0]++; return error; });
        entry.mapCaller(value => {
          values[1]++;
          if (origin === 'own-value') throw reason;
          return value;
        }, error => {
          failures[1]++; errors.push(error);
          if (throwing) throw mapped;
          return mapped;
        });
        entry.mapCaller(value => { values[2]++; return value; }, error => {
          failures[2]++; errors.push(error); return error;
        });
        const caller = Promise.allSettled([entry.promise]);
        if (origin === 'source') entry.fail(reason);
        else entry.complete('raw');
        const [result] = await caller;
        assert.equal(result.status, 'rejected');
        assert.equal(result.reason, origin === 'own-value' ? reason : mapped);
        assert.deepEqual(values, origin === 'source' ? [0, 0, 0] : origin === 'own-value' ? [1, 1, 0] : [1, 0, 0]);
        assert.deepEqual(failures, origin === 'source' ? [1, 1, 1] : origin === 'own-value' ? [0, 0, 1] : [0, 1, 1]);
        assert.deepEqual(errors, origin === 'own-value' ? [reason] : [reason, mapped]);
        assert.equal(runtime.registry.size, 0);
      } finally { runtime.close(); }
    });
  }
}

test('#2911 upstream mapper error rejects public admission once on the original carrier', async () => {
  const { RequestRuntime } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
  const runtime = new RequestRuntime();
  const entry = runtime.begin(1000);
  const reason = new Error('upstream codec');
  let values = 0, failures = 0, ownFailure = 0;
  try {
    entry.mapCaller(() => { throw reason; }, error => { ownFailure++; return error; });
    const pending = createZLinkRequest(() => ({
      operation: entry, pending: entry.promise,
      decode(value) { values++; return value; },
      mapFailure(error) { failures++; return error; }
    }));
    const outcomes = Promise.allSettled([pending, pending.admitted]);
    assert.equal(pending, entry.promise);
    entry.complete('raw');
    const results = await outcomes;
    assert.deepEqual(results.map(result => result.status), ['rejected', 'rejected']);
    assert.equal(results[0].reason, reason);
    assert.equal(results[1].reason, reason);
    assert.equal(values, 0);
    assert.equal(failures, 1);
    assert.equal(ownFailure, 0);
    assert.equal(runtime.registry.size, 0);
  } finally { runtime.close(); }
});
