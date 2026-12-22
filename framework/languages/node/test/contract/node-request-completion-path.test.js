const { serviceRecord } = require('./helpers/framework-record');
const { rawMeshBinding } = require('./fixtures/raw-mesh-binding');
const assert = require('node:assert/strict');
const test = require('node:test');
const {
  inspectRuntime
} = require('../../packages/framework/dist/runtime/internal-observation');

const {
  ZLinkFrameworkException,
  ZLinkFrameworkErrorKind
} = require('../../packages/framework/dist');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const {
  OperationRegistry
} = require('../../packages/framework/dist/runtime/foundation/operation-registry');
const {
  ZLinkMeshCompletionTable
} = require('../../packages/framework/dist/runtime/backend/mesh-completion-table');
const {
  SERVICE_WIRE_REQUIRED_CAPABILITY
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');

function createRuntime(bindingPort) {
  const runtime = new RawServiceMeshRuntime({
    bindingPort,
    applicationJobQueue: new ApplicationJobQueue(
      resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 16n }, () => 1n)
    ),
    descriptor: {
      meshName: 'mesh',
      nodeRoutingId: 'source',
      advertisedEndpoint: 'tcp://127.0.0.1:0',
      channels: [],
      state: 'serving',
      securityIdentity: 'test',
      applicationVersion: 0n,
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      objectRole: 'server',
      placementWeight: 1,
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      activeCapacityLimit: 10,
      pendingCapacityLimit: 10,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0
    }
  });
  if (bindingPort) runtime.start();
  return runtime;
}

function payload() {
  return {
    packetName: 'Ping',
    contentType: 'application/octet-stream',
    payload: Buffer.from('ping')
  };
}

// Spec 08 E3–E5 and Submit and completion §10: the Framework completion slot
// is registered before submit, and the operation owner's atomic take hands
// the terminal straight to it. A terminal the request call decides itself
// reaches the observer only after the call returned the operation id, so the
// completion slot is already indexed under that id.
test('an observed request decided inside the call reaches the completion slot after registration', async () => {
  const runtime = createRuntime();
  const table = new ZLinkMeshCompletionTable();
  const observed = [];
  const observer = {
    operationCompleted(id, result, operationKind) {
      observed.push({ id, operationKind });
      table.complete({
        operationId: { high: 1n, low: id },
        terminalResult: result.terminalResult,
        failureCode: result.failureCode,
        operationKind,
        kindData: null,
        parts: []
      });
    },
    operationFailed(id) {
      assert.fail(`operation ${id} failed`);
    }
  };
  let returnedBeforeTerminal = false;
  const completion = table.submit(() => {
    const pending = runtime.requestToNode('not-admitted', payload(), 1000, undefined, observer, 7);
    returnedBeforeTerminal = observed.length === 0;
    assert.equal(pending.promise, undefined);
    return { high: 1n, low: pending.id };
  });
  const terminal = await completion;
  assert.equal(returnedBeforeTerminal, true);
  assert.equal(observed.length, 1);
  assert.equal(observed[0].operationKind, 7);
  assert.notEqual(terminal.terminalResult, 0);
  assert.equal(table.pendingCount, 0);
  runtime.mailbox.close();
});

test('an observed remote request registers once without a registry Promise', async () => {

  let promiseRegistrations = 0;
  let observedRegistrations = 0;
  const register = OperationRegistry.prototype.register;
  const registerObserved = OperationRegistry.prototype.registerObserved;
  OperationRegistry.prototype.register = function (...args) {
    promiseRegistrations++;
    return register.apply(this, args);
  };
  OperationRegistry.prototype.registerObserved = function (...args) {
    observedRegistrations++;
    return registerObserved.apply(this, args);
  };
  let replyParts;
  const { bindingPort } = rawMeshBinding({
    request(_target, parts) { replyParts = parts; }
  });
  const runtime = createRuntime(bindingPort);
  runtime.topology.readyPeer = () => ({ descriptor: { nodeRoutingId: 'target' } });
  runtime.isPeerRouteReady = () => true;
  try {
    const observer = { operationCompleted() {}, operationFailed() {} };
    const pending = runtime.requestToNode('target', payload(), 1000, undefined, observer, 1);
    assert.equal(pending.promise, undefined);
    assert.equal(promiseRegistrations, 0);
    assert.equal(observedRegistrations, 1);
    assert.equal(replyParts.length, 1);
    // The Promise contract stays for callers that do not observe.
    const plain = runtime.requestToNode('target', payload(), 1000);
    assert.ok(plain.promise instanceof Promise);
    assert.equal(promiseRegistrations, 1);
  } finally {
    OperationRegistry.prototype.register = register;
    OperationRegistry.prototype.registerObserved = registerObserved;
    runtime.mailbox.close();
  }
});

for (const method of ['requestToNode', 'requestToChannel']) {
  test(`remote ${method} accepts a successful reply without payload`, async () => {
    const { RequestResult } = require('@zlink-systems/zlink');
    const { ServiceWireFrameworkErrorCode } =
      require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
    const { bindingPort } = rawMeshBinding({
      request(_target, _parts, _timeout, reply) {
        // 06-wire-protocol.ko.md:271 permits command 20 without payload.
        // Protobuf ServiceRecord: reply(correlation 1, terminal OK, otherwise tail).
        reply(serviceRecord([Buffer.from('a201080801100122024200', 'hex')]));
      }
    });
    const runtime = createRuntime(bindingPort);
    const peer = { descriptor: { nodeRoutingId: 'target' } };
    runtime.topology.readyPeer = () => peer;
    runtime.topology.selectChannel = () => peer;
    runtime.isPeerRouteReady = () => true;
    try {
      const pending = runtime[method]('target', payload(), 1000);
      const reply = await pending.promise;
      assert.equal(reply.terminalResult, RequestResult.Ok);
      assert.equal(reply.failureCode, ServiceWireFrameworkErrorCode.none);
      assert.equal(reply.payload, undefined);
    } finally {
      runtime.close();
    }
  });

  test(`observed remote ${method} expires through Framework maintenance exactly once`, async (t) => {
    t.mock.method(performance, 'now', () => 100);
    const events = [];
    let failBinding;
    let submissions = 0;
    const { bindingPort } = rawMeshBinding({
      request(_target, _parts, _timeout, _reply, fail) {
        submissions++;
        failBinding = fail;
      }
    });
    const runtime = createRuntime(bindingPort);
    const peer = { descriptor: { nodeRoutingId: 'target' } };
    runtime.topology.readyPeer = () => peer;
    runtime.topology.selectChannel = () => peer;
    runtime.isPeerRouteReady = () => true;
    const observer = {
      operationCompleted: (id, value, kind) => events.push({ id, value, kind }),
      operationFailed: (id, error, kind) => events.push({ id, error, kind })
    };
    try {
      const pending = runtime[method]('target', payload(), 10, undefined, observer, 7);
      assert.equal(submissions, 1);
      assert.equal(runtime.pendingOperationCount, 1);
      assert.equal(runtime[inspectRuntime]().pendingControlSends, 0);
      assert.equal(runtime.nextMaintenanceDeadlineMs(100), 110);
      assert.equal(runtime.liveness.nextDeadlineMs(), Infinity);
      assert.equal(runtime.expireOperations(109, Infinity), 0);
      assert.equal(events.length, 0);
      assert.equal(runtime.expireOperations(110, Infinity), 1);
      assert.equal(runtime.pendingOperationCount, 0);
      assert.equal(events.length, 1);
      assert.equal(events[0].id, pending.id);
      assert.equal(events[0].kind, 7);
      assert.ok(events[0].error instanceof ZLinkFrameworkException);
      assert.equal(events[0].error.kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
      failBinding(new Error('late binding failure'));
      await Promise.resolve();
      assert.equal(runtime.expireOperations(120, Infinity), 0);
      assert.equal(events.length, 1);
    } finally {
      runtime.close();
    }
  });
}

test('observed registry terminals reach the observer exactly once on reply, timeout and close', () => {
  const now = { value: 0 };
  const registry = new OperationRegistry({ now: () => now.value });
  const events = [];
  const observer = {
    operationCompleted: (id, value, context) => events.push(['completed', id, value, context]),
    operationFailed: (id, reason, context) => events.push(['failed', id, reason.name, context])
  };
  const replied = registry.registerObserved(100, observer, 'reply');
  const expired = registry.registerObserved(10, observer, 'timeout');
  const closed = registry.registerObserved(100, observer, 'close');
  assert.equal(registry.complete(replied, 'value'), true);
  assert.equal(registry.complete(replied, 'again'), false);
  now.value = 50;
  assert.equal(registry.expire(50, Number.POSITIVE_INFINITY), 1);
  registry.close();
  assert.deepEqual(events, [
    ['completed', replied, 'value', 'reply'],
    ['failed', expired, 'OperationTimeoutError', 'timeout'],
    ['failed', closed, 'OperationCancelledError', 'close']
  ]);
});

// Spec 08 §4.2: the I0 wait bound is the nearest management deadline.
test('registry and liveness report their next management deadline', () => {
  const {
    ServiceLivenessRegistry
  } = require('../../packages/framework/dist/runtime/foundation/service-liveness-registry');
  const now = { value: 0 };
  const registry = new OperationRegistry({ now: () => now.value });
  assert.equal(registry.nextDeadlineMs(), Number.POSITIVE_INFINITY);
  const late = registry.register(500);
  const early = registry.register(100);
  void late.promise.catch(() => undefined);
  void early.promise.catch(() => undefined);
  assert.equal(registry.nextDeadlineMs(), 100);
  registry.complete(early.id, 'done');
  // A completed entry leaves a lower bound until the next full expiry pass.
  assert.equal(registry.nextDeadlineMs(), 100);
  now.value = 100;
  assert.equal(registry.expire(100, Number.POSITIVE_INFINITY), 0);
  // Spec 01 §10.1: L=100, R=256; the remaining deadline is outside L+R.
  assert.equal(registry.nextDeadlineMs(), Math.min(500, 100 + 256));
  now.value = 356;
  assert.equal(registry.expire(356, Number.POSITIVE_INFINITY), 0);
  assert.equal(registry.isPending(late.id), true);
  assert.equal(registry.nextDeadlineMs(), 500);
  registry.close();

  const liveness = new ServiceLivenessRegistry(5_000, 15_000);
  liveness.admit('peer', 'connection', 1_000);
  assert.equal(liveness.nextDeadlineMs(), 1_000);
  assert.equal(liveness.tick(1_000).probes.length, 1);
  assert.equal(liveness.nextDeadlineMs(), 6_000);
  const idle = liveness.tick(3_000);
  assert.equal(idle.probes.length + idle.timedOutNodes.length, 0);
  assert.equal(liveness.tick(6_000).probes.length, 1);
  assert.deepEqual(liveness.tick(16_000).timedOutNodes, ['peer']);
  assert.equal(liveness.nextDeadlineMs(), Number.POSITIVE_INFINITY);
});

function runtimeWithBinding(t, submit) {
  const zlink = require('@zlink-systems/zlink');
  const {
    ZLinkNodeRawBindingPort
  } = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
  const context = zlink.createContext();
  const createRouter = zlink.createRouterSocket;
  t.mock.method(zlink, 'createRouterSocket', (ctx) => {
    const socket = createRouter(ctx);
    t.mock.method(socket, 'request', () => ({
      message() { return this; },
      timeout() { return this; },
      submit
    }));
    return socket;
  });
  const host = new ZLinkNodeRawBindingPort(context).createHost();
  const runtime = createRuntime({ createHost: () => host });
  runtime.topology.readyPeer = () => ({ descriptor: { nodeRoutingId: 'target' } });
  t.after(() => {
    runtime.mailbox.close();
    host.close();
    context.close();
  });
  return runtime;
}

// Hot path §4.3 and Submit and completion §11 require the caller's new turn,
// but do not require a second Promise reaction between binding ownership and
// the operation owner's wire terminal.
test('binding reply ownership and the remote terminal share one Promise continuation', async (t) => {
  const { createHook } = require('node:async_hooks');
  const zlink = require('@zlink-systems/zlink');
  const wire = require('./helpers/route-mesh-wire');
  let releaseReply;
  let replyId;
  let callbacks = 0;
  const descendants = new Set();
  const hook = createHook({
    init(id, type, trigger) {
      if (type !== 'PROMISE') return;
      if (replyId === undefined) replyId = id;
      else if (trigger === replyId || descendants.has(trigger)) descendants.add(id);
    },
    before(id) {
      if (descendants.has(id)) callbacks++;
    }
  });
  hook.enable();
  const reply = new Promise((resolve) => { releaseReply = resolve; });
  hook.disable();
  const runtime = runtimeWithBinding(t, () => ({
    result: zlink.SubmitResult.Ok,
    admitted: Promise.resolve(),
    reply
  }));
  let complete;
  const done = new Promise((resolve) => { complete = resolve; });
  let terminal;
  try {
    hook.enable();
    runtime.requestToNode('target', payload(), 1000, undefined, {
      operationCompleted(_id, value) {
        terminal = value;
        hook.disable();
        complete();
      },
      operationFailed(_id, error) {
        hook.disable();
        complete();
        assert.fail(error);
      }
    }, 1);
    releaseReply(serviceRecord([
      wire.encodeReplyHeader(1n, 0, 0, payload()),
      payload().payload
    ]).map((part) => zlink.Message.from(part)));
    await done;
    assert.equal(terminal.terminalResult, 0);
    assert.equal(callbacks, 1, 'reply ownership and terminal must not repeat the same result');
  } finally {
    hook.disable();
  }
});

for (const failureAt of ['binding', 'protocol', 'submit', 'admission', 'receive', 'retain', 'terminal']) {
  test(`remote terminal observes ${failureAt} failure without a rejected internal continuation`, async (t) => {
    const zlink = require('@zlink-systems/zlink');
    const wire = require('./helpers/route-mesh-wire');
    const failure = new Error(`${failureAt} failed`);
    let releaseReply;
    let rejectReply;
    const reply = new Promise((resolve, reject) => { releaseReply = resolve; rejectReply = reject; });
    const runtime = runtimeWithBinding(t, () => {
      if (failureAt === 'submit') throw failure;
      return { result: zlink.SubmitResult.Ok, admitted: Promise.resolve(), reply };
    });
    runtime.topology.readyPeer = () => ({
      descriptor: { nodeRoutingId: 'target' },
      liveness: { recordReceived() { if (failureAt === 'receive') throw failure; } }
    });
    let notify;
    const done = new Promise((resolve) => { notify = resolve; });
    const events = [];
    let returned = false;
    runtime.requestToNode('target', payload(), 1000,
      () => { if (failureAt === 'admission') throw failure; }, {
        operationCompleted(id, value) {
          events.push({ id, value, returned });
          notify();
          if (failureAt === 'terminal') throw failure;
        },
        operationFailed(id, error) {
          events.push({ id, error, returned });
          notify();
        }
      }, 1);
    returned = true;
    let closes = 0;
    if (failureAt === 'binding') rejectReply(failure);
    else if (!['submit', 'admission'].includes(failureAt)) {
      const bytes = failureAt === 'protocol' ? [Buffer.from('invalid')] : serviceRecord([
        wire.encodeReplyHeader(1n, 0, 0, payload()), payload().payload
      ]);
      const replies = bytes.map((part) => zlink.Message.from(part));
      for (const message of replies) {
        const close = message.close.bind(message);
        t.mock.method(message, 'close', () => { closes++; close(); });
      }
      if (failureAt === 'retain') t.mock.method(replies[0], 'data', () => { throw failure; });
      releaseReply(replies);
    }
    await done;
    // Flush error observation; node:test rejects any unhandled rejection.
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(events.length, 1);
    assert.equal(events[0].returned, true, 'operation id is returned before its terminal');
    if (failureAt === 'terminal') assert.equal(events[0].value.terminalResult, 0);
    else if (failureAt === 'protocol') assert.equal(events[0].error.name, 'ServiceWireParseError');
    else assert.equal(events[0].error, failure);
    assert.equal(runtime.pendingOperationCount, 0);
    assert.equal(closes, ['protocol', 'receive', 'retain', 'terminal'].includes(failureAt) ? 1 : 0);
  });
}
