const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist/internal');
const SHUTDOWN_DEADLINE_MS = 1000;

test('host shutdown expires at the caller deadline after wall clock moves back', async (t) => {
  const host = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration()
  });
  const coordinator = framework.ZLinkRouteMeshRuntimeCoordinator.prototype;
  const shutdownHost = coordinator.shutdownHost;
  let releaseDrain;
  const pendingDrain = new Promise((resolve) => {
    releaseDrain = resolve;
  });
  const drain = t.mock.method(coordinator, 'shutdownHost', async function (deadline, signal) {
    const result = await shutdownHost.call(this, deadline, signal);
    await pendingDrain;
    return result;
  });

  let now = 100;
  let elapsed = 0;
  t.mock.method(performance, 'now', () => elapsed);
  t.mock.method(Date, 'now', () => now);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const scheduled = t.mock.method(globalThis, 'setTimeout');

  const outboundDrainSignal = host.outboundDrainingSignal;
  const shutdown = host.shutdown({ deadlineMs: 50 });
  let result;
  try {
    assert.equal(outboundDrainSignal.aborted, true);
    assert.equal(drain.mock.callCount(), 1);
    const [deadline, signal] = drain.mock.calls[0].arguments;
    assert.equal(deadline.getTime(), 150);
    assert.deepEqual(
      scheduled.mock.calls.map(({ arguments: [, delay] }) => delay),
      [50]
    );
    const onAbort = t.mock.fn();
    signal.addEventListener('abort', onAbort);

    now = 20;
    elapsed = 49;
    t.mock.timers.tick(49);
    assert.equal(signal.aborted, false);
    assert.equal(onAbort.mock.callCount(), 0);
    assert.equal(host.status.state, framework.ZLinkFrameworkRuntimeState.Draining);

    elapsed = 50;
    t.mock.timers.tick(1);
    assert.equal(deadline.getTime(), 150);
    assert.equal(signal.aborted, true);
    assert.equal(onAbort.mock.callCount(), 1);
    assert.equal(signal.reason.name, 'DeadlineExceededError');
  } finally {
    releaseDrain();
    result = await shutdown;
  }
  assert.deepEqual(result, {
    outcome: framework.ZLinkFrameworkTerminationOutcome.ForceStopped,
    reason: framework.ZLinkFrameworkTerminationReason.DeadlineExceeded
  });
});

test('direct stop signals outbound drain at the Draining transition', async () => {
  const host = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration()
  });
  const outboundDrainSignal = host.outboundDrainingSignal;
  const stopping = host.stop();
  assert.equal(host.status.state, framework.ZLinkFrameworkRuntimeState.Draining);
  assert.equal(outboundDrainSignal.aborted, true);
  await stopping;
});

test('host queries and observation reuse one published status and sequence', async () => {
  const host = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration()
  });
  const first = host.status;
  assert.equal(host.status, first);
  const controller = new AbortController();
  const observer = host.observe(controller.signal)[Symbol.asyncIterator]();
  try {
    const event = await observer.next();
    assert.equal(event.value.status, first);
    assert.equal(host.status.sequence, first.sequence);
    assert.equal(host.status, first);
  } finally {
    controller.abort();
    await observer.return?.();
  }
});

test('host shutdown retains the original teardown exception for its owner', async () => {
  const failure = new Error('host resource teardown failed');
  const runtime = new framework.ZLinkRouteMeshRuntimeCoordinator({
    meshNames: ['play'],
    meshOptions: new Map([['play', {}]]),
    meshNode: () => undefined,
    admission: new framework.ZLinkRuntimeAdmissionGate(),
    publishRetiring: async () => {},
    rollbackRetiring: async () => {},
    publishDraining: async () => {},
    publishHostDraining: async () => {},
    drainResources: async () => {},
    cleanupHostResources: async () => {
      throw failure;
    },
    forceStopResources: async () => {}
  });
  const result = await runtime.shutdownHost(
    new Date(Date.now() + SHUTDOWN_DEADLINE_MS),
    new AbortController().signal
  );
  assert.equal(result.kind, 'forceStopped');
  assert.equal(result.reason, 'teardown_failed');
  assert.equal(result.error, failure);
});

test('host state publication before channel construction preserves the startup failure', async () => {
  const failure = new Error('channel adapter creation failed');
  const host = new framework.ZLinkFrameworkRuntimeHost(
    {
      registration: framework.createFrameworkRegistration()
    },
    {
      backendAdapterFactory: {
        createChannelAdapter() {
          throw failure;
        }
      }
    }
  );
  try {
    await assert.rejects(host.start(), (error) => error === failure);
    assert.equal(host[inspectRuntime]().channelRuntimeStarted, false);
    assert.equal(host.isStarted, false);
    let shutdown;
    assert.doesNotThrow(() => {
      shutdown = host.shutdown({ deadlineMs: SHUTDOWN_DEADLINE_MS });
    });
    assert.equal(host.status.state, framework.ZLinkFrameworkRuntimeState.Draining);
    const result = await shutdown;
    assert.equal(result.outcome, framework.ZLinkFrameworkTerminationOutcome.Stopped);
    assert.equal(result.reason, framework.ZLinkFrameworkTerminationReason.None);
  } finally {
    await host.stop();
  }
});
