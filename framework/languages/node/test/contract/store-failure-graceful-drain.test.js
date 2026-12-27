'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFormalRemoteActorAdmissionRegistry
} = require('../../packages/framework/dist/runtime/spots/formal-remote-actor-admission-registry');

const framework = require('../../packages/framework/dist/internal');
const { ZLinkFrameworkExecutionState } = require('../../packages/framework/dist/runtime/execution');

test('Shutdown awaits Draining publication then runs callbacks and cleanup without a polling wait', { timeout: 5_000 }, async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 0 });
  t.mock.method(performance, 'now', () => Date.now());
  const host = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration({
      spotNodes: [{ name: 'game', router: { bind: 'tcp://127.0.0.1:1' } }],
      locations: { options: { pollingIntervalMs: 1000 } }
    })
  });
  const events = [];
  let publish;
  let reportPublicationStarted;
  const publicationStarted = new Promise(resolve => { reportPublicationStarted = resolve; });
  host.locationOwner.runtime = {
    async publishDraining() {
      events.push('publish');
      reportPublicationStarted();
      return await new Promise(resolve => { publish = resolve; });
    },
    async cleanupOwner() { events.push('owner-cleanup'); },
    async stop() {}
  };
  host.setSpotManager({
    formalRemoteActorAdmissions: new ZLinkFormalRemoteActorAdmissionRegistry(),
    async drainForShutdown() {
      events.push('spot-callbacks-and-cleanup');
    }
  });
  host.executionState = new ZLinkFrameworkExecutionState({
    getCoreHwmBudgetSnapshot() { return { resolvedMemoryLimitBytes: 0n }; },
    async dispose() { events.push('stop'); }
  });

  const shutdown = host.shutdown({ deadlineMs: 500 });
  await publicationStarted;
  assert.deepEqual(events, ['publish']);
  publish(true);
  const result = await shutdown;
  assert.deepEqual(events, ['publish', 'spot-callbacks-and-cleanup', 'owner-cleanup', 'stop']);
  assert.equal(result.outcome, framework.ZLinkFrameworkTerminationOutcome.Stopped);
});

for (const failure of ['publication-false', 'publication-throw', 'owner-cleanup']) {
  test(`Shutdown consumes the first ${failure} terminal without a polling wait`, { timeout: 5_000 }, async (t) => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 0 });
    t.mock.method(performance, 'now', () => Date.now());
    const pollingIntervalMs = 1_000;
    const host = new framework.ZLinkFrameworkRuntimeHost({
      registration: framework.createFrameworkRegistration({
        spotNodes: [{ name: 'game', router: { bind: 'tcp://127.0.0.1:1' } }],
        locations: { options: { pollingIntervalMs } }
      })
    });
    const cause = new Error(`${failure} store failure`);
    let publications = 0;
    let cleanups = 0;
    let stops = 0;
    let observedFailure;
    host.locationOwner.runtime = {
      async publishDraining() {
        publications++;
        if (failure === 'publication-throw') throw cause;
        return failure !== 'publication-false';
      },
      async cleanupOwner() {
        cleanups++;
        throw cause;
      },
      async stop() {}
    };
    host.setSpotManager({
      formalRemoteActorAdmissions: new ZLinkFormalRemoteActorAdmissionRegistry(),
      async drainForShutdown() {}
    });
    host.executionState = new ZLinkFrameworkExecutionState({
      getCoreHwmBudgetSnapshot() { return { resolvedMemoryLimitBytes: 0n }; },
      async dispose() { stops++; }
    });
    const operation = failure === 'owner-cleanup' ? 'cleanupOwnerForDrain' : 'publishHostDraining';
    const original = host[operation].bind(host);
    t.mock.method(host, operation, async (...args) => {
      try {
        return await original(...args);
      } catch (error) {
        observedFailure = error;
        throw error;
      }
    });

    const startedAt = performance.now();
    const result = await host.shutdown({ deadlineMs: 2_500 });
    const elapsed = performance.now() - startedAt;
    assert.equal(elapsed, 0, `first failure advanced the fake clock by ${elapsed} ms`);
    assert.equal(result.outcome, framework.ZLinkFrameworkTerminationOutcome.ForceStopped);
    assert.equal(result.reason, framework.ZLinkFrameworkTerminationReason.TeardownFailed);
    assert.equal(publications, 1);
    assert.equal(cleanups, failure === 'owner-cleanup' ? 1 : 0);
    assert.equal(stops, 1);
    assert.equal(observedFailure.name, failure === 'owner-cleanup'
      ? 'ZLinkOwnerCleanupError' : 'ZLinkDrainingStatePublishError');
    if (failure === 'publication-false') {
      assert.equal(observedFailure.cause.message, 'Draining descriptor publication returned false.');
    } else {
      assert.equal(observedFailure.cause, cause);
    }
  });
}
