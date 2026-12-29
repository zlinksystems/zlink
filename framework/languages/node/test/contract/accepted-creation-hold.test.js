'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');

function deferred() {
  let resolve;
  const promise = new Promise(done => {
    resolve = done;
  });
  return { promise, resolve };
}

function ownerAdmission() {
  let open = true;
  const waiters = new Set();
  const runtime = {
    captureExecutionTerm: () => 1,
    checkExecutionTerm: term => term === 1 ? (open ? 'allowed' : 'paused') : 'lost',
    executionDecision: (_owner, wake) => {
      if (termDecision() === 'paused' && wake) waiters.add(wake);
      return termDecision();
    },
    async waitForExecutionTerm(term, signal) {
      if (term !== 1) throw new Error('Captured term changed.');
      if (open) return;
      await new Promise((resolve, reject) => {
        const wake = () => {
          waiters.delete(wake);
          signal?.removeEventListener('abort', abort);
          resolve();
        };
        const abort = () => {
          waiters.delete(wake);
          reject(signal.reason);
        };
        waiters.add(wake);
        signal?.addEventListener('abort', abort, { once: true });
        if (signal?.aborted) abort();
      });
    },
    executionAllowed: () => open,
    executionFailure: () => new Error('Execution authority was lost.'),
    get boundExecutionUsable() {
      return open;
    }
  };
  function termDecision() {
    return open ? 'allowed' : 'paused';
  }
  const admission = new ZLinkRuntimeAdmissionGate(() => open);
  admission.register('mesh');
  admission.setExecutionRuntime(() => runtime);
  return {
    admission,
    lifecycle: runtime,
    close() {
      open = false;
    },
    reopen() {
      open = true;
      const pending = [...waiters];
      waiters.clear();
      pending.forEach(wake => wake());
    }
  };
}

for (const kind of ['actor', 'spot']) {
  test(`accepted ${kind} creation waits for admission and resumes once`, async t => {
    const gate = ownerAdmission();
    const acquiring = deferred();
    const release = deferred();
    const taskRunner = new ZLinkRuntimeTaskRunner(
      new ZLinkRuntimeTaskErrorSink(),
      new AbortController().signal
    );
    let factoryCalls = 0;
    const activationAdmission = {
      async acquire() {
        acquiring.resolve();
        await release.promise;
        return () => {};
      }
    };

    let create;
    if (kind === 'actor') {
      class Actor {
        constructor(context) {
          this.context = context;
          factoryCalls++;
        }
      }
      const manager = new framework.DefaultZLinkActorManager({
        actorMeshNameProvider: () => 'mesh',
        actorFactories: new Map([['worker', { create: context => new Actor(context) }]]),
        activationAdmission,
        admission: gate.admission
      }, taskRunner);
      create = () => manager.getOrCreateActor('held-actor', 'worker');
    } else {
      class Spot {
        constructor() {
          factoryCalls++;
        }

        async onCreate() {
          return { accepted: true };
        }
      }
      const manager = new framework.DefaultZLinkSpotManager({
        detachedTaskRunner: taskRunner,
        spotFactories: [Spot],
        activationAdmission,
        admission: gate.admission
      });
      create = () => manager.getOrCreate('mesh', Spot, zlink.RoutingId.from('held-spot'));
    }

    let settled = false;
    const creation = create().finally(() => {
      settled = true;
    });
    t.after(() => release.resolve());
    await acquiring.promise;
    gate.close();
    release.resolve();
    await new Promise(resolve => setImmediate(resolve));

    assert.equal(factoryCalls, 0);
    assert.equal(settled, false);
    gate.reopen();
    const result = await creation;
    assert.equal(factoryCalls, 1);
    if (kind === 'spot') assert.equal(result.state, framework.ZLinkSpotCreateState.Created);
  });
}
