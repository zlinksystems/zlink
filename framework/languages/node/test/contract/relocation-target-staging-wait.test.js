'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { setImmediate: turn } = require('node:timers/promises');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist/contracts');
const { fixture } = require('./helpers/relocation-session-target');
const deferred = require('./helpers/deferred.cjs');

function overlappingPrepare() {
  const f = fixture();
  const inventory = f.runtime.resolveTargetParticipantInventory.bind(f.runtime);
  const entered = deferred();
  const cleaned = deferred();
  const stage = {
    lane: Promise.resolve(), phase: 'ready', cutoverReceived: false,
    offer: { prepare: { ...f.prepare, relocation: { high: 6n, low: 9n } } }
  };
  f.runtime.resolveTargetParticipantInventory = async (...args) => {
    const result = await inventory(...args);
    if (!stage.staging) {
      const primaryAuthorityKey = { value: result.envelope.participants[0].key };
      stage.staging = {
        primaryAuthorityKey,
        hidden: new Map([[primaryAuthorityKey.value, {}]]),
        envelope: { aggregateId: 'previous' }
      };
      f.runtime.targetStages.set('previous', stage);
      entered.resolve();
    }
    return result;
  };
  return { ...f, stage, entered, cleaned };
}

for (const stop of ['deadline', 'shutdown']) {
  test('overlapping Prepare stops at ' + stop + ' without cancelling prior cleanup', async (t) => {
    const f = overlappingPrepare();
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: Date.now() });
    f.stage.phase = 'failed';
    f.stage.terminal = f.cleaned.promise;
    const operation = f.prepareTarget();
    const failed = assert.rejects(operation, error => error.kind === (stop === 'deadline'
      ? ZLinkFrameworkErrorKind.DeadlineExceeded
      : ZLinkFrameworkErrorKind.ShuttingDown));
    await f.entered.promise;
    await turn();
    if (stop === 'deadline') t.mock.timers.tick(Number(f.prepare.deadlineUnixMs) - Date.now());
    else await f.runtime.drainTargetAttempts();
    await failed;
    assert.equal(f.events.length, 0);
    assert.equal(f.runtime.targetStages.get('previous'), f.stage);
    f.runtime.targetStages.delete('previous');
    f.cleaned.resolve();
  });
}

test('a failed cleanup with residual staging rejects Prepare and reports the attempt', async (t) => {
  const f = overlappingPrepare();
  const { observeDiagnosticSubmissions } = require('./helpers/diagnostic-submissions.cjs');
  const records = [];
  observeDiagnosticSubmissions(record => records.push(record), t.mock);
  t.mock.method(f.runtime, 'finalizeTargetStage', async () => { throw new Error('discard failed'); });
  await assert.rejects(f.runtime.beginTargetFinalize('mesh', 'previous', f.stage), /discard failed/);
  await assert.rejects(f.prepareTarget(), /cleanup left staging/);
  assert.equal(records.find(record => record.marker === '[zlink.runtime.relocation.target_cleanup_failed]').detail.stagingId, 'previous');
  assert.equal(f.events.length, 0);
});

for (const [name, relocation, outcome] of [
  ['missing primary', undefined, 'stale'],
  ['previous publication', { relocationId: 'previous', phase: 'committed' }, 'committed'],
  ['next capture after publication', { relocationId: 'next', phase: 'captured' }, 'stale'],
  ['different target attempt', { relocationId: 'previous', phase: 'committed', target: { attemptGeneration: 2n } }, 'stale']
]) {
  test(name + ' invalidates the waiting source before Restore', async (t) => {
    const f = overlappingPrepare();
    const commit = deferred();
    const reading = deferred();
    const allocation = { descriptor: { rid: 'source' }, objectKind: 'actor', stableType: 'Player' };
    const expected = {
      objectGeneration: 5n, authorityOwnerGeneration: 11n, ownerId: 'source',
      ownerLeaseGeneration: 1n, allocation, storeVersion: { value: 'v1' },
      relocation: { relocationId: 'previous', target: { attemptGeneration: 1n } }
    };
    const plan = {
      targetDescriptor: { meshName: 'mesh', rid: 'target' },
      targetOwner: { ownerId: 'target', leaseGeneration: 2n }
    };
    const prepared = { plan, actor: { key: { value: 'actor:a' }, expected, targetAuthorityPayload: Buffer.from('published') } };
    f.stage.offer.reservation = { plan, prepared };
    f.runtime.options.locationStore = () => ({
      async readAuthority() {
        reading.resolve();
        await commit.promise;
        if (relocation === undefined) return { kind: 'missing' };
        return {
          ...expected, kind: 'snapshot', authorityOwnerGeneration: 12n, ownerId: 'target',
          ownerLeaseGeneration: 2n, storeVersion: { value: 'v2' },
          allocation: { ...allocation, descriptor: plan.targetDescriptor },
          payload: prepared.actor.targetAuthorityPayload,
          relocation: { target: { attemptGeneration: 1n }, ...relocation }
        };
      }
    });
    let observed;
    t.mock.method(f.runtime, 'finalizeTargetStage', async () => {
      observed = await f.runtime.readAggregateForCommitRetry(prepared);
      f.runtime.targetStages.delete('previous');
    });
    const inventory = f.runtime.resolveTargetParticipantInventory;
    f.runtime.resolveTargetParticipantInventory = async (...args) => {
      if (f.stage.staging) throw new Error('source inventory superseded');
      return inventory(...args);
    };
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: Date.now() });
    const operation = assert.rejects(f.prepareTarget(), /source inventory superseded/);
    await reading.promise;
    assert.equal(f.events.length, 0);
    commit.resolve();
    await turn();
    t.mock.timers.tick(Number(f.prepare.deadlineUnixMs) - Date.now());
    await operation;
    assert.equal(observed.kind, outcome);
    assert.equal(f.events.length, 0);
  });
}

test('an indeterminate read keeps the prior target intact until the new deadline', async (t) => {
  const f = overlappingPrepare();
  const reading = deferred();
  f.stage.offer.reservation = { prepared: { actor: { expected: {} } } };
  f.runtime.options.locationStore = () => ({
    async readAuthority() {
      reading.resolve();
      throw new Error('Store unavailable');
    }
  });
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: Date.now() });
  const failed = assert.rejects(f.prepareTarget(),
    error => error.kind === ZLinkFrameworkErrorKind.DeadlineExceeded);
  await reading.promise;
  await turn();
  assert.equal(f.stage.finalize, undefined);
  t.mock.timers.tick(Number(f.prepare.deadlineUnixMs) - Date.now());
  await failed;
  assert.equal(f.stage.finalize, undefined);
});

test('overlapping Prepare waits for Actor Restore and holds no participants while waiting', async () => {
  const f = fixture();
  f.connect();
  const entered = deferred();
  const release = deferred();
  const events = [];
  class Adapter {
    async restore() {
      events.push('restore');
      entered.resolve();
      await release.promise;
      throw new Error('first restore failed');
    }
  }
  f.runtime.options.registration.spotNodes.get('mesh').actorFactoryRegistrations.Player.relocation =
    { kind: 'snapshot', adapterType: Adapter };
  const manager = f.runtime.options.actorManager();
  const create = manager.prepareRelocationActor.bind(manager);
  let staged = false;
  manager.prepareRelocationActor = async (...args) => {
    if (staged) throw new Error('Actor already exists on the relocation target.');
    staged = true;
    return create(...args);
  };
  manager.abortRelocationActor = () => {
    events.push('discard');
    staged = false;
  };
  f.runtime.options.actorManager = () => manager;
  const assembly = f.runtime.targetAssemblies.get('attempt');
  function prepare(id, generation) {
    f.runtime.targetAssemblies.set(id, assembly);
    const promise = f.runtime.handlePrepareControl('mesh', id,
      { ...f.prepare, targetAttemptGeneration: generation }, 'source');
    f.runtime.targetPrepareOperations.set(id, { promise });
    return promise.finally(() => f.runtime.targetPrepareOperations.delete(id));
  }
  const first = assert.rejects(prepare('attempt', 1n), /first restore failed/);
  await entered.promise;
  const inventory = f.runtime.resolveTargetParticipantInventory;
  f.runtime.resolveTargetParticipantInventory = async (...args) => {
    if (!staged) throw new Error('authority changed after rollback');
    return inventory(...args);
  };
  const second = assert.rejects(prepare('next', 2n), /authority changed after rollback/);
  const third = assert.rejects(prepare('later', 3n), /authority changed after rollback/);
  await turn();
  release.resolve();
  await Promise.all([first, second, third]);
  assert.deepEqual(events, ['restore', 'discard']);
});

for (const outcome of ['ready', 'aggregate', 'verified', 'closing', 'sequence', 'rollback']) {
  test('relocation flow section 4.4 target attempt ' + outcome, async (t) => {
    const f = fixture();
    f.connect();
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: Date.now() });
    const assembly = f.runtime.targetAssemblies.get('attempt');
    const expected = {
      kind: 'snapshot', storeVersion: { value: 'v2' },
      objectGeneration: 5n, authorityOwnerGeneration: 11n,
      ownerId: f.prepare.coordinator.ownerId,
      ownerLeaseGeneration: f.prepare.coordinator.leaseGeneration,
      allocation: {
        state: 'active', objectKind: 'actor', stableType: 'Player',
        descriptor: { rid: 'source' }, descriptorLifecycleGeneration: f.prepare.coordinator.nodeGeneration
      },
      relocation: { phase: 'prepared', target: { attemptGeneration: 1n } }
    };
    f.runtime.reserveTargetForPrepare = async () => ({ prepared: { actor: { expected } } });
    f.runtime.options.locationStore = () => ({ async readAuthority() { return expected; } });
    assert.equal((await f.prepareTarget()).targetAttemptGeneration, 1n);
    const prior = f.runtime.targetStages.get('attempt');
    if (outcome === 'aggregate') prior.offer.reservation.prepared = { fence: {} };
    const release = deferred();
    const abort = prior.owner.abort.bind(prior.owner);
    prior.owner.abort = async (...args) => {
      await release.promise;
      if (outcome === 'rollback') throw new Error('rollback failed');
      return abort(...args);
    };
    if (outcome === 'verified') prior.cutoverReceived = true;
    if (outcome === 'closing') prior.phase = 'finalizing';
    f.runtime.targetAssemblies.set('next', assembly);
    const next = f.runtime.handlePrepareControl('mesh', 'next', {
      ...f.prepare, targetAttemptGeneration: outcome === 'sequence' ? 3n : 2n
    }, 'source');
    const operation = { promise: next };
    f.runtime.targetPrepareOperations.set('next', operation);
    const result = next.catch(error => error);
    await turn();
    const replacing = outcome === 'ready' || outcome === 'aggregate';
    if (replacing) {
      assert.deepEqual(operation.participants.map(p => p.key), [...prior.staging.hidden.keys()]);
      assert.equal(f.runtime.targetStages.has('next'), false);
    }
    release.resolve();
    await turn();
    t.mock.timers.tick(Number(f.prepare.deadlineUnixMs) - Date.now());
    if (outcome === 'rollback') {
      assert.match((await result).message, /rollback failed/);
      assert.equal(f.runtime.targetStages.get('attempt'), prior);
      assert.equal(prior.phase, 'failed');
      assert.equal(f.runtime.targetStages.has('next'), false);
    } else if (replacing) {
      assert.equal((await result).targetAttemptGeneration, 2n);
      assert.equal(f.runtime.targetStages.has('attempt'), false);
      assert.equal(f.runtime.targetStages.get('next').phase, 'ready');
      assert.deepEqual(f.events, ['abort']);
    } else {
      assert.equal((await result).kind, outcome === 'sequence'
        ? ZLinkFrameworkErrorKind.AlreadyExists : ZLinkFrameworkErrorKind.Unavailable);
      assert.equal(f.runtime.targetStages.get('attempt'), prior);
      assert.equal(f.runtime.targetStages.has('next'), false);
    }
  });
}

for (const source of ['local', 'store']) {
  test('relocation flow section 4.4 target disposal ' + source, async () => {
    const f = fixture();
    f.connect();
    f.runtime.reserveTargetForPrepare = async () => ({ prepared: { actor: {} } });
    await f.prepareTarget();
    const prior = f.runtime.targetStages.get('attempt');
    const fail = async () => { throw new Error('rollback failed'); };
    if (source === 'local') prior.owner.abort = fail;
    else {
      prior.offer.reservation.prepared = { fence: {} };
      f.runtime.options.locationStore = () => ({ abortAggregate: fail });
    }
    f.runtime.options.shutdownRequested = () => AbortSignal.abort();
    await assert.rejects(f.runtime.drainTargetAttempts(), /rollback failed/);
    if (source === 'local') {
      assert.equal(f.runtime.targetStages.get('attempt'), prior);
      assert.equal(prior.phase, 'failed');
    } else {
      assert.equal(f.runtime.targetStages.has('attempt'), false);
      assert.deepEqual(f.events, ['abort']);
    }
  });
}
