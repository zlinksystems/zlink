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
  const stage = { lane: Promise.resolve(), phase: 'ready', cutoverReceived: false };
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

test('late target publication invalidates the waiting source before Restore', async (t) => {
  const f = overlappingPrepare();
  const commit = deferred();
  const reading = deferred();
  f.stage.offer = {
    reservation: {
      plan: { targetDescriptor: { meshName: 'mesh' } },
      prepared: { actor: { expected: { objectGeneration: 5n } } }
    }
  };
  f.runtime.options.locationStore = () => ({
    async readAuthority() {
      reading.resolve();
      await commit.promise;
      return { kind: 'snapshot', objectGeneration: 6n,
        relocation: { relocationId: 'previous', phase: 'committed' } };
    }
  });
  t.mock.method(f.runtime, 'finalizeTargetStage', async () => {
    f.runtime.targetStages.delete('previous');
  });
  const inventory = f.runtime.resolveTargetParticipantInventory;
  f.runtime.resolveTargetParticipantInventory = async (...args) => {
    if (f.stage.staging) throw new Error('source inventory superseded');
    return inventory(...args);
  };
  const operation = f.prepareTarget();
  await reading.promise;
  assert.equal(f.events.length, 0);
  commit.resolve();
  await assert.rejects(operation, /source inventory superseded/);
  assert.equal(f.events.length, 0);
});
