'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');

const completion = require('../../packages/framework/dist/runtime/backend/mesh-completion-table');

const fixture = JSON.parse(fs.readFileSync(path.resolve(
  __dirname,
  '../../../../runtime/conformance/completion-terminal-v1.json'
), 'utf8'));

function operation(name) {
  const value = fixture.operations[name];
  return {
    high: BigInt(value.operationId.high),
    low: BigInt(value.operationId.low)
  };
}

function record(operationId, terminal) {
  return {
    operationId,
    terminalResult: terminal === 'reply:protocolError' ? 3 : 0,
    failureCode: 0,
    operationKind: 0,
    kindData: null,
    parts: []
  };
}

test('mesh completion table consumes the shared identity and terminal fixture', async () => {
  assert.equal(fixture.fixture, 'zlink.framework.completion-terminal');
  const alpha = operation('alpha');
  const gamma = operation('gamma');
  assert.equal(alpha.low, gamma.low);
  assert.notEqual(alpha.high, gamma.high);
  const identityTable = new completion.ZLinkMeshCompletionTable();
  const alphaPending = identityTable.submit(() => alpha);
  const gammaPending = identityTable.submit(() => gamma);
  identityTable.complete(record(gamma, 'reply:success'));
  identityTable.complete(record(alpha, 'reply:success'));
  assert.equal((await alphaPending).terminalResult, 0);
  assert.equal((await gammaPending).terminalResult, 0);
  identityTable.dispose();

  for (const scenario of fixture.raceScenarios) {
    const diagnostics = [];
    const table = new completion.ZLinkMeshCompletionTable((diagnostic) => diagnostics.push(diagnostic));
    const operationId = operation(scenario.operation);
    const controller = new AbortController();
    let applicationCompletionCount = 0;
    const pending = scenario.registered === false
      ? undefined
      : table.submit(() => operationId, controller.signal).then(
        (value) => {
          applicationCompletionCount += 1;
          return { kind: 'reply', value };
        },
        (error) => {
          applicationCompletionCount += 1;
          return { kind: 'error', error };
        }
      );

    for (const event of scenario.events) {
      if (event.startsWith('reply:')) {
        table.complete(record(operationId, event));
      } else if (event === 'close') {
        table.dispose(new Error('close'));
      } else {
        controller.abort(new Error(event));
      }
    }
    if (pending !== undefined) await pending;
    assert.equal(
      applicationCompletionCount,
      scenario.applicationCompletionCount,
      scenario.name
    );
    assert.equal(
      diagnostics.length,
      scenario.events.filter((event, index) =>
        event.startsWith('reply:')
        && (scenario.registered === false || index > 0)
      ).length,
      `${scenario.name}:diagnostics`
    );
    table.dispose();
  }
});

test('mesh completion registrations above 4,096 all reach their replies', async () => {
  const table = new completion.ZLinkMeshCompletionTable();
  const operations = Array.from({ length: 4_097 }, (_, index) => ({ high: BigInt(index + 1), low: 0n }));
  const pending = operations.map(operationId => table.submit(() => operationId));
  assert.equal(table.pendingCount, 4_097);
  for (const operationId of operations) table.complete(record(operationId, 'reply:success'));
  assert.equal((await Promise.all(pending)).every(value => value.terminalResult === 0), true);
  assert.equal(table.pendingCount, 0);
  table.dispose();
});

test('mesh completion dispatch occurs after the atomic entry take', async () => {
  const table = new completion.ZLinkMeshCompletionTable();
  let callbackObserved = false;
  const pending = table.submit(() => operation('alpha')).then(() => {
    callbackObserved = true;
    assert.equal(table.pendingCount, 0);
  });
  table.complete(record(operation('alpha'), 'reply:success'));
  assert.equal(callbackObserved, false);
  await pending;
  table.dispose();
});

test('mesh completion payload access failure still consumes the terminal winner', async () => {
  const diagnostics = [];
  const table = new completion.ZLinkMeshCompletionTable((diagnostic) => diagnostics.push(diagnostic));
  const operationId = operation('alpha');
  const pending = table.submit(() => operationId);
  const broken = record(operationId, 'reply:success');
  broken.parts = [{ data: () => { throw new Error('payload access failed'); } }];

  table.complete(broken);
  assert.equal(table.pendingCount, 0);
  await assert.rejects(pending, /payload access failed/);

  table.complete(record(operationId, 'reply:success'));
  assert.equal(diagnostics.length, 1);
  assert.equal(diagnostics[0].kind, 'unknownOrLate');
  table.dispose();
});
