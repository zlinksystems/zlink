'use strict';

// Host relocation flow §14: a handler that ignores its cancellation does not keep the host past
// its Shutdown deadline, and the next host can use the same address.
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const path = require('node:path');
const test = require('node:test');
const framework = require('../../packages/framework/dist');

const fixture = path.join(__dirname, 'fixtures', 'shutdown-held-handler-process.js');

async function run(t, kind, late) {
  const child = spawn(process.execPath, [fixture, kind, late], {
    stdio: ['ignore', 'pipe', 'pipe']
  });
  t.after(() => {
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
  });
  let stdout = '';
  let stderr = '';
  child.stdout.setEncoding('utf8').on('data', (chunk) => (stdout += chunk));
  child.stderr.setEncoding('utf8').on('data', (chunk) => (stderr += chunk));
  const code = await new Promise((resolve, reject) => {
    child.once('error', reject);
    child.once('close', resolve);
  });
  assert.equal(code, 0, stdout + stderr);
  return JSON.parse(stdout.trim().split('\n').at(-1));
}

test('shutdown returns at its deadline while a handler ignores cancellation', async (t) => {
  const cases = [
    ['clientServer', 'reply'],
    ['clientServer', 'throw'],
    ['fanoutAutomatic', 'reply'],
    ['fanoutAutomatic', 'throw'],
    ['fanoutManual', 'reply'],
    ['fanoutManual', 'throw'],
    ['fanoutPublisherLeaves', 'reply'],
    ['routeChannel', 'reply'],
    ['routeChannel', 'throw'],
    ['meshNode', 'reply'],
    ['meshChannel', 'reply'],
    ['spotLocal', 'reply'],
    ['spotRemote', 'reply'],
    ['actorLocal', 'reply'],
    ['actorRemote', 'reply']
  ];
  const next = cases[Symbol.iterator]();
  // Each case mostly waits, so three processes share the machine.
  await Promise.all(
    Array.from({ length: 3 }, async () => {
      for (const [kind, late] of next)
        await t.test(`${kind}, then ${late}`, { timeout: 60_000 }, async (t) => {
          const facts = await run(t, kind, late);
          const text = JSON.stringify(facts);
          assert.equal(facts.failure, undefined, text);
          assert.equal(facts.returned, true, text);
          assert.deepEqual(
            facts.result,
            {
              outcome: framework.ZLinkFrameworkTerminationOutcome.ForceStopped,
              reason: framework.ZLinkFrameworkTerminationReason.DeadlineExceeded
            },
            text
          );
          assert.equal(facts.endedAtReturn, 0, text);
          assert.equal(facts.sameAddress, 'started', text);
          // The host is gone when the handler ends: its reply is not sent and its failure is not
          // left unhandled.
          assert.equal(facts.ended, facts.entered, text);
          for (const request of facts.requests) assert.equal(request?.reply, undefined, text);
          assert.deepEqual(facts.unhandled, [], text);
        });
    })
  );
});
