'use strict';

// Host relocation flow §14: a handler that ignores its cancellation does not keep the host past
// its Shutdown deadline, and the next host can use the same address.
const assert = require('node:assert/strict');
const { execFile } = require('node:child_process');
const path = require('node:path');
const test = require('node:test');
const framework = require('../../packages/framework/dist');

const fixture = path.join(__dirname, 'fixtures', 'drep3-stop-process.js');
const KINDS = [
  'clientServer',
  'fanoutAutomatic',
  'fanoutManual',
  'routeChannel',
  'meshNode',
  'meshChannel',
  'spotLocal',
  'spotRemote',
  'actorLocal',
  'actorRemote'
];

test('Shutdown returns at its deadline', { concurrency: 3 }, async (t) => {
  await Promise.all(
    KINDS.map((kind) =>
      t.test(kind, async () => {
        const output = await new Promise((resolve) => {
          execFile(process.execPath, [fixture, kind], { timeout: 50_000 }, (error, stdout, stderr) =>
            resolve({ error, stdout, stderr })
          );
        });
        const line = output.stdout.split('\n').find((text) => text.startsWith('@@FACT '));
        assert.ok(line, `${output.error?.message}\n${output.stdout}\n${output.stderr}`);
        console.log(line);
        const facts = JSON.parse(line.slice(7));
        assert.equal(facts.setupError, undefined, line);
        assert.equal(facts.returned, true, line);
        assert.deepEqual(
          facts.result,
          {
            outcome: framework.ZLinkFrameworkTerminationOutcome.ForceStopped,
            reason: framework.ZLinkFrameworkTerminationReason.DeadlineExceeded
          },
          line
        );
        assert.equal(facts.addressBefore, 'started', line);
        assert.deepEqual(facts.late, [], line);
      })
    )
  );
});
