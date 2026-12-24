'use strict';
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const path = require('node:path');
const test = require('node:test');

test('an open check before a turn allocates nothing', (t) => {
  const result = JSON.parse(
    execFileSync(
      process.execPath,
      [
        '--expose-gc',
        '--min-semi-space-size=64',
        '--max-semi-space-size=64',
        path.join(__dirname, 'fixtures/execution-right-allocation.js')
      ],
      { encoding: 'utf8' }
    )
  );
  t.diagnostic(JSON.stringify(result));
  assert.equal(result.decision, 'allowed');
  const checkBytes = result.check.bytesPerCall - result.empty.bytesPerCall;
  const controlBytes = result.control.bytesPerCall - result.empty.bytesPerCall;
  assert.ok(controlBytes >= 8, 'the control allocates one object for each call');
  assert.ok(checkBytes < 0.1, `${checkBytes} bytes for each check`);
});
