'use strict';
// Runs with --expose-gc and a young generation that one window cannot fill.
const { getHeapStatistics } = require('node:v8');
const {
  ZLinkExecutionRight
} = require('../../../packages/framework/dist/runtime/locations/execution-right');

const CALLS = 1_000_000;
const WINDOWS = 5;
const HOUR_MS = 3_600_000;

// The clock functions of the platform return a boxed number, which is not a cost of the check.
const stoppedClock = { monotonicMs: () => 0, wallMs: () => 0 };

function openRight(clock) {
  const right = new ZLinkExecutionRight({
    clock,
    renewIntervalMs: HOUR_MS,
    renewTimeoutMs: 3_000,
    isolationTimeoutMs: 2 * HOUR_MS,
    hostsObjects: true,
    onChanged: () => {}
  });
  const token = { ownerId: 'owner', leaseGeneration: 1n };
  right.storeIdentified('00');
  right.leaseClaimed(right.startAttempt(), token, {
    leaseExpiresAt: new Date(30_000),
    storeNow: new Date(0)
  });
  right.descriptorPublished(token);
  return right;
}

function measure(call) {
  let bytesPerCall = Infinity;
  let nanosPerCall = Infinity;
  for (let window = 0; window < WINDOWS; window++) {
    globalThis.gc();
    const startedAt = process.hrtime.bigint();
    const before = getHeapStatistics().used_heap_size;
    for (let index = 0; index < CALLS; index++) call();
    const after = getHeapStatistics().used_heap_size;
    const elapsed = Number(process.hrtime.bigint() - startedAt);
    bytesPerCall = Math.min(bytesPerCall, (after - before) / CALLS);
    nanosPerCall = Math.min(nanosPerCall, elapsed / CALLS);
  }
  return { bytesPerCall, nanosPerCall };
}

const right = openRight(stoppedClock);
const running = openRight();
let kept;
const result = {
  node: process.version,
  decision: right.check(0),
  // The heap counts a whole allocation area as used once the measurement itself allocates.
  empty: measure(() => {}),
  check: measure(() => right.check(0)),
  checkWithSystemClock: measure(() => running.check(0)),
  // Shows that the measurement sees one small object for each call.
  control: measure(() => {
    kept = { term: right };
  })
};
result.kept = kept !== undefined;
process.stdout.write(JSON.stringify(result));
