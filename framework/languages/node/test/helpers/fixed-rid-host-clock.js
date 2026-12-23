'use strict';

const { performance } = require('node:perf_hooks');
const { setImmediate: turn } = require('node:timers/promises');

function fixedRidHostClock(t) {
  let offsetMs = 0;
  const monotonicNow = performance.now.bind(performance);
  const readNow = () => monotonicNow() + offsetMs;
  if (t === undefined) performance.now = readNow;
  else t.mock.method(performance, 'now', readNow);
  return {
    advance(milliseconds) {
      offsetMs += milliseconds;
    },
    // A fixed RID is free three fencing margins after its last owner; the next renewal claims it.
    passRidRelease(fencingMarginMs) {
      offsetMs += 3 * fencingMarginMs;
    }
  };
}

async function finishFixedRidHostStartup(
  host,
  clock,
  preparingState,
  releaseDelayMs = 3,
  maxRecoveries = 2
) {
  const runtime = host.locationOwner.currentRuntime;
  for (let attempt = 0; host.status.state === preparingState && attempt < maxRecoveries; attempt += 1) {
    const recovery = waitForNextHostOwnerRecovery(host);
    clock.advance(releaseDelayMs);
    const renewed = await runtime.renewOwnerLeaseOnce();
    if (!renewed) throw new Error('Fixed RID test host owner lease renewal failed.');
    await recovery;
  }
}

function waitForNextHostOwnerRecovery(host) {
  const original = host.resumeOwnerLeaseOwnedWork.bind(host);
  let resolve;
  const completed = new Promise((done) => {
    resolve = done;
  });
  host.resumeOwnerLeaseOwnedWork = async (...args) => {
    try {
      return await original(...args);
    } finally {
      host.resumeOwnerLeaseOwnedWork = original;
      resolve();
    }
  };
  return completed;
}

/**
 * Returns a function that lets time pass at once: the global timers, `Date`, `performance.now` and
 * `AbortSignal.timeout`, which product deadlines use. `process.hrtime` and timer functions a module
 * imported by name do not move. Only for tests without real sockets.
 */
function idleTime(t) {
  const clock = fixedRidHostClock(t);
  t.mock.timers.enable({ apis: ['setTimeout', 'setInterval', 'Date'], now: Date.now() });
  t.mock.method(AbortSignal, 'timeout', (milliseconds) => {
    const controller = new AbortController();
    setTimeout(
      () => controller.abort(new DOMException('The operation timed out.', 'TimeoutError')),
      milliseconds
    );
    return controller.signal;
  });
  return async (milliseconds) => {
    // Small steps let a deadline built from several shorter waits run as it would in real time.
    const stepMs = 100;
    await turn();
    for (let passed = 0; passed < milliseconds; passed += stepMs) {
      clock.advance(stepMs);
      t.mock.timers.tick(stepMs);
      await turn();
    }
  };
}

module.exports = {
  fixedRidHostClock,
  finishFixedRidHostStartup,
  idleTime,
  waitForNextHostOwnerRecovery
};
