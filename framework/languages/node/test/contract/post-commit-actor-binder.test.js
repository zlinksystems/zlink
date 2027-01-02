const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkPostCommitActorBinder
} = require('../../packages/framework/dist/runtime/actors/post-commit-actor-binder');

for (const method of ['bind', 'bindEventually']) {
  test(`${method} starts the next generation after the previous submission completes`, async () => {
    const first = { actorId: 'actor', objectGeneration: 1n };
    const second = { ...first, objectGeneration: 2n };
    const attempts = [];
    let release;
    const held = new Promise((resolve) => {
      release = resolve;
    });
    let active = 0;
    const binder = new ZLinkPostCommitActorBinder({
      async bind(ref) {
        attempts.push(ref);
        active++;
        if (ref === first) await Promise.resolve();
        else await held;
        active--;
      }
    });
    const done = binder.bind(first);
    // The transport completes on the first turn and the binder consumes its result on the next.
    await Promise.resolve();
    await Promise.resolve();
    assert.equal(active, 0);
    const next = binder[method](second);
    try {
      await done;
      assert.deepEqual(attempts, [first, second]);
      const third = { ...first, objectGeneration: 3n };
      const joined = binder.bind(third);
      if (method === 'bind') assert.equal(joined, next);
      assert.equal(active, 1);
      release();
      await joined;
      assert.deepEqual(attempts, [first, second, third]);
    } finally {
      release();
    }
  });
}

test('aborting a failed bind stops retries and pending generations', async () => {
  const controller = new AbortController();
  const attempts = [];
  const binder = new ZLinkPostCommitActorBinder({
    signal: controller.signal,
    async bind(ref) {
      attempts.push(ref);
      throw new Error('bind failed');
    },
    reportError: () => controller.abort()
  });
  const first = { actorId: 'actor', objectGeneration: 1n };
  const done = binder.bind(first);
  binder.bindEventually({ ...first, objectGeneration: 2n });
  await done;
  assert.deepEqual(attempts, [first]);
});
