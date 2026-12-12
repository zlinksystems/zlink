const assert = require('node:assert/strict');
const test = require('node:test');

const { ZLinkStateLane } = require('../../packages/framework/dist/internal');
const { debugPendingWorkNames, isStructuralGuardEnabled } =
  require('../../packages/framework/dist/runtime/execution/state-lane');

/*
 * The .NET golden tests ConcurrentCallers_MutateUnsynchronizedStateWithoutLosingUpdates and
 * WorkItems_NeverOverlap are intentionally not ported. They establish multi-threaded mutation
 * and atomic overlap facts that do not exist on Node's single event loop. The remaining tests
 * cover the Node-relevant guarantee: a mailbox turn holds ownership across await boundaries, so
 * later work cannot interleave with it and recursive entry is diagnosed at its call site.
 */

test('state lane returns the result of work', async () => {
  const lane = new ZLinkStateLane();

  assert.equal(await lane.run(() => 42), 42);
});

test('state lane surfaces a work failure to its caller', async () => {
  const lane = new ZLinkStateLane();

  await assert.rejects(
    lane.run(() => { throw new Error('boom'); }),
    /boom/u
  );
});

test('state lane keeps serving after a work item throws', async () => {
  const lane = new ZLinkStateLane();

  await assert.rejects(lane.run(() => { throw new Error('boom'); }), /boom/u);
  assert.equal(await lane.run(() => 7), 7);
});

test('posts from one caller run in post order', async () => {
  const lane = new ZLinkStateLane();
  const order = [];

  for (let index = 0; index < 100; index++) {
    const value = index;
    assert.equal(lane.tryPost(async () => {
      await Promise.resolve();
      order.push(value);
    }), true);
  }

  assert.deepEqual(await lane.run(() => [...order]), Array.from({ length: 100 }, (_, index) => index));
});

test('draining more than one golden batch still runs every item', async () => {
  const lane = new ZLinkStateLane();
  let count = 0;

  for (let index = 0; index < 250; index++) {
    assert.equal(lane.tryPost(() => { count++; }), true);
  }

  assert.equal(await lane.run(() => count), 250);
});

test('reentering the same lane after an await fails instead of hanging', async () => {
  const lane = new ZLinkStateLane();

  await lane.run(async () => {
    await Promise.resolve();
    assert.throws(() => lane.run(() => 1), /already runs on the state lane/u);
  });
});

test('isOnLane is true only inside a turn', async () => {
  const lane = new ZLinkStateLane();

  assert.equal(lane.isOnLane, false);
  assert.equal(await lane.run(async () => {
    await Promise.resolve();
    return lane.isOnLane;
  }), true);
  assert.equal(lane.isOnLane, false);
});

test('a different lane accepts detached work from inside a turn', async () => {
  const outer = new ZLinkStateLane();
  const inner = new ZLinkStateLane();
  let completion;

  await outer.run(() => {
    completion = inner.run(() => 5);
  });
  assert.equal(await completion, 5);
});

test('dispose waits for queued work', async () => {
  const lane = new ZLinkStateLane();
  let completed = 0;

  for (let index = 0; index < 200; index++) {
    lane.tryPost(() => { completed++; });
  }

  await lane.dispose();
  assert.equal(completed, 200);
});

test('run after dispose throws', async () => {
  const lane = new ZLinkStateLane();
  await lane.dispose();

  assert.throws(() => lane.run(() => 1), /closed/u);
});

test('tryPost after dispose reports refusal instead of throwing', async () => {
  const lane = new ZLinkStateLane();
  await lane.dispose();

  assert.equal(lane.tryPost(() => undefined), false);
});

test('dispose is idempotent', async () => {
  const lane = new ZLinkStateLane();

  await lane.dispose();
  await lane.dispose();
});

test('discard settles queued runs, drops queued posts, and dispose waits for the active turn', async () => {
  const lane = new ZLinkStateLane();
  const { promise, resolve } = Promise.withResolvers();
  const active = lane.run(() => promise);
  const discarded = () => assert.fail('discarded lane work ran');
  let postRan = false;
  const discardedPost = () => { postRan = true; };
  const postIsRegistered = () => debugPendingWorkNames().some(name => name.includes('post discardedPost '));
  assert.equal(lane.tryPost(discardedPost), true);
  if (isStructuralGuardEnabled()) assert.equal(postIsRegistered(), true);
  const first = lane.run(discarded).catch((error) => error);
  const second = lane.run(discarded).catch((error) => error);
  lane.discardPending(() => new Error('route retired'));
  assert.equal(postIsRegistered(), false);
  let disposed = false;
  const disposal = lane.dispose().then(() => { disposed = true; });
  try {
    const [one, two] = await Promise.all([first, second]);
    assert.equal(disposed, false);
    assert.deepEqual([one.message, two.message], ['route retired', 'route retired']);
    assert.notEqual(one, two);
    assert.throws(() => lane.run(discarded), /route retired/);
  } finally {
    resolve(42);
    assert.equal(await active, 42);
    await disposal;
  }
  assert.equal(disposed, true);
  assert.equal(postRan, false);
});
