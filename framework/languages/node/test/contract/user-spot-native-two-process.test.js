const assert = require('node:assert/strict');
const path = require('node:path');
const test = require('node:test');

const fixture = path.join(__dirname, 'fixtures', 'user-spot-native-process.js');
const { connectTestRedis } = require('./helpers/test-redis');
const { startChild, stopChildren, deletePrefix } = require('./helpers/native-process-harness')(
  fixture
);

test(
  'public SpotManager completes User Spot lifecycle through two native MeshNode processes',
  { timeout: 60_000 },
  async (t) => {
    const runId = `${process.pid}-${Date.now()}-${Math.random().toString(16).slice(2)}`;
    const meshName = `m6b-native-${runId}`;
    const keyPrefix = `zlink:test:m6b-node:${runId}:`;
    const targetRoutingId = `m6b-target-${runId}`;
    const children = [];
    const redis = await connectTestRedis(t);
    if (redis === undefined) return;
    t.after(async () => {
      try {
        await stopChildren(children);
      } finally {
        await deletePrefix(redis, keyPrefix);
        if (redis.isOpen) await redis.quit();
      }
    });

    const target = startChild(children, {
      signal: t.signal,
      role: 'target',
      meshName,
      // Each node binds an OS-assigned port and publishes the endpoint it bound.
      endpoint: 'tcp://127.0.0.1:*',
      routingId: targetRoutingId,
      targetRoutingId,
      keyPrefix,
      pauseFirstClose: true
    });
    const targetReady = await target.ready;
    assert.equal(targetReady.role, 'target');

    const source = startChild(children, {
      signal: t.signal,
      role: 'source',
      meshName,
      endpoint: 'tcp://127.0.0.1:*',
      routingId: `m6b-source-${runId}`,
      targetRoutingId,
      keyPrefix,
      targetEndpoint: targetReady.endpoint
    });
    const sourceReady = await source.ready;
    assert.equal(sourceReady.role, 'source');
    assert.notEqual(sourceReady.pid, targetReady.pid);
    assert.equal(await source.command('waitRouteReady'), true);
    const created = await source.command('create');
    assert.equal(created.state, 'created');
    assert.equal(created.spot.meshName, meshName);
    assert.equal(created.spot.nodeRid, targetRoutingId);

    const existing = await source.command('getOrCreate');
    assert.equal(existing.state, 'existing');
    assert.deepEqual(existing.spot, created.spot);

    assert.deepEqual(await source.command('find'), created.spot);
    const close = source.command('close');
    await target.waitForEvent('close-entered');
    await target.command('releaseFirstClose');
    assert.equal(await close, true);
    assert.equal(await target.command('closeExecutions'), 1);
    assert.equal(await source.command('findAfterClose'), null);
  }
);

test('a failed native fixture exits without a stop request', { timeout: 15_000 }, async (t) => {
  const children = [];
  t.after(() => stopChildren(children));
  const { child, ready } = startChild(children, {
    signal: t.signal,
    role: 'unsupported',
    meshName: 'startup',
    endpoint: 'tcp://127.0.0.1:*',
    routingId: 'owner',
    targetRoutingId: 'owner',
    keyPrefix: `zlink:test:startup:${process.pid}:`
  });
  const exited = new Promise((resolve) => child.once('exit', resolve));
  await assert.rejects(ready, /Unsupported ZLINK_TEST_ROLE/);
  assert.equal(await exited, 1);
});
