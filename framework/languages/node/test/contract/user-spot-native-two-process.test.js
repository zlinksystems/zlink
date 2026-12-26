const assert = require('node:assert/strict');
const path = require('node:path');
const test = require('node:test');

const fixture = path.join(__dirname, 'fixtures', 'user-spot-native-process.js');
const { testEtcdEndpoint, prepareEtcdNamespace } = require('./helpers/etcd-fixture');
const { startChild, stopChild } = require('./helpers/native-process-harness')(
  fixture
);

test(
  'public SpotManager completes User Spot lifecycle through two native MeshNode processes',
  { timeout: 60_000 },
  async (t) => {
    const runId = `${process.pid}-${Date.now()}-${Math.random().toString(16).slice(2)}`;
    const meshName = `m6b-native-${runId}`;
    const namespace = `m6b-node-${runId}`;
    const targetRoutingId = `m6b-target-${runId}`;
    const children = [];
    const etcdEndpoint = testEtcdEndpoint();
    if (!etcdEndpoint) {
      t.skip('ZLINK_ETCD_TEST_ENDPOINT is required for the etcd two-process test');
      return;
    }
    const etcd = await prepareEtcdNamespace(etcdEndpoint, namespace, { tickClock: true });
    t.after(async () => {
      await Promise.all(children.map(stopChild));
      await etcd.dispose();
    });

    const target = startChild(children, {
      signal: t.signal,
      role: 'target',
      meshName,
      // Each node binds an OS-assigned port and publishes the endpoint it bound.
      endpoint: 'tcp://127.0.0.1:*',
      routingId: targetRoutingId,
      targetRoutingId,
      namespace,
      etcdEndpoint,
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
      namespace,
      etcdEndpoint,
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
