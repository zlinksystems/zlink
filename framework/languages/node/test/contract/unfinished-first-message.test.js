'use strict';
// Location runtime §6.1, §7.1, §10: the record of an Instance Spot whose owner ended, whether it is
// Ready or still reserved, is released before the next request creates the Spot again.
const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const {
  ZLinkRequestSourceResolver
} = require('../../packages/framework/dist/runtime/locations/request-source-resolver');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const {
  LEASE_TTL_MS,
  SPOT,
  deletesAuthority,
  fixture,
  withoutStoreTime
} = require('./fixtures/instance-activation-host');

const { ZLinkFrameworkErrorKind } = framework;
const unavailable = { kind: ZLinkFrameworkErrorKind.Unavailable };

for (const provider of [false, true]) {
  const label = provider ? 'provider' : 'in-memory';

  test(`${label}: the ID of a killed host is free after the release wait`, async (t) => {
    const f = await fixture(t, provider);
    const old = await f.start('node-a', 'owner-1');
    const first = await old.activate();
    f.endLeases();
    const restarted = await f.start('node-a', 'owner-2', 2n);
    const before = withoutStoreTime(await f.read());

    for (let attempt = 0; attempt < 3; attempt++)
      await assert.rejects(restarted.activate(), unavailable);
    assert.deepEqual(withoutStoreTime(await f.read()), before);

    f.passReleaseWait();
    const second = await restarted.activate();
    assert.ok(second.route.objectGeneration > first.route.objectGeneration);
    assert.equal(restarted.factories, 1);
  });

  test(`${label}: a process that got a new owner token does not continue its old record`, async (t) => {
    const f = await fixture(t, provider);
    const host = await f.start('node-a', 'owner-1');
    const first = await host.activate();
    f.endLeases();
    await host.renewToken();
    await assert.rejects(host.activate(), unavailable);
    f.passReleaseWait();
    const second = await host.activate();
    assert.notEqual(second.spot, first.spot);
    assert.ok(second.route.objectGeneration > first.route.objectGeneration);
    assert.equal(host.factories, 2);
  });

  test(`${label}: a live owner keeps its unfinished record`, async (t) => {
    const f = await fixture(t, provider);
    const owner = await f.start('node-a', 'owner-1');
    await owner.activate();
    const before = withoutStoreTime(await f.read());
    const other = await f.start('node-b', 'owner-2');
    f.passReleaseWait();
    await assert.rejects(other.activate(), unavailable);
    assert.deepEqual(withoutStoreTime(await f.read()), before);
    assert.equal(other.factories, 0);
  });

  test(`${label}: another type leaves the ended record as it is`, async (t) => {
    const f = await fixture(t, provider);
    await (await f.start('node-a', 'owner-1')).activate();
    f.endLeases();
    const restarted = await f.start('node-a', 'owner-2', 2n);
    await assert.rejects(restarted.activate(), unavailable);
    f.passReleaseWait();
    const before = withoutStoreTime(await f.read());
    await assert.rejects(restarted.activate(SPOT, 'other-room'), {
      kind: ZLinkFrameworkErrorKind.TypeMismatch
    });
    assert.deepEqual(withoutStoreTime(await f.read()), before);
    assert.equal(restarted.factories, 0);
  });

  test(`${label}: an ended reservation is released at once`, async (t) => {
    const f = await fixture(t, provider);
    const old = await f.start('node-a', 'owner-1');
    const { target, deadlineUnixMs } = old.record();
    // The host ends between its reservation and Ready.
    assert.equal((await old.authority.reserve(target, deadlineUnixMs)).kind, 'reserved');
    f.endLeases();
    const restarted = await f.start('node-a', 'owner-2', 2n);
    await restarted.activate();
    assert.equal(restarted.factories, 1);
  });

  test(`${label}: a full node that comes back creates its ended Spot again`, async (t) => {
    const f = await fixture(t, provider, { spotLimit: 1 });
    await (await f.start('node-a', 'owner-1')).activate();
    const before = await f.read();
    f.endLeases();
    const restarted = await f.start('node-a', 'owner-2', 2n);
    const requestSources = new ZLinkRequestSourceResolver({
      listMeshNodes: async (meshName) => (await f.store.listMeshNodes(meshName)).items,
      readOwnerLease: (ownerId, signal) => f.store.readOwnerLease(ownerId, signal)
    });
    const resolver = new internal.ZLinkAuthoritySpotRouteResolver(
      f.store,
      (name) => name,
      undefined,
      { ownerTokenLeaseDeadlineMs: async () => -Infinity }
    );
    const transport = new internal.ZLinkHostSpotAddressTransport({
      resolver: () => resolver,
      requestSources: () => requestSources,
      routed: {
        async sendToSpot() {
          assert.fail('an ended Ready must not route');
        }
      },
      meshNames: () => ['mesh'],
      meshNode: () => ({
        status: () => ({ routingId: 'node-a', lifecycleGeneration: 2n }),
        async sendToMissingInstanceSpot(target) {
          await restarted.activate(target.targetSpotId, target.stableType);
          return 0;
        }
      }),
      completions: () => ({ submit: (operation) => operation() }),
      defaultRequestTimeoutMs: 5000
    });
    class Notice {}
    const send = (spotId) =>
      transport.sendToSpotAddress(spotId, new Notice(), {
        instanceSpot: true,
        instanceSpotType: 'room'
      });
    // The target refuses it, so the release wait has started.
    await assert.rejects(send(SPOT), unavailable);
    assert.deepEqual(withoutStoreTime(await f.read()), withoutStoreTime(before));
    f.passReleaseWait();
    // Only the ended record's own ID may count its room as free.
    await assert.rejects(send('another-room'), unavailable);
    assert.equal((await send(SPOT)).status, ZLinkSubmitStatus.Submitted);
    assert.ok((await f.read()).objectGeneration > before.objectGeneration);
    assert.equal(restarted.factories, 1);
  });
}

for (const failure of ['reply lost', 'write failed'])
  test(`the next request decides a release without a result (${failure})`, async (t) => {
    const f = await fixture(t, true);
    await (await f.start('node-a', 'owner-1')).activate();
    f.endLeases();
    const restarted = await f.start('node-a', 'owner-2', 2n);
    await assert.rejects(restarted.activate(), unavailable);
    f.passReleaseWait();
    f.failNextWrite(deletesAuthority, failure);
    await assert.rejects(restarted.activate(), unavailable);
    assert.equal((await f.read()).kind, failure === 'reply lost' ? 'missing' : 'snapshot');
    await restarted.activate();
    assert.equal(restarted.factories, 1);
  });
