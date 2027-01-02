'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { decodeRoutingId } = require('../../packages/framework/dist/runtime/routing-id');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const { sessionBindingControlPorts } = require('./fixtures/session-binding-control');
const { withTestSessionOwners } = require('./fixtures/session-owner-descriptors');

for (const hex of ['610062', 'ff80']) {
  function fixture() {
    const ports = sessionBindingControlPorts();
    const received = [];
    const runtime = withTestSessionOwners(
      new ServiceStatefulRuntime(
        {
          ...ports,
          setServiceIngress() {},
          mailbox: {
            tryEnqueue(record) {
              if (record.domain === 'infrastructure') return ports.mailbox.tryEnqueue(record);
              received.push(record.stateful.receiveKind);
              record.applicationJob.close();
              return true;
            }
          }
        },
        decodeRoutingId('opaque', hex),
        7n,
        undefined,
        undefined,
        'entry'
      )
    );
    const rid = decodeRoutingId('opaque', hex);
    assert.notStrictEqual(rid, runtime.nodeRid);
    const actor = { ...runtime.createActor('player').ref, nodeRid: rid };
    return { runtime, actor, rid, received };
  }

  const packet = {
    packetName: 'Notice',
    contentType: 'application/json',
    payload: Buffer.from('{}')
  };

  test(`fixed RID ${hex} delivers to a local Actor`, async () => {
    const { runtime, actor, received } = fixture();
    assert.equal(await runtime.sendToActor(actor, packet), SubmitResult.Ok);
    assert.equal(received.length, 1);
  });

  test(`fixed RID ${hex} delivers to a local Spot`, async () => {
    const { runtime, rid, received } = fixture();
    const spot = runtime.createSpot('room');
    const route = {
      spot: spot.ref,
      targetNodeRid: rid,
      targetNodeGeneration: 7n,
      authorityOwnerGeneration: spot.authorityOwnerGeneration,
      ownerLeaseGeneration: 7n,
      storeVersion: 'ready'
    };
    runtime.rememberSpotRoute(route);
    assert.equal(
      await runtime.sendToSpot(runtime.entrySpot().ref.spotId, route, packet),
      SubmitResult.Ok
    );
    assert.equal(received.length, 1);
  });

  test(`fixed RID ${hex} rejects a different Actor owner with the same display text`, async () => {
    const { runtime, actor } = fixture();
    const other = { ...actor, nodeRid: decodeRoutingId('opaque', hex + '01') };
    assert.equal(await runtime.sendToActor(other, packet), SubmitResult.NotFound);
  });

  test(`fixed RID ${hex} binds a session to a local Actor`, async () => {
    const { runtime, actor } = fixture();
    await runtime.bindSession('session', actor, 1000, async () => true).promise;
    assert.equal(runtime.sessionBindings('session')[0].actor.actorId, actor.actorId);
  });
}

for (const length of [122, 123, 255]) {
  for (const byte of [0xff, 0x61]) {
    test(`automatic Spot IDs fit the wire for ${length} bytes of ${byte}`, () => {
      const rid = decodeRoutingId('', Buffer.alloc(length, byte).toString('hex'));
      const runtime = new ServiceStatefulRuntime(
        { ...sessionBindingControlPorts(), setServiceIngress() {} },
        rid,
        7n,
        undefined,
        undefined,
        'entry'
      );
      const ids = new Set();
      const prefix =
        byte === 0xff
          ? 'spot-rid:' + 'ff'.repeat(length) + ':'
          : 'spot-' + 'a'.repeat(length) + '-';
      for (const sequence of [1n, 10n, 18446744073709551615n]) {
        runtime.nextSpotId = sequence;
        const id = runtime.createSpot().ref.spotId;
        assert.ok(Buffer.byteLength(id) <= 255);
        ids.add(id);
        const original = prefix + sequence;
        if (Buffer.byteLength(original) <= 255) assert.equal(id, original);
      }
      assert.equal(ids.size, 3);
    });
  }
}
