const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkSpotSubscriptionDispatch } = require('../../packages/framework/dist/runtime/spots/spot-subscription-dispatch');

for (const count of [0, 1, 2, 3]) {
  test(`Spot subscription drops malformed publish with ${count} parts once`, async () => {
    const errors = [];
    const dispatch = new ZLinkSpotSubscriptionDispatch({
      dispatchErrors: {
        flow: { flowCreationEnabled: () => false },
        report: error => errors.push(error)
      }
    });
    const parts = Array.from({ length: count }, () => ({ data: () => Buffer.from([0xff]) }));
    await dispatch.dispatchRecord('events', parts, null);
    assert.equal(errors.length, 1);
    assert.equal(errors[0].surface, 'spotSubscription');
    assert.equal(errors[0].reason, 'invalid_frame');
    assert.equal(errors[0].action, 'drop');
  });
}

const { encodeLogicalMulticastHeader } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const { decodeServiceWireFields } = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');

test('Logical multicast carries metadata in command 23', () => {
  const metadata = { items: [{ key: 'trace', value: 'alpha' }] };
  const descriptor = { packetName: 'Event', contentType: 'application/json' };
  const header = encodeLogicalMulticastHeader('events', 'topic', 'source', descriptor, metadata);
  const record = decodeServiceWireFields([header]).value.logicalMulticast;
  assert.equal(record.metadata.items.length, 1);
  assert.equal(record.metadata.items[0].key, 'trace');
  assert.equal(record.metadata.items[0].value, 'alpha');
  const empty = encodeLogicalMulticastHeader('events', 'topic', 'source', descriptor);
  assert.equal(decodeServiceWireFields([empty]).value.logicalMulticast.metadata == null, true);
});
