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

const { encodeChannelEnvelopeParts, encodeChannelPublishEnvelopeParts } = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { Message } = require('@zlink-systems/zlink');

test('Subscription ignores channel metadata with and without command metadata', async () => {
  const seen = [];
  class Handler {
    handle(spot, event, context) {
      seen.push(context.metadata.find('trace'));
    }
  }
  const dispatch = new ZLinkSpotSubscriptionDispatch({
    nativeSpot: { setSubscription() {} },
    getTarget: () => ({}),
    serial: { post: task => task() }
  });
  dispatch.configure([{ kind: 'subscribe', channelName: 'events', topic: 'topic', handlerType: Handler, messageType: Object }]);
  for (const frame of [{ items: [{ key: 'trace', value: 'A' }] }, null]) {
    const parts = encodeChannelEnvelopeParts(4, 'events', 'SpotMsg', { marker: 1 }, undefined, 'topic', undefined, undefined, false, new Map([['trace', 'B']])).map(part => Message.from(part));
    try {
      await dispatch.dispatchRecord('topic', parts, null, frame);
    } finally {
      for (const part of parts) part.close();
    }
  }
  assert.deepEqual(seen, ['A', undefined]);
});

test('Spot publish retains empty metadata wire bytes', () => {
  const event = { marker: 1 };
  const parts = encodeChannelPublishEnvelopeParts('events', 'topic', 'SpotMsg', event, undefined, false);
  const expected = encodeChannelEnvelopeParts(4, 'events', 'SpotMsg', event, undefined, 'topic', undefined, undefined, false);
  assert.equal(parts.length, 2);
  assert.deepEqual(parts.map(part => Buffer.from(part)), expected.map(part => Buffer.from(part)));
});

test('Spot metadata rejects oversized values before publication', () => {
  const { createServiceMetadata } = require('../../packages/framework/dist/runtime/foundation/service-metadata-codec');
  assert.throws(() => createServiceMetadata(new Map([['trace', 'x'.repeat(1025)]])), RangeError);
});
