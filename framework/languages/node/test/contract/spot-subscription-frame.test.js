'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const dist = '../../packages/framework/dist';
const { ZLinkConfigurationException } = require(`${dist}/runtime/configuration`);
const {
  ZLinkSpotSubscriptionDispatch
} = require(`${dist}/runtime/spots/spot-subscription-dispatch`);
const {
  decodeChannelHeader,
  encodeChannelEnvelopeParts
} = require(`${dist}/runtime/channels/channel-envelope`);
const { ZLinkBufferMessage } = require(`${dist}/runtime/backend/runtime-message`);
const { ServiceStatefulRuntime } = require(`${dist}/runtime/foundation/service-stateful-runtime`);
const { decodeServiceWireFields } = require(`${dist}/runtime/foundation/service-wire-protobuf`);
const {
  decodeMultipartParts,
  encodeMultipartPayload
} = require(`${dist}/runtime/foundation/service-wire-m6a-codec`);
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require(`${dist}/runtime/execution`);
const { createPublisherRuntime } = require('./fixtures/publisher-runtime');

const PUBLISH = 4;
const detachedTaskRunner = new ZLinkRuntimeTaskRunner(
  new ZLinkRuntimeTaskErrorSink(),
  new AbortController().signal
);

function messages(parts) {
  return parts.map((part) => ZLinkBufferMessage.from(part));
}

function publishParts(headerMetadata) {
  return messages(
    encodeChannelEnvelopeParts(
      PUBLISH,
      'events',
      'Changed',
      { value: 1 },
      undefined,
      'topic',
      undefined,
      undefined,
      false,
      headerMetadata
    )
  );
}

function subscription() {
  const contexts = [];
  const errors = [];
  const records = [];
  class Handler {
    handle(_spot, _event, context) {
      contexts.push(context);
    }
  }
  const dispatch = new ZLinkSpotSubscriptionDispatch({
    nativeSpot: {
      setSubscription() {},
      subscribe(message) {
        const record = records.shift();
        if (record === undefined) return false;
        Object.assign(message, record);
        return true;
      }
    },
    createTopicMessage: () => ({ close() {} }),
    waitIdle: async () => {},
    getTarget: () => ({}),
    serial: { post: (task) => task() },
    dispatchErrors: {
      flow: { flowCreationEnabled: () => false },
      report: (error) => errors.push(error)
    }
  });
  dispatch.configure([
    {
      kind: 'subscribe',
      channelName: 'events',
      topic: 'topic',
      handlerType: Handler,
      messageType: Object
    }
  ]);
  const routes = {
    record: (parts, applicationMetadata) =>
      dispatch.dispatchRecord('topic', parts, null, applicationMetadata),
    drain: (parts, applicationMetadata) => {
      records.push({ topic: 'topic', parts, routingId: null, applicationMetadata });
      return dispatch.drain();
    }
  };
  return { contexts, errors, routes };
}

for (const route of ['record', 'drain']) {
  for (const [name, change] of [
    ['no part', () => []],
    ['one part', (parts) => parts.slice(0, 1)],
    ['three parts', (parts) => [...parts, ZLinkBufferMessage.from('extra')]],
    ['a malformed header', (parts) => [ZLinkBufferMessage.from(Buffer.from([0xff])), parts[1]]]
  ]) {
    test(`Spot subscription ${route} drops a publish with ${name} and reports it once`, async () => {
      const { contexts, errors, routes } = subscription();
      await routes[route](change(publishParts()), null);
      assert.equal(contexts.length, 0);
      assert.deepEqual(
        errors.map(({ surface, reason, action }) => ({ surface, reason, action })),
        [{ surface: 'spotSubscription', reason: 'invalid_frame', action: 'drop' }]
      );
    });
  }

  test(`Spot subscription ${route} reads only command metadata`, async () => {
    const { contexts, errors, routes } = subscription();
    const header = new Map([
      ['trace', 'B'],
      ['only-header', 'B']
    ]);
    await routes[route](publishParts(header), { items: [{ key: 'trace', value: 'A' }] });
    await routes[route](publishParts(header), null);
    await routes[route](publishParts(), undefined);
    assert.deepEqual(errors, []);
    assert.deepEqual(
      contexts.map(({ metadata }) => [...metadata.values]),
      [[['trace', 'A']], [], []]
    );
  });
}

// Connects the Spot publisher to command 23 encoding. Records the frames for one ready peer and
// the mailbox record of one local subscriber.
async function publisher() {
  const frames = [];
  const local = [];
  const stateful = new ServiceStatefulRuntime(
    {
      setServiceIngress() {},
      reserveLocalIngress: async () => ({ acquire: async () => ({ close() {} }), close() {} }),
      takeResidentIngress: () => ({ acquire: () => ({ close() {} }), close() {} }),
      mailbox: {
        tryEnqueue(record) {
          local.push(record);
          return true;
        }
      },
      topology: {
        peers: () => [
          { descriptor: { nodeRoutingId: 'peer', channels: [{ name: 'events', weight: 1 }] } }
        ]
      },
      isPeerRouteReady: () => true,
      sendService: async (_target, parts) => {
        frames.push(parts.map((part) => Buffer.from(part)));
        return true;
      }
    },
    'publisher',
    1n
  );
  const spot = stateful.createSpot('room');
  stateful.setSubscription(spot, 'events', 'topic/a');
  let calls = 0;
  const publish = (channelName, topic, parts, options) => {
    calls += 1;
    return stateful.publishLogicalMulticast(
      channelName,
      topic,
      {
        packetName: 'multipart',
        contentType: 'x',
        payload: encodeMultipartPayload(
          parts.map((part) => (typeof part.data === 'function' ? part.data() : part))
        )
      },
      undefined,
      options?.applicationMetadata
    );
  };
  const runtime = await createPublisherRuntime(
    'play',
    { publish, publishAsync: publish },
    { detachedTaskRunner, dispatchErrors: { flow: { flowCreationEnabled: () => false } } }
  );
  return { frames, local, runtime, stateful, spot, calls: () => calls };
}

const operations = {
  publish: (runtime, metadata) =>
    runtime.publish('play', 'events', 'topic/a', 'Evt', { v: 1 }, undefined, metadata),
  tryPublish: async (runtime, metadata) =>
    runtime.tryPublish('play', 'events', 'topic/a', 'Evt', { v: 1 }, metadata)
};

test('SpotMulticast follows Location runtime §5', async () => {
  const { stateful, local, runtime, spot } = await publisher();
  const events = [];
  stateful.setDispatchErrorReporter({
    captureEnabled: () => true,
    report: (event) => events.push(event)
  }, 'play');
  const seal = stateful.sealSpotMessageFollowIngress({
    spot: spot.ref,
    targetNodeRid: 'publisher',
    targetNodeGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 1n,
    storeVersion: 'version'
  });
  assert.ok(seal);
  await operations.publish(runtime);
  assert.equal(local.length, 0);
  stateful.objectIngressOpen = () => false;
  assert.equal(stateful.abortSpotMessageFollowIngress(seal), true);
  assert.equal(local.length, 1);
  await operations.publish(runtime);
  assert.equal(local.length, 1);
  assert.deepEqual(events.map(({ reason, action }) => [reason, action]), [['handler_exception', 'drop']]);
});

for (const [name, submit] of Object.entries(operations)) {
  test(`Spot ${name} carries metadata only in the command 23 MetadataFrame`, async () => {
    const { frames, local, runtime } = await publisher();
    await submit(runtime, new Map([['trace', 'alpha']]));
    await new Promise(setImmediate);
    assert.equal(frames.length, 1);
    const command = decodeServiceWireFields(frames[0]).value.logicalMulticast;
    const parts = decodeMultipartParts(frames[0][1], ZLinkBufferMessage.fromOwned);
    assert.equal(parts.length, 2);
    assert.deepEqual(Object.entries(decodeChannelHeader(parts).metadata), []);
    assert.deepEqual(
      command.metadata?.items.map(({ key, value }) => [key, value]),
      [['trace', 'alpha']]
    );
    // The local subscriber's record is the same command that the peer receives.
    assert.deepEqual(
      local.map((record) => record.parts.map((part) => Buffer.from(part))),
      frames
    );
  });

  test(`Spot ${name} without metadata keeps its wire bytes`, async () => {
    const { frames, runtime } = await publisher();
    await submit(runtime);
    await new Promise(setImmediate);
    assert.deepEqual(
      frames.map((parts) => parts.map((part) => part.toString('hex'))),
      [
        [
          'ba012c0a066576656e74731207746f7069632f611a097075626c69736865722a0e0a096d756c746970617274120178',
          '000000020000002a080412066576656e74731a0345767422106170706c69636174696f6e2f6a736f6e6207746f7069632f61000000077b2276223a317d'
        ]
      ]
    );
  });

  test(`Spot ${name} rejects oversized metadata before submission`, async () => {
    const { calls, frames, runtime } = await publisher();
    // One entry of 1,025 bytes in ChannelHeader field 13 encoding.
    await assert.rejects(
      submit(runtime, new Map([['k', 'v'.repeat(1016)]])),
      (error) => error instanceof ZLinkConfigurationException && /1024/.test(error.message)
    );
    assert.equal(calls(), 0);
    await submit(runtime, new Map([['k', 'v'.repeat(1015)]]));
    await new Promise(setImmediate);
    assert.equal(frames.length, 1);
  });
}
