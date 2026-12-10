'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const exceptionsModule = require('../../packages/framework/dist/contracts/Errors/ZLinkFrameworkException');
const {
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants.generated');
const { ZLinkChannelReceiveLoop } = require('../../packages/framework/dist/runtime/channels/channel-receive-loops');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  decodeChannelSendHeader,
  decodeMultipartApplicationPayloadView,
  decodeMultipartParts,
  encodeChannelSendHeader,
  encodeMultipartApplicationPayload
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');

test('service-wire ingress receives 1000 records without creating channel exceptions', async t => {
  const records = 1000;
  const header = encodeChannelSendHeader('bench');
  const body = Buffer.from('payload');
  const frame = encodeMultipartApplicationPayload(
    [body],
    SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
    SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
  );
  let claimed = 0;
  let closed = 0;
  let dispatched = 0;
  let inspected = 0;
  let ready = true;
  let exceptions = 0;
  const errors = [];
  const OriginalException = exceptionsModule.ZLinkFrameworkException;
  t.mock.method(exceptionsModule, 'ZLinkFrameworkException', new Proxy(OriginalException, {
    construct(target, args, newTarget) {
      exceptions++;
      return Reflect.construct(target, args, newTarget);
    }
  }));

  const inspectHeader = parts => {
    inspected++;
    return decodeChannelSendHeader(parts[0].data());
  };
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const loop = new ZLinkChannelReceiveLoop('bench', {
    recv() {
      if (claimed === records) return undefined;
      claimed++;
      const parts = [header, frame].map(ZLinkBufferMessage.fromOwned);
      return {
        parts,
        routingId: 'source',
        replyToken: null,
        close() {
          closed++;
          for (const part of parts) part.close();
        }
      };
    }
  }, {
    inspectHeader,
    async dispatch(record, _router, _signal, decodedHeader) {
      const channelName = decodedHeader ?? decodeChannelSendHeader(record.parts[0].data());
      assert.equal(channelName, 'bench');
      const payload = decodeMultipartApplicationPayloadView(record.parts[1].data());
      const parts = decodeMultipartParts(payload.payload, ZLinkBufferMessage.fromOwned, part => part.close());
      try {
        assert.equal(parts.length, 1);
        assert.deepEqual(parts[0].data(), body);
        dispatched++;
      } finally {
        for (const part of parts) part.close();
      }
    }
  }, undefined, undefined, {
    wait: () => ready,
    markDrained() { ready = false; },
    waitForReadable: async () => false,
    dispose() {}
  }, queue, error => errors.push(error));

  try {
    await loop.run();
  } finally {
    await loop.stop();
  }
  assert.equal(errors.length, 0, errors[0]?.stack);
  assert.equal(claimed, records);
  assert.equal(dispatched, records);
  assert.equal(closed, records);
  assert.equal(queue.snapshot().permitsInUse, 0n);
  t.diagnostic(`records=${records} channel exceptions=${exceptions} ingress inspections=${inspected}`);
  assert.equal(exceptions, 0);
  assert.equal(inspected, records);
});
