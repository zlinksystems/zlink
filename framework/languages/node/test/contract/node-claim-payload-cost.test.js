const { serviceRecord } = require('./helpers/framework-record');
'use strict';
const { ServiceWireCommand: generatedServiceCommand } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { encodeMultipartPayload: encodeServiceMultipartPayload } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const { ServiceWireProtocolError: WireProtocolError } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const assert = require('node:assert/strict');
const test = require('node:test');
const { fixture } = require('./fixtures/raw-mesh-close');
const wire = require('./helpers/route-mesh-wire');
const { SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME, SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { ReadyDomain } = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');

const multipartDescriptor = {
  packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
};

function enqueue(f, parts, options = {}) {
  f.runtime.mailbox.tryEnqueue({ owner: 'local', domain: 'application', command: generatedServiceCommand.nodeSend, payloadDescriptor: multipartDescriptor,
    parts: [wire.encodeNodeSendHeader(), encodeServiceMultipartPayload(parts)], ...options });
}
function receive(f, capacity = 4) {
  const ready = f.backend.createReadyBatch(1);
  f.backend.drainReady(ReadyDomain.Application, ready);
  const claim = ready.takeClaim(0);
  try { return claim.recvBatch(f.backend.createReceiveBatch(1, capacity)); }
  finally { claim.release(); ready.close(); }
}

test('ordinary claim materializes only final part views over its retained frame', async t => {
  const f = fixture();
  try {
    enqueue(f, [Buffer.from('header'), Buffer.from('body')]);
    const subarray = t.mock.method(Buffer.prototype, 'subarray');
    const result = receive(f);
    const views = subarray.mock.callCount();
    assert.equal(result.records.length, 1);
    assert.deepEqual(result.records[0].parts.map(p => p.data().toString()), ['header', 'body']);
    assert.equal(views, 2, 'one view per final part, no intermediate multipart payload view');
    for (const p of result.records[0].parts) p.close();
  } finally { await f.backend.close(); }
});

test('claim capacity returns the original record for later receive without closing its lease', async () => {
  const f = fixture();
  let closed = 0;
  try {
    enqueue(f, [Buffer.from('header'), Buffer.from('body')], { applicationJob: { close() { closed++; } } });
    assert.equal(receive(f, 1).ok, false);
    assert.equal(closed, 0);
    const accepted = receive(f, 2);
    assert.equal(accepted.records[0].parts[1].data().toString(), 'body');
    accepted.records[0].releaseRetainedIngress();
    assert.equal(closed, 1);
  } finally { await f.backend.close(); }
});

test('malformed multipart releases its lease and leaves the following record receivable', async () => {
  const f = fixture();
  let closed = 0;
  try {
    const frame = encodeServiceMultipartPayload([Buffer.from('valid')]);
    frame.writeUInt32BE(0xffffffff, 4);
    f.runtime.mailbox.tryEnqueue({ owner: 'local', domain: 'application', command: generatedServiceCommand.nodeSend, payloadDescriptor: multipartDescriptor, parts: [wire.encodeNodeSendHeader(), frame], applicationJob: { close() { closed++; } } });
    enqueue(f, [Buffer.from('next')]);
    const result = receive(f);
    assert.equal(closed, 1);
    assert.equal(result.records.length, 1);
    assert.equal(result.records[0].parts[0].data().toString(), 'next');
  } finally { await f.backend.close(); }
});

test('direct multipart decoding rejects every truncated frame and closes partial materialization', () => {
  const frame = encodeServiceMultipartPayload([Buffer.from('one'), Buffer.from('two')]);
  for (let end = 0; end < frame.length; end++) {
    assert.throws(() => require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec').decodeMultipartParts(frame.subarray(0, end), part => part), WireProtocolError);
  }
  const mutations = [
    bytes => { bytes.writeUInt32BE(0, 0); },
    bytes => { bytes.writeUInt32BE(0xffffffff, 0); },
    bytes => { bytes.writeUInt32BE(0xffffffff, 4); },
    bytes => { bytes.writeUInt32BE(0xffffffff, 11); }
  ];
  for (const mutate of mutations) {
    const bad = Buffer.from(frame); mutate(bad);
    assert.throws(() => require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec').decodeMultipartParts(bad, part => part), WireProtocolError);
  }
  const failure = new Error('materializer failed');
  const released = [];
  let created = 0;
  assert.throws(() => require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec').decodeMultipartParts(frame, part => {
    if (created++ === 1) throw failure;
    return part;
  }, part => released.push(part.toString())), error => error === failure);
  assert.deepEqual(released, ['one']);
  const backing = new Uint8Array(frame.length + 2);
  backing.set(frame, 1);
  const input = backing.subarray(1, frame.length + 1);
  const parts = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec').decodeMultipartParts(input, part => part);
  assert.deepEqual(parts.map(part => part.toString()), ['one', 'two']);
  assert.strictEqual(parts[0].buffer, backing.buffer);
});

test('Node and Channel ingress keep a non-multipart descriptor and its single original part', async () => {
  const { encodeServiceRecord } =
    require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
  const { admitRawMeshPeer, serviceNodeDescriptor } = require('./fixtures/raw-mesh-binding');
  const f = fixture();
  try {
    f.setRoutes([{ routingId: 'peer', routeGeneration: 1n }]);
    admitRawMeshPeer(f.runtime, serviceNodeDescriptor('peer', { meshName: 'close-mesh' }), 1n, 0);
    const payloadDescriptor = { packetName: 'RawMessage', contentType: 'application/octet-stream' };
    const payload = Buffer.from('raw');
    for (const [command, channelName] of [['nodeSend', undefined], ['channelSend', 'api']]) {
      const parts = serviceRecord([encodeServiceRecord(command, { channelName, payloadDescriptor }), payload]);
      f.records.push({
        sourceRid: 'peer',
        routeGeneration: 1n,
        parts,
        close() {}
      });
      assert.equal(await f.runtime.pumpOne(0), 'application');
      const result = receive(f);
      assert.equal(result.records.length, 1);
      const [record] = result.records;
      assert.equal(record.channelName, channelName ?? null);
      assert.equal(record.packetName, payloadDescriptor.packetName);
      assert.equal(record.contentType, payloadDescriptor.contentType);
      assert.equal(record.parts.length, 1);
      const bytes = record.parts[0].data();
      assert.deepEqual(bytes, payload);
      assert.strictEqual(bytes.buffer, parts[0].buffer);
      assert.strictEqual(bytes.byteOffset, parts[0].byteOffset + parts[0].length - payload.length);
      record.parts[0].close();
      record.releaseRetainedIngress();
    }
  } finally {
    await f.backend.close();
  }
});
