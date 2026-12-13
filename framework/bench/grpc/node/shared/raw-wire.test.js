// SPDX-License-Identifier: MPL-2.0
'use strict';

const assert = require('node:assert/strict');
const path = require('node:path');
const test = require('node:test');
const protoLoader = require('@grpc/proto-loader');
const raw = require('./raw-wire');
const header = require('./bench-metric-header');
const { createBenchPayload, payloadType } = require('./framework-protobuf');
const { createCodecRegistry } = require('../../../../languages/node/packages/framework/dist/contracts/Configuration/RegistrationCodecRegistry');
const payloadCodec = require('../../../../languages/node/packages/framework/dist/runtime/messaging/payload-codec');
const registry = createCodecRegistry(undefined).registeredSerializers;

const service = protoLoader.loadSync(path.join(__dirname, '../../proto/bench.proto'), {
  keepCase: true, longs: String, enums: String, defaults: true, oneofs: true, bytes: Buffer
})['zlink.framework.bench.withgrpc.BenchService'];
const bodyHex = '4b4e4c5a04030201011d00000008070605040302011817161514131211';
const wireHex = `0a1d${bodyHex}`;

test('raw request and response preserve the pre-protobuf 29-byte wire dump', () => {
  const body = Buffer.from(bodyHex, 'hex');
  assert.ok(header.isExpected(header.decode(body), 0x01020304, header.PHASE_ACTIVE,
    29, 0x0102030405060708n));
  const encoded = raw.encodeBenchPayloadMessage(body);
  try {
    assert.equal(encoded.data().toString('hex'), wireHex);
    assert.deepEqual(encoded.data(), service.Echo.requestSerialize(createBenchPayload(body)));
    const decoded = raw.decodeBenchPayloadBody(encoded.data());
    assert.deepEqual(decoded, body);
    const reply = raw.encodeBenchPayloadMessage(decoded);
    try {
      assert.equal(reply.data().toString('hex'), wireHex);
      assert.deepEqual(reply.data(), service.Echo.responseSerialize(createBenchPayload(body)));
    } finally {
      reply.close();
    }
  } finally {
    encoded.close();
  }
});

test('built-in framework serializer preserves the generated protobuf golden bytes', () => {
  const body = Buffer.from(bodyHex, 'hex');
  const value = createBenchPayload(body);
  const encoded = payloadCodec.encodeFrameworkPayload(value, registry);
  assert.equal(encoded.contentType, 'application/x-protobuf');
  assert.equal(Buffer.from(encoded.message.data()).toString('hex'), wireHex);
  assert.deepEqual(encoded.message.data(), payloadType.encode(value).finish());
  assert.deepEqual(encoded.message.data(), service.Echo.requestSerialize(value));
  const decoded = payloadCodec.decodeFrameworkPayloadMessage(
    encoded.message,
    registry,
    payloadType.ctor,
    encoded.contentType
  );
  assert.deepEqual(decoded.body, body);
});

for (const size of [127, 128, 1024, 4096]) {
  test(`raw protobuf wire remains identical for ${size}-byte body`, () => {
    const body = header.createPayloadBytes(size, 0x01020304, header.PHASE_ACTIVE,
      0x0102030405060708n);
    body.writeBigUInt64LE(0x1112131415161718n, 21);
    const encoded = raw.encodeBenchPayloadMessage(body);
    try {
      assert.deepEqual(encoded.data(), service.Echo.requestSerialize(createBenchPayload(body)));
      assert.deepEqual(raw.decodeBenchPayloadBody(encoded.data()), body);
    } finally {
      encoded.close();
    }
  });
}
