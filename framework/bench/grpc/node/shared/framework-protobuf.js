// SPDX-License-Identifier: MPL-2.0
'use strict';

const path = require('node:path');
const protobuf = require('protobufjs');
const root = protobuf.loadSync(path.join(__dirname, '../../proto/bench.proto'));
const payloadType = root.lookupType('zlink.framework.bench.withgrpc.BenchPayload');
const BenchPayload = payloadType.ctor;

function createBenchPayload(body) {
  return BenchPayload.create({ body: Buffer.from(body) });
}

module.exports = { BenchPayload, createBenchPayload, payloadType };
