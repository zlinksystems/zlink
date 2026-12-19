// SPDX-License-Identifier: Elastic-2.0
'use strict';

const { ZLinkBufferMessage } = require('../../../packages/framework/dist/runtime/backend/runtime-message');
const { decodeRecord } = require('../../../packages/framework/dist/runtime/foundation/record-envelope');

function allocateRecordBuffer(byteLength) {
  return ZLinkBufferMessage.fromOwned(Buffer.allocUnsafe(byteLength));
}

function recordBytes(part) {
  return part instanceof Uint8Array ? part : part.data();
}

function fixtureRecord(kind, [head, payload = Buffer.alloc(0)]) {
  const headBytes = Buffer.from(head);
  const prefix = Buffer.alloc(5);
  prefix[0] = kind;
  prefix.writeUInt32BE(headBytes.length, 1);
  return [Buffer.concat([prefix, headBytes, Buffer.from(payload)])];
}

function channelRecord(fields) {
  return fixtureRecord(2, fields);
}

function channelFields(parts) {
  const { head, payload } = decodeRecord(parts, 2);
  return [head, payload];
}

function serviceRecord(fields) {
  return fixtureRecord(1, fields);
}

function serviceHead(parts) {
  return decodeRecord(parts, 1).head;
}

module.exports = { allocateRecordBuffer, recordBytes, channelRecord, channelFields, serviceRecord, serviceHead };
