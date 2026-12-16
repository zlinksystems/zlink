const { Writer } = require('protobufjs/minimal');
const { createServiceRelocationStreamDecoder, crc32c } =
  require('../../../packages/framework/dist/runtime/foundation/service-relocation-runtime');
const { encodeDelimitedServiceWireMessage } =
  require('../../../packages/framework/dist/runtime/foundation/service-wire-protobuf');

function readRelocationStream(bytes, generation, kind, checksum = crc32c(bytes)) {
  const decoder = createServiceRelocationStreamDecoder(bytes.byteLength, checksum, generation, kind);
  decoder.push(bytes);
  return decoder.finish();
}

function frameSavedWork(head, payload) {
  return Buffer.concat([Writer.create().bytes(head).finish(), payload]);
}

function encodeSavedWork(wire, payload) {
  return Buffer.concat([
    encodeDelimitedServiceWireMessage('RelocationRecordHeader', {
      payloadLength: payload.byteLength === 0 ? undefined : BigInt(payload.byteLength),
      savedWork: { participantId: 1n, order: 1n, record: wire }
    }),
    payload
  ]);
}

const savedWorkPrefix = Buffer.concat([
  encodeDelimitedServiceWireMessage('RelocationRecordHeader', {
    root: {
      relocation: { high: 0n, low: 1n },
      object: { case_1: { actorId: 'actor', actorObjectGeneration: 1n, expectedAuthorityOwnerGeneration: 1n } },
      applicationVersion: 0n
    }
  }),
  encodeDelimitedServiceWireMessage('RelocationRecordHeader', {
    applicationState: { participantId: 1n }
  })
]);

function readSavedWork(framed) {
  return readRelocationStream(Buffer.concat([savedWorkPrefix, framed]), 1n)
    .participants[0].queuedMessages[0].payload;
}

module.exports = { readRelocationStream, frameSavedWork, encodeSavedWork, readSavedWork };
