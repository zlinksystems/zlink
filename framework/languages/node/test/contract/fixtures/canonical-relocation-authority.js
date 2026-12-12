const {
  ServiceRelocationAuthorityPayloadCodec
} = require('../../../packages/framework/dist/runtime/foundation/service-relocation-runtime');

function u32(value) {
  const bytes = Buffer.alloc(4);
  bytes.writeUInt32BE(value);
  return bytes;
}

function u64(value) {
  const bytes = Buffer.alloc(8);
  bytes.writeBigUInt64BE(value);
  return bytes;
}

function text8(value) {
  const bytes = Buffer.from(value);
  return Buffer.concat([Buffer.of(bytes.length), bytes]);
}

function referenceBytes(value) {
  const bytes = Buffer.from(value);
  const length = Buffer.alloc(2);
  length.writeUInt16BE(bytes.length);
  return Buffer.concat([length, bytes]);
}

function crc32c(bytes) {
  let crc = 0xffff_ffff;
  for (const byte of bytes) {
    crc ^= byte;
    for (let bit = 0; bit < 8; bit += 1) {
      crc = (crc >>> 1) ^ ((crc & 1) === 0 ? 0 : 0x82f6_3b78);
    }
  }
  return (~crc) >>> 0;
}

class CanonicalRelocationAuthorityFixture extends ServiceRelocationAuthorityPayloadCodec {
  publish(base, publication) {
    // ZLAU remains a durable format under 07-service-wire-schema.ko.md §10.
    // The shared durable-authority and authority-relocation-state goldens specify the splice.
    const bytes = Buffer.from(base);
    const body = bytes.subarray(11, -4);
    const ownerStart = 4 + body.readUInt16BE(2);
    const leaseStart = ownerStart + 1 + body[ownerStart];
    const meshStart = leaseStart + 8;
    const nodeStart = meshStart + 1 + body[meshStart];
    const slotStart = nodeStart + 1 + body[nodeStart] + 8;
    const owner = body.subarray(ownerStart, meshStart);
    const node = body.subarray(nodeStart, slotStart);
    const slotEnd = slotStart + 5 + body.readUInt32BE(slotStart + 1);

    const slot = Buffer.concat([
      Buffer.from(publication.aggregateId.replaceAll('-', ''), 'hex'),
      u64(publication.aggregateGeneration),
      u64(1n),
      referenceBytes(publication.reference),
      u32(publication.checksumCrc32c),
      node,
      owner,
      node,
      text8(publication.targetOwnerId),
      u64(publication.targetOwnerLeaseGeneration),
      owner,
      node,
      text8('source-version'),
      Buffer.of(8), // completed
      u64(0n),
      Buffer.of(2) // source cleanup completed
    ]);
    const updated = Buffer.concat([
      body.subarray(0, slotStart),
      Buffer.of(1),
      u32(slot.length),
      slot,
      body.subarray(slotEnd)
    ]);
    const envelope = Buffer.concat([bytes.subarray(0, 7), u32(updated.length), updated]);
    return Buffer.concat([envelope, u32(crc32c(envelope))]);
  }
}

module.exports = { CanonicalRelocationAuthorityFixture };
