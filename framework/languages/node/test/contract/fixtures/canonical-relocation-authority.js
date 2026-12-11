const {
  ServiceRelocationAuthorityPayloadCodec
} = require('../../../packages/framework/dist/runtime/foundation/service-relocation-runtime');
const {
  decodeAuthorityPayloadV1DurableFormat,
  encodeAuthorityPayloadV1DurableFormat
} = require('../../../packages/framework/dist/runtime/protocol/service_wire_codec.generated');

class CanonicalRelocationAuthorityFixture extends ServiceRelocationAuthorityPayloadCodec {
  publish(base, publication) {
    const authority = decodeAuthorityPayloadV1DurableFormat(base, {});
    const id = Buffer.from(publication.aggregateId.replaceAll('-', ''), 'hex');
    return Buffer.from(
      encodeAuthorityPayloadV1DurableFormat(
        {
          ...authority,
          relocationState: {
            hasRelocation: 'true',
            relocation: { high: id.readBigUInt64BE(0), low: id.readBigUInt64BE(8) },
            aggregateGeneration: publication.aggregateGeneration,
            targetAttemptGeneration: 1n,
            relocationReference: publication.reference,
            relocationChecksumCrc32c: publication.checksumCrc32c,
            sourceNodeRid: authority.ownerNodeRid,
            sourceNodeGeneration: authority.ownerNodeGeneration,
            sourceOwnerId: authority.ownerId,
            sourceOwnerLeaseGeneration: authority.ownerLeaseGeneration,
            targetNodeRid: authority.ownerNodeRid,
            targetNodeGeneration: authority.ownerNodeGeneration,
            targetOwnerId: publication.targetOwnerId,
            targetOwnerLeaseGeneration: publication.targetOwnerLeaseGeneration,
            coordinatorOwnerId: authority.ownerId,
            coordinatorLeaseGeneration: authority.ownerLeaseGeneration,
            coordinatorNodeRid: authority.ownerNodeRid,
            coordinatorNodeGeneration: authority.ownerNodeGeneration,
            coordinatorExpectedStoreVersion: 'source-version',
            phase: 'completed',
            applicationVersion: 0n,
            sourceCleanupState: 'completed'
          }
        },
        {}
      )
    );
  }
}
module.exports = { CanonicalRelocationAuthorityFixture };
