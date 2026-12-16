import {
  ServiceRelocationAuthorityPayloadCodec,
  type CanonicalRelocationSlot
} from '../../../packages/framework/src/runtime/foundation/service-relocation-runtime';
export class CanonicalRelocationAuthorityFixture extends ServiceRelocationAuthorityPayloadCodec {
  publish(
    base: Uint8Array,
    publication: Pick<
      CanonicalRelocationSlot,
      | 'reference'
      | 'checksumCrc32c'
      | 'aggregateId'
      | 'aggregateGeneration'
      | 'targetOwnerId'
      | 'targetOwnerLeaseGeneration'
    >
  ): Buffer;
}
