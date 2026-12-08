const { schemaPath } = require('../../../scripts/wire-paths');
const assert = require('node:assert/strict');
const schema = require(schemaPath('service-wire-v1.schema.json'));
const {
  PROVIDER_STORAGE_NAMESPACE_PREFIX
} = require('../../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');

function providerKey(goldenKey) {
  assert(goldenKey.startsWith('golden:'));
  return PROVIDER_STORAGE_NAMESPACE_PREFIX + goldenKey.slice('golden:'.length);
}

function fixtureInventory(vector) {
  const { aggregateId, aggregateGeneration } = vector.aggregate?.decoded ?? {
    aggregateId: vector.relocationId,
    aggregateGeneration: vector.aggregateGeneration
  };
  const fence = {
    aggregateId: { value: aggregateId },
    aggregateGeneration: BigInt(aggregateGeneration)
  };
  const records = new Map(
    [vector.root, ...vector.pages].map(({ key, jcsHex }) => [
      providerKey(key),
      Buffer.from(jcsHex, 'hex')
    ])
  );
  const { authorityPayloadHex, membershipMutationHex } = vector.participantHashInputs;
  const authorityPayload = Buffer.from(authorityPayloadHex, 'hex');
  const membershipMutation = Buffer.from(membershipMutationHex, 'hex');
  const entries = vector.pages.flatMap(({ decoded }) => decoded.entries);
  const participants = entries.map((entry) => {
    for (const [kind, bytes] of Object.entries({ authorityPayload, membershipMutation })) {
      const key = schema.jsonStorageFormats.keys[kind].replace(
        /\{([^}]+)\}/g,
        (_, name) =>
          ({ prefix: 'golden:', aggregateId, aggregateGeneration, index: entry.index })[name]
      );
      records.set(providerKey(key), bytes);
    }
    return {
      authorityKey: { value: entry.authorityKey },
      expectedStoreVersion: { value: entry.expectedStoreVersion },
      ownerTransition: entry.ownerTransition,
      authorityPayload,
      membershipMutation
    };
  });
  return { fence, records, entries, participants, digest: vector.root.decoded.digestSha256 };
}

module.exports = { fixtureInventory, providerKey };
