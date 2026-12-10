// These projections share the logical values. The product and protobuf codecs
// generate the two reference encodings independently from these inputs.
const small = 2n;
const large = 9_223_372_036_854_775_805n;
const text = '한'.repeat(84) + 'abc'; // 255 UTF-8 bytes
const rid = (...bytes) => Uint8Array.of(...bytes);

function hello(set) {
  const channelName = set === 'long-text' ? text : 'lobby';
  const securityIdentity = set === 'long-text' ? text : 'peer';
  const client = { channelName, securityIdentity, normalizedEffectiveMaxMessageBytes: 65536 };
  if (set === 'small') {
    return [
      { admission: { topologyKind: 'clientServer', clientServer: {
        role: 'client', direction: 'clientToServer', ...client,
      } } },
      { clientServer: { client } },
    ];
  }
  if (set === 'large-id') {
    const server = {
      ...client, serverRid: rid(0, 255, 16), lifecycleGeneration: large,
      descriptorRevision: large + 1n, weight: 10000, advertisedEndpoint: 'tcp://127.0.0.1:5555',
    };
    return [
      { admission: { topologyKind: 'clientServer', clientServer: {
        role: 'server', direction: 'clientToServer', runtimeState: 'serving', ...server,
      } } },
      { clientServer: { server: { runtimeState: 1, ...server } } },
    ];
  }
  const extension = {
    applicationVersion: 1n, maintenanceWave: 'wave', protocolCapabilities: ['framework-service-v14'],
    placementWeight: 12, activeCapacityLimit: 10, pendingCapacityLimit: 4,
    activeCapacityUsed: 1, pendingCapacityUsed: 0,
  };
  const capability = { type: text, activeCapacityLimit: 10, pendingCapacityLimit: 4, available: 9n };
  const mesh = {
    meshName: text, securityIdentity, lifecycleGeneration: small, descriptorRevision: 3n,
    advertisedEndpoint: 'tcp://127.0.0.1:5555', channels: [{ channelName, weight: 2 }],
  };
  return [
    { admission: { topologyKind: 'routeMesh', routeMesh: { ...mesh, extension: {
      ...extension, runtimeState: 'serving', objectRole: 'server', spotTypes: [text],
      statefulCapabilities: [{ ...capability, objectKind: 'actor', relocationPolicy: 'snapshot', hasSnapshotAdapter: 'true' }],
    } } } },
    { routeMesh: { ...mesh, extension: {
      ...extension, runtimeState: 1, objectRole: 2, spotTypes: { values: [text] },
      statefulCapabilities: { values: [{ ...capability, objectKind: 1, relocationPolicy: 2, hasSnapshotAdapter: true }] },
    } } },
  ];
}

function actorJoin(set) {
  const generation = set === 'large-id' ? large : small;
  const actorId = set === 'long-text' ? text : 'actor';
  const spotId = set === 'long-text' ? text : 'spot';
  const fence = {
    targetNodeRid: rid(0, 255, 3), targetNodeGeneration: generation + 1n,
    expectedAuthorityOwnerGeneration: generation + 2n, expectedOwnerLeaseGeneration: generation,
  };
  const correlation = generation + 1n;
  const entry = set !== 'large-id';
  const payload = set === 'small' ? {} : {
    payload: {
      packetName: set === 'long-text' ? text : 'join.bin',
      contentType: 'application/octet-stream',
      payload: set === 'long-text' ? new Uint8Array(1024).fill(0xa5) : rid(0, 255, 16),
    },
  };
  return [
    {
      correlation, entry: entry ? 'true' : 'false',
      actor: { actor: { actorId, objectGeneration: generation }, ...fence },
      targetSpot: { spot: { spotId, objectGeneration: generation }, ...fence },
      ...payload,
    },
    {
      correlation, entry,
      actor: { actor: { actorId, objectGeneration: generation }, ...fence },
      targetSpot: { spot: { spotId, objectGeneration: generation }, ...fence },
    },
  ];
}

function relocationPrepare(set) {
  const generation = set === 'large-id' ? large : small;
  const longText = set === 'long-text';
  const ownerId = longText ? text : 'owner';
  const nodeRid = rid(0, 254, 16);
  const storeVersion = longText ? 'v'.repeat(4096) : 'v1';
  const object = {
    objectGeneration: generation, expectedAuthorityOwnerGeneration: generation + 1n,
  };
  const identities = {
    small: [
      { objectKind: 'actor', actor: { actorId: 'actor', objectGeneration: generation },
        expectedAuthorityOwnerGeneration: object.expectedAuthorityOwnerGeneration },
      { case_1: { actor: { actorId: 'actor', objectGeneration: generation },
        expectedAuthorityOwnerGeneration: object.expectedAuthorityOwnerGeneration } },
    ],
    'large-id': [
      { objectKind: 'userSpot', spot: { spotId: 'spot', objectGeneration: generation },
        expectedAuthorityOwnerGeneration: object.expectedAuthorityOwnerGeneration },
      { case_2: { spot: { spotId: 'spot', objectGeneration: generation },
        expectedAuthorityOwnerGeneration: object.expectedAuthorityOwnerGeneration } },
    ],
    'long-text': [
      { objectKind: 'instanceSpot', instanceType: text, spotId: text, objectGeneration: generation },
      { case_3: { instanceType: text, spotId: text, objectGeneration: generation } },
    ],
  };
  const [legacyObject, protobufObject] = identities[set];
  const common = {
    relocation: { high: set === 'large-id' ? (1n << 64n) - 1n : 0n, low: generation },
    targetAttemptGeneration: generation, sourceNodeRid: rid(1, 254, 2), sourceNodeGeneration: generation,
    payloadTotalLength: longText ? 274877906944n : 24n, payloadChunkCount: longText ? 4096 : 2,
    payloadChecksumCrc32c: 0xe3069283, applicationVersion: set === 'small' ? 0n : generation,
    deadlineUnixMs: 1700000000000n,
  };
  return [
    { ...common, initiatorRole: 'source', object: legacyObject,
      coordinator: { coordinatorOwnerId: ownerId, coordinatorLeaseGeneration: generation,
        coordinatorNodeRid: nodeRid, coordinatorNodeGeneration: generation,
        expectedAuthorityStoreVersion: storeVersion },
      target: { targetNodeRid: nodeRid, targetNodeGeneration: generation,
        targetOwnerId: ownerId, targetOwnerLeaseGeneration: generation },
    },
    { ...common, initiatorRole: 2, object: protobufObject,
      coordinator: { coordinatorOwnerId: ownerId, coordinatorLeaseGeneration: generation,
        coordinatorNodeRid: nodeRid, coordinatorNodeGeneration: generation,
        expectedAuthorityStoreVersion: storeVersion },
      target: { targetNodeRid: nodeRid, targetNodeGeneration: generation,
        targetOwnerId: ownerId, targetOwnerLeaseGeneration: generation },
    },
  ];
}

module.exports = { hello, actorJoin, relocationPrepare };
