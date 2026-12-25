const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const test = require('node:test');
const framework = require('../../packages/framework/dist/internal');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const { createMeshHost } = require('./fixtures/mesh-host');
const { actorAuthorityPayload } = require('./helpers/location-aggregate-fixture');

const root = (id) => 'zlink:v11:aggregate:' + id + ':1';
const capacity = 'zlink:v11:capacity:mesh:target';
const child = 'zlink:v11:aggregate-inventory:committed:1:root';
const lease = 'owner-lease\0target-owner';
const marker = 'zlink:v12:format';
const pending = ['zlink:v12:capacity', 'mesh', '746172676574', 'actors', 'pending'].join('\0');

function aggregate(state, actors = 0, ownerId = 'target-owner') {
  return {
    state,
    stagedAt: Date.now(),
    targetOwner: { ownerId, leaseGeneration: { $bigint: '1' } },
    targetDescriptor: { meshName: 'mesh', rid: 'target' },
    targetDescriptorLifecycleGeneration: { $bigint: '1' },
    capacity: { actors, spots: 0 }
  };
}

const sourceTarget = {
  meshName: 'mesh',
  nodeRid: 'source',
  nodeLifecycleGeneration: 1n,
  owner: { ownerId: 'source', leaseGeneration: 1n }
};
const committedTarget = {
  ...sourceTarget,
  nodeRid: 'target',
  owner: { ownerId: 'target-owner', leaseGeneration: 1n }
};

function actorAuthority(actorId, target = sourceTarget) {
  return {
    recordVersion: 1,
    payload: actorAuthorityPayload(actorId, target, 'ready', 'Player').toString('base64'),
    objectGeneration: '3',
    authorityOwnerGeneration: '4',
    ownerId: target.owner.ownerId,
    ownerLeaseGeneration: String(target.owner.leaseGeneration),
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'Player',
      descriptor: {
        meshName: target.meshName,
        routingIdHex: Buffer.from(target.nodeRid).toString('hex')
      },
      descriptorLifecycleGeneration: String(target.nodeLifecycleGeneration),
      capacity: { actors: 1, spots: 0, spotType: null }
    },
    pendingCreation: null
  };
}

async function seed(store, rows) {
  const result = await store.write({
    conditions: [],
    mutations: rows.map(([value, record, retentionMs]) => ({
      kind: 'put',
      key: { value },
      bytes: Buffer.isBuffer(record) ? record : Buffer.from(JSON.stringify(record)),
      ...(retentionMs ? { retentionMs } : {})
    }))
  });
  assert.equal(result.kind, 'applied');
}

async function snapshot(store) {
  const page = await store.scan({ prefix: '', limit: 1000 });
  return Object.fromEntries(
    page.value.items.map(({ key, value }) => [key.value, Buffer.from(value.bytes)])
  );
}

function startup(t, store, rid = 'conversion') {
  const { host } = createMeshHost({
    registration: framework.createFrameworkRegistration({ locations: { storeInstance: store } })
  });
  const runtime = host.locationOwner.ensureRuntime('mesh');
  t.after(() => runtime.stop());
  return runtime.start(rid);
}

test('startup settles fresh v11 staging and prepared roots and cleans committed children', async (t) => {
  let storeNow = Date.now();
  const store = new framework.ZLinkInMemoryProviderLocationStore(() => new Date(storeNow));
  await seed(store, [
    [lease, { recordVersion: 1, ownerId: 'target-owner', leaseGeneration: '1' }, 1],
    [root('fresh'), aggregate('staging')],
    [root('prepared'), aggregate('prepared', 2)],
    [root('committed'), aggregate('committed')],
    [child, { inventory: true }],
    [
      capacity,
      {
        active: { actors: 1, spots: 0, spotTypes: {} },
        pending: { actors: 3, spots: 0, spotTypes: {} }
      }
    ]
  ]);
  storeNow += 2;
  const starting = await Promise.all([startup(t, store), startup(t, store, 'conversion-peer')]);
  assert.deepEqual(starting, [undefined, undefined]);
  const rows = await snapshot(store);
  assert.equal(rows[marker]?.toString(), 'single-store');
  assert.equal(rows[pending]?.toString(), '1');
  for (const key of [root('fresh'), root('prepared'), root('committed'), child, capacity]) {
    assert.equal(rows[key], undefined, key);
  }
});

test('startup leaves the entire Store unchanged when any v11 aggregate target lease is live', async (t) => {
  let storeNow = Date.now();
  const store = new framework.ZLinkInMemoryProviderLocationStore(() => new Date(storeNow));
  await seed(store, [
    [root('first'), aggregate('committed', 0, 'expired-owner')],
    [root('live'), aggregate('committed')],
    [lease, { recordVersion: 1, ownerId: 'target-owner', leaseGeneration: '1' }, 60_000]
  ]);
  const before = await snapshot(store);
  await assert.rejects(startup(t, store), {
    name: 'ZLinkConfigurationException',
    message: /live.*lease/i
  });
  // The host identifies the Store before it converts anything.
  const { 'store-id': storeId, ...unchanged } = await snapshot(store);
  assert.equal(storeId.length, 16);
  assert.deepEqual(unchanged, before);
  storeNow += 60_001;
  await startup(t, store, 'conversion-after-expiry');
  const rows = await snapshot(store);
  assert.equal(rows[marker]?.toString(), 'single-store');
  assert.equal(rows[root('first')], undefined);
  assert.equal(rows[root('live')], undefined);
});

function javaAggregate(uuid, state) {
  return Buffer.from(
    [
      Buffer.from([state]).toString('hex'),
      uuid.replaceAll('-', ''),
      '0000000000000001',
      '00046d657368',
      '000c373436313732363736353734',
      '0000000000000001',
      '00016f',
      '0000000000000001',
      '00000020',
      '00'.repeat(32),
      '00000001',
      '00000000',
      '00',
      '00000001',
      '00000020',
      '00'.repeat(32)
    ].join(''),
    'hex'
  );
}

for (const [state, phase] of ['staging', 'prepared', 'committed', 'aborted'].entries()) {
  test(`startup settles a v11 Java binary aggregate in ${phase} (state ${state})`, async (t) => {
    const store = new framework.ZLinkInMemoryProviderLocationStore();
    const uuid = '01020304-0506-0708-090a-0b0c0d0e0f10';
    const javaRoot = root(uuid);
    const javaChild = 'zlink:v11:aggregate-inventory:' + uuid + ':1:participant:0:payload';
    await seed(store, [
      [javaRoot, javaAggregate(uuid, state)],
      [javaChild, {}],
      [
        capacity,
        {
          active: { actors: 0, spots: 0, spotTypes: {} },
          pending: { actors: 2, spots: 0, spotTypes: {} }
        }
      ]
    ]);
    await startup(t, store);
    const rows = await snapshot(store);
    assert.equal(rows[marker]?.toString(), 'single-store');
    assert.equal(rows[javaRoot], undefined);
    assert.equal(rows[javaChild], undefined);
    assert.equal(rows[capacity], undefined);
    assert.equal(rows[pending]?.toString(), phase === 'prepared' ? '1' : '2');
  });
}

test('startup releases Java and C++ prepared capacity and removes .NET terminal children', async (t) => {
  const store = new framework.ZLinkInMemoryProviderLocationStore();
  const uuid = '01020304-0506-0708-090a-0b0c0d0e0f10';
  const compactId = uuid.replaceAll('-', '');
  const cppId = '0123456789abcdef0123456789abcdef';
  const javaRoot = root(uuid);
  const cppRoot = 'zlink:v11:aggregate:' + cppId;
  const dotnetRoot = root(compactId);
  const javaChild = 'zlink:v11:aggregate-inventory:' + uuid + ':1:participant:0:payload';
  const cppChild = 'zlink:v11:aggregate-inventory:' + cppId + ':0';
  const cppLock = 'zlink:v11:aggregate-lock:' + 'a'.repeat(64);
  const dotnetParticipant = dotnetRoot + ':participant:0:meta';
  const dotnetInventory = dotnetRoot + ':inventory:0:0';
  const targetOwner = { ownerId: 'o', leaseGeneration: '1' };
  await seed(store, [
    [javaRoot, javaAggregate(uuid, 1)],
    [javaChild, {}],
    [
      cppRoot,
      {
        status: 'prepared',
        aggregateId: cppId,
        aggregateGeneration: '18446744073709551615',
        targetMeshName: 'mesh',
        targetNodeRid: 'cpp',
        targetLifecycleGeneration: 1,
        targetOwner,
        capacityBundle: {
          actors: 0,
          spots: 1,
          spotType: { objectKind: 'userSpot', stableType: 'Table', count: 1 }
        }
      }
    ],
    [cppChild, {}],
    [cppLock, { aggregateId: cppId, aggregateGeneration: '18446744073709551615' }],
    [
      'zlink:v11:capacity:mesh:cpp',
      {
        actorsActive: 0,
        actorsPending: 0,
        spotsActive: 0,
        spotsPending: 1,
        spotTypes: { '2:Table': { active: 0, pending: 1 } }
      }
    ],
    [
      dotnetRoot,
      {
        status: 2,
        participantsNormalized: true,
        header: {
          aggregateId: uuid,
          aggregateGeneration: 1,
          targetDescriptor: { meshName: 'mesh', routingIdHex: '746172676574' },
          targetDescriptorLifecycleGeneration: 1,
          targetOwner,
          capacity: { actors: 0, spots: 0, spotType: null }
        }
      }
    ],
    [dotnetParticipant, {}],
    [dotnetInventory, {}],
    [
      capacity,
      {
        active: { actors: 0, spots: 0, spotTypes: {} },
        pending: { actors: 2, spots: 0, spotTypes: {} }
      }
    ]
  ]);
  await startup(t, store);
  const rows = await snapshot(store);
  assert.equal(rows[marker]?.toString(), 'single-store');
  assert.equal(rows[pending]?.toString(), '1');
  for (const key of [
    javaRoot,
    cppRoot,
    dotnetRoot,
    javaChild,
    cppChild,
    cppLock,
    dotnetParticipant,
    dotnetInventory
  ]) {
    assert.equal(rows[key], undefined, key);
  }
  assert.equal(
    rows[['zlink:v12:capacity', 'mesh', '637070', 'spots', 'pending'].join('\0')],
    undefined
  );
  assert.equal(
    rows[
      ['zlink:v12:capacity', 'mesh', '637070', 'spot-type', 'userSpot', 'Table', 'pending'].join(
        '\0'
      )
    ],
    undefined
  );
});

test('startup rolls back a partially published C++ aggregate before deleting its commit page', async (t) => {
  const store = new framework.ZLinkInMemoryProviderLocationStore();
  const id = '00112233445566778899aabbccddeeff';
  const cppRoot = 'zlink:v11:aggregate:' + id;
  const page = 'zlink:v11:aggregate-commit:' + id + ':0';
  const logical = encodeAuthorityKey('actor', 'rollback').value;
  const authority = 'authority\0actor\0rollback';
  const lock = 'zlink:v11:aggregate-lock:' + createHash('sha256').update(logical).digest('hex');
  const before = Buffer.from(JSON.stringify(actorAuthority('rollback')));
  const after = Buffer.from(JSON.stringify(actorAuthority('rollback', committedTarget)));
  await seed(store, [
    [
      cppRoot,
      {
        status: 'committing',
        aggregateId: id,
        aggregateGeneration: 1,
        commitPageCount: 1,
        targetMeshName: 'mesh',
        targetNodeRid: 'target',
        targetLifecycleGeneration: 1,
        targetOwner: { ownerId: 'expired', leaseGeneration: 1 },
        capacityBundle: { actors: 1, spots: 0, spotType: null }
      }
    ],
    [
      page,
      {
        version: 1,
        pageIndex: 0,
        entries: [
          { authorityKey: logical, before: before.toString('hex'), after: after.toString('hex') }
        ]
      }
    ],
    [
      lock,
      {
        aggregateId: id,
        aggregateGeneration: 1,
        authorityKey: logical,
        status: 'committing',
        pageIndex: 0,
        entryIndex: 0
      }
    ],
    [authority, after],
    [
      capacity,
      {
        actorsActive: 0,
        actorsPending: 2,
        spotsActive: 0,
        spotsPending: 0,
        spotTypes: {}
      }
    ]
  ]);
  await startup(t, store);
  const rows = await snapshot(store);
  assert.equal(rows[marker]?.toString(), 'single-store');
  assert.deepEqual(rows[authority], before);
  assert.equal(rows[pending]?.toString(), '1');
  for (const key of [cppRoot, page, lock]) assert.equal(rows[key], undefined, key);
});

test('startup publishes a .NET committed participant with the common authority marker', async (t) => {
  const store = new framework.ZLinkInMemoryProviderLocationStore();
  const uuid = '11020304-0506-0708-090a-0b0c0d0e0f10';
  const aggregateGeneration = '9007199254740993';
  const dotnetRoot = 'zlink:v11:aggregate:' + uuid.replaceAll('-', '') + ':' + aggregateGeneration;
  const authority = 'authority\0actor\0dotnet';
  const meta = dotnetRoot + ':participant:0:meta';
  const payload = dotnetRoot + ':participant:0:payload';
  const committed = actorAuthorityPayload('dotnet', {
    ...committedTarget,
    nodeLifecycleGeneration: 3n,
    owner: { ...committedTarget.owner, leaseGeneration: 2n }
  }, 'ready', 'Player');
  await seed(store, [
    [
      dotnetRoot,
      {
        status: 2,
        participantsNormalized: false,
        header: {
          aggregateId: uuid,
          aggregateGeneration,
          targetOwner: { ownerId: 'target-owner', leaseGeneration: 2 },
          targetDescriptor: { meshName: 'mesh', routingIdHex: '746172676574' },
          targetDescriptorLifecycleGeneration: 3,
          capacity: { actors: 1, spots: 0 }
        }
      }
    ],
    [
      meta,
      {
        index: 0,
        key: encodeAuthorityKey('actor', 'dotnet').value,
        ownerTransition: 2,
        authorityPayloadSha256: createHash('sha256').update(committed).digest('base64'),
        targetAuthorityOwnerGeneration: '9007199254740995'
      }
    ],
    [payload, committed],
    [
      authority,
      {
        ...actorAuthority('dotnet'),
        visibleStoreVersion: 'source-version',
        aggregate: {
          aggregateId: uuid,
          aggregateGeneration,
          index: 0,
          expectedStoreVersion: 'source-version',
          ownerTransition: 'newOwner',
          targetAuthorityOwnerGeneration: '9007199254740995',
          authorityPayloadSha256: createHash('sha256').update(committed).digest('hex'),
          membershipMutationSha256: createHash('sha256').update('[]').digest('hex')
        }
      }
    ]
  ]);
  const writes = t.mock.method(store, 'write');
  await startup(t, store);
  const published = writes.mock.calls
    .map((call) => call.arguments[0])
    .filter(({ mutations }) => mutations.some(({ key }) => key.value === authority));
  assert.equal(published.length, 1);
  assert.ok(
    published[0].conditions.some(({ kind, key }) => kind === 'value' && key.value === 'store-id'),
    'the publication holds the Store ID'
  );
  const rows = await snapshot(store);
  const stored = JSON.parse(rows[authority].toString());
  assert.equal(rows[marker]?.toString(), 'single-store');
  assert.deepEqual(Buffer.from(stored.payload, 'base64'), committed);
  assert.equal(stored.ownerId, 'target-owner');
  assert.equal(stored.authorityOwnerGeneration, '9007199254740995');
  assert.equal(stored.allocation.descriptor.routingIdHex, '746172676574');
  assert.equal(stored.aggregateFence, undefined);
  assert.equal(stored.aggregate, undefined);
  for (const key of [dotnetRoot, meta, payload]) assert.equal(rows[key], undefined, key);
});

test('an obsolete .NET authority marker reports DataLost and retains the row', async () => {
  const store = new framework.ZLinkInMemoryProviderLocationStore();
  const repository = new framework.ZLinkLocationStoreRepository(store);
  const authority = 'authority\0actor\0dotnet';
  await seed(store, [[authority, {
    ...actorAuthority('dotnet'),
    aggregateFence: { aggregateId: '11020304-0506-0708-090a-0b0c0d0e0f10', aggregateGeneration: '1' },
    aggregateParticipantIndex: 0
  }]]);
  const before = await snapshot(store);
  const original = await store.read({ value: authority });
  await assert.rejects(repository.readAuthority(encodeAuthorityKey('actor', 'dotnet')), {
    kind: framework.ZLinkFrameworkErrorKind.DataLost,
    message: /dotnet.*unreadable/
  });
  const {
    ['authority-isolation\0actor\0dotnet']: isolation,
    ['authority-isolation-revision']: revision,
    ...preserved
  } = await snapshot(store);
  assert.deepEqual(preserved, before);
  assert.deepEqual((await store.read({ value: authority })).value.version, original.value.version);
  const marker = JSON.parse(isolation);
  assert.equal(marker.brokenRawVersion, original.value.version.value);
  assert.equal(marker.kind, 'actor');
  assert.equal(marker.id, 'dotnet');
  assert.deepEqual(JSON.parse(revision), { recordVersion: 1, revision: '1' });
});

test('startup settles other participants and preserves a corrupt committed participant', async (t) => {
  const store = new framework.ZLinkInMemoryProviderLocationStore();
  const repository = new framework.ZLinkLocationStoreRepository(store);
  const aggregateId = '31020304-0506-0708-090a-0b0c0d0e0f10';
  const dotnetRoot = root(aggregateId.replaceAll('-', ''));
  const settledRoot = root('settled');
  const damagedId = 'a-damaged';
  const intactId = 'z-intact';
  const damagedKey = 'authority\0actor\0' + damagedId;
  const damagedPayloadKey = dotnetRoot + ':participant:0:payload';
  const participants = [damagedId, intactId].flatMap((id, index) => {
    const payload = actorAuthorityPayload(id, committedTarget, 'ready', 'Player');
    const stored = Buffer.from(payload);
    if (id === damagedId) stored[stored.length - 1] ^= 1;
    return [
      [
        'authority\0actor\0' + id,
        {
          ...actorAuthority(id),
          visibleStoreVersion: 'source-version',
          aggregate: {
            aggregateId,
            aggregateGeneration: '1',
            index,
            expectedStoreVersion: 'source-version',
            ownerTransition: 'newOwner',
            targetAuthorityOwnerGeneration: '5',
            authorityPayloadSha256: createHash('sha256').update(payload).digest('hex'),
            membershipMutationSha256: createHash('sha256').update('[]').digest('hex')
          }
        }
      ],
      [dotnetRoot + ':participant:' + index + ':payload', stored]
    ];
  });
  await seed(store, [
    [
      dotnetRoot,
      {
        status: 2,
        participantsNormalized: false,
        header: {
          aggregateId,
          aggregateGeneration: 1,
          targetOwner: { ownerId: 'target-owner', leaseGeneration: 1 },
          targetDescriptor: { meshName: 'mesh', routingIdHex: '746172676574' },
          targetDescriptorLifecycleGeneration: 1,
          capacity: { actors: 2, spots: 0 }
        }
      }
    ],
    [settledRoot, aggregate('committed')],
    ...participants
  ]);
  const before = await snapshot(store);
  const damagedAuthority = encodeAuthorityKey('actor', damagedId);
  const intactAuthority = encodeAuthorityKey('actor', intactId);

  await startup(t, store);
  const failure = {
    kind: framework.ZLinkFrameworkErrorKind.DataLost,
    message: /a-damaged.*unreadable/
  };
  await assert.rejects(repository.readAuthority(damagedAuthority), failure);
  await assert.rejects(
    repository.compareExchangeAuthority(damagedAuthority, { value: 'source-version' }, {
      kind: 'delete'
    }),
    failure
  );
  const page = await repository.listAuthorities('zla1:a:', undefined, 10);
  assert.equal(page.kind, 'page');
  assert.deepEqual(page.items.map(({ key }) => key), [intactAuthority]);
  assert.equal(page.items[0].snapshot.ownerId, 'target-owner');
  assert.equal(page.items[0].snapshot.authorityOwnerGeneration, 5n);
  const after = await snapshot(store);
  assert.equal(after[marker]?.toString(), 'single-store');
  assert.equal(after[settledRoot], undefined);
  for (const key of [dotnetRoot, damagedKey, damagedPayloadKey]) {
    assert.deepEqual(after[key], before[key], key);
  }
});

test('startup preserves a legacy aggregate when a participant row is unreadable', async (t) => {
  const store = new framework.ZLinkInMemoryProviderLocationStore();
  const aggregateId = '41020304-0506-0708-090a-0b0c0d0e0f10';
  const aggregateKey = root(aggregateId);
  const damaged = 'authority\0actor\0a-damaged';
  const healthy = 'authority\0actor\0b-healthy';
  const participant = {
    aggregateId,
    aggregateGeneration: '1',
    index: 0,
    expectedStoreVersion: 'source-version',
    ownerTransition: 'newOwner',
    targetAuthorityOwnerGeneration: '5',
    authorityPayloadSha256: 'ab'.repeat(32),
    membershipMutationSha256: 'cd'.repeat(32)
  };
  await seed(store, [
    [aggregateKey, aggregate('staging')],
    [damaged, { ...actorAuthority('a-damaged'), aggregate: participant, payload: '!' }],
    [healthy, {
      ...actorAuthority('b-healthy'),
      visibleStoreVersion: 'source-version',
      aggregate: { ...participant, index: 1 }
    }]
  ]);
  const before = await snapshot(store);

  await startup(t, store);

  const after = await snapshot(store);
  assert.deepEqual(after[damaged], before[damaged]);
  assert.equal(JSON.parse(after[healthy]).aggregate, undefined);
  assert.deepEqual(after[aggregateKey], before[aggregateKey]);
});

for (const layout of ['legacy Node', 'common']) {
  test(`startup publishes a committed ${layout} participant stored in the common inventory`, async (t) => {
    const store = new framework.ZLinkInMemoryProviderLocationStore();
    const repository = new framework.ZLinkLocationStoreRepository(store);
    const uuid = '21020304-0506-0708-090a-0b0c0d0e0f10';
    const authority = 'authority\0actor\0node';
    const authorityPayload = actorAuthorityPayload('node', committedTarget, 'ready', 'Player');
    const membershipMutation = Buffer.from('[]');
    const participant = {
      authorityKey: encodeAuthorityKey('actor', 'node'),
      expectedStoreVersion: { value: 'source-version' },
      ownerTransition: 'newOwner',
      authorityPayload,
      membershipMutation
    };
    assert.equal((await repository.claimOwnerLease('inventory-writer', 30_000)).kind, 'claimed');
    const inventoryDigestSha256 = await repository.storeAggregateInventory({
      aggregateId: { value: uuid },
      aggregateGeneration: 1n,
      participants: [participant]
    });
    const progress =
      layout === 'common'
        ? {
            aggregateGeneration: '1',
            aggregateId: uuid,
            capacity: { actors: 0, spotType: null, spots: 0 },
            inventoryDigestSha256,
            participantCount: 1,
            state: 'committed',
            targetDescriptor: { meshName: 'mesh', routingIdHex: '746172676574' },
            targetDescriptorLifecycleGeneration: '1',
            targetOwner: { ownerId: 'target-owner', ownerLeaseGeneration: '1' }
          }
        : { ...aggregate('committed'), inventoryDigestSha256 };
    await seed(store, [
      [root(uuid), progress],
      [
        authority,
        {
          ...actorAuthority('node'),
          visibleStoreVersion: participant.expectedStoreVersion.value,
          aggregate: {
            aggregateId: uuid,
            aggregateGeneration: '1',
            index: 0,
            expectedStoreVersion: participant.expectedStoreVersion.value,
            ownerTransition: 'newOwner',
            targetAuthorityOwnerGeneration: '5',
            authorityPayloadSha256: createHash('sha256').update(authorityPayload).digest('hex'),
            membershipMutationSha256: createHash('sha256').update(membershipMutation).digest('hex')
          }
        }
      ]
    ]);

    await startup(t, store);
    const rows = await snapshot(store);
    const stored = JSON.parse(rows[authority].toString());
    assert.equal(rows[marker]?.toString(), 'single-store');
    assert.deepEqual(Buffer.from(stored.payload, 'base64'), authorityPayload);
    assert.equal(stored.ownerId, 'target-owner');
    assert.equal(stored.objectGeneration, '3');
    assert.equal(stored.authorityOwnerGeneration, '5');
    assert.equal(stored.aggregate, undefined);
    assert.equal(rows[root(uuid)], undefined);
    assert.equal(rows[`zlink:v11:aggregate-inventory:${uuid}:1:root`], undefined);
  });
}
