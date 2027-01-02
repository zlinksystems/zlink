const assert = require('node:assert/strict');
const test = require('node:test');
const { randomBytes } = require('node:crypto');
const framework = require('../../packages/framework/dist/internal');
const { createMeshHost } = require('./fixtures/mesh-host');
const { ownerLeaseClaimMutation } = require('./helpers/owner-lease-claim-mutation');
const {
  concurrentStartupConversion: fixture,
  storeFormatCases
} = require('../../../../runtime/conformance/location-contention-v1.json');

const STORE_ID = 'store-id';
const FORMAT = storeFormatCases.key;
const SINGLE_STORE = storeFormatCases.value;
const FLOOR = 'zlink:v12:generation-floor';
const key = (value) => ({ value });

async function put(store, value, content) {
  const result = await store.write({
    conditions: [],
    mutations: [{ kind: 'put', key: key(value), bytes: Buffer.isBuffer(content) ? content : Buffer.from(content) }]
  });
  assert.equal(result.kind, 'applied');
}

async function del(store, value) {
  const result = await store.write({
    conditions: [],
    mutations: [{ kind: 'delete', key: key(value) }]
  });
  assert.equal(result.kind, 'applied');
}

async function read(store, value) {
  const result = await store.read(key(value));
  return result.kind === 'found' ? Buffer.from(result.value.bytes).toString() : undefined;
}

async function storedRows(store) {
  const rows = {};
  let cursor;
  do {
    const page = await store.scan({ prefix: '', cursor, limit: 1000 });
    for (const { key, value } of page.value.items) {
      rows[key.value] = Buffer.from(value.bytes).toString();
    }
    cursor = page.value.nextCursor;
  } while (cursor !== undefined);
  return rows;
}

function createRuntime(provider, mesh = fixture.mesh) {
  const { host } = createMeshHost({
    registration: framework.createFrameworkRegistration({ locations: { storeInstance: provider } })
  });
  return host.locationOwner.ensureRuntime(mesh);
}

function intercept(store, write, scan = store.scan.bind(store)) {
  return { read: store.read.bind(store), write, scan };
}

const putsFormat = (request) => request.mutations.some(({ key }) => key.value === FORMAT);
const formatError = (format) => ({
  name: 'ZLinkConfigurationException',
  message:
    format === 'converted'
      ? storeFormatCases.earlierVersionError
      : 'The Location Store format is unrecognized.'
});

for (const [name, { rows, writtenBeforeMarker, expected }] of Object.entries(
  storeFormatCases.cases
)) {
  test(`shared store format fixture: ${name}`, async () => {
    const store = framework.createEmptyInMemoryLocationStoreForTesting();
    for (const { key, value } of rows) await put(store, key, value);
    const seeded = await storedRows(store);
    const writes = [];
    let rowsAtEarlierWrite;
    const provider = intercept(store, async (request, signal) => {
      if (writtenBeforeMarker && !rowsAtEarlierWrite && putsFormat(request)) {
        await put(store, writtenBeforeMarker.key, writtenBeforeMarker.value);
        rowsAtEarlierWrite = await storedRows(store);
      }
      const result = await store.write(request, signal);
      writes.push({ request, result });
      return result;
    });
    const runtime = createRuntime(provider);
    try {
      const starting = runtime.start('store-format');
      if (expected.startup === 'started') {
        await starting;
        assert.equal(runtime.ownerLeaseUsable, true);
        assert.equal(writes.filter(({ request }) => ownerLeaseClaimMutation(request)).length, 1);
        const stored = await storedRows(store);
        assert.equal(stored[FORMAT], expected.format);
        assert.ok(stored[STORE_ID] !== undefined);
        if (name === 'emptyStore') assert.equal(stored[FLOOR], undefined);
        for (const { key, value } of rows) assert.equal(stored[key], value, key);
        const formatWrites = writes.filter(({ request }) => putsFormat(request));
        assert.equal(formatWrites.length, rows.some(({ key }) => key === FORMAT) ? 0 : 1);
        return;
      }

      assert.equal(expected.startup, 'configurationError');
      await assert.rejects(starting, formatError(expected.format));
      await runtime.stop();
      assert.equal(runtime.ownerLeaseUsable, false);
      const stored = await storedRows(store);
      assert.equal(stored[FORMAT], expected.format);
      if (writtenBeforeMarker === undefined) {
        assert.deepEqual(writes, []);
        assert.deepEqual(stored, seeded);
        return;
      }
      const last = writes.at(-1);
      assert.equal(putsFormat(last.request), true);
      assert.equal(last.result.kind, 'conflict');
      assert.equal(writes.filter(({ request }) => putsFormat(request)).length, 1);
      assert.equal(
        writes.some(({ request }) => ownerLeaseClaimMutation(request)),
        false
      );
      assert.deepEqual(stored, rowsAtEarlierWrite);
    } finally {
      await runtime.stop();
    }
  });
}

for (const marker of ['', 'v11', 'SINGLE-STORE', 'converted ']) {
  test(`unrecognized format marker ${JSON.stringify(marker)} stops before any write`, async () => {
    const store = framework.createEmptyInMemoryLocationStoreForTesting();
    await put(store, FORMAT, marker);
    const writes = [];
    const provider = intercept(store, (request, signal) => {
      writes.push(request);
      return store.write(request, signal);
    });
    const runtime = createRuntime(provider);
    try {
      await assert.rejects(runtime.start('store-format-unrecognized'), formatError(marker));
      await runtime.stop();
      assert.equal(runtime.ownerLeaseUsable, false);
      assert.deepEqual(writes, []);
      assert.equal(await read(store, FORMAT), marker);
      assert.equal(await read(store, STORE_ID), undefined);
      assert.equal(await read(store, FLOOR), undefined);
    } finally {
      await runtime.stop();
    }
  });
}

test('startup accepts single-store without generation-floor', async () => {
  const store = framework.createEmptyInMemoryLocationStoreForTesting();
  await put(store, FORMAT, SINGLE_STORE);
  const runtime = createRuntime(store);
  try {
    await runtime.start('store-format-no-floor');
    assert.equal(runtime.ownerLeaseUsable, true);
    assert.equal(await read(store, FORMAT), SINGLE_STORE);
    assert.equal(await read(store, FLOOR), undefined);
  } finally {
    await runtime.stop();
  }
});

test('empty store initializes only store-id and format without scanning or writing generation-floor', async () => {
  const store = framework.createEmptyInMemoryLocationStoreForTesting();
  let scans = 0;
  const formatWrites = [];
  const provider = {
    read: store.read.bind(store),
    write(request, signal) {
      if (putsFormat(request)) formatWrites.push(request);
      return store.write(request, signal);
    },
    scan(request, signal) {
      scans++;
      return store.scan(request, signal);
    }
  };
  const repository = new framework.ZLinkLocationStoreRepository(provider);
  assert.equal(await repository.ensureStoreFormat(), 'ready');
  assert.equal(await read(store, FORMAT), SINGLE_STORE);
  assert.equal(await read(store, FLOOR), undefined);
  assert.equal(scans, 0);
  assert.equal(formatWrites.length, 1);
  assert.deepEqual(
    formatWrites[0].conditions.map((c) => c.key.value),
    [FORMAT, STORE_ID]
  );
  assert.equal(formatWrites[0].conditions[0].kind, 'missing');
  assert.equal(formatWrites[0].conditions[1].kind, 'value');
});

test(
  'startup stays Preparing on an unapplied format write failure and initializes before a later claim',
  { timeout: 3000 },
  async (t) => {
    const store = framework.createEmptyInMemoryLocationStoreForTesting();
    let available = false;
    let writes = 0;
    const provider = intercept(store, async (request, signal) => {
      writes++;
      if (!available) throw new Error('injected unavailable format write');
      if (ownerLeaseClaimMutation(request)) assert.equal(await read(store, FORMAT), SINGLE_STORE);
      return store.write(request, signal);
    });
    const runtime = createRuntime(provider);
    t.after(() => runtime.stop());
    await runtime.start('format-outage', t.signal);
    assert.equal(runtime.ownerLeaseUsable, false);
    assert.equal(writes, 1);
    assert.equal(await read(store, FLOOR), undefined);
    assert.equal(await read(store, FORMAT), undefined);

    available = true;
    assert.equal(await runtime.renewOwnerLeaseOnce(t.signal), true);
    assert.equal(await read(store, FORMAT), SINGLE_STORE);
    assert.equal(await read(store, FLOOR), undefined);
  }
);

for (const stored of ['single-store', 'converted']) {
  test(`lost format write response is decided by stored value ${stored}`, async () => {
    const store = framework.createEmptyInMemoryLocationStoreForTesting();
    let lost = false;
    const provider = intercept(store, async (request, signal) => {
      if (putsFormat(request) && !lost) {
        lost = true;
        if (stored === 'converted') await put(store, FORMAT, stored);
        else await store.write(request, signal);
        throw new Error('injected lost write response');
      }
      return store.write(request, signal);
    });
    const runtime = createRuntime(provider);
    try {
      const starting = runtime.start('store-format-lost-reply');
      if (stored === 'converted') {
        await assert.rejects(starting, formatError(stored));
        await runtime.stop();
        assert.equal(runtime.ownerLeaseUsable, false);
      } else {
        await starting;
        assert.equal(runtime.ownerLeaseUsable, true);
      }
      assert.equal(await read(store, FORMAT), stored);
      assert.equal(await read(store, FLOOR), undefined);
    } finally {
      await runtime.stop();
    }
  });
}

for (const convertedMarkerInNewStore of [false, true]) {
  test(`lost format write in a replaced store reports storeChanged (converted=${convertedMarkerInNewStore})`, async () => {
    const store = framework.createEmptyInMemoryLocationStoreForTesting();
    await put(store, STORE_ID, randomBytes(16));
    let formatWrites = 0;
    const provider = intercept(store, async (request, signal) => {
      if (putsFormat(request)) {
        formatWrites++;
        await del(store, STORE_ID);
        await put(store, STORE_ID, randomBytes(16));
        if (convertedMarkerInNewStore) await put(store, FORMAT, 'converted');
        throw new Error('lost format reply');
      }
      return store.write(request, signal);
    });
    const repository = new framework.ZLinkLocationStoreRepository(provider);
    assert.equal(await repository.ensureStoreFormat(), 'storeChanged');
    assert.equal(formatWrites, 1);
    assert.equal(await read(store, FORMAT), convertedMarkerInNewStore ? 'converted' : undefined);
  });
}

for (const lost of [false, true]) {
  test(`unwritten format key is written again (lost=${lost})`, async () => {
    const store = framework.createEmptyInMemoryLocationStoreForTesting();
    let formatWrites = 0;
    const provider = intercept(store, async (request, signal) => {
      if (putsFormat(request) && ++formatWrites === 1) {
        if (lost) throw new Error('no response');
        return { kind: 'conflict', storeNow: new Date() };
      }
      return store.write(request, signal);
    });
    const runtime = createRuntime(provider);
    try {
      await runtime.start('store-format-retry');
      assert.equal(runtime.ownerLeaseUsable, true);
      assert.equal(formatWrites, 2);
      assert.equal(await read(store, FORMAT), SINGLE_STORE);
      assert.equal(await read(store, FLOOR), undefined);
    } finally {
      await runtime.stop();
    }
  });
}

test('repeated format write failure ends with the second failure', async () => {
  const store = framework.createEmptyInMemoryLocationStoreForTesting();
  await put(store, STORE_ID, randomBytes(16));
  let attempts = 0;
  const provider = intercept(store, async () => {
    attempts++;
    throw new Error(`write refused ${attempts}`);
  });
  const repository = new framework.ZLinkLocationStoreRepository(provider);
  await assert.rejects(repository.ensureStoreFormat(), (error) => {
    assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.Unavailable);
    assert.match(error.cause?.message ?? '', /write refused 2/);
    return true;
  });
  assert.equal(attempts, 2);
  assert.equal(await read(store, FORMAT), undefined);
});

test('second format write failure ends the check also after a conflict', async () => {
  const store = framework.createEmptyInMemoryLocationStoreForTesting();
  await put(store, STORE_ID, randomBytes(16));
  let attempts = 0;
  const provider = intercept(store, async () => {
    attempts++;
    if (attempts === 2) return { kind: 'conflict', storeNow: new Date() };
    throw new Error(`write refused ${attempts}`);
  });
  const repository = new framework.ZLinkLocationStoreRepository(provider);
  await assert.rejects(repository.ensureStoreFormat(), (error) => {
    assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.Unavailable);
    assert.match(error.cause?.message ?? '', /write refused 3/);
    return true;
  });
  assert.equal(attempts, 3);
  assert.equal(await read(store, FORMAT), undefined);
});

test('cancellation after conflict stops before redecision', async () => {
  const store = framework.createEmptyInMemoryLocationStoreForTesting();
  await put(store, STORE_ID, randomBytes(16));
  const controller = new AbortController();
  let reads = 0;
  let readsAtCancel = 0;
  let writes = 0;
  const provider = {
    read(key, signal) {
      reads++;
      return store.read(key, signal);
    },
    async write() {
      writes++;
      readsAtCancel = reads;
      controller.abort(new Error('cancelled after conflict'));
      return { kind: 'conflict', storeNow: new Date() };
    },
    scan: store.scan.bind(store)
  };
  const repository = new framework.ZLinkLocationStoreRepository(provider);
  await assert.rejects(repository.ensureStoreFormat(controller.signal), /cancelled after conflict/);
  assert.equal(writes, 1);
  assert.equal(reads, readsAtCancel);
});

test('cancellation during redecision read stops before next operation', async () => {
  const store = framework.createEmptyInMemoryLocationStoreForTesting();
  await put(store, STORE_ID, randomBytes(16));
  const controller = new AbortController();
  let writeFailed = false;
  let reads = 0;
  let readsAtCancel = 0;
  let writes = 0;
  const provider = {
    async read(readKey, signal) {
      reads++;
      const result = await store.read(readKey, signal);
      if (writeFailed && readKey.value === FORMAT && !controller.signal.aborted) {
        readsAtCancel = reads;
        controller.abort(new Error('cancelled during redecision'));
      }
      return result;
    },
    async write() {
      writes++;
      writeFailed = true;
      throw new Error('write refused');
    },
    scan: store.scan.bind(store)
  };
  const repository = new framework.ZLinkLocationStoreRepository(provider);
  await assert.rejects(
    repository.ensureStoreFormat(controller.signal),
    /cancelled during redecision/
  );
  assert.equal(writes, 1);
  assert.equal(reads, readsAtCancel);
});

test('a claim retried after startup rejects an earlier marker and writes nothing', async () => {
  const store = framework.createEmptyInMemoryLocationStoreForTesting();
  const [marker] = storeFormatCases.cases.earlierVersion.rows;
  await put(store, marker.key, marker.value);
  const seeded = await storedRows(store);
  let available = false;
  const writes = [];
  const provider = {
    async read(key, signal) {
      if (!available) throw new Error('injected unavailable read');
      return store.read(key, signal);
    },
    write(request, signal) {
      writes.push(request);
      return store.write(request, signal);
    },
    scan: store.scan.bind(store)
  };
  const runtime = createRuntime(provider);
  try {
    await runtime.start('store-format-later-claim');
    assert.equal(runtime.ownerLeaseUsable, false);

    available = true;
    await assert.rejects(runtime.renewOwnerLeaseOnce(), formatError(marker.value));
    assert.equal(runtime.ownerLeaseUsable, false);
    await runtime.stop();
    assert.deepEqual(writes, []);
    assert.deepEqual(await storedRows(store), seeded);
  } finally {
    await runtime.stop();
  }
});

for (const name of ['earlierVersion', 'unknownFormat']) {
  test(`host startup rejects a populated Store with the ${name} marker and writes nothing`, async () => {
    const store = framework.createEmptyInMemoryLocationStoreForTesting();
    const [marker] = storeFormatCases.cases[name].rows;
    await put(store, FLOOR, '17');
    await put(store, 'zlink:v11:capacity:mesh:left', '{}');
    await put(store, 'zlink:v11:aggregate:left:1', '{"state":"staging"}');
    await put(store, marker.key, marker.value);
    const seeded = await storedRows(store);
    const writes = [];
    const provider = intercept(store, (request, signal) => {
      writes.push(request);
      return store.write(request, signal);
    });
    const registration = framework.createFrameworkRegistration({
      locations: { storeInstance: provider }
    });
    const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
    let started = false;
    try {
      await assert.rejects(
        host.start().then(() => {
          started = true;
        }),
        formatError(marker.value)
      );
      assert.deepEqual(writes, []);
      assert.deepEqual(await storedRows(store), seeded);
    } finally {
      if (started) await host.shutdown();
    }
  });
}

test('lease renewals after a completed format check do not read the format marker again', async () => {
  const store = framework.createEmptyInMemoryLocationStoreForTesting();
  let markerReads = 0;
  const counted = {
    read(key, signal) {
      if (key.value === FORMAT) markerReads++;
      return store.read(key, signal);
    },
    write: store.write.bind(store),
    scan: store.scan.bind(store)
  };
  const repository = new framework.ZLinkLocationStoreRepository(counted);
  await repository.ensureStoreFormat();
  assert.equal(await read(store, FORMAT), SINGLE_STORE);
  const afterCheck = markerReads;
  await repository.ensureStoreFormat();
  await repository.ensureStoreFormat();
  assert.equal(markerReads, afterCheck);
});
