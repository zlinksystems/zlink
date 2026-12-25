const assert = require('node:assert/strict');
const { inspectRuntime } = require('../../../packages/framework/dist/runtime/internal-observation');
const { createServer, connect } = require('node:net');
const { setTimeout: delay } = require('node:timers/promises');
const test = require('node:test');
const inventory = require('../../../../../runtime/conformance/location-store-provider-v1.json');
const {
  ZLinkLocationStoreRepository,
  ZLINK_PROVIDER_MAX_ENCODED_PAGE_BYTES,
  ZLINK_PROVIDER_MAX_KEY_BYTES,
  ZLINK_PROVIDER_MAX_PAGE_SIZE,
  ZLINK_PROVIDER_MAX_SCAN_CURSOR_BYTES,
  ZLINK_PROVIDER_MAX_VALUE_BYTES,
  ZLINK_PROVIDER_MAX_WRITE_BYTES,
  ZLINK_PROVIDER_MAX_WRITE_KEYS,
  ZLINK_RELOCATION_MAX_ENCODED_BLOB_BYTES
} = require('../../../packages/framework/dist/internal');

const {
  isIndeterminateLocationStoreFailure: isStoreFailure
} = require('../../../packages/framework/dist/runtime/locations/location-store-failure');

const { ZLinkFrameworkErrorKind } = require('../../../packages/framework/dist');
const {
  encodeAuthorityKey
} = require('../../../packages/framework/dist/runtime/locations/authority-key-codec');

const key = (value) => ({ value });
const put = (name, bytes = 'value', retentionMs) => ({
  kind: 'put',
  key: key(name),
  bytes: Buffer.from(bytes),
  retentionMs
});
const remove = (name) => ({ kind: 'delete', key: key(name) });
const read = (store, name) => store.read(key(name));
const write = (store, mutations, conditions = [], signal) =>
  store.write({ mutations, conditions }, signal);
const version = (name, expected) => ({ kind: 'version', key: key(name), expected });
const scan = (store, limit, cursor, prefix = '') => store.scan({ prefix, limit, cursor });
const failure = (error) => error instanceof Error && isStoreFailure(error);
const expiryRetentionMs = 1000;
const liveRetentionMs = 10000;
const fixtureIds = (prefix) =>
  inventory.cases.map(({ id }) => id).filter((id) => id.startsWith(prefix)).sort();

const expiresFrom = (result, retention) => result.storeNow.getTime() + retention;

async function scanToEnd(store, limit, prefix = '', first) {
  const pages = [];
  let page = first ?? (await scan(store, limit, undefined, prefix));
  for (;;) {
    assert.equal(page.kind, 'page');
    pages.push(page.value);
    if (page.value.nextCursor === undefined) return pages;
    page = await scan(store, limit, page.value.nextCursor, prefix);
  }
}

const scanKeys = (pages) => pages.flatMap((page) => page.items.map(({ key }) => key.value));

function maximumBatch(prefix = 'bulk/') {
  const batch = Array.from({ length: ZLINK_PROVIDER_MAX_WRITE_KEYS }, (_, i) =>
    put(prefix + String(i).padStart(4, '0'))
  );
  const bytes =
    ZLINK_PROVIDER_MAX_WRITE_BYTES -
    batch.reduce((sum, item) => sum + Buffer.byteLength(item.key.value), 0);
  const size = Math.floor(bytes / batch.length);
  return batch.map((item, index) => ({
    ...item,
    bytes: Buffer.alloc(size + (index < bytes % batch.length ? 1 : 0), index % 256)
  }));
}

async function waitFor(observe) {
  const deadline = performance.now() + 3000;
  do {
    if (await observe()) return;
    await delay(5);
  } while (performance.now() < deadline);
  assert.fail('Expected Store observation did not arrive');
}

async function responseProxy(t, endpoint, responseMarker) {
  const target = new URL(endpoint);
  const { hostname, port } = target;
  const sockets = new Set();
  let openedConnections = 0;
  let heldSocket;
  let holdNext = false;
  let marker;
  const responses = [];
  const server = createServer((downstream) => {
    openedConnections++;
    const upstream = connect(Number(port), hostname);
    for (const socket of [downstream, upstream]) {
      sockets.add(socket);
      socket.on('close', () => sockets.delete(socket));
    }
    downstream.on('error', () => upstream.destroy());
    upstream.on('error', () => downstream.destroy());
    downstream.on('close', () => upstream.destroy());
    upstream.on('close', () => downstream.destroy());
    let tail = Buffer.alloc(0);
    downstream.on('data', (bytes) => {
      if (marker && heldSocket === undefined) {
        const data = tail.length === 0 ? bytes : Buffer.concat([tail, bytes]);
        if (data.includes(marker)) heldSocket = upstream;
        else tail = data.subarray(Math.max(0, data.length - (marker.length - 1)));
      }
      if (!upstream.destroyed) upstream.write(bytes);
    });
    upstream.on('data', (bytes) => {
      if (holdNext) {
        heldSocket = upstream;
        holdNext = false;
      }
      if (heldSocket === upstream)
        responses.push(() => {
          if (!downstream.destroyed) downstream.write(bytes);
        });
      else if (!downstream.destroyed) downstream.write(bytes);
    });
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  t.after(async () => {
    for (const socket of sockets) socket.destroy();
    await new Promise((resolve) => server.close(resolve));
  });
  target.port = String(server.address().port);
  return {
    endpoint: target.href,
    holdAfter: (payload) => {
      marker = responseMarker(payload);
    },
    holdNextResponse: () => {
      holdNext = true;
    },
    responseHeld: () => responses.length > 0,
    connectionsClosed: () => sockets.size === 0,
    openedConnections: () => openedConnections,
    release: () => {
      heldSocket = undefined;
      holdNext = false;
      marker = undefined;
      for (const resume of responses.splice(0)) resume();
    }
  };
}

function locationContract(name, fixture, { supportsResponseLoss = true } = {}) {
  const registered = [];
  function check(id, body) {
    if (id.startsWith('spi.')) registered.push(id);
    test(`${name} ${id}`, async (t) => {
      const f = await fixture(t);
      if (f) await body(f, t);
    });
  }

  check(
    'authority isolation keeps the provider raw version through acknowledgment and deletion',
    async ({ location, atStoreTime }) => {
      let store = location;
      let monotonicMs = 0;
      const repository = new ZLinkLocationStoreRepository(
        {
          read: (...request) => store.read(...request),
          write: (...request) => store.write(...request),
          scan: (...request) => store.scan(...request)
        },
        undefined,
        undefined,
        () => monotonicMs
      );
      const authority = 'authority\0actor\0damaged';
      const isolated = 'authority-isolation\0actor\0damaged';
      const id = encodeAuthorityKey('actor', 'damaged');
      const original = await write(location, [put(authority, '{')]);
      assert.equal(original.kind, 'applied');
      const readDamaged = () =>
        assert.rejects(repository.readAuthority(id), {
          kind: ZLinkFrameworkErrorKind.DataLost
        });
      await readDamaged();
      const observation = await read(location, isolated);
      assert.equal(observation.kind, 'found');
      const marker = JSON.parse(Buffer.from(observation.value.bytes));
      assert.equal(marker.brokenRawVersion, original.putVersions[0].version.value);
      await readDamaged();
      assert.deepEqual((await read(location, isolated)).value.version, observation.value.version);
      let closed;
      const host = {
        releaseWaitMs: liveRetentionMs / 2 + expiryRetentionMs,
        close(keys) {
          closed = keys;
          return new Set();
        }
      };
      const owner = await repository.claimOwnerLease('new', liveRetentionMs, undefined, host);
      assert.equal(owner.kind, 'claimed');
      assert.deepEqual([...closed], [id.value]);
      const ackKey = [
        'authority-isolation-ack',
        'actor',
        'damaged',
        marker.isolationGeneration,
        owner.token.ownerId,
        owner.token.leaseGeneration
      ].join('\0');
      const ack = await read(location, ackKey);
      assert.equal(ack.kind, 'found');
      assert.equal(
        JSON.parse(Buffer.from(ack.value.bytes)).brokenRawVersion,
        marker.brokenRawVersion
      );
      assert.deepEqual(
        (await read(location, authority)).value.version,
        original.putVersions[0].version
      );
      assert.ok(Number.isSafeInteger(marker.isolatedAtStoreMs));
      const firstScanMs = marker.isolatedAtStoreMs + liveRetentionMs / 2;
      // The wait starts at the first scan and needs the Store time and the clock of this process.
      for (const [storeMs, processMs, released] of [
        [0, 0, false],
        [host.releaseWaitMs - 1, host.releaseWaitMs, false],
        [host.releaseWaitMs, host.releaseWaitMs - 1, false],
        [host.releaseWaitMs, host.releaseWaitMs, true]
      ]) {
        await atStoreTime(firstScanMs + storeMs, async (current) => {
          store = current.location;
          monotonicMs = processMs;
          const renewed = await repository.renewOwnerLease(
            owner.token,
            liveRetentionMs,
            undefined,
            host
          );
          assert.equal(renewed.kind, 'renewed');
          await repository[inspectRuntime]().isolationRelease;
          assert.deepEqual([...closed], released ? [] : [id.value]);
          for (const key of [authority, isolated, ackKey]) {
            assert.equal((await read(store, key)).kind, released ? 'missing' : 'found');
          }
        });
        store = location;
      }
    }
  );

  // Location SPI §3 and conformance cases spi.exact-read-observation through spi.expired-and-durable.
  check('spi.exact-read-observation', async ({ location }) => {
    const missing = await read(location, 'key');
    assert.equal(missing.kind, 'missing');
    assert.ok(Number.isFinite(missing.storeNow.getTime()));
    const bytes = Buffer.from([0, 255, 17]);
    const retention = 60000;
    const applied = await write(location, [put('key', bytes, retention)]);
    assert.equal(applied.kind, 'applied');
    const found = await read(location, 'key');
    assert.equal(found.kind, 'found');
    assert.deepEqual(Buffer.from(found.value.bytes), bytes);
    assert.deepEqual(found.value.version, applied.putVersions[0].version);
    assert.equal(
      found.value.expiresAt.getTime(),
      applied.storeNow.getTime() + Math.ceil(retention)
    );
    assert.ok(found.value.storeNow >= applied.storeNow);
    await write(location, [put('durable')]);
    assert.equal((await read(location, 'durable')).value.expiresAt, undefined);
  });

  check('spi.sub-millisecond-retention-rounds-up', async ({ location, atStoreTime }) => {
    const verify = async (store) => {
      const applied = await write(store, [put('sub-ms', 'value', 0.5)]);
      assert.equal(applied.kind, 'applied');
      const found = await read(store, 'sub-ms');
      assert.equal(found.kind, 'found');
      assert.equal(found.value.expiresAt.getTime(), applied.storeNow.getTime() + 1);
    };
    if (atStoreTime) await atStoreTime(1_700_000_000_000, ({ location: store }) => verify(store));
    else await verify(location);
  });

  check('spi.expired-and-durable', async ({ location, atStoreTime }) => {
    const applied = await write(location, [
      put('expiry', undefined, expiryRetentionMs),
      put('durable')
    ]);
    await atStoreTime(expiresFrom(applied, expiryRetentionMs) + 1, async ({ location: store }) => {
      assert.equal((await read(store, 'expiry')).kind, 'missing');
      const durable = await read(store, 'durable');
      assert.equal(durable.kind, 'found');
      await write(store, [remove('durable')]);
      assert.equal((await read(store, 'durable')).kind, 'missing');
    });
  });

  // Location SPI §4 and conformance case spi.atomic-conflict.
  check('spi.atomic-conflict', async ({ location }) => {
    const initial = await write(
      location,
      [put('existing'), put('second')],
      [{ kind: 'missing', key: key('existing') }]
    );
    assert.equal(initial.kind, 'applied');
    await write(location, [put('existing', 'current')]);
    const before = await Promise.all(['existing', 'second'].map((name) => read(location, name)));
    const mutations = [remove('existing'), put('second', 'changed'), put('new')];
    for (const rejected of [
      { kind: 'missing', key: key('existing') },
      version('existing', initial.putVersions[0].version)
    ]) {
      const result = await write(location, mutations, [
        { kind: 'missing', key: key('absent') },
        rejected
      ]);
      assert.equal(result.kind, 'conflict');
      for (const [index, name] of ['existing', 'second'].entries()) {
        const after = await read(location, name);
        assert.equal(after.kind, 'found');
        assert.deepEqual(after.value.bytes, before[index].value.bytes);
        assert.deepEqual(after.value.version, before[index].value.version);
      }
      assert.equal((await read(location, 'new')).kind, 'missing');
    }
    const current = before[0].value.version;
    const next = await write(location, [put('existing', 'after')], [version('existing', current)]);
    assert.equal(next.kind, 'applied');
    assert.notDeepEqual(next.putVersions[0].version, current);
  });

  // Location SPI §3–4 and conformance cases spi.expired-version-conflict through spi.maximum-atomic-batch.
  check('spi.expired-version-conflict', async ({ location, atStoreTime }) => {
    const initial = await write(location, [put('old', undefined, expiryRetentionMs)]);
    await atStoreTime(expiresFrom(initial, expiryRetentionMs) + 1, async ({ location: store }) => {
      assert.equal(
        (await write(store, [put('new')], [version('old', initial.putVersions[0].version)])).kind,
        'conflict'
      );
      assert.equal((await read(store, 'new')).kind, 'missing');
      assert.equal(
        (await write(store, [put('old')], [{ kind: 'missing', key: key('old') }])).kind,
        'applied'
      );
    });
  });

  check('spi.value-condition-identity', async ({ location, atStoreTime }) => {
    const bytes = Buffer.from([0, 255, 17]);
    const condition = { kind: 'value', key: key('subject'), expected: bytes };
    const batch = (store) => write(store, [put('marker')], [condition]);
    await write(location, [put('subject', bytes, 60000)]);
    const before = await read(location, 'subject');
    await write(location, [put('subject', bytes, 120000)]);
    const after = await read(location, 'subject');
    assert.notDeepEqual(after.value.version, before.value.version);
    assert.notDeepEqual(after.value.expiresAt, before.value.expiresAt);
    assert.equal((await batch(location)).kind, 'applied');
    await write(location, [remove('marker')]);
    const assertConflict = async ({ location: store }) => {
      assert.equal((await batch(store)).kind, 'conflict');
      assert.equal((await read(store, 'marker')).kind, 'missing');
    };
    for (const change of [put('subject', Buffer.from([0, 255, 18])), remove('subject')]) {
      await write(location, [change]);
      await assertConflict({ location });
    }
    const applied = await write(location, [put('subject', bytes, expiryRetentionMs)]);
    await atStoreTime(expiresFrom(applied, expiryRetentionMs) + 1, assertConflict);
  });

  check('spi.maximum-atomic-batch', async ({ location }) => {
    const batch = maximumBatch();
    const result = await write(location, batch);
    assert.equal(result.kind, 'applied');
    assert.deepEqual(
      result.putVersions.map(({ key }) => key.value).sort(),
      batch.map(({ key }) => key.value)
    );
    for (const { version } of result.putVersions) assert.ok(version.value.length > 0);
    const pages = await scanToEnd(location, ZLINK_PROVIDER_MAX_PAGE_SIZE);
    const scanned = pages.flatMap(({ items }) =>
      items.map(({ key, value }) => [key.value, Buffer.from(value.bytes)])
    );
    const expected = batch.map(({ key, bytes }) => [key.value, bytes]);
    assert.deepEqual(scanned, expected);
  });

  // Location SPI §5:206–218 and conformance cases spi.snapshot-validity through spi.cursor-page-bounds.
  check('spi.snapshot-validity', async ({ location }) => {
    const prefix = 'scan/';
    const original = [put('scan/a'), put('scan/b', 'original'), put('scan/c')];
    await write(location, original);
    const first = await scan(location, 1, undefined, prefix);
    await write(location, [put('scan/b', 'updated'), put('scan/d'), remove('scan/c')]);
    const pages = await scanToEnd(location, 1, prefix, first);
    assert.deepEqual(
      pages.flatMap(({ items }) =>
        items.map(({ key, value }) => [key.value, Buffer.from(value.bytes)])
      ),
      original.map(({ key, bytes }) => [key.value, bytes])
    );
    assert.equal((await scan(location, 1, key('invalid cursor'), prefix)).kind, 'expired');
  });

  check('store.scan-key-byte-order', async ({ location }) => {
    const prefix = 'order/';
    const keys = ['order/B', 'order/a', 'order/é', 'order/\uE000', 'order/\u{10000}'];
    const applied = await write(location, [...keys].reverse().map((name) => put(name)));
    assert.equal(applied.kind, 'applied');
    assert.deepEqual(scanKeys(await scanToEnd(location, 2, prefix)), keys);
  });

  check('spi.snapshot-clock', async ({ location, atStoreTime }, t) => {
    const retention = liveRetentionMs;
    const applied = await write(location, [put('a'), put('b', undefined, retention)]);
    const expiresAt = new Date(applied.storeNow.getTime() + retention);
    const first = await scan(location, 1);
    const pages = await atStoreTime(expiresAt.getTime() + 1, async ({ location: store }) => {
      t.mock.timers.enable({ apis: ['Date'], now: expiresAt.getTime() + retention });
      assert.equal((await read(store, 'b')).kind, 'missing');
      return scanToEnd(store, 1, '', first);
    });
    assert.deepEqual(
      pages.flatMap(({ items }) => items.map(({ key, value }) => [key.value, value.expiresAt])),
      [
        ['a', undefined],
        ['b', expiresAt]
      ]
    );
    for (const page of pages) {
      assert.deepEqual(page.storeNow, first.value.storeNow);
      for (const { value } of page.items) {
        if (value.expiresAt !== undefined) assert.ok(value.expiresAt > first.value.storeNow);
      }
    }
    t.mock.timers.reset();
  });

  check('spi.cursor-page-bounds', async ({ location }) => {
    const cursorBound = ZLINK_PROVIDER_MAX_SCAN_CURSOR_BYTES;
    const pageLimit = ZLINK_PROVIDER_MAX_PAGE_SIZE;
    const cursorAtBound = 'é'.repeat(cursorBound / 2);
    assert.equal((await scan(location, 1, key(cursorAtBound))).kind, 'expired');
    await assert.rejects(scan(location, 1, key('')), RangeError);
    await assert.rejects(scan(location, 1, key(cursorAtBound + 'x')), RangeError);

    // Two distinct matching keys need one byte beyond their shared prefix.
    const longestSharedPrefix = 'é'.repeat((ZLINK_PROVIDER_MAX_KEY_BYTES - 2) / 2) + 'x';
    const longestKeys = [longestSharedPrefix + 'a', longestSharedPrefix + 'b'];
    await write(
      location,
      longestKeys.map((name) => put(name))
    );
    const first = await scan(location, 1, undefined, longestSharedPrefix);
    assert.ok(first.value.nextCursor);
    assert.deepEqual(scanKeys(await scanToEnd(location, 1, longestSharedPrefix, first)), longestKeys);
    assert.deepEqual(scanKeys(await scanToEnd(location, 1, longestKeys[0])), [longestKeys[0]]);
    await assert.rejects(scan(location, 1, undefined, longestKeys[0] + 'x'), RangeError);

    const many = Array.from({ length: pageLimit + 1 }, (_, i) =>
      put('count/' + String(i).padStart(4, '0'))
    );
    await write(location, many);
    const countPages = await scanToEnd(location, pageLimit, 'count/');
    for (const page of countPages) assert.ok(page.items.length <= pageLimit);
    assert.deepEqual(scanKeys(countPages), many.map(({ key }) => key.value));

    // Keep the expected calculation independent of the provider's implementation.
    const itemSize = (item) =>
      Buffer.byteLength(item.key.value) +
      Buffer.byteLength(item.value.version.value) +
      item.value.bytes.length;
    const prefix = 'bytes/é';
    const pageBytes = ZLINK_PROVIDER_MAX_ENCODED_PAGE_BYTES;
    const payload = Buffer.alloc(ZLINK_PROVIDER_MAX_VALUE_BYTES, 0xff);
    const large = Array.from({ length: Math.floor(pageBytes / payload.length) - 1 }, (_, i) =>
      put(prefix + i, payload)
    );
    for (const item of large) await write(location, [item]);
    const tail = put(prefix + large.length, payload);
    await write(location, [tail]);
    const expected = new Map([...large, tail].map(({ key, bytes }) => [key.value, bytes]));
    const pages = await scanToEnd(location, pageLimit, prefix);
    for (const page of pages) {
      const size = page.items.reduce((sum, item) => {
        const bytes = expected.get(item.key.value);
        assert.ok(bytes?.equals(item.value.bytes));
        return sum + itemSize(item);
      }, 0);
      assert.ok(size <= pageBytes, `Encoded page size ${size} exceeds ${pageBytes}`);
    }
    assert.deepEqual(scanKeys(pages), [...expected.keys()]);
  });

  // Location SPI §10:422–437 and conformance case spi.unknown-commit-reconstruction.
  if (supportsResponseLoss) check(
    'spi.unknown-commit-reconstruction',
    async ({ location, createLocation, endpoint, responseMarker }, t) => {
      const initial = await write(location, [put('cas')]);
      const expected = initial.putVersions[0].version;
      const preCancelled = AbortSignal.abort(new Error('cancelled before write'));
      await assert.rejects(
        write(location, [put('never')], [], preCancelled)
      );
      assert.equal((await read(location, 'never')).kind, 'missing');
      const proxy = await responseProxy(t, endpoint, responseMarker);
      try {
        const writer = createLocation(proxy.endpoint);
        const controller = new AbortController();
        await read(writer, 'cas');
        const bytes = Buffer.from('lost-write-response');
        proxy.holdAfter(bytes);
        const reason = new Error('cancelled after the proxy held the response');
        const pending = assert.rejects(
          write(writer, [put('cas', bytes)], [version('cas', expected)], controller.signal)
        );
        try {
          await waitFor(proxy.responseHeld);
          await waitFor(
            async () => (await read(location, 'cas')).value.version.value !== expected.value
          );
        } finally {
          controller.abort(reason);
          await pending;
        }
        const observed = await read(location, 'cas');
        assert.notEqual(observed.value.version.value, expected.value);
        assert.deepEqual(Buffer.from(observed.value.bytes), bytes);
      } finally {
        proxy.release();
      }
    }
  );

  const canonical = fixtureIds('spi.').filter(
    (id) => supportsResponseLoss || id !== 'spi.unknown-commit-reconstruction'
  );
  assert.deepEqual(
    registered.filter((id) => canonical.includes(id)).sort(),
    canonical
  );
}

function relocationContract(name, fixture) {
  const registered = [];
  function check(id, body) {
    if (!id.startsWith('store.')) registered.push(`relocation.${id}`);
    const label = id.startsWith('store.') ? `relocation ${id}` : `relocation.${id}`;
    test(`${name} ${label}`, async (t) => {
      const f = await fixture(t);
      if (f) await body(f, t);
    });
  }
  const reference = key('blob');
  const payload = Buffer.from([0, 255, 17]);

  // Relocation fixture relocation.put-identity and SPI §4.1.
  check('put-identity', async ({ relocation }) => {
    const stored = await relocation.put(reference, payload, liveRetentionMs);
    assert.equal(stored.kind, 'stored');
    assert.ok(stored.expiresAt > stored.storeNow);
    const repeated = await relocation.put(reference, payload, liveRetentionMs * 2);
    assert.equal(repeated.kind, 'alreadyStored');
    const found = await relocation.read(reference);
    assert.equal(found.kind, 'found');
    assert.deepEqual(Buffer.from(found.bytes), payload);
    assert.equal(
      (await relocation.put(reference, Buffer.from('different'), liveRetentionMs)).kind,
      'conflict'
    );
  });

  check('sub-millisecond-retention-rounds-up', async ({ relocation, atStoreTime }) => {
    const verify = async (store) => {
      const stored = await store.put(reference, payload, 0.5);
      assert.equal(stored.kind, 'stored');
      assert.equal(stored.expiresAt.getTime(), stored.storeNow.getTime() + 1);
      const renewalReference = key('sub-ms-renew');
      assert.equal((await store.put(renewalReference, payload, liveRetentionMs)).kind, 'stored');
      const renewed = await store.renew(renewalReference, 0.5);
      assert.equal(renewed.kind, 'renewed');
      assert.equal(renewed.expiresAt.getTime(), renewed.storeNow.getTime() + 1);
    };
    if (atStoreTime)
      await atStoreTime(1_700_000_000_000, ({ relocation: store }) => verify(store));
    else await verify(relocation);
  });

  // Direct connections at host load ≤16: 64 MiB put/read took at most 556 ms
  // (four combinations, 30 runs each). The default 5 s is about nine times
  // that maximum. Host overload affected the measurements. NAS logs/start/mbm1.
  check('maximum-blob', async ({ relocation }) => {
    const bytes = Buffer.alloc(ZLINK_RELOCATION_MAX_ENCODED_BLOB_BYTES, 0xfd);
    assert.equal((await relocation.put(reference, bytes, 60000)).kind, 'stored');
    const found = await relocation.read(reference);
    assert.equal(found.kind, 'found');
    assert.ok(bytes.equals(found.bytes));
  });

  async function reconstructPut(
    { relocation, createRelocation, endpoint, responseMarker },
    t,
    cancel
  ) {
    const proxy = await responseProxy(t, endpoint, responseMarker);
    try {
      const timeoutMs = 1000;
      const writer = createRelocation(proxy.endpoint, cancel ? undefined : timeoutMs);
      await writer.read(reference);
      // Prime the write command before intercepting its reply, including Redis script fallback.
      const warmupRef = key('proxy-warmup');
      assert.equal((await writer.put(warmupRef, payload, liveRetentionMs)).kind, 'stored');
      await writer.delete(warmupRef);
      const bytes = Buffer.from('lost-put-response');
      proxy.holdAfter(bytes);
      const controller = cancel ? new AbortController() : undefined;
      const reason = new Error('cancelled after the proxy held the response');
      const started = performance.now();
      const pending = assert.rejects(
        writer.put(reference, bytes, 60000, controller?.signal),
        cancel
          ? undefined
          : // A timer counts from the event loop's cached time, so it can fire before timeoutMs
            // passed on this clock. A failure that did not wait for the timeout comes much earlier.
            (error) => isStoreFailure(error) && performance.now() - started >= timeoutMs / 2
      );
      try {
        await waitFor(proxy.responseHeld);
        await waitFor(async () => (await relocation.read(reference)).kind === 'found');
      } finally {
        controller?.abort(reason);
        await pending;
      }
      assert.equal((await relocation.put(reference, bytes, 60000)).kind, 'alreadyStored');
    } finally {
      proxy.release();
    }
  }

  check('unknown-put-reconstruction', (fixture, t) => reconstructPut(fixture, t, true));
  check('timeout-reconstruction', (fixture, t) => reconstructPut(fixture, t, false));

  check('stable-read-bytes', async ({ relocation }) => {
    await relocation.put(reference, payload, 60000);
    const found = await relocation.read(reference);
    await relocation.delete(reference);
    await relocation.put(reference, Buffer.from('replacement'), 60000);
    assert.deepEqual(Buffer.from(found.bytes), payload);
  });

  // Relocation fixture relocation.renew-delete-expiry and SPI §4.
  check('renew-delete-expiry', async ({ relocation, atStoreTime }) => {
    const stored = await relocation.put(reference, payload, liveRetentionMs);
    let renewed;
    for (let i = 0; i < 2; i++) {
      renewed = await relocation.renew(reference, liveRetentionMs * 2);
      assert.equal(renewed.kind, 'renewed');
      assert.equal(renewed.expiresAt.getTime(), renewed.storeNow.getTime() + liveRetentionMs * 2);
    }
    await atStoreTime(stored.expiresAt.getTime() + 1, async ({ relocation: store }) => {
      assert.deepEqual(Buffer.from((await store.read(reference)).bytes), payload);
    });
    await atStoreTime(renewed.expiresAt.getTime() + 1, async ({ relocation: store }) => {
      assert.equal((await store.read(reference)).kind, 'missing');
      assert.equal((await store.renew(reference, liveRetentionMs)).kind, 'missing');
      assert.equal((await store.put(reference, payload, liveRetentionMs)).kind, 'stored');
      await store.delete(reference);
      await store.delete(reference);
      assert.equal((await store.read(reference)).kind, 'missing');
    });
  });

  check('orphan-expiry', async ({ relocation, advanceClockTo }) => {
    const { expiresAt } = await relocation.put(reference, payload, expiryRetentionMs);
    await advanceClockTo(expiresAt.getTime() + 1);
    assert.equal((await relocation.read(reference)).kind, 'missing');
  });

  const canonical = fixtureIds('relocation.');
  assert.deepEqual(
    registered.filter((id) => canonical.includes(id)).sort(),
    canonical
  );
}

module.exports = {
  locationContract,
  relocationContract,
  maximumBatch,
  waitFor,
  scan,
  scanToEnd,
  scanKeys,
  key,
  put,
  read,
  write,
  version,
  failure
};
