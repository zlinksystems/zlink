const assert = require('node:assert/strict');
const { createServer, connect } = require('node:net');
const { setTimeout: delay } = require('node:timers/promises');
const test = require('node:test');
const inventory = require('../../../../../runtime/conformance/location-store-provider-v1.json');
const {
  MAX_TIME_MS,
  ZLINK_PROVIDER_MAX_ENCODED_PAGE_BYTES,
  ZLINK_PROVIDER_MAX_KEY_BYTES,
  ZLINK_PROVIDER_MAX_PAGE_SIZE,
  ZLINK_PROVIDER_MAX_SCAN_CURSOR_BYTES,
  ZLINK_PROVIDER_MAX_VALUE_BYTES,
  ZLINK_PROVIDER_MAX_WRITE_BYTES,
  ZLINK_PROVIDER_MAX_WRITE_KEYS,
  ZLINK_RELOCATION_MAX_BLOB_REFERENCE_BYTES,
  ZLINK_RELOCATION_MAX_ENCODED_BLOB_BYTES
} = require('../../../packages/framework/dist/internal');

const {
  isIndeterminateLocationStoreFailure: isStoreFailure
} = require('../../../packages/framework/dist/runtime/locations/location-store-failure');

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
const maximumStoreTime = Number(MAX_TIME_MS);
const upperBoundClock = maximumStoreTime - liveRetentionMs;
const closeOperationTimeoutMs = 5000;
const closeCompletionTimeoutMs = 2000;
const fixtureIds = (prefix) =>
  inventory.cases.map(({ id }) => id).filter((id) => id.startsWith(prefix)).sort();

const expiresFrom = (result, retention) => result.storeNow.getTime() + retention;

async function within(promise, milliseconds) {
  const timer = new AbortController();
  try {
    return await Promise.race([
      promise,
      delay(milliseconds, undefined, { signal: timer.signal }).then(() => {
        assert.fail('Store disposal did not complete within the observation window');
      })
    ]);
  } finally {
    timer.abort();
  }
}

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

// Location SPI §7:250–254. Relocation stores use the same disposal contract.
function closeContract(check, createStore) {
  const observe = (store) => store.read(key('close'));

  check('store.close-drains', async (fixture, t) => {
    const proxy = await responseProxy(t, fixture.endpoint, fixture.responseMarker);
    const store = createStore(fixture, proxy.endpoint, closeOperationTimeoutMs);
    await observe(store);
    proxy.holdNextResponse();
    const started = performance.now();
    const operation = observe(store).then(
      (result) => assert.equal(result.kind, 'missing'),
      (error) => {
        assert.ok(isStoreFailure(error), String(error));
        assert.ok(performance.now() - started >= closeOperationTimeoutMs - 1);
      }
    );
    try {
      await waitFor(proxy.responseHeld);
      const closing = performance.now();
      const disposal = store.dispose();
      assert.ok(performance.now() - closing < closeCompletionTimeoutMs);
      await within(
        Promise.all([operation, disposal]),
        closeOperationTimeoutMs + closeCompletionTimeoutMs
      );
      await assert.rejects(observe(store), isStoreFailure);
      await waitFor(proxy.connectionsClosed);
    } finally {
      proxy.release();
      await operation;
    }
  });

  check('store.close-from-completion', async (fixture, t) => {
    const proxy = await responseProxy(t, fixture.endpoint, fixture.responseMarker);
    const store = createStore(fixture, proxy.endpoint, closeOperationTimeoutMs);
    const completion = observe(store).then(() => {
      store.dispose();
    });
    await within(completion, closeCompletionTimeoutMs);
    await waitFor(proxy.connectionsClosed);
    await assert.rejects(observe(store), isStoreFailure);
  });
}

function locationContract(name, fixture, { skipIds = new Map() } = {}) {
  const registered = [];
  function check(id, body) {
    if (id.startsWith('spi.')) registered.push(id);
    test(`${name} ${id}`, async (t) => {
      const skipReason = skipIds.get(id);
      if (skipReason !== undefined) {
        t.skip(skipReason);
        return;
      }
      const f = await fixture(t);
      if (f) await body(f, t);
    });
  }

  // Location SPI §3 and conformance cases spi.exact-read-observation through spi.expired-and-durable.
  check('spi.exact-read-observation', async ({ location }) => {
    const missing = await read(location, 'key');
    assert.equal(missing.kind, 'missing');
    assert.ok(Number.isFinite(missing.storeNow.getTime()));
    const bytes = Buffer.from([0, 255, 17]);
    const retention = 60000.5;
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

  check('spi.expired-and-durable', async ({ location, advanceClockTo }) => {
    const applied = await write(location, [
      put('expiry', undefined, expiryRetentionMs),
      put('durable')
    ]);
    await advanceClockTo(expiresFrom(applied, expiryRetentionMs) + 1);
    assert.equal((await read(location, 'expiry')).kind, 'missing');
    const durable = await read(location, 'durable');
    assert.equal(durable.kind, 'found');
    await write(location, [remove('durable')]);
    assert.equal((await read(location, 'durable')).kind, 'missing');
  });

  // Location SPI §3 Retention and §10.
  check('spi.retention-upper-bound', ({ atStoreTime }) =>
    atStoreTime(upperBoundClock, async ({ location }) => {
      const applied = await write(location, [put('at-limit', 'value', liveRetentionMs)]);
      assert.equal(applied.kind, 'applied');
      assert.equal(applied.storeNow.getTime(), upperBoundClock);
      const found = await read(location, 'at-limit');
      assert.equal(found.kind, 'found');
      assert.equal(found.value.expiresAt.getTime(), maximumStoreTime);

      await assert.rejects(
        write(location, [put('over-limit', 'value', liveRetentionMs + 1)]),
        RangeError
      );
      const retained = await read(location, 'at-limit');
      await assert.rejects(
        write(
          location,
          [remove('at-limit'), put('valid-put'), put('over-limit', 'value', liveRetentionMs + 1)],
          [{ kind: 'missing', key: key('at-limit') }]
        ),
        RangeError
      );
      assert.deepEqual(await read(location, 'at-limit'), retained);
      assert.equal((await read(location, 'valid-put')).kind, 'missing');

      await write(location, [put('corrupt-counter', 'invalid')]);
      const counter = await read(location, 'corrupt-counter');
      await assert.rejects(
        write(location, [
          { kind: 'add', key: key('corrupt-counter'), delta: 1n },
          put('over-limit', 'value', liveRetentionMs + 1)
        ]),
        RangeError
      );
      assert.deepEqual(await read(location, 'corrupt-counter'), counter);
      assert.equal((await read(location, 'over-limit')).kind, 'missing');
    })
  );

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
  check('spi.expired-version-conflict', async ({ location, advanceClockTo }) => {
    const initial = await write(location, [put('old', undefined, expiryRetentionMs)]);
    await advanceClockTo(expiresFrom(initial, expiryRetentionMs) + 1);
    assert.equal(
      (await write(location, [put('new')], [version('old', initial.putVersions[0].version)])).kind,
      'conflict'
    );
    assert.equal((await read(location, 'new')).kind, 'missing');
    assert.equal(
      (await write(location, [put('old')], [{ kind: 'missing', key: key('old') }])).kind,
      'applied'
    );
  });

  check('spi.value-condition-identity', async ({ location, advanceClockTo }) => {
    const bytes = Buffer.from([0, 255, 17]);
    const condition = { kind: 'value', key: key('subject'), expected: bytes };
    const batch = () => write(location, [put('marker')], [condition]);
    await write(location, [put('subject', bytes, 60000)]);
    const before = await read(location, 'subject');
    await write(location, [put('subject', bytes, 120000)]);
    const after = await read(location, 'subject');
    assert.notDeepEqual(after.value.version, before.value.version);
    assert.notDeepEqual(after.value.expiresAt, before.value.expiresAt);
    assert.equal((await batch()).kind, 'applied');
    await write(location, [remove('marker')]);
    for (const change of [
      () => write(location, [put('subject', Buffer.from([0, 255, 18]))]),
      () => write(location, [remove('subject')]),
      async () => {
        const applied = await write(location, [put('subject', bytes, expiryRetentionMs)]);
        await advanceClockTo(expiresFrom(applied, expiryRetentionMs) + 1);
      }
    ]) {
      await change();
      assert.equal((await batch()).kind, 'conflict');
      assert.equal((await read(location, 'marker')).kind, 'missing');
    }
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
    assert.deepEqual(
      pages.flatMap(({ items }) =>
        items.map(({ key, value }) => [key.value, Buffer.from(value.bytes)])
      ),
      batch.map(({ key, bytes }) => [key.value, bytes])
    );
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

  check('spi.snapshot-clock', async ({ location, advanceClockTo }, t) => {
    const retention = liveRetentionMs;
    const applied = await write(location, [put('a'), put('b', undefined, retention)]);
    const expiresAt = new Date(applied.storeNow.getTime() + retention);
    const first = await scan(location, 1);
    await advanceClockTo(expiresAt.getTime() + 1);
    t.mock.timers.enable({ apis: ['Date'], now: expiresAt.getTime() + retention });
    assert.equal((await read(location, 'b')).kind, 'missing');
    const pages = await scanToEnd(location, 1, '', first);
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
    assert.deepEqual(
      new Set(scanKeys(await scanToEnd(location, 1, longestSharedPrefix, first))),
      new Set(longestKeys)
    );
    assert.deepEqual(scanKeys(await scanToEnd(location, 1, longestKeys[0])), [longestKeys[0]]);
    await assert.rejects(scan(location, 1, undefined, longestKeys[0] + 'x'), RangeError);

    const many = Array.from({ length: pageLimit + 1 }, (_, i) =>
      put('count/' + String(i).padStart(4, '0'))
    );
    await write(location, many);
    const countPages = await scanToEnd(location, pageLimit, 'count/');
    for (const page of countPages) assert.ok(page.items.length <= pageLimit);
    assert.deepEqual(new Set(scanKeys(countPages)), new Set(many.map(({ key }) => key.value)));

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
    assert.deepEqual(new Set(scanKeys(pages)), new Set(expected.keys()));
  });

  // Location SPI §10:422–437 and conformance case spi.unknown-commit-reconstruction.
  check(
    'spi.unknown-commit-reconstruction',
    async ({ location, createLocation, endpoint, responseMarker }, t) => {
      const initial = await write(location, [put('cas')]);
      const expected = initial.putVersions[0].version;
      const preCancelled = AbortSignal.abort(new Error('cancelled before write'));
      await assert.rejects(
        write(location, [put('never')], [], preCancelled),
        (error) => error === preCancelled.reason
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
          write(writer, [put('cas', bytes)], [version('cas', expected)], controller.signal),
          (error) => error === reason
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

  closeContract(check, (fixture, endpoint, timeout) => fixture.createLocation(endpoint, timeout));
  const canonical = fixtureIds('spi.');
  assert.deepEqual(
    registered.filter((id) => canonical.includes(id)).sort(),
    canonical
  );
}

function relocationContract(name, fixture, { skipIds = new Map() } = {}) {
  const registered = [];
  function check(id, body) {
    if (!id.startsWith('store.')) registered.push(`relocation.${id}`);
    const label = id.startsWith('store.') ? `relocation ${id}` : `relocation.${id}`;
    test(`${name} ${label}`, async (t) => {
      const skipReason = skipIds.get(id);
      if (skipReason !== undefined) {
        t.skip(skipReason);
        return;
      }
      const f = await fixture(t);
      if (f) await body(f, t);
    });
  }
  const reference = key('blob');
  const payload = Buffer.from([0, 255, 17]);

  // Relocation SPI §4.1 and §9.
  check('put-identity', async ({ relocation }) => {
    const stored = await relocation.put(reference, payload, liveRetentionMs);
    assert.equal(stored.kind, 'stored');
    assert.ok(stored.expiresAt > stored.storeNow);
    const longerRetention = liveRetentionMs * 2;
    const repeated = await relocation.put(reference, payload, longerRetention);
    assert.equal(repeated.kind, 'alreadyStored');
    assert.equal(repeated.expiresAt.getTime(), repeated.storeNow.getTime() + longerRetention);
    assert.ok(repeated.expiresAt > stored.expiresAt);
    const found = await relocation.read(reference);
    assert.equal(found.kind, 'found');
    assert.deepEqual(found.expiresAt, repeated.expiresAt);
    assert.deepEqual(Buffer.from(found.bytes), payload);
    assert.equal(
      (await relocation.put(reference, Buffer.from('different'), longerRetention)).kind,
      'conflict'
    );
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
        (error) =>
          cancel
            ? error === reason
            : isStoreFailure(error) && performance.now() - started >= timeoutMs - 1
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

  // Relocation SPI §3: a reference expires when expiresAt <= StoreNow.
  check('renew-delete-expiry', async ({ relocation, advanceClockTo, atRelocationExpiry }) => {
    const stored = await relocation.put(reference, payload, liveRetentionMs);
    let renewed;
    for (let i = 0; i < 2; i++) {
      renewed = await relocation.renew(reference, liveRetentionMs * 2);
      assert.equal(renewed.kind, 'renewed');
      assert.equal(renewed.expiresAt.getTime(), renewed.storeNow.getTime() + liveRetentionMs * 2);
    }
    await advanceClockTo(stored.expiresAt.getTime() + 1);
    assert.deepEqual(Buffer.from((await relocation.read(reference)).bytes), payload);
    await advanceClockTo(renewed.expiresAt.getTime() + 1);
    assert.equal((await relocation.read(reference)).kind, 'missing');
    assert.equal((await relocation.renew(reference, liveRetentionMs)).kind, 'missing');
    assert.equal((await relocation.put(reference, payload, liveRetentionMs)).kind, 'stored');
    await relocation.delete(reference);
    await relocation.delete(reference);
    assert.equal((await relocation.read(reference)).kind, 'missing');

    async function observeExpiry(operation, apply) {
      const ref = key(`boundary-${operation}`);
      const { expiresAt } = await relocation.put(ref, payload, liveRetentionMs);
      const result = await atRelocationExpiry(expiresAt, apply, ref);
      return { ref, expiresAt, kind: result.kind };
    }
    const readBoundary = await observeExpiry('read', (store, ref) => store.read(ref));
    const renewBoundary = await observeExpiry('renew', (store, ref) =>
      store.renew(ref, liveRetentionMs)
    );
    const afterRenew = await atRelocationExpiry(
      renewBoundary.expiresAt,
      (store, ref) => store.read(ref),
      renewBoundary.ref
    );
    const putBoundary = await observeExpiry('put', (store, ref) =>
      store.put(ref, payload, liveRetentionMs)
    );
    assert.deepEqual(
      [readBoundary.kind, renewBoundary.kind, putBoundary.kind],
      ['missing', 'missing', 'stored']
    );
    assert.equal(afterRenew.kind, 'missing');
  });

  // Relocation SPI §9: rejected Put and Renew leave storage unchanged.
  check('retention-upper-bound', ({ atStoreTime }) =>
    atStoreTime(upperBoundClock, async ({ relocation }) => {
      const stored = await relocation.put(reference, payload, liveRetentionMs);
      assert.equal(stored.kind, 'stored');
      assert.equal(stored.storeNow.getTime(), upperBoundClock);
      assert.equal(stored.expiresAt.getTime(), maximumStoreTime);

      const renewed = await relocation.renew(reference, liveRetentionMs);
      assert.equal(renewed.kind, 'renewed');
      assert.equal(renewed.storeNow.getTime(), upperBoundClock);
      assert.equal(renewed.expiresAt.getTime(), maximumStoreTime);

      const absent = key('over-limit');
      const tooLong = liveRetentionMs + 1;
      await assert.rejects(relocation.put(absent, payload, tooLong), RangeError);
      assert.equal((await relocation.read(absent)).kind, 'missing');

      await assert.rejects(relocation.renew(reference, tooLong), RangeError);
      const unchanged = await relocation.read(reference);
      assert.equal(unchanged.kind, 'found');
      assert.deepEqual(Buffer.from(unchanged.bytes), payload);
      assert.deepEqual(unchanged.expiresAt, renewed.expiresAt);
    })
  );

  // Relocation SPI §3: references are opaque, well-formed UTF-8.
  check(
    'reference-bounds',
    async ({ relocation, createRelocation, endpoint, responseMarker }, t) => {
      const maximum = key('é'.repeat((ZLINK_RELOCATION_MAX_BLOB_REFERENCE_BYTES - 2) / 2) + 'a\0');
      assert.equal((await relocation.put(maximum, payload, liveRetentionMs)).kind, 'stored');
      const found = await relocation.read(maximum);
      assert.equal(found.kind, 'found');
      assert.deepEqual(Buffer.from(found.bytes), payload);
      assert.equal((await relocation.renew(maximum, liveRetentionMs)).kind, 'renewed');
      await relocation.delete(maximum);
      assert.equal((await relocation.read(maximum)).kind, 'missing');

      const proxy = await responseProxy(t, endpoint, responseMarker);
      const unopened = createRelocation(proxy.endpoint);
      for (const [invalid, error] of [
        [key(maximum.value + 'a'), RangeError],
        [key(''), RangeError],
        [null, TypeError],
        [key('\uD800'), TypeError]
      ]) {
        await assert.rejects(unopened.put(invalid, payload, liveRetentionMs), error);
        await assert.rejects(unopened.read(invalid), error);
        await assert.rejects(unopened.renew(invalid, liveRetentionMs), error);
        await assert.rejects(unopened.delete(invalid), error);
      }
      assert.equal(proxy.openedConnections(), 0);
    }
  );

  check('orphan-expiry', async ({ relocation, advanceClockTo }) => {
    const { expiresAt } = await relocation.put(reference, payload, expiryRetentionMs);
    await advanceClockTo(expiresAt.getTime() + 1);
    assert.equal((await relocation.read(reference)).kind, 'missing');
  });

  closeContract(check, (fixture, endpoint, timeout) => fixture.createRelocation(endpoint, timeout));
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
