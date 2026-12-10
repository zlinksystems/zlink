const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const { performance } = require('node:perf_hooks');
const { createServer } = require('node:net');
const test = require('node:test');
const {
  failure,
  key,
  maximumBatch,
  put,
  read,
  scan,
  scanKeys,
  scanToEnd,
  version,
  waitFor,
  write
} = require('./helpers/provider-spi-contract');
const { postgresqlFixture, initialClock, uniqueName } = require('./helpers/postgresql-fixture');
const provider = require('@zlink-systems/framework-locations-postgresql');
const storage = require('../../packages/framework-locations-postgresql/dist/storage-format');
const { MAX_TIME_MS } = require('../../packages/framework/dist/internal');

function check(name, body) {
  test(name, async (t) => {
    const f = await postgresqlFixture(t);
    if (f) await body(f, t);
  });
}

function fixtureLock(fixture) {
  return createHash('sha256').update(fixture.identifier).digest().readBigInt64BE() >> 1n;
}

function appEndpoint(endpoint, name) {
  const uri = new URL(endpoint);
  uri.searchParams.set('application_name', name);
  return uri.href;
}

async function waiting(sql, name, event, statement = '%') {
  const result = await sql.query(
    'SELECT pid FROM pg_stat_activity WHERE application_name=$1 AND wait_event=$2 AND query LIKE $3',
    [name, event, statement]
  );
  return result.rows[0]?.pid;
}

async function blockMutation(f) {
  const blocker = await f.sql.connect();
  const lock = fixtureLock(f);
  await blocker.query('SELECT pg_advisory_lock($1)', [lock]);
  try {
    await f.sql.query(`
      CREATE FUNCTION ${f.identifier}.pause_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF substring(NEW.key FROM 1 FOR 5) = 'bulk/'::bytea THEN
          PERFORM pg_advisory_xact_lock(${lock});
        END IF;
        RETURN NEW;
      END $$;
      CREATE TRIGGER pause_mutation BEFORE INSERT ON ${f.records}
        FOR EACH ROW EXECUTE FUNCTION ${f.identifier}.pause_mutation()
    `);
  } catch (error) {
    await blocker.query('SELECT pg_advisory_unlock($1)', [lock]);
    blocker.release();
    throw error;
  }
  return async () => {
    try {
      await blocker.query('SELECT pg_advisory_unlock($1)', [lock]);
    } finally {
      blocker.release();
    }
  };
}

test('PostgreSQL package exports the declared options and Store classes at the root', () => {
  assert.deepEqual(Object.keys(provider).sort(), [
    'ZLinkPostgresqlLocationStore',
    'ZLinkPostgresqlRelocationStore'
  ]);
  const declaration = require('node:fs').readFileSync(
    require.resolve('../../packages/framework-locations-postgresql/dist/index.d.ts'),
    'utf8'
  );
  assert.match(declaration, /export type \{ ZLinkPostgresqlLocationOptions \}/);
  assert.throws(() => require('@zlink-systems/framework-locations-postgresql/storage-format'), {
    code: 'ERR_PACKAGE_PATH_NOT_EXPORTED'
  });
});

test('PostgreSQL constructors reject invalid options before attempting a connection', async () => {
  const options = { connectionString: 'postgresql://127.0.0.1:1/store', namespace: 'namespace' };
  for (const Store of Object.values(provider)) {
    for (const override of [
      { connectionString: '' },
      { connectionString: 'https://127.0.0.1:1/store' },
      { schema: '' },
      { schema: '\0' },
      { namespace: '' },
      { namespace: '한'.repeat(22) },
      { namespace: '\ud800' },
      { operationTimeoutMs: 0 },
      { operationTimeoutMs: Infinity }
    ]) {
      assert.throws(
        () => new Store({ ...options, ...override }),
        (error) => error instanceof TypeError || error instanceof RangeError
      );
    }
    await new Store(options).dispose();
    await new Store({ ...options, operationTimeoutMs: 0.5 }).dispose();
  }
});

check(
  'PostgreSQL quotes the schema and preserves bigint sequence and Store clock precision',
  async (f, t) => {
    const quoted = await postgresqlFixture(t, { schema: `quoted"${f.namespace}` });
    const sequence = 9_007_199_254_740_993n;
    await quoted.sql.query('SELECT setval($1::regclass,$2,false)', [quoted.versions, sequence]);
    const bytes = Buffer.from([0, 255, 17]);
    const result = await write(quoted.location, [put('a\0b', bytes, 0.1)]);
    assert.equal(result.putVersions[0].version.value, `p1:${sequence}`);
    const found = await read(quoted.location, 'a\0b');
    assert.deepEqual(found.value.version, result.putVersions[0].version);
    assert.deepEqual(Buffer.from(found.value.bytes), bytes);
    const row = (
      await quoted.sql.query(`SELECT key,value,version,expires_ms FROM ${quoted.records}`)
    ).rows[0];
    assert.deepEqual(row, {
      key: Buffer.from('a\0b'),
      value: bytes,
      version: String(sequence),
      expires_ms: String(initialClock + 1n)
    });
  }
);

check('PostgreSQL reads rows using the shared storage format and versions in CAS', async (f) => {
  const bytes = Buffer.from([0x31, 0, 0xff]);
  const versionValue = '9223372036854775000';
  await f.sql.query(`INSERT INTO ${f.records} VALUES ($1,$2,$3,$4,$5)`, [
    f.namespace,
    Buffer.from('foreign'),
    bytes,
    versionValue,
    initialClock + 1000n
  ]);
  await f.sql.query(`INSERT INTO ${f.blobs} VALUES ($1,$2,$3,$4)`, [
    f.namespace,
    Buffer.from('foreign'),
    bytes,
    initialClock + 1000n
  ]);
  const entry = await read(f.location, 'foreign');
  assert.deepEqual(
    {
      bytes: entry.value.bytes,
      version: entry.value.version.value,
      expiresAt: entry.value.expiresAt.getTime()
    },
    { bytes, version: `p1:${versionValue}`, expiresAt: 1700000001000 }
  );
  const blob = await f.relocation.read(key('foreign'));
  assert.deepEqual(blob.bytes, bytes);
  assert.equal(blob.expiresAt.getTime(), 1700000001000);
  assert.equal(
    (await write(f.location, [put('foreign')], [version('foreign', entry.value.version)])).kind,
    'applied'
  );
  assert.equal(
    (await write(f.location, [], [version('foreign', entry.value.version)])).kind,
    'conflict'
  );
});

check(
  'PostgreSQL lock numbers serialize a shared counter with an independent SQL writer',
  async (f) => {
    const keyBytes = Buffer.from('counter');
    const lock = createHash('sha256')
      .update(Buffer.concat([Buffer.from(f.namespace), Buffer.alloc(1), keyBytes]))
      .digest()
      .readBigInt64BE();
    const connection = await f.sql.connect();
    await connection.query('BEGIN');
    try {
      await connection.query('SELECT pg_advisory_xact_lock($1)', [lock]);
      const name = uniqueName('counter-lock');
      const store = f.createLocation(appEndpoint(f.endpoint, name));
      const operation = write(
        store,
        [{ kind: 'add', key: key('counter'), delta: 1n }],
        [{ kind: 'sumAtMost', keys: [key('counter')], delta: 1n, limit: 1n }]
      );
      try {
        await waitFor(() => waiting(f.sql, name, 'advisory'));
        await connection.query(
          `INSERT INTO ${f.records}
        VALUES ($1,$2,$3,nextval($4::regclass),NULL)`,
          [f.namespace, keyBytes, Buffer.from('1'), f.versions]
        );
        await connection.query('COMMIT');
        assert.equal((await operation).kind, 'conflict');
      } finally {
        await connection.query('ROLLBACK');
        await operation;
      }
    } finally {
      connection.release();
    }
  }
);

check('PostgreSQL re-evaluates an expiry between condition and commit', async (f) => {
  const first = await write(f.location, [put('condition', 'old', 10)]);
  const release = await blockMutation(f);
  const name = uniqueName('expiry-recheck');
  const operation = write(
    f.createLocation(appEndpoint(f.endpoint, name)),
    [put('bulk/marker')],
    [version('condition', first.putVersions[0].version)]
  );
  try {
    await waitFor(() => waiting(f.sql, name, 'advisory', 'INSERT INTO %'));
    await f.advanceClock(11);
  } finally {
    await release();
  }
  assert.equal((await operation).kind, 'conflict');
  assert.equal((await read(f.location, 'condition')).kind, 'missing');
  assert.equal((await read(f.location, 'bulk/marker')).kind, 'missing');
});

check('PostgreSQL lock collisions complete with opposite request key order', async (f, t) => {
  const firstLock = fixtureLock(f);
  const secondLock = firstLock + 1n;
  t.mock.method(storage, 'lockNumber', (_namespace, key) =>
    key.equals(Buffer.from('a')) ? secondLock : firstLock
  );
  const blocker = await f.sql.connect();
  await blocker.query('BEGIN');
  await blocker.query('SELECT pg_advisory_xact_lock($1)', [firstLock]);
  const name = uniqueName('collision');
  const first = Promise.all([
    write(f.createLocation(appEndpoint(f.endpoint, name)), [put('a'), put('b'), put('c', 'left')]),
    write(f.createLocation(appEndpoint(f.endpoint, name)), [put('c', 'right'), put('b'), put('a')])
  ]);
  try {
    await waitFor(() => waiting(f.sql, name, 'advisory'));
    const probe = await blocker.query('SELECT pg_try_advisory_xact_lock($1) AS acquired', [
      secondLock
    ]);
    assert.equal(probe.rows[0].acquired, true);
  } finally {
    await blocker.query('ROLLBACK');
    blocker.release();
  }
  assert.deepEqual(
    (await first).map((result) => result.kind),
    ['applied', 'applied']
  );
  assert.equal((await read(f.location, 'a')).kind, 'found');
  const sql = await f.sql.query(`SELECT count(*)::int AS count FROM ${f.records}`);
  assert.equal(sql.rows[0].count, 3);
});

check(
  'PostgreSQL maximum batch leaves clock updates and unrelated owner renewal available',
  async (f) => {
    const lease = await write(f.location, [put('lease', 'owner', 60000)]);
    const release = await blockMutation(f);
    const name = uniqueName('maximum-batch');
    const batch = maximumBatch();
    const operation = write(f.createLocation(appEndpoint(f.endpoint, name)), batch);
    try {
      await waitFor(() => waiting(f.sql, name, 'advisory', 'INSERT INTO %'));
      const clockAndLease = async () => {
        await f.advanceClock(1);
        return await write(
          f.location,
          [put('lease', 'owner', 60000)],
          [version('lease', lease.putVersions[0].version)]
        );
      };
      let timer;
      try {
        const renewed = await Promise.race([
          clockAndLease(),
          new Promise((_, reject) => {
            timer = setTimeout(
              () => reject(new Error('Clock update and owner renewal exceeded 3 seconds')),
              3000
            );
          })
        ]);
        assert.equal(renewed.kind, 'applied');
        assert.equal((await read(f.location, 'bulk/0000')).kind, 'missing');
      } finally {
        clearTimeout(timer);
      }
    } finally {
      await release();
    }
    const applied = await operation;
    assert.equal(applied.kind, 'applied');
    assert.equal(applied.putVersions.length, 2048);
    assert.equal(applied.storeNow.getTime(), Number(initialClock));
  }
);

check('PostgreSQL failed conditions do not advance the sequence', async (f) => {
  await write(f.location, [put('key')]);
  const query = () => f.sql.query(`SELECT last_value,is_called FROM ${f.versions}`);
  const before = await query();
  assert.equal(
    (await write(f.location, [put('marker')], [{ kind: 'missing', key: key('key') }])).kind,
    'conflict'
  );
  assert.deepEqual((await query()).rows, before.rows);
  assert.equal((await read(f.location, 'marker')).kind, 'missing');
});

check('PostgreSQL reports unavailable and corrupt Store clocks as failure', async (f) => {
  await f.advanceClock(9_223_372_036_855n - initialClock);
  await assert.rejects(read(f.location, 'x'), failure);
  await f.sql.query(`DELETE FROM ${f.clock}`);
  await assert.rejects(read(f.location, 'x'), failure);
  await assert.rejects(write(f.location, []), failure);
  await assert.rejects(f.location.scan({ prefix: '', limit: 1 }), failure);
  await assert.rejects(f.relocation.read(key('x')), failure);
});

check(
  'PostgreSQL uses Store clock rather than local wall time and rejects expiry overflow',
  async (f, t) => {
    t.mock.method(Date, 'now', () => 0);
    const result = await write(f.location, [put('x', 'x', 10)]);
    assert.equal(result.storeNow.getTime(), Number(initialClock));
    assert.equal(
      (await read(f.location, 'x')).value.expiresAt.getTime(),
      Number(initialClock + 10n)
    );
    await assert.rejects(write(f.location, [put('invalid', 'x', Number(MAX_TIME_MS))]), RangeError);
    assert.equal((await read(f.location, 'invalid')).kind, 'missing');
    await f.advanceClock(11);
    assert.equal((await read(f.location, 'x')).kind, 'missing');
  }
);

check('PostgreSQL rejects all operations on a read-only server session', async (f) => {
  const endpoint = new URL(f.endpoint);
  endpoint.searchParams.set('options', '-c default_transaction_read_only=on');
  const location = f.createLocation(endpoint.href);
  const relocation = f.createRelocation(endpoint.href);
  await assert.rejects(read(location, 'x'), failure);
  await assert.rejects(write(location, []), failure);
  await assert.rejects(location.scan({ prefix: '', limit: 1 }), failure);
  await assert.rejects(relocation.read(key('x')), failure);
  await assert.rejects(relocation.put(key('x'), Buffer.from('x'), 1000), failure);
  await assert.rejects(relocation.renew(key('x'), 1000), failure);
  await assert.rejects(relocation.delete(key('x')), failure);
});

check(
  'PostgreSQL limits snapshots and preserves the longest cursor within its bound',
  async (f) => {
    const prefix = 'x'.repeat(1023);
    await write(f.location, [put(prefix + 'a'), put(prefix + 'b')]);
    const first = { prefix, limit: 1 };
    const snapshots = await Promise.all(Array.from({ length: 4 }, () => f.location.scan(first)));
    for (const snapshot of snapshots) {
      assert.equal(snapshot.kind, 'page');
      assert.ok(Buffer.byteLength(snapshot.value.nextCursor.value) <= 4096);
    }
    await assert.rejects(f.location.scan(first), failure);
    for (const snapshot of snapshots) {
      assert.deepEqual(scanKeys(await scanToEnd(f.location, 1, prefix, snapshot)), [
        prefix + 'a',
        prefix + 'b'
      ]);
    }
    assert.deepEqual(scanKeys(await scanToEnd(f.location, 1, prefix + 'a')), [prefix + 'a']);
  }
);

check('PostgreSQL expires a cursor used by another provider instance', async (f) => {
  await write(f.location, [put('a'), put('b')]);
  const first = await scan(f.location, 1);
  assert.equal(first.kind, 'page');
  const cursor = first.value.nextCursor;
  assert.ok(cursor);
  assert.equal((await scan(f.createLocation(), 1, cursor)).kind, 'expired');
  assert.deepEqual(scanKeys(await scanToEnd(f.location, 1, '', first)), ['a', 'b']);
});

check('PostgreSQL closes expired snapshots after five monotonic minutes', async (f, t) => {
  const name = uniqueName('expiring-snapshot');
  const store = f.createLocation(appEndpoint(f.endpoint, name));
  await write(store, [put('a'), put('b')]);
  const original = performance.now.bind(performance);
  let elapsed = 0;
  t.mock.method(performance, 'now', () => original() + elapsed);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  try {
    const first = await store.scan({ prefix: '', limit: 1 });
    assert.ok(await waiting(f.sql, name, 'ClientRead'));
    elapsed += 300001;
    t.mock.timers.tick(300001);
    const second = await store.scan({ prefix: '', limit: 1, cursor: first.value.nextCursor });
    assert.equal(second.kind, 'expired');
    await waitFor(async () => !(await waiting(f.sql, name, 'ClientRead')));
  } finally {
    t.mock.timers.reset();
  }
});

check('PostgreSQL reports Expired for a disconnected snapshot', async (f) => {
  const name = uniqueName('disconnected-snapshot');
  const store = f.createLocation(appEndpoint(f.endpoint, name));
  await write(store, [put('a'), put('b')]);
  const page = await store.scan({ prefix: '', limit: 1 });
  const pid = await waiting(f.sql, name, 'ClientRead');
  assert.ok(pid);
  await f.sql.query('SELECT pg_terminate_backend($1)', [pid]);
  assert.equal(
    (await store.scan({ prefix: '', limit: 1, cursor: page.value.nextCursor })).kind,
    'expired'
  );
});

check('PostgreSQL scan advances through more than 1,000 expired rows', async (f) => {
  const batch = Array.from({ length: 1100 }, (_, i) =>
    put(`old/${String(i).padStart(4, '0')}`, 'x', 1)
  );
  await write(f.location, [...batch, put('old/z')]);
  await f.advanceClock(2);
  assert.deepEqual(scanKeys(await scanToEnd(f.location, 1000, 'old/')), ['old/z']);
});

check('PostgreSQL cancels an in-flight query on deadline and drains disposal', async (f) => {
  const release = await blockMutation(f);
  const name = uniqueName('deadline');
  const store = f.createLocation(appEndpoint(f.endpoint, name), 1000);
  const rejected = assert.rejects(write(store, [put('bulk/cancel')]), failure);
  try {
    await waitFor(() => waiting(f.sql, name, 'advisory', 'INSERT INTO %'));
    const disposal = store.dispose();
    assert.equal(store.dispose(), disposal);
    await assert.rejects(read(store, 'new'), failure);
    await rejected;
    await waitFor(async () => !(await waiting(f.sql, name, 'advisory')));
    await disposal;
    assert.equal((await read(f.location, 'bulk/cancel')).kind, 'missing');
  } finally {
    await release();
  }
});

test('PostgreSQL deadline bounds connection startup and disposal closes the pending socket', async (t) => {
  let connected;
  let closed;
  const ready = new Promise((resolve) => {
    connected = resolve;
  });
  const disconnected = new Promise((resolve) => {
    closed = resolve;
  });
  const sockets = new Set();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.on('data', () => {});
    socket.once('close', () => {
      sockets.delete(socket);
      closed();
    });
    connected();
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  t.after(async () => {
    for (const socket of sockets) socket.destroy();
    await new Promise((resolve) => server.close(resolve));
  });
  const store = new provider.ZLinkPostgresqlLocationStore({
    connectionString: `postgresql://127.0.0.1:${server.address().port}/store`,
    namespace: 'pending',
    operationTimeoutMs: 500
  });
  const rejected = assert.rejects(read(store, 'key'), failure);
  await ready;
  await rejected;
  await store.dispose();
  await disconnected;
});

check('PostgreSQL dispose waits for a submitted operation to complete', async (f) => {
  const release = await blockMutation(f);
  const name = uniqueName('dispose');
  const store = f.createLocation(appEndpoint(f.endpoint, name));
  const pending = write(store, [put('bulk/complete')]);
  let disposal;
  try {
    await waitFor(() => waiting(f.sql, name, 'advisory', 'INSERT INTO %'));
    disposal = store.dispose();
    await assert.rejects(read(store, 'new'), failure);
  } finally {
    await release();
  }
  assert.equal((await pending).kind, 'applied');
  await disposal;
});

check('PostgreSQL handles clock and expiry corruption without returning Missing', async (f) => {
  await write(f.location, [put('x')]);
  await f.sql.query(`UPDATE ${f.records} SET expires_ms=-1`);
  await assert.rejects(read(f.location, 'x'), failure);
});

check(
  'PostgreSQL operation latency uses the public read, write, scan and relocation paths',
  async (f, t) => {
    const started = performance.now();
    for (let i = 0; i < 10; i++) {
      assert.equal((await write(f.location, [put('key')])).kind, 'applied');
      assert.equal((await read(f.location, 'key')).kind, 'found');
      assert.equal((await f.location.scan({ prefix: 'key', limit: 1 })).kind, 'page');
      assert.equal(
        (await f.relocation.put(key('blob'), Buffer.from('value'), 60000)).kind,
        i === 0 ? 'stored' : 'alreadyStored'
      );
      assert.equal((await f.relocation.read(key('blob'))).kind, 'found');
    }
    t.diagnostic(`50 operations in ${(performance.now() - started).toFixed(1)} ms`);
  }
);
