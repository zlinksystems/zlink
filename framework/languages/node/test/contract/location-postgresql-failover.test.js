const assert = require('node:assert/strict');
const { createServer } = require('node:net');
const { execFile } = require('node:child_process');
const { promisify } = require('node:util');
const test = require('node:test');
const { Pool } = require('pg');
const { postgresqlFixture, uniqueName } = require('./helpers/postgresql-fixture');
const { failure, key, put, read, waitFor, write } = require('./helpers/provider-spi-contract');

const exec = promisify(execFile);
const container = process.env.ZLINK_POSTGRESQL_TEST_CONTAINER;
async function cluster(t) {
  const run = async (...args) =>
    (
      await exec('docker', ['exec', '-u', 'postgres', container, ...args], { timeout: 30000 })
    ).stdout.trim();
  const { stdout } = await exec('docker', [
    'inspect',
    '--format',
    '{{range .NetworkSettings.Networks}}{{.IPAddress}} {{.Gateway}}{{end}}',
    container
  ]);
  const [host, gateway] = stdout.trim().split(/\s+/);
  assert.ok(host && gateway);
  const root = await run('mktemp', '-d', '/tmp/zlink-failover-XXXXXX');
  const primary = `${root}/primary`;
  const standby = `${root}/standby`;
  // Reserve port numbers on the host while PostgreSQL listens in the container's network namespace.
  const reservations = [];
  async function reservePort() {
    const server = createServer();
    await new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen(0, '127.0.0.1', resolve);
    });
    reservations.push(server);
    return server.address().port;
  }
  const ctl = (data, ...args) => run('pg_ctl', '-D', data, '-w', ...args);
  let primaryRunning = false;
  let standbyRunning = false;
  t.after(async () => {
    try {
      if (primaryRunning) await ctl(primary, 'stop', '-m', 'immediate');
      if (standbyRunning) await ctl(standby, 'stop', '-m', 'immediate');
      await run('rm', '-r', root);
    } finally {
      await Promise.all(
        reservations.map((server) => new Promise((resolve) => server.close(resolve)))
      );
    }
  });
  const primaryPort = await reservePort();
  const standbyPort = await reservePort();
  const primaryEndpoint = `postgresql://postgres@${host}:${primaryPort}/postgres`;
  const standbyEndpoint = `postgresql://postgres@${host}:${standbyPort}/postgres`;
  const standbyName = uniqueName('synchronous_standby');
  await run('initdb', '-D', primary, '-A', 'trust', '--no-locale');
  await run(
    'sh',
    '-c',
    'printf "host postgres postgres %s/32 trust\\n" "$1" >> "$2"',
    'pg-hba',
    gateway,
    `${primary}/pg_hba.conf`
  );
  await ctl(
    primary,
    'start',
    '-l',
    `${root}/primary.log`,
    '-o',
    `-p ${primaryPort} -h 0.0.0.0 -k ${root} -c wal_level=replica -c synchronous_commit=remote_apply`
  );
  primaryRunning = true;

  const fixture = await postgresqlFixture(t, { endpoint: primaryEndpoint, dropSchema: false });
  const replica = new Pool({ connectionString: standbyEndpoint });
  replica.on('error', () => {});
  t.after(() => replica.end());
  await run(
    'pg_basebackup',
    '-D',
    standby,
    '-R',
    '-X',
    'stream',
    '-d',
    `host=127.0.0.1 port=${primaryPort} user=postgres application_name=${standbyName}`
  );
  const ensureSynchronous = async () => {
    await waitFor(
      async () =>
        (
          await fixture.sql.query(
            "SELECT 1 FROM pg_stat_replication WHERE application_name=$1 AND sync_state='sync'",
            [standbyName]
          )
        ).rowCount === 1
    );
  };
  async function startStandby() {
    await ctl(
      standby,
      'start',
      '-l',
      `${root}/standby.log`,
      '-o',
      `-p ${standbyPort} -h 0.0.0.0 -k ${root}`
    );
    standbyRunning = true;
  }
  await startStandby();
  await fixture.sql.query(`ALTER SYSTEM SET synchronous_standby_names = '${standbyName}'`);
  await fixture.sql.query('SELECT pg_reload_conf()');
  await ensureSynchronous();
  return {
    ...fixture,
    primaryEndpoint,
    standbyEndpoint,
    replica,
    async stopStandby() {
      await ctl(standby, 'stop', '-m', 'immediate');
      standbyRunning = false;
    },
    async restoreStandby() {
      await startStandby();
      await ensureSynchronous();
    },
    async stopPrimary() {
      await ctl(primary, 'stop', '-m', 'immediate');
      primaryRunning = false;
    },
    async promoteStandby() {
      await ctl(standby, 'promote');
      await replica.query("ALTER SYSTEM SET synchronous_standby_names = ''");
      await replica.query('SELECT pg_reload_conf()');
      await waitFor(
        async () =>
          (await replica.query("SELECT current_setting('synchronous_standby_names') AS standbys"))
            .rows[0].standbys === ''
      );
    }
  };
}

test(
  'PostgreSQL synchronous replication and promotion',
  {
    skip: !container && 'ZLINK_POSTGRESQL_TEST_CONTAINER is required for failover tests',
    timeout: 90000
  },
  async (t) => {
    const f = await cluster(t);
    f.sql.on('error', () => {});
    let acknowledged;
    let beforeUnknown;

    await t.test('standby rejects all Location and Relocation Store operations', async () => {
      const location = f.createLocation(f.standbyEndpoint);
      const relocation = f.createRelocation(f.standbyEndpoint);
      await assert.rejects(read(location, 'key'), failure);
      await assert.rejects(write(location, [put('key', 'payload')]), failure);
      await assert.rejects(location.scan({ prefix: '', limit: 1 }), failure);
      await assert.rejects(relocation.read(key('key')), failure);
      await assert.rejects(relocation.put(key('key'), Buffer.from('blob'), 60000), failure);
      await assert.rejects(relocation.renew(key('key'), 60000), failure);
      await assert.rejects(relocation.delete(key('key')), failure);
    });

    await t.test('disconnected synchronous standby causes Store failure', async () => {
      await f.stopStandby();
      const primary = f.createLocation(f.primaryEndpoint, 1000);
      await assert.rejects(write(primary, [put('timed-out', 'payload')]), failure);
    });

    await t.test('a timed-out commit can be reconstructed by reading the primary', async () => {
      const observed = await read(f.location, 'timed-out');
      // Spec 08 section 11: the timed-out commit outcome is unknown, so the read must be definitive either way.
      assert.ok(['found', 'missing'].includes(observed.kind), observed.kind);
      if (observed.kind === 'found') {
        assert.equal(Buffer.from(observed.value.bytes).toString(), 'payload');
        assert.match(observed.value.version.value, /^p1:[1-9][0-9]*$/);
      }
      await f.restoreStandby();
    });

    await t.test(
      'primary acknowledges after the synchronous standby applies the commit',
      async () => {
        const result = await write(f.location, [put('acknowledged', 'payload')]);
        assert.equal(result.kind, 'applied');
        acknowledged = result.putVersions[0].version.value;
        const { rows } = await f.replica.query(`SELECT version FROM ${f.records} WHERE key=$1`, [
          Buffer.from('acknowledged')
        ]);
        assert.equal(`p1:${rows[0].version}`, acknowledged);
      }
    );

    await t.test(
      'primary shutdown while COMMIT awaits replay reports an unknown outcome',
      async () => {
        beforeUnknown = (await write(f.location, [put('unknown', 'before')])).putVersions[0].version
          .value;
        await f.replica.query('SELECT pg_wal_replay_pause()');
        await waitFor(
          async () =>
            (await f.replica.query('SELECT pg_get_wal_replay_pause_state() AS state')).rows[0]
              .state === 'paused'
        );
        const endpoint = new URL(f.primaryEndpoint);
        const name = uniqueName('awaiting_replay');
        endpoint.searchParams.set('application_name', name);
        const primary = f.createLocation(endpoint.href, 10000);
        const rejected = assert.rejects(write(primary, [put('unknown', 'after')]), failure);
        try {
          await waitFor(
            async () =>
              (
                await f.sql.query(
                  "SELECT 1 FROM pg_stat_activity WHERE application_name=$1 AND wait_event='SyncRep' AND query='COMMIT'",
                  [name]
                )
              ).rowCount === 1
          );
          await f.stopPrimary();
          await rejected;
        } finally {
          await f.replica.query('SELECT pg_wal_replay_resume()');
        }
        await f.promoteStandby();
      }
    );

    await t.test(
      'reads and versions on the promoted standby reconstruct the unknown commit',
      async () => {
        const promoted = f.createLocation(f.standbyEndpoint);
        const observed = await read(promoted, 'unknown');
        assert.equal(observed.kind, 'found');
        if (observed.value.version.value === beforeUnknown) {
          assert.equal(Buffer.from(observed.value.bytes).toString(), 'before');
        } else {
          assert.equal(Buffer.from(observed.value.bytes).toString(), 'after');
        }
      }
    );

    await t.test(
      'promotion preserves acknowledged versions and advances the sequence',
      async () => {
        const promoted = f.createLocation(f.standbyEndpoint);
        const observed = await read(promoted, 'acknowledged');
        assert.equal(observed.kind, 'found');
        assert.equal(observed.value.version.value, acknowledged);
        const after = await write(promoted, [put('after-promotion', 'payload')]);
        assert.equal(after.kind, 'applied');
        assert.ok(
          BigInt(after.putVersions[0].version.value.slice(3)) > BigInt(acknowledged.slice(3))
        );
      }
    );
  }
);
