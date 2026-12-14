const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const {
  ZLinkPostgresqlLocationStore,
  ZLinkPostgresqlRelocationStore
} = require('../../../packages/framework-locations-postgresql/dist');

const connectionString = process.env.ZLINK_POSTGRESQL_CONNECTION_STRING;
const initialClock = 1700000000000n;

// ZLINK_REQUIRE_PG=1 (CI) turns a missing connection into a failure; without it local runs skip.
function hasConnection(t, endpoint) {
  if (endpoint) return true;
  const reason = 'ZLINK_POSTGRESQL_CONNECTION_STRING is required for PostgreSQL tests';
  if (process.env.ZLINK_REQUIRE_PG === '1') {
    throw new Error(`${reason} when ZLINK_REQUIRE_PG=1`);
  }
  t.skip(reason);
  return false;
}

function uniqueName(purpose) {
  const label = purpose
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '_')
    .slice(0, 24);
  return `${label}_${randomUUID().replaceAll('-', '')}`;
}

async function postgresqlFixture(
  t,
  { schema = uniqueName(t.name), endpoint = connectionString, dropSchema = true } = {}
) {
  if (!hasConnection(t, endpoint)) return;
  const sql = new Pool({ connectionString: endpoint });
  const namespace = uniqueName(t.name);
  const identifier = `"${schema.replaceAll('"', '""')}"`;
  const clock = `${identifier}.zlink_store_clock`;
  const records = `${identifier}.zlink_location_record`;
  const blobs = `${identifier}.zlink_relocation_blob`;
  const versions = `${identifier}.zlink_location_version`;
  const stores = [];
  let created = false;
  const create =
    (Store) =>
    (connectionString = endpoint, operationTimeoutMs) => {
      const store = new Store({ connectionString, schema, namespace, operationTimeoutMs });
      stores.push(store);
      return store;
    };
  const createLocation = create(ZLinkPostgresqlLocationStore);
  const createRelocation = create(ZLinkPostgresqlRelocationStore);
  t.after(async () => {
    try {
      await Promise.all(stores.map((store) => store.dispose()));
      if (dropSchema && created) await sql.query(`DROP SCHEMA IF EXISTS ${identifier} CASCADE`);
    } finally {
      await sql.end();
    }
  });
  await sql.query(`
    CREATE SCHEMA ${identifier};
    CREATE TABLE ${clock} (namespace text PRIMARY KEY, now_ms bigint NOT NULL, clock_revision bigint NOT NULL);
    CREATE TABLE ${records} (
      namespace text NOT NULL, key bytea NOT NULL, value bytea NOT NULL,
      version bigint NOT NULL, expires_ms bigint NULL, PRIMARY KEY (namespace,key)
    );
    CREATE INDEX zlink_location_record_expiry ON ${records}(namespace,expires_ms) WHERE expires_ms IS NOT NULL;
    CREATE TABLE ${blobs} (
      namespace text NOT NULL, reference bytea NOT NULL, payload bytea NOT NULL,
      expires_ms bigint NOT NULL, PRIMARY KEY (namespace,reference)
    );
    CREATE INDEX zlink_relocation_blob_expiry ON ${blobs}(namespace,expires_ms);
    CREATE SEQUENCE ${versions} AS bigint MINVALUE 1 NO CYCLE;
  `);
  created = true;
  await sql.query(`INSERT INTO ${clock} VALUES ($1,$2,1)`, [namespace, initialClock]);
  async function advanceClock(milliseconds) {
    await sql.query(
      `UPDATE ${clock} SET now_ms=now_ms+$2,clock_revision=clock_revision+1 WHERE namespace=$1`,
      [namespace, milliseconds]
    );
  }
  async function advanceClockTo(target) {
    await sql.query(
      `UPDATE ${clock} SET now_ms=$2,clock_revision=clock_revision+1 WHERE namespace=$1`,
      [namespace, target]
    );
  }
  const location = createLocation();
  const relocation = createRelocation();
  return {
    location,
    async atStoreTime(now, apply) {
      await advanceClockTo(now);
      return apply({ location, relocation });
    },
    createLocation,
    relocation,
    createRelocation,
    sql,
    clock,
    records,
    blobs,
    versions,
    namespace,
    identifier,
    endpoint,
    responseMarker: () => Buffer.from('COMMIT\0'),
    advanceClock,
    advanceClockTo,
    async atRelocationExpiry(expiresAt, apply, reference) {
      await advanceClockTo(expiresAt.getTime());
      const result = await apply(relocation, reference);
      assert.deepEqual(result.storeNow, expiresAt);
      return result;
    }
  };
}

module.exports = { postgresqlFixture, initialClock, uniqueName };
