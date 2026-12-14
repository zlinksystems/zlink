import type {
  ZLinkLocationStore,
  ZLinkStoreKey,
  ZLinkStoreReadResult,
  ZLinkStoreScanRequest,
  ZLinkStoreScanResult,
  ZLinkStoreVersion,
  ZLinkStoreWriteRequest,
  ZLinkStoreWriteResult
} from '@zlink-systems/framework';
import { StoreConnection, commit, rollback } from './connection';
import type { Session } from './connection';
import type { ZLinkPostgresqlLocationOptions } from './options';
import { framework } from './framework-internal';
import { Snapshots } from './scan';
import {
  acquireLocks,
  date,
  failure,
  lockNumber,
  primaryPredicate,
  time,
  version,
  readCommitted,
  readRecord,
  recordValue
} from './storage-format';

import type { DatabaseRecord, RecordRow } from './storage-format';

type ClockRow = { now_ms: string };
const retry = Symbol('condition expired');

export class ZLinkPostgresqlLocationStore implements ZLinkLocationStore {
  readonly #store: StoreConnection;
  readonly #snapshots: Snapshots;

  constructor(options: ZLinkPostgresqlLocationOptions) {
    this.#store = new StoreConnection(options);
    this.#snapshots = new Snapshots(this.#store);
  }

  dispose(): Promise<void> {
    return this.#store.dispose(() => this.#snapshots.close());
  }

  async read(key: ZLinkStoreKey, signal?: AbortSignal): Promise<ZLinkStoreReadResult> {
    framework.storeKeySize(key.value);
    const bytes = Buffer.from(key.value);
    const store = this.#store;
    return await store.run(signal, (deadline) =>
      store.withSession(deadline, async (session) => {
        const { rows } = await session.query<
          ClockRow & (DatabaseRecord | { value: null; expires_ms: null })
        >(
          deadline,
          `SELECT c.now_ms,r.value,r.version,r.expires_ms FROM ${store.clock} c LEFT JOIN ${store.records} r ON r.namespace=c.namespace AND r.key=$1 WHERE c.namespace=$2 AND ${primaryPredicate}`,
          bytes,
          store.namespace
        );
        const row = rows.at(0);
        if (row === undefined) return store.rejectObservation(session);
        const now = time(row.now_ms);
        const expires = row.expires_ms === null ? undefined : time(row.expires_ms);
        if (row.value === null || (expires !== undefined && expires <= now)) {
          return { kind: 'missing', storeNow: date(now) };
        }
        return { kind: 'found', value: recordValue(readRecord(row), now) };
      })
    );
  }

  async write(
    request: ZLinkStoreWriteRequest,
    signal?: AbortSignal
  ): Promise<ZLinkStoreWriteResult> {
    const keys = framework.validateStoreWriteRequest(request);
    const encodedKeys = new Map(Array.from(keys, (key) => [key, Buffer.from(key)]));
    return await this.#store.run(signal, (deadline) =>
      this.#store.withSession(deadline, (session) =>
        write(this.#store, session, deadline, request, encodedKeys)
      )
    );
  }

  async scan(request: ZLinkStoreScanRequest, signal?: AbortSignal): Promise<ZLinkStoreScanResult> {
    framework.validateStoreScanRequest(request);
    const prefix = Buffer.from(request.prefix);
    const started = performance.now();
    return await this.#store.run(signal, (deadline) =>
      this.#snapshots.scan(request, prefix, started, deadline)
    );
  }
}

async function write(
  store: StoreConnection,
  session: Session,
  signal: AbortSignal,
  request: ZLinkStoreWriteRequest,
  keys: ReadonlyMap<string, Buffer>
): Promise<ZLinkStoreWriteResult> {
  await store.checkPrimary(session, signal);
  const locks = Array.from(
    new Set(Array.from(keys.values(), (key) => lockNumber(store.namespace, key)))
  ).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  let replaying = false;
  for (;;) {
    if (replaying && signal.aborted) throw failure();
    let result: ZLinkStoreWriteResult | typeof retry;
    try {
      result = await session.transaction<ZLinkStoreWriteResult | typeof retry>(
        signal,
        readCommitted,
        async () => {
          if (locks.length > 0) await session.query(signal, acquireLocks, locks);
          const { now, rows } = await readForWrite(store, session, signal, keys);
          const storeNow = date(now);
          const writeExpiries = framework.storeWriteExpiries(request.mutations, Number(now));
          const live = (name: string) => {
            const row = rows.get(name);
            return row !== undefined && (row.expires === undefined || row.expires > now)
              ? row
              : undefined;
          };
          const counter = (name: string) => framework.readStoreCounter(live(name)?.value);
          const corrupt = () =>
            rollback({ kind: 'corrupt' as const, storeNow, putVersions: [] as const });
          const conditionExpiries: bigint[] = [];
          for (const condition of request.conditions) {
            let matches;
            if (condition.kind === 'sumAtMost') {
              matches = framework.sumStoreCounters(condition, counter);
              if (matches === undefined) return corrupt();
            } else {
              const row = live(condition.key.value);
              switch (condition.kind) {
                case 'missing':
                  matches = row === undefined;
                  break;
                case 'version':
                  matches = row?.version === condition.expected.value;
                  break;
                case 'value':
                  matches = row?.value.equals(condition.expected) ?? false;
                  break;
              }
              if (row?.expires !== undefined) conditionExpiries.push(row.expires);
            }
            if (!matches) return rollback({ kind: 'conflict', storeNow });
          }
          const putKeys: Buffer[] = [];
          const putValues: Uint8Array[] = [];
          const putExpiries: bigint[] = [];
          const deleteKeys: Buffer[] = [];
          for (const mutation of request.mutations) {
            const key = keys.get(mutation.key.value)!;
            if (mutation.kind === 'delete') {
              deleteKeys.push(key);
            } else {
              const bytes =
                mutation.kind === 'put'
                  ? mutation.bytes
                  : framework.addStoreCounter(counter(mutation.key.value), mutation.delta);
              if (bytes === undefined) return corrupt();
              putKeys.push(key);
              putValues.push(bytes);
              putExpiries.push(BigInt(writeExpiries?.get(mutation.key.value) ?? -1));
            }
          }
          let putVersions: { key: ZLinkStoreKey; version: ZLinkStoreVersion }[] = [];
          if (putKeys.length > 0) {
            const { rows } = await session.query<{ key: Buffer; version: string }>(
              signal,
              `INSERT INTO ${store.records}(namespace,key,value,version,expires_ms) ` +
                'SELECT $1,key,value,nextval($2::regclass),NULLIF(expiry,-1) ' +
                'FROM unnest($3::bytea[],$4::bytea[],$5::bigint[]) AS input(key,value,expiry) ' +
                'ON CONFLICT(namespace,key) DO UPDATE SET value=EXCLUDED.value,version=EXCLUDED.version,expires_ms=EXCLUDED.expires_ms RETURNING key,version',
              store.namespace,
              store.versions,
              putKeys,
              putValues,
              putExpiries
            );
            if (rows.length !== putKeys.length) throw failure();
            putVersions = rows.map((row) => ({
              key: { value: row.key.toString('utf8') } as ZLinkStoreKey,
              version: { value: version(row.version) } as ZLinkStoreVersion
            }));
          }
          if (deleteKeys.length > 0) {
            await session.query(
              signal,
              `DELETE FROM ${store.records} WHERE namespace=$1 AND key=ANY($2::bytea[])`,
              store.namespace,
              deleteKeys
            );
          }
          const appliedNow = await store.now(session, signal, ' FOR SHARE');
          if (conditionExpiries.some((expires) => expires <= appliedNow)) return rollback(retry);
          return commit({ kind: 'applied', putVersions, storeNow });
        }
      );
    } catch (error) {
      if (replaying && signal.aborted) throw failure();
      throw error;
    }
    if (result !== retry) return result;
    replaying = true;
  }
}

async function readForWrite(
  store: StoreConnection,
  session: Session,
  signal: AbortSignal,
  keys: ReadonlyMap<string, Buffer>
): Promise<{ now: bigint; rows: Map<string, RecordRow> }> {
  const rows = new Map<string, RecordRow>();
  if (keys.size === 0) return { now: await store.now(session, signal), rows };
  const parameters = Array.from(keys, (_, i) => `($${i + 1}::bytea)`).join(',');
  const { rows: observed } = await session.query<
    ClockRow & (DatabaseRecord | { value: null }) & { key: Buffer }
  >(
    signal,
    `WITH keys(key) AS (VALUES ${parameters}) SELECT c.now_ms,k.key,r.value,r.version,r.expires_ms FROM ${store.clock} c CROSS JOIN keys k LEFT JOIN ${store.records} r ON r.namespace=c.namespace AND r.key=k.key WHERE c.namespace=$${keys.size + 1}`,
    ...keys.values(),
    store.namespace
  );
  const first = observed.at(0);
  if (first === undefined) throw failure();
  const now = time(first.now_ms);
  for (const row of observed) {
    if (row.value !== null) rows.set(row.key.toString('utf8'), readRecord(row));
  }
  return { now, rows };
}
