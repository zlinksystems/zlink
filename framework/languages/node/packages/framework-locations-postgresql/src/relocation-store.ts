import type {
  ZLinkBlobPutResult,
  ZLinkBlobReadResult,
  ZLinkBlobReference,
  ZLinkBlobRenewResult,
  ZLinkRelocationStore
} from '@zlink-systems/framework';
import { StoreConnection, commit, rollback, storeTimes } from './connection';
import type { Session } from './connection';
import type { ZLinkPostgresqlLocationOptions } from './options';
import { framework } from './framework-internal';
import { date, failure, primaryPredicate, readCommitted, time } from './storage-format';

const retry = Symbol('blob changed before commit');
const checkPrimary = ` AND ${primaryPredicate}`;
const referenceBytes = (reference: ZLinkBlobReference) =>
  Buffer.from(framework.validateBlobReference(reference));

export class ZLinkPostgresqlRelocationStore implements ZLinkRelocationStore {
  readonly #store: StoreConnection;

  constructor(options: ZLinkPostgresqlLocationOptions) {
    this.#store = new StoreConnection(options);
  }

  dispose(): Promise<void> {
    return this.#store.dispose();
  }

  async put(
    reference: ZLinkBlobReference,
    payload: Uint8Array,
    retentionMs: number,
    signal?: AbortSignal
  ): Promise<ZLinkBlobPutResult> {
    const key = referenceBytes(reference);
    if (!(payload instanceof Uint8Array)) throw new TypeError('Relocation blob must be bytes.');
    if (payload.byteLength > framework.ZLINK_RELOCATION_MAX_ENCODED_BLOB_BYTES)
      throw new RangeError('Relocation blob exceeds its bound.');
    const duration = framework.roundStoreRetentionMs(retentionMs);
    return await this.#run(signal, (session, deadline) =>
      this.#put(session, deadline, key, payload, duration)
    );
  }

  async read(reference: ZLinkBlobReference, signal?: AbortSignal): Promise<ZLinkBlobReadResult> {
    const key = referenceBytes(reference);
    const store = this.#store;
    return await this.#run(signal, (session, deadline) =>
      session.transaction<ZLinkBlobReadResult>(deadline, readCommitted, async () => {
        const { rows } = await session.query<{
          now_ms: string;
          payload: Buffer | null;
          expires_ms: string | null;
        }>(
          deadline,
          `SELECT c.now_ms,b.payload,b.expires_ms FROM ${store.clock} c LEFT JOIN ${store.blobs} b ON b.namespace=c.namespace AND b.reference=$1 WHERE c.namespace=$2 AND ${primaryPredicate}`,
          key,
          store.namespace
        );
        const row = rows.at(0);
        if (row === undefined) return store.rejectObservation(session);
        const now = time(row.now_ms);
        const expires = row.expires_ms === null ? undefined : time(row.expires_ms);
        if (row.payload === null || expires === undefined || expires <= now) {
          return rollback({ kind: 'missing', storeNow: date(now) });
        }
        if (row.payload.length > framework.ZLINK_RELOCATION_MAX_ENCODED_BLOB_BYTES) throw failure();
        return rollback({ kind: 'found', bytes: row.payload, ...storeTimes(now, expires) });
      })
    );
  }

  async renew(
    reference: ZLinkBlobReference,
    retentionMs: number,
    signal?: AbortSignal
  ): Promise<ZLinkBlobRenewResult> {
    const key = referenceBytes(reference);
    const duration = framework.roundStoreRetentionMs(retentionMs);
    return await this.#run(signal, (session, deadline) =>
      this.#renew(session, deadline, key, duration)
    );
  }

  async delete(reference: ZLinkBlobReference, signal?: AbortSignal): Promise<void> {
    const key = referenceBytes(reference);
    const store = this.#store;
    await this.#run(signal, (session, deadline) =>
      session.transaction(deadline, readCommitted, async () => {
        await store.now(session, deadline, checkPrimary);
        await session.query(
          deadline,
          `DELETE FROM ${store.blobs} WHERE namespace=$1 AND reference=$2`,
          store.namespace,
          key
        );
        return commit(undefined);
      })
    );
  }

  async #run<T>(
    signal: AbortSignal | undefined,
    work: (session: Session, deadline: AbortSignal) => Promise<T>
  ): Promise<T> {
    return await this.#store.run(signal, (deadline) =>
      this.#store.withSession(deadline, (session) => work(session, deadline))
    );
  }

  async #put(
    session: Session,
    signal: AbortSignal,
    key: Buffer,
    payload: Uint8Array,
    duration: number
  ): Promise<ZLinkBlobPutResult> {
    const store = this.#store;
    for (;;) {
      const result = await session.transaction<ZLinkBlobPutResult | typeof retry>(
        signal,
        readCommitted,
        async () => {
          const now = await store.now(session, signal, checkPrimary);
          const expires = BigInt(framework.storeExpiryMs(Number(now), duration));
          const inserted = await session.query(
            signal,
            `INSERT INTO ${store.blobs}(namespace,reference,payload,expires_ms) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`,
            store.namespace,
            key,
            payload,
            expires
          );
          if (inserted.rowCount === 1)
            return commit({ kind: 'stored', ...storeTimes(now, expires) });
          const { rows } = await session.query<{ payload: Buffer; expires_ms: string }>(
            signal,
            `SELECT payload,expires_ms FROM ${store.blobs} WHERE namespace=$1 AND reference=$2 FOR UPDATE`,
            store.namespace,
            key
          );
          const row = rows.at(0);
          if (row === undefined) return rollback(retry);
          const original = time(row.expires_ms);
          if (original > now && !row.payload.equals(payload)) {
            return rollback({ kind: 'conflict', storeNow: date(now) });
          }
          if (original <= now) {
            await session.query(
              signal,
              `UPDATE ${store.blobs} SET payload=$1,expires_ms=$2 WHERE namespace=$3 AND reference=$4`,
              payload,
              expires,
              store.namespace,
              key
            );
          } else {
            await session.query(
              signal,
              `UPDATE ${store.blobs} SET expires_ms=$1 WHERE namespace=$2 AND reference=$3`,
              expires,
              store.namespace,
              key
            );
          }
          if (original > now && (await store.now(session, signal, ' FOR SHARE')) >= original) {
            return rollback(retry);
          }
          return commit({
            kind: original <= now ? 'stored' : 'alreadyStored',
            ...storeTimes(now, expires)
          });
        }
      );
      if (result !== retry) return result;
    }
  }

  async #renew(
    session: Session,
    signal: AbortSignal,
    key: Buffer,
    duration: number
  ): Promise<ZLinkBlobRenewResult> {
    const store = this.#store;
    for (;;) {
      const result = await session.transaction<ZLinkBlobRenewResult | typeof retry>(
        signal,
        readCommitted,
        async () => {
          const now = await store.now(session, signal, checkPrimary);
          const expires = BigInt(framework.storeExpiryMs(Number(now), duration));
          const { rows } = await session.query<{ expires_ms: string }>(
            signal,
            `SELECT expires_ms FROM ${store.blobs} WHERE namespace=$1 AND reference=$2 FOR UPDATE`,
            store.namespace,
            key
          );
          const row = rows.at(0);
          if (row === undefined) return rollback({ kind: 'missing', storeNow: date(now) });
          const original = time(row.expires_ms);
          if (original <= now) return rollback({ kind: 'missing', storeNow: date(now) });
          await session.query(
            signal,
            `UPDATE ${store.blobs} SET expires_ms=$1 WHERE namespace=$2 AND reference=$3 AND expires_ms>$4`,
            expires,
            store.namespace,
            key,
            now
          );
          if ((await store.now(session, signal, ' FOR SHARE')) >= original) return rollback(retry);
          return commit({ kind: 'renewed', ...storeTimes(now, expires) });
        }
      );
      if (result !== retry) return result;
    }
  }
}
