import { randomUUID } from 'node:crypto';
import { DatabaseError } from 'pg';
import type {
  ZLinkStoreKey,
  ZLinkStoreScanCursor,
  ZLinkStoreScanItem,
  ZLinkStoreScanRequest,
  ZLinkStoreScanResult
} from '@zlink-systems/framework';
import { untilAbort } from './connection';
import type { Session, StoreConnection } from './connection';
import { framework } from './framework-internal';
import { date, failure, readRecord, recordValue, repeatableReadOnly } from './storage-format';
import type { DatabaseRecord } from './storage-format';

const snapshotLifetime = 5 * 60 * 1000;
const maxSnapshots = 4;
const maxFetchRows = 64;
const expired = { kind: 'expired' } as const;

interface Snapshot {
  readonly prefix: string;
  readonly expires: number;
  readonly timer: ReturnType<typeof setTimeout>;
  session?: Session;
  now?: bigint;
  pending: Promise<unknown>;
}

function upperBound(prefix: Buffer): Buffer | undefined {
  const upper = Buffer.from(prefix);
  for (let i = upper.length - 1; i >= 0; i--) {
    if (upper[i] !== 255) {
      upper[i]++;
      return upper.subarray(0, i + 1);
    }
  }
  return undefined;
}

export class Snapshots {
  private readonly entries = new Map<string, Snapshot>();

  constructor(private readonly store: StoreConnection) {}

  async scan(
    { prefix, cursor, limit }: ZLinkStoreScanRequest,
    bytes: Buffer,
    started: number,
    signal: AbortSignal
  ): Promise<ZLinkStoreScanResult> {
    if (cursor === undefined) {
      for (const [id, entry] of this.entries) {
        if (entry.expires <= performance.now() || entry.session?.isClosed() === true)
          this.closeEntry(id);
      }
      if (this.entries.size >= maxSnapshots) throw failure();
      const id = randomUUID().replaceAll('-', '');
      const expires = started + snapshotLifetime;
      const timer = setTimeout(() => this.closeEntry(id), Math.max(0, expires - performance.now()));
      timer.unref();
      const entry: Snapshot = { prefix, expires, timer, pending: Promise.resolve() };
      this.entries.set(id, entry);
      try {
        const session = await this.store.acquire(signal);
        if (!this.entries.has(id)) {
          session.release(true);
          return expired;
        }
        entry.session = session;
        await this.store.checkPrimary(session, signal);
        await session.query(signal, repeatableReadOnly);
        entry.now = await this.store.now(session, signal);
        return await this.page(id, entry, bytes, Buffer.alloc(0), limit, signal);
      } catch (error) {
        this.closeEntry(id);
        throw error;
      }
    }
    const split = cursor.value.indexOf(':');
    if (split < 0) return expired;
    const id = cursor.value.slice(0, split);
    const encoded = cursor.value.slice(split + 1);
    const last = Buffer.from(encoded, 'base64');
    if (
      last.length === 0 ||
      last.toString('base64') !== encoded ||
      last.length > framework.ZLINK_PROVIDER_MAX_KEY_BYTES
    ) {
      return expired;
    }
    const entry = this.entries.get(id);
    if (entry === undefined || entry.prefix !== prefix) return expired;
    const page = entry.pending.then(async () => {
      signal.throwIfAborted();
      return await this.page(id, entry, bytes, last, limit, signal);
    });
    entry.pending = page.then(
      () => undefined,
      () => undefined
    );
    return await untilAbort(page, signal);
  }

  private async page(
    id: string,
    entry: Snapshot,
    prefix: Buffer,
    last: Buffer,
    limit: number,
    signal: AbortSignal
  ): Promise<ZLinkStoreScanResult> {
    const session = entry.session!;
    const now = entry.now!;
    if (entry.expires <= performance.now() || session.isClosed() || !this.entries.has(id)) {
      this.closeEntry(id);
      return expired;
    }
    const upper = upperBound(prefix);
    let position = last;
    let size = 0;
    const page = { more: false };
    const items: ZLinkStoreScanItem[] = [];
    try {
      const sql =
        `SELECT key,value,version,expires_ms FROM ${this.store.records} WHERE namespace=$1 AND key>=$2 AND key>$3` +
        (upper === undefined ? ' ORDER BY key LIMIT $4' : ' AND key<$4 ORDER BY key LIMIT $5');
      const fetchLimit = Math.min(limit + 1, maxFetchRows);
      for (;;) {
        let count = 0;
        const parameters =
          upper === undefined
            ? [this.store.namespace, prefix, position, fetchLimit]
            : [this.store.namespace, prefix, position, upper, fetchLimit];
        await session.rows<DatabaseRecord & { key: Buffer }>(signal, sql, parameters, (row) => {
          if (page.more) return;
          count++;
          const record = readRecord(row);
          const name = row.key.toString('utf8');
          if (!row.key.equals(textKey(name))) throw failure();
          if (record.expires === undefined || record.expires > now) {
            const itemSize =
              row.key.length + Buffer.byteLength(record.version, 'utf8') + row.value.length;
            if (
              items.length === limit ||
              size + itemSize > framework.ZLINK_PROVIDER_MAX_ENCODED_PAGE_BYTES
            ) {
              page.more = true;
              return;
            }
            items.push({ key: { value: name } as ZLinkStoreKey, value: recordValue(record, now) });
            size += itemSize;
          }
          position = row.key;
        });
        if (page.more || count < fetchLimit) break;
      }
      if (entry.expires <= performance.now()) {
        this.closeEntry(id);
        return expired;
      }
      if (!page.more) {
        await session.query(signal, 'ROLLBACK');
        this.closeEntry(id, false);
      }
      const nextCursor = page.more
        ? ({ value: `${id}:${position.toString('base64')}` } as ZLinkStoreScanCursor)
        : undefined;
      return { kind: 'page', value: { items, nextCursor, storeNow: date(now) } };
    } catch (error) {
      const disconnected =
        error instanceof DatabaseError &&
        (error.code?.startsWith('08') === true ||
          ['57P01', '57P02', '57P03'].includes(error.code ?? ''));
      const closed = session.isClosed();
      this.closeEntry(id);
      signal.throwIfAborted();
      if (closed || disconnected) return expired;
      throw error;
    }
  }

  private closeEntry(id: string, discard = true): void {
    const entry = this.entries.get(id);
    if (entry === undefined) return;
    this.entries.delete(id);
    clearTimeout(entry.timer);
    entry.session?.release(discard);
  }

  close(): void {
    for (const id of this.entries.keys()) this.closeEntry(id);
  }
}

function textKey(name: string): Buffer {
  const bytes = Buffer.from(name);
  if (bytes.length < 1 || bytes.length > framework.ZLINK_PROVIDER_MAX_KEY_BYTES) throw failure();
  return bytes;
}
