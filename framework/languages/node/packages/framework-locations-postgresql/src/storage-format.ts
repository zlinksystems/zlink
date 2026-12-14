import type { ZLinkStoreValue, ZLinkStoreVersion } from '@zlink-systems/framework';
import { framework } from './framework-internal';
import { createHash } from 'node:crypto';

export const readCommitted = 'BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED';
export const repeatableReadOnly = 'BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY';
export const primaryPredicate =
  "NOT pg_is_in_recovery() AND current_setting('transaction_read_only')='off'";
export const acquireLocks =
  'SELECT pg_advisory_xact_lock(number) FROM unnest($1::bigint[]) AS locks(number) ORDER BY number';

export function failure(): Error {
  return new Error('PostgreSQL Store failure.');
}

export function time(value: string): bigint {
  const result = BigInt(value);
  if (result < 0n || result > framework.MAX_TIME_MS) throw failure();
  return result;
}

export function date(value: bigint): Date {
  return new Date(parseInt(value.toString(), 10));
}

export function version(value: string): string {
  if (BigInt(value) < 1n) throw failure();
  return `p1:${value}`;
}

export function lockNumber(namespace: string, key: Buffer): bigint {
  return createHash('sha256').update(namespace).update('\0').update(key).digest().readBigInt64BE();
}

export interface DatabaseRecord {
  value: Buffer;
  version: string;
  expires_ms: string | null;
}

export interface RecordRow {
  value: Buffer;
  version: string;
  expires?: bigint;
}

export function readRecord(row: DatabaseRecord): RecordRow {
  if (row.value.length > framework.ZLINK_PROVIDER_MAX_VALUE_BYTES) throw failure();
  return {
    value: row.value,
    version: version(row.version),
    expires: row.expires_ms === null ? undefined : time(row.expires_ms)
  };
}

export function recordValue(row: RecordRow, now: bigint): ZLinkStoreValue {
  return {
    bytes: row.value,
    version: { value: row.version } as ZLinkStoreVersion,
    expiresAt: row.expires === undefined ? undefined : date(row.expires),
    storeNow: date(now)
  };
}
