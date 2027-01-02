import { randomBytes, randomUUID } from 'node:crypto';
import type {
  ZLinkLocationStore,
  ZLinkStoreKey,
  ZLinkStoreReadResult,
  ZLinkStoreScanCursor,
  ZLinkStoreScanRequest,
  ZLinkStoreScanResult,
  ZLinkStoreVersion,
  ZLinkStoreWriteRequest,
  ZLinkStoreWriteResult
} from './Stores';
import {
  ZLINK_PROVIDER_MAX_ENCODED_PAGE_BYTES,
  ZLINK_PROVIDER_MAX_KEY_BYTES,
  ZLINK_PROVIDER_MAX_SCAN_CURSOR_BYTES
} from './Stores';
import {
  roundStoreRetentionMs,
  storeExpiryMs,
  validateStoreScanLimit,
  validateStoreWriteRequest
} from '../../runtime/locations/provider-store-input';
import {
  addStoreCounter,
  readStoreCounter,
  sumStoreCounters
} from '../../runtime/locations/provider-write-request';

const SCAN_RETENTION_MS = 60_000;
const GENERATION_FLOOR_KEY = 'zlink:v12:generation-floor';
const OWNER_COUNTER_KEY = 'zlink:v11:owner-counter';

/** @internal */
export interface ZLinkInMemoryLocationStoreInternalOptions {
  readonly wallClock?: () => number;
  readonly monotonicNs?: () => bigint;
  readonly seedInitialCounters?: boolean;
  readonly nextVersion?: () => ZLinkStoreVersion;
}

/** @internal */
export interface ZLinkInMemoryLocationStoreStats {
  readonly entryCount: number;
  readonly expiryIndexCount: number;
  readonly activeSnapshotCount: number;
}

const internalStatsReaders = new WeakMap<
  ZLinkInMemoryLocationStore,
  () => ZLinkInMemoryLocationStoreStats
>();

/** @internal */
export function getInMemoryLocationStoreStats(
  store: ZLinkInMemoryLocationStore
): ZLinkInMemoryLocationStoreStats {
  const reader = internalStatsReaders.get(store);
  if (reader === undefined) {
    throw new TypeError('Expected a ZLinkInMemoryLocationStore instance.');
  }
  return reader();
}

interface StoredValue {
  readonly bytes: Uint8Array;
  readonly version: ZLinkStoreVersion;
  readonly expiresAtMs?: number;
}

interface ExpiryEntry {
  readonly key: string;
  expiresAtMs: number;
}

interface ScanSnapshot {
  readonly prefix: string;
  readonly items: readonly { readonly key: ZLinkStoreKey; readonly value: StoredValue }[];
  readonly storeNowMs: number;
  readonly expiresAtMs: number;
}

/**
 * Official single-process in-memory Location Store provider (Location Store spec §7.1).
 */
export class ZLinkInMemoryLocationStore implements ZLinkLocationStore {
  private readonly originWallMs: number;
  private readonly originMonotonicNs: bigint;
  private readonly monotonicNs: () => bigint;
  private readonly nextVersion: () => ZLinkStoreVersion;
  private readonly values = new Map<string, StoredValue>();
  private readonly expiryHeap: ExpiryEntry[] = [];
  private readonly expiryIndex = new Map<string, number>();
  private readonly scans = new Map<string, ScanSnapshot>();

  constructor();
  /** @internal */
  constructor(internalOptions?: ZLinkInMemoryLocationStoreInternalOptions);
  constructor(internalOptions: ZLinkInMemoryLocationStoreInternalOptions | undefined = undefined) {
    const wallClock = internalOptions?.wallClock ?? Date.now;
    this.monotonicNs = internalOptions?.monotonicNs ?? process.hrtime.bigint;
    this.originWallMs = wallClock();
    this.originMonotonicNs = this.monotonicNs();
    const versionPrefix = randomBytes(16).toString('hex');
    let sequence = 0n;
    this.nextVersion =
      internalOptions?.nextVersion ?? (() => makeStoreVersion(`${versionPrefix}:${++sequence}`));

    if (internalOptions?.seedInitialCounters ?? true) {
      const initialValue = Math.max(1, Math.trunc(this.originWallMs));
      const initialBytes = Buffer.from(String(initialValue), 'utf8');
      this.values.set(GENERATION_FLOOR_KEY, {
        bytes: initialBytes,
        version: this.nextVersion(),
        expiresAtMs: undefined
      });
      this.values.set(OWNER_COUNTER_KEY, {
        bytes: initialBytes,
        version: this.nextVersion(),
        expiresAtMs: undefined
      });
    }

    internalStatsReaders.set(this, () => ({
      entryCount: this.values.size,
      expiryIndexCount: this.expiryHeap.length,
      activeSnapshotCount: this.scans.size
    }));
  }

  async read(key: ZLinkStoreKey, signal?: AbortSignal): Promise<ZLinkStoreReadResult> {
    validateKey(key);
    signal?.throwIfAborted();
    const nowMs = this.nowMs();
    const storeNow = new Date(nowMs);
    this.removeExpired(nowMs);
    this.removeExpiredSnapshots(nowMs);
    const value = this.values.get(key.value);
    if (value === undefined) return { kind: 'missing', storeNow };
    return {
      kind: 'found',
      value: {
        bytes: Buffer.from(value.bytes),
        version: value.version,
        expiresAt: value.expiresAtMs === undefined ? undefined : new Date(value.expiresAtMs),
        storeNow
      }
    };
  }

  async write(
    request: ZLinkStoreWriteRequest,
    signal?: AbortSignal
  ): Promise<ZLinkStoreWriteResult> {
    validateStoreWriteRequest(request);
    signal?.throwIfAborted();
    const nowMs = this.nowMs();
    const storeNow = new Date(nowMs);
    this.removeExpired(nowMs);
    this.removeExpiredSnapshots(nowMs);

    const counter = (key: string) => readStoreCounter(this.values.get(key)?.bytes);
    for (const condition of request.conditions) {
      if (condition.kind === 'sumAtMost') {
        const matched = sumStoreCounters(condition, counter);
        if (matched === undefined) return { kind: 'corrupt', storeNow, putVersions: [] };
        if (!matched) return { kind: 'conflict', storeNow };
        continue;
      }
      const current = this.values.get(condition.key.value);
      if (condition.kind === 'missing') {
        if (current !== undefined) return { kind: 'conflict', storeNow };
      } else if (condition.kind === 'value') {
        if (
          current === undefined ||
          !Buffer.from(current.bytes).equals(Buffer.from(condition.expected))
        ) {
          return { kind: 'conflict', storeNow };
        }
      } else if (current?.version.value !== condition.expected.value) {
        return { kind: 'conflict', storeNow };
      }
    }

    let added: Map<string, Uint8Array> | undefined;
    for (const mutation of request.mutations) {
      if (mutation.kind !== 'add') continue;
      const bytes = addStoreCounter(counter(mutation.key.value), mutation.delta);
      if (bytes === undefined) return { kind: 'corrupt', storeNow, putVersions: [] };
      added ??= new Map();
      added.set(mutation.key.value, bytes);
    }

    const preparedExpiries: (number | undefined)[] = new Array(request.mutations.length);
    for (let i = 0; i < request.mutations.length; i += 1) {
      const mutation = request.mutations[i];
      if (mutation.kind === 'put' && mutation.retentionMs !== undefined) {
        preparedExpiries[i] = storeExpiryMs(nowMs, roundStoreRetentionMs(mutation.retentionMs));
      }
    }

    const putVersions = [];
    for (let i = 0; i < request.mutations.length; i += 1) {
      const mutation = request.mutations[i];
      if (mutation.kind === 'delete') {
        this.deleteEntry(mutation.key.value);
        continue;
      }
      const version = this.nextVersion();
      this.putEntry(
        mutation.key.value,
        mutation.kind === 'put' ? Buffer.from(mutation.bytes) : added!.get(mutation.key.value)!,
        version,
        preparedExpiries[i]
      );
      putVersions.push({ key: mutation.key, version });
    }
    return { kind: 'applied', putVersions, storeNow };
  }

  async scan(request: ZLinkStoreScanRequest, signal?: AbortSignal): Promise<ZLinkStoreScanResult> {
    requireScanRequest(request);
    signal?.throwIfAborted();
    const nowMs = this.nowMs();
    this.removeExpired(nowMs);
    this.removeExpiredSnapshots(nowMs);

    if (request.cursor !== undefined) {
      const parsed = parseCursor(request.cursor);
      const snapshot = parsed === undefined ? undefined : this.scans.get(parsed[0]);
      if (
        parsed === undefined ||
        snapshot === undefined ||
        snapshot.prefix !== request.prefix ||
        parsed[1] <= 0 ||
        parsed[1] >= snapshot.items.length
      ) {
        return { kind: 'expired' };
      }
      const [snapshotId, offset] = parsed;
      const nextOffset = sliceEnd(snapshot.items, offset, request.limit);
      const selected = snapshot.items.slice(offset, nextOffset);
      const nextCursor =
        nextOffset < snapshot.items.length
          ? makeScanCursor(`${snapshotId}:${nextOffset}`)
          : undefined;
      if (nextCursor === undefined) {
        this.scans.delete(snapshotId);
      }
      const storeNow = new Date(snapshot.storeNowMs);
      return {
        kind: 'page',
        value: {
          items: selected.map((item) => toScanItem(item, storeNow)),
          nextCursor,
          storeNow
        }
      };
    }

    const allItems = [...this.values.entries()]
      .filter(([key]) => key.startsWith(request.prefix))
      .map(([key, value]) => ({ key, value, keyBytes: Buffer.from(key, 'utf8') }))
      .sort((left, right) => Buffer.compare(left.keyBytes, right.keyBytes))
      .map(({ key, value }) => ({ key: makeStoreKey(key), value }));

    const nextOffset = sliceEnd(allItems, 0, request.limit);
    const selected = allItems.slice(0, nextOffset);
    const storeNow = new Date(nowMs);
    const items = selected.map((item) => toScanItem(item, storeNow));
    let nextCursor: ZLinkStoreScanCursor | undefined;
    if (nextOffset < allItems.length) {
      const snapshotId = randomUUID();
      this.scans.set(snapshotId, {
        prefix: request.prefix,
        items: allItems,
        storeNowMs: nowMs,
        expiresAtMs: this.nowMs() + SCAN_RETENTION_MS
      });
      nextCursor = makeScanCursor(`${snapshotId}:${nextOffset}`);
    }
    return {
      kind: 'page',
      value: {
        items,
        nextCursor,
        storeNow
      }
    };
  }

  private nowMs(): number {
    const elapsedNs = this.monotonicNs() - this.originMonotonicNs;
    const elapsedMs =
      elapsedNs >= 0n ? elapsedNs / 1_000_000n : -((-elapsedNs + 999_999n) / 1_000_000n);
    return this.originWallMs + Number(elapsedMs);
  }

  private putEntry(
    key: string,
    bytes: Uint8Array,
    version: ZLinkStoreVersion,
    expiresAtMs: number | undefined
  ): void {
    this.values.set(key, { bytes, version, expiresAtMs });
    if (expiresAtMs === undefined) {
      this.deleteExpiry(key);
    } else {
      this.setExpiry(key, expiresAtMs);
    }
  }

  private deleteEntry(key: string): void {
    if (this.values.delete(key)) {
      this.deleteExpiry(key);
    }
  }

  private setExpiry(key: string, expiresAtMs: number): void {
    const existingIdx = this.expiryIndex.get(key);
    if (existingIdx !== undefined) {
      const entry = this.expiryHeap[existingIdx];
      const previous = entry.expiresAtMs;
      entry.expiresAtMs = expiresAtMs;
      if (expiresAtMs < previous) {
        this.siftUp(existingIdx);
      } else if (expiresAtMs > previous) {
        this.siftDown(existingIdx);
      }
      return;
    }
    const idx = this.expiryHeap.length;
    this.expiryHeap.push({ key, expiresAtMs });
    this.expiryIndex.set(key, idx);
    this.siftUp(idx);
  }

  private deleteExpiry(key: string): void {
    const idx = this.expiryIndex.get(key);
    if (idx === undefined) return;
    this.expiryIndex.delete(key);
    const last = this.expiryHeap.pop()!;
    if (idx < this.expiryHeap.length) {
      this.expiryHeap[idx] = last;
      this.expiryIndex.set(last.key, idx);
      this.siftUp(idx);
      this.siftDown(this.expiryIndex.get(last.key)!);
    }
  }

  private removeExpired(nowMs: number): void {
    while (this.expiryHeap.length > 0 && this.expiryHeap[0].expiresAtMs <= nowMs) {
      const earliest = this.expiryHeap[0];
      this.deleteExpiry(earliest.key);
      this.values.delete(earliest.key);
    }
  }

  private removeExpiredSnapshots(nowMs: number): void {
    for (const [id, snapshot] of this.scans) {
      if (snapshot.expiresAtMs >= nowMs) break;
      this.scans.delete(id);
    }
  }

  private siftUp(idx: number): void {
    while (idx > 0) {
      const parent = (idx - 1) >> 1;
      if (this.expiryHeap[idx].expiresAtMs >= this.expiryHeap[parent].expiresAtMs) break;
      this.swapHeap(idx, parent);
      idx = parent;
    }
  }

  private siftDown(idx: number): void {
    const length = this.expiryHeap.length;
    for (;;) {
      let smallest = idx;
      const left = (idx << 1) + 1;
      const right = left + 1;
      if (
        left < length &&
        this.expiryHeap[left].expiresAtMs < this.expiryHeap[smallest].expiresAtMs
      ) {
        smallest = left;
      }
      if (
        right < length &&
        this.expiryHeap[right].expiresAtMs < this.expiryHeap[smallest].expiresAtMs
      ) {
        smallest = right;
      }
      if (smallest === idx) break;
      this.swapHeap(idx, smallest);
      idx = smallest;
    }
  }

  private swapHeap(i: number, j: number): void {
    const a = this.expiryHeap[i];
    const b = this.expiryHeap[j];
    this.expiryHeap[i] = b;
    this.expiryHeap[j] = a;
    this.expiryIndex.set(b.key, i);
    this.expiryIndex.set(a.key, j);
  }
}

function toScanItem(
  item: { readonly key: ZLinkStoreKey; readonly value: StoredValue },
  storeNow: Date
) {
  return {
    key: item.key,
    value: {
      bytes: Buffer.from(item.value.bytes),
      version: item.value.version,
      expiresAt:
        item.value.expiresAtMs === undefined ? undefined : new Date(item.value.expiresAtMs),
      storeNow
    }
  };
}

function sliceEnd(
  items: readonly { readonly key: ZLinkStoreKey; readonly value: StoredValue }[],
  offset: number,
  limit: number
): number {
  let nextOffset = offset;
  let encodedBytes = 0;
  while (nextOffset < items.length && nextOffset - offset < limit) {
    const item = items[nextOffset];
    const itemBytes =
      Buffer.byteLength(item.key.value, 'utf8') +
      Buffer.byteLength(item.value.version.value, 'utf8') +
      item.value.bytes.byteLength;
    if (nextOffset !== offset && encodedBytes + itemBytes > ZLINK_PROVIDER_MAX_ENCODED_PAGE_BYTES) {
      break;
    }
    encodedBytes += itemBytes;
    nextOffset += 1;
  }
  return nextOffset;
}

function validateKey(key: ZLinkStoreKey): void {
  const bytes = Buffer.byteLength(key.value, 'utf8');
  if (bytes < 1 || bytes > ZLINK_PROVIDER_MAX_KEY_BYTES) {
    throw new RangeError(
      `Location Store key must contain 1..${ZLINK_PROVIDER_MAX_KEY_BYTES.toLocaleString('en-US')} UTF-8 bytes.`
    );
  }
}

function makeStoreKey(value: string): ZLinkStoreKey {
  return { value } as ZLinkStoreKey;
}

function makeStoreVersion(value: string): ZLinkStoreVersion {
  return { value } as ZLinkStoreVersion;
}

function makeScanCursor(value: string): ZLinkStoreScanCursor {
  return { value } as ZLinkStoreScanCursor;
}

function parseCursor(cursor: ZLinkStoreScanCursor): [string, number] | undefined {
  const separator = cursor.value.lastIndexOf(':');
  const snapshotId = cursor.value.slice(0, separator);
  const encodedOffset = cursor.value.slice(separator + 1);
  const offset = Number(encodedOffset);
  if (separator < 1 || !/^(0|[1-9][0-9]*)$/.test(encodedOffset) || !Number.isSafeInteger(offset)) {
    return undefined;
  }
  return [snapshotId, offset];
}

function requireScanRequest(request: ZLinkStoreScanRequest): void {
  if (request.cursor !== undefined) {
    const bytes = Buffer.byteLength(request.cursor.value, 'utf8');
    if (bytes < 1 || bytes > ZLINK_PROVIDER_MAX_SCAN_CURSOR_BYTES) {
      throw new RangeError(
        `Location Store cursor must contain 1..${ZLINK_PROVIDER_MAX_SCAN_CURSOR_BYTES.toLocaleString('en-US')} UTF-8 bytes.`
      );
    }
  }
  if (Buffer.byteLength(request.prefix, 'utf8') > ZLINK_PROVIDER_MAX_KEY_BYTES) {
    throw new RangeError(
      `Location Store scan prefix exceeds ${ZLINK_PROVIDER_MAX_KEY_BYTES.toLocaleString('en-US')} UTF-8 bytes.`
    );
  }
  validateStoreScanLimit(request.limit);
}
