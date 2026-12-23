import { awaitWithAbort } from '../abort';
import type {
  ZLinkAuthorityKey,
  ZLinkAuthorityReadResult,
  ZLinkAuthoritySnapshot
} from './internal-location-contracts';
import type { ZLinkAuthorityStore } from './internal-store-contracts';

/**
 * The authority writes of this host, one at a time per object. Each stored result is recorded
 * before the next write is submitted, because StoreVersion cannot order two replies. A write is
 * pending until its call ends. One that failed or was canceled is no longer pending, although the
 * Store may have applied it.
 */
export class OwnAuthorityWrites {
  private readonly pending = new Map<string, Promise<void>>();

  constructor(
    private readonly store: ZLinkAuthorityStore,
    private readonly record: (key: ZLinkAuthorityKey, stored: ZLinkAuthoritySnapshot) => void
  ) {}

  /** Resolves when the pending write of this object ends. */
  pendingReply(key: ZLinkAuthorityKey): Promise<void> | undefined {
    return this.pending.get(key.value);
  }

  write(
    ...[key, expected, mutation, signal]: Parameters<
      ZLinkAuthorityStore['compareExchangeAuthority']
    >
  ): ReturnType<ZLinkAuthorityStore['compareExchangeAuthority']> {
    return this.exclusive(
      key,
      () => this.store.compareExchangeAuthority(key, expected, mutation, signal),
      (result) => (result.kind === 'stored' ? { ...result, kind: 'snapshot' } : undefined),
      signal
    );
  }

  /** Reads what a write left in the Store when its reply was lost. */
  readBack(key: ZLinkAuthorityKey, signal?: AbortSignal): Promise<ZLinkAuthorityReadResult> {
    return this.exclusive(
      key,
      () => this.store.readAuthority(key, signal),
      (result) => (result.kind === 'snapshot' ? result : undefined),
      signal
    );
  }

  private async exclusive<T>(
    key: ZLinkAuthorityKey,
    operation: () => Promise<T>,
    stored: (result: T) => ZLinkAuthoritySnapshot | undefined,
    signal?: AbortSignal
  ): Promise<T> {
    for (;;) {
      const previous = this.pending.get(key.value);
      if (previous === undefined) break;
      await awaitWithAbort(previous, signal);
    }
    let settle!: () => void;
    this.pending.set(key.value, new Promise((resolve) => (settle = resolve)));
    try {
      const result = await operation();
      const snapshot = stored(result);
      if (snapshot !== undefined) this.record(key, snapshot);
      return result;
    } finally {
      this.pending.delete(key.value);
      settle();
    }
  }
}
