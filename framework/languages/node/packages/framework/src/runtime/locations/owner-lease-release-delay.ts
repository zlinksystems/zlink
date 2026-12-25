import type { ZLinkLocationOwnerToken } from './internal-location-contracts';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';

export class ZLinkOwnerLeaseReleaseDelayPendingError extends ZLinkFrameworkException {
  constructor() {
    super(
      ZLinkFrameworkErrorKind.Unavailable,
      'Fixed RID claim is waiting for the previous owner lease release delay.'
    );
  }
}

/** The Store time of a response and the time this process received it. */
export interface ZLinkStoreTimeObservation {
  readonly storeMs: number;
  readonly monotonicMs: number;
}

/**
 * The release wait of Location runtime §6.1. An owner that is still running learns that its lease
 * ended from Store time or, alone, from its own clock. So the wait ends only after both the Store
 * time and the monotonic clock of this process advanced by it.
 */
export class ZLinkOwnerLeaseReleaseDelay {
  private readonly invalidSince = new Map<string, ZLinkStoreTimeObservation>();

  constructor(
    private delayMs: number,
    private readonly monotonicNowMs: () => number = () => performance.now()
  ) {}

  /** The configured wait reaches the repository with the first claim of its host. */
  configure(delayMs: number): void {
    this.delayMs = delayMs;
  }

  /**
   * The caller read at `storeNow` that this owner token is invalid. An invalid token never becomes
   * valid again, so every record that names it shares its first observation.
   */
  allows(owner: ZLinkLocationOwnerToken, storeNow: Date): boolean {
    const key = JSON.stringify([owner.ownerId, owner.leaseGeneration.toString()]);
    const now = this.observe(storeNow);
    const first = this.invalidSince.get(key);
    if (first === undefined) this.invalidSince.set(key, now);
    return this.passed(first ?? now, 0, now);
  }

  /** Observations of one Store say nothing about the leases of another. */
  storeChanged(): void {
    this.invalidSince.clear();
  }

  observe(storeNow: Date): ZLinkStoreTimeObservation {
    return { storeMs: storeNow.getTime(), monotonicMs: this.monotonicNowMs() };
  }

  /** Whether both clocks advanced by `beforeMs` and then the release wait. */
  passed(
    since: ZLinkStoreTimeObservation,
    beforeMs: number,
    now: ZLinkStoreTimeObservation
  ): boolean {
    const waitMs = beforeMs + this.delayMs;
    return now.storeMs - since.storeMs >= waitMs && now.monotonicMs - since.monotonicMs >= waitMs;
  }
}
