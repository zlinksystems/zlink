import type { ZLinkExecutionDecision } from '../admission';
import type { ZLinkLocationOwnerToken } from './internal-location-contracts';
import {
  clockPointAfter,
  earliestClockPoint,
  elapsedMs,
  systemElapsedClock,
  type ZLinkClockPoint,
  type ZLinkElapsedClock
} from './elapsed-time';

/** Rule 2: a renewal started later than this does not postpone the known expiry. */
export const UNRESOLVED_RENEWAL_WINDOW_MS = 10_000;
/** Rule 3: how long a host that closed alone waits before it discards. */
const ALONE_DISCARD_DELAY_MS = 15_000;
/** Rule 4: how long the confirmation after a stall may keep the host closed. */
const STALL_CONFIRMATION_LIMIT_MS = 15_000;
/** The smallest step past a limit that must be exceeded, not only reached. */
const ONE_NANOSECOND_MS = 0.000001;

/** The confirmation number of a probe that no stall asked for. */
export const ZLINK_NO_CONFIRMATION = 0;

export interface ZLinkExecutionRightState {
  readonly open: boolean;
  readonly term: number;
  /** The earliest time at which the clock alone can change the decision. */
  readonly validUntil?: ZLinkClockPoint;
}

/** One claim or renewal request. */
export interface ZLinkLeaseAttempt {
  readonly number: number;
  readonly startedAt: ZLinkClockPoint;
}

export interface ZLinkLeaseGrant {
  readonly leaseExpiresAt: Date;
  readonly storeNow: Date;
}

/** A Store time together with the Store it came from. */
export interface ZLinkStoreNews {
  readonly storeId: string;
  readonly storeNow: Date;
}

/** What rule 4 still needs from the caller. */
export interface ZLinkStallConfirmation {
  /**
   * Goes out with each probe and comes back with its acknowledgment, so an acknowledgment of a
   * probe sent before the stall does not count.
   */
  readonly number: number;
  /** No renewal has started since the stall. */
  readonly renewalNeeded: boolean;
  /** The connections that need a probe with a new ID. */
  readonly unanswered: readonly string[];
}

export interface ZLinkExecutionRightOptions {
  readonly clock?: ZLinkElapsedClock;
  readonly renewIntervalMs: number;
  readonly renewTimeoutMs: number;
  readonly isolationTimeoutMs: number;
  /** Whether this host can create objects. Rule 3 applies to no other host. */
  readonly hostsObjects: boolean;
  /**
   * Runs after the decision or the confirmation changed, inside the event or the check that
   * changed it. It carries no value: read the current one.
   */
  readonly onChanged: () => void;
}

interface Lease {
  readonly token: ZLinkLocationOwnerToken;
  renewedFrom: ZLinkClockPoint;
  expiresAtMs: number;
  /** The start of the latest renewal that may have moved the expiry without an answer. */
  unresolvedFrom?: ZLinkClockPoint;
  expired: boolean;
  published: boolean;
}

interface Stall {
  readonly number: number;
  readonly closedAt: ZLinkClockPoint;
  readonly noticedAt: ZLinkClockPoint;
  readonly unanswered: Set<string>;
  /** The number of the first attempt started after the stall. */
  renewal?: number;
  renewalEnded: boolean;
}

/**
 * Decides whether this host may run its objects (Location runtime §5.1). No other class decides it.
 *
 * The class knows no Store, socket or timer. It takes events as method calls and returns the
 * decision as a value.
 *
 * Discarding is not a state but an increase of `term`. An object keeps the term in which its
 * creation started; a different current term means the object is discarded. One write therefore
 * discards every object, and opening again never revives an old one.
 *
 * An answer holds only until the caller awaits. Ask again after every `await`.
 */
export class ZLinkExecutionRight {
  private readonly clock: ZLinkElapsedClock;
  private readonly stallLimitMs: number;
  private reopenedAt = Number.NEGATIVE_INFINITY;
  private reopenedMonotonicMs = Number.NEGATIVE_INFINITY;


  private current: ZLinkExecutionRightState = { open: false, term: 0 };
  private term = 0;
  private storeId?: string;
  private confirmedStoreMs?: number;
  private direct?: ZLinkStoreNews;
  private lease?: Lease;
  private attempts = 0;
  /** The latest attempt whose answer took effect. It outlives the lease it was about. */
  private appliedAttempt = 0;
  private attemptsBeforeStoreReplaced = 0;
  private lastAttemptAt?: ZLinkClockPoint;
  private otherObjectHosts = true;
  private readonly readyPeers = new Map<string, ZLinkStoreNews | undefined>();
  private aloneSince?: ZLinkClockPoint;
  private aloneDiscarded = false;
  private confirmations = ZLINK_NO_CONFIRMATION;
  private stall?: Stall;

  constructor(private readonly options: ZLinkExecutionRightOptions) {
    this.clock = options.clock ?? systemElapsedClock;
    this.stallLimitMs = options.renewIntervalMs + options.renewTimeoutMs;
  }

  /**
   * Asked before each new turn, and before a finished creation records `Ready` or opens its queue.
   *
   * @param createdIn the term in which the creation of the object started
   */
  check(createdIn: number): ZLinkExecutionDecision {
    if (this.current.term === createdIn && this.isOutdated()) this.apply();
    if (this.current.term !== createdIn) return 'lost';
    return this.current.open ? 'allowed' : 'paused';
  }

  get lastReopenedMonotonicMs(): number {
    return this.reopenedMonotonicMs;
  }

  get lastReopenedAtMs(): number {
    return this.reopenedAt;
  }

  /** The decision now, judged again if its `validUntil` has passed. */
  state(): ZLinkExecutionRightState {
    if (this.isOutdated()) this.apply();
    return this.current;
  }

  /** Present while rule 4 keeps the host closed. */
  confirmation(): ZLinkStallConfirmation | undefined {
    if (this.isOutdated()) this.apply();
    return this.stall === undefined
      ? undefined
      : {
          number: this.stall.number,
          renewalNeeded: this.stall.renewal === undefined,
          unanswered: [...this.stall.unanswered]
        };
  }

  /** The largest time this host received from the Store itself: the content of its ACKs. */
  directNews(): ZLinkStoreNews | undefined {
    return this.direct;
  }

  /** True once the confirmed Store time has reached `storeTime`. */
  hasStoreTimeReached(storeTime: Date): boolean {
    return this.hasReached(storeTime.getTime());
  }

  /** This host read or created the Store ID it now remembers. */
  storeIdentified(storeId: string): void {
    this.apply(() => {
      if (this.storeId !== undefined && this.storeId !== storeId) this.forgetStore();
      this.storeId = storeId;
      for (const news of this.readyPeers.values()) this.confirmStoreTime(news);
    });
  }

  /** The Store was replaced or went back. Every value read from it is dropped. */
  storeReplaced(): void {
    this.apply(() => this.forgetStore());
  }

  /** A response of the Store itself, other than the results below. */
  storeAnswered(answer: ZLinkStoreNews): void {
    this.apply(() => this.receiveDirect(answer));
  }

  /**
   * Starts a claim or a renewal. The stall check of rule 4 comes first, because the new start time
   * replaces the one that shows the stall.
   */
  startAttempt(): ZLinkLeaseAttempt {
    let attempt!: ZLinkLeaseAttempt;
    this.apply((now) => {
      attempt = { number: ++this.attempts, startedAt: now };
      this.lastAttemptAt = now;
      if (this.stall !== undefined) this.stall.renewal ??= attempt.number;
      this.postponeExpiry(now);
    });
    return attempt;
  }

  /** The Store granted the lease. The host stays closed until its descriptor is published. */
  leaseClaimed(
    attempt: ZLinkLeaseAttempt,
    token: ZLinkLocationOwnerToken,
    grant: ZLinkLeaseGrant
  ): void {
    this.apply(() => {
      this.endAttempt(attempt);
      if (this.isFromReplacedStore(attempt)) return;
      if (!this.holds(token)) {
        // A late answer to an older claim names a lease that this host has already replaced.
        if (attempt.number <= this.appliedAttempt) return;
        this.loseLease();
        this.lease = {
          token,
          renewedFrom: attempt.startedAt,
          expiresAtMs: 0,
          expired: false,
          published: false
        };
      }
      this.renewLease(this.lease!, attempt, grant);
    });
  }

  /** The Store renewed this lease. */
  leaseRenewed(
    attempt: ZLinkLeaseAttempt,
    token: ZLinkLocationOwnerToken,
    grant: ZLinkLeaseGrant
  ): void {
    this.apply(() => {
      this.endAttempt(attempt);
      if (!this.isFromReplacedStore(attempt) && this.holds(token))
        this.renewLease(this.lease!, attempt, grant);
    });
  }

  /** The attempt ended without an answer that settles the lease. */
  attemptUnresolved(attempt: ZLinkLeaseAttempt): void {
    this.apply(() => this.endAttempt(attempt));
  }

  /** The Store refused the renewal: this host no longer holds the lease. */
  renewalRefused(attempt: ZLinkLeaseAttempt, token: ZLinkLocationOwnerToken): void {
    this.apply(() => {
      this.endAttempt(attempt);
      if (!this.holds(token)) return;
      this.appliedAttempt = Math.max(this.appliedAttempt, attempt.number);
      this.loseLease();
    });
  }

  /** An exact read showed that the lease is missing or has another token. */
  leaseLost(token: ZLinkLocationOwnerToken): void {
    this.apply(() => {
      if (this.holds(token)) this.loseLease();
    });
  }

  /** The Store holds the descriptor that records this lease. */
  descriptorPublished(token: ZLinkLocationOwnerToken): void {
    this.apply(() => {
      if (this.holds(token)) this.lease!.published = true;
    });
  }

  /**
   * A complete MeshNode descriptor list was read.
   *
   * @param present whether it names another host that can create objects
   */
  otherObjectHostsListed(present: boolean): void {
    this.apply(() => {
      this.otherObjectHosts = present;
    });
  }

  /** @param connection names one RouteMesh connection; a reconnected peer has another name */
  peerReady(connection: string): void {
    this.apply(() => {
      if (!this.readyPeers.has(connection)) this.readyPeers.set(connection, undefined);
    });
  }

  peerClosed(connection: string): void {
    this.apply(() => {
      this.readyPeers.delete(connection);
      this.stall?.unanswered.delete(connection);
    });
  }

  /**
   * A peer acknowledged a probe. Its news and the acknowledgment are one event, so the host cannot
   * open between them.
   *
   * @param confirmation the number stored with the acknowledged probe, or `ZLINK_NO_CONFIRMATION`
   * @param news what the ACK carried, or `undefined` if it carried nothing
   */
  probeAcknowledged(
    connection: string,
    confirmation: number,
    news: ZLinkStoreNews | undefined
  ): void {
    this.apply(() => {
      if (news !== undefined) {
        // A time that has passed stays passed, even if the connection has closed.
        this.confirmStoreTime(news);
        if (this.readyPeers.has(connection))
          this.readyPeers.set(connection, latestNews(news, this.readyPeers.get(connection)));
      }
      if (this.stall?.number === confirmation) this.stall.unanswered.delete(connection);
    });
  }

  /** Reads the clocks and allocates nothing. */
  private isOutdated(): boolean {
    const until = this.current.validUntil;
    return (
      until !== undefined &&
      (this.clock.monotonicMs() >= until.monotonicMs || this.clock.wallMs() >= until.wallMs)
    );
  }

  /**
   * Judges the time that has already passed, applies the event, and judges again. An event thus
   * cannot hide a deadline that passed before it.
   */
  private apply(event?: (now: ZLinkClockPoint) => void): void {
    const now = { monotonicMs: this.clock.monotonicMs(), wallMs: this.clock.wallMs() };
    const confirmationBefore = this.stall?.number;
    const before = this.current;
    this.judge(now);
    if (event !== undefined) {
      event(now);
      this.judge(now);
    }
    this.current = { open: !this.isClosed(), term: this.term, validUntil: this.nextDeadline() };
    if (!before.open && this.current.open) {
      this.reopenedAt = now.wallMs;
      this.reopenedMonotonicMs = now.monotonicMs;
    }
    if (
      this.current.open !== before.open ||
      this.current.term !== before.term ||
      this.stall?.number !== confirmationBefore ||
      isEarlier(this.current.validUntil, before.validUntil)
    )
      this.options.onChanged();
  }

  /** Rule 1 acts on its events. The rules here depend on the Store time and the clocks. */
  private judge(now: ZLinkClockPoint): void {
    this.judgeExpiry();
    this.judgeAlone(now);
    this.judgeStall(now);
  }

  private judgeExpiry(): void {
    const lease = this.lease;
    if (lease === undefined || lease.expired) return;
    const postponedMs =
      lease.unresolvedFrom === undefined
        ? 0
        : elapsedMs(lease.renewedFrom, lease.unresolvedFrom) + this.options.renewTimeoutMs;
    if (!this.hasReached(lease.expiresAtMs + postponedMs)) return;
    lease.expired = true;
    this.term++;
  }

  private judgeAlone(now: ZLinkClockPoint): void {
    if (!this.isAlone()) {
      this.aloneSince = undefined;
    } else if (this.aloneSince === undefined) {
      if (elapsedMs(this.lease!.renewedFrom, now) < this.options.isolationTimeoutMs) return;
      this.aloneSince = now;
      this.aloneDiscarded = false;
    } else if (!this.aloneDiscarded && elapsedMs(this.aloneSince, now) >= ALONE_DISCARD_DELAY_MS) {
      this.aloneDiscarded = true;
      this.term++;
    }
  }

  private judgeStall(now: ZLinkClockPoint): void {
    if (
      this.stall !== undefined &&
      ((this.stall.renewalEnded && this.stall.unanswered.size === 0) ||
        elapsedMs(this.stall.closedAt, now) >= STALL_CONFIRMATION_LIMIT_MS)
    )
      this.stall = undefined;
    const reference = this.stallReference();
    if (reference === undefined || elapsedMs(reference, now) <= this.stallLimitMs) return;
    // A second stall during the confirmation needs new answers but keeps the first close time.
    this.stall = {
      number: ++this.confirmations,
      closedAt: this.stall?.closedAt ?? now,
      noticedAt: now,
      unanswered: this.companions(),
      renewalEnded: false
    };
  }

  /** A stall that is already being confirmed counts again only from the time it was noticed. */
  private stallReference(): ZLinkClockPoint | undefined {
    return this.stall !== undefined && this.stall.renewal === undefined
      ? this.stall.noticedAt
      : this.lastAttemptAt;
  }

  private isAlone(): boolean {
    return (
      this.options.hostsObjects &&
      this.otherObjectHosts &&
      this.hasLiveLease() &&
      !this.hasCompanion()
    );
  }

  private hasCompanion(): boolean {
    for (const news of this.readyPeers.values()) if (this.isFromThisStore(news)) return true;
    return false;
  }

  /** Ready peers whose current connection has given news of the Store this host uses. */
  private companions(): Set<string> {
    const companions = new Set<string>();
    for (const [connection, news] of this.readyPeers)
      if (this.isFromThisStore(news)) companions.add(connection);
    return companions;
  }

  private isFromThisStore(news: ZLinkStoreNews | undefined): news is ZLinkStoreNews {
    return news !== undefined && news.storeId === this.storeId;
  }

  /** The three reasons to close, and the lease without which nothing opens. */
  private isClosed(): boolean {
    return (
      this.stall !== undefined ||
      this.aloneSince !== undefined ||
      !this.hasLiveLease() ||
      !this.lease!.published
    );
  }

  private nextDeadline(): ZLinkClockPoint | undefined {
    let next: ZLinkClockPoint | undefined;
    if (this.stall !== undefined)
      next = clockPointAfter(this.stall.closedAt, STALL_CONFIRMATION_LIMIT_MS);
    const reference = this.stallReference();
    if (reference !== undefined)
      next = earliestClockPoint(
        next,
        clockPointAfter(reference, this.stallLimitMs + ONE_NANOSECOND_MS)
      );
    if (this.aloneSince !== undefined) {
      if (!this.aloneDiscarded)
        next = earliestClockPoint(next, clockPointAfter(this.aloneSince, ALONE_DISCARD_DELAY_MS));
    } else if (this.isAlone())
      next = earliestClockPoint(
        next,
        clockPointAfter(this.lease!.renewedFrom, this.options.isolationTimeoutMs)
      );
    return next;
  }

  private hasLiveLease(): boolean {
    return this.lease !== undefined && !this.lease.expired;
  }

  private holds(token: ZLinkLocationOwnerToken): boolean {
    return (
      this.lease?.token.ownerId === token.ownerId &&
      this.lease.token.leaseGeneration === token.leaseGeneration
    );
  }

  private isFromReplacedStore(attempt: ZLinkLeaseAttempt): boolean {
    return attempt.number <= this.attemptsBeforeStoreReplaced;
  }

  private renewLease(lease: Lease, attempt: ZLinkLeaseAttempt, grant: ZLinkLeaseGrant): void {
    if (this.storeId !== undefined)
      this.receiveDirect({ storeId: this.storeId, storeNow: grant.storeNow });
    // An older answer does not replace a newer renewal.
    if (attempt.number <= this.appliedAttempt) return;
    this.appliedAttempt = attempt.number;
    lease.renewedFrom = attempt.startedAt;
    lease.expiresAtMs = grant.leaseExpiresAt.getTime();
    lease.expired = false;
    lease.unresolvedFrom = undefined;
    if (attempt.number < this.attempts) this.postponeExpiry(this.lastAttemptAt!);
    this.aloneSince = undefined;
  }

  private postponeExpiry(attemptAt: ZLinkClockPoint): void {
    if (
      this.lease !== undefined &&
      elapsedMs(this.lease.renewedFrom, attemptAt) <= UNRESOLVED_RENEWAL_WINDOW_MS
    )
      this.lease.unresolvedFrom = attemptAt;
  }

  private endAttempt(attempt: ZLinkLeaseAttempt): void {
    if (this.stall?.renewal !== undefined && attempt.number >= this.stall.renewal)
      this.stall.renewalEnded = true;
  }

  /** An expired lease has already discarded its objects. */
  private loseLease(): void {
    if (this.hasLiveLease()) this.term++;
    this.lease = undefined;
  }

  private forgetStore(): void {
    this.term++;
    this.lease = undefined;
    this.storeId = undefined;
    this.direct = undefined;
    this.confirmedStoreMs = undefined;
    // The last complete descriptor list came from the old Store.
    this.otherObjectHosts = true;
    this.attemptsBeforeStoreReplaced = this.attempts;
    for (const connection of this.readyPeers.keys()) this.readyPeers.set(connection, undefined);
  }

  private receiveDirect(answer: ZLinkStoreNews): void {
    if (!this.isFromThisStore(answer)) return;
    this.direct = latestNews(answer, this.direct);
    this.confirmStoreTime(answer);
  }

  private confirmStoreTime(news: ZLinkStoreNews | undefined): void {
    if (this.isFromThisStore(news) && !this.hasReached(news.storeNow.getTime()))
      this.confirmedStoreMs = news.storeNow.getTime();
  }

  private hasReached(storeMs: number): boolean {
    return this.confirmedStoreMs !== undefined && this.confirmedStoreMs >= storeMs;
  }
}

function latestNews(news: ZLinkStoreNews, before: ZLinkStoreNews | undefined): ZLinkStoreNews {
  return before !== undefined &&
    before.storeId === news.storeId &&
    before.storeNow.getTime() > news.storeNow.getTime()
    ? before
    : news;
}

/** True if a caller that sleeps until `right` would sleep past `left`. */
function isEarlier(left: ZLinkClockPoint | undefined, right: ZLinkClockPoint | undefined): boolean {
  if (left === undefined) return false;
  return right === undefined || left.monotonicMs < right.monotonicMs || left.wallMs < right.wallMs;
}
