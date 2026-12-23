import { AsyncLocalStorage } from 'node:async_hooks';
import { createHash } from 'node:crypto';
import { logs, SeverityNumber } from '@opentelemetry/api-logs';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  type ZLinkConnectTokenClaims,
  type ZLinkConnectTokens,
  type ZLinkConnectTokenVerificationOptions
} from '../../contracts';
import { METRIC_NAMES, type ZLinkRuntimeMetrics } from '../diagnostics/runtime-metrics';
import { TELEMETRY_INSTRUMENTATION_NAME } from '../diagnostics/message-flow-record';
import { ConnectTokenOpener } from './connect-token-opener';

type Rejected = 'invalid_or_expired' | 'wrong_client' | 'wrong_server' | 'spent';
interface Reservation {
  readonly hash: string;
  readonly expiresAt: bigint;
}
interface Authentication {
  reservation?: Reservation;
  outcome: 'unbound' | 'bound' | 'failed';
}

const authenticationScope = new AsyncLocalStorage<Authentication>();
const logger = logs.getLogger(TELEMETRY_INSTRUMENTATION_NAME);
const millisecondsPerSecond = 1000n;
// Only the nonce (24 bytes) and sealed private data (1024 bytes) are authenticated by the AEAD.
// The public bytes around them (timestamps, timeout, address copies, padding) are not, so the
// consumption key covers token[37..1085) alone.
const consumptionKeyStart = 37;
const consumptionKeyEnd = 1085;

/**
 * The consumption record of one server instance (02-udp-transport.md: one record per server
 * instance). Every STREAM node of the runtime with the same Spot address, key and protocol
 * verifies against the same record, so a token committed on one node is spent on all of them.
 */
export class ConnectTokenRecord {
  // The seal fixes the expiry for a token. Bucketing by expiry bounds pruning
  // to the accepted lifetime window and stores each reservation once.
  readonly tokens = new Map<bigint, Map<string, Reservation>>();

  constructor(readonly startedAt: number) {}
}

export class ConnectTokenVerification {
  private readonly opener: ConnectTokenOpener;
  private readonly spotAddress: string;

  constructor(
    options: ZLinkConnectTokenVerificationOptions,
    private readonly consumption: ConnectTokenRecord,
    private readonly nodeName: string,
    private readonly metrics?: ZLinkRuntimeMetrics
  ) {
    this.opener = new ConnectTokenOpener(options.protocolId!, options.key!, options.previousKey);
    this.spotAddress = options.spotAddress!;
  }

  reserve(
    token: Uint8Array,
    clientId: bigint
  ): Rejected | { reservation: Reservation; claims: ZLinkConnectTokenClaims } {
    if (!(token instanceof Uint8Array) || token.length !== 2048) return 'invalid_or_expired';
    // Use one snapshot for the native call and the digest, including for a shared input buffer.
    const bytes = Buffer.from(token);
    try {
      const opened = this.opener.open(bytes);
      if (opened === undefined) return 'invalid_or_expired';

      const now = BigInt(Date.now());
      for (const expiry of this.consumption.tokens.keys()) {
        if (expiry * millisecondsPerSecond <= now) this.consumption.tokens.delete(expiry);
      }
      const { expiresAt, issuedAt } = opened;
      const lifetime = expiresAt - issuedAt;
      const allowance = lifetime < 1n ? 1n : lifetime < 5n ? lifetime : 5n;
      const issuedAtMs = issuedAt * millisecondsPerSecond;
      if (
        lifetime < 0n ||
        lifetime > 61n ||
        expiresAt * millisecondsPerSecond <= now ||
        issuedAtMs < BigInt(this.consumption.startedAt) - allowance * millisecondsPerSecond ||
        issuedAtMs > now + allowance * millisecondsPerSecond
      ) {
        return 'invalid_or_expired';
      }
      if (opened.clientId !== clientId) return 'wrong_client';
      if (opened.spotAddress !== this.spotAddress) return 'wrong_server';

      const hash = createHash('sha256')
        .update(bytes.subarray(consumptionKeyStart, consumptionKeyEnd))
        .digest('hex');
      let bucket = this.consumption.tokens.get(expiresAt);
      if (bucket?.has(hash) === true) return 'spent';
      if (bucket === undefined) {
        bucket = new Map();
        this.consumption.tokens.set(expiresAt, bucket);
      }
      const reservation = { expiresAt, hash };
      bucket.set(hash, reservation);
      return {
        reservation,
        claims: {
          clientId: opened.clientId,
          spotAddress: opened.spotAddress,
          issuedAt: new Date(Number(issuedAtMs)),
          applicationData: opened.applicationData
        }
      };
    } finally {
      bytes.fill(0);
    }
  }

  release(reservation: Reservation): void {
    const bucket = this.consumption.tokens.get(reservation.expiresAt);
    if (bucket?.get(reservation.hash) !== reservation) return;
    bucket.delete(reservation.hash);
    if (bucket.size === 0) this.consumption.tokens.delete(reservation.expiresAt);
  }

  record(result: Rejected | 'accepted'): void {
    this.metrics?.count(METRIC_NAMES.StreamConnectTokenValidations, 1, { result });
    logger.emit({
      eventName: 'zlink.stream.connect_token.validation',
      severityNumber: result === 'accepted' ? SeverityNumber.INFO : SeverityNumber.WARN,
      body: 'STREAM connect token validation',
      attributes: { result, node_name: this.nodeName }
    });
  }

  recordUnreliableDrop(): void {
    this.metrics?.count(METRIC_NAMES.StreamUnreliableDrops, 1, { reason: 'stale_binding' });
  }
}

export class SessionConnectTokens implements ZLinkConnectTokens {
  private authentication: Authentication | undefined;
  private authenticated = false;

  constructor(
    private readonly verification: ConnectTokenVerification | undefined,
    private readonly unbindSession: () => Promise<void>,
    private readonly isClosed: () => boolean
  ) {}

  /**
   * Decides for both directions whether an unreliable message is dropped, and counts the drop.
   * It is until the verified token binds an Actor. A later unbind does not undo it: the token
   * belongs to the connection, and only a failed authentication takes it back.
   */
  dropUnreliable(): boolean {
    if (
      this.verification === undefined ||
      this.authenticated ||
      this.authentication?.outcome === 'bound'
    ) {
      return false;
    }
    this.verification.recordUnreliableDrop();
    return true;
  }

  tryVerify(token: Uint8Array, clientId: bigint): ZLinkConnectTokenClaims | undefined {
    const authentication = this.authentication;
    if (
      this.verification === undefined ||
      authentication === undefined ||
      authenticationScope.getStore() !== authentication ||
      this.isClosed()
    ) {
      return undefined;
    }
    if (this.authenticated || authentication.reservation !== undefined) {
      this.verification.record('spent');
      return undefined;
    }
    const result = this.verification.reserve(token, clientId);
    if (typeof result === 'string') {
      this.verification.record(result);
      return undefined;
    }
    authentication.reservation = result.reservation;
    this.verification.record('accepted');
    return result.claims;
  }

  async dispatch(handler: () => Promise<void>): Promise<void> {
    const authentication: Authentication = { outcome: 'unbound' };
    this.authentication = authentication;
    let succeeded = false;
    try {
      await authenticationScope.run(authentication, handler);
      succeeded = true;
    } finally {
      await this.finish(authentication, succeeded);
    }
  }

  /** `accept` tells whether the finished bind stands; a bind it refuses must be undone. */
  async bind<T>(
    bind: (accept: () => boolean) => Promise<T>,
    signal?: AbortSignal
  ): Promise<T> {
    if (this.verification === undefined) return bind(() => true);
    const authentication = this.authentication;
    if (
      this.isClosed() ||
      (!this.authenticated &&
        (authentication?.reservation === undefined ||
          authenticationScope.getStore() !== authentication))
    ) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.InvalidOperation,
        'Authentication failed.'
      );
    }
    // An authenticated connection binds without a reservation of its own.
    if (this.authenticated || authentication === undefined) return bind(() => true);
    try {
      return await bind(() => {
        if (this.authentication === authentication && authentication.outcome !== 'failed') {
          authentication.outcome = signal?.aborted === true ? 'failed' : 'bound';
        }
        // An authentication that has ended keeps the outcome that decided it.
        return this.authentication === authentication || authentication.outcome === 'bound';
      });
    } catch (error) {
      if (this.authentication === authentication) authentication.outcome = 'failed';
      throw error;
    }
  }

  /**
   * Ends the authentication. A successful one consumes its token. After a failed one the
   * connection stays open and unauthenticated: only this authentication could bind on it, so
   * every bind goes, before the token is usable again and the client has its error.
   */
  private async finish(authentication: Authentication, succeeded: boolean): Promise<void> {
    if (authentication.reservation === undefined) {
      if (this.authentication === authentication) this.authentication = undefined;
      return;
    }
    if (succeeded && authentication.outcome === 'bound' && !this.isClosed()) {
      this.authenticated = true;
      this.authentication = undefined;
      return;
    }
    authentication.outcome = 'failed';
    this.authentication = undefined;
    try {
      await this.unbindSession();
    } finally {
      this.releaseReservation(authentication);
    }
  }

  /**
   * Ends an authentication the connection did not outlive. A reservation without a bind is
   * released here; one with a bind is released after the connection's cleanup undoes it.
   */
  close(): void {
    const authentication = this.authentication;
    if (authentication === undefined) return;
    const bound = authentication.outcome === 'bound';
    authentication.outcome = 'failed';
    if (!bound) this.releaseReservation(authentication);
  }

  /** Lets the token be used again once the closed connection's binds are undone. */
  release(): void {
    const authentication = this.authentication;
    if (authentication !== undefined && this.isClosed()) this.releaseReservation(authentication);
  }

  private releaseReservation(authentication: Authentication): void {
    const reservation = authentication.reservation;
    authentication.reservation = undefined;
    if (reservation !== undefined) this.verification!.release(reservation);
  }
}
