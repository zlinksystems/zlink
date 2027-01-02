import { RoutingIdMap } from '../routing-id';
import { UINT64_MAX } from '@zlink-systems/stream-wire';
export interface ServiceProbe {
  readonly nodeRoutingId: string;
  readonly connectionId: string | bigint;
  readonly probeId: bigint;
}

export interface ServiceLivenessTick {
  readonly probes: readonly ServiceProbe[];
  readonly timedOutNodes: readonly string[];
}

export const DEFAULT_SERVICE_PROBE_INTERVAL_MS = 5_000;
export const DEFAULT_SERVICE_PEER_TIMEOUT_MS = 15_000;

/**
 * Counts only the time a source is being read. While the reader waits for a
 * host permit the peer's data can sit unread, so its timeout must not advance.
 */
export class ServiceReadClock {
  private stoppedMs = 0;
  private stoppedAtMs?: number;

  get stopped(): boolean {
    return this.stoppedAtMs !== undefined;
  }

  readTimeMs(nowMs: number): number {
    return (this.stoppedAtMs ?? nowMs) - this.stoppedMs;
  }

  /** The monotonic time at which `readTimeMs` is reached; never when a stop came before it. */
  monotonicMs(readTimeMs: number): number {
    const reachedMs = readTimeMs + this.stoppedMs;
    return this.stoppedAtMs === undefined || reachedMs <= this.stoppedAtMs
      ? reachedMs
      : Number.POSITIVE_INFINITY;
  }

  stop(nowMs: number): void {
    this.stoppedAtMs ??= nowMs;
  }

  /** Call when the source is read again. */
  start(nowMs: number): void {
    this.stoppedMs += nowMs - (this.stoppedAtMs ?? nowMs);
    this.stoppedAtMs = undefined;
  }
}

export class ServiceLivenessConnection {
  private deadlineReadMs: number;
  nextProbeMs: number;
  outstandingProbe?: bigint;
  confirmation = 0;

  constructor(
    readonly connectionId: string | bigint,
    nowMs: number,
    private readonly probeIntervalMs = DEFAULT_SERVICE_PROBE_INTERVAL_MS,
    private readonly peerTimeoutMs = DEFAULT_SERVICE_PEER_TIMEOUT_MS,
    private readonly readClock = new ServiceReadClock()
  ) {
    this.deadlineReadMs = readClock.readTimeMs(nowMs) + peerTimeoutMs;
    this.nextProbeMs = nowMs;
  }

  get deadlineMs(): number {
    return this.readClock.monotonicMs(this.deadlineReadMs);
  }

  readonly recordReceived = (nowMs = performance.now()): void => {
    this.deadlineReadMs = Math.max(
      this.deadlineReadMs,
      this.readClock.readTimeMs(nowMs) + this.peerTimeoutMs
    );
  };

  isExpired(nowMs: number): boolean {
    return nowMs >= this.deadlineMs;
  }

  tryGetProbe(nowMs: number, allocateProbeId: () => bigint): bigint | undefined {
    if (nowMs < this.nextProbeMs) return undefined;
    if (this.outstandingProbe === undefined) {
      this.outstandingProbe = allocateProbeId();
      this.confirmation = 0;
    }
    do {
      this.nextProbeMs += this.probeIntervalMs;
    } while (this.nextProbeMs <= nowMs);
    return this.outstandingProbe;
  }

  replaceProbe(probeId: bigint, confirmation: number, nowMs: number): bigint {
    this.outstandingProbe = probeId;
    this.confirmation = confirmation;
    this.nextProbeMs = nowMs + this.probeIntervalMs;
    return probeId;
  }

  acknowledge(probeId: bigint, nowMs: number): boolean {
    this.recordReceived(nowMs);
    if (this.outstandingProbe !== probeId) return false;
    this.outstandingProbe = undefined;
    this.confirmation = 0;
    return true;
  }
}

/** Uses monotonic milliseconds and never treats application traffic as a probe ACK. */
const NO_LIVENESS_WORK: ServiceLivenessTick = Object.freeze({
  probes: Object.freeze([]) as readonly ServiceProbe[],
  timedOutNodes: Object.freeze([]) as readonly string[]
});

export class ServiceLivenessRegistry {
  readonly peers = new RoutingIdMap<ServiceLivenessConnection>();
  private nextProbeId = 1n;
  /**
   * The earliest probe or timeout among admitted peers. Received traffic only
   * extends a peer's deadline, so this stays a lower bound between ticks.
   */
  private nextDueMs = Number.POSITIVE_INFINITY;
  private admissionActivityMs?: number;
  private readonly readClock = new ServiceReadClock();
  /** Records read since the clock stopped. */
  private readsSinceStop = 0;

  constructor(
    private readonly probeIntervalMs = DEFAULT_SERVICE_PROBE_INTERVAL_MS,
    private readonly peerTimeoutMs = DEFAULT_SERVICE_PEER_TIMEOUT_MS
  ) {
    if (
      !Number.isFinite(probeIntervalMs) ||
      probeIntervalMs <= 0 ||
      !Number.isFinite(peerTimeoutMs) ||
      peerTimeoutMs <= probeIntervalMs
    ) {
      throw new RangeError('Liveness requires a positive probe interval and a larger timeout.');
    }
  }

  admit(
    nodeRoutingId: string,
    connectionId: string | bigint,
    nowMs: number
  ): ServiceLivenessConnection {
    requireIdentity(nodeRoutingId, 'nodeRoutingId');
    if (typeof connectionId === 'string') requireIdentity(connectionId, 'connectionId');
    else if (connectionId === 0n) throw new TypeError('connectionId must be nonzero.');
    const current = this.peers.get(nodeRoutingId);
    if (current?.connectionId === connectionId) return current;
    const admitted = new ServiceLivenessConnection(
      connectionId,
      nowMs,
      this.probeIntervalMs,
      this.peerTimeoutMs,
      this.readClock
    );
    this.peers.set(nodeRoutingId, admitted);
    this.nextDueMs = Math.min(this.nextDueMs, admitted.nextProbeMs, admitted.deadlineMs);
    return admitted;
  }

  /** When the next tick has probe or timeout work (spec 08 §4.2 management deadline). */
  nextDeadlineMs(): number {
    return Math.min(this.nextDueMs, this.nextAdmissionDeadlineMs());
  }

  /** Pending admission shares the existing liveness management cadence (MeshNode §7.1). */
  setAdmissionPending(pending: boolean, nowMs: number): void {
    if (pending) this.admissionActivityMs ??= nowMs;
    else this.admissionActivityMs = undefined;
  }

  private nextAdmissionDeadlineMs(): number {
    return this.admissionActivityMs === undefined
      ? Number.POSITIVE_INFINITY
      : this.admissionActivityMs + this.probeIntervalMs;
  }

  tickAdmission(nowMs: number): boolean {
    if (nowMs < this.nextAdmissionDeadlineMs()) return false;
    this.admissionActivityMs = nowMs;
    return true;
  }

  /** The reader waits for a host permit. Probes go on; a timeout that has not passed yet waits. */
  stopReading(nowMs: number): void {
    if (!this.readClock.stopped) this.readsSinceStop = 0;
    this.readClock.stop(nowMs);
  }

  /**
   * Reports one read of the socket. `routes` is how many routes can still hold a
   * record, 0 when the socket was empty. Core takes one record from each route in
   * turn, so after that many records every peer had its turn. Until then a record
   * of another peer, or the end of a receive round, leaves the timeouts stopped.
   */
  recordRead(routes: number, nowMs: number): void {
    if (!this.readClock.stopped || ++this.readsSinceStop < routes) return;
    this.readClock.start(nowMs);
    // A tick while stopped left the timeouts out of the next due time.
    this.nextDueMs = Math.min(this.nextDueMs, nowMs);
  }

  recordReceived(connection: ServiceLivenessConnection, nowMs: number): void {
    connection.recordReceived(nowMs);
  }

  disconnect(nodeRoutingId: string, connectionId: string | bigint): boolean {
    const current = this.peers.get(nodeRoutingId);
    if (current === undefined || current.connectionId !== connectionId) return false;
    this.peers.delete(nodeRoutingId);
    return true;
  }

  acknowledge(
    nodeRoutingId: string,
    connectionId: string | bigint,
    probeId: bigint,
    nowMs: number
  ): boolean {
    const current = this.peers.get(nodeRoutingId);
    if (current === undefined || current.connectionId !== connectionId) return false;
    return current.acknowledge(probeId, nowMs);
  }

  /** Returns the Rule 4 confirmation number attached to `probeId`, or `0` if it is not current. */
  confirmationOf(nodeRoutingId: string, connectionId: string | bigint, probeId: bigint): number {
    const current = this.peers.get(nodeRoutingId);
    if (
      current === undefined ||
      current.connectionId !== connectionId ||
      current.outstandingProbe !== probeId
    )
      return 0;
    return current.confirmation;
  }

  /** Replaces the waiting probe with a fresh ID for a Rule 4 stall confirmation (§5.1). */
  renewProbe(
    nodeRoutingId: string,
    connectionId: string | bigint,
    confirmation: number,
    nowMs: number
  ): ServiceProbe | undefined {
    const current = this.peers.get(nodeRoutingId);
    if (current === undefined || current.connectionId !== connectionId) return undefined;
    const probeId = current.replaceProbe(this.allocateProbeId(), confirmation, nowMs);
    this.nextDueMs = Math.min(this.nextDueMs, current.nextProbeMs, current.deadlineMs);
    return { nodeRoutingId, connectionId, probeId };
  }

  acknowledgeProbe(
    nodeRoutingId: string,
    connectionId: string | bigint,
    probeId: bigint
  ): ServiceProbe | undefined {
    const current = this.peers.get(nodeRoutingId);
    if (probeId <= 0n || current === undefined || current.connectionId !== connectionId) {
      return undefined;
    }
    return { nodeRoutingId, connectionId, probeId };
  }

  tick(nowMs: number): ServiceLivenessTick {
    if (nowMs < this.nextDeadlineMs()) return NO_LIVENESS_WORK;
    const probes: ServiceProbe[] = [];
    const timedOutNodes: string[] = [];
    let nextDueMs = Number.POSITIVE_INFINITY;
    for (const [nodeRoutingId, peer] of this.peers) {
      if (peer.isExpired(nowMs)) {
        timedOutNodes.push(nodeRoutingId);
        this.peers.delete(nodeRoutingId);
        continue;
      }
      const probeId = peer.tryGetProbe(nowMs, this.allocateProbeId);
      if (probeId !== undefined)
        probes.push({ nodeRoutingId, connectionId: peer.connectionId, probeId });
      nextDueMs = Math.min(nextDueMs, peer.nextProbeMs, peer.deadlineMs);
    }
    this.nextDueMs = nextDueMs;
    timedOutNodes.sort();
    return { probes, timedOutNodes };
  }

  get size(): number {
    return this.peers.size;
  }

  private readonly allocateProbeId = (): bigint => {
    const result = this.nextProbeId++;
    if (this.nextProbeId > UINT64_MAX) this.nextProbeId = 1n;
    return result;
  };
}

function requireIdentity(value: string, field: string): void {
  if (value.length === 0) throw new TypeError(`${field} must be non-empty.`);
}
