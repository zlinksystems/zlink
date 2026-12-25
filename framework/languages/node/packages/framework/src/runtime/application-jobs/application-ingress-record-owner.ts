import type {
  ApplicationJobOrigin,
  ApplicationJobPermitPort,
  ApplicationJobQueuePort
} from './contracts';

export type ApplicationJobRecordDomain = 'application' | 'infrastructure';

export interface IngressRecordPort {
  close(): void;
}

/**
 * Owns one raw ingress record from pre-receive reservation through every
 * derived mailbox job. Child jobs have independent queue permits while the
 * ordinary Framework-owned ingress record closes after the last child terminal.
 */
export class ApplicationIngressRecordOwner {
  private closed = false;

  private constructor(private readonly shared: SharedIngressRecordState) {}

  static create(
    queue: ApplicationJobQueuePort,
    initialPermit: ApplicationJobPermitPort,
    record: IngressRecordPort,
    payloadBytes: number
  ): ApplicationIngressRecordOwner {
    return new ApplicationIngressRecordOwner(
      new SharedIngressRecordState(queue, initialPermit, record, payloadBytes)
    );
  }

  /** Bytes of every part of the record; each derived job counts all of them. */
  get payloadBytes(): number {
    return this.shared.payloadBytes;
  }

  retain(): ApplicationIngressRecordOwner {
    this.requireOpen();
    this.shared.retainOwner();
    return new ApplicationIngressRecordOwner(this.shared);
  }

  takeInitial(domain: ApplicationJobRecordDomain): ApplicationJobRecordLease {
    this.requireOpen();
    const job = this.shared.takeInitialPermit(domain);
    if (job === undefined) {
      throw new Error('Application ingress record initial permit was already transferred.');
    }
    return job;
  }

  /** Counts a record that waits in memory before its first job enters an owner queue. */
  countWaiting(): void {
    this.requireOpen();
    this.shared.countWaiting();
  }

  /** The first job takes the permit the record was received with; later ones never wait. */
  acquire(domain: ApplicationJobRecordDomain): ApplicationJobRecordLease {
    this.requireOpen();
    return this.shared.takeInitialPermit(domain) ?? this.shared.createResidentJob(domain);
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.shared.releaseOwner();
  }

  private requireOpen(): void {
    if (this.closed) throw ownerClosedError();
  }
}

/** Queue-permit child of one shared raw ingress record. */
export class ApplicationJobRecordLease implements ApplicationJobPermitPort {
  private ingressClosed = false;
  private processingTerminal = false;
  detachedForHandlerTurn = false;

  constructor(
    private readonly shared: SharedIngressRecordState,
    private permit: ApplicationJobPermitPort | undefined
  ) {}

  reacquire(): ApplicationJobPermitPort {
    const permit = this.shared.takeResidentPermit();
    permit.markApplicationQueued(this.shared.payloadBytes);
    return permit;
  }

  get isReleased(): boolean {
    return this.permit === undefined || this.permit.isReleased;
  }

  get origin(): ApplicationJobOrigin {
    return this.shared.origin;
  }

  markApplicationQueued(): void {
    // The shared record owner accounts each child when it acquires its permit.
  }

  detachForHandlerTurn(): void {
    this.detachedForHandlerTurn = true;
  }

  releaseBeforeHandler(): void {
    this.permit?.releaseBeforeHandler();
  }

  releaseAfterInternalProcessing(): void {
    this.processingTerminal = true;
    this.permit?.releaseAfterInternalProcessing();
    this.releaseJobIfTerminal();
  }

  close(): void {
    if (this.ingressClosed) return;
    this.ingressClosed = true;
    if (!this.detachedForHandlerTurn) {
      this.releaseAfterInternalProcessing();
      return;
    }
    this.releaseJobIfTerminal();
  }

  private releaseJobIfTerminal(): void {
    const permit = this.permit;
    if (permit === undefined || !this.ingressClosed || !this.processingTerminal) return;
    this.permit = undefined;
    try {
      this.shared.releaseJob();
    } finally {
      permit.releaseStorage?.();
    }
  }
}

class SharedIngressRecordState {
  private ownerCount = 1;
  private jobCount = 0;
  private initialCounted = false;
  private initialPermit?: ApplicationJobPermitPort;
  private recordClosed = false;
  readonly origin: ApplicationJobOrigin;

  constructor(
    private readonly queue: ApplicationJobQueuePort,
    initialPermit: ApplicationJobPermitPort,
    private readonly record: IngressRecordPort,
    readonly payloadBytes: number
  ) {
    this.origin = initialPermit.origin;
    this.initialPermit = initialPermit;
  }

  retainOwner(): void {
    if (this.recordClosed) throw ownerClosedError();
    this.ownerCount += 1;
  }

  releaseOwner(): void {
    if (this.ownerCount === 0) return;
    this.ownerCount -= 1;
    this.tryCloseIngressRecord();
  }

  countWaiting(): void {
    if (this.initialPermit === undefined || this.initialCounted) return;
    this.initialCounted = true;
    this.initialPermit.markApplicationQueued(this.payloadBytes);
  }

  takeInitialPermit(domain: ApplicationJobRecordDomain): ApplicationJobRecordLease | undefined {
    const permit = this.initialPermit;
    if (permit === undefined) return undefined;
    this.initialPermit = undefined;
    return this.createJob(permit, domain, this.initialCounted);
  }

  takeResidentPermit(): ApplicationJobPermitPort {
    return this.queue.takeResident(this.origin);
  }

  createResidentJob(domain: ApplicationJobRecordDomain): ApplicationJobRecordLease {
    return this.createJob(this.takeResidentPermit(), domain);
  }

  private createJob(
    permit: ApplicationJobPermitPort,
    domain: ApplicationJobRecordDomain,
    counted = false
  ): ApplicationJobRecordLease {
    this.jobCount += 1;
    try {
      if (domain === 'application' && !counted) permit.markApplicationQueued(this.payloadBytes);
      return new ApplicationJobRecordLease(this, permit);
    } catch (error) {
      this.jobCount -= 1;
      permit.releaseAfterInternalProcessing();
      this.tryCloseIngressRecord();
      throw error;
    }
  }

  releaseJob(): void {
    if (this.jobCount === 0) {
      throw new Error('Application ingress record job accounting underflow.');
    }
    this.jobCount -= 1;
    this.tryCloseIngressRecord();
  }

  private tryCloseIngressRecord(): void {
    if (this.ownerCount !== 0 || this.jobCount !== 0 || this.recordClosed) return;
    this.recordClosed = true;
    try {
      this.initialPermit?.releaseAfterInternalProcessing();
    } finally {
      this.initialPermit?.releaseStorage?.();
      this.initialPermit = undefined;
      this.record.close();
    }
  }
}

function ownerClosedError(): Error {
  const error = new Error('Application ingress record owner is closed.');
  error.name = 'AbortError';
  return error;
}
