/**
 * The kind of source a job came from. It decides when a new permit is withheld.
 * - `local`: a call on this host.
 * - `remote`: RouteMesh or a ClientServer Server, whose senders receive `PAUSED`.
 * - `unpausable`: STREAM, PUB/SUB or Classic fanout, whose senders cannot be told to pause.
 */
export type ApplicationJobOrigin = 'local' | 'remote' | 'unpausable';

export interface ApplicationJobPermitPort {
  /** True after this permit returned its capacity; an accepted record then reacquires one. */
  readonly isReleased: boolean;
  /** Counts this record as a waiting job again after durable FIFO ownership. It never waits. */
  reacquire?(): ApplicationJobPermitPort;
  readonly origin: ApplicationJobOrigin;
  readonly detachedForHandlerTurn: boolean;
  /** Moves the permit to a waiting job that retains `payloadBytes`, headers included. */
  markApplicationQueued(payloadBytes: number): void;
  /** Transfers ingress-record cleanup to a detached exact-target handler turn. */
  detachForHandlerTurn(): void;
  releaseBeforeHandler(): void;
  releaseAfterInternalProcessing(): void;
  /** Returns reusable reservation storage only after its ingress lifetime ends. */
  releaseStorage?(): void;
}

export interface ApplicationJobReceiveRotationPort {
  reserve(): void;
  take(): ApplicationJobPermitPort | undefined;
  releaseUnused(): void;
}

export interface ApplicationJobQueuePort {
  createReceiveRotation(
    capacity: number,
    origin: ApplicationJobOrigin
  ): ApplicationJobReceiveRotationPort;
  acquire(
    signal: AbortSignal | undefined,
    origin: ApplicationJobOrigin
  ): Promise<ApplicationJobPermitPort>;
  /** Permit for a job whose payload is already in memory. It never waits. */
  takeResident(origin: ApplicationJobOrigin): ApplicationJobPermitPort;
  /** Returns a grant now, or registers one waiter that later calls resume. */
  acquireOrResume(
    resume: (permit: ApplicationJobPermitPort) => void,
    reject: (reason: unknown) => void,
    signal: AbortSignal | undefined,
    origin: ApplicationJobOrigin
  ): ApplicationJobPermitPort | undefined;
  registerReceiveFlowTarget?(
    identity: object,
    applyState: (state: 'running' | 'paused') => void,
    failureSink?: (error: unknown) => void
  ): boolean;
  unregisterReceiveFlowTarget?(identity: object): void;
  pressureState?(): 'running' | 'paused';
  pressureTransition?(): {
    readonly state: 'running' | 'paused';
    readonly sequence: bigint;
  };
  onPressureStateChange?(
    listener: (state: 'running' | 'paused', sequence: bigint) => void
  ): () => void;
  recordFlowStateConfigFailure?(): void;
}
