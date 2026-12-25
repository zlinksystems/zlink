import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import type { ZLinkAuthoritySnapshot } from '../locations/internal-location-contracts';
import type { ServiceRelocationEnvelope } from './service-relocation-runtime';

export interface ServiceRelocationStaging {
  readonly id: string;
}

export interface ServiceRelocationRestoreOwner<TStaging extends ServiceRelocationStaging> {
  prepare(envelope: ServiceRelocationEnvelope, signal?: AbortSignal): Promise<TStaging>;
  publish(
    staging: TStaging,
    authority: ZLinkAuthoritySnapshot,
    signal?: AbortSignal
  ): Promise<void>;
  restoreSavedWork(staging: TStaging, signal?: AbortSignal): Promise<void>;
  normalize(
    staging: TStaging,
    authority: ZLinkAuthoritySnapshot,
    signal?: AbortSignal
  ): Promise<void>;
  openAdmission(staging: TStaging, signal?: AbortSignal): Promise<void>;
  abort(staging: TStaging): Promise<void> | void;
}

export class ServiceRelocationPostCommitError extends Error {
  constructor(
    readonly staging: ServiceRelocationStaging,
    readonly cause: unknown
  ) {
    super('Relocation owner committed, but target publication failed.');
    this.name = 'ServiceRelocationPostCommitError';
  }
}

export class ServiceRelocationAuthorityUnsettledAtStopError extends ZLinkFrameworkException {
  constructor(cause: unknown) {
    super(
      ZLinkFrameworkErrorKind.Unavailable,
      'Relocation authority was unsettled at the host stop deadline.',
      cause
    );
  }
}

/**
 * A relocation whose settled authority leaves the host in `Error` with
 * `Blocked/RelocationFailed` (spec 30 §13): the source owner lease ended
 * before its Preserve fence succeeded, or units settled on both the source
 * and the target.
 */
export class ServiceRelocationAuthorityError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'ServiceRelocationAuthorityError';
  }
}

const actorJoinSourcePreservedErrors = new WeakSet<object>();

/**
 * Records that an accepted-relay Actor Join already confirmed source ownership
 * via Preserve and delivered its terminal Failed completion callback before
 * reopening the barrier, without altering the thrown error identity or message.
 */
export function markActorJoinSourcePreserved(error: unknown): void {
  if (typeof error === 'object' && error !== null) {
    actorJoinSourcePreservedErrors.add(error);
  }
}

export function isActorJoinSourcePreserved(error: unknown): boolean {
  return typeof error === 'object' && error !== null && actorJoinSourcePreservedErrors.has(error);
}
