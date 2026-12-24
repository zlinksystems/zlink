import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  type ZLinkStoreCondition
} from '../../contracts';
import type { ZLinkLocationOwnerToken } from './internal-location-contracts';

/**
 * The owner lease this host writes with. Location runtime §6.1: a batch that creates records
 * without the version of a record it read holds this lease, so a host that does not know yet that
 * the Store was emptied cannot write its old generations again.
 */
export class ZLinkWriterLease {
  private token?: ZLinkLocationOwnerToken;

  constructor(
    private readonly conditionOf: (owner: ZLinkLocationOwnerToken) => ZLinkStoreCondition,
    private readonly isLive: (
      owner: ZLinkLocationOwnerToken,
      signal?: AbortSignal
    ) => Promise<boolean>
  ) {}

  /** Called when the Store confirmed that this host holds the token. */
  hold(token: ZLinkLocationOwnerToken): void {
    this.token = token;
  }

  forget(): void {
    this.token = undefined;
  }

  get owner(): ZLinkLocationOwnerToken | undefined {
    return this.token;
  }

  /** Undefined when this host holds no lease. */
  condition(): ZLinkStoreCondition | undefined {
    return this.token === undefined ? undefined : this.conditionOf(this.token);
  }

  /** A refused batch must not be written again after the lease ended. */
  async isHeld(signal?: AbortSignal): Promise<boolean> {
    return this.token !== undefined && (await this.isLive(this.token, signal));
  }
}

export function writerLeaseEnded(): ZLinkFrameworkException {
  return new ZLinkFrameworkException(
    ZLinkFrameworkErrorKind.Unavailable,
    'This host does not hold the owner lease it writes with.'
  );
}
