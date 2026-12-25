import type { ZLinkLocationOptionValues } from '../RouteMesh';
import {
  ZLINK_OWNER_LEASE_FENCING_MARGIN_MS,
  ZLINK_OWNER_LEASE_RENEW_INTERVAL_MS,
  ZLINK_OWNER_LEASE_RENEW_TIMEOUT_MS,
  ZLINK_OWNER_LEASE_TTL_MS
} from '../../runtime/foundation/service-wire-constants';

const ownerLeaseRenewIntervalMs = ZLINK_OWNER_LEASE_RENEW_INTERVAL_MS;
const ownerLeaseTtlMs = ZLINK_OWNER_LEASE_TTL_MS;
const ownerLeaseRenewTimeoutMs = ZLINK_OWNER_LEASE_RENEW_TIMEOUT_MS;
const ownerLeaseFencingMarginMs = ZLINK_OWNER_LEASE_FENCING_MARGIN_MS;

export interface ZLinkLocationOptions {
  ownerLeaseRenewIntervalMs(value: number): this;
  ownerLeaseTtlMs(value: number): this;
  ownerIsolationTimeoutMs(value: number): this;
  storeOutageRetention(value: boolean): this;
  pollingIntervalMs(value: number): this;
  storeFailureGraceMs(value: number): this;
  ownerLeaseFencingMarginMs(value: number): this;
  ownerLeaseRenewTimeoutMs(value: number): this;
  routeCacheMaxAgeMs(value: number): this;
  messageFollowDurationMs(value: number): this;
  sessionRelocationSealTimeoutMs(value: number): this;
  relocationCutoverWaitTimeoutMs(value: number): this;
  relocationPayloadChunkLimitBytes(value: number): this;
  relocationInFlightPayloadBudgetBytes(value: number): this;
  relocationNodeInFlightPayloadBudgetBytes(value: number): this;
}

export type ZLinkLocationOptionOverrides = Partial<ZLinkLocationOptionValues> & {
  readonly listPageSize?: number;
};

/** Every option with its default. The isolation timeout stays absent when it follows the TTL. */
export type ZLinkResolvedLocationOptions = Required<
  Omit<ZLinkLocationOptionOverrides, 'ownerIsolationTimeoutMs'>
> &
  Pick<ZLinkLocationOptionOverrides, 'ownerIsolationTimeoutMs'>;

export const zlinkRuntimeDefaultLocationOptions: Readonly<
  ZLinkLocationOptionValues & { readonly listPageSize: number }
> = {
  ownerLeaseRenewIntervalMs,
  ownerLeaseTtlMs,
  storeOutageRetention: false,
  pollingIntervalMs: 1000,
  listPageSize: 100,
  storeFailureGraceMs: 30000,
  ownerLeaseFencingMarginMs,
  ownerLeaseRenewTimeoutMs,
  routeCacheMaxAgeMs: 15000,
  messageFollowDurationMs: 30000,
  sessionRelocationSealTimeoutMs: 3000,
  relocationCutoverWaitTimeoutMs: 1000,
  relocationPayloadChunkLimitBytes: 262144,
  relocationInFlightPayloadBudgetBytes: 16777216,
  relocationNodeInFlightPayloadBudgetBytes: 0
};

export const zlinkDefaultLocationOptions: Readonly<ZLinkLocationOptionValues> =
  zlinkRuntimeDefaultLocationOptions;
