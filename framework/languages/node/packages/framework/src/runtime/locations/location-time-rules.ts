import { ZLinkConfigurationException } from '../../contracts/Configuration/ConfigurationException';
import type { ZLinkLocationOptionValues } from '../../contracts/RouteMesh';
import { DEFAULT_SERVICE_PROBE_INTERVAL_MS } from '../foundation/service-liveness-registry';
import { UNRESOLVED_RENEWAL_WINDOW_MS } from './execution-right';

/** Location runtime §5: the default isolation timeout, counted from the owner lease TTL. */
const ISOLATION_BEYOND_LEASE_TTL_MS = 30_000;
// etcd provider §4.1: Store time may run ahead of real time by 0.0005 * time + 1 s.
const STORE_CLOCK_DRIFT_DIVISOR = 2_000;
const STORE_CLOCK_STEP_MS = 1_000;

type LeaseTimes = Pick<
  ZLinkLocationOptionValues,
  | 'ownerLeaseRenewIntervalMs'
  | 'ownerLeaseRenewTimeoutMs'
  | 'ownerLeaseTtlMs'
  | 'ownerLeaseFencingMarginMs'
  | 'ownerIsolationTimeoutMs'
>;

/** How long a host that reaches neither the Store nor another object host keeps running. */
function isolationTimeoutMs(options: LeaseTimes): number {
  return options.ownerIsolationTimeoutMs ?? options.ownerLeaseTtlMs + ISOLATION_BEYOND_LEASE_TTL_MS;
}

/** The release wait of a host that leaves the isolation timeout at its default (§6.1). */
export function defaultOwnerLeaseReleaseWaitMs(fencingMarginMs: number): number {
  return ISOLATION_BEYOND_LEASE_TTL_MS + fencingMarginMs;
}

/** How long another host waits after it first sees an owner lease invalid (§6.1). */
export function ownerLeaseReleaseWaitMs(options: LeaseTimes): number {
  return (
    isolationTimeoutMs(options) + options.ownerLeaseFencingMarginMs - options.ownerLeaseTtlMs
  );
}

/** The relations between the owner lease settings (Location runtime §5). */
export function validateOwnerLeaseTimes(options: LeaseTimes): void {
  const intervalMs = options.ownerLeaseRenewIntervalMs;
  const renewTimeoutMs = options.ownerLeaseRenewTimeoutMs;
  const ttlMs = options.ownerLeaseTtlMs;
  const marginMs = options.ownerLeaseFencingMarginMs;
  const releasedMs = isolationTimeoutMs(options) + marginMs;

  if (Math.max(intervalMs, renewTimeoutMs) + renewTimeoutMs >= ttlMs - marginMs) {
    throw new ZLinkConfigurationException(
      'max(ownerLeaseRenewIntervalMs, ownerLeaseRenewTimeoutMs) + ownerLeaseRenewTimeoutMs must be less than ownerLeaseTtlMs - ownerLeaseFencingMarginMs.'
    );
  }
  // 0.0005 * released + step <= margin, without the fraction.
  if (releasedMs > (marginMs - STORE_CLOCK_STEP_MS) * STORE_CLOCK_DRIFT_DIVISOR) {
    throw new ZLinkConfigurationException(
      '0.0005 * (ownerIsolationTimeoutMs + ownerLeaseFencingMarginMs) + 1000 must not be greater than ownerLeaseFencingMarginMs.'
    );
  }
  const expiryKnownMs = UNRESOLVED_RENEWAL_WINDOW_MS + renewTimeoutMs + ttlMs;
  const newsArrivesMs = intervalMs + renewTimeoutMs + DEFAULT_SERVICE_PROBE_INTERVAL_MS;
  if (expiryKnownMs + newsArrivesMs >= releasedMs) {
    throw new ZLinkConfigurationException(
      '(10000 + ownerLeaseRenewTimeoutMs + ownerLeaseTtlMs) + (ownerLeaseRenewIntervalMs + ownerLeaseRenewTimeoutMs + 5000) must be less than ownerIsolationTimeoutMs + ownerLeaseFencingMarginMs.'
    );
  }
}
