import { isDeepStrictEqual } from 'node:util';
import { SERVICE_RELOCATION_AUTHORITY_PHASE } from '../foundation/service-wire-constants';
import { decodeActorAuthorityPayload } from '../actors/actor-authority-payload-codec';
import { decodeRoutingId, routingIdsEqual } from '../routing-id';
import { encodeAuthorityKey } from './authority-key-codec';
import type {
  ZLinkAuthorityKey,
  ZLinkAuthorityMutation,
  ZLinkAuthoritySnapshot
} from './internal-location-contracts';
import { ZLINK_MAX_ROUTING_ID_BYTES } from '../../contracts/Common/CoreTypes';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} from '../../contracts/Errors/ZLinkFrameworkException';

/** Location runtime §2.3, §9.1: the authority record owns durable relocation progress. */
export interface AuthorityRelocationFence {
  readonly nodeRid: string;
  readonly nodeGeneration: bigint;
  readonly ownerId: string;
  readonly ownerLeaseGeneration: bigint;
}

export interface AuthorityRelocation {
  readonly relocationId: string;
  readonly phase: (typeof phases)[number];
  readonly source: AuthorityRelocationFence;
  readonly target: (AuthorityRelocationFence & { readonly attemptGeneration: bigint }) | null;
  readonly coordinator: AuthorityRelocationFence & { readonly expectedStoreVersion: string };
  readonly sourceInventorySha256: string;
  readonly applicationVersion: bigint;
}

const { preparing, captured, prepared, committed, completed, aborted } =
  SERVICE_RELOCATION_AUTHORITY_PHASE;
const phases = [
  preparing,
  captured,
  prepared,
  committed,
  SERVICE_RELOCATION_AUTHORITY_PHASE.activating,
  SERVICE_RELOCATION_AUTHORITY_PHASE.activated,
  SERVICE_RELOCATION_AUTHORITY_PHASE.cleaning,
  completed,
  aborted
] as const;

export function hasReachedAuthorityRelocationPhase(
  relocation: AuthorityRelocation | undefined,
  boundary: AuthorityRelocation['phase']
): boolean {
  return (
    relocation !== undefined &&
    phases.indexOf(relocation.phase) >= phases.indexOf(boundary) &&
    relocation.phase !== aborted
  );
}

export function isPreparedAuthorityRelocation(
  relocation: AuthorityRelocation | undefined,
  aggregateId: string
): relocation is AuthorityRelocation & { readonly phase: 'prepared' } {
  return relocation?.relocationId === aggregateId && relocation.phase === prepared;
}

export function commitAuthorityRelocation(
  relocation: AuthorityRelocation | undefined,
  aggregateId: string,
  targetAttemptGeneration?: bigint
): AuthorityRelocation | undefined {
  if (
    !isPreparedAuthorityRelocation(relocation, aggregateId) ||
    (targetAttemptGeneration !== undefined &&
      relocation.target?.attemptGeneration !== targetAttemptGeneration)
  )
    return undefined;
  return {
    ...relocation,
    phase: 'committed'
  };
}

/** Replaces only the representative's same-target Prepared attempt. */
export function replaceAuthorityRelocationAttempt(
  current: AuthorityRelocation | undefined,
  replacement: AuthorityRelocation | undefined
): AuthorityRelocation | undefined {
  // The same request stays the same request in any phase.
  if (isDeepStrictEqual(current, replacement)) return current;
  if (
    current?.phase !== 'prepared' ||
    replacement?.phase !== 'prepared' ||
    replacement.relocationId !== current.relocationId ||
    current.target === null ||
    replacement.target === null ||
    (replacement.target.attemptGeneration !== current.target.attemptGeneration &&
      replacement.target.attemptGeneration !== current.target.attemptGeneration + 1n) ||
    current.source.nodeRid !== replacement.source.nodeRid ||
    current.source.nodeGeneration !== replacement.source.nodeGeneration ||
    current.source.ownerId !== replacement.source.ownerId ||
    current.source.ownerLeaseGeneration !== replacement.source.ownerLeaseGeneration ||
    current.target.nodeRid !== replacement.target.nodeRid ||
    current.target.nodeGeneration !== replacement.target.nodeGeneration ||
    current.target.ownerId !== replacement.target.ownerId ||
    current.target.ownerLeaseGeneration !== replacement.target.ownerLeaseGeneration ||
    current.coordinator.nodeRid !== replacement.coordinator.nodeRid ||
    current.coordinator.nodeGeneration !== replacement.coordinator.nodeGeneration ||
    current.coordinator.ownerId !== replacement.coordinator.ownerId ||
    current.coordinator.ownerLeaseGeneration !== replacement.coordinator.ownerLeaseGeneration ||
    current.coordinator.expectedStoreVersion !== replacement.coordinator.expectedStoreVersion ||
    current.sourceInventorySha256 !== replacement.sourceInventorySha256 ||
    current.applicationVersion !== replacement.applicationVersion
  )
    return undefined;
  return replacement.target.attemptGeneration === current.target.attemptGeneration
    ? current
    : replacement;
}

/** NewOwner validates the prepared identity and the payload published for it. */
export function standaloneActorOwnerChange(
  key: ZLinkAuthorityKey,
  current: Pick<ZLinkAuthoritySnapshot, 'allocation' | 'relocation'>,
  mutation: Extract<ZLinkAuthorityMutation, { kind: 'newOwner' }>
) {
  if (current.allocation.objectKind !== 'actor') return undefined;
  const relocation = commitAuthorityRelocation(current.relocation, mutation.relocationId);
  const target = relocation?.target;
  if (
    relocation === undefined ||
    target == null ||
    target.attemptGeneration !== mutation.targetAttemptGeneration
  )
    return undefined;
  const owner = { ownerId: target.ownerId, leaseGeneration: target.ownerLeaseGeneration };
  const descriptor = {
    meshName: current.allocation.descriptor.meshName,
    rid: decodeRoutingId('', target.nodeRid)
  };
  const actor = decodeActorAuthorityPayload(mutation.payload);
  if (
    actor === undefined ||
    actor.ownerId !== owner.ownerId ||
    actor.ownerLeaseGeneration !== owner.leaseGeneration ||
    actor.meshName !== descriptor.meshName ||
    !routingIdsEqual(actor.nodeRid, descriptor.rid) ||
    actor.nodeGeneration !== target.nodeGeneration ||
    encodeAuthorityKey('actor', actor.actorId).value !== key.value ||
    actor.stableType !== current.allocation.stableType
  )
    return undefined;

  return {
    actor,
    owner,
    relocation,
    allocation: {
      ...current.allocation,
      descriptor,
      descriptorLifecycleGeneration: target.nodeGeneration
    }
  };
}

export interface AuthorityAggregateMarker {
  readonly aggregateId: string;
  readonly aggregateGeneration: bigint;
  readonly index: number;
  readonly expectedStoreVersion: string;
  readonly ownerTransition: 'preserve' | 'newOwner';
  readonly targetAuthorityOwnerGeneration: bigint;
  readonly authorityPayloadSha256: string;
  readonly membershipMutationSha256: string;
}

const markerFields = [
  'aggregateId',
  'aggregateGeneration',
  'index',
  'expectedStoreVersion',
  'ownerTransition',
  'targetAuthorityOwnerGeneration',
  'authorityPayloadSha256',
  'membershipMutationSha256'
] as const;

export function encodeAuthorityAggregate(
  marker: AuthorityAggregateMarker | undefined,
  relocation: AuthorityRelocation | undefined
): Record<string, unknown> | undefined {
  if (marker === undefined && relocation === undefined) return undefined;
  const value = JSON.parse(
    JSON.stringify(
      { ...marker, ...(relocation === undefined ? {} : { relocation }) },
      (_key, item: unknown) => (typeof item === 'bigint' ? item.toString() : item)
    )
  ) as Record<string, unknown>;
  decodeAuthorityAggregate(value);
  return value;
}

export function decodeAuthorityAggregate(value: unknown): {
  marker: AuthorityAggregateMarker | undefined;
  relocation: AuthorityRelocation | undefined;
} {
  if (value === undefined) return { marker: undefined, relocation: undefined };
  const aggregate = object(value);
  const present = markerFields.filter((field) => aggregate[field] !== undefined);
  if (
    (present.length !== 0 && present.length !== markerFields.length) ||
    (present.length === 0 && aggregate.relocation === undefined)
  )
    throw new TypeError('Authority aggregate marker must be complete or absent.');
  const marker =
    present.length === 0
      ? undefined
      : {
          aggregateId: text(aggregate.aggregateId),
          aggregateGeneration: integer(aggregate.aggregateGeneration),
          index: aggregate.index as number,
          expectedStoreVersion: text(aggregate.expectedStoreVersion),
          ownerTransition: aggregate.ownerTransition as AuthorityAggregateMarker['ownerTransition'],
          targetAuthorityOwnerGeneration: integer(aggregate.targetAuthorityOwnerGeneration),
          authorityPayloadSha256: text(aggregate.authorityPayloadSha256),
          membershipMutationSha256: text(aggregate.membershipMutationSha256)
        };
  if (aggregate.relocation === undefined) return { marker, relocation: undefined };
  const state = object(aggregate.relocation);
  const phase = text(state.phase) as AuthorityRelocation['phase'];
  if (
    !(phases as readonly string[]).includes(phase) ||
    !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(text(state.relocationId)) ||
    !/^[0-9a-f]{64}$/.test(text(state.sourceInventorySha256))
  )
    throw new TypeError('Authority relocation identity or phase is invalid.');
  const target =
    state.target === null
      ? null
      : {
          ...fence(state.target),
          attemptGeneration: nonzeroInteger(object(state.target).attemptGeneration)
        };
  if (
    ((phase === 'preparing' || phase === 'captured') && target !== null) ||
    (phase !== 'preparing' && phase !== 'captured' && phase !== 'aborted' && target === null)
  )
    throw new TypeError('Authority relocation target does not match its phase.');
  const relocation: AuthorityRelocation = {
    relocationId: text(state.relocationId),
    phase,
    source: fence(state.source),
    target,
    coordinator: {
      ...fence(state.coordinator),
      expectedStoreVersion: text(object(state.coordinator).expectedStoreVersion)
    },
    sourceInventorySha256: text(state.sourceInventorySha256),
    applicationVersion: integer(state.applicationVersion)
  };
  if (Object.keys(state).length !== Object.keys(relocation).length)
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.DataLost,
      'DataLost: Authority relocation contains unknown fields.'
    );
  return { marker, relocation };
}

function object(value: unknown): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    throw new TypeError('Authority relocation object is invalid.');
  return value as Record<string, unknown>;
}
function text(value: unknown): string {
  if (typeof value !== 'string' || value.length === 0)
    throw new TypeError('Authority relocation text is invalid.');
  return value;
}
function integer(value: unknown): bigint {
  if (
    typeof value !== 'string' ||
    !/^(0|[1-9][0-9]*)$/.test(value) ||
    BigInt(value) > 0xffffffffffffffffn
  )
    throw new TypeError('Authority relocation integer must be a decimal uint64 string.');
  return BigInt(value);
}
function nonzeroInteger(value: unknown): bigint {
  const result = integer(value);
  if (result === 0n) throw new TypeError('Authority relocation fence generation must be nonzero.');
  return result;
}

function fence(value: unknown): AuthorityRelocationFence {
  const item = object(value);
  const nodeRid = text(item.nodeRid);
  if (
    nodeRid.length > 2 * ZLINK_MAX_ROUTING_ID_BYTES ||
    nodeRid.length % 2 !== 0 ||
    /[^0-9a-f]/.test(nodeRid)
  )
    throw new TypeError('Authority relocation node RID must be canonical hex.');
  return {
    nodeRid,
    nodeGeneration: nonzeroInteger(item.nodeGeneration),
    ownerId: text(item.ownerId),
    ownerLeaseGeneration: nonzeroInteger(item.ownerLeaseGeneration)
  };
}
