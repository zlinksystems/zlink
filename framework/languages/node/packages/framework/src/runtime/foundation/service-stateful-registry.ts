import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import {
  ZLINK_MAX_IDENTITY_TEXT_BYTES,
  ZLINK_MAX_ROUTING_ID_BYTES
} from '../../contracts/Common/CoreTypes';
import type { ZLinkMeshNodeDescriptor } from '../../contracts/Locations/Rows';
import { encodeRoutingIdStorageHex, routingIdsEqual } from '../routing-id';
import { encodeServiceWireRoutingId } from './service-wire-binary-primitives';
import { OperationRegistry, type PendingOperation } from './operation-registry';

export type ServiceSpotKind = 'entry' | 'user' | 'instance';

export interface ServiceSpotRef {
  readonly spotId: string;
  readonly generation: bigint;
}

export interface ServiceActorRef {
  readonly nodeRid: string;
  readonly actorId: string;
  readonly generation: bigint;
}

interface ServiceSpotStateBase {
  readonly ref: ServiceSpotRef;
  readonly stableType: string;
  readonly authorityOwnerGeneration: bigint;
  readonly state: 'ready' | 'closing';
}

export interface ServiceEntrySpotState extends ServiceSpotStateBase {
  readonly kind: 'entry';
  readonly stableType: 'entry';
  readonly state: 'ready';
}

export interface ServiceUserSpotState extends ServiceSpotStateBase {
  readonly kind: 'user';
}

export interface ServiceInstanceSpotState extends ServiceSpotStateBase {
  readonly kind: 'instance';
}

export type ServiceSpotState =
  ServiceEntrySpotState | ServiceUserSpotState | ServiceInstanceSpotState;

export interface ServiceActorState {
  readonly ref: ServiceActorRef;
  readonly authorityOwnerGeneration: bigint;
  readonly spot: ServiceSpotRef;
  readonly membershipEpoch: bigint;
}

export interface ServiceSessionBinding {
  readonly actor: ServiceActorRef;
  readonly sessionRid: string;
  readonly sessionOwnerNodeRid: string;
  /** Lifecycle/lease fence of the session owner, when supplied by the owner. */
  readonly sessionOwnerNodeGeneration?: bigint;
  readonly sessionOwnerId?: string;
  readonly sessionOwnerLeaseGeneration?: bigint;
  readonly bindingGeneration: bigint;
  readonly membershipEpoch: bigint;
}

interface ServiceSessionBindingEntry {
  binding: ServiceSessionBinding;
  lastAcceptedSequence: bigint;
}

export interface ServiceObjectReservation {
  readonly id: bigint;
  readonly objectKind: 'actor' | 'userSpot' | 'instanceSpot';
  readonly key: string;
  readonly stableType: string;
  readonly generation: bigint;
  readonly attempt: bigint;
}

export type ServiceReservationResult =
  | { readonly kind: 'reserved'; readonly reservation: ServiceObjectReservation }
  | {
      readonly kind: 'existing';
      readonly spot?: ServiceSpotState;
      readonly actor?: ServiceActorState;
    }
  | { readonly kind: 'typeMismatch' }
  | { readonly kind: 'attemptStale' };

export interface ServiceMembershipTransition {
  readonly actor: ServiceActorState;
  readonly previousSpot: ServiceSpotRef;
  readonly currentSpot: ServiceSpotRef;
  readonly previousMembershipEpoch: bigint;
  readonly currentMembershipEpoch: bigint;
}

export class ServiceStaleGenerationError extends Error {
  constructor(
    readonly objectKind: 'actor' | 'spot' | 'binding',
    readonly key: string,
    message = `${objectKind} '${key}' generation is stale.`
  ) {
    super(message);
    this.name = 'ServiceStaleGenerationError';
  }
}

/**
 * Owns the stateful identity and fencing rules that used to be split across
 * Core service tables. Network transport and application materialization stay
 * outside this module.
 */
export class ServiceStatefulRegistry {
  private readonly spots = new Map<string, ServiceSpotState>();
  private readonly spotTypes = new Map<
    string,
    { readonly kind: ServiceSpotKind; readonly stableType: string }
  >();
  private readonly actors = new Map<string, ServiceActorState>();
  private readonly actorTypes = new Map<string, string>();
  private readonly bindings = new Map<string, ServiceSessionBindingEntry>();
  private readonly reservations = new Map<string, ServiceObjectReservation>();
  private readonly spotGenerations = new Map<string, bigint>();
  private readonly actorGenerations = new Map<string, bigint>();
  private readonly reservationAttempts = new Map<string, bigint>();
  private readonly turns = new Map<string, Promise<void>>();
  private nextReservationId = 1n;

  constructor(
    readonly nodeRid: string,
    readonly nodeGeneration: bigint,
    private readonly entrySpotId: string = typeof nodeRid === 'string'
      ? nodeRid
      : String(nodeRid).slice(0, ZLINK_MAX_IDENTITY_TEXT_BYTES)
  ) {
    requireNodeRid(nodeRid);
    requirePositive(nodeGeneration, 'nodeGeneration');
  }

  createEntrySpot(): ServiceSpotState {
    const current = this.spots.get(this.entrySpotId);
    if (current !== undefined) return current;
    return this.restoreSpotCore(
      { spotId: this.entrySpotId, generation: this.nodeGeneration },
      'entry',
      'entry',
      this.nodeGeneration
    );
  }

  createSpot(
    spotId: string,
    kind: Exclude<ServiceSpotKind, 'entry'> = 'user',
    stableType: string = kind
  ): ServiceSpotState {
    return this.createSpotCore(spotId, kind, stableType);
  }

  private createSpotCore(
    spotId: string,
    kind: Exclude<ServiceSpotKind, 'entry'> = 'user',
    stableType: string = kind
  ): ServiceSpotState {
    requireText(spotId, 'spotId');
    requireText(stableType, 'stableType');
    const current = this.spots.get(spotId);
    if (current !== undefined) {
      if (current.kind !== kind || current.stableType !== stableType) {
        throw new TypeError(`Spot '${spotId}' is already registered with another kind or type.`);
      }
      return current;
    }
    const assigned = this.spotTypes.get(spotId);
    if (assigned !== undefined && (assigned.kind !== kind || assigned.stableType !== stableType)) {
      throw new TypeError(`Spot '${spotId}' is assigned to another kind or type.`);
    }
    const generation = (this.spotGenerations.get(spotId) ?? 0n) + 1n;
    this.spotGenerations.set(spotId, generation);
    const created = createSpotState({ spotId, generation }, kind, stableType, generation);
    this.spotTypes.set(spotId, Object.freeze({ kind, stableType }));
    this.spots.set(spotId, created);
    return created;
  }

  spot(spotId: string): ServiceSpotState | undefined {
    return this.spots.get(spotId);
  }

  isRetiredInstanceSpot(spotId: string): boolean {
    return !this.spots.has(spotId) && this.spotTypes.get(spotId)?.kind === 'instance';
  }

  restoreSpot(
    ref: ServiceSpotRef,
    kind: ServiceSpotKind,
    stableType: string,
    authorityOwnerGeneration: bigint
  ): ServiceSpotState {
    return this.restoreSpotCore(ref, kind, stableType, authorityOwnerGeneration);
  }

  private restoreSpotCore(
    ref: ServiceSpotRef,
    kind: ServiceSpotKind,
    stableType: string,
    authorityOwnerGeneration: bigint
  ): ServiceSpotState {
    requireText(ref.spotId, 'spotId');
    requirePositive(ref.generation, 'spot.generation');
    requireText(stableType, 'stableType');
    requirePositive(authorityOwnerGeneration, 'authorityOwnerGeneration');
    if (
      kind === 'entry' &&
      (ref.spotId !== this.entrySpotId ||
        ref.generation !== this.nodeGeneration ||
        stableType !== 'entry')
    ) {
      throw new TypeError('Entry Spot identity is fixed by the owning node lifecycle.');
    }
    const current = this.spots.get(ref.spotId);
    if (current !== undefined && current.ref.generation > ref.generation) {
      throw new ServiceStaleGenerationError('spot', ref.spotId);
    }
    const assigned = this.spotTypes.get(ref.spotId);
    if (assigned !== undefined && (assigned.kind !== kind || assigned.stableType !== stableType)) {
      throw new TypeError(`Spot '${ref.spotId}' is assigned to another kind or type.`);
    }
    const restored = createSpotState(ref, kind, stableType, authorityOwnerGeneration);
    this.spotGenerations.set(
      ref.spotId,
      max(this.spotGenerations.get(ref.spotId) ?? 0n, ref.generation)
    );
    this.spotTypes.set(ref.spotId, Object.freeze({ kind, stableType }));
    this.spots.set(ref.spotId, restored);
    return restored;
  }

  requireSpot(ref: ServiceSpotRef): ServiceSpotState {
    return this.requireSpotCore(ref);
  }

  private requireSpotCore(ref: ServiceSpotRef): ServiceSpotState {
    const current = this.spots.get(ref.spotId);
    if (
      current === undefined ||
      current.ref.generation !== ref.generation ||
      current.state !== 'ready'
    ) {
      throw new ServiceStaleGenerationError('spot', ref.spotId);
    }
    return current;
  }

  closeSpot(ref: ServiceSpotRef): boolean {
    const current = this.requireSpotCore(ref);
    if (current.kind === 'entry') return false;
    for (const actor of this.actors.values()) {
      if (actor.spot.spotId === ref.spotId && actor.spot.generation === ref.generation) {
        return false;
      }
    }
    this.spots.set(ref.spotId, Object.freeze({ ...current, state: 'closing' }));
    this.spots.delete(ref.spotId);
    return true;
  }

  createActor(
    actorId: string,
    stableType = 'actor',
    initialSpot?: ServiceSpotRef
  ): ServiceActorState {
    return this.createActorCore(actorId, stableType, initialSpot);
  }

  private createActorCore(
    actorId: string,
    stableType = 'actor',
    initialSpot = this.createEntrySpot().ref
  ): ServiceActorState {
    requireText(actorId, 'actorId');
    requireText(stableType, 'stableType');
    this.requireSpotCore(initialSpot);
    const current = this.actors.get(actorId);
    if (current !== undefined) {
      if (this.actorTypes.get(actorId) !== stableType) {
        throw new TypeError(`Actor '${actorId}' is already registered with another type.`);
      }
      return current;
    }
    const assignedType = this.actorTypes.get(actorId);
    if (assignedType !== undefined && assignedType !== stableType) {
      throw new TypeError(`Actor '${actorId}' is assigned to another type.`);
    }
    const generation = (this.actorGenerations.get(actorId) ?? 0n) + 1n;
    this.actorGenerations.set(actorId, generation);
    const created: ServiceActorState = Object.freeze({
      ref: Object.freeze({
        nodeRid: this.nodeRid,
        actorId,
        generation
      }),
      authorityOwnerGeneration: generation,
      spot: Object.freeze({ ...initialSpot }),
      membershipEpoch: 1n
    });
    this.actorTypes.set(actorId, stableType);
    this.actors.set(actorId, created);
    return created;
  }

  restoreActor(
    actor: ServiceActorRef,
    stableType: string,
    spot: ServiceSpotRef,
    membershipEpoch: bigint,
    authorityOwnerGeneration = actor.generation
  ): ServiceActorState {
    this.requireSpotCore(spot);
    requirePositive(actor.generation, 'actor.generation');
    requirePositive(membershipEpoch, 'membershipEpoch');
    requirePositive(authorityOwnerGeneration, 'authorityOwnerGeneration');
    const current = this.actors.get(actor.actorId);
    if (current !== undefined && current.ref.generation > actor.generation) {
      throw new ServiceStaleGenerationError('actor', actor.actorId);
    }
    const assignedType = this.actorTypes.get(actor.actorId);
    if (assignedType !== undefined && assignedType !== stableType) {
      throw new TypeError(`Actor '${actor.actorId}' is assigned to another type.`);
    }
    const restored: ServiceActorState = Object.freeze({
      ref: Object.freeze({ ...actor, nodeRid: this.nodeRid }),
      authorityOwnerGeneration,
      spot: Object.freeze({ ...spot }),
      membershipEpoch
    });
    this.actorGenerations.set(
      actor.actorId,
      max(this.actorGenerations.get(actor.actorId) ?? 0n, actor.generation)
    );
    this.actorTypes.set(actor.actorId, stableType);
    this.actors.set(actor.actorId, restored);
    this.updateBindingMembership(restored);
    return restored;
  }

  actor(actorId: string): ServiceActorState | undefined {
    return this.actors.get(actorId);
  }

  requireActor(ref: ServiceActorRef): ServiceActorState {
    return this.requireActorCore(ref);
  }

  private requireActorCore(ref: ServiceActorRef): ServiceActorState {
    const current = this.actors.get(ref.actorId);
    if (
      current === undefined ||
      current.ref.generation !== ref.generation ||
      !routingIdsEqual(current.ref.nodeRid, ref.nodeRid)
    ) {
      throw new ServiceStaleGenerationError('actor', ref.actorId);
    }
    return current;
  }

  joinActor(actor: ServiceActorRef, target: ServiceSpotRef): ServiceMembershipTransition {
    return this.joinActorCore(this.requireActorCore(actor), target);
  }

  private joinActorCore(
    current: ServiceActorState,
    target: ServiceSpotRef
  ): ServiceMembershipTransition {
    this.requireSpotCore(target);
    const next: ServiceActorState = Object.freeze({
      ...current,
      spot: Object.freeze({ ...target }),
      membershipEpoch: current.membershipEpoch + 1n
    });
    this.actors.set(current.ref.actorId, next);
    this.updateBindingMembership(next);
    return {
      actor: next,
      previousSpot: current.spot,
      currentSpot: next.spot,
      previousMembershipEpoch: current.membershipEpoch,
      currentMembershipEpoch: next.membershipEpoch
    };
  }

  leaveActor(
    actor: ServiceActorRef,
    expectedMembershipEpoch: bigint,
    expectedAuthorityOwnerGeneration: bigint
  ): ServiceMembershipTransition {
    const current = this.requireActorCore(actor);
    if (current.authorityOwnerGeneration !== expectedAuthorityOwnerGeneration) {
      throw new ServiceStaleGenerationError(
        'actor',
        actor.actorId,
        `Actor '${actor.actorId}' owner tenure is not current.`
      );
    }
    if (current.membershipEpoch !== expectedMembershipEpoch) {
      throw new ServiceStaleGenerationError('actor', actor.actorId);
    }
    return this.joinActorCore(current, this.createEntrySpot().ref);
  }

  destroyActor(actor: ServiceActorRef): ServiceActorState {
    const current = this.requireActorCore(actor);
    this.actors.delete(actor.actorId);
    this.bindings.delete(actorKey(actor));
    return current;
  }

  installSessionBinding(binding: ServiceSessionBinding): ServiceSessionBinding {
    this.requireActorCore(binding.actor);
    encodeServiceWireRoutingId(
      binding.sessionRid,
      'sessionRid',
      ZLINK_MAX_ROUTING_ID_BYTES,
      (message) => {
        throw new RangeError(message);
      }
    );
    requireNodeRid(binding.sessionOwnerNodeRid);
    requirePositive(binding.bindingGeneration, 'bindingGeneration');
    const current = this.bindings.get(actorKey(binding.actor))?.binding;
    if (
      current !== undefined &&
      routingIdsEqual(current.sessionOwnerNodeRid, binding.sessionOwnerNodeRid) &&
      current.sessionOwnerNodeGeneration === binding.sessionOwnerNodeGeneration &&
      current.bindingGeneration >= binding.bindingGeneration
    ) {
      if (
        current.bindingGeneration === binding.bindingGeneration &&
        routingIdsEqual(current.sessionRid, binding.sessionRid)
      )
        return current;
      throw new ServiceStaleGenerationError('binding', binding.actor.actorId);
    }
    const accepted = Object.freeze({ ...binding });
    this.bindings.set(actorKey(binding.actor), { binding: accepted, lastAcceptedSequence: 0n });
    return accepted;
  }

  binding(
    actor: Pick<ServiceActorRef, 'actorId' | 'generation'>
  ): ServiceSessionBinding | undefined {
    return this.bindingCore(actor);
  }

  /**
   * Session-Actor binding §5: a token replacement of a Session owner keeps its bindings, so the
   * fence each binding carries takes the new lease. `descriptors` passed the owner lease check.
   */
  refreshSessionOwnerLeases(
    descriptors: readonly Pick<
      ZLinkMeshNodeDescriptor,
      'rid' | 'lifecycleGeneration' | 'ownerId' | 'leaseGeneration'
    >[]
  ): void {
    if (this.bindings.size === 0) return;
    const owners = new Map(descriptors.map((descriptor) => [descriptor.ownerId, descriptor]));
    for (const entry of this.bindings.values()) {
      const { binding } = entry;
      const owner =
        binding.sessionOwnerId === undefined ? undefined : owners.get(binding.sessionOwnerId);
      if (
        owner !== undefined &&
        binding.sessionOwnerLeaseGeneration !== undefined &&
        owner.leaseGeneration > binding.sessionOwnerLeaseGeneration &&
        owner.lifecycleGeneration === binding.sessionOwnerNodeGeneration &&
        routingIdsEqual(owner.rid, binding.sessionOwnerNodeRid)
      )
        entry.binding = Object.freeze({
          ...binding,
          sessionOwnerLeaseGeneration: owner.leaseGeneration
        });
    }
  }

  private bindingCore(
    actor: Pick<ServiceActorRef, 'actorId' | 'generation'>
  ): ServiceSessionBinding | undefined {
    const binding = this.bindings.get(actorKey(actor))?.binding;
    return binding?.actor.generation === actor.generation ? binding : undefined;
  }

  /** The Actor owner admits each relayed Session sequence once per binding. */
  acceptBoundSessionSequence(
    actor: ServiceActorRef,
    tail: {
      readonly sessionRid: string;
      readonly bindingGeneration: bigint;
      readonly sequence: bigint;
    },
    directSessionOwner: string | undefined,
    directSessionOwnerGeneration?: bigint
  ): boolean {
    const entry = this.bindings.get(actorKey(actor));
    if (
      entry === undefined ||
      entry.binding.bindingGeneration !== tail.bindingGeneration ||
      !routingIdsEqual(entry.binding.sessionRid, tail.sessionRid)
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorLocationStale,
        `Actor '${actor.actorId}' has no current binding for this Session relay.`
      );
    }
    if (
      directSessionOwner !== undefined &&
      (!routingIdsEqual(entry.binding.sessionOwnerNodeRid, directSessionOwner) ||
        (directSessionOwnerGeneration !== undefined &&
          entry.binding.sessionOwnerNodeGeneration !== undefined &&
          entry.binding.sessionOwnerNodeGeneration !== directSessionOwnerGeneration))
    ) {
      throw new ServiceStaleGenerationError('binding', actor.actorId);
    }
    const { sequence } = tail;
    if (sequence <= entry.lastAcceptedSequence) return false;
    entry.lastAcceptedSequence = sequence;
    return true;
  }

  unbindSession(
    actor: ServiceActorRef,
    expectedBindingGeneration: bigint,
    expectedSessionRid?: string,
    expectedSessionOwnerNodeRid?: string
  ): boolean {
    const key = actorKey(actor);
    const entry = this.bindings.get(key);
    if (entry === undefined) return false;
    const binding = entry.binding;
    if (
      binding.bindingGeneration !== expectedBindingGeneration ||
      (expectedSessionRid !== undefined &&
        !routingIdsEqual(binding.sessionRid, expectedSessionRid)) ||
      (expectedSessionOwnerNodeRid !== undefined &&
        !routingIdsEqual(binding.sessionOwnerNodeRid, expectedSessionOwnerNodeRid))
    ) {
      throw new ServiceStaleGenerationError('binding', actor.actorId);
    }
    this.bindings.delete(key);
    return true;
  }

  validateBoundSession(
    actor: ServiceActorRef,
    expectedBindingGeneration: bigint
  ): ServiceSessionBinding {
    const binding = this.bindingCore(actor);
    if (binding === undefined || binding.bindingGeneration !== expectedBindingGeneration) {
      throw new ServiceStaleGenerationError('binding', actor.actorId);
    }
    return binding;
  }

  reserve(
    objectKind: ServiceObjectReservation['objectKind'],
    key: string,
    stableType: string,
    attempt: bigint
  ): ServiceReservationResult {
    requireText(key, 'key');
    requireText(stableType, 'stableType');
    requirePositive(attempt, 'attempt');
    const reservationKey = `${objectKind}:${key}`;
    const currentAttempt = this.reservationAttempts.get(reservationKey) ?? 0n;
    if (attempt < currentAttempt) return { kind: 'attemptStale' };

    if (objectKind === 'actor') {
      const actor = this.actors.get(key);
      if (actor !== undefined) {
        return this.actorTypes.get(key) === stableType
          ? { kind: 'existing', actor }
          : { kind: 'typeMismatch' };
      }
      const assignedType = this.actorTypes.get(key);
      if (assignedType !== undefined && assignedType !== stableType) {
        return { kind: 'typeMismatch' };
      }
    } else {
      const spot = this.spots.get(key);
      const expectedKind = objectKind === 'userSpot' ? 'user' : 'instance';
      if (spot !== undefined) {
        return spot.kind === expectedKind && spot.stableType === stableType
          ? { kind: 'existing', spot }
          : { kind: 'typeMismatch' };
      }
      const assigned = this.spotTypes.get(key);
      if (
        assigned !== undefined &&
        (assigned.kind !== expectedKind || assigned.stableType !== stableType)
      ) {
        return { kind: 'typeMismatch' };
      }
    }

    const active = this.reservations.get(reservationKey);
    if (active !== undefined) {
      if (active.stableType !== stableType) return { kind: 'typeMismatch' };
      if (attempt < active.attempt) return { kind: 'attemptStale' };
      if (attempt === active.attempt) return { kind: 'reserved', reservation: active };
    }
    const generation =
      objectKind === 'actor'
        ? (this.actorGenerations.get(key) ?? 0n) + 1n
        : (this.spotGenerations.get(key) ?? 0n) + 1n;
    const reservation = Object.freeze({
      id: this.nextReservationId++,
      objectKind,
      key,
      stableType,
      generation,
      attempt
    });
    this.reservationAttempts.set(reservationKey, attempt);
    this.reservations.set(reservationKey, reservation);
    return { kind: 'reserved', reservation };
  }

  commitReservation(reservation: ServiceObjectReservation): ServiceSpotState | ServiceActorState {
    const key = `${reservation.objectKind}:${reservation.key}`;
    if (this.reservations.get(key)?.id !== reservation.id) {
      throw new ServiceStaleGenerationError(
        reservation.objectKind === 'actor' ? 'actor' : 'spot',
        reservation.key
      );
    }
    this.reservations.delete(key);
    if (reservation.objectKind === 'actor') {
      return this.createActorCore(reservation.key, reservation.stableType);
    }
    const spotKind: ServiceSpotKind =
      reservation.objectKind === 'instanceSpot' ? 'instance' : 'user';
    return this.createSpotCore(reservation.key, spotKind, reservation.stableType);
  }

  abortReservation(reservation: ServiceObjectReservation): boolean {
    const key = `${reservation.objectKind}:${reservation.key}`;
    if (this.reservations.get(key)?.id !== reservation.id) return false;
    this.reservations.delete(key);
    return true;
  }

  async runTurn<T>(owner: string, work: () => T | Promise<T>): Promise<T> {
    requireText(owner, 'owner');
    const previous = this.turns.get(owner) ?? Promise.resolve();
    let release!: () => void;
    const barrier = new Promise<void>((resolve) => {
      release = resolve;
    });
    const tail = previous.then(() => barrier);
    this.turns.set(owner, tail);
    await previous;
    try {
      return await work();
    } finally {
      release();
      if (this.turns.get(owner) === tail) this.turns.delete(owner);
    }
  }

  private updateBindingMembership(actor: ServiceActorState): void {
    const key = actorKey(actor.ref);
    const entry = this.bindings.get(key);
    if (entry === undefined) return;
    this.bindings.set(key, {
      binding: Object.freeze({
        ...entry.binding,
        actor: actor.ref,
        membershipEpoch: actor.membershipEpoch
      }),
      lastAcceptedSequence: entry.lastAcceptedSequence
    });
  }
}

function createSpotState(
  ref: ServiceSpotRef,
  kind: ServiceSpotKind,
  stableType: string,
  authorityOwnerGeneration: bigint
): ServiceSpotState {
  const base = {
    ref: Object.freeze({ ...ref }),
    authorityOwnerGeneration,
    state: 'ready' as const
  };
  switch (kind) {
    case 'entry':
      if (stableType !== 'entry') {
        throw new TypeError('Entry Spot stable type must be entry.');
      }
      return Object.freeze({ ...base, kind, stableType });
    case 'user':
      return Object.freeze({ ...base, kind, stableType });
    case 'instance':
      return Object.freeze({ ...base, kind, stableType });
  }
}

export class ServiceTerminalOperationRegistry<T, Context = unknown> {
  private readonly operations: OperationRegistry<T, Context>;

  constructor(
    operations = new OperationRegistry<T, Context>(),
    private readonly release = () => operations.close('Stateful runtime closed.')
  ) {
    this.operations = operations;
  }

  register(
    timeoutMs: number,
    timeoutOwner: 'registry' | 'sender' = 'registry',
    context?: Context,
    absoluteDeadlineMs?: number
  ): PendingOperation<T> {
    return this.operations.register(timeoutMs, timeoutOwner, context, absoluteDeadlineMs);
  }

  setContext(id: bigint, context: Context): void {
    this.operations.setContext(id, context);
  }

  reply(id: bigint, value: T): boolean {
    return this.operations.reply(id, value);
  }

  fail(id: bigint, error: unknown): boolean {
    return this.operations.fail(id, error);
  }

  cancel(id: bigint): boolean {
    return this.operations.cancel(id);
  }

  isPending(id: bigint): boolean {
    return this.operations.isPending(id);
  }

  deadline(id: bigint): number | undefined {
    return this.operations.deadline(id);
  }

  context(id: bigint): Context | undefined {
    return this.operations.context(id);
  }

  get size(): number {
    return this.operations.size;
  }

  nextDeadlineMs(): number {
    return this.operations.nextDeadlineMs();
  }

  expire(nowMs: number, turnDeadlineMs: number): number {
    return this.operations.expire(nowMs, turnDeadlineMs);
  }

  close(): void {
    this.release();
  }

  failAll(reason: unknown): void {
    this.operations.failAll(reason);
  }
}

function actorKey(actor: Pick<ServiceActorRef, 'actorId' | 'generation'>): string {
  return `${actor.actorId}\0${actor.generation}`;
}

function requireNodeRid(rid: string): void {
  if (typeof rid === 'string') return requireText(rid, 'nodeRid');
  const bytes = encodeRoutingIdStorageHex(rid).length / 2;
  if (bytes < 1 || bytes > ZLINK_MAX_IDENTITY_TEXT_BYTES) {
    throw new RangeError(`nodeRid must be 1..${ZLINK_MAX_IDENTITY_TEXT_BYTES} bytes.`);
  }
}

function requireText(value: string, name: string): void {
  const bytes = Buffer.byteLength(value);
  if (bytes < 1 || bytes > ZLINK_MAX_IDENTITY_TEXT_BYTES || value.includes('\0')) {
    throw new RangeError(
      `${name} must be 1..${ZLINK_MAX_IDENTITY_TEXT_BYTES} UTF-8 bytes without NUL.`
    );
  }
}

function requirePositive(value: bigint, name: string): void {
  if (value < 1n) throw new RangeError(`${name} must be positive.`);
}

function max(left: bigint, right: bigint): bigint {
  return left > right ? left : right;
}
