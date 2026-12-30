import type { ActorRef, RoutingId } from '../../contracts/Common';
import { decodeAuthorityKey } from './authority-key-codec';
import { decodeActorAuthorityIdentity } from '../actors/actor-authority-publication';
import { ZLinkSpotKind } from '../../contracts/Spots';
import { sameAuthorityContent, sameAuthorityIncarnation } from './lifecycle-runtime';
import { rewriteActorAuthorityOwner } from '../actors/actor-authority-publication';
import { rewriteServiceAuthorityOwner } from '../foundation/service-authority-payload-codec';
import { isIndeterminateLocationStoreFailure } from './location-store-failure';
import {
  ZLinkActorLocationClaims,
  type ZLinkActorClaimActivation,
  type ZLinkActorClaimResult
} from './actor-location-claims';
import { ZLinkActorSessionRouteClaims } from './actor-session-route-claims';
import type {
  ZLinkAuthorityKey,
  ZLinkAuthoritySnapshot,
  ZLinkActorLocation,
  ZLinkLocationWriteStatus
} from './internal-location-contracts';
import type {
  ZLinkActorLocationStore,
  ZLinkAuthorityStore,
  ZLinkSpotLocationStore
} from './internal-store-contracts';
import type {
  ZLinkDiscardedAuthorityFence,
  ZLinkExecutionRecovery,
  ZLinkRecoveryOutcome,
  IZLinkLocationLifecycleRuntime,
  ZLinkOwnershipLostEvent
} from './lifecycle-runtime';
import {
  type ZLinkInstanceClosingAuthority,
  type ZLinkTrackedInstanceAuthority,
  ZLinkSpotLocationClaims
} from './spot-location-claims';
export {
  ZLinkActorClaimStatus,
  type ZLinkActorClaimActivation,
  type ZLinkActorClaimResult
} from './actor-location-claims';
export type { IZLinkLocationLifecycleRuntime, ZLinkOwnershipLostEvent } from './lifecycle-runtime';

export class ZLinkLocationLifecycle {
  get currentOwnerToken() {
    return this.runtime.currentOwnerToken;
  }

  private readonly actorClaims: ZLinkActorLocationClaims;
  private readonly spotClaims: ZLinkSpotLocationClaims;
  private readonly actorSessionRoutes: ZLinkActorSessionRouteClaims;
  private readonly ownershipLostHandler = (event: ZLinkOwnershipLostEvent) =>
    this.onOwnershipLost(event);

  constructor(
    private readonly runtime: IZLinkLocationLifecycleRuntime,
    actorStore: ZLinkActorLocationStore,
    entryMeshName = '',
    private readonly authorityStore?: ZLinkAuthorityStore,
    _spotStore?: ZLinkSpotLocationStore,
    invalidateSpotRoute?: (spotId: RoutingId) => void,
    observeActorAuthorityVersion?: (actorId: string, storeVersion: string) => void,
    observeSpotAuthorityVersion?: (spotId: RoutingId, storeVersion: string) => void,
    publishSpotRoute?: (spotId: RoutingId, authority: ZLinkAuthoritySnapshot) => void
  ) {
    this.actorClaims = new ZLinkActorLocationClaims(
      runtime,
      actorStore,
      entryMeshName,
      authorityStore,
      observeActorAuthorityVersion
    );
    this.spotClaims = new ZLinkSpotLocationClaims(
      runtime,
      authorityStore,
      invalidateSpotRoute,
      observeSpotAuthorityVersion,
      publishSpotRoute
    );
    this.actorSessionRoutes = new ZLinkActorSessionRouteClaims(runtime);
    this.runtime.addOwnershipLostHandler(this.ownershipLostHandler);
  }

  bindActorExecution(actorId: string, owner: object): void {
    this.actorClaims.bindExecution(actorId, owner);
  }

  bindSpotExecution(meshName: string, spotId: RoutingId, owner: object): void {
    this.spotClaims.bindExecution(meshName, spotId, owner);
  }

  captureExecutionTerm(): number | undefined {
    return this.runtime.captureExecutionTerm?.();
  }

  checkExecutionTerm(createdIn: number | undefined): import('../admission').ZLinkExecutionDecision {
    if (createdIn === undefined) return 'allowed';
    return this.runtime.checkExecutionTerm?.(createdIn) ?? 'allowed';
  }

  waitForExecutionTerm(createdIn: number | undefined, signal?: AbortSignal): Promise<void> {
    if (createdIn === undefined) return Promise.resolve();
    return this.runtime.waitForExecutionTerm?.(createdIn, signal) ?? Promise.resolve();
  }

  trackExecution(
    owner: object,
    steadyReady: () => boolean,
    discard: (error: unknown) => void | Promise<void>,
    key?: ZLinkAuthorityKey,
    createdInTerm?: number
  ): void {
    this.runtime.trackExecution?.(
      owner,
      steadyReady,
      discard,
      (reference) => this.captureRecovery(reference),
      key,
      createdInTerm
    );
  }

  forgetExecution(owner: object): void {
    this.runtime.forgetExecution?.(owner);
  }

  discardSteadyExecution(owner: object): boolean {
    return this.runtime.discardSteadyExecution?.(owner) ?? false;
  }

  discardExecution(owner: object): void {
    this.runtime.discardExecution?.(owner);
  }

  beginLocalDiscard(authorityKey: ZLinkAuthorityKey | string): () => void {
    return this.runtime.beginLocalDiscard?.(authorityKey) ?? (() => {});
  }

  awaitLocalDiscard(
    authorityKey: ZLinkAuthorityKey | string,
    signal?: AbortSignal
  ): Promise<void> | undefined {
    return this.runtime.awaitLocalDiscard?.(authorityKey, signal);
  }

  onOwnerLeaseEnded(listener: () => void): () => void {
    return this.runtime.onOwnerLeaseEnded?.(listener) ?? (() => {});
  }

  dispose(): void {
    this.runtime.removeOwnershipLostHandler(this.ownershipLostHandler);
  }

  async executeActorClaimThenActivate<TActor>(
    actorType: string,
    actorId: string,
    nodeRid: RoutingId,
    deactivate: (() => Promise<void>) | undefined,
    activate: () => Promise<TActor>
  ): Promise<ZLinkActorClaimActivation<TActor>> {
    return await this.actorClaims.executeClaimThenActivate(
      actorType,
      actorId,
      nodeRid,
      deactivate,
      activate
    );
  }

  async claimActor(
    actorType: string,
    actorId: string,
    nodeRid: RoutingId,
    deactivate?: () => Promise<void>
  ): Promise<ZLinkActorClaimResult> {
    return await this.actorClaims.claim(actorType, actorId, nodeRid, deactivate);
  }

  async setActorRef(
    actorType: string,
    actorId: string,
    actorRef: ActorRef,
    ownerNodeGeneration = 0n
  ): Promise<void> {
    await this.actorClaims.setRef(actorType, actorId, actorRef, ownerNodeGeneration);
  }

  async takeoverActorJoinedSpot(
    actorType: string,
    actorId: string,
    actorRef: ActorRef,
    spotMeshName: string,
    spotId: RoutingId,
    spotGeneration: bigint,
    membershipEpoch: bigint,
    ownerNodeGeneration: bigint,
    deactivate?: () => Promise<void>
  ): Promise<ZLinkActorClaimResult> {
    return await this.actorClaims.takeoverJoinedSpot(
      actorType,
      actorId,
      actorRef,
      spotMeshName,
      spotId,
      spotGeneration,
      membershipEpoch,
      ownerNodeGeneration,
      deactivate
    );
  }

  async commitActorMembership(
    actorType: string,
    actorRef: ActorRef,
    authorityOwnerGeneration: bigint,
    spotId: RoutingId,
    spotGeneration: bigint,
    spotKind: ZLinkSpotKind.Entry | ZLinkSpotKind.User,
    ownerNodeGeneration: bigint,
    signal?: AbortSignal
  ): Promise<void> {
    await this.actorClaims.commitMembership(
      actorType,
      actorRef,
      authorityOwnerGeneration,
      spotId,
      spotGeneration,
      spotKind,
      ownerNodeGeneration,
      signal
    );
  }

  beginActorClosing(actorRef: ActorRef): Promise<void> {
    return this.actorClaims.beginClosing(actorRef);
  }

  async releaseActor(actorType: string, actorId: string, actorRef?: ActorRef): Promise<void> {
    await this.actorClaims.release(actorType, actorId, actorRef);
  }

  ownsActor(actorType: string, actorId: string): boolean {
    return this.actorClaims.owns(actorType, actorId);
  }

  actorLocationSnapshot(actorId: string): ZLinkActorLocation | undefined {
    return this.actorClaims.snapshot(actorId);
  }

  async claimSpot(
    meshName: string,
    spotId: RoutingId,
    spotType: string,
    nodeRid: RoutingId,
    spotKind: ZLinkSpotKind,
    spotGeneration: bigint,
    ownerNodeGeneration: bigint,
    deactivate?: () => Promise<void>
  ): Promise<ZLinkLocationWriteStatus> {
    return await this.spotClaims.claim(
      meshName,
      spotId,
      spotType,
      nodeRid,
      spotKind,
      spotGeneration,
      ownerNodeGeneration,
      deactivate
    );
  }

  async releaseSpot(
    meshName: string,
    spotId: RoutingId,
    expectedObjectGeneration?: bigint,
    hostShutdown = false
  ): Promise<void> {
    await this.spotClaims.release(meshName, spotId, expectedObjectGeneration, hostShutdown);
  }

  async beginInstanceSpotClosing(
    meshName: string,
    spotId: RoutingId,
    onCommitted: () => void
  ): Promise<ZLinkInstanceClosingAuthority | undefined> {
    return await this.spotClaims.beginInstanceClosing(meshName, spotId, onCommitted);
  }

  trackInstanceSpot(input: ZLinkTrackedInstanceAuthority): void {
    this.spotClaims.trackInstanceAuthority(input);
  }

  forgetSpotAuthority(meshName: string, spotId: RoutingId): void {
    this.spotClaims.forgetAuthority(meshName, spotId);
  }

  async reclaimOwnerRows(publication?: Promise<void>, signal?: AbortSignal): Promise<void> {
    await this.runtime.reclaimOwnerAuthorities?.(publication, signal);
  }

  /** Starts tracking the authority of an object this host created or received. */
  confirmAuthority(key: ZLinkAuthorityKey, authority: ZLinkAuthoritySnapshot): void {
    const { kind, globalId } = decodeAuthorityKey(key);
    if (kind === 'actor') this.actorClaims.confirmAuthority(globalId, authority);
    else
      this.spotClaims.confirmAuthority(
        authority.allocation.descriptor.meshName,
        globalId as unknown as RoutingId,
        authority
      );
  }

  /**
   * Writes an authority this host owns and records the stored result. Recovery compares its
   * content, and its exact version when it replaces an expired token (location runtime §5.1), so
   * every write to a tracked object goes through here.
   */
  writeAuthority(
    ...write: Parameters<ZLinkAuthorityStore['compareExchangeAuthority']>
  ): ReturnType<ZLinkAuthorityStore['compareExchangeAuthority']> | undefined {
    return this.ownWrites(write[0])?.write(...write);
  }

  /** Reads and records what an own write left in the Store when its reply was lost. */
  readBackAuthority(
    ...read: Parameters<ZLinkAuthorityStore['readAuthority']>
  ): ReturnType<ZLinkAuthorityStore['readAuthority']> | undefined {
    return this.ownWrites(read[0])?.readBack(...read);
  }

  private ownWrites(key: ZLinkAuthorityKey) {
    return decodeAuthorityKey(key).kind === 'actor'
      ? this.actorClaims.writes
      : this.spotClaims.writes;
  }

  /** Records what the Store holds for a tracked object of the same owner and generations. */
  recordAuthorityWrite(key: ZLinkAuthorityKey, stored: ZLinkAuthoritySnapshot): void {
    const { kind, globalId } = decodeAuthorityKey(key);
    if (kind === 'actor') this.actorClaims.recordAuthorityWrite(globalId, stored);
    else
      this.spotClaims.recordAuthorityWrite(
        stored.allocation.descriptor.meshName,
        globalId as unknown as RoutingId,
        stored
      );
  }

  private trackedAuthority(reference: WeakRef<object>) {
    const execution = reference.deref();
    if (execution === undefined) return undefined;
    return (
      this.actorClaims.recoveryAuthority(execution) ?? this.spotClaims.recoveryAuthority(execution)
    );
  }

  /**
   * Confirms an object kept under its unexpired owner token: the Store must still hold the
   * authority content this host recorded. The version alone may differ, because the reply of an
   * own write was lost or the Store released an aborted aggregate marker. An own write can also
   * land between the two reads, so a difference is final only when neither side moved and no own
   * write still waits for its reply.
   */
  private async confirmRetainedAuthority(
    reference: WeakRef<object>,
    key: ZLinkAuthorityKey,
    fence: ZLinkDiscardedAuthorityFence,
    store: ZLinkAuthorityStore,
    canContinue: () => boolean,
    signal?: AbortSignal
  ): Promise<ZLinkRecoveryOutcome> {
    let recorded = this.trackedAuthority(reference)?.fence;
    let observedVersion: string | undefined;
    for (let first = true; ; first = false) {
      const current = await store.readAuthority(key, signal);
      const previous = recorded;
      recorded = this.trackedAuthority(reference)?.fence;
      if (recorded === undefined) return 'lost';
      if (current.kind === 'snapshot' && sameAuthorityIncarnation(current, fence)) {
        if (isUnsettledRelocation(current, recorded)) return 'relocating';
        if (sameAuthorityContent(current, recorded)) {
          // An own write that replaced the record during this read left its own version. One that
          // still waits for its reply will replace the version recorded here.
          if (recorded === previous && current.storeVersion.value !== recorded.storeVersion.value)
            this.recordAuthorityWrite(key, current);
          return 'recovered';
        }
      }
      const version = current.kind === 'snapshot' ? current.storeVersion.value : undefined;
      if (!first && recorded === previous && version === observedVersion)
        return this.ownWrites(key)?.isPending(key) === true ? 'unconfirmed' : 'lost';
      if (!canContinue()) return 'unconfirmed';
      observedVersion = version;
    }
  }

  private captureRecovery(reference: WeakRef<object>): ZLinkExecutionRecovery | undefined {
    const execution = reference.deref();
    if (execution === undefined) return undefined;
    const actor = this.actorClaims.recoveryAuthority(execution);
    const tracked = actor ?? this.spotClaims.recoveryAuthority(execution);
    const store = this.authorityStore;
    if (tracked === undefined || store === undefined) return undefined;
    const identity =
      actor === undefined
        ? undefined
        : decodeActorAuthorityIdentity(actor.fence.payload, actor.fence.objectGeneration);
    const { key, fence: snapshot } = tracked;
    // Payload and StoreVersion stay with the tracked record, which own writes keep current.
    const fence: ZLinkDiscardedAuthorityFence = {
      ownerId: snapshot.ownerId,
      ownerLeaseGeneration: snapshot.ownerLeaseGeneration,
      objectGeneration: snapshot.objectGeneration,
      authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
      allocation: snapshot.allocation
    };
    let submission:
      | {
          readonly storeVersion: ZLinkAuthoritySnapshot['storeVersion'];
          readonly owner: Parameters<ZLinkExecutionRecovery['run']>[0];
          readonly operation: ReturnType<ZLinkAuthorityStore['compareExchangeAuthority']>;
        }
      | undefined;
    return {
      key,
      meshName: fence.allocation.descriptor.meshName,
      memberOf:
        identity?.spotKind === ZLinkSpotKind.User
          ? { spotId: identity.spotId, objectGeneration: identity.spotGeneration }
          : undefined,
      incarnation: fence,
      cleanup: async (owner, signal) =>
        (await store.cleanupDiscardedAuthority?.(key, fence, owner, signal)) ?? false,
      run: async (owner, canSubmit, signal) => {
        if (submission === undefined) {
          if (owner.ownerId !== fence.ownerId) return 'lost';
          if (owner.leaseGeneration === fence.ownerLeaseGeneration)
            return this.confirmRetainedAuthority(reference, key, fence, store, canSubmit, signal);
        }
        const current = await store.readAuthority(key, signal);
        // Own writes are recorded when their reply arrives. One whose reply is still in flight or
        // was lost has another version here, and token replacement requires the exact one.
        const recorded =
          submission?.storeVersion ?? this.trackedAuthority(reference)?.fence.storeVersion;
        const original =
          current.kind === 'snapshot' &&
          sameAuthorityIncarnation(current, fence) &&
          current.storeVersion.value === recorded?.value &&
          current.ownerLeaseGeneration === fence.ownerLeaseGeneration;
        if (submission === undefined) {
          if (!original) return 'lost';
          const payload =
            current.allocation.objectKind === 'actor'
              ? rewriteActorAuthorityOwner(current.payload, owner)
              : rewriteServiceAuthorityOwner(current.payload, owner);
          if (payload === undefined || !canSubmit()) return 'lost';
          submission = {
            storeVersion: current.storeVersion,
            owner,
            operation: store.compareExchangeAuthority(
              key,
              current.storeVersion,
              {
                kind: 'rebindOwnerLease',
                expectedOwner: {
                  ownerId: fence.ownerId,
                  leaseGeneration: fence.ownerLeaseGeneration
                },
                targetOwner: owner,
                payload
              },
              signal
            )
          };
        }
        const submitted = submission;
        if (
          owner.ownerId !== submitted.owner.ownerId ||
          owner.leaseGeneration !== submitted.owner.leaseGeneration
        )
          return 'lost';
        let confirmed: Awaited<ReturnType<ZLinkAuthorityStore['readAuthority']>>;
        let failure: unknown;
        try {
          if (original) {
            const result = await submitted.operation;
            if (result.kind !== 'stored') return 'lost';
            confirmed = { ...result, kind: 'snapshot' };
          } else confirmed = current;
        } catch (error) {
          if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
          failure = error;
          confirmed = await store.readAuthority(key, signal);
        }
        if (
          confirmed.kind !== 'snapshot' ||
          !sameAuthorityIncarnation(confirmed, fence) ||
          confirmed.ownerLeaseGeneration !== submitted.owner.leaseGeneration
        ) {
          if (failure !== undefined) throw failure;
          return 'lost';
        }
        const currentTracked = this.trackedAuthority(reference);
        if (
          currentTracked === undefined ||
          currentTracked.key.value !== key.value ||
          !sameAuthorityIncarnation(confirmed, currentTracked.fence)
        )
          return 'lost';
        if (currentTracked.fence.ownerLeaseGeneration === submitted.owner.leaseGeneration)
          return 'recovered';
        if (currentTracked.fence.storeVersion.value !== submitted.storeVersion.value) return 'lost';
        this.recordAuthorityWrite(key, confirmed);
        return 'recovered';
      }
    };
  }

  async bindActorSessionRoute(
    sessionRid: RoutingId,
    actorId: string,
    ownerNodeRid: RoutingId
  ): Promise<void> {
    await this.actorSessionRoutes.bind(sessionRid, actorId, ownerNodeRid);
  }

  async removeActorSessionRoute(sessionRid: RoutingId): Promise<void> {
    await this.actorSessionRoutes.remove(sessionRid);
  }

  private onOwnershipLost(event: ZLinkOwnershipLostEvent): void {
    this.actorClaims.onOwnershipLost(event);
    this.spotClaims.onOwnershipLost(event);
    this.actorSessionRoutes.onOwnershipLost(event);
  }
}

/** A relocation this source has not settled still owns the record (relocation flow §9). */
function isUnsettledRelocation(
  current: ZLinkAuthoritySnapshot,
  recorded: ZLinkAuthoritySnapshot
): boolean {
  if (current.aggregateMarker !== undefined) return true;
  const beforeTarget = (relocation: ZLinkAuthoritySnapshot['relocation']) =>
    relocation?.phase === 'preparing' || relocation?.phase === 'captured';
  if (beforeTarget(current.relocation)) return true;
  // Prepared follows this source's own progress on the representative. An aborted aggregate also
  // leaves it on the other members, whose record the source never advanced.
  return (
    current.relocation?.phase === 'prepared' &&
    recorded.relocation?.relocationId === current.relocation.relocationId &&
    beforeTarget(recorded.relocation)
  );
}
