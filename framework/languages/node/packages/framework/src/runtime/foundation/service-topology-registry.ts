import { isDeepStrictEqual } from 'node:util';
import { ZLINK_MAX_IDENTITY_TEXT_BYTES } from '../../contracts/Common/CoreTypes';
import type { ServiceLivenessConnection } from './service-liveness-registry';
import {
  ZLINK_MAX_PUBLIC_WEIGHT,
  isValidCapacity,
  isValidPositiveCapacity,
  isValidPublicWeight
} from '../../contracts/Configuration/RegistrationBuilderPolicy';
import { descriptorConnectionNotRequired } from './route-mesh-connection-policy';
import { SmoothWeightedSelection } from './service-weighted-selection';
import { SERVICE_WIRE_REQUIRED_CAPABILITY, ServiceWireCommand } from './service-wire-constants';
import { compareServiceWireText } from './service-wire-binary-primitives';

export type ServiceNodeState =
  'preparing' | 'serving' | 'retiring' | 'draining' | 'stopped' | 'error';

export type ServiceObjectRole = 'none' | 'client' | 'server';

export interface ServiceChannelDescriptor {
  readonly name: string;
  readonly weight: number;
}

export interface ServiceStatefulCapability {
  readonly objectKind: 'actor' | 'user_spot' | 'instance_spot';
  readonly stableType: string;
  readonly policy: 'disabled' | 'recreate' | 'snapshot';
}

export interface ServiceNodeDescriptor {
  readonly meshName: string;
  readonly nodeRoutingId: string;
  readonly lifecycleGeneration: bigint;
  readonly descriptorRevision: bigint;
  readonly advertisedEndpoint: string;
  readonly channels: readonly ServiceChannelDescriptor[];
  readonly state: ServiceNodeState;
  readonly securityIdentity: string;
  readonly applicationVersion: bigint;
  readonly maintenanceWave?: string;
  readonly protocolCapabilities: readonly string[];
  readonly spotTypes?: readonly string[];
  readonly statefulCapabilities?: readonly ServiceStatefulCapability[];
  readonly objectRole: ServiceObjectRole;
  readonly placementWeight: number;
  readonly activeCapacityLimit: number;
  readonly pendingCapacityLimit: number;
  readonly activeCapacityUsed: number;
  readonly pendingCapacityUsed: number;
}

interface ServiceRouteAdmission {
  readonly descriptor: ServiceNodeDescriptor;
  readonly connectionId?: string | bigint;
  readonly remoteAdmitReceived?: boolean;
}

export interface AdmittedServicePeer extends ServiceRouteAdmission {
  // The Core selected-route generation this admission belongs to (Core ROUTER
  // §10.1), as an opaque token compared only for equality.
  readonly connectionId: string | bigint;
  readonly liveness?: ServiceLivenessConnection;
}

interface EndedServiceAdmission {
  readonly routeGeneration: bigint;
  readonly descriptor: Pick<ServiceNodeDescriptor, 'advertisedEndpoint' | 'lifecycleGeneration'>;
  readonly liveness?: undefined;
  retiredAfterReceiveSeq?: number;
}

export interface ServicePeerAdmissionExpectation {
  readonly endpoint?: string;
  readonly securityIdentity?: string;
  readonly lifecycleGeneration?: bigint;
}

export type PeerAdmissionResult =
  'admitted' | 'notRequired' | 'meshMismatch' | 'invalidDescriptor' | 'staleDescriptor';

export type ServiceObjectPlacementStatus = 'available' | 'unsupported' | 'capacity' | 'unavailable';

interface ServiceSelectionCacheEntry {
  readonly selection: SmoothWeightedSelection<unknown>;
}

/** Owns immutable peer snapshots and fences late physical-connection events. */
export class ServiceTopologyRegistry {
  private local: ServiceNodeDescriptor;
  private readonly peersByRid = new Map<string, AdmittedServicePeer>();
  private readonly endedByRid = new Map<string, EndedServiceAdmission>();
  private readonly withdrawnAdmittedLifecycles = new Map<string, bigint>();
  private readonly notRequiredByRid = new Map<string, ServiceRouteAdmission>();
  private readonly knownByRid = new Map<string, ServiceNodeDescriptor>();
  private excludedTargets = new Set<string>();
  private readonly selections = new Map<string, ServiceSelectionCacheEntry>();
  private targetCandidateEligible: (nodeRoutingId: string, generation: bigint) => boolean = () =>
    true;
  private endedAdmissionRemovedObserver?: (
    nodeRoutingId: string,
    lifecycleGeneration: bigint
  ) => void;

  observeEndedAdmissionRemoved(
    observer?: (nodeRoutingId: string, lifecycleGeneration: bigint) => void
  ): void {
    this.endedAdmissionRemovedObserver = observer;
  }

  private deleteEndedAdmission(nodeRoutingId: string): boolean {
    const removed = this.endedByRid.get(nodeRoutingId);
    if (removed === undefined) return false;
    this.endedByRid.delete(nodeRoutingId);
    this.endedAdmissionRemovedObserver?.(nodeRoutingId, removed.descriptor.lifecycleGeneration);
    return true;
  }

  constructor(local: ServiceNodeDescriptor) {
    validateDescriptor(local);
    this.local = cloneDescriptor(local);
  }

  localDescriptor(): ServiceNodeDescriptor {
    return cloneDescriptor(this.local);
  }

  setTargetCandidateEligibility(
    eligible: (nodeRoutingId: string, generation: bigint) => boolean
  ): void {
    this.targetCandidateEligible = eligible;
  }

  refreshTargetCandidates(): void {
    if (this.selections.size === 0) return;
    const excluded = this.excludedTargetIds();
    if (
      excluded.size === this.excludedTargets.size &&
      [...excluded].every((rid) => this.excludedTargets.has(rid))
    )
      return;
    this.rebuildSelections(excluded);
  }

  // Topology changes rebuild the plans directly. Between those changes the
  // local and admitted descriptors are fixed, only their eligibility can vary.
  private excludedTargetIds(): Set<string> {
    const excluded = new Set<string>();
    const check = (descriptor: ServiceNodeDescriptor): void => {
      if (!this.targetCandidateEligible(descriptor.nodeRoutingId, descriptor.lifecycleGeneration))
        excluded.add(descriptor.nodeRoutingId);
    };
    check(this.local);
    for (const peer of this.peersByRid.values()) check(peer.descriptor);
    return excluded;
  }

  publishLocal(descriptor: ServiceNodeDescriptor): void {
    validateDescriptor(descriptor);
    if (
      descriptor.meshName !== this.local.meshName ||
      descriptor.nodeRoutingId !== this.local.nodeRoutingId ||
      descriptor.lifecycleGeneration !== this.local.lifecycleGeneration
    ) {
      throw new TypeError('Published descriptor changes the local node identity.');
    }
    if (descriptor.descriptorRevision <= this.local.descriptorRevision) {
      throw new RangeError('Published descriptor revision must increase.');
    }
    this.local = cloneDescriptor(descriptor);
    for (const [nodeRoutingId, remote] of this.notRequiredByRid) {
      if (!descriptorConnectionNotRequired(this.local, remote.descriptor)) {
        this.notRequiredByRid.delete(nodeRoutingId);
      }
    }
    this.rebuildSelections();
  }

  admit(
    descriptor: ServiceNodeDescriptor,
    connectionId: string | bigint,
    expected?: ServicePeerAdmissionExpectation,
    admitLiveness?: () => ServiceLivenessConnection,
    command: number = ServiceWireCommand.hello
  ): PeerAdmissionResult {
    try {
      validateDescriptor(descriptor);
      if (typeof connectionId === 'string') requireText(connectionId, 'connectionId');
      else if (connectionId === 0n) throw new TypeError('connectionId must be nonzero.');
    } catch (error) {
      return 'invalidDescriptor';
    }
    if (descriptor.meshName !== this.local.meshName) return 'meshMismatch';
    if (descriptor.nodeRoutingId === this.local.nodeRoutingId) return 'invalidDescriptor';
    if (
      (expected?.endpoint !== undefined && descriptor.advertisedEndpoint !== expected.endpoint) ||
      (expected?.securityIdentity !== undefined &&
        descriptor.securityIdentity !== expected.securityIdentity) ||
      (expected?.lifecycleGeneration !== undefined &&
        descriptor.lifecycleGeneration !== expected.lifecycleGeneration)
    ) {
      return 'invalidDescriptor';
    }
    const current = this.peersByRid.get(descriptor.nodeRoutingId);
    const previous = current ?? this.notRequiredByRid.get(descriptor.nodeRoutingId);
    const receivedAdmit =
      command === ServiceWireCommand.admit ||
      (previous?.connectionId === connectionId && previous.remoteAdmitReceived === true);
    if (
      previous !== undefined &&
      previous.descriptor.lifecycleGeneration === descriptor.lifecycleGeneration
    ) {
      const existing = previous.descriptor;
      if (
        descriptor.descriptorRevision < existing.descriptorRevision ||
        (descriptor.descriptorRevision === existing.descriptorRevision &&
          !sameServiceNodeDescriptor(existing, descriptor))
      )
        return 'staleDescriptor';
      // The response to a late HELLO carries the sender's current descriptor
      // and can arrive before the UPDATE of the same revision.
      if (
        descriptor.descriptorRevision > existing.descriptorRevision &&
        !sameImmutableDescriptor(existing, descriptor)
      )
        return 'invalidDescriptor';
    } else if (command === ServiceWireCommand.update) {
      return 'staleDescriptor';
    }
    const admission: ServiceRouteAdmission = {
      descriptor: cloneDescriptor(descriptor),
      connectionId,
      remoteAdmitReceived: receivedAdmit
    };
    if (descriptorConnectionNotRequired(this.local, descriptor)) {
      this.peersByRid.delete(descriptor.nodeRoutingId);
      this.deleteEndedAdmission(descriptor.nodeRoutingId);
      this.remember(descriptor);
      this.notRequiredByRid.set(descriptor.nodeRoutingId, admission);
      this.rebuildSelections();
      return 'notRequired';
    }
    this.notRequiredByRid.delete(descriptor.nodeRoutingId);
    if (receivedAdmit) {
      this.deleteEndedAdmission(descriptor.nodeRoutingId);
    } else {
      this.discardEndedAdmissionFromPreviousLifecycle(
        descriptor.nodeRoutingId,
        descriptor.lifecycleGeneration
      );
    }

    // Core selects the one route per RID (Core ROUTER §10.1); an admission on
    // that route replaces the admission of a route it replaced.
    this.withdrawnAdmittedLifecycles.delete(descriptor.nodeRoutingId);
    this.peersByRid.set(descriptor.nodeRoutingId, {
      ...admission,
      connectionId,
      liveness: admitLiveness?.() ?? current?.liveness
    });
    this.remember(descriptor);
    this.rebuildSelections();
    return 'admitted';
  }

  disconnect(
    nodeRoutingId: string,
    connectionId: string | bigint,
    endedRoute?: {
      readonly generation: bigint;
      readonly expectedLifecycle?: bigint;
      readonly receiveSeq: number;
    }
  ): boolean {
    const current = this.peersByRid.get(nodeRoutingId);
    if (current === undefined || current.connectionId !== connectionId) return false;
    const withdrawnLifecycle = this.withdrawnAdmittedLifecycles.get(nodeRoutingId);
    this.withdrawnAdmittedLifecycles.delete(nodeRoutingId);
    if (endedRoute === undefined) {
      this.deleteEndedAdmission(nodeRoutingId);
    } else if (this.hasRemoteAdmit(nodeRoutingId)) {
      const { advertisedEndpoint, lifecycleGeneration } = current.descriptor;
      const ended: EndedServiceAdmission = {
        routeGeneration: endedRoute.generation,
        descriptor: { advertisedEndpoint, lifecycleGeneration }
      };
      if (withdrawnLifecycle === lifecycleGeneration) {
        ended.retiredAfterReceiveSeq = endedRoute.receiveSeq;
      }
      this.endedByRid.set(nodeRoutingId, ended);
      this.discardEndedAdmissionFromPreviousLifecycle(nodeRoutingId, endedRoute.expectedLifecycle);
    }
    this.peersByRid.delete(nodeRoutingId);
    this.rebuildSelections();
    return true;
  }

  discardEndedAdmissionFromPreviousLifecycle(nodeRoutingId: string, lifecycle?: bigint): void {
    if (lifecycle !== undefined && lifecycle !== 0n) {
      const withdrawn = this.withdrawnAdmittedLifecycles.get(nodeRoutingId);
      if (withdrawn !== undefined && withdrawn !== lifecycle) {
        this.withdrawnAdmittedLifecycles.delete(nodeRoutingId);
      }
    }
    const ended = this.endedByRid.get(nodeRoutingId);
    if (
      ended !== undefined &&
      lifecycle !== undefined &&
      lifecycle !== 0n &&
      ended.descriptor.lifecycleGeneration !== lifecycle
    ) {
      this.deleteEndedAdmission(nodeRoutingId);
    }
  }

  clearAdmittedWithdrawal(nodeRoutingId: string, lifecycle?: bigint): void {
    const withdrawn = this.withdrawnAdmittedLifecycles.get(nodeRoutingId);
    if (withdrawn !== undefined && (lifecycle === undefined || withdrawn === lifecycle)) {
      this.withdrawnAdmittedLifecycles.delete(nodeRoutingId);
    }
  }

  retainsAdmission(nodeRoutingId: string, lifecycleGeneration?: bigint): boolean {
    const current = this.admittedPeer(nodeRoutingId);
    if (
      current !== undefined &&
      (lifecycleGeneration === undefined ||
        lifecycleGeneration === 0n ||
        current.descriptor.lifecycleGeneration === lifecycleGeneration)
    ) {
      return true;
    }
    const ended = this.endedByRid.get(nodeRoutingId);
    return (
      ended !== undefined &&
      (lifecycleGeneration === undefined ||
        lifecycleGeneration === 0n ||
        ended.descriptor.lifecycleGeneration === lifecycleGeneration)
    );
  }

  hasRetiredEndedAdmissions(): boolean {
    for (const ended of this.endedByRid.values()) {
      if (ended.retiredAfterReceiveSeq !== undefined) return true;
    }
    return false;
  }

  retireEndedAdmission(
    nodeRoutingId: string,
    receiveSeq: number,
    endpoint?: string,
    lifecycle?: bigint
  ): boolean {
    let retired = false;
    const ended = this.endedByRid.get(nodeRoutingId);
    if (
      ended !== undefined &&
      (endpoint === undefined || ended.descriptor.advertisedEndpoint === endpoint) &&
      (lifecycle === undefined || ended.descriptor.lifecycleGeneration === lifecycle)
    ) {
      if (ended.retiredAfterReceiveSeq === undefined || receiveSeq < ended.retiredAfterReceiveSeq) {
        ended.retiredAfterReceiveSeq = receiveSeq;
        retired = true;
      }
    }
    const current = this.peersByRid.get(nodeRoutingId);
    if (
      current !== undefined &&
      (endpoint === undefined || current.descriptor.advertisedEndpoint === endpoint) &&
      (lifecycle === undefined || current.descriptor.lifecycleGeneration === lifecycle)
    ) {
      this.withdrawnAdmittedLifecycles.set(nodeRoutingId, current.descriptor.lifecycleGeneration);
    }
    return retired;
  }

  retireEndedAdmissionsAtEndpoint(
    endpoint: string,
    receiveSeq: number,
    nodeRoutingId?: string,
    lifecycle?: bigint
  ): boolean {
    if (nodeRoutingId !== undefined) {
      return this.retireEndedAdmission(nodeRoutingId, receiveSeq, endpoint, lifecycle);
    }
    let retired = false;
    for (const rid of this.endedByRid.keys()) {
      if (this.retireEndedAdmission(rid, receiveSeq, endpoint, lifecycle)) retired = true;
    }
    for (const rid of this.peersByRid.keys()) {
      if (this.retireEndedAdmission(rid, receiveSeq, endpoint, lifecycle)) retired = true;
    }
    return retired;
  }

  retireMissingManualPeerAdmissions(
    receiveSeq: number,
    isExpected: (nodeRoutingId: string) => boolean,
    isDescriptorMissingFromScan: (nodeRoutingId: string, lifecycleGeneration: bigint) => boolean
  ): boolean {
    let retired = false;
    for (const [rid, ended] of this.endedByRid) {
      if (
        !isExpected(rid) &&
        ended.retiredAfterReceiveSeq === undefined &&
        isDescriptorMissingFromScan(rid, ended.descriptor.lifecycleGeneration)
      ) {
        ended.retiredAfterReceiveSeq = receiveSeq;
        retired = true;
      }
    }
    for (const [rid, peer] of this.peersByRid) {
      if (isExpected(rid)) continue;
      const lifecycle = peer.descriptor.lifecycleGeneration;
      if (isDescriptorMissingFromScan(rid, lifecycle)) {
        this.withdrawnAdmittedLifecycles.set(rid, lifecycle);
      } else if (this.withdrawnAdmittedLifecycles.get(rid) === lifecycle) {
        this.withdrawnAdmittedLifecycles.delete(rid);
      }
    }
    return retired;
  }

  clearRetiredEndedAdmissionsOnEmptyReceive(startedReceiveSeq: number): void {
    const removed: Array<readonly [string, bigint]> = [];
    for (const [rid, ended] of this.endedByRid) {
      if (
        ended.retiredAfterReceiveSeq !== undefined &&
        ended.retiredAfterReceiveSeq < startedReceiveSeq
      ) {
        this.endedByRid.delete(rid);
        removed.push([rid, ended.descriptor.lifecycleGeneration]);
      }
    }
    for (const [rid, lifecycle] of removed) {
      this.endedAdmissionRemovedObserver?.(rid, lifecycle);
    }
  }

  clearEndedAdmissions(): void {
    const removed: Array<readonly [string, bigint]> = [];
    for (const [rid, ended] of this.endedByRid) {
      removed.push([rid, ended.descriptor.lifecycleGeneration]);
    }
    this.endedByRid.clear();
    this.withdrawnAdmittedLifecycles.clear();
    for (const [rid, lifecycle] of removed) {
      this.endedAdmissionRemovedObserver?.(rid, lifecycle);
    }
  }

  claimIngress(
    nodeRoutingId: string,
    routeGeneration: bigint,
    application: boolean
  ): AdmittedServicePeer | EndedServiceAdmission | undefined {
    const current = this.admittedPeer(nodeRoutingId);
    if (
      current?.liveness?.connectionId === routeGeneration &&
      (!application || current.remoteAdmitReceived === true)
    ) {
      return current;
    }
    const ended = application ? this.endedByRid.get(nodeRoutingId) : undefined;
    return ended?.routeGeneration === routeGeneration ? ended : undefined;
  }

  peer(nodeRoutingId: string): AdmittedServicePeer | undefined {
    const peer = this.admittedPeer(nodeRoutingId);
    return peer === undefined ? undefined : clonePeer(peer);
  }

  routeAdmission(nodeRoutingId: string): ServiceRouteAdmission | undefined {
    return this.peersByRid.get(nodeRoutingId) ?? this.notRequiredByRid.get(nodeRoutingId);
  }

  admittedPeer(nodeRoutingId: string): AdmittedServicePeer | undefined {
    return this.peersByRid.get(nodeRoutingId);
  }

  hasRemoteAdmit(nodeRoutingId: string, connectionId?: string | bigint): boolean {
    const admission = this.routeAdmission(nodeRoutingId);
    return (
      admission?.remoteAdmitReceived === true &&
      (connectionId === undefined || admission.connectionId === connectionId)
    );
  }

  readyPeer(nodeRoutingId: string): AdmittedServicePeer | undefined {
    return this.hasRemoteAdmit(nodeRoutingId) ? this.admittedPeer(nodeRoutingId) : undefined;
  }

  localState(): ServiceNodeState {
    return this.local.state;
  }

  visitPeerDescriptors(
    visit: (descriptor: ServiceNodeDescriptor, admitted: boolean) => boolean
  ): void {
    // Keep the descriptor borrowed within this synchronous traversal.
    for (const peer of this.peersByRid.values()) {
      if (!visit(peer.descriptor, true)) return;
    }
    for (const peer of this.notRequiredByRid.values()) {
      if (!visit(peer.descriptor, false)) return;
    }
  }

  visitPeerDescriptorsByRid(
    rid: string,
    visit: (descriptor: ServiceNodeDescriptor, admitted: boolean) => void
  ): void {
    const admitted = this.peersByRid.get(rid);
    if (admitted !== undefined) visit(admitted.descriptor, true);
    const notRequired = this.notRequiredByRid.get(rid);
    if (notRequired !== undefined) visit(notRequired.descriptor, false);
  }

  notRequiredPeerDescriptor(rid: string): ServiceNodeDescriptor | undefined {
    return this.notRequiredByRid.get(rid)?.descriptor;
  }

  peerDescriptorChannels(
    rid: string,
    generation: bigint
  ): readonly ServiceChannelDescriptor[] | undefined {
    const descriptor = this.knownPeerDescriptor(rid);
    return descriptor?.lifecycleGeneration === generation ? descriptor.channels : undefined;
  }

  hasKnownPeerDescriptor(rid: string): boolean {
    return this.knownPeerDescriptor(rid) !== undefined;
  }

  peers(): readonly AdmittedServicePeer[] {
    return this.peersCore();
  }

  private peersCore(): readonly AdmittedServicePeer[] {
    return [...this.peersByRid.values()]
      .sort((left, right) =>
        compareOrdinal(left.descriptor.nodeRoutingId, right.descriptor.nodeRoutingId)
      )
      .map(clonePeer);
  }

  replaceDiscoveredNotRequired(descriptors: readonly ServiceNodeDescriptor[]): void {
    const next = new Map<string, ServiceRouteAdmission>();
    for (const descriptor of descriptors) {
      validateDescriptor(descriptor);
      if (
        descriptor.meshName === this.local.meshName &&
        descriptor.nodeRoutingId !== this.local.nodeRoutingId &&
        descriptorConnectionNotRequired(this.local, descriptor)
      ) {
        next.set(descriptor.nodeRoutingId, {
          ...this.notRequiredByRid.get(descriptor.nodeRoutingId),
          descriptor: cloneDescriptor(descriptor)
        });
      }
    }
    this.notRequiredByRid.clear();
    for (const [nodeRoutingId, admission] of next) {
      this.notRequiredByRid.set(nodeRoutingId, admission);
      this.remember(admission.descriptor);
    }
    // Only admitted peers and the local descriptor participate in selection.
  }

  forgetNotRequired(nodeRoutingId: string): void {
    if (this.notRequiredByRid.delete(nodeRoutingId)) this.rebuildSelections();
  }

  knownDescriptor(nodeRoutingId: string): ServiceNodeDescriptor | undefined {
    const descriptor = this.knownPeerDescriptor(nodeRoutingId);
    return descriptor === undefined ? undefined : cloneDescriptor(descriptor);
  }

  isObjectClientNodeDirectTarget(nodeRoutingId: string): boolean {
    const descriptor =
      nodeRoutingId === this.local.nodeRoutingId
        ? this.local
        : this.knownPeerDescriptor(nodeRoutingId);
    return descriptor?.objectRole === 'client';
  }

  /** The last descriptor received from this RID, borrowed for a synchronous read. */
  knownPeerDescriptor(nodeRoutingId: string): ServiceNodeDescriptor | undefined {
    const admitted = this.peersByRid.get(nodeRoutingId)?.descriptor;
    return (
      admitted ??
      this.notRequiredByRid.get(nodeRoutingId)?.descriptor ??
      this.knownByRid.get(nodeRoutingId)
    );
  }

  hasKnownChannelTarget(channelName: string): boolean {
    requireText(channelName, 'channelName');
    return [...this.knownByRid.values()].some(
      (descriptor) =>
        (descriptor.state === 'serving' ||
          descriptor.state === 'retiring' ||
          descriptor.state === 'draining') &&
        findChannel(descriptor, channelName) !== undefined &&
        this.targetCandidateEligible(descriptor.nodeRoutingId, descriptor.lifecycleGeneration)
    );
  }

  private remember(descriptor: ServiceNodeDescriptor): void {
    const current = this.knownByRid.get(descriptor.nodeRoutingId);
    if (
      current === undefined ||
      descriptor.lifecycleGeneration !== current.lifecycleGeneration ||
      (descriptor.lifecycleGeneration === current.lifecycleGeneration &&
        descriptor.descriptorRevision >= current.descriptorRevision)
    ) {
      this.knownByRid.set(descriptor.nodeRoutingId, cloneDescriptor(descriptor));
    }
  }

  selectChannel(
    channelName: string,
    isReady: (peer: AdmittedServicePeer) => boolean = () => true
  ): AdmittedServicePeer | undefined {
    requireText(channelName, 'channelName');
    return this.selectWeightedCycle(
      `channel:${channelName}`,
      () =>
        [...this.peersByRid.values()]
          .map((peer) => ({
            peer: clonePeer(peer),
            channel: selectableChannel(peer.descriptor, channelName)
          }))
          .filter(
            (
              value
            ): value is {
              peer: AdmittedServicePeer;
              channel: ServiceChannelDescriptor;
            } =>
              value.channel !== undefined &&
              this.targetCandidateEligible(
                value.peer.descriptor.nodeRoutingId,
                value.peer.descriptor.lifecycleGeneration
              )
          ),
      (value) => value.channel.weight,
      (value) => value.peer.descriptor.nodeRoutingId,
      (left, right) =>
        compareOrdinal(left.peer.descriptor.nodeRoutingId, right.peer.descriptor.nodeRoutingId),
      (value) =>
        this.targetCandidateEligible(
          value.peer.descriptor.nodeRoutingId,
          value.peer.descriptor.lifecycleGeneration
        ) &&
        this.readyPeer(value.peer.descriptor.nodeRoutingId) !== undefined &&
        isReady(value.peer)
    )?.peer;
  }

  selectPlacement(
    isReady: (peer: AdmittedServicePeer) => boolean = () => true
  ): AdmittedServicePeer | undefined {
    return this.selectWeightedCycle(
      'placement',
      () =>
        [...this.peersByRid.values()]
          .filter((peer) => {
            const descriptor = peer.descriptor;
            return (
              descriptor.state === 'serving' &&
              this.targetCandidateEligible(
                descriptor.nodeRoutingId,
                descriptor.lifecycleGeneration
              ) &&
              descriptor.objectRole === 'server' &&
              descriptor.placementWeight > 0 &&
              descriptor.activeCapacityUsed < descriptor.activeCapacityLimit &&
              descriptor.pendingCapacityUsed < descriptor.pendingCapacityLimit
            );
          })
          .map(clonePeer),
      (peer) => peer.descriptor.placementWeight,
      (peer) => peer.descriptor.nodeRoutingId,
      (left, right) =>
        compareOrdinal(left.descriptor.nodeRoutingId, right.descriptor.nodeRoutingId),
      (peer) => this.readyPeer(peer.descriptor.nodeRoutingId) !== undefined && isReady(peer)
    );
  }

  selectObjectPlacement(
    stableType: string,
    isReady: (descriptor: ServiceNodeDescriptor) => boolean = () => true
  ): ServiceNodeDescriptor | undefined {
    return this.selectObjectPlacementWithStatus(stableType, isReady).descriptor;
  }

  selectObjectPlacementWithStatus(
    stableType: string,
    isReady: (descriptor: ServiceNodeDescriptor) => boolean = () => true
  ): {
    readonly status: ServiceObjectPlacementStatus;
    readonly descriptor?: ServiceNodeDescriptor;
  } {
    requireText(stableType, 'stableType');
    const candidates = this.objectPlacementCandidates(stableType, isReady);
    if (candidates.status !== 'available') return { status: candidates.status };
    const descriptor = this.selectWeightedCycle(
      `object:${stableType}`,
      () => this.objectPlacementCandidates(stableType).eligible.map(cloneDescriptor),
      (descriptor) => descriptor.placementWeight,
      (descriptor) => descriptor.nodeRoutingId,
      (left, right) => compareOrdinal(left.nodeRoutingId, right.nodeRoutingId),
      (descriptor) =>
        this.targetCandidateEligible(descriptor.nodeRoutingId, descriptor.lifecycleGeneration) &&
        isReady(descriptor)
    );
    return descriptor === undefined
      ? { status: 'unavailable' }
      : { status: 'available', descriptor };
  }

  objectPlacementStatus(
    stableType: string,
    isReady: (descriptor: ServiceNodeDescriptor) => boolean = () => true
  ): ServiceObjectPlacementStatus {
    return this.objectPlacementCandidates(stableType, isReady).status;
  }

  private objectPlacementCandidates(
    stableType: string,
    isReady: (descriptor: ServiceNodeDescriptor) => boolean = () => true
  ): {
    readonly status: ServiceObjectPlacementStatus;
    readonly eligible: readonly ServiceNodeDescriptor[];
  } {
    requireText(stableType, 'stableType');
    const supported = [
      this.local,
      ...[...this.peersByRid.values()].map((peer) => peer.descriptor)
    ].filter(
      (descriptor) =>
        descriptor.state === 'serving' &&
        this.targetCandidateEligible(descriptor.nodeRoutingId, descriptor.lifecycleGeneration) &&
        descriptor.objectRole === 'server' &&
        descriptor.statefulCapabilities?.some(
          (capability) => capability.stableType === stableType
        ) === true
    );
    if (supported.length === 0) return { status: 'unsupported', eligible: [] };
    const withCapacity = supported.filter(
      (descriptor) =>
        descriptor.activeCapacityUsed < descriptor.activeCapacityLimit &&
        descriptor.pendingCapacityUsed < descriptor.pendingCapacityLimit
    );
    if (withCapacity.length === 0) return { status: 'capacity', eligible: [] };
    const weighted = withCapacity.filter(
      (descriptor) =>
        descriptor.placementWeight > 0 &&
        (descriptor.nodeRoutingId === this.local.nodeRoutingId ||
          this.readyPeer(descriptor.nodeRoutingId) !== undefined)
    );
    return { status: weighted.some(isReady) ? 'available' : 'unavailable', eligible: weighted };
  }

  instanceSpotPlacementTypes(): readonly string[] {
    return [
      ...new Set(
        [this.local, ...this.peersCore().map((peer) => peer.descriptor)]
          .filter(
            (descriptor) => descriptor.state === 'serving' && descriptor.objectRole === 'server'
          )
          .flatMap((descriptor) => descriptor.statefulCapabilities ?? [])
          .filter((capability) => capability.objectKind === 'instance_spot')
          .map((capability) => capability.stableType)
      )
    ].sort();
  }

  private selectWeightedCycle<T>(
    key: string,
    eligible: () => readonly T[],
    weight: (value: T) => number,
    identity: (value: T) => string,
    compare: (left: T, right: T) => number,
    accept: (value: T) => boolean = () => true
  ): T | undefined {
    let entry = this.selections.get(key);
    if (entry === undefined) {
      if (this.selections.size === 0) this.excludedTargets = this.excludedTargetIds();
      else this.refreshTargetCandidates();
      const selection = new SmoothWeightedSelection<unknown>(() =>
        eligible()
          .map((value) => ({
            value,
            id: identity(value),
            weight: weight(value)
          }))
          .sort((left, right) => compare(left.value as T, right.value as T))
      );
      entry = { selection };
      this.selections.set(key, entry);
    }
    return entry.selection.select((value) => accept(value as T)) as T | undefined;
  }

  private rebuildSelections(excluded?: Set<string>): void {
    if (this.selections.size === 0) return;
    this.excludedTargets = excluded ?? this.excludedTargetIds();
    for (const entry of this.selections.values()) entry.selection.rebuild();
  }
}

export function validateDescriptor(descriptor: ServiceNodeDescriptor): void {
  requireText(descriptor.meshName, 'meshName');
  requireText(descriptor.nodeRoutingId, 'nodeRoutingId');
  requireText(descriptor.advertisedEndpoint, 'advertisedEndpoint');
  requireText(descriptor.securityIdentity, 'securityIdentity');
  if (descriptor.lifecycleGeneration === 0n || descriptor.descriptorRevision <= 0n) {
    throw new RangeError('Lifecycle generation and descriptor revision must be non-zero.');
  }
  if (descriptor.applicationVersion < 0n) {
    throw new RangeError('Descriptor application version is invalid.');
  }
  if (descriptor.maintenanceWave !== undefined) {
    requireText(descriptor.maintenanceWave, 'maintenanceWave');
    if (Buffer.byteLength(descriptor.maintenanceWave, 'utf8') > ZLINK_MAX_IDENTITY_TEXT_BYTES) {
      throw new RangeError(
        `maintenanceWave must not exceed ${ZLINK_MAX_IDENTITY_TEXT_BYTES} UTF-8 bytes.`
      );
    }
  }
  validatePublicWeight(descriptor.placementWeight, 'placementWeight');
  validateCapacity(descriptor.activeCapacityLimit, false, 'activeCapacityLimit');
  validateCapacity(descriptor.pendingCapacityLimit, true, 'pendingCapacityLimit');
  validateCapacity(descriptor.activeCapacityUsed, true, 'activeCapacityUsed');
  validateCapacity(descriptor.pendingCapacityUsed, true, 'pendingCapacityUsed');
  if (
    descriptor.activeCapacityUsed > descriptor.activeCapacityLimit ||
    descriptor.pendingCapacityUsed > descriptor.pendingCapacityLimit
  ) {
    throw new RangeError('Descriptor capacity use exceeds its limit.');
  }
  validateSortedUnique(
    descriptor.channels,
    (channel) => {
      requireText(channel.name, 'channel.name');
      validatePublicWeight(channel.weight, 'channel.weight');
      return channel.name;
    },
    'channels'
  );
  validateSortedUnique(
    descriptor.protocolCapabilities,
    (capability) => {
      requireText(capability, 'protocol capability');
      return capability;
    },
    'protocolCapabilities'
  );
  if (!descriptor.protocolCapabilities.includes(SERVICE_WIRE_REQUIRED_CAPABILITY)) {
    throw new TypeError(`Descriptor requires capability '${SERVICE_WIRE_REQUIRED_CAPABILITY}'.`);
  }
}

function validateCapacity(value: number, allowZero: boolean, field: string): void {
  if (!(allowZero ? isValidCapacity(value) : isValidPositiveCapacity(value))) {
    throw new RangeError(`${field} is outside its supported range.`);
  }
}

function validatePublicWeight(value: number, field: string): void {
  if (!isValidPublicWeight(value)) {
    throw new RangeError(`${field} must be an integer in 0..${ZLINK_MAX_PUBLIC_WEIGHT}.`);
  }
}

function validateSortedUnique<T>(
  values: readonly T[],
  key: (value: T) => string,
  field: string
): void {
  let previous: string | undefined;
  for (const value of values) {
    const current = key(value);
    if (previous !== undefined && compareServiceWireText(previous, current) >= 0) {
      throw new TypeError(`${field} must be sorted and unique.`);
    }
    previous = current;
  }
}

function findChannel(
  descriptor: ServiceNodeDescriptor,
  channelName: string
): ServiceChannelDescriptor | undefined {
  return descriptor.channels.find((channel) => channel.name === channelName);
}

function selectableChannel(
  descriptor: ServiceNodeDescriptor,
  channelName: string
): ServiceChannelDescriptor | undefined {
  if (descriptor.state !== 'serving') return undefined;
  const channel = findChannel(descriptor, channelName);
  return channel !== undefined && channel.weight > 0 ? channel : undefined;
}

function requireText(value: string, field: string): void {
  if (value.length === 0 || value.includes('\0')) {
    throw new TypeError(`${field} must be non-empty text without NUL.`);
  }
}

function cloneDescriptor(descriptor: ServiceNodeDescriptor): ServiceNodeDescriptor {
  return {
    ...descriptor,
    channels: descriptor.channels.map((channel) => ({ ...channel })),
    protocolCapabilities: [...descriptor.protocolCapabilities],
    ...(descriptor.spotTypes === undefined ? {} : { spotTypes: [...descriptor.spotTypes] }),
    ...(descriptor.statefulCapabilities === undefined
      ? {}
      : { statefulCapabilities: descriptor.statefulCapabilities.map((entry) => ({ ...entry })) })
  };
}

function clonePeer(peer: AdmittedServicePeer): AdmittedServicePeer {
  return {
    descriptor: cloneDescriptor(peer.descriptor),
    connectionId: peer.connectionId,
    liveness: peer.liveness
  };
}

export function sameServiceNodeDescriptor(
  left: ServiceNodeDescriptor,
  right: ServiceNodeDescriptor
): boolean {
  return isDeepStrictEqual(
    {
      ...left,
      maintenanceWave: left.maintenanceWave,
      spotTypes: left.spotTypes ?? [],
      statefulCapabilities: left.statefulCapabilities ?? []
    },
    {
      ...right,
      maintenanceWave: right.maintenanceWave,
      spotTypes: right.spotTypes ?? [],
      statefulCapabilities: right.statefulCapabilities ?? []
    }
  );
}

function sameImmutableDescriptor(
  left: ServiceNodeDescriptor,
  right: ServiceNodeDescriptor
): boolean {
  return (
    left.advertisedEndpoint === right.advertisedEndpoint &&
    left.securityIdentity === right.securityIdentity &&
    left.applicationVersion === right.applicationVersion &&
    arraysEqual(left.protocolCapabilities, right.protocolCapabilities) &&
    arraysEqual(left.spotTypes ?? [], right.spotTypes ?? []) &&
    isDeepStrictEqual(left.statefulCapabilities ?? [], right.statefulCapabilities ?? []) &&
    left.objectRole === right.objectRole &&
    left.activeCapacityLimit === right.activeCapacityLimit &&
    left.pendingCapacityLimit === right.pendingCapacityLimit &&
    left.channels.length === right.channels.length &&
    left.channels.every((channel, index) => channel.name === right.channels[index]?.name)
  );
}

function arraysEqual(left: readonly string[], right: readonly string[]): boolean {
  return left.length === right.length && left.every((value, index) => value === right[index]);
}

function compareOrdinal(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}
