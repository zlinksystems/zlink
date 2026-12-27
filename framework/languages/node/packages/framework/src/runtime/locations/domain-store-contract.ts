import type { IsolationHost } from './authority-isolation';
import type { RelocationReplyStore } from './relocation-reply-store';
import type { StoredAggregateInventoryEntry } from './aggregate-inventory-store';
import type {
  ZLinkLocationOwnerToken,
  ZLinkLocationPage,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteResult,
  ZLinkLocationWriteStatus,
  ZLinkMeshNodeDescriptor,
  ZLinkMeshNodeDescriptorKey,
  ZLinkClientServerServerDescriptor,
  ZLinkClientServerServerDescriptorKey,
  ZLinkFanoutPublisherDescriptor,
  ZLinkFanoutPublisherDescriptorKey,
  ZLinkOwnerLeaseClaimResult,
  ZLinkOwnerLeaseReadResult,
  ZLinkOwnerLeaseReleaseResult,
  ZLinkOwnerLeaseRenewResult,
  ZLinkPageRequest
} from '../../contracts/Locations/Models';
import type {
  ZLinkAggregateAbortResult,
  ZLinkAggregateCommitResult,
  ZLinkAggregateFence,
  ZLinkAggregatePrepareRequest,
  ZLinkAggregatePrepareResult,
  ZLinkAuthorityCompareExchangeResult,
  ZLinkAuthorityKey,
  ZLinkAuthorityMutation,
  ZLinkAuthorityReadResult,
  ZLinkAuthoritySnapshot,
  ZLinkAuthorityScanCursor,
  ZLinkAuthorityScanResult,
  ZLinkAuthorityStoreVersion,
  ZLinkCreationOperationIdentity,
  ZLinkCreationTerminalReadResult,
  ZLinkObjectAbortRequest,
  ZLinkObjectAbortResult,
  ZLinkObjectCommitRequest,
  ZLinkObjectCommitResult,
  ZLinkObjectCreationCompleteRequest,
  ZLinkObjectCreationCompleteResult,
  ZLinkObjectReserveResult
} from './internal-location-contracts';
import type {
  ZLinkObjectReserveRequest,
  ZLinkEndedOwnerReleaseIntent
} from './internal-location-contracts';

export enum ZLinkInternalMeshNodeWriteIntent {
  FixedRidNewClaim = 'fixed_rid_new_claim',
  FixedRidRenew = 'fixed_rid_renew',
  RecoveryClaim = 'recovery_claim'
}

export type ZLinkMeshNodeWriteIntent = ZLinkLocationWriteIntent | ZLinkInternalMeshNodeWriteIntent;

/** `storeChanged`: the Store no longer holds the Store ID this process remembers (§5.1). */
export type ZLinkStoreFormatResult = 'ready' | 'storeChanged';

/** Receives Store observations captured from the same Store ID the request targeted (§5.1). */
export interface ZLinkStoreObservationSink {
  storeIdentified(storeIdHex: string): void;
  storeAnswered(storeIdHex: string, storeNow: Date): void;
  storeReplaced(): void;
  storeReachabilityChanged?(reachable: boolean): void;
}

/** Captures Store epoch and read start order before an exact owner lease read (§4.1). */
export interface ZLinkPeerOwnerReadOrder {
  readonly epoch: number;
  readonly sequence: number;
}

/** Receives exact owner lease read results so remembered peer owners stay aligned (§4.1). */
export interface ZLinkPeerOwnerReadObserver {
  beginRead(): ZLinkPeerOwnerReadOrder;
  onOwnerLeaseRead(
    ownerId: string,
    order: ZLinkPeerOwnerReadOrder,
    result: ZLinkOwnerLeaseReadResult
  ): void;
}

/**
 * Framework-private domain repository. Provider implementations never
 * implement this interface; the framework maps it to the opaque Store SPI.
 */
export interface ZLinkDomainLocationStore {
  readonly storeReachable?: boolean;
  setStoreObserver?(observer?: ZLinkStoreObservationSink): void;
  setPeerOwnerReadObserver?(observer?: ZLinkPeerOwnerReadObserver): void;
  getPeerOwnerReadObserver?(): ZLinkPeerOwnerReadObserver | undefined;
  forgetStore?(replacedOwnerId?: string): void;
  ensureStoreFormat?(signal?: AbortSignal): Promise<ZLinkStoreFormatResult>;
  readonly relocationReplies?: RelocationReplyStore;
  confirmedCapacity?(
    key: ZLinkMeshNodeDescriptorKey,
    limits: ZLinkMeshNodeDescriptor['populationCapacity']
  ): ZLinkMeshNodeDescriptor['populationCapacity'] | undefined;

  updateMeshNode(
    descriptor: ZLinkMeshNodeDescriptor,
    intent: ZLinkMeshNodeWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult>;
  removeMeshNode(
    key: ZLinkMeshNodeDescriptorKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus>;
  listMeshNodes(
    meshName: string,
    page?: ZLinkPageRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>;
  listAllMeshNodes?(
    page?: ZLinkPageRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>;

  updateClientServer(
    descriptor: ZLinkClientServerServerDescriptor,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult>;
  removeClientServer(
    key: ZLinkClientServerServerDescriptorKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus>;
  listClientServers(
    channelName: string,
    page?: ZLinkPageRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkClientServerServerDescriptor>>;
  updateFanoutPublisher(
    descriptor: ZLinkFanoutPublisherDescriptor,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult>;
  removeFanoutPublisher(
    key: ZLinkFanoutPublisherDescriptorKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus>;
  listFanoutPublishers(
    channelName: string,
    page?: ZLinkPageRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>>;
  confirmIsolation?(
    token: ZLinkLocationOwnerToken,
    host: IsolationHost,
    signal?: AbortSignal
  ): Promise<void>;
  claimOwnerLease(
    ownerId: string,
    leaseTtlMs: number,
    signal?: AbortSignal,
    host?: IsolationHost,
    attempt?: number,
    deadlineMs?: number
  ): Promise<ZLinkOwnerLeaseClaimResult>;
  readOwnerLease(ownerId: string, signal?: AbortSignal): Promise<ZLinkOwnerLeaseReadResult>;
  renewOwnerLease(
    token: ZLinkLocationOwnerToken,
    leaseTtlMs: number,
    signal?: AbortSignal,
    host?: IsolationHost,
    attempt?: number,
    deadlineMs?: number
  ): Promise<ZLinkOwnerLeaseRenewResult>;
  releaseOwnerLease(
    token: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkOwnerLeaseReleaseResult>;

  readAuthority(key: ZLinkAuthorityKey, signal?: AbortSignal): Promise<ZLinkAuthorityReadResult>;
  compareExchangeAuthority(
    key: ZLinkAuthorityKey,
    expectedStoreVersion: ZLinkAuthorityStoreVersion,
    mutation: ZLinkAuthorityMutation,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityCompareExchangeResult>;
  listAuthorities(
    prefix: string,
    cursor: ZLinkAuthorityScanCursor | undefined,
    limit: number,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityScanResult>;

  readCreationRequest(reservationId: string, signal?: AbortSignal): Promise<Uint8Array | undefined>;

  readCreationTerminal(
    operation: ZLinkCreationOperationIdentity,
    signal?: AbortSignal
  ): Promise<ZLinkCreationTerminalReadResult>;
  reserve(
    request: ZLinkObjectReserveRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkObjectReserveResult>;
  commit(
    request: ZLinkObjectCommitRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkObjectCommitResult>;
  completeCreation(
    request: ZLinkObjectCreationCompleteRequest,
    signal?: AbortSignal
  ): Promise<ZLinkObjectCreationCompleteResult>;
  releaseEndedReservation?(
    key: ZLinkAuthorityKey,
    expectedStoreVersion: string,
    signal?: AbortSignal,
    request?: ZLinkEndedOwnerReleaseIntent
  ): Promise<boolean>;
  abort(
    request: ZLinkObjectAbortRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkObjectAbortResult>;

  storeAggregateInventory?(
    request: ZLinkAggregateFence & {
      readonly participants: ZLinkAggregatePrepareRequest['participants'];
    },
    signal?: AbortSignal
  ): Promise<string>;
  deleteAggregateInventoryIfUnclaimed?(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal
  ): Promise<void>;
  readAggregateInventory?(
    fence: ZLinkAggregateFence,
    digest: string,
    signal?: AbortSignal
  ): Promise<readonly StoredAggregateInventoryEntry[]>;

  prepareAggregate(
    request: ZLinkAggregatePrepareRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkAggregatePrepareResult>;
  normalizeCommittedParticipant?(
    fence: ZLinkAggregateFence,
    key: ZLinkAuthorityKey,
    expected: ZLinkAuthoritySnapshot,
    signal?: AbortSignal
  ): Promise<boolean>;
  commitAggregate(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal,
    targetAttemptGeneration?: bigint,
    representativeAuthorityKey?: ZLinkAuthorityKey,
    deferMarkerNormalization?: boolean
  ): Promise<ZLinkAggregateCommitResult>;
  abortAggregate(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal
  ): Promise<ZLinkAggregateAbortResult>;

  removeAllByOwner(owner: ZLinkLocationOwnerToken, signal?: AbortSignal): Promise<bigint>;
  getMeshNodeChangeStamp?(meshName: string, signal?: AbortSignal): Promise<bigint | undefined>;
}
