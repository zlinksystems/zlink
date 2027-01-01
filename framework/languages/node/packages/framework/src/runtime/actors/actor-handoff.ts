import { scheduleDeadline } from '../execution/deadline-timer';
import { RequestRuntime } from '../foundation/request-runtime';
import type { PendingOperation } from '../foundation/operation-registry';
import { inspectRuntime } from '../internal-observation';
import {
  type ActorRef,
  type RoutingId,
  type ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} from '../../contracts';

import type { Message } from '../../contracts/Common/Message';
import { ZLINK_MESSAGE_FOLLOW_MAX_HOPS } from '../../contracts/Configuration/InternalDefaults';
import { zlinkDefaultLocationOptions } from '../../contracts/Locations/Options';
import { releaseApplicationJobPermitForDurableHandoff } from '../application-jobs/application-job-queue-scope';
import type { ApplicationJobOrigin } from '../application-jobs/contracts';
import { ZLinkBufferMessage as RuntimeMessage } from '../backend/runtime-message';
import {
  MessageFollowSuppressionRegistry,
  type MessageFollowSuppressionFence
} from '../foundation/message-follow-suppression-registry';
import type { ZLinkMessageFollowOrigin } from '../foundation/service-runtime-contracts';
import type {
  ServiceActorRelay,
  ServiceActorRouteFence,
  ServiceBoundSessionSource
} from '../foundation/service-stateful-wire-codec';
import { OPERATION_IDENTITY_BYTES } from '../foundation/operation-identity';
import { UINT64_BYTES } from '@zlink-systems/stream-wire';
import {
  createInternalFrameworkException,
  internalFrameworkErrorKind,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import {
  decodeRoutingId,
  encodeRoutingIdStorageHex,
  routingIdsEqual,
  routingIdWireHex
} from '../routing-id';
import type { ZLinkSpotRouteTarget } from '../spots/spot-routing-internal';
import { decodeActorRequestDeadlineUnixMs, decodeStreamHeader } from '../streams/protocol';
import { RELOCATION_REPLY_RETENTION_MS } from '../locations/relocation-reply-store';
import {
  actorMessageFollowContext,
  actorMessageFollowPayloadChecksum,
  advanceActorMessageFollowContext,
  attachActorMessageFollowContext,
  createMessageFollowId,
  messageFollowOwnerFenceKey,
  messageFollowOwnerFencesEqual,
  messageFollowOwnerNodeRid,
  ownerFence,
  verifyActorMessageFollowPayload,
  type ZLinkActorMessageFollowContext,
  type ZLinkActorMessageFollowOwnerFence
} from './actor-message-follow-context';
import type { ZLinkRemoteBoundSessionTarget } from './actor-runtime-state';

export const DEFAULT_MESSAGE_FOLLOW_DURATION_MS =
  zlinkDefaultLocationOptions.messageFollowDurationMs;
export const RELOCATED_REQUEST_OWNED_BY_REQUESTER = Symbol('relocated request owned by requester');

export interface ZLinkActorHandoffPacket {
  requestOperation?: PendingOperation<unknown>;
  readonly index: number;
  readonly header: string;
  readonly payload: string;
  readonly returnResponse: boolean;
  readonly source?: ZLinkActorHandoffRequestSource;
  readonly remoteBoundSessionTarget?: {
    readonly routerChannelId: string;
    readonly targetNodeRid: string;
    readonly spotId: string;
    readonly bindingGeneration?: string;
    readonly previousAuthorityOwnerGeneration?: string;
    readonly previousOwnerLeaseGeneration?: string;
    readonly relocationSealId?: string;
  };
  readonly fallbackActorRef?: {
    readonly actorId: string;
    readonly objectGeneration: string;
    readonly meshName: string;
    readonly nodeRid: string;
  };
  readonly messageFollowContext: ZLinkActorMessageFollowContext;
  readonly messageFollowOrigin?: ZLinkMessageFollowOrigin;
}

export interface ZLinkActorHandoffRequestSource {
  readonly ownerId: string;
  readonly ownerLeaseGeneration: string;
  readonly nodeRid: string;
  readonly nodeRidHex?: string;
  readonly nodeGeneration: string;
  readonly replyRouteId: string;
}

export type ZLinkActorHandoffTerminalAck =
  'terminalReceived' | 'alreadyTerminal' | 'notAcknowledged';

export interface ZLinkActorHandoffResult {
  readonly index: number;
  readonly ok: boolean;
  readonly response?: unknown;
  readonly error?: string;
  readonly errorKind?: ZLinkFrameworkInternalErrorKind | ZLinkFrameworkErrorKind;
}

export type ZLinkActorHandoffDispatch = (
  parts: readonly Message[],
  returnResponse: boolean,
  remoteBoundSessionTarget?: ZLinkRemoteBoundSessionTarget,
  fallbackActorRef?: ActorRef
) => Promise<unknown>;

export type ZLinkActorHandoffReplayAdmission = <T>(operation: () => Promise<T>) => Promise<T>;

export interface ZLinkActorHandoffPreparedReplayAdmission {
  run<T>(operation: () => Promise<T>): Promise<T>;
  cancel(): void;
}

export type ZLinkActorHandoffReplayPreparation = (
  signal: AbortSignal,
  origin: ApplicationJobOrigin,
  payloadBytes: number
) => Promise<ZLinkActorHandoffPreparedReplayAdmission>;

export interface ZLinkActorHandoffPrefixAdmission {
  /** Completes after every child callback reaches its real terminal. */
  readonly terminal: Promise<void>;
}

export interface ZLinkActorHandoffPrefixRecord {
  readonly onWithdrawable?: (withdraw: () => boolean) => void;
  readonly drain: (dispatch: ZLinkActorHandoffDispatch) => Promise<void>;
  readonly reject: (error: unknown) => void;
  readonly preparation?: {
    prepare(signal: AbortSignal): Promise<void>;
    cancel(): void;
  };
}

/**
 * Atomically installs one non-executing durable prefix in an Actor FIFO.
 * Invoking the function is the queue-admission linearization point; a failure
 * to admit must throw synchronously.
 *
 * @internal
 */
export type ZLinkActorHandoffPrefixQueue = (
  records: readonly ZLinkActorHandoffPrefixRecord[]
) => ZLinkActorHandoffPrefixAdmission;

interface PendingPacket {
  withdraw?: () => boolean;
  readonly origin: ApplicationJobOrigin;
  packet: ZLinkActorHandoffPacket;
  confirmation?: Promise<void>;
  readonly targetIngress?: boolean;
  readonly resolve?: (value: unknown) => void;
  readonly reject?: (reason: unknown) => void;
}

interface ActivePrefixRelease {
  readonly queue: ZLinkActorHandoffPrefixQueue;
  readonly preparation?: ZLinkActorHandoffReplayPreparation;
  readonly start: Promise<void>;
  startOpen: boolean;
  cursor: number;
  inFlight: number;
  readonly errors: unknown[];
  readonly terminal: Promise<void>;
  resolve(): void;
  reject(reason: unknown): void;
}

interface ReplySourceEvidence {
  readonly meshName: string;
  readonly objectGeneration: bigint;
  readonly ownerId: string;
  readonly ownerLeaseGeneration: bigint;
  readonly nodeRid: string;
  readonly nodeRidHex: string;
  readonly nodeGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
}

interface ReplyRoute {
  readonly actorId: string;
  readonly operationId: string;
  readonly source: ZLinkActorHandoffRequestSource;
  readonly sourceEvidence: ReplySourceEvidence;
  readonly sourceOwner: ZLinkActorMessageFollowOwnerFence;
  readonly resolve: (value: unknown) => void;
  readonly reject: (reason: unknown) => void;
  deadline?: ReturnType<typeof scheduleDeadline>;
  targetNodeRid?: RoutingId;
  targetAuthorityOwnerGeneration?: bigint;
}

interface ActiveHandoff {
  readonly oldGeneration: bigint;
  readonly oldNodeRid?: string;
  readonly oldNodeRidHex?: string;
  readonly sourceEvidence: ReplySourceEvidence;
  readonly sourceOwner: ZLinkActorMessageFollowOwnerFence;
  phase: 'provisional' | 'releasing' | 'relocating';
  /**
   * True for the handoff a deferred Join started. The handoff is keyed by
   * its Actor; the public Join OperationId is a completion idempotency ID and
   * never identifies the handoff (Spot Actor membership section 4).
   */
  readonly deferredJoin: boolean;
  replay?: ZLinkActorHandoffDispatch;
  connectionBoundSealed: boolean;
  readonly pending: PendingPacket[];
  nextIndex: number;
  snapshotIndex: number;
  pendingBytes: number;
  releaseTask?: Promise<void>;
  prefixRelease?: ActivePrefixRelease;
}

interface MessageFollowRoute {
  readonly key: string;
  readonly oldGeneration: bigint;
  readonly oldNodeRid?: string;
  readonly oldNodeRidHex?: string;
  readonly sourceOwner: ZLinkActorMessageFollowOwnerFence;
  readonly targetOwner: ZLinkActorMessageFollowOwnerFence;
  readonly targetActorRef: ActorRef;
  readonly suppressionFence: MessageFollowSuppressionFence;
  readonly expiresAt: number;
  readonly deadline: ReturnType<typeof scheduleDeadline>;
  tail: Promise<void>;
  queuedMessages: number;
  queuedBytes: number;
  readonly operations: Map<
    string,
    {
      readonly checksum: string;
      readonly request: boolean;
      readonly replyRouteId?: string;
      readonly result: Promise<unknown>;
    }
  >;
}

export interface ZLinkActorHandoffCoordinatorOptions {
  readonly requests?: RequestRuntime;
  readonly relayMessageFollow: (
    actor: ActorRef,
    fence: ServiceActorRouteFence,
    parts: readonly Uint8Array[],
    wire: ServiceActorRelay & {
      readonly kind: 'actorSend' | 'actorRequest';
      readonly boundSession?: ServiceBoundSessionSource;
    },
    requestOperation?: PendingOperation<unknown>
  ) => Promise<unknown>;
  readonly messageFollowDurationMs?: number;
  readonly requestTimeoutMs: number;
  readonly onMarker?: (
    marker: string,
    actorId: string,
    index?: number,
    context?: ZLinkActorMessageFollowContext
  ) => void;
  readonly onRequestFrame?: (
    actorId: string,
    index: number,
    requestSeq: bigint | undefined,
    flags: number
  ) => void;
  readonly onMessageFollowRelayed?: (
    actorId: string,
    targetActorRef: ActorRef,
    context: ZLinkActorMessageFollowContext,
    origin: ZLinkMessageFollowOrigin,
    queuedMessages: number,
    queuedBytes: number
  ) => boolean | Promise<boolean>;
  readonly isStaleActorRef?: (actorId: string, actorRef?: ActorRef) => boolean;
  readonly isCurrentHandoffTarget?: (actorId: string, spotId: string) => boolean;
  readonly isCurrentActorRef?: (actorId: string, actorRef: ActorRef) => boolean;
  readonly requestSource: (actorId: string) => {
    readonly meshName: string;
    readonly objectGeneration: bigint;
    readonly ownerId: string;
    readonly ownerLeaseGeneration: bigint;
    readonly nodeRid: string;
    readonly nodeRidHex?: string;
    readonly nodeGeneration: bigint;
    readonly authorityOwnerGeneration: bigint;
  };
  readonly validateReplySource: (source: ReplySourceEvidence) => boolean;
  readonly currentOwnerFence?: (actorId: string) => ZLinkActorMessageFollowOwnerFence | undefined;
}

function requireExactTargetOwnerFence(
  actorId: string,
  fence: ZLinkActorMessageFollowOwnerFence | undefined
): ZLinkActorMessageFollowOwnerFence {
  if (fence === undefined) {
    throw new Error(`Actor '${actorId}' handoff requires a committed target owner fence.`);
  }
  try {
    return ownerFence(fence);
  } catch {
    throw new Error(`Actor '${actorId}' handoff requires a committed target owner fence.`);
  }
}

/** Owns packet ordering from relocation start through Message Follow removal. */
export class ZLinkActorHandoffCoordinator {
  private readonly requests: RequestRuntime;
  [inspectRuntime]() {
    return Object.freeze({
      replyRouteCount: this.replyRoutes.size,
      hasMessageFollowRoute: (actorId: string, actorRef: ActorRef) =>
        this.hasMessageFollowRouteForStaleRef(actorId, actorRef),
      tenureAuthorityOwnerGeneration: (actorId: string, actorRef: ActorRef) =>
        this.tenureAuthorityOwnerGeneration(actorId, actorRef)
    });
  }

  private readonly active = new Map<string, ActiveHandoff>();
  // Each route is stored once: Actor -> native fence -> location owner id.
  // Native ingress has the complete fence except the location owner's text id.
  private readonly messageFollowRoutes = new Map<
    string,
    Map<string, Map<string, MessageFollowRoute>>
  >();
  private readonly messageFollowSuppression = new MessageFollowSuppressionRegistry();
  // Relocation preserves ObjectGeneration, so (nodeRid, objectGeneration) alone
  // also matches a tenure that later RETURNS to a previously-visited node. The
  // stale-tenure identity therefore keeps the departing tenure's
  // authorityOwnerGeneration: a ref is stale only while its authority fence is
  // not strictly newer than the recorded departure. Entries live exactly as
  // long as their Message Follow route and are pruned with it.
  private readonly staleGenerations = new Map<string, Map<bigint, bigint>>();
  private readonly staleActorRefs = new Map<string, Map<string, bigint>>();
  private readonly messageFollowDurationMs: number;
  private readonly replyRoutes = new Map<string, ReplyRoute>();

  constructor(private readonly options: ZLinkActorHandoffCoordinatorOptions) {
    this.requests = options.requests ?? new RequestRuntime();
    this.messageFollowDurationMs =
      options.messageFollowDurationMs ?? DEFAULT_MESSAGE_FOLLOW_DURATION_MS;
  }

  begin(actorId: string, oldGeneration: bigint): void {
    this.startHandoff(actorId, oldGeneration, 'relocating');
  }

  acceptsDepartedRoute(fence: ServiceActorRouteFence): boolean {
    return this.findMessageFollowRoute(fence.actor.actorId, undefined, fence) !== undefined;
  }

  beginProvisional(actorId: string, oldGeneration: bigint): void {
    this.startHandoff(actorId, oldGeneration, 'provisional');
  }

  private startHandoff(
    actorId: string,
    oldGeneration: bigint,
    phase: 'relocating' | 'provisional'
  ): void {
    // A releasing handoff has returned its hold to the Actor FIFO; only its
    // durable prefix drain remains, and the next hold takes over its ingress.
    const previous = this.active.get(actorId);
    if (this.isActive(actorId)) {
      throw new Error(`Actor '${actorId}' already has an active packet handoff.`);
    }
    if (oldGeneration <= 0n) {
      throw new Error(`Actor '${actorId}' handoff requires a positive source ObjectGeneration.`);
    }
    const source = this.options.requestSource(actorId);
    if (
      source.meshName.length === 0 ||
      source.ownerId.length === 0 ||
      source.ownerLeaseGeneration <= 0n ||
      source.nodeRid.length === 0 ||
      source.nodeGeneration <= 0n ||
      source.authorityOwnerGeneration <= 0n
    ) {
      throw new Error(`Actor '${actorId}' handoff requires an exact source owner fence.`);
    }
    if (source.objectGeneration !== oldGeneration) {
      throw new Error(
        `Actor '${actorId}' handoff source ObjectGeneration changed from ${oldGeneration} to ${source.objectGeneration}.`
      );
    }
    const sourceOwner = ownerFence({
      meshName: source.meshName,
      ownerId: source.ownerId,
      ownerLeaseGeneration: source.ownerLeaseGeneration,
      nodeRid: source.nodeRid,
      nodeRidHex: source.nodeRidHex,
      nodeGeneration: source.nodeGeneration,
      authorityOwnerGeneration: source.authorityOwnerGeneration
    });
    const sourceEvidence = Object.freeze({
      meshName: source.meshName,
      objectGeneration: source.objectGeneration,
      ownerId: source.ownerId,
      ownerLeaseGeneration: source.ownerLeaseGeneration,
      nodeRid: sourceOwner.nodeRid,
      nodeRidHex: sourceOwner.nodeRidHex ?? encodeRoutingIdStorageHex(sourceOwner.nodeRid),
      nodeGeneration: source.nodeGeneration,
      authorityOwnerGeneration: source.authorityOwnerGeneration
    });
    const pending: PendingPacket[] = [];
    if (previous?.prefixRelease !== undefined) {
      // Only records still in the FIFO belong to the new barrier. Running
      // records keep their existing terminal; withdrawn records surrender
      // readiness and move their payload before later ingress can arrive.
      for (let index = 0; index < previous.pending.length;) {
        const record = previous.pending[index]!;
        if (record.withdraw?.() === true) {
          record.withdraw = undefined;
          pending.push(record);
          previous.pending.splice(index, 1);
          previous.prefixRelease.cursor -= 1;
          previous.pendingBytes -= packetBytes(record.packet);
        } else {
          index += 1;
        }
      }
    }
    this.active.set(actorId, {
      oldGeneration,
      oldNodeRid: sourceOwner.nodeRid,
      oldNodeRidHex: sourceEvidence.nodeRidHex,
      sourceEvidence,
      sourceOwner,
      phase,
      deferredJoin: phase === 'provisional',
      connectionBoundSealed: false,
      pending,
      nextIndex: pending.reduce((next, record) => Math.max(next, record.packet.index + 1), 0),
      snapshotIndex: -1,
      pendingBytes: pending.reduce((bytes, record) => bytes + packetBytes(record.packet), 0)
    });
  }

  /** True while a hold owns this Actor's ingress, before its release to the Actor FIFO. */
  isActive(actorId: string): boolean {
    const handoff = this.active.get(actorId);
    return handoff !== undefined && handoff.phase !== 'releasing';
  }

  isProvisional(actorId: string): boolean {
    return this.active.get(actorId)?.phase === 'provisional';
  }

  sealConnectionBoundIngress(actorId: string): void {
    const handoff = this.active.get(actorId);
    if (handoff !== undefined) handoff.connectionBoundSealed = true;
  }

  activeSourceOwner(actorId: string): ZLinkActorMessageFollowOwnerFence | undefined {
    return this.active.get(actorId)?.sourceOwner;
  }

  async releaseDeferred(
    actorId: string,
    dispatch?: ZLinkActorHandoffDispatch,
    admission?: ZLinkActorHandoffReplayAdmission
  ): Promise<void> {
    const handoff = this.active.get(actorId);
    if (handoff === undefined) return;
    if (!handoff.deferredJoin) {
      throw new Error(`Actor '${actorId}' packet handoff was not started by a deferred Join.`);
    }
    await this.releaseHandoff(actorId, handoff, dispatch ?? handoff.replay, admission);
  }

  async releaseCanceled(
    actorId: string,
    dispatch: ZLinkActorHandoffDispatch,
    admission?: ZLinkActorHandoffReplayAdmission
  ): Promise<void> {
    const handoff = this.active.get(actorId);
    if (handoff === undefined) return;
    await this.releaseHandoff(actorId, handoff, dispatch, admission);
  }

  /**
   * Restores a deferred hold as one durable FIFO prefix. The returned
   * admission means every held record is owned by the source/target Actor
   * queue, not that any handler has run.
   *
   * @internal
   */
  admitDeferredPrefix(
    actorId: string,
    queue: ZLinkActorHandoffPrefixQueue,
    preparation?: ZLinkActorHandoffReplayPreparation,
    start: Promise<void> = Promise.resolve()
  ): ZLinkActorHandoffPrefixAdmission {
    const handoff = this.active.get(actorId);
    if (handoff === undefined) return { terminal: Promise.resolve() };
    if (!handoff.deferredJoin) {
      throw new Error(`Actor '${actorId}' packet handoff was not started by a deferred Join.`);
    }
    return this.admitHandoffPrefix(actorId, handoff, queue, preparation, start);
  }

  /** @internal Restores a canceled relocation hold as one Actor FIFO prefix. */
  admitCanceledPrefix(
    actorId: string,
    queue: ZLinkActorHandoffPrefixQueue,
    preparation?: ZLinkActorHandoffReplayPreparation,
    start: Promise<void> = Promise.resolve()
  ): ZLinkActorHandoffPrefixAdmission {
    const handoff = this.active.get(actorId);
    if (handoff === undefined) return { terminal: Promise.resolve() };
    return this.admitHandoffPrefix(actorId, handoff, queue, preparation, start);
  }

  /** Installs a restored target's payload in the same owner used by local handoffs. */
  admitTransferredPrefix(
    actorId: string,
    objectGeneration: bigint,
    packets: readonly ZLinkActorHandoffPacket[],
    queue: ZLinkActorHandoffPrefixQueue,
    preparation: ZLinkActorHandoffReplayPreparation | undefined,
    start: Promise<void>,
    onResult: (
      packet: ZLinkActorHandoffPacket,
      result: ZLinkActorHandoffResult
    ) => Promise<void> | void
  ): ZLinkActorHandoffPrefixAdmission {
    if (!this.isProvisional(actorId)) this.beginProvisional(actorId, objectGeneration);
    const handoff = this.requireActive(actorId);
    if (handoff.oldGeneration !== objectGeneration) {
      throw new Error(`Actor '${actorId}' target handoff ObjectGeneration changed.`);
    }
    const reportResult = (
      packet: ZLinkActorHandoffPacket,
      result: ZLinkActorHandoffResult
    ): void => {
      const release = handoff.prefixRelease;
      const delivery = onResult(packet, result);
      if (release === undefined || delivery === undefined) return;
      // Result delivery belongs to the existing prefix terminal, outside the FIFO turn.
      release.inFlight += 1;
      void Promise.resolve(delivery).then(
        () => this.completePrefixBatch(actorId, handoff, release),
        (error: unknown) => {
          release.errors.push(error);
          this.completePrefixBatch(actorId, handoff, release);
        }
      );
    };
    // The captured and relayed source work precedes all target-local arrivals.
    const temporary = handoff.pending.splice(0);
    handoff.nextIndex = 0;
    for (const packet of packets) {
      handoff.pending.push({
        packet,
        origin: 'remote',
        resolve: (response) => {
          if (response !== RELOCATED_REQUEST_OWNED_BY_REQUESTER) {
            reportResult(packet, { index: packet.index, ok: true, response });
          }
        },
        reject: (error) => reportResult(packet, handoffFailure(packet.index, error))
      });
      handoff.nextIndex = Math.max(handoff.nextIndex, packet.index + 1);
      handoff.pendingBytes += packetBytes(packet);
    }
    for (const record of temporary) {
      record.packet = { ...record.packet, index: handoff.nextIndex++ };
      handoff.pending.push(record);
    }
    return this.admitHandoffPrefix(actorId, handoff, queue, preparation, start);
  }

  private admitHandoffPrefix(
    actorId: string,
    handoff: ActiveHandoff,
    queue: ZLinkActorHandoffPrefixQueue,
    preparation: ZLinkActorHandoffReplayPreparation | undefined,
    start: Promise<void>
  ): ZLinkActorHandoffPrefixAdmission {
    if (handoff.releaseTask !== undefined) {
      return { terminal: handoff.releaseTask };
    }
    handoff.phase = 'releasing';
    let resolveTerminal!: () => void;
    let rejectTerminal!: (reason: unknown) => void;
    const terminal = new Promise<void>((resolve, reject) => {
      resolveTerminal = resolve;
      rejectTerminal = reject;
    });
    const release: ActivePrefixRelease = {
      queue,
      preparation,
      start,
      startOpen: false,
      cursor: 0,
      inFlight: 0,
      errors: [],
      terminal,
      resolve: resolveTerminal,
      reject: rejectTerminal
    };
    handoff.prefixRelease = release;
    handoff.releaseTask = terminal;
    void start.then(
      () => {
        release.startOpen = true;
        this.finishPrefixReleaseIfIdle(actorId, handoff, release);
      },
      (error) => {
        release.startOpen = true;
        if (handoff.pending.length === 0) release.errors.push(error);
        this.finishPrefixReleaseIfIdle(actorId, handoff, release);
      }
    );
    try {
      this.admitPendingPrefix(actorId, handoff, release);
    } catch (error) {
      // The synchronous caller receives the admission error directly. Observe
      // the shared terminal as well so this path cannot create an unhandled
      // rejection before the relocation rollback reports the original error.
      void terminal.catch(() => undefined);
      this.finishPrefixReleaseIfIdle(actorId, handoff, release);
      throw error;
    }
    return { terminal };
  }

  private admitPendingPrefix(
    actorId: string,
    handoff: ActiveHandoff,
    release: ActivePrefixRelease
  ): void {
    if (release.cursor >= handoff.pending.length) return;
    const begin = release.cursor;
    const end = handoff.pending.length;
    const pending = handoff.pending.slice(begin, end);
    let admitted: ZLinkActorHandoffPrefixAdmission;
    try {
      admitted = release.queue(pending.map((record) => this.createPrefixRecord(record, release)));
    } catch (error) {
      this.failUnqueuedPrefix(handoff, release, error);
      throw error;
    }
    release.cursor = end;
    release.inFlight += 1;
    void admitted.terminal.then(
      () => this.completePrefixBatch(actorId, handoff, release),
      (error) => {
        release.errors.push(error);
        this.completePrefixBatch(actorId, handoff, release);
      }
    );
  }

  private createPrefixRecord(
    pending: PendingPacket,
    release: ActivePrefixRelease
  ): ZLinkActorHandoffPrefixRecord {
    let prepared: ZLinkActorHandoffPreparedReplayAdmission | undefined;
    const cancel = (): void => {
      prepared?.cancel();
      prepared = undefined;
    };
    return {
      onWithdrawable: (withdraw) => {
        pending.withdraw =
          pending.confirmation === undefined
            ? withdraw
            : () => pending.confirmation === undefined && withdraw();
      },
      reject: (error) => this.failReleasedPending(pending, error),
      preparation: {
        prepare: async (signal) => {
          try {
            await waitForHandoffReplayStart(release.start, signal);
            if (pending.confirmation !== undefined)
              await waitForHandoffReplayStart(pending.confirmation, signal);
            if (release.preparation !== undefined) {
              const next = await release.preparation(
                signal,
                pending.origin,
                packetBytes(pending.packet)
              );
              if (signal.aborted) {
                next.cancel();
                throw signal.reason;
              }
              prepared = next;
            }
          } catch (error) {
            if (!signal.aborted) this.failReleasedPending(pending, error);
            throw error;
          }
        },
        cancel
      },
      drain: async (replay) => {
        // The FIFO claim, rather than this prefix's eventual terminal,
        // ends the record's durable ownership and transfer capability.
        pending.withdraw = undefined;
        const admission =
          prepared === undefined
            ? undefined
            : <T>(operation: () => Promise<T>) => prepared!.run(operation);
        try {
          await this.replayReleasedPending(pending, replay, admission);
        } finally {
          cancel();
        }
      }
    };
  }

  private completePrefixBatch(
    actorId: string,
    handoff: ActiveHandoff,
    release: ActivePrefixRelease
  ): void {
    release.inFlight -= 1;
    if (release.inFlight === 0 && release.cursor < handoff.pending.length) {
      try {
        this.admitPendingPrefix(actorId, handoff, release);
      } catch {
        // admitPendingPrefix recorded the exact error and rejected every
        // request that never reached the Actor FIFO.
      }
    }
    this.finishPrefixReleaseIfIdle(actorId, handoff, release);
  }

  private finishPrefixReleaseIfIdle(
    actorId: string,
    handoff: ActiveHandoff,
    release: ActivePrefixRelease
  ): void {
    if (!release.startOpen || release.inFlight !== 0 || release.cursor !== handoff.pending.length)
      return;
    if (handoff.prefixRelease === release) handoff.prefixRelease = undefined;
    if (this.active.get(actorId) === handoff) this.active.delete(actorId);
    if (release.errors.length === 0) {
      release.resolve();
    } else if (release.errors.length === 1) {
      release.reject(release.errors[0]);
    } else {
      release.reject(
        new AggregateError(release.errors, `Actor '${actorId}' durable prefix replay failed.`)
      );
    }
  }

  private failUnqueuedPrefix(
    handoff: ActiveHandoff,
    release: ActivePrefixRelease,
    error: unknown
  ): void {
    release.errors.push(error);
    for (let index = release.cursor; index < handoff.pending.length; index += 1) {
      this.failReleasedPending(handoff.pending[index]!, error);
    }
    release.cursor = handoff.pending.length;
  }

  private async releaseHandoff(
    actorId: string,
    handoff: ActiveHandoff,
    replay: ZLinkActorHandoffDispatch | undefined,
    admission?: ZLinkActorHandoffReplayAdmission
  ): Promise<void> {
    if (handoff.releaseTask !== undefined) {
      await handoff.releaseTask;
      return;
    }
    // Keep the hold installed while each record obtains a fresh application
    // permit. Arrivals appended during an awaited replay remain behind the
    // frozen prefix, and the final active-map removal is atomic with observing
    // the drained tail. A shared task makes duplicate release callbacks join
    // the same drain instead of replaying a record twice.
    handoff.phase = 'releasing';
    const releaseTask = Promise.resolve().then(() =>
      this.replayReleasedBacklog(actorId, handoff, replay, admission)
    );
    handoff.releaseTask = releaseTask;
    await releaseTask;
  }

  private async replayReleasedBacklog(
    actorId: string,
    handoff: ActiveHandoff,
    replay: ZLinkActorHandoffDispatch | undefined,
    admission?: ZLinkActorHandoffReplayAdmission
  ): Promise<void> {
    try {
      if (handoff.pending.length === 0) return;
      if (replay === undefined) {
        const error = new Error(
          `Actor '${actorId}' provisional packet handoff has no replay target.`
        );
        for (const pending of handoff.pending) {
          this.failReleasedPending(pending, error);
        }
        throw error;
      }
      let cursor = 0;
      const oneWayErrors: unknown[] = [];
      while (cursor < handoff.pending.length) {
        const pending = handoff.pending[cursor++];
        try {
          await this.replayReleasedPending(pending, replay, admission);
        } catch (error) {
          oneWayErrors.push(error);
        }
      }
      if (oneWayErrors.length === 1) throw oneWayErrors[0];
      if (oneWayErrors.length > 1) {
        throw new AggregateError(oneWayErrors, `Actor '${actorId}' handoff replay failed.`);
      }
    } finally {
      if (this.active.get(actorId) === handoff) {
        this.active.delete(actorId);
      }
    }
  }

  private async replayReleasedPending(
    pending: PendingPacket,
    replay: ZLinkActorHandoffDispatch,
    admission?: ZLinkActorHandoffReplayAdmission
  ): Promise<void> {
    const dispatch = { entered: false };
    const results = await replayActorHandoffBacklog(
      [pending.packet],
      (parts, returnResponse, remoteBoundSessionTarget, fallbackActorRef) => {
        const operation = () => {
          dispatch.entered = true;
          return replay(parts, returnResponse, remoteBoundSessionTarget, fallbackActorRef);
        };
        return admission === undefined ? operation() : admission(operation);
      }
    );
    this.removeReplyRoute(pending.packet.source);
    const result = results[0]!;
    if (result.ok === true) {
      pending.resolve?.(result.response);
      return;
    }
    const error = handoffError(result, 'Actor provisional packet replay failed.');
    if (pending.reject !== undefined) {
      // A confirmed target send already reported its own failure once dispatch started.
      if (pending.targetIngress !== true || pending.packet.returnResponse || !dispatch.entered) {
        pending.reject(error);
      } else {
        pending.resolve?.(undefined);
      }
      return;
    }
    throw error;
  }

  private failReleasedPending(pending: PendingPacket, error: unknown): void {
    this.removeReplyRoute(pending.packet.source);
    pending.reject?.(error);
  }

  /**
   * Expired-owner terminal of a relocation (spec 28 §4.4): every pending
   * record without a terminal fails once with `reason`. The handoff stays
   * active, so the source never dispatches the Actor again.
   */
  failPending(actorId: string, reason: unknown): void {
    const handoff = this.active.get(actorId);
    if (handoff === undefined) return;
    for (const pending of handoff.pending.splice(0)) {
      if (
        pending.packet.index <= handoff.snapshotIndex &&
        pending.packet.messageFollowOrigin?.boundSession !== undefined &&
        pending.packet.source !== undefined
      ) {
        // Neither owner was confirmed. The original Core deadline still owns this request.
        this.removeReplyRoute(pending.packet.source);
        pending.resolve?.(RELOCATED_REQUEST_OWNED_BY_REQUESTER);
      } else {
        this.failReleasedPending(pending, reason);
      }
    }
    handoff.snapshotIndex = -1;
    handoff.pendingBytes = 0;
  }

  cancel(actorId: string, reason?: unknown): void {
    const handoff = this.active.get(actorId);
    if (handoff === undefined) return;
    if (handoff.phase === 'releasing') return;
    this.active.delete(actorId);
    const error = reason ?? new Error(`Actor '${actorId}' transfer was canceled.`);
    for (const pending of handoff.pending) this.failReleasedPending(pending, error);
  }

  capture(
    origin: ApplicationJobOrigin,
    actorId: string,
    parts: readonly Message[],
    returnResponse = false,
    remoteBoundSessionTarget?: ZLinkRemoteBoundSessionTarget,
    fallbackActorRef?: ActorRef,
    deadlineUnixMs?: number,
    messageFollowOrigin?: ZLinkMessageFollowOrigin,
    provisionalReplay?: ZLinkActorHandoffDispatch,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>,
    confirmTarget?: () => Promise<void>
  ): Promise<unknown> | undefined {
    let incomingContext = actorMessageFollowContext(fallbackActorRef);
    const originalDeadlineUnixMs =
      deadlineUnixMs ?? incomingContext?.deadlineUnixMs ?? packetDeadlineUnixMs(parts);
    const followRoute = this.findMessageFollowRoute(
      actorId,
      incomingContext,
      messageFollowOrigin?.target
    );
    // An exact departed tenure belongs to its committed route, even while the
    // same Actor incarnation is performing a later Join on this node.
    const handoff = followRoute === undefined ? this.active.get(actorId) : undefined;
    if (confirmTarget !== undefined && handoff === undefined) return undefined;
    if (
      incomingContext === undefined &&
      followRoute !== undefined &&
      messageFollowOrigin?.target !== undefined
    ) {
      incomingContext = this.createInitialIngressContext(
        followRoute.sourceOwner,
        messageFollowOrigin.target.actor.generation,
        parts,
        returnResponse,
        originalDeadlineUnixMs,
        messageFollowOrigin
      );
    }
    if (handoff !== undefined) {
      if (
        handoff.phase === 'releasing' &&
        handoff.prefixRelease !== undefined &&
        handoff.prefixRelease.startOpen &&
        handoff.pending.at(-1)?.withdraw === undefined
      )
        return undefined;
      if (parts.length < 2) return Promise.resolve(undefined);
      if (
        handoff.connectionBoundSealed &&
        !returnResponse &&
        (remoteBoundSessionTarget !== undefined || messageFollowOrigin?.boundSession !== undefined)
      ) {
        // The Session route seal already fixed the accepted high water. A
        // send whose lifetime is only the Session connection can no longer
        // drain here and must never enter the durable frozen journal, so the
        // Session owner keeps redelivery ownership of it.
        return Promise.reject(actorMoving(actorId));
      }
      if (handoff.phase === 'provisional' && handoff.replay === undefined) {
        handoff.replay = provisionalReplay;
      }
      const context =
        incomingContext ??
        this.createInitialIngressContext(
          handoff.sourceOwner,
          handoff.oldGeneration,
          parts,
          returnResponse,
          originalDeadlineUnixMs,
          messageFollowOrigin
        );
      try {
        this.validateContext(actorId, context, parts, returnResponse, fallbackActorRef);
        // Accepted handoff retains its original deadline; Message Follow uses a local relay window.
        if (context.deadlineUnixMs !== undefined && Date.now() >= context.deadlineUnixMs) {
          throw actorDeadlineExceeded(actorId);
        }
      } catch (error) {
        return Promise.reject(error);
      }
      const packet = encodePacket(
        handoff.nextIndex++,
        parts,
        returnResponse,
        remoteBoundSessionTarget,
        fallbackActorRef,
        context,
        messageFollowOrigin,
        requestOperation
      );
      handoff.pendingBytes += packetBytes(packet);
      this.options.onMarker?.('handoff_backlog', actorId, packet.index);
      if (returnResponse) {
        this.reportRequestFrame(actorId, packet);
      }
      if (!returnResponse && confirmTarget === undefined) {
        handoff.pending.push({ packet, origin });
        // The durable handoff now owns this record. Return the ingress permit
        // before waiting for a later replay, which must acquire its own fresh
        // application-job permit.
        releaseApplicationJobPermitForDurableHandoff();
        if (handoff.prefixRelease !== undefined) {
          try {
            this.admitPendingPrefix(actorId, handoff, handoff.prefixRelease);
          } catch (error) {
            this.finishPrefixReleaseIfIdle(actorId, handoff, handoff.prefixRelease);
            return Promise.reject(error);
          }
        }
        return Promise.resolve(undefined);
      }
      const result = new Promise((resolve, reject) => {
        if (confirmTarget !== undefined) {
          const pending: PendingPacket = { packet, origin, targetIngress: true, resolve, reject };
          handoff.pending.push(pending);
          // The pending slot already owns its position. Store and request-source
          // I/O run outside the Actor FIFO, even if activation is still sealed.
          const confirmation = Promise.resolve()
            .then(confirmTarget)
            .then(() => {
              const source = originalHandoffRequestSource(messageFollowOrigin);
              if (returnResponse && source !== undefined) Object.assign(pending.packet, { source });
              onAdmitted?.();
              pending.confirmation = undefined;
            });
          pending.confirmation = confirmation;
          void confirmation.catch(reject);
          return;
        }
        const original = originalHandoffRequestSource(messageFollowOrigin);
        const source =
          original ??
          this.captureRequestSource(
            handoff.sourceEvidence,
            requestOperation?.id ?? this.requests.registry.allocateId()
          );
        const requestPacket = { ...packet, source };
        if (original !== undefined) {
          handoff.pending.push({ packet: requestPacket, origin, resolve, reject });
          return;
        }
        const route: ReplyRoute = {
          actorId,
          operationId: requestPacket.messageFollowContext.operationId,
          source,
          sourceEvidence: handoff.sourceEvidence,
          sourceOwner: handoff.sourceOwner,
          resolve,
          reject
        };
        if (requestOperation !== undefined) {
          const settle = (finish: () => void) => {
            if (this.replyRoutes.get(source.replyRouteId) !== route) return;
            this.removeReplyRoute(source);
            finish();
          };
          void requestOperation.promise.then(
            (value) => settle(() => route.resolve(value)),
            (error) => settle(() => route.reject(error))
          );
        } else if (context.deadlineUnixMs !== undefined) {
          route.deadline = scheduleDeadline(
            () => {
              this.removeReplyRoute(source);
              route.reject(actorDeadlineExceeded(actorId));
            },
            Math.max(0, context.deadlineUnixMs - Date.now())
          );
          route.deadline.unref();
        } else {
          route.deadline = scheduleDeadline(() => {
            this.removeReplyRoute(source);
            route.reject(actorLocationStale(actorId));
          }, RELOCATION_REPLY_RETENTION_MS);
          route.deadline.unref();
        }
        this.replyRoutes.set(source.replyRouteId, route);
        handoff.pending.push({
          packet: requestPacket,
          origin,
          resolve,
          reject
        });
      });
      releaseApplicationJobPermitForDurableHandoff();
      if (confirmTarget === undefined) onAdmitted?.();
      if (handoff.prefixRelease !== undefined) {
        try {
          this.admitPendingPrefix(actorId, handoff, handoff.prefixRelease);
        } catch {
          // failUnqueuedPrefix rejected this request with the exact queue
          // admission error and finish below closes the shared release.
          this.finishPrefixReleaseIfIdle(actorId, handoff, handoff.prefixRelease);
        }
      }
      return result;
    }

    const staleGeneration = fallbackActorRef?.objectGeneration;
    if (
      fallbackActorRef !== undefined &&
      this.options.isCurrentActorRef?.(actorId, fallbackActorRef) === true
    ) {
      if (incomingContext !== undefined) {
        this.validateContext(actorId, incomingContext, parts, returnResponse, fallbackActorRef);
        const currentFence = this.options.currentOwnerFence?.(actorId);
        if (
          currentFence !== undefined &&
          !messageFollowOwnerFencesEqual(incomingContext.targetOwner, currentFence)
        ) {
          // A relocation round trip (A→B→A) keeps the ObjectGeneration, so a
          // context resolved against a departed tenure still addresses this
          // node while the current tenure holds strictly newer authority
          // fences. The departed fence keeps its exact-fence Message Follow
          // chain: relay through it instead of a terminal stale verdict.
          if (followRoute !== undefined) {
            if (performance.now() >= followRoute.expiresAt) {
              this.removeMessageFollowRoute(followRoute);
              this.options.onMarker?.('message_follow_rejected', actorId);
              return Promise.reject(actorLocationStale(actorId));
            }
            const packet = encodePacket(
              0,
              parts,
              returnResponse,
              remoteBoundSessionTarget,
              fallbackActorRef,
              incomingContext,
              messageFollowOrigin,
              requestOperation
            );
            return this.enqueueMessageFollow(followRoute, actorId, packet, onAdmitted);
          }
          this.options.onMarker?.('message_follow_rejected', actorId);
          return Promise.reject(actorLocationStale(actorId));
        }
      }
      return undefined;
    }
    if (
      incomingContext === undefined &&
      fallbackActorRef !== undefined &&
      this.hasMessageFollowRouteForStaleRef(actorId, fallbackActorRef)
    ) {
      this.options.onMarker?.('message_follow_rejected', actorId);
      return Promise.reject(actorLocationStale(actorId));
    }
    if (
      followRoute === undefined &&
      staleGeneration !== undefined &&
      this.staleGenerations.get(actorId)?.has(staleGeneration) === true &&
      fallbackActorRef !== undefined &&
      this.isKnownStaleRef(actorId, fallbackActorRef)
    ) {
      this.options.onMarker?.('message_follow_expired', actorId);
      return Promise.reject(actorLocationStale(actorId));
    }
    if (followRoute === undefined) {
      if (fallbackActorRef !== undefined && this.isKnownStaleRef(actorId, fallbackActorRef)) {
        this.options.onMarker?.('message_follow_rejected', actorId);
        return Promise.reject(actorLocationStale(actorId));
      }
      return undefined;
    }
    if (performance.now() >= followRoute.expiresAt) {
      this.removeMessageFollowRoute(followRoute);
      this.options.onMarker?.('message_follow_rejected', actorId);
      return Promise.reject(actorLocationStale(actorId));
    }
    if (incomingContext === undefined) {
      this.options.onMarker?.('message_follow_rejected', actorId);
      return Promise.reject(actorLocationStale(actorId));
    }
    const context = incomingContext;
    try {
      this.validateContext(actorId, context, parts, returnResponse, fallbackActorRef);
    } catch (error) {
      return Promise.reject(error);
    }
    const packet = encodePacket(
      0,
      parts,
      returnResponse,
      remoteBoundSessionTarget,
      fallbackActorRef,
      context,
      messageFollowOrigin,
      requestOperation
    );
    return this.enqueueMessageFollow(followRoute, actorId, packet, onAdmitted);
  }

  snapshot(actorId: string): readonly ZLinkActorHandoffPacket[] {
    const handoff = this.requireActive(actorId);
    handoff.snapshotIndex = handoff.pending.length - 1;
    return handoff.pending.map((entry) => entry.packet);
  }

  /**
   * Freezes the post-capture ingress segment immediately before the caller
   * appends the one-way cutover on the same relocation lane. Records returned
   * here become part of the transferred prefix and are therefore excluded
   * from the later Message Follow tail.
   */
  takeRelocationRelay(actorId: string): readonly ZLinkActorHandoffPacket[] {
    const handoff = this.requireActive(actorId);
    const first = handoff.snapshotIndex + 1;
    handoff.snapshotIndex = handoff.pending.length - 1;
    return handoff.pending.slice(first).map((entry) => entry.packet);
  }

  complete(
    actorId: string,
    target: ZLinkSpotRouteTarget,
    targetActorRef: ActorRef,
    results: readonly ZLinkActorHandoffResult[],
    targetOwnerFence: ZLinkActorMessageFollowOwnerFence | null
  ): void {
    const handoff = this.requireActive(actorId);
    const committedTargetOwner =
      targetOwnerFence === null ? null : requireExactTargetOwnerFence(actorId, targetOwnerFence);
    this.active.delete(actorId);
    const byIndex = new Map(results.map((result) => [result.index, result]));
    for (let i = 0; i <= handoff.snapshotIndex; i++) {
      const pending = handoff.pending[i];
      if (pending.packet.messageFollowOrigin?.requestSource !== undefined) {
        pending.packet.messageFollowOrigin.acknowledgeBoundRequest?.();
        pending.resolve?.(RELOCATED_REQUEST_OWNED_BY_REQUESTER);
        continue;
      }
      if (pending.packet.source !== undefined) continue;
      const result = byIndex.get(pending.packet.index);
      if (result?.ok === false) {
        pending.reject?.(new Error(result.error ?? 'Actor handoff replay failed.'));
      } else if (result === undefined && pending.resolve !== undefined) {
        pending.reject?.(
          new Error(`Actor handoff reply '${pending.packet.index}' was not returned by the target.`)
        );
      } else {
        pending.resolve?.(result?.response);
      }
    }

    // Location runtime §10: a later owner has no source-local Follow route for the tail.
    if (committedTargetOwner === null) {
      const unavailable = actorLocationStale(actorId);
      for (let i = handoff.snapshotIndex + 1; i < handoff.pending.length; i++) {
        this.failReleasedPending(handoff.pending[i], unavailable);
      }
      return;
    }

    const followRoute = this.installMessageFollowRoute(
      actorId,
      handoff.oldGeneration,
      handoff.oldNodeRid,
      handoff.oldNodeRidHex,
      handoff.sourceOwner,
      committedTargetOwner,
      targetActorRef
    );
    for (const pending of handoff.pending) {
      const route = this.replyRouteForSource(pending.packet.source);
      if (route !== undefined) {
        route.targetNodeRid = target.targetNodeRid;
        route.targetAuthorityOwnerGeneration = BigInt(
          committedTargetOwner.authorityOwnerGeneration
        );
      }
    }
    for (let i = handoff.snapshotIndex + 1; i < handoff.pending.length; i++) {
      const pending = handoff.pending[i];
      this.removeReplyRoute(pending.packet.source);
      void this.enqueueMessageFollow(followRoute, actorId, pending.packet).then(
        (value) => {
          pending.resolve?.(value);
        },
        (error) => {
          pending.reject?.(error);
        }
      );
    }
  }

  /** Settles once every record these Actors' Message Follow routes hold now has ended. */
  async whenMessageFollowSettled(actorIds: Iterable<string>): Promise<void> {
    const tails: Promise<void>[] = [];
    for (const actorId of actorIds)
      for (const owners of this.messageFollowRoutes.get(actorId)?.values() ?? [])
        for (const route of owners.values()) tails.push(route.tail);
    await Promise.all(tails);
  }

  messageFollowCount(actorId?: string): number {
    let count = 0;
    if (actorId === undefined) {
      for (const id of this.messageFollowRoutes.keys()) count += this.messageFollowCount(id);
    } else {
      const routes = this.messageFollowRoutes.get(actorId);
      if (routes !== undefined) {
        for (const owners of routes.values()) count += owners.size;
      }
    }
    return count;
  }

  pendingCount(actorId: string): number {
    return this.active.get(actorId)?.pending.length ?? 0;
  }

  isKnownStale(actor: ActorRef): boolean {
    return (
      !this.messageFollowRoutes.has(actor.actorId) &&
      this.options.isCurrentActorRef?.(actor.actorId, actor) !== true &&
      this.isKnownStaleRef(actor.actorId, actor)
    );
  }

  recordStaleFailure(actorId: string): void {
    this.options.onMarker?.('message_follow_rejected', actorId);
  }

  acceptRelocatedTerminal(
    actorId: string,
    packet: ZLinkActorHandoffPacket,
    result: ZLinkActorHandoffResult,
    sourceNodeRid: RoutingId,
    targetAuthorityOwnerGeneration: bigint | undefined
  ): ZLinkActorHandoffTerminalAck {
    const source = packet.source;
    if (source === undefined || source.replyRouteId.length === 0) return 'notAcknowledged';
    const route = this.replyRoutes.get(source.replyRouteId);
    if (
      route === undefined ||
      packet.messageFollowContext.objectGeneration !==
        route.sourceEvidence.objectGeneration.toString() ||
      !messageFollowOwnerFencesEqual(packet.messageFollowContext.targetOwner, route.sourceOwner)
    ) {
      return 'notAcknowledged';
    }
    return this.acceptRelocatedTerminalRelay(
      packet.messageFollowContext.operationId,
      source.replyRouteId,
      source,
      () => result,
      sourceNodeRid,
      targetAuthorityOwnerGeneration,
      actorId
    );
  }

  acceptRelocatedTerminalRelay(
    operationId: string,
    replyRouteId: string,
    source: ZLinkActorHandoffRequestSource | undefined,
    readResult: () => ZLinkActorHandoffResult,
    sourceNodeRid: RoutingId,
    targetAuthorityOwnerGeneration: bigint | undefined,
    actorId?: string
  ): ZLinkActorHandoffTerminalAck {
    const route = this.replyRoutes.get(replyRouteId);
    if (route === undefined || route.operationId !== operationId) {
      return source === undefined ? 'alreadyTerminal' : 'notAcknowledged';
    }
    const exactSource = source ?? route.source;
    if (
      !requestSourcesEqual(route.source, exactSource) ||
      (actorId !== undefined && route.actorId !== actorId) ||
      route.targetNodeRid === undefined ||
      !routingIdsEqual(route.targetNodeRid, sourceNodeRid) ||
      route.targetAuthorityOwnerGeneration === undefined ||
      (targetAuthorityOwnerGeneration !== undefined &&
        route.targetAuthorityOwnerGeneration !== targetAuthorityOwnerGeneration)
    ) {
      return 'notAcknowledged';
    }
    try {
      if (this.options.validateReplySource(route.sourceEvidence) !== true) {
        return 'notAcknowledged';
      }
    } catch {
      return 'notAcknowledged';
    }
    const result = readResult();
    this.removeReplyRoute(route.source);
    if (result.ok) {
      route.resolve(result.response);
    } else if (result.errorKind === ZLinkFrameworkInternalErrorKind.DeadlineExceeded) {
      route.reject(actorDeadlineExceeded(route.actorId));
    } else {
      route.reject(handoffError(result, 'Actor handoff replay failed.'));
    }
    return 'terminalReceived';
  }

  private captureRequestSource(
    source: ReplySourceEvidence,
    replyRouteId: bigint
  ): ZLinkActorHandoffRequestSource {
    return {
      ownerId: source.ownerId,
      ownerLeaseGeneration: source.ownerLeaseGeneration.toString(),
      nodeRid: source.nodeRid,
      nodeGeneration: source.nodeGeneration.toString(),
      replyRouteId: replyRouteId.toString()
    };
  }

  private replyRouteForSource(
    source: ZLinkActorHandoffRequestSource | undefined
  ): ReplyRoute | undefined {
    if (source === undefined) return undefined;
    const route = this.replyRoutes.get(source.replyRouteId);
    return route?.source === source ? route : undefined;
  }

  private removeReplyRoute(source: ZLinkActorHandoffRequestSource | undefined): void {
    const route = this.replyRouteForSource(source);
    if (route === undefined) return;
    if (route.deadline !== undefined) route.deadline.cancel();
    this.replyRoutes.delete(route.source.replyRouteId);
  }

  private reportRequestFrame(actorId: string, packet: ZLinkActorHandoffPacket): void {
    try {
      const header = decodeStreamHeader(Buffer.from(packet.header, 'base64'));
      this.options.onRequestFrame?.(actorId, packet.index, header.requestSeq, header.flags);
    } catch {
      // Evidence collection must not change how a malformed packet is replayed and rejected.
    }
  }

  private requireActive(actorId: string): ActiveHandoff {
    const handoff = this.active.get(actorId);
    if (handoff === undefined)
      throw new Error(`Actor '${actorId}' does not have an active packet handoff.`);
    return handoff;
  }

  private installMessageFollowRoute(
    actorId: string,
    oldGeneration: bigint,
    oldNodeRid: string | undefined,
    oldNodeRidHex: string | undefined,
    sourceOwner: ZLinkActorMessageFollowOwnerFence,
    targetOwner: ZLinkActorMessageFollowOwnerFence,
    targetActorRef: ActorRef
  ): MessageFollowRoute {
    const departedAuthorityOwnerGeneration = BigInt(sourceOwner.authorityOwnerGeneration);
    let stale = this.staleGenerations.get(actorId);
    if (stale === undefined) {
      stale = new Map();
      this.staleGenerations.set(actorId, stale);
    }
    const recordedGeneration = stale.get(oldGeneration);
    if (recordedGeneration === undefined || recordedGeneration < departedAuthorityOwnerGeneration) {
      stale.set(oldGeneration, departedAuthorityOwnerGeneration);
    }
    if (oldNodeRid !== undefined) {
      let refs = this.staleActorRefs.get(actorId);
      if (refs === undefined) {
        refs = new Map();
        this.staleActorRefs.set(actorId, refs);
      }
      const exactRefKey = actorRefEvidenceKey(oldNodeRid, oldNodeRidHex, oldGeneration);
      const recordedRef = refs.get(exactRefKey);
      if (recordedRef === undefined || recordedRef < departedAuthorityOwnerGeneration) {
        refs.set(exactRefKey, departedAuthorityOwnerGeneration);
      }
    }
    const key = messageFollowRouteKey(
      oldGeneration,
      sourceOwner.nodeRidHex ?? encodeRoutingIdStorageHex(sourceOwner.nodeRid),
      sourceOwner.nodeGeneration,
      sourceOwner.authorityOwnerGeneration,
      sourceOwner.ownerLeaseGeneration
    );
    let routes = this.messageFollowRoutes.get(actorId);
    if (routes === undefined) {
      routes = new Map();
      this.messageFollowRoutes.set(actorId, routes);
    }
    let owners = routes.get(key);
    if (owners === undefined) {
      owners = new Map();
      routes.set(key, owners);
    }
    const previous = owners.get(sourceOwner.ownerId);
    if (previous !== undefined) previous.deadline.cancel();
    const suppressionFence = actorMessageFollowSuppressionFence(
      actorId,
      oldGeneration,
      sourceOwner,
      targetOwner
    );
    const expiresAt = performance.now() + this.messageFollowDurationMs;
    const entry = {
      key,
      oldGeneration,
      oldNodeRid,
      oldNodeRidHex,
      sourceOwner,
      targetOwner,
      targetActorRef,
      suppressionFence,
      expiresAt,
      deadline: undefined as unknown as ReturnType<typeof scheduleDeadline>,
      tail: Promise.resolve(),
      queuedMessages: 0,
      queuedBytes: 0,
      operations: new Map()
    };
    entry.deadline = scheduleDeadline(
      () => this.removeMessageFollowRoute(entry),
      this.messageFollowDurationMs
    );
    entry.deadline.unref();
    if (previous === undefined) {
      this.messageFollowSuppression.retainRoute(suppressionFence);
    } else {
      this.messageFollowSuppression.replaceRoute(previous.suppressionFence, suppressionFence);
    }
    owners.set(sourceOwner.ownerId, entry);
    this.options.onMarker?.('message_follow_registered', actorId, this.messageFollowDurationMs);
    return entry;
  }

  private removeMessageFollowRoute(entry: MessageFollowRoute): void {
    const actorId = entry.targetActorRef.actorId;
    const routes = this.messageFollowRoutes.get(actorId);
    if (routes === undefined) return;
    const owners = routes.get(entry.key);
    if (owners?.get(entry.sourceOwner.ownerId) !== entry) return;
    entry.deadline.cancel();
    owners.delete(entry.sourceOwner.ownerId);
    if (owners.size === 0) routes.delete(entry.key);
    if (routes.size === 0) this.messageFollowRoutes.delete(actorId);
    this.messageFollowSuppression.expireRoute(entry.suppressionFence);
    this.pruneStaleTenureRecords(entry);
    this.options.onMarker?.('message_follow_route_removed', entry.targetActorRef.actorId);
  }

  /**
   * Stale-tenure records must outlive only the Message Follow window of the
   * departure that wrote them. A later departure of the same
   * (nodeRid, objectGeneration) re-records a newer authority generation, so a
   * record is removed only while it still belongs to this route's departure.
   */
  private pruneStaleTenureRecords(entry: MessageFollowRoute): void {
    const actorId = entry.targetActorRef.actorId;
    const departedAuthorityOwnerGeneration = BigInt(entry.sourceOwner.authorityOwnerGeneration);
    const stale = this.staleGenerations.get(actorId);
    if (stale !== undefined) {
      const recordedGeneration = stale.get(entry.oldGeneration);
      if (
        recordedGeneration !== undefined &&
        recordedGeneration <= departedAuthorityOwnerGeneration
      ) {
        stale.delete(entry.oldGeneration);
      }
      if (stale.size === 0) this.staleGenerations.delete(actorId);
    }
    if (entry.oldNodeRid === undefined) return;
    const refs = this.staleActorRefs.get(actorId);
    if (refs === undefined) return;
    const refKey = actorRefEvidenceKey(entry.oldNodeRid, entry.oldNodeRidHex, entry.oldGeneration);
    const recordedRef = refs.get(refKey);
    if (recordedRef !== undefined && recordedRef <= departedAuthorityOwnerGeneration) {
      refs.delete(refKey);
    }
    if (refs.size === 0) this.staleActorRefs.delete(actorId);
  }

  private findMessageFollowRoute(
    actorId: string,
    context: ZLinkActorMessageFollowContext | undefined,
    nativeTarget?: ServiceActorRouteFence
  ): MessageFollowRoute | undefined {
    const routes = this.messageFollowRoutes.get(actorId);
    if (routes === undefined) return undefined;
    if (context === undefined) {
      if (nativeTarget === undefined || nativeTarget.actor.actorId !== actorId) return undefined;
      return routes
        .get(
          messageFollowRouteKey(
            nativeTarget.actor.generation,
            encodeRoutingIdStorageHex(nativeTarget.actor.nodeRid),
            nativeTarget.targetNodeGeneration,
            nativeTarget.authorityOwnerGeneration,
            nativeTarget.ownerLeaseGeneration
          )
        )
        ?.values()
        .next().value;
    }
    const owner = context.targetOwner;
    return routes
      .get(
        messageFollowRouteKey(
          BigInt(context.objectGeneration),
          owner.nodeRidHex ?? encodeRoutingIdStorageHex(owner.nodeRid),
          owner.nodeGeneration,
          owner.authorityOwnerGeneration,
          owner.ownerLeaseGeneration
        )
      )
      ?.get(owner.ownerId);
  }

  private hasMessageFollowRouteForStaleRef(actorId: string, actorRef: ActorRef): boolean {
    const routes = this.messageFollowRoutes.get(actorId);
    if (routes === undefined) return false;
    for (const owners of routes.values()) {
      for (const route of owners.values()) {
        if (
          actorRef.objectGeneration === route.oldGeneration &&
          (route.oldNodeRid === undefined ||
            routingIdsEqual(actorRef.nodeRid, messageFollowOwnerNodeRid(route.sourceOwner)))
        )
          return true;
      }
    }
    return false;
  }

  private createInitialIngressContext(
    sourceOwner: ZLinkActorMessageFollowOwnerFence,
    generation: bigint,
    parts: readonly Message[],
    request: boolean,
    deadlineUnixMs?: number,
    origin?: ZLinkMessageFollowOrigin
  ): ZLinkActorMessageFollowContext {
    // Native ingress has already validated this fence. A target hold can start
    // before the Actor's committed owner generation is published locally.
    const acceptedOwner =
      origin?.target?.actor.generation === generation &&
      origin.target.authorityOwnerGeneration.toString() !== sourceOwner.authorityOwnerGeneration
        ? ownerFence({
            ...sourceOwner,
            meshName: sourceOwner.meshName,
            authorityOwnerGeneration: origin.target.authorityOwnerGeneration
          })
        : sourceOwner;
    let operationId: string;
    if (origin === undefined) {
      operationId = createMessageFollowId();
    } else {
      const bytes = Buffer.allocUnsafe(OPERATION_IDENTITY_BYTES);
      bytes.writeBigUInt64BE(BigInt.asUintN(UINT64_BYTES * 8, origin.originalOperation.high));
      bytes.writeBigUInt64BE(
        BigInt.asUintN(UINT64_BYTES * 8, origin.originalOperation.low),
        UINT64_BYTES
      );
      operationId = bytes.toString('hex');
    }
    return Object.freeze({
      operationId,
      objectGeneration: generation.toString(),
      sourceOwner: acceptedOwner,
      targetOwner: acceptedOwner,
      deadlineUnixMs,
      correlationId: request ? createMessageFollowId() : undefined,
      replyRouteId: request
        ? origin === undefined
          ? createMessageFollowId()
          : operationId
        : undefined,
      request,
      hopCount: 0,
      visitedOwners: Object.freeze([messageFollowOwnerFenceKey(acceptedOwner)]),
      payloadChecksumSha256: actorMessageFollowPayloadChecksum(parts)
    });
  }

  private validateContext(
    actorId: string,
    context: ZLinkActorMessageFollowContext,
    parts: readonly Message[],
    request: boolean,
    actorRef?: ActorRef
  ): void {
    if (
      actorRef !== undefined &&
      context.objectGeneration !== actorRef.objectGeneration.toString()
    ) {
      throw actorGenerationStale(actorId);
    }
    if (context.objectGeneration === '0' || context.request !== request) {
      throw actorLocationStale(actorId);
    }
    verifyActorMessageFollowPayload(context, parts);
  }

  private isKnownStaleRef(actorId: string, actor: ActorRef): boolean {
    const physicalRefs = this.staleActorRefs.get(actorId);
    if (physicalRefs !== undefined) {
      const departedAuthorityOwnerGeneration = physicalRefs.get(
        actorRefKey(actor.nodeRid, actor.objectGeneration)
      );
      return (
        departedAuthorityOwnerGeneration !== undefined &&
        !this.isNewerTenureRef(actorId, actor, departedAuthorityOwnerGeneration)
      );
    }
    const departedAuthorityOwnerGeneration = this.staleGenerations
      .get(actorId)
      ?.get(actor.objectGeneration);
    return (
      departedAuthorityOwnerGeneration !== undefined &&
      !this.isNewerTenureRef(actorId, actor, departedAuthorityOwnerGeneration) &&
      this.options.isStaleActorRef?.(actorId, actor) === true
    );
  }

  /**
   * The stale record captures the departing tenure's full fence. A ref whose
   * authority fence is strictly newer than the recorded departure addresses a
   * returning tenure (A→B→A keeps the ObjectGeneration), never the departed
   * one, so it must not match the stale record.
   */
  private isNewerTenureRef(
    actorId: string,
    actor: ActorRef,
    departedAuthorityOwnerGeneration: bigint
  ): boolean {
    const tenure = this.tenureAuthorityOwnerGeneration(actorId, actor);
    return tenure !== undefined && tenure > departedAuthorityOwnerGeneration;
  }

  private tenureAuthorityOwnerGeneration(actorId: string, actor: ActorRef): bigint | undefined {
    const context = actorMessageFollowContext(actor);
    if (context !== undefined) {
      return BigInt(context.targetOwner.authorityOwnerGeneration);
    }
    const current = this.options.currentOwnerFence?.(actorId);
    if (
      current !== undefined &&
      routingIdsEqual(messageFollowOwnerNodeRid(current), actor.nodeRid)
    ) {
      return BigInt(current.authorityOwnerGeneration);
    }
    return undefined;
  }

  private enqueueMessageFollow(
    entry: MessageFollowRoute,
    actorId: string,
    packet: ZLinkActorHandoffPacket,
    onAdmitted?: () => void
  ): Promise<unknown> {
    const context = packet.messageFollowContext;
    const duplicate = entry.operations.get(context.operationId);
    if (duplicate !== undefined) {
      if (
        duplicate.checksum !== context.payloadChecksumSha256 ||
        duplicate.request !== context.request ||
        duplicate.replyRouteId !== context.replyRouteId
      ) {
        this.options.onMarker?.('message_follow_rejected', actorId);
        return Promise.reject(actorLocationStale(actorId));
      }
      onAdmitted?.();
      return duplicate.result;
    }
    const bytes = packetBytes(packet);
    if (
      context.hopCount + (packet.messageFollowOrigin?.hopCount ?? 0) >=
      ZLINK_MESSAGE_FOLLOW_MAX_HOPS
    ) {
      this.options.onMarker?.('message_follow_rejected', actorId);
      return Promise.reject(actorLocationStale(actorId));
    }
    entry.queuedMessages++;
    entry.queuedBytes += bytes;
    let resolve!: (value: unknown) => void;
    let reject!: (reason: unknown) => void;
    const result = new Promise<unknown>((done, fail) => {
      resolve = done;
      reject = fail;
    });
    entry.operations.set(context.operationId, {
      checksum: context.payloadChecksumSha256,
      request: context.request,
      replyRouteId: context.replyRouteId,
      result
    });
    packet.requestOperation?.setFailureDispatcher(reject);
    onAdmitted?.();
    entry.tail = entry.tail.then(async () => {
      try {
        if (packet.requestOperation !== undefined && !packet.requestOperation.isPending()) {
          resolve(await packet.requestOperation.promise);
        } else {
          await this.relayMessageFollow(actorId, entry, packet, resolve, reject);
        }
        await result;
      } catch (error) {
        this.options.onMarker?.('message_follow_rejected', actorId);
        reject(error);
      } finally {
        packet.requestOperation?.clearFailureDispatcher(reject);
        delete packet.requestOperation;
        entry.queuedMessages--;
        entry.queuedBytes -= bytes;
      }
    });
    return result;
  }

  private async relayMessageFollow(
    actorId: string,
    entry: MessageFollowRoute,
    packet: ZLinkActorHandoffPacket,
    resolve: (value: unknown) => void,
    reject: (reason: unknown) => void
  ): Promise<void> {
    const { targetActorRef, sourceOwner, targetOwner } = entry;
    const context = packet.messageFollowContext;
    if (
      BigInt(targetOwner.authorityOwnerGeneration) <= BigInt(sourceOwner.authorityOwnerGeneration)
    ) {
      throw actorLocationStale(actorId);
    }
    let advanced: ZLinkActorMessageFollowContext;
    try {
      advanced = advanceActorMessageFollowContext(context, sourceOwner, targetOwner);
    } catch {
      throw actorLocationStale(actorId);
    }
    const route: ServiceActorRouteFence = {
      actor: {
        actorId,
        generation: targetActorRef.objectGeneration,
        nodeRid: targetActorRef.nodeRid
      },
      targetNodeGeneration: BigInt(targetOwner.nodeGeneration),
      authorityOwnerGeneration: BigInt(targetOwner.authorityOwnerGeneration),
      ownerLeaseGeneration: BigInt(targetOwner.ownerLeaseGeneration)
    };
    const parts = [Buffer.from(packet.header, 'base64'), Buffer.from(packet.payload, 'base64')];
    const operation = Buffer.from(advanced.operationId, 'hex');
    const wire = {
      operation: {
        high: operation.readBigUInt64BE(0),
        low: operation.readBigUInt64BE(UINT64_BYTES)
      },
      hopCount: advanced.hopCount + (packet.messageFollowOrigin?.hopCount ?? 0),
      boundSession: packet.messageFollowOrigin?.boundSession
    };
    if (!packet.returnResponse) {
      await this.options.relayMessageFollow(targetActorRef, route, parts, {
        ...wire,
        kind: 'actorSend'
      });
      await this.messageFollowRelayed(actorId, entry, packet, {
        ...advanced,
        hopCount: wire.hopCount
      });
      resolve(undefined);
      return;
    }
    const timeoutMs = this.options.requestTimeoutMs;
    const requestOperation = packet.requestOperation ?? this.requests.begin(timeoutMs);
    if (packet.requestOperation === undefined) {
      // The existing business result delivers failures from this entry alias.
      void requestOperation.promise.catch(() => {});
      requestOperation.setFailureDispatcher(reject);
    }
    if (!requestOperation.isPending()) {
      resolve(await requestOperation.promise);
      return;
    }
    const relay = this.options.relayMessageFollow(
      targetActorRef,
      route,
      parts,
      { ...wire, kind: 'actorRequest', deadlineUnixMs: packet.messageFollowOrigin?.deadlineUnixMs },
      requestOperation
    );
    void relay
      .then(async (response) => {
        requestOperation.clearFailureDispatcher(reject);
        if (!requestOperation.isPending()) return;
        await this.messageFollowRelayed(actorId, entry, packet, {
          ...advanced,
          hopCount: wire.hopCount
        });
        if (packet.requestOperation === undefined) requestOperation.complete(response);
        if (response === RELOCATED_REQUEST_OWNED_BY_REQUESTER) {
          packet.messageFollowOrigin?.acknowledgeBoundRequest?.();
        }
        resolve(response);
      })
      .catch((error) => {
        requestOperation.clearFailureDispatcher(reject);
        if (packet.requestOperation === undefined) requestOperation.fail(error);
        reject(error);
      });
  }

  private async messageFollowRelayed(
    actorId: string,
    entry: MessageFollowRoute,
    packet: ZLinkActorHandoffPacket,
    context: ZLinkActorMessageFollowContext
  ): Promise<void> {
    this.options.onMarker?.('message_follow_relay', actorId, undefined, context);
    if (packet.messageFollowOrigin !== undefined) {
      const claim = this.messageFollowSuppression.begin(entry.suppressionFence);
      if (claim === undefined) return;
      let accepted = false;
      try {
        accepted =
          (await this.options.onMessageFollowRelayed?.(
            actorId,
            entry.targetActorRef,
            context,
            packet.messageFollowOrigin,
            entry.queuedMessages,
            entry.queuedBytes
          )) === true;
      } catch {
        accepted = false;
      }
      if (accepted) {
        this.messageFollowSuppression.markSent(claim);
      } else {
        this.messageFollowSuppression.abort(claim);
      }
    }
  }
}

function actorMessageFollowSuppressionFence(
  actorId: string,
  objectGeneration: bigint,
  source: ZLinkActorMessageFollowOwnerFence,
  target: ZLinkActorMessageFollowOwnerFence
): MessageFollowSuppressionFence {
  return Object.freeze({
    objectKind: 'actor',
    logicalObjectId: actorId,
    objectGeneration: objectGeneration.toString(),
    sourceNodeRid: source.nodeRid,
    ...(source.nodeRidHex === undefined ? {} : { sourceNodeRidHex: source.nodeRidHex }),
    sourceNodeGeneration: source.nodeGeneration,
    sourceAuthorityOwnerGeneration: source.authorityOwnerGeneration,
    sourceOwnerLeaseGeneration: source.ownerLeaseGeneration,
    targetNodeRid: target.nodeRid,
    ...(target.nodeRidHex === undefined ? {} : { targetNodeRidHex: target.nodeRidHex }),
    targetNodeGeneration: target.nodeGeneration,
    targetAuthorityOwnerGeneration: target.authorityOwnerGeneration,
    targetOwnerLeaseGeneration: target.ownerLeaseGeneration
  });
}

export function decodeHandoffPacket(packet: ZLinkActorHandoffPacket): {
  readonly parts: readonly Message[];
  readonly remoteBoundSessionTarget?: ZLinkRemoteBoundSessionTarget;
  readonly fallbackActorRef?: ActorRef;
} {
  return {
    parts: [
      RuntimeMessage.from(Buffer.from(packet.header, 'base64')) as Message,
      RuntimeMessage.from(Buffer.from(packet.payload, 'base64')) as Message
    ],
    remoteBoundSessionTarget:
      packet.remoteBoundSessionTarget === undefined
        ? undefined
        : {
            routerChannelId: packet.remoteBoundSessionTarget.routerChannelId,
            targetNodeRid: packet.remoteBoundSessionTarget.targetNodeRid,
            spotId: packet.remoteBoundSessionTarget.spotId,
            bindingGeneration: optionalBigInt(packet.remoteBoundSessionTarget.bindingGeneration),
            previousAuthorityOwnerGeneration: optionalBigInt(
              packet.remoteBoundSessionTarget.previousAuthorityOwnerGeneration
            ),
            previousOwnerLeaseGeneration: optionalBigInt(
              packet.remoteBoundSessionTarget.previousOwnerLeaseGeneration
            ),
            relocationSealId: packet.remoteBoundSessionTarget.relocationSealId
          },
    fallbackActorRef:
      packet.fallbackActorRef === undefined
        ? undefined
        : attachActorMessageFollowContext(
            {
              actorId: packet.fallbackActorRef.actorId,
              objectGeneration: BigInt(packet.fallbackActorRef.objectGeneration),
              meshName: packet.fallbackActorRef.meshName,
              nodeRid: packet.fallbackActorRef.nodeRid
            },
            packet.messageFollowContext
          )
  };
}

export async function replayActorHandoffBacklog(
  backlog: readonly ZLinkActorHandoffPacket[],
  dispatch: (
    parts: readonly Message[],
    returnResponse: boolean,
    remoteBoundSessionTarget?: ZLinkRemoteBoundSessionTarget,
    fallbackActorRef?: ActorRef
  ) => Promise<unknown>,
  onEnqueued?: (index: number) => Promise<void> | void
): Promise<readonly ZLinkActorHandoffResult[]> {
  const results: ZLinkActorHandoffResult[] = [];
  for (const packet of backlog) {
    const decoded = decodeHandoffPacket(packet);
    try {
      if (
        packet.returnResponse &&
        packet.messageFollowContext.deadlineUnixMs !== undefined &&
        Date.now() >= packet.messageFollowContext.deadlineUnixMs
      ) {
        throw actorDeadlineExceeded(packet.fallbackActorRef?.actorId ?? 'accepted-handoff');
      }
      await onEnqueued?.(packet.index);
      const response = await dispatch(
        decoded.parts,
        packet.returnResponse,
        decoded.remoteBoundSessionTarget,
        decoded.fallbackActorRef
      );
      results.push({ index: packet.index, ok: true, response });
    } catch (error) {
      results.push(handoffFailure(packet.index, error));
    } finally {
      decoded.parts.forEach((part) => part.close());
    }
  }
  return results;
}

export function handoffFailure(index: number, error: unknown): ZLinkActorHandoffResult {
  return {
    index,
    ok: false,
    error: error instanceof Error ? error.message : String(error),
    errorKind:
      error instanceof ZLinkFrameworkException
        ? (internalFrameworkErrorKind(error) ?? error.kind)
        : undefined
  };
}

function handoffError(result: ZLinkActorHandoffResult, fallback: string): Error {
  const message = result.error ?? fallback;
  const kind = result.errorKind;
  if (kind === undefined) return new Error(message);
  return typeof kind === 'number'
    ? new ZLinkFrameworkException(kind, message)
    : createInternalFrameworkException(kind, message);
}

function encodePacket(
  index: number,
  parts: readonly Message[],
  returnResponse: boolean,
  remoteBoundSessionTarget?: ZLinkRemoteBoundSessionTarget,
  fallbackActorRef?: ActorRef,
  messageFollowContext?: ZLinkActorMessageFollowContext,
  messageFollowOrigin?: ZLinkMessageFollowOrigin,
  requestOperation?: PendingOperation<unknown>
): ZLinkActorHandoffPacket {
  if (messageFollowContext === undefined) {
    throw new Error('Actor handoff packet requires a Message Follow context.');
  }
  const packet: ZLinkActorHandoffPacket = {
    index,
    header: Buffer.from(parts[0].data()).toString('base64'),
    payload: Buffer.from(parts[1].data()).toString('base64'),
    returnResponse,
    messageFollowContext,
    ...(messageFollowOrigin === undefined ? {} : { messageFollowOrigin }),
    remoteBoundSessionTarget:
      remoteBoundSessionTarget === undefined
        ? undefined
        : {
            routerChannelId: remoteBoundSessionTarget.routerChannelId,
            targetNodeRid: String(remoteBoundSessionTarget.targetNodeRid),
            spotId: String(remoteBoundSessionTarget.spotId),
            bindingGeneration: remoteBoundSessionTarget.bindingGeneration?.toString(),
            previousAuthorityOwnerGeneration:
              remoteBoundSessionTarget.previousAuthorityOwnerGeneration?.toString(),
            previousOwnerLeaseGeneration:
              remoteBoundSessionTarget.previousOwnerLeaseGeneration?.toString(),
            relocationSealId: remoteBoundSessionTarget.relocationSealId
          },
    fallbackActorRef:
      fallbackActorRef === undefined
        ? undefined
        : {
            actorId: fallbackActorRef.actorId,
            objectGeneration: fallbackActorRef.objectGeneration.toString(),
            meshName: fallbackActorRef.meshName,
            nodeRid: String(fallbackActorRef.nodeRid)
          }
  };
  if (requestOperation !== undefined)
    Object.defineProperty(packet, 'requestOperation', {
      value: requestOperation,
      configurable: true
    });
  return packet;
}

export function originalHandoffRequestSource(
  origin: ZLinkMessageFollowOrigin | undefined
): ZLinkActorHandoffRequestSource | undefined {
  const source = origin?.requestSource;
  if (source === undefined) return undefined;
  const nodeRidHex = routingIdWireHex(source.nodeRid);
  return {
    ownerId: source.ownerId,
    ownerLeaseGeneration: source.leaseGeneration.toString(),
    nodeRid: String(source.nodeRid),
    ...(nodeRidHex === undefined ? {} : { nodeRidHex }),
    nodeGeneration: source.nodeGeneration.toString(),
    replyRouteId: origin!.originalReplyRouteId.toString()
  };
}

function optionalBigInt(value: string | undefined): bigint | undefined {
  return value === undefined ? undefined : BigInt(value);
}

function packetBytes(packet: ZLinkActorHandoffPacket): number {
  return Buffer.byteLength(packet.header, 'base64') + Buffer.byteLength(packet.payload, 'base64');
}

function packetDeadlineUnixMs(parts: readonly Message[]): number | undefined {
  if (parts.length === 0) return undefined;
  try {
    return decodeActorRequestDeadlineUnixMs(parts[0].data());
  } catch {
    return undefined;
  }
}

async function waitForHandoffReplayStart(start: Promise<void>, signal: AbortSignal): Promise<void> {
  if (signal.aborted) throw signal.reason;
  let abort!: () => void;
  const aborted = new Promise<never>((_resolve, reject) => {
    abort = () => reject(signal.reason);
    signal.addEventListener('abort', abort, { once: true });
  });
  try {
    await Promise.race([start, aborted]);
  } finally {
    signal.removeEventListener('abort', abort);
  }
}

function messageFollowRouteKey(
  objectGeneration: bigint,
  nodeRidHex: string,
  nodeGeneration: bigint | string,
  authorityOwnerGeneration: bigint | string,
  ownerLeaseGeneration: bigint | string
): string {
  return `${objectGeneration}\u0000${nodeRidHex}\u0000${nodeGeneration}\u0000${authorityOwnerGeneration}\u0000${ownerLeaseGeneration}`;
}

function actorRefKey(nodeRid: ActorRef['nodeRid'], generation: bigint): string {
  return `${encodeRoutingIdStorageHex(nodeRid)}\u0000${generation}`;
}

function actorRefEvidenceKey(
  nodeRid: string,
  nodeRidHex: string | undefined,
  generation: bigint
): string {
  return `${nodeRidHex ?? encodeRoutingIdStorageHex(nodeRid)}\u0000${generation}`;
}

function requestSourcesEqual(
  expected: ZLinkActorHandoffRequestSource,
  actual: ZLinkActorHandoffRequestSource
): boolean {
  return (
    expected.replyRouteId === actual.replyRouteId &&
    expected.ownerId === actual.ownerId &&
    expected.ownerLeaseGeneration === actual.ownerLeaseGeneration &&
    routingIdsEqual(
      decodeRoutingId(expected.nodeRid, expected.nodeRidHex),
      decodeRoutingId(actual.nodeRid, actual.nodeRidHex)
    ) &&
    expected.nodeGeneration === actual.nodeGeneration &&
    /^[1-9][0-9]*$/.test(actual.ownerLeaseGeneration) &&
    /^[1-9][0-9]*$/.test(actual.nodeGeneration)
  );
}

function actorLocationStale(actorId: string): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.ActorLocationStale,
    `Actor route '${actorId}' is stale after the Message Follow duration.`
  );
}

function actorGenerationStale(actorId: string): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.ActorGenerationStale,
    `Actor route '${actorId}' carries a different object generation.`
  );
}

function actorDeadlineExceeded(actorId: string): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
    `Actor request '${actorId}' exceeded its original deadline during Message Follow.`
  );
}

function actorMoving(actorId: string): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.ActorMoving,
    `Actor '${actorId}' bound-session send arrived after its Session route seal.`,
    true
  );
}
