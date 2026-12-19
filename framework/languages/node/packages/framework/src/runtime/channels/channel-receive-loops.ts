import type { RoutingId } from '../../contracts';
import type { Message } from '../../contracts/Common/Message';
import {
  RECEIVE_BATCH_MESSAGE_LIMIT,
  ZLinkReceiveBatchBudget
} from '../backend/receive-batch-budget';
import type { ZLinkBackendMessageLike as MessageLike } from '../backend/runtime-values';
import type {
  ZLinkBackendRouterSocket,
  ZLinkBackendSpotRouteBridge,
  ZLinkBackendSubscriberSocket,
  ZLinkBackendReadablePoller,
  ZLinkChannelBackendAdapter
} from '../backend/contracts';
import { decodeRecordKind, RecordKind } from '../foundation/record-envelope';
import { closeMessages } from './channel-envelope';
import { tryDecodeChannelHeader } from './channel-envelope-inspection';
// 같은 계약을 두 곳에 두지 않는다 — channel-multipart가 소유한다.
import type { ZLinkMultipartAsyncSubmitOperation } from './channel-multipart';
import type { ZLinkChannelEnvelopeHeader } from './channel-envelope';
import {
  ZLinkReceiveTaskTracker,
  type ZLinkReceiveTaskErrorReporter
} from './channel-receive-task-tracker';
import { ApplicationJobQueue, type ApplicationJobQueuePermit } from '../host/application-job-queue';
import {
  enterApplicationJobPermitScope,
  leaveApplicationJobPermitScope,
  releaseApplicationJobPermitTurn
} from '../application-jobs/application-job-queue-scope';
import {
  ZLinkSerialExecutionQueue,
  type ZLinkSerialWorkRecord
} from '../execution/serial-execution-queue';

export function createChannelApplicationDispatchQueue(): ZLinkSerialExecutionQueue {
  return new ZLinkSerialExecutionQueue(async (record: ZLinkSerialWorkRecord<unknown>) => {
    const permit = record.context as ApplicationJobQueuePermit;
    const previousPermit = enterApplicationJobPermitScope(permit);
    try {
      void Promise.resolve(record.operation()).then(
        (value) => {
          try {
            record.resolve(value);
          } finally {
            try {
              record.release();
            } finally {
              releaseApplicationJobPermitTurn(permit);
              permit.releaseStorage();
            }
          }
        },
        (error) => {
          try {
            record.reject(error);
          } finally {
            try {
              record.release();
            } finally {
              releaseApplicationJobPermitTurn(permit);
              permit.releaseStorage();
            }
          }
        }
      );
    } catch (error) {
      try {
        record.reject(error);
      } finally {
        try {
          record.release();
        } finally {
          releaseApplicationJobPermitTurn(permit);
          permit.releaseStorage();
        }
      }
    } finally {
      leaveApplicationJobPermitScope(previousPermit);
    }
  });
}

//  The loop awaits between reads and the signal can abort in that gap. Reading
//  through a function keeps the later check honest; an inline read stays
//  narrowed by the loop condition and the comparison is rejected as dead.
function signalAborted(signal?: AbortSignal): boolean {
  return signal?.aborted === true;
}

interface ZLinkMultipartOperation<TNext> {
  message(message: MessageLike): TNext;
}

interface ZLinkMultipartSubmitOperation extends ZLinkMultipartOperation<ZLinkMultipartSubmitOperation> {
  submit(): unknown;
}

type ZLinkMultipartReplyOperation = ZLinkMultipartSubmitOperation;

interface ZLinkChannelRequestDispatchLoop {
  /** Spec 27 §4: with tracing Off, inbound flow fields are neither validated nor carried forward. */
  flowEnabled?(): boolean;
  dispatch(
    received: {
      readonly parts: readonly Message[];
      readonly payload?: Buffer;
      readonly routingId: unknown;
      readonly spotId?: unknown;
      readonly replyToken: unknown | null;
      readonly send?: () => ZLinkMultipartOperation<ZLinkMultipartAsyncSubmitOperation>;
    },
    router: ZLinkBackendRouterSocket & {
      reply(routingId: unknown, replyToken: unknown): ZLinkMultipartReplyOperation;
    },
    signal?: AbortSignal,
    decodedHeader?: ZLinkChannelEnvelopeHeader,
    receivedAt?: Date
  ): Promise<boolean | void>;
}

interface ZLinkChannelPublishDispatchLoop {
  dispatch(
    topicMessage: { readonly topic: string; readonly parts: readonly Message[] },
    signal?: AbortSignal,
    decodedHeader?: ZLinkChannelEnvelopeHeader,
    receivedAt?: Date
  ): Promise<void>;
}

interface ZLinkSubscriberInfrastructureResult {
  readonly consumed: boolean;
  readonly decodedHeader?: ZLinkChannelEnvelopeHeader;
}

interface ZLinkRoutePacketDispatchLoop {
  /** Spec 27 §4: with tracing Off, inbound flow fields are neither validated nor carried forward. */
  flowEnabled?(): boolean;
  dispatchInfrastructure?(received: {
    readonly parts: readonly Message[];
    readonly routingId: unknown;
    readonly spotId?: unknown;
    readonly replyToken: unknown | null;
    readonly send?: () => ZLinkMultipartOperation<ZLinkMultipartAsyncSubmitOperation>;
  }): boolean | Promise<void>;
  dispatch(
    received: {
      readonly parts: readonly Message[];
      readonly routingId: unknown;
      readonly spotId?: unknown;
      readonly replyToken: unknown | null;
    },
    router: {
      reply(routingId: unknown, replyToken: unknown): ZLinkMultipartReplyOperation;
    },
    signal?: AbortSignal,
    decodedHeader?: ZLinkChannelEnvelopeHeader,
    infrastructureChecked?: boolean,
    receivedAt?: Date
  ): Promise<boolean | void>;
}

interface ZLinkChannelInfrastructureHandler {
  (
    received: {
      readonly parts: readonly Message[];
      readonly payload?: Buffer;
      readonly routingId: unknown;
      readonly replyToken: unknown | null;
    },
    router: ZLinkBackendRouterSocket
  ): boolean;
}

export class ZLinkReceiveRoundRobinCoordinator {
  private readonly owners: Array<{ readonly token: symbol; ready: boolean }> = [];
  private cursor = 0;
  private active?: symbol;
  private readonly rawReceiveReservations = new ZLinkRawReceiveReservationPool(
    ZLINK_CHANNEL_RAW_RECEIVE_RESERVATION_LIMIT
  );

  register(): symbol {
    const token = Symbol('receive-owner');
    this.owners.push({ token, ready: false });
    return token;
  }

  setReady(token: symbol, ready: boolean): void {
    const owner = this.owners.find((candidate) => candidate.token === token);
    if (owner !== undefined) owner.ready = ready;
  }

  tryAcquire(token: symbol): boolean {
    if (this.active !== undefined) return this.active === token;
    const selected = this.nextReadyOwner();
    if (selected?.token !== token) return false;
    this.active = token;
    return true;
  }

  release(token: symbol): void {
    if (this.active !== token) return;
    const index = this.owners.findIndex((owner) => owner.token === token);
    this.active = undefined;
    if (this.owners.length > 0) this.cursor = (index + 1) % this.owners.length;
  }

  tryAcquireRawReceiveReservation(): (() => void) | undefined {
    return this.rawReceiveReservations.tryAcquire();
  }

  unregister(token: symbol): void {
    const index = this.owners.findIndex((owner) => owner.token === token);
    if (index < 0) return;
    if (this.active === token) this.active = undefined;
    this.owners.splice(index, 1);
    if (this.owners.length === 0) {
      this.cursor = 0;
    } else if (index < this.cursor) {
      this.cursor -= 1;
    } else if (this.cursor >= this.owners.length) {
      this.cursor = 0;
    }
  }

  private nextReadyOwner(): { readonly token: symbol; ready: boolean } | undefined {
    for (let offset = 0; offset < this.owners.length; offset += 1) {
      const owner = this.owners[(this.cursor + offset) % this.owners.length]!;
      if (owner.ready) return owner;
    }
    return undefined;
  }
}

export const ZLINK_CHANNEL_RAW_RECEIVE_RESERVATION_LIMIT = 16;

class ZLinkRawReceiveReservationPool {
  private active = 0;

  constructor(private readonly limit: number) {}

  tryAcquire(): (() => void) | undefined {
    if (this.active >= this.limit) return undefined;
    this.active += 1;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.active -= 1;
    };
  }
}

export class ZLinkChannelReceiveLoop {
  //  The loop awaits between the two reads and stop() can land in that gap.
  //  Reading through a method keeps the second check honest; a field read stays
  //  narrowed to false across the await and is treated as dead code.
  private stoppedFlag = false;

  private isStopped(): boolean {
    return this.stoppedFlag;
  }
  private running?: Promise<void>;
  private readonly inFlight: ZLinkReceiveTaskTracker;
  private readonly receiveOwner: symbol;
  private readonly rawReceiveReservations: ZLinkRawReceiveReservationPool;
  private readonly capacityStop = new AbortController();

  constructor(
    private readonly channelName: string,
    private readonly router: ZLinkBackendRouterSocket & {
      reply(routingId: unknown, replyToken: unknown): ZLinkMultipartReplyOperation;
    },
    private readonly dispatcher: ZLinkChannelRequestDispatchLoop,
    private readonly spotRouteBridge: ZLinkBackendSpotRouteBridge | undefined,
    private readonly infrastructureHandler: ZLinkChannelInfrastructureHandler | undefined,
    private readonly poller: ZLinkBackendReadablePoller,
    private readonly applicationJobQueue: ApplicationJobQueue,
    reportError?: ZLinkReceiveTaskErrorReporter,
    private readonly roundRobin?: ZLinkReceiveRoundRobinCoordinator,
    private readonly applicationDispatchQueue = createChannelApplicationDispatchQueue(),
    private readonly receivedAtClock: () => Date = () => new Date(),
    private readonly recordApplicationActivity?: (routingId: unknown) => void
  ) {
    this.inFlight = new ZLinkReceiveTaskTracker(reportError);
    this.receiveOwner = roundRobin?.register() ?? Symbol('channel-receive-owner');
    this.rawReceiveReservations = new ZLinkRawReceiveReservationPool(
      ZLINK_CHANNEL_RAW_RECEIVE_RESERVATION_LIMIT
    );
  }

  async run(signal?: AbortSignal): Promise<void> {
    if (this.running !== undefined) {
      return this.running;
    }
    const running = this.runLoop(signal);
    this.running = running;
    try {
      await running;
    } finally {
      if (this.running === running) {
        this.running = undefined;
      }
    }
  }

  private async runLoop(signal?: AbortSignal): Promise<void> {
    const batch = new ZLinkReceiveBatchBudget();
    const rotation = this.applicationJobQueue.createReceiveRotation(
      RECEIVE_BATCH_MESSAGE_LIMIT,
      'remote'
    );
    const capacitySignal =
      signal === undefined
        ? this.capacityStop.signal
        : AbortSignal.any([signal, this.capacityStop.signal]);
    while (!this.isStopped() && !signalAborted(capacitySignal)) {
      if (!this.poller.wait(0)) {
        this.roundRobin?.setReady(this.receiveOwner, false);
        if (!(await this.poller.waitForReadable(capacitySignal))) break;
        continue;
      }
      try {
        await rotation.acquire(capacitySignal);
        this.roundRobin?.setReady(this.receiveOwner, true);
        if (this.roundRobin?.tryAcquire(this.receiveOwner) !== false) {
          batch.reset();
          while (!this.isStopped() && !signalAborted(capacitySignal)) {
            const applicationJobPermit = rotation.take();
            if (applicationJobPermit === undefined) break;
            const releaseRawReceive =
              this.roundRobin === undefined
                ? this.rawReceiveReservations.tryAcquire()
                : this.roundRobin.tryAcquireRawReceiveReservation();
            if (releaseRawReceive === undefined) {
              applicationJobPermit.releaseAfterInternalProcessing();
              applicationJobPermit.releaseStorage();
              break;
            }
            let queued = false;
            try {
              // Readiness can become stale during admission; recv owns no_data.
              const received = this.router.recv(1);
              if (received == null) {
                this.poller.markDrained();
                this.roundRobin?.setReady(this.receiveOwner, false);
                break;
              }
              const receivedAt = this.receivedAtClock();
              const receivedBytes =
                received.payload !== undefined
                  ? received.payload.byteLength
                  : messageBytes(received.parts);
              let classification: ReturnType<ZLinkChannelReceiveLoop['classify']>;
              try {
                classification = this.classify(received);
              } catch (error) {
                received.close();
                this.inFlight.track(Promise.reject(error));
                if (batch.record(receivedBytes)) break;
                continue;
              }
              if (classification.kind === 'consumed') {
                applicationJobPermit.releaseAfterInternalProcessing();
                if (classification.closeReceived) received.close();
              } else if (this.isStopped() || signalAborted(capacitySignal)) {
                received.close();
                break;
              } else {
                this.recordApplicationActivity?.(received.routingId);
                applicationJobPermit.markApplicationQueued();
                queued = true;
                const task = this.applicationDispatchQueue.submitPreAdmitted(
                  () =>
                    this.dispatchAndClose(received, signal, undefined, true, undefined, receivedAt),
                  undefined,
                  applicationJobPermit
                );
                this.inFlight.track(task);
              }
              if (batch.record(receivedBytes)) break;
            } finally {
              releaseRawReceive();
              // A queued record owns its lease until its dispatch turn ends.
              // Reserved leases (no_data, control, failure, stop) return here.
              applicationJobPermit.releaseUnqueued();
              if (!queued) applicationJobPermit.releaseStorage();
            }
          }
        }
      } catch (error) {
        if (!this.isStopped() && !signalAborted(capacitySignal)) throw error;
      } finally {
        rotation.releaseUnused();
        this.roundRobin?.release(this.receiveOwner);
      }
      await waitReceiveLoopTurn();
    }
  }

  async stop(): Promise<void> {
    this.stoppedFlag = true;
    this.capacityStop.abort();
    try {
      await this.running;
      await this.inFlight.waitForAll();
    } finally {
      this.roundRobin?.unregister(this.receiveOwner);
      this.poller.dispose();
    }
  }

  private async dispatchAndClose(
    received: {
      parts: readonly Message[];
      payload?: Buffer;
      routingId: unknown;
      spotId?: unknown;
      replyToken: unknown | null;
      send?: () => ZLinkMultipartOperation<ZLinkMultipartAsyncSubmitOperation>;
      close(): void;
    },
    signal?: AbortSignal,
    decodedHeader?: ZLinkChannelEnvelopeHeader,
    infrastructureChecked = false,
    releaseRawReceive?: () => void,
    receivedAt: Date = this.receivedAtClock()
  ): Promise<void> {
    let closeReceived = true;
    try {
      if (!infrastructureChecked) {
        const classification = this.classify(received);
        if (classification.kind === 'consumed') {
          closeReceived = classification.closeReceived;
          return;
        }
      }
      const consumed = await this.dispatcher.dispatch(
        received,
        this.router,
        signal,
        decodedHeader,
        receivedAt
      );
      if (consumed === true) {
        closeReceived = false;
      }
    } finally {
      releaseRawReceive?.();
      if (closeReceived) {
        received.close();
      }
    }
  }

  private classify(received: {
    parts: readonly Message[];
    payload?: Buffer;
    routingId: unknown;
    replyToken: unknown | null;
  }): { readonly kind: 'consumed'; readonly closeReceived: boolean } | { readonly kind: 'application' } {
    const kind = decodeRecordKind(received.parts, received.payload);
    if (kind === RecordKind.Channel) {
      return { kind: 'application' };
    }
    if (this.infrastructureHandler?.(received, this.router) === true) {
      return { kind: 'consumed', closeReceived: true };
    }
    if (
      this.spotRouteBridge?.handleRouterReceived(
        this.channelName,
        received.routingId as RoutingId,
        0n,
        received.parts
      ) === true
    ) {
      return { kind: 'consumed', closeReceived: false };
    }
    return { kind: 'application' };
  }
}

export class ZLinkSubscriberReceiveLoop {
  //  The loop awaits between the two reads and stop() can land in that gap.
  //  Reading through a method keeps the second check honest; a field read stays
  //  narrowed to false across the await and is treated as dead code.
  private stoppedFlag = false;

  private isStopped(): boolean {
    return this.stoppedFlag;
  }
  private running?: Promise<void>;
  private readonly inFlight: ZLinkReceiveTaskTracker;
  private readonly receiveOwner: symbol;
  private readonly rawReceiveReservations: ZLinkRawReceiveReservationPool;
  private readonly capacityStop = new AbortController();

  constructor(
    private readonly adapter: ZLinkChannelBackendAdapter,
    private readonly subscriber: ZLinkBackendSubscriberSocket,
    private readonly dispatcher: ZLinkChannelPublishDispatchLoop,
    private readonly applicationJobQueue: ApplicationJobQueue,
    private readonly infrastructureHandler?: (
      topicMessage: ReturnType<ZLinkChannelBackendAdapter['createTopicMessage']>
    ) => boolean | ZLinkSubscriberInfrastructureResult,
    private readonly roundRobin?: ZLinkReceiveRoundRobinCoordinator,
    reportError?: ZLinkReceiveTaskErrorReporter,
    private readonly applicationDispatchQueue = createChannelApplicationDispatchQueue(),
    private readonly receivedAtClock: () => Date = () => new Date()
  ) {
    this.inFlight = new ZLinkReceiveTaskTracker(reportError);
    this.poller = adapter.createReadablePoller(subscriber);
    this.receiveOwner = roundRobin?.register() ?? Symbol('subscriber-receive-owner');
    this.rawReceiveReservations = new ZLinkRawReceiveReservationPool(
      ZLINK_CHANNEL_RAW_RECEIVE_RESERVATION_LIMIT
    );
  }

  private readonly poller: ReturnType<ZLinkChannelBackendAdapter['createReadablePoller']>;

  async run(signal?: AbortSignal): Promise<void> {
    if (this.running !== undefined) {
      return this.running;
    }
    const running = this.runLoop(signal);
    this.running = running;
    try {
      await running;
    } finally {
      if (this.running === running) {
        this.running = undefined;
      }
    }
  }

  private async runLoop(signal?: AbortSignal): Promise<void> {
    const batch = new ZLinkReceiveBatchBudget();
    const capacitySignal =
      signal === undefined
        ? this.capacityStop.signal
        : AbortSignal.any([signal, this.capacityStop.signal]);
    while (!this.isStopped() && signal?.aborted !== true) {
      if (!this.poller.wait(0)) {
        this.roundRobin?.setReady(this.receiveOwner, false);
        this.roundRobin?.release(this.receiveOwner);
        batch.reset();
        if (!(await this.poller.waitForReadable(capacitySignal))) break;
        continue;
      }
      const applicationJobPermit = await this.acquirePermit(capacitySignal);
      if (applicationJobPermit === undefined) break;
      this.roundRobin?.setReady(this.receiveOwner, true);
      if (this.roundRobin?.tryAcquire(this.receiveOwner) === false) {
        applicationJobPermit.releaseAfterInternalProcessing();
        await waitReceiveLoopTurn();
        continue;
      }
      const releaseRawReceive =
        this.roundRobin === undefined
          ? this.rawReceiveReservations.tryAcquire()
          : this.roundRobin.tryAcquireRawReceiveReservation();
      if (releaseRawReceive === undefined) {
        applicationJobPermit.releaseAfterInternalProcessing();
        this.roundRobin?.release(this.receiveOwner);
        await waitReceiveLoopTurn();
        continue;
      }
      const topicMessage = this.adapter.createTopicMessage();
      if (!this.subscriber.subscribe(topicMessage, 1)) {
        this.poller.markDrained();
        applicationJobPermit.releaseAfterInternalProcessing();
        releaseRawReceive();
        topicMessage.close();
        this.roundRobin?.setReady(this.receiveOwner, false);
        this.roundRobin?.release(this.receiveOwner);
        batch.reset();
        if (!(await this.poller.waitForReadable(capacitySignal))) break;
        continue;
      }
      const receivedAt = this.receivedAtClock();
      const receivedBytes = messageBytes(topicMessage.parts as readonly Message[]);
      let classification: ReturnType<ZLinkSubscriberReceiveLoop['classify']>;
      try {
        classification = this.classify(topicMessage);
      } catch (error) {
        applicationJobPermit.releaseAfterInternalProcessing();
        releaseRawReceive();
        closeMessages(topicMessage.parts as readonly Message[]);
        this.inFlight.track(Promise.reject(error));
        continue;
      }
      if (classification.kind === 'consumed') {
        applicationJobPermit.releaseAfterInternalProcessing();
        releaseRawReceive();
        closeMessages(topicMessage.parts as readonly Message[]);
        if (batch.record(receivedBytes)) {
          this.roundRobin?.release(this.receiveOwner);
          await batch.yieldAndReset();
        }
        continue;
      }
      if (this.isStopped() || signalAborted(signal)) {
        applicationJobPermit.releaseAfterInternalProcessing();
        releaseRawReceive();
        closeMessages(topicMessage.parts as readonly Message[]);
        break;
      }
      applicationJobPermit.markApplicationQueued();
      const task = this.applicationDispatchQueue.submitPreAdmitted(
        () =>
          this.dispatchAndClose(
            topicMessage,
            signal,
            classification.decodedHeader,
            true,
            undefined,
            receivedAt
          ),
        undefined,
        applicationJobPermit
      );
      releaseRawReceive();
      this.inFlight.track(task);
      if (batch.record(receivedBytes)) {
        this.roundRobin?.release(this.receiveOwner);
        await batch.yieldAndReset();
      }
    }
  }

  async stop(): Promise<void> {
    this.stoppedFlag = true;
    this.capacityStop.abort();
    try {
      await this.running;
      await this.inFlight.waitForAll();
    } finally {
      this.roundRobin?.unregister(this.receiveOwner);
      this.poller.dispose();
    }
  }

  private async acquirePermit(signal: AbortSignal): Promise<ApplicationJobQueuePermit | undefined> {
    try {
      return await this.applicationJobQueue.acquire(signal, 'remote');
    } catch (error) {
      if (this.isStopped() || signal.aborted) return undefined;
      throw error;
    }
  }

  private async dispatchAndClose(
    topicMessage: ReturnType<ZLinkChannelBackendAdapter['createTopicMessage']>,
    signal?: AbortSignal,
    decodedHeader?: ZLinkChannelEnvelopeHeader,
    infrastructureChecked = false,
    releaseRawReceive?: () => void,
    receivedAt: Date = this.receivedAtClock()
  ): Promise<void> {
    try {
      if (!infrastructureChecked) {
        const classification = this.classify(topicMessage);
        if (classification.kind === 'consumed') return;
        decodedHeader = classification.decodedHeader;
      }
      await this.dispatcher.dispatch(topicMessage, signal, decodedHeader, receivedAt);
    } finally {
      releaseRawReceive?.();
      closeMessages(topicMessage.parts as readonly Message[]);
    }
  }

  private classify(
    topicMessage: ReturnType<ZLinkChannelBackendAdapter['createTopicMessage']>
  ):
    | { readonly kind: 'consumed' }
    | { readonly kind: 'application'; readonly decodedHeader?: ZLinkChannelEnvelopeHeader } {
    const infrastructureResult = this.infrastructureHandler?.(topicMessage);
    const decodedHeader =
      typeof infrastructureResult === 'object' ? infrastructureResult.decodedHeader : undefined;
    if (
      infrastructureResult === true ||
      (typeof infrastructureResult === 'object' && infrastructureResult.consumed)
    ) {
      return { kind: 'consumed' };
    }
    return { kind: 'application', decodedHeader };
  }
}

export class ZLinkRouteReceiveLoop {
  //  The loop awaits between the two reads and stop() can land in that gap.
  //  Reading through a method keeps the second check honest; a field read stays
  //  narrowed to false across the await and is treated as dead code.
  private stoppedFlag = false;

  private isStopped(): boolean {
    return this.stoppedFlag;
  }
  private running?: Promise<void>;
  private readonly inFlight: ZLinkReceiveTaskTracker;
  private readonly receiveOwner: symbol;
  private readonly rawReceiveReservations: ZLinkRawReceiveReservationPool;
  private readonly capacityStop = new AbortController();

  constructor(
    private readonly router: ZLinkBackendRouterSocket & {
      reply(routingId: unknown, replyToken: unknown): ZLinkMultipartReplyOperation;
    },
    private readonly dispatcher: ZLinkRoutePacketDispatchLoop,
    private readonly poller: ZLinkBackendReadablePoller,
    private readonly applicationJobQueue: ApplicationJobQueue,
    private readonly roundRobin?: ZLinkReceiveRoundRobinCoordinator,
    reportError?: ZLinkReceiveTaskErrorReporter,
    private readonly applicationDispatchQueue = createChannelApplicationDispatchQueue(),
    private readonly receivedAtClock: () => Date = () => new Date()
  ) {
    this.inFlight = new ZLinkReceiveTaskTracker(reportError);
    this.receiveOwner = roundRobin?.register() ?? Symbol('route-receive-owner');
    this.rawReceiveReservations = new ZLinkRawReceiveReservationPool(
      ZLINK_CHANNEL_RAW_RECEIVE_RESERVATION_LIMIT
    );
  }

  async run(signal?: AbortSignal): Promise<void> {
    if (this.running !== undefined) {
      return this.running;
    }
    const running = this.runLoop(signal);
    this.running = running;
    try {
      await running;
    } finally {
      if (this.running === running) {
        this.running = undefined;
      }
    }
  }

  private async runLoop(signal?: AbortSignal): Promise<void> {
    const batch = new ZLinkReceiveBatchBudget();
    const capacitySignal =
      signal === undefined
        ? this.capacityStop.signal
        : AbortSignal.any([signal, this.capacityStop.signal]);
    while (!this.isStopped() && signal?.aborted !== true) {
      if (!this.poller.wait(0)) {
        this.roundRobin?.setReady(this.receiveOwner, false);
        this.roundRobin?.release(this.receiveOwner);
        batch.reset();
        if (!(await this.poller.waitForReadable(capacitySignal))) break;
        continue;
      }
      this.roundRobin?.setReady(this.receiveOwner, true);
      if (this.roundRobin?.tryAcquire(this.receiveOwner) === false) {
        await waitReceiveLoopTurn();
        continue;
      }
      const releaseRawReceive =
        this.roundRobin === undefined
          ? this.rawReceiveReservations.tryAcquire()
          : this.roundRobin.tryAcquireRawReceiveReservation();
      if (releaseRawReceive === undefined) {
        this.roundRobin?.release(this.receiveOwner);
        await waitReceiveLoopTurn();
        continue;
      }
      const received = this.router.recv(1);
      if (received == null) {
        this.poller.markDrained();
        releaseRawReceive();
        this.roundRobin?.setReady(this.receiveOwner, false);
        this.roundRobin?.release(this.receiveOwner);
        batch.reset();
        if (!(await this.poller.waitForReadable(capacitySignal))) break;
        continue;
      }
      const receivedAt = this.receivedAtClock();
      const receivedBytes = messageBytes(received.parts);
      let infrastructure: boolean | Promise<void> | undefined;
      try {
        infrastructure = this.dispatcher.dispatchInfrastructure?.(received);
      } catch (error) {
        releaseRawReceive();
        received.close();
        this.inFlight.track(Promise.reject(error));
        continue;
      }
      if (infrastructure !== undefined && infrastructure !== false) {
        if (infrastructure === true) {
          releaseRawReceive();
        } else {
          // submit() transfers the parts to Core before returning its admission
          // Promise. Track that terminal without serializing the single route
          // receiver; the held reservation bounds pending infrastructure sends.
          this.inFlight.track(
            infrastructure
              .catch((error) => {
                received.close();
                throw error;
              })
              .finally(releaseRawReceive)
          );
        }
        if (batch.record(receivedBytes)) {
          this.roundRobin?.release(this.receiveOwner);
          await batch.yieldAndReset();
        }
        continue;
      }
      if (this.isStopped() || signalAborted(signal)) {
        releaseRawReceive();
        received.close();
        break;
      }
      let applicationJobPermit: ApplicationJobQueuePermit | undefined;
      try {
        applicationJobPermit = await this.acquirePermit(capacitySignal);
      } catch (error) {
        releaseRawReceive();
        received.close();
        throw error;
      }
      if (applicationJobPermit === undefined) {
        releaseRawReceive();
        received.close();
        break;
      }
      applicationJobPermit.markApplicationQueued();
      const task = this.applicationDispatchQueue.submitPreAdmitted(
        () => this.dispatchAndClose(received, signal, true, undefined, receivedAt),
        undefined,
        applicationJobPermit
      );
      releaseRawReceive();
      this.inFlight.track(task);
      if (batch.record(receivedBytes)) {
        this.roundRobin?.release(this.receiveOwner);
        await batch.yieldAndReset();
      }
    }
  }

  async stop(): Promise<void> {
    this.stoppedFlag = true;
    this.capacityStop.abort();
    try {
      await this.running;
      await this.inFlight.waitForAll();
    } finally {
      this.roundRobin?.unregister(this.receiveOwner);
      this.poller.dispose();
    }
  }

  private async acquirePermit(signal: AbortSignal): Promise<ApplicationJobQueuePermit | undefined> {
    try {
      return await this.applicationJobQueue.acquire(signal, 'remote');
    } catch (error) {
      if (this.isStopped() || signal.aborted) return undefined;
      throw error;
    }
  }

  private async dispatchAndClose(
    received: {
      parts: readonly Message[];
      routingId: unknown;
      spotId?: unknown;
      replyToken: unknown | null;
      close(): void;
    },
    signal?: AbortSignal,
    infrastructureChecked = false,
    releaseRawReceive?: () => void,
    receivedAt: Date = this.receivedAtClock()
  ): Promise<void> {
    let closeReceived = true;
    try {
      const consumed = await this.dispatcher.dispatch(
        received,
        this.router,
        signal,
        tryDecodeChannelHeader(received.parts, this.dispatcher.flowEnabled?.() ?? true),
        infrastructureChecked,
        receivedAt
      );
      if (consumed === true) {
        closeReceived = false;
      }
    } finally {
      releaseRawReceive?.();
      if (closeReceived) {
        received.close();
      }
    }
  }
}

function waitReceiveLoopTurn(): Promise<void> {
  return new Promise<void>((resolve) => setImmediate(resolve));
}

function messageBytes(parts: readonly Message[]): number {
  return parts.reduce((sum, part) => sum + messagePartBytes(part), 0);
}

function messagePartBytes(part: Message | undefined): number {
  if (part === undefined) {
    return 0;
  }
  const size = (part as Message & { size?: () => number }).size;
  if (typeof size === 'function') {
    return size.call(part);
  }
  return part.data().byteLength;
}
