import type { RunningApplication } from '../host/shutdown-observation';
import { type RoutingId, ZLinkFrameworkErrorKind } from '../../contracts';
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
import type { ServiceReadClock } from '../foundation/service-liveness-registry';
import { closeMessages } from './channel-envelope';
import { tryDecodeChannelHeader } from './channel-envelope-inspection';
// 같은 계약을 두 곳에 두지 않는다 — channel-multipart가 소유한다.
import type { ZLinkMultipartAsyncSubmitOperation } from './channel-multipart';
import type { ZLinkChannelEnvelopeHeader } from './channel-envelope';
import {
  ChannelDispatchQueue,
  reportDispatchFailure,
  type ChannelDispatchErrorReporter,
  type ChannelDispatchItem
} from './channel-dispatch-queue';
import { awaitWithAbort } from '../abort';
import { ApplicationJobQueue, type ApplicationJobQueuePermit } from '../host/application-job-queue';

export { ChannelDispatchQueue, type ChannelDispatchErrorReporter, type ChannelDispatchItem };

const COMPLETED_IDLE: Promise<void> = Promise.resolve();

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

interface ZLinkChannelLoopReceived {
  parts: readonly Message[];
  payload?: Buffer;
  routingId: unknown;
  routeGeneration?: bigint;
  spotId?: unknown;
  replyToken: unknown | null;
  send?: () => ZLinkMultipartOperation<ZLinkMultipartAsyncSubmitOperation>;
  close(): void;
}

interface ZLinkChannelRequestDispatchLoop {
  /** Replies that wait for room after their handler has ended. */
  readonly replies?: { whenEmpty(signal?: AbortSignal): Promise<void> };
  readonly hasFilters?: boolean;
  /** Spec 27 §4: with tracing Off, inbound flow fields are neither validated nor carried forward. */
  flowEnabled?(): boolean;
  dispatch(
    received: {
      readonly parts: readonly Message[];
      readonly payload?: Buffer;
      readonly routingId: unknown;
      readonly routeGeneration?: bigint;
      readonly spotId?: unknown;
      readonly replyToken: unknown | null;
      readonly send?: () => ZLinkMultipartOperation<ZLinkMultipartAsyncSubmitOperation>;
    },
    router: ZLinkBackendRouterSocket & {
      reply(routingId: unknown, replyToken: unknown): ZLinkMultipartReplyOperation;
    },
    signal?: AbortSignal,
    decodedHeader?: ZLinkChannelEnvelopeHeader,
    receivedAt?: Date,
    arrivalRejectionKind?: ZLinkFrameworkErrorKind | null,
    receivedAtMs?: number,
    permit?: ApplicationJobQueuePermit
  ): boolean | void | Promise<boolean | void>;
}

interface ZLinkChannelPublishDispatchLoop {
  readonly hasFilters?: boolean;
  dispatch(
    topicMessage: { readonly topic: string; readonly parts: readonly Message[] },
    signal?: AbortSignal,
    decodedHeader?: ZLinkChannelEnvelopeHeader,
    receivedAt?: Date,
    permit?: ApplicationJobQueuePermit
  ): void | Promise<void>;
}

interface ZLinkSubscriberInfrastructureResult {
  readonly consumed: boolean;
  readonly decodedHeader?: ZLinkChannelEnvelopeHeader;
}

interface ZLinkRoutePacketDispatchLoop {
  readonly hasFilters?: boolean;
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
    receivedAt?: Date,
    expired?: boolean,
    permit?: ApplicationJobQueuePermit
  ): boolean | void | Promise<boolean | void>;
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

class PendingDispatchCounter {
  private count = 0;
  private waiters: Array<() => void> = [];

  enter(): void {
    this.count += 1;
  }

  leave(): void {
    this.count -= 1;
    if (this.count !== 0 || this.waiters.length === 0) return;
    const waiters = this.waiters;
    this.waiters = [];
    for (let index = 0; index < waiters.length; index += 1) {
      waiters[index]!();
    }
  }

  /** Rejects when `signal` ends the wait before the last handler ends. */
  waitForZero(signal?: AbortSignal): Promise<void> {
    if (this.count === 0) return COMPLETED_IDLE;
    const zero = new Promise<void>((resolve) => {
      this.waiters.push(resolve);
    });
    return awaitWithAbort(zero, signal);
  }
}

class ChannelInboundDispatchItem implements ChannelDispatchItem {
  constructor(
    private readonly loop: ZLinkChannelReceiveLoop,
    private readonly pending: PendingDispatchCounter,
    private readonly received: ZLinkChannelLoopReceived,
    private readonly signal: AbortSignal | undefined,
    private readonly receivedAt: Date,
    private readonly receivedAtMs: number,
    private readonly arrivalRejectionKind: ZLinkFrameworkErrorKind | null,
    readonly permit: ApplicationJobQueuePermit,
    readonly usePermitScope: boolean,
    readonly reportError: ChannelDispatchErrorReporter | undefined
  ) {}

  run(): boolean | void | Promise<boolean | void> {
    return this.loop.dispatchReceived(
      this.received,
      this.signal,
      this.receivedAt,
      this.arrivalRejectionKind,
      this.receivedAtMs,
      this.permit
    );
  }

  finish(consumed: boolean): void {
    try {
      if (!consumed) this.received.close();
    } finally {
      this.pending.leave();
    }
  }
}

class SubscriberInboundDispatchItem implements ChannelDispatchItem {
  constructor(
    private readonly loop: ZLinkSubscriberReceiveLoop,
    private readonly pending: PendingDispatchCounter,
    private readonly topicMessage: ReturnType<ZLinkChannelBackendAdapter['createTopicMessage']>,
    private readonly signal: AbortSignal | undefined,
    private readonly decodedHeader: ZLinkChannelEnvelopeHeader | undefined,
    private readonly receivedAt: Date,
    readonly permit: ApplicationJobQueuePermit,
    readonly usePermitScope: boolean,
    readonly reportError: ChannelDispatchErrorReporter | undefined
  ) {}

  run(): void | Promise<void> {
    return this.loop.dispatchReceived(
      this.topicMessage,
      this.signal,
      this.decodedHeader,
      this.receivedAt,
      this.permit
    );
  }

  finish(): void {
    try {
      closeMessages(this.topicMessage.parts as readonly Message[]);
    } finally {
      this.pending.leave();
    }
  }
}

class RouteInboundDispatchItem implements ChannelDispatchItem {
  constructor(
    private readonly loop: ZLinkRouteReceiveLoop,
    private readonly pending: PendingDispatchCounter,
    private readonly received: ZLinkChannelLoopReceived,
    private readonly signal: AbortSignal | undefined,
    private readonly receivedAt: Date,
    readonly permit: ApplicationJobQueuePermit,
    readonly usePermitScope: boolean,
    readonly reportError: ChannelDispatchErrorReporter | undefined
  ) {}

  run(): boolean | void | Promise<boolean | void> {
    return this.loop.dispatchReceived(this.received, this.signal, this.receivedAt, this.permit);
  }

  finish(consumed: boolean): void {
    try {
      if (!consumed) this.received.close();
    } finally {
      this.pending.leave();
    }
  }
}

export class ZLinkChannelReceiveLoop {
  //  The loop awaits between the two reads and stop() can land in that gap.
  //  Reading through a method keeps the second check honest; a field read stays
  //  narrowed to false across the await and is treated as dead code.
  private expired = false;
  expireApplication(): void {
    this.expired = true;
  }

  private stoppedFlag = false;

  private isStopped(): boolean {
    return this.stoppedFlag;
  }
  private running?: Promise<void>;
  private readonly pending = new PendingDispatchCounter();
  private readonly receiveOwner: symbol;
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
    private readonly reportError?: ChannelDispatchErrorReporter,
    private readonly roundRobin?: ZLinkReceiveRoundRobinCoordinator,
    private readonly applicationDispatchQueue = new ChannelDispatchQueue(),
    private readonly receivedAtClock: () => Date = () => new Date(),
    private readonly beforeRecv?: () => void,
    private readonly inspectAdmission?: () => ZLinkFrameworkErrorKind | undefined
  ) {
    this.receiveOwner = roundRobin?.register() ?? Symbol('channel-receive-owner');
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
      let drained = false;
      try {
        if (!rotation.tryReserve()) {
          await rotation.acquire(capacitySignal);
        }
        this.roundRobin?.setReady(this.receiveOwner, true);
        if (this.roundRobin?.tryAcquire(this.receiveOwner) !== false) {
          batch.reset();
          // Drain router monitor once per wakeup batch so peer addresses and
          // fences are current without paying a native monitor recv per message.
          if (this.beforeRecv !== undefined) {
            try {
              this.beforeRecv();
            } catch (error) {
              reportDispatchFailure(this.reportError, error);
            }
          }
          while (!this.isStopped() && !signalAborted(capacitySignal)) {
            const applicationJobPermit = rotation.take();
            if (applicationJobPermit === undefined) break;
            let queued = false;
            try {
              // Readiness can become stale during admission; recv owns no_data.
              const received = this.router.recv(1);
              if (received == null) {
                drained = true;
                this.poller.markDrained();
                this.roundRobin?.setReady(this.receiveOwner, false);
                break;
              }
              const receivedAt = this.receivedAtClock();
              const receivedAtMs = performance.now();
              const arrivalRejectionKind: ZLinkFrameworkErrorKind | null =
                this.inspectAdmission?.() ?? null;
              const receivedBytes =
                received.payload !== undefined
                  ? received.payload.byteLength
                  : messageBytes(received.parts);
              let classification: ReturnType<ZLinkChannelReceiveLoop['classify']>;
              try {
                classification = this.classify(received);
              } catch (error) {
                received.close();
                reportDispatchFailure(this.reportError, error);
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
                applicationJobPermit.markApplicationQueued(receivedBytes);
                queued = true;
                this.pending.enter();
                this.applicationDispatchQueue.enqueue(
                  new ChannelInboundDispatchItem(
                    this,
                    this.pending,
                    received,
                    signal,
                    receivedAt,
                    receivedAtMs,
                    arrivalRejectionKind,
                    applicationJobPermit,
                    this.dispatcher.hasFilters !== false || received.spotId != null,
                    this.reportError
                  )
                );
              }
              if (batch.record(receivedBytes)) break;
            } finally {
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
      if (!drained) await waitReceiveLoopTurn();
    }
  }

  /** Accepted work has ended when no handler runs and no reply waits for room. */
  async waitForAcceptedWork(signal?: AbortSignal): Promise<void> {
    await this.pending.waitForZero(signal);
    await this.dispatcher.replies?.whenEmpty(signal);
  }

  collectRunning(items: RunningApplication[]): void {
    this.applicationDispatchQueue.visitRunning((started) =>
      items.push({ owner: 'host', kind: 'handler', name: this.channelName, started })
    );
  }

  waitForHandlers(): Promise<void> {
    return this.pending.waitForZero();
  }

  async stop(signal?: AbortSignal): Promise<void> {
    this.stoppedFlag = true;
    this.capacityStop.abort();
    try {
      await this.running;
      await this.waitForHandlers();
      await this.dispatcher.replies?.whenEmpty(signal);
    } finally {
      this.roundRobin?.unregister(this.receiveOwner);
      this.poller.dispose();
    }
  }

  dispatchReceived(
    received: ZLinkChannelLoopReceived,
    signal: AbortSignal | undefined,
    receivedAt: Date,
    arrivalRejectionKind?: ZLinkFrameworkErrorKind | null,
    receivedAtMs?: number,
    permit?: ApplicationJobQueuePermit
  ): boolean | void | Promise<boolean | void> {
    return this.dispatcher.dispatch(
      received,
      this.router,
      signal,
      undefined,
      receivedAt,
      this.expired ? ZLinkFrameworkErrorKind.ShuttingDown : arrivalRejectionKind,
      receivedAtMs,
      permit
    );
  }

  private classify(received: {
    parts: readonly Message[];
    payload?: Buffer;
    routingId: unknown;
    replyToken: unknown | null;
  }):
    | { readonly kind: 'consumed'; readonly closeReceived: boolean }
    | { readonly kind: 'application' } {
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
  private expired = false;
  expireApplication(): void {
    this.expired = true;
  }

  private stoppedFlag = false;

  private isStopped(): boolean {
    return this.stoppedFlag;
  }
  private running?: Promise<void>;
  private readonly pending = new PendingDispatchCounter();
  private readonly receiveOwner: symbol;
  private readonly capacityStop = new AbortController();
  private readonly poller: ReturnType<ZLinkChannelBackendAdapter['createReadablePoller']>;

  constructor(
    private readonly adapter: ZLinkChannelBackendAdapter,
    private readonly subscriber: ZLinkBackendSubscriberSocket,
    private readonly dispatcher: ZLinkChannelPublishDispatchLoop,
    private readonly applicationJobQueue: ApplicationJobQueue,
    private readonly infrastructureHandler?: (
      topicMessage: ReturnType<ZLinkChannelBackendAdapter['createTopicMessage']>
    ) => boolean | ZLinkSubscriberInfrastructureResult,
    private readonly roundRobin?: ZLinkReceiveRoundRobinCoordinator,
    private readonly reportError?: ChannelDispatchErrorReporter,
    private readonly applicationDispatchQueue = new ChannelDispatchQueue(),
    private readonly receivedAtClock: () => Date = () => new Date(),
    private readonly publisherReadClock?: ServiceReadClock
  ) {
    this.poller = adapter.createReadablePoller(subscriber);
    this.receiveOwner = roundRobin?.register() ?? Symbol('subscriber-receive-owner');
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
      const applicationJobPermit = await this.acquirePermit(capacitySignal);
      if (applicationJobPermit === undefined) break;
      this.roundRobin?.setReady(this.receiveOwner, true);
      if (this.roundRobin?.tryAcquire(this.receiveOwner) === false) {
        applicationJobPermit.releaseAfterInternalProcessing();
        await waitReceiveLoopTurn();
        continue;
      }
      const topicMessage = this.adapter.createTopicMessage();
      if (this.publisherReadClock?.stopped === true)
        this.publisherReadClock.start(performance.now());
      if (!this.subscriber.subscribe(topicMessage, 1)) {
        this.poller.markDrained();
        applicationJobPermit.releaseAfterInternalProcessing();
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
        closeMessages(topicMessage.parts as readonly Message[]);
        reportDispatchFailure(this.reportError, error);
        continue;
      }
      if (classification.kind === 'consumed') {
        applicationJobPermit.releaseAfterInternalProcessing();
        closeMessages(topicMessage.parts as readonly Message[]);
        if (batch.record(receivedBytes)) {
          this.roundRobin?.release(this.receiveOwner);
          await batch.yieldAndReset();
        }
        continue;
      }
      if (this.isStopped() || signalAborted(signal)) {
        applicationJobPermit.releaseAfterInternalProcessing();
        closeMessages(topicMessage.parts as readonly Message[]);
        break;
      }
      applicationJobPermit.markApplicationQueued(receivedBytes);
      this.pending.enter();
      this.applicationDispatchQueue.enqueue(
        new SubscriberInboundDispatchItem(
          this,
          this.pending,
          topicMessage,
          signal,
          classification.decodedHeader,
          receivedAt,
          applicationJobPermit,
          this.dispatcher.hasFilters !== false,
          this.reportError
        )
      );
      if (batch.record(receivedBytes)) {
        this.roundRobin?.release(this.receiveOwner);
        await batch.yieldAndReset();
      }
    }
  }

  collectRunning(items: RunningApplication[]): void {
    this.applicationDispatchQueue.visitRunning((started) =>
      items.push({ owner: 'host', kind: 'handler', name: 'fanout', started })
    );
  }

  waitForHandlers(): Promise<void> {
    return this.pending.waitForZero();
  }

  async stop(_signal?: AbortSignal): Promise<void> {
    this.stoppedFlag = true;
    this.capacityStop.abort();
    try {
      await this.running;
      await this.waitForHandlers();
    } finally {
      this.roundRobin?.unregister(this.receiveOwner);
      this.poller.dispose();
    }
  }

  dispatchReceived(
    topicMessage: ReturnType<ZLinkChannelBackendAdapter['createTopicMessage']>,
    signal: AbortSignal | undefined,
    decodedHeader: ZLinkChannelEnvelopeHeader | undefined,
    receivedAt: Date,
    permit?: ApplicationJobQueuePermit
  ): void | Promise<void> {
    if (this.expired) return;
    return this.dispatcher.dispatch(topicMessage, signal, decodedHeader, receivedAt, permit);
  }

  private async acquirePermit(signal: AbortSignal): Promise<ApplicationJobQueuePermit | undefined> {
    try {
      return await new Promise<ApplicationJobQueuePermit>((resolve, reject) => {
        const permit = this.applicationJobQueue.acquireOrResume(
          resolve,
          reject,
          signal,
          'unpausable'
        );
        if (permit !== undefined) {
          resolve(permit);
          return;
        }
        this.publisherReadClock?.stop(performance.now());
        // A ClientServer Server may still receive, so this wait must not keep the shared turn.
        this.roundRobin?.setReady(this.receiveOwner, false);
        this.roundRobin?.release(this.receiveOwner);
      });
    } catch (error) {
      if (this.isStopped() || signal.aborted) return undefined;
      throw error;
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
  private expired = false;
  expireApplication(): void {
    this.expired = true;
  }

  private stoppedFlag = false;

  private isStopped(): boolean {
    return this.stoppedFlag;
  }
  private running?: Promise<void>;
  private readonly pending = new PendingDispatchCounter();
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
    private readonly reportError?: ChannelDispatchErrorReporter,
    private readonly applicationDispatchQueue = new ChannelDispatchQueue(),
    private readonly receivedAtClock: () => Date = () => new Date()
  ) {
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
      const received = this.router.recv(1);
      if (received == null) {
        applicationJobPermit.releaseAfterInternalProcessing();
        this.poller.markDrained();
        releaseRawReceive();
        this.roundRobin?.setReady(this.receiveOwner, false);
        this.roundRobin?.release(this.receiveOwner);
        batch.reset();
        if (!(await this.poller.waitForReadable(capacitySignal))) break;
        continue;
      }
      const receivedAt = this.receivedAtClock();
      const receivedBytes =
        received.payload !== undefined ? received.payload.byteLength : messageBytes(received.parts);
      let infrastructure: boolean | Promise<void> | undefined;
      try {
        infrastructure = this.dispatcher.dispatchInfrastructure?.(received);
      } catch (error) {
        applicationJobPermit.releaseAfterInternalProcessing();
        releaseRawReceive();
        received.close();
        reportDispatchFailure(this.reportError, error);
        continue;
      }
      if (infrastructure !== undefined && infrastructure !== false) {
        applicationJobPermit.releaseAfterInternalProcessing();
        if (infrastructure === true) {
          releaseRawReceive();
        } else {
          // submit() transfers the parts to Core before returning its admission
          // Promise. Track that terminal without serializing the single route
          // receiver; the held reservation bounds pending infrastructure sends.
          this.pending.enter();
          infrastructure.then(
            () => {
              releaseRawReceive();
              this.pending.leave();
            },
            (error: unknown) => {
              received.close();
              releaseRawReceive();
              this.pending.leave();
              reportDispatchFailure(this.reportError, error);
            }
          );
        }
        if (batch.record(receivedBytes)) {
          this.roundRobin?.release(this.receiveOwner);
          await batch.yieldAndReset();
        }
        continue;
      }
      if (this.isStopped() || signalAborted(signal)) {
        applicationJobPermit.releaseAfterInternalProcessing();
        releaseRawReceive();
        received.close();
        break;
      }
      applicationJobPermit.markApplicationQueued(receivedBytes);
      this.pending.enter();
      this.applicationDispatchQueue.enqueue(
        new RouteInboundDispatchItem(
          this,
          this.pending,
          received,
          signal,
          receivedAt,
          applicationJobPermit,
          this.dispatcher.hasFilters !== false,
          this.reportError
        )
      );
      releaseRawReceive();
      if (batch.record(receivedBytes)) {
        this.roundRobin?.release(this.receiveOwner);
        await batch.yieldAndReset();
      }
    }
  }

  collectRunning(items: RunningApplication[]): void {
    this.applicationDispatchQueue.visitRunning((started) =>
      items.push({ owner: 'host', kind: 'handler', name: 'route', started })
    );
  }

  waitForHandlers(): Promise<void> {
    return this.pending.waitForZero();
  }

  async stop(_signal?: AbortSignal): Promise<void> {
    this.stoppedFlag = true;
    this.capacityStop.abort();
    try {
      await this.running;
      await this.waitForHandlers();
    } finally {
      this.roundRobin?.unregister(this.receiveOwner);
      this.poller.dispose();
    }
  }

  dispatchReceived(
    received: ZLinkChannelLoopReceived,
    signal: AbortSignal | undefined,
    receivedAt: Date,
    permit?: ApplicationJobQueuePermit
  ): boolean | void | Promise<boolean | void> {
    return this.dispatcher.dispatch(
      received,
      this.router,
      signal,
      tryDecodeChannelHeader(received.parts, this.dispatcher.flowEnabled?.() ?? true),
      true,
      receivedAt,
      this.expired,
      permit
    );
  }

  private async acquirePermit(signal: AbortSignal): Promise<ApplicationJobQueuePermit | undefined> {
    try {
      return await this.applicationJobQueue.acquire(signal, 'remote');
    } catch (error) {
      if (this.isStopped() || signal.aborted) return undefined;
      throw error;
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
