import { randomBytes } from 'node:crypto';
import type { ZLinkInstanceSpot, ZLinkInstanceSpotContext } from '../../contracts';
import { ZLinkPacket } from '../../contracts/Handlers/Attributes';
import type { ZLinkLocationOwnerToken } from '../locations/internal-location-contracts';
import {
  admissionEnqueueName,
  admissionNodeReportName,
  admissionAdmitPermitName,
  admissionReleasePermitName,
  admissionConnectionKey,
  admissionNodeKey,
  admissionSessionIdentity,
  readEnqueue,
  readReport,
  readAdmitPermit,
  readReleasePermit,
  type AdmissionConnection,
  type AdmissionDelivery,
  type AdmissionEnqueueReply,
  type AdmissionNodeIdentity,
  type AdmissionOwner,
  type AdmissionPosition,
  type AdmissionReport,
  type AdmissionReportReply,
  type AdmissionTicket,
  type AdmitPermitReply,
  type AdmitPermitRequest,
  type ReleasePermitMessage
} from './admission-queue-messages';
import { AdmissionTickets } from './admission-tickets';

const ticketLifetimeMs = 30_000;
const reportValidityMs = 3_000;
const positionPushIntervalMs = 5_000;
const maintenancePeriodMs = 1_000;

interface Waiter {
  readonly connection: AdmissionConnection;
  ticket?: AdmissionTicket;
  expiresAt?: number;
  ticketDelivery?: 'sent' | 'used';
  lastPosition?: AdmissionPosition;
  lastPositionAt?: number;
}

interface ReportState {
  readonly receivedAt: number;
  readonly available: number;
  issued: number;
}

// An implicit treap stores FIFO order. Each subtree also counts unissued
// sessions, so a ticket keeps its place without contributing to positions.
class Entry {
  readonly priority = Math.random();
  left: Entry | undefined;
  right: Entry | undefined;
  parent: Entry | undefined;
  size = 1;
  count: number;
  constructor(
    readonly waiter: Waiter,
    readonly deadline = false
  ) {
    this.count = weight(this);
  }
}

function weight(entry: Entry): number {
  return Number(
    entry.deadline ? entry.waiter.ticketDelivery !== 'used' : entry.waiter.ticket === undefined
  );
}

function refresh(entry: Entry): Entry {
  if (entry.left !== undefined) entry.left.parent = entry;
  if (entry.right !== undefined) entry.right.parent = entry;
  entry.parent = undefined;
  entry.size = 1 + (entry.left?.size ?? 0) + (entry.right?.size ?? 0);
  entry.count = weight(entry) + (entry.left?.count ?? 0) + (entry.right?.count ?? 0);
  return entry;
}

function merge(left: Entry | undefined, right: Entry | undefined): Entry | undefined {
  if (left === undefined || right === undefined) {
    const root = left ?? right;
    if (root !== undefined) root.parent = undefined;
    return root;
  }
  if (left.priority > right.priority) {
    left.right = merge(left.right, right);
    return refresh(left);
  }
  right.left = merge(left, right.left);
  return refresh(right);
}

type Root = Entry | undefined;
function split(root: Root, offset: number): [Root, Root] {
  if (root === undefined) return [undefined, undefined];
  const size = root.left?.size ?? 0;
  if (offset <= size) {
    const [head, tail] = split(root.left, offset);
    root.left = tail;
    return [head, refresh(root)];
  }
  const [head, tail] = split(root.right, offset - size - 1);
  root.right = head;
  return [refresh(root), tail];
}

function rank(entry: Entry, field: 'size' | 'count'): number {
  let before = entry.left?.[field] ?? 0;
  while (entry.parent !== undefined) {
    const parent = entry.parent;
    if (parent.right === entry)
      before += (parent.left?.[field] ?? 0) + (field === 'size' ? 1 : weight(parent));
    entry = parent;
  }
  return before;
}

function* ordered(root: Root): IterableIterator<Waiter> {
  if (root === undefined) return;
  yield* ordered(root.left);
  yield root.waiter;
  yield* ordered(root.right);
}

interface Pending {
  first?: PendingLink;
  last?: PendingLink;
}
interface PendingLink {
  entry: Entry;
  previous?: PendingLink;
  next?: PendingLink;
}

class WaiterIndex {
  private root: Root;
  private readonly entries = new Map<string, Entry>();
  private readonly pending = new Map<string, Pending>();
  private readonly links = new Map<Waiter, PendingLink>();
  // A separate tree sorts by UTC expiry, independent of FIFO and clock jumps.
  private deadlines: Root;
  private readonly expiry = new Map<Waiter, Entry>();

  values() {
    return ordered(this.root);
  }
  get(key: string) {
    return this.entries.get(key)?.waiter;
  }
  position(waiter: Waiter) {
    return rank(this.links.get(waiter)!.entry, 'count') + 1;
  }

  private due(utcNow: number, reservations = false): number {
    let count = 0;
    let current = this.deadlines;
    while (current !== undefined) {
      if (ticketExpired(current.waiter, utcNow)) {
        count += reservations
          ? weight(current) + (current.left?.count ?? 0)
          : 1 + (current.left?.size ?? 0);
        current = current.right;
      } else current = current.left;
    }
    return count;
  }

  reserved(utcNow: number) {
    // Used tickets remain indexed for expiry but carry zero reservation weight.
    return (this.deadlines?.count ?? 0) - this.due(utcNow, true);
  }

  expire(utcNow: number) {
    while (this.deadlines !== undefined) {
      let first = this.deadlines;
      while (first.left !== undefined) first = first.left;
      if (!ticketExpired(first.waiter, utcNow)) break;
      this.delete(admissionConnectionKey(first.waiter.connection));
    }
  }

  private remove(root: Root, entry: Entry) {
    const [head, rest] = split(root, rank(entry, 'size'));
    const [, tail] = split(rest, 1);
    return merge(head, tail);
  }

  delete(key: string) {
    const entry = this.entries.get(key);
    if (entry === undefined) return;
    this.unindex(entry.waiter);
    this.root = this.remove(this.root, entry);
    this.entries.delete(key);
  }

  private unindex(waiter: Waiter) {
    const deadline = this.expiry.get(waiter);
    if (deadline !== undefined) {
      this.deadlines = this.remove(this.deadlines, deadline);
      this.expiry.delete(waiter);
    }
    const link = this.links.get(waiter);
    if (link === undefined) return;
    const node = admissionNodeKey(waiter.connection);
    const queue = this.pending.get(node)!;
    if (link.previous !== undefined) link.previous.next = link.next;
    else queue.first = link.next;
    if (link.next !== undefined) link.next.previous = link.previous;
    else queue.last = link.previous;
    if (queue.first === undefined) this.pending.delete(node);
    this.links.delete(waiter);
  }

  set(key: string, waiter: Waiter, offset = this.root?.size ?? 0) {
    const entry = new Entry(waiter);
    const [head, tail] = split(this.root, offset);
    this.root = merge(merge(head, entry), tail);
    this.entries.set(key, entry);
    if (waiter.ticket !== undefined) this.trackTicket(waiter);
    else {
      const node = admissionNodeKey(waiter.connection);
      const queue: Pending = this.pending.get(node) ?? {};
      const link: PendingLink = { entry };
      if (queue.first === undefined) queue.first = queue.last = link;
      else if (offset < rank(queue.first.entry, 'size')) {
        link.next = queue.first;
        queue.first.previous = link;
        queue.first = link;
      } else {
        link.previous = queue.last;
        queue.last!.next = link;
        queue.last = link;
      }
      this.links.set(waiter, link);
      this.pending.set(node, queue);
    }
  }

  requeue(key: string, connection: AdmissionConnection) {
    const first = this.pending.get(admissionNodeKey(connection))?.first;
    const offset = Math.min(
      rank(this.entries.get(key)!, 'size'),
      first !== undefined ? rank(first.entry, 'size') : Infinity
    );
    this.delete(key);
    this.set(key, { connection }, offset);
  }

  // Merge eligible node heads in FIFO order. Issuing changes counts but
  // never changes physical ranks, so other candidates keep their keys.
  *eligible(nodes: Iterable<string>, available: (node: string) => boolean) {
    const heap: { offset: number; link: PendingLink }[] = [];
    const push = (link: PendingLink) => {
      const item = { offset: rank(link.entry, 'size'), link };
      let index = heap.length;
      while (index > 0) {
        const parent = (index - 1) >>> 1;
        if (heap[parent]!.offset <= item.offset) break;
        heap[index] = heap[parent]!;
        index = parent;
      }
      heap[index] = item;
    };
    for (const node of nodes) {
      const first = this.pending.get(node)?.first;
      if (first !== undefined && available(node)) push(first);
    }
    while (heap.length > 0) {
      const { link } = heap[0]!;
      const tail = heap.pop()!;
      if (heap.length > 0) {
        let index = 0;
        while (2 * index + 1 < heap.length) {
          let child = 2 * index + 1;
          if (child + 1 < heap.length && heap[child + 1]!.offset < heap[child]!.offset) child++;
          if (heap[child]!.offset >= tail.offset) break;
          heap[index] = heap[child]!;
          index = child;
        }
        heap[index] = tail;
      }
      const { waiter } = link.entry;
      yield waiter;
      if (link.next !== undefined && available(admissionNodeKey(waiter.connection)))
        push(link.next);
    }
  }

  trackTicket(waiter: Waiter) {
    this.unindex(waiter);
    const entry = this.entries.get(admissionConnectionKey(waiter.connection))!;
    for (let cursor: Root = entry; cursor !== undefined;) {
      const parent: Root = cursor.parent;
      refresh(cursor);
      cursor.parent = parent;
      cursor = parent;
    }
    const deadline = new Entry(waiter, true);
    const [head, tail] = split(this.deadlines, this.due(waiter.expiresAt ?? Infinity));
    this.deadlines = merge(merge(head, deadline), tail);
    this.expiry.set(waiter, deadline);
  }
}

interface AdmissionQueueSnapshot {
  readonly waiters: readonly Waiter[];
  readonly permits: ReadonlyMap<string, AdmitPermitRequest>;
}

export class AdmissionQueueSpot {
  readonly epoch: string;
  private readonly waiting = new WaiterIndex();
  private readonly reports = new Map<string, ReportState>();
  private readonly permits: Map<string, AdmitPermitRequest>;
  private issuedAt: number[] = [];

  constructor(
    private readonly tickets: AdmissionTickets,
    private readonly globalLimit?: number,
    epoch = AdmissionTickets.newEpoch(),
    private readonly now = () => performance.now(),
    private readonly utcNow = Date.now,
    initial?: AdmissionQueueSnapshot
  ) {
    this.epoch = String(epoch);
    const snapshot = new Map(
      initial?.waiters.map((waiter) => [admissionConnectionKey(waiter.connection), waiter])
    );
    for (const [key, waiter] of snapshot) this.waiting.set(key, { ...waiter });
    this.permits = new Map(initial?.permits);
  }

  get runningPermits(): number {
    return this.permits.size;
  }

  get permitLimitReached(): boolean {
    return this.permits.size >= (this.globalLimit ?? 0);
  }

  waiters(): readonly Readonly<Waiter>[] {
    return [...this.waiting.values()].filter((waiter) => waiter.ticketDelivery !== 'used');
  }

  enqueue(connection: AdmissionConnection): AdmissionEnqueueReply {
    const now = this.now();
    const utcNow = this.utcNow();
    this.expire(now, utcNow);
    const key = admissionConnectionKey(connection);
    let waiter = this.waiting.get(key);
    if (waiter === undefined) {
      waiter = { connection };
      this.waiting.set(key, waiter);
      this.issue(now, utcNow);
    }
    const session = admissionSessionIdentity(connection);
    if (waiter.ticket !== undefined) {
      waiter.ticketDelivery ??= 'sent';
      return { epoch: this.epoch, delivery: { ...session, kind: 'ticket', ...waiter.ticket } };
    }
    const position = this.positionOf(waiter);
    waiter.lastPosition = position;
    waiter.lastPositionAt = now;
    return { epoch: this.epoch, delivery: { ...session, kind: 'position', ...position } };
  }

  async report(
    report: AdmissionReport,
    reclaimEndedLeases: () => Promise<void>
  ): Promise<AdmissionReportReply> {
    let now = this.now();
    const node = admissionNodeKey(report);
    let utcNow = this.utcNow();
    this.expire(now, utcNow);
    this.reconcilePermits(report, node);
    this.reports.set(node, {
      receivedAt: now,
      available: Math.max(0, report.limit - report.inFlight),
      issued: 0
    });
    const { nodeRid, nodeLifecycleGeneration } = report;
    for (const session of report.usedTickets) {
      const key = admissionConnectionKey({ nodeRid, nodeLifecycleGeneration, ...session });
      const waiter = this.waiting.get(key);
      if (waiter?.ticket === undefined) {
        this.waiting.delete(key);
      } else {
        waiter.ticketDelivery = 'used';
        this.waiting.trackTicket(waiter);
      }
    }
    for (const session of report.endedSessions) {
      this.waiting.delete(admissionConnectionKey({ nodeRid, nodeLifecycleGeneration, ...session }));
    }
    if (this.issue(now, utcNow, this.permits.size > 0)) {
      await reclaimEndedLeases();
      now = this.now();
      utcNow = this.utcNow();
      this.expire(now, utcNow);
      this.issue(now, utcNow);
    }
    return { epoch: this.epoch, deliveries: this.takeDeliveries(node, now) };
  }

  admit(request: AdmitPermitRequest): AdmitPermitReply {
    const key = admissionConnectionKey(request);
    const waiter = this.waiting.get(key);
    if (waiter?.ticket === undefined || ticketExpired(waiter, this.utcNow())) {
      return { granted: false };
    }
    if (request.epoch !== this.epoch || this.permitLimitReached) {
      this.waiting.requeue(key, waiter.connection);
      return { granted: false };
    }
    // Release carries the node incarnation and permit ID, with no Spot epoch.
    let permitId: string;
    do {
      permitId = String(randomBytes(8).readBigUInt64BE());
    } while (permitId === '0' || this.permits.has(permitId));
    this.permits.set(permitId, request);
    return { granted: true, permitId };
  }

  release(release: ReleasePermitMessage): void {
    const permit = this.permits.get(release.permitId);
    if (permit !== undefined && admissionNodeKey(release) === admissionNodeKey(permit)) {
      this.permits.delete(release.permitId);
    }
  }

  owners(): readonly AdmissionOwner[] {
    const owners = new Map<string, AdmissionOwner>();
    for (const { ownerId, leaseGeneration } of this.permits.values()) {
      owners.set(JSON.stringify([ownerId, leaseGeneration]), { ownerId, leaseGeneration });
    }
    return [...owners.values()];
  }

  ownerLeaseEnded(owner: AdmissionOwner): void {
    for (const [id, permit] of this.permits) {
      if (sameOwner(permit, owner)) this.permits.delete(id);
    }
  }

  advance(): void {
    this.expire(this.now(), this.utcNow());
  }

  budget(node: AdmissionNodeIdentity, now = this.now()): number {
    return Math.min(
      this.remainingNodeBudget(admissionNodeKey(node), now),
      this.remainingGlobalBudget(this.utcNow())
    );
  }

  private remainingNodeBudget(node: string, now: number): number {
    const report = this.reports.get(node);
    return report === undefined || now - report.receivedAt > reportValidityMs
      ? 0
      : Math.max(0, report.available - report.issued);
  }

  private remainingGlobalBudget(utcNow: number): number {
    if (this.globalLimit === undefined) return Infinity;
    return Math.max(0, this.globalLimit - this.permits.size - this.waiting.reserved(utcNow));
  }
  private reconcilePermits(report: AdmissionReport, node: string): void {
    if (this.permits.size === 0) return;
    const held = new Set(report.heldPermits);
    const resolved = BigInt(report.resolvedRequestSeq);
    for (const [id, permit] of this.permits) {
      if (
        admissionNodeKey(permit) === node &&
        BigInt(permit.requestSeq) <= resolved &&
        !held.has(id)
      ) {
        this.permits.delete(id);
      }
    }
  }

  private expire(now: number, utcNow: number): void {
    this.waiting.expire(utcNow);
    for (const [key, report] of this.reports) {
      if (now - report.receivedAt > reportValidityMs) this.reports.delete(key);
    }
    const cutoff = now - ticketLifetimeMs;
    const firstRecent = this.issuedAt.findIndex((issuedAt) => issuedAt > cutoff);
    if (firstRecent !== 0)
      this.issuedAt = firstRecent === -1 ? [] : this.issuedAt.slice(firstRecent);
  }

  private issue(now: number, utcNow: number, detectBlockedWaiter = false): boolean {
    let globalBudget = this.remainingGlobalBudget(utcNow);
    if (globalBudget === 0 && !detectBlockedWaiter) return false;
    for (const waiter of this.waiting.eligible(
      this.reports.keys(),
      (node) => this.remainingNodeBudget(node, now) > 0
    )) {
      if (globalBudget === 0) return true;
      const node = admissionNodeKey(waiter.connection);
      const expiresAt = utcNow + ticketLifetimeMs;
      waiter.ticket = {
        ticket: this.tickets.issue(waiter.connection, BigInt(this.epoch), expiresAt),
        expiresInMs: ticketLifetimeMs
      };
      waiter.expiresAt = expiresAt;
      this.waiting.trackTicket(waiter);
      this.reports.get(node)!.issued++;
      this.issuedAt.push(now);
      globalBudget--;
      if (globalBudget === 0 && !detectBlockedWaiter) break;
    }
    return false;
  }

  private positionOf(target: Waiter): AdmissionPosition {
    return this.position(this.waiting.position(target));
  }
  private position(position: number): AdmissionPosition {
    return { position, estimatedWaitMs: estimateWaitMs(position, this.issuedAt.length) };
  }

  private takeDeliveries(node: string, now: number): AdmissionDelivery[] {
    const deliveries: AdmissionDelivery[] = [];
    let position = 0;
    for (const waiter of this.waiting.values()) {
      if (waiter.ticket === undefined) position++;
      if (admissionNodeKey(waiter.connection) !== node) continue;
      if (waiter.ticket !== undefined) {
        if (waiter.ticketDelivery === undefined) {
          waiter.ticketDelivery = 'sent';
          deliveries.push({
            ...admissionSessionIdentity(waiter.connection),
            kind: 'ticket',
            ...waiter.ticket
          });
        }
        continue;
      }
      const update = this.position(position);
      if (
        waiter.lastPosition?.position !== update.position ||
        waiter.lastPosition.estimatedWaitMs !== update.estimatedWaitMs ||
        now - (waiter.lastPositionAt ?? 0) >= positionPushIntervalMs
      ) {
        waiter.lastPosition = update;
        waiter.lastPositionAt = now;
        deliveries.push({
          ...admissionSessionIdentity(waiter.connection),
          kind: 'position',
          ...update
        });
      }
    }
    return deliveries;
  }
}

function ticketExpired(waiter: Waiter, utcNow: number): boolean {
  return waiter.expiresAt !== undefined && waiter.expiresAt <= utcNow;
}

function sameOwner(left: AdmissionOwner, right: AdmissionOwner): boolean {
  return left.ownerId === right.ownerId && left.leaseGeneration === right.leaseGeneration;
}

export function estimateWaitMs(position: number, ticketsLast30Seconds: number): number {
  const rate = ticketsLast30Seconds / 30;
  return Math.min(2_147_483_647, Math.ceil((position * 1_000) / (rate === 0 ? 1 : rate)));
}

interface AdmissionQueueInstance extends ZLinkInstanceSpot {
  readonly queue: AdmissionQueueSpot;
  readonly isOwnerLive: (owner: ZLinkLocationOwnerToken, signal?: AbortSignal) => Promise<boolean>;
}

export function admissionQueueInstanceFactory(
  tickets: AdmissionTickets,
  globalLimit: number | undefined,
  isOwnerLive: AdmissionQueueInstance['isOwnerLive']
): new (context: ZLinkInstanceSpotContext) => ZLinkInstanceSpot {
  return class AdmissionQueueInstanceSpot implements AdmissionQueueInstance {
    readonly queue = new AdmissionQueueSpot(tickets, globalLimit);
    readonly isOwnerLive = isOwnerLive;

    constructor(readonly context: ZLinkInstanceSpotContext) {}

    configure(): void {
      this.context.handlers
        .addPacket(EnqueueHandler)
        .addPacket(NodeReportHandler)
        .addPacket(AdmitPermitHandler)
        .addPacket(ReleasePermitHandler)
        .addTimerHandler(QueueMaintenance);
    }

    async onInitialize(signal?: AbortSignal): Promise<void> {
      await this.context.addTimer(
        'admission-queue',
        maintenancePeriodMs,
        QueueMaintenance,
        undefined,
        signal
      );
    }
  };
}

@ZLinkPacket(admissionEnqueueName)
class EnqueueHandler {
  async handle(spot: AdmissionQueueInstance, request: unknown): Promise<AdmissionEnqueueReply> {
    return spot.queue.enqueue(readEnqueue(request).connection);
  }
}

@ZLinkPacket(admissionNodeReportName)
class NodeReportHandler {
  async handle(spot: AdmissionQueueInstance, request: unknown): Promise<AdmissionReportReply> {
    return spot.queue.report(readReport(request), () => reclaimEndedLeases(spot));
  }
}

class QueueMaintenance {
  async handle(spot: AdmissionQueueInstance): Promise<void> {
    spot.queue.advance();
  }
}

@ZLinkPacket(admissionAdmitPermitName)
class AdmitPermitHandler {
  async handle(spot: AdmissionQueueInstance, request: unknown): Promise<AdmitPermitReply> {
    const permit = readAdmitPermit(request);
    if (spot.queue.permitLimitReached) await reclaimEndedLeases(spot);
    return spot.queue.admit(permit);
  }
}

async function reclaimEndedLeases(spot: AdmissionQueueInstance): Promise<void> {
  const owners = spot.queue.owners();
  if (owners.length === 0) return;
  const ended = await spot.context
    .runIoWorker(async (signal) => {
      const live = await Promise.all(
        owners.map(({ ownerId, leaseGeneration }) =>
          spot.isOwnerLive({ ownerId, leaseGeneration: BigInt(leaseGeneration) }, signal)
        )
      );
      return owners.filter((_, index) => live[index] === false);
    })
    .yield();
  for (const owner of ended) spot.queue.ownerLeaseEnded(owner);
}

@ZLinkPacket(admissionReleasePermitName)
class ReleasePermitHandler {
  async handle(spot: AdmissionQueueInstance, request: unknown): Promise<void> {
    spot.queue.release(readReleasePermit(request));
  }
}
