import { DEFAULT_REQUEST_TIMEOUT_MS } from '../../contracts/Configuration/Registration';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import { createAbortError, throwIfAborted } from '../abort';
import { ZLinkFrameworkErrorKind } from '../../contracts/Errors/ZLinkFrameworkException';
import {
  admissionConnectionKey,
  admissionSessionIdentity,
  readAdmitPermitReply,
  readEnqueueReply,
  readReportReply,
  type AdmissionConnection,
  type AdmissionEnqueueReply,
  type AdmissionSessionIdentity,
  type AdmissionNodeIdentity,
  type AdmissionOwner,
  type AdmissionReport,
  type AdmissionReportReply,
  type AdmitPermitRequest,
  type ReleasePermitMessage
} from './admission-queue-messages';
import type { AdmissionTickets } from './admission-tickets';

interface AdmissionQueueNodePorts {
  readonly signal?: AbortSignal;
  readonly local: () => AdmissionNodeIdentity | undefined;
  readonly owner: () => AdmissionOwner | undefined;
  readonly limit: () => number;
  readonly inFlight: () => number;
  readonly report: (report: AdmissionReport) => Promise<unknown>;
  readonly acquire: (request: AdmitPermitRequest) => Promise<unknown>;
  readonly release: (release: ReleasePermitMessage) => void;
  readonly error: (error: unknown) => void;
  readonly requestTimeoutMs?: number;
  readonly schedule?: (callback: () => void, delayMs: number) => () => void;
  readonly now?: () => number;
}

export type AdmissionResult =
  | { readonly kind: 'admitted'; readonly release: () => void }
  | { readonly kind: 'queueRequired' }
  | { readonly kind: 'unavailable' };

const maxConcurrentEnqueues = 16;

type SubmitEnqueue = (timeoutMs: number, signal: AbortSignal) => Promise<unknown>;

interface EnqueueCaller {
  readonly deadline: number;
  readonly resolve: (reply: AdmissionEnqueueReply) => void;
  readonly reject: (error: unknown) => void;
  readonly cancel: () => void;
  readonly signal?: AbortSignal;
  readonly entry: WaitingEnqueue;
  prev?: EnqueueCaller;
  next?: EnqueueCaller;
  entryPrev?: EnqueueCaller;
  entryNext?: EnqueueCaller;
}

interface WaitingEnqueue {
  readonly key?: string;
  readonly submit: SubmitEnqueue;
  readonly callers: Set<EnqueueCaller>;
  latestCaller?: EnqueueCaller;
  controller?: AbortController;
  prev?: WaitingEnqueue;
  next?: WaitingEnqueue;
  queued: boolean;
}

function scheduleExpiry(callback: () => void, delayMs: number): () => void {
  const timer = setTimeout(callback, delayMs);
  timer.unref();
  return () => clearTimeout(timer);
}

function enqueueTimeout(): Error {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
    'Admission enqueue exceeded its end-to-end deadline.',
    true
  );
}

export class AdmissionQueueNode {
  private activeEnqueues = 0;
  private waitingHead?: WaitingEnqueue;
  private waitingTail?: WaitingEnqueue;
  private readonly bySession = new Map<string, WaitingEnqueue>();
  private earliest?: EnqueueCaller;
  private latest?: EnqueueCaller;
  private timer?: { deadline: number; cancel: () => void };
  private epoch?: string;
  private requestSeq = 0n;
  private readonly pending = new Set<bigint>();
  private readonly held = new Map<string, string>();
  private readonly used = new Map<string, AdmissionSessionIdentity>();
  private readonly ended = new Map<string, AdmissionSessionIdentity>();
  private reporting = false;

  constructor(
    private readonly tickets: AdmissionTickets,
    readonly globalLimitEnabled: boolean,
    private readonly ports: AdmissionQueueNodePorts
  ) {
    ports.signal?.addEventListener(
      'abort',
      () => {
        while (this.earliest !== undefined) this.earliest.cancel();
      },
      { once: true }
    );
  }

  connection(streamName: string, sessionRid: string): AdmissionConnection | undefined {
    const local = this.ports.local();
    return local === undefined ? undefined : { ...local, streamName, sessionRid };
  }

  verify(connection: AdmissionConnection, ticket: string | undefined): string | undefined {
    const epoch = this.epoch;
    if (epoch === undefined) return undefined;
    const now = this.ports.now?.() ?? Date.now();
    return this.tickets.verify(ticket, connection, BigInt(epoch), now) ? epoch : undefined;
  }

  async admit(connection: AdmissionConnection, epoch: string): Promise<AdmissionResult> {
    if (!this.globalLimitEnabled) return { kind: 'admitted', release: () => {} };
    const owner = this.ports.owner();
    if (owner === undefined) return { kind: 'unavailable' };
    const requestSeq = ++this.requestSeq;
    this.pending.add(requestSeq);
    try {
      const reply = readAdmitPermitReply(
        await this.ports.acquire({
          ...connection,
          ...owner,
          epoch,
          requestSeq: String(requestSeq)
        })
      );
      if (!reply.granted) return { kind: 'queueRequired' };
      const { permitId } = reply;
      if (this.epoch !== epoch) return { kind: 'queueRequired' };
      this.held.set(permitId, epoch);
      return {
        kind: 'admitted',
        release: () => {
          if (this.held.get(permitId) !== epoch) return;
          this.held.delete(permitId);
          this.ports.release({
            nodeRid: connection.nodeRid,
            nodeLifecycleGeneration: connection.nodeLifecycleGeneration,
            permitId
          });
        }
      };
    } catch (error) {
      this.ports.error(error);
      return { kind: 'unavailable' };
    } finally {
      this.pending.delete(requestSeq);
    }
  }

  ticketUsed(connection: AdmissionConnection): void {
    this.used.set(admissionConnectionKey(connection), admissionSessionIdentity(connection));
  }

  sessionEnded(connection: AdmissionConnection): void {
    const key = admissionConnectionKey(connection);
    this.ended.set(key, admissionSessionIdentity(connection));
    const entry = this.bySession.get(key);
    if (entry !== undefined) this.finish(entry, undefined, createAbortError());
  }

  snapshot(): Pick<AdmissionReport, 'resolvedRequestSeq' | 'heldPermits'> {
    const firstPending = this.pending.keys().next().value;
    return {
      resolvedRequestSeq: String(firstPending === undefined ? this.requestSeq : firstPending - 1n),
      heldPermits: [...this.held.keys()]
    };
  }

  async enqueue(
    submit: SubmitEnqueue,
    { signal, connection }: { signal?: AbortSignal; connection?: AdmissionConnection } = {}
  ): Promise<AdmissionEnqueueReply> {
    const deadline = this.now() + (this.ports.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS);
    throwIfAborted(this.ports.signal);
    throwIfAborted(signal);
    this.expire();
    return new Promise<AdmissionEnqueueReply>((resolve, reject) => {
      const key = connection === undefined ? undefined : admissionConnectionKey(connection);
      const existing = key === undefined ? undefined : this.bySession.get(key);
      const entry = existing ?? this.join(key, submit);
      const caller: EnqueueCaller = {
        entry,
        deadline,
        resolve,
        reject,
        signal,
        cancel: () => {
          this.removeCaller(caller);
          reject(createAbortError());
        },
        prev: this.latest
      };
      entry.callers.add(caller);
      caller.entryPrev = entry.latestCaller;
      if (entry.latestCaller !== undefined) entry.latestCaller.entryNext = caller;
      entry.latestCaller = caller;
      signal?.addEventListener('abort', caller.cancel, { once: true });
      // All callers have the same budget, so arrival order is also deadline order.
      this.latest = caller;
      if (caller.prev === undefined) {
        this.earliest = caller;
        this.armTimer();
      } else caller.prev.next = caller;
      this.drainEnqueues();
    });
  }

  private now(): number {
    return this.ports.now?.() ?? Math.floor(performance.now());
  }

  private armTimer(): void {
    const deadline = this.earliest?.deadline;
    if (this.timer?.deadline === deadline) return;
    this.timer?.cancel();
    this.timer = undefined;
    if (deadline === undefined) return;
    const schedule = this.ports.schedule ?? scheduleExpiry;
    const cancel = schedule(
      () => {
        this.timer = undefined;
        this.expire();
        this.armTimer();
      },
      Math.max(0, deadline - this.now())
    );
    this.timer = { deadline, cancel };
  }

  private expire(): void {
    while (this.earliest !== undefined && this.earliest.deadline <= this.now()) {
      const caller = this.earliest;
      this.removeCaller(caller);
      caller.reject(enqueueTimeout());
    }
  }

  private join(key: string | undefined, submit: SubmitEnqueue): WaitingEnqueue {
    const entry: WaitingEnqueue = {
      key,
      submit,
      callers: new Set(),
      queued: true,
      prev: this.waitingTail
    };
    if (this.waitingTail === undefined) this.waitingHead = entry;
    else this.waitingTail.next = entry;
    this.waitingTail = entry;
    if (key !== undefined) this.bySession.set(key, entry);
    return entry;
  }

  private unlink(entry: WaitingEnqueue): void {
    if (entry.prev === undefined) this.waitingHead = entry.next;
    else entry.prev.next = entry.next;
    if (entry.next === undefined) this.waitingTail = entry.prev;
    else entry.next.prev = entry.prev;
    entry.prev = undefined;
    entry.next = undefined;
    entry.queued = false;
  }

  private removeCaller(caller: EnqueueCaller): void {
    caller.signal?.removeEventListener('abort', caller.cancel);
    if (caller.next === undefined) this.latest = caller.prev;
    else caller.next.prev = caller.prev;
    if (caller.prev === undefined) {
      this.earliest = caller.next;
      if (this.timer !== undefined) this.armTimer();
    } else caller.prev.next = caller.next;
    const entry = caller.entry;
    entry.callers.delete(caller);
    if (caller.entryPrev !== undefined) caller.entryPrev.entryNext = caller.entryNext;
    if (caller.entryNext !== undefined) caller.entryNext.entryPrev = caller.entryPrev;
    if (entry.latestCaller === caller) entry.latestCaller = caller.entryPrev;
    if (entry.callers.size === 0) entry.controller?.abort();
    if (entry.callers.size !== 0) return;
    if (entry.queued) this.unlink(entry);
    if (entry.key !== undefined) this.bySession.delete(entry.key);
  }

  private finish(entry: WaitingEnqueue, reply?: AdmissionEnqueueReply, error?: unknown): void {
    for (const caller of entry.callers) {
      this.removeCaller(caller);
      if (reply === undefined) caller.reject(error);
      else caller.resolve(reply);
    }
  }

  private async submitEnqueue(entry: WaitingEnqueue, remaining: number): Promise<void> {
    const controller = new AbortController();
    entry.controller = controller;
    const stop = () => controller.abort();
    this.ports.signal?.addEventListener('abort', stop, { once: true });
    try {
      const reply = readEnqueueReply(await entry.submit(remaining, controller.signal));
      this.expire();
      this.finish(entry, reply);
    } catch (error) {
      this.expire();
      if (entry.callers.size > 0) {
        const kind =
          typeof error === 'object' && error !== null && 'kind' in error
            ? (error as { kind?: unknown }).kind
            : undefined;
        if (
          kind === ZLinkFrameworkInternalErrorKind.DeadlineExceeded ||
          kind === ZLinkFrameworkErrorKind.DeadlineExceeded
        ) {
          entry.queued = true;
          entry.prev = undefined;
          entry.next = this.waitingHead;
          if (this.waitingHead === undefined) this.waitingTail = entry;
          else this.waitingHead.prev = entry;
          this.waitingHead = entry;
        } else {
          this.epoch = undefined;
          this.finish(entry, undefined, error);
        }
      }
    } finally {
      this.ports.signal?.removeEventListener('abort', stop);
      if (entry.controller === controller) entry.controller = undefined;
      this.activeEnqueues -= 1;
      if (this.waitingHead !== undefined) queueMicrotask(() => this.drainEnqueues());
    }
  }

  private drainEnqueues(): void {
    this.expire();
    while (this.activeEnqueues < maxConcurrentEnqueues && this.waitingHead !== undefined) {
      const entry = this.waitingHead;
      const remaining = entry.latestCaller!.deadline - this.now();
      if (remaining <= 0) {
        this.expire();
        continue;
      }
      this.unlink(entry);
      this.activeEnqueues += 1;
      void this.submitEnqueue(entry, remaining);
    }
  }

  async report(): Promise<AdmissionReportReply | undefined> {
    if (this.reporting) return undefined;
    const local = this.ports.local();
    if (local === undefined) {
      this.epoch = undefined;
      return undefined;
    }
    const used = [...this.used];
    const ended = [...this.ended];
    this.reporting = true;
    try {
      const reply = readReportReply(
        await this.ports.report({
          nodeRid: local.nodeRid,
          nodeLifecycleGeneration: local.nodeLifecycleGeneration,
          limit: this.ports.limit(),
          inFlight: this.ports.inFlight(),
          usedTickets: used.map(([, session]) => session),
          endedSessions: ended.map(([, session]) => session),
          ...this.snapshot()
        })
      );
      acknowledgeSessions(this.used, used);
      acknowledgeSessions(this.ended, ended);
      if (reply.epoch !== this.epoch) {
        for (const [id, epoch] of this.held) {
          if (epoch !== reply.epoch) this.held.delete(id);
        }
        this.epoch = reply.epoch;
      }
      return reply;
    } catch (error) {
      this.epoch = undefined;
      throw error;
    } finally {
      this.reporting = false;
    }
  }
}

function acknowledgeSessions(
  pending: Map<string, AdmissionSessionIdentity>,
  reported: ReadonlyArray<readonly [string, AdmissionSessionIdentity]>
): void {
  for (const [key, session] of reported) {
    if (pending.get(key) === session) pending.delete(key);
  }
}
