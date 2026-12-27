import { createAbortError, throwIfAborted } from '../abort';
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
  readonly now?: () => number;
}

export type AdmissionResult =
  | { readonly kind: 'admitted'; readonly release: () => void }
  | { readonly kind: 'queueRequired' }
  | { readonly kind: 'unavailable' };

const maxConcurrentEnqueues = 16;

interface WaitingEnqueue {
  readonly start: () => void;
  readonly cancel: () => void;
  prev?: WaitingEnqueue;
  next?: WaitingEnqueue;
  queued: boolean;
}

export class AdmissionQueueNode {
  private activeEnqueues = 0;
  private waitingHead?: WaitingEnqueue;
  private waitingTail?: WaitingEnqueue;
  private readonly bySession = new Map<string, Set<WaitingEnqueue>>();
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
        while (this.waitingHead !== undefined) this.waitingHead.cancel();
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
    this.bySession.get(key)?.forEach((request) => request.cancel());
  }

  snapshot(): Pick<AdmissionReport, 'resolvedRequestSeq' | 'heldPermits'> {
    const firstPending = this.pending.keys().next().value;
    return {
      resolvedRequestSeq: String(firstPending === undefined ? this.requestSeq : firstPending - 1n),
      heldPermits: [...this.held.keys()]
    };
  }

  async enqueue(
    submit: () => Promise<unknown>,
    { signal, connection }: { signal?: AbortSignal; connection?: AdmissionConnection } = {}
  ): Promise<AdmissionEnqueueReply> {
    throwIfAborted(this.ports.signal);
    throwIfAborted(signal);
    return new Promise<AdmissionEnqueueReply>((resolve, reject) => {
      const key = connection === undefined ? undefined : admissionConnectionKey(connection);
      const remove = (): void => {
        if (request.queued) {
          if (request.prev === undefined) this.waitingHead = request.next;
          else request.prev.next = request.next;
          if (request.next === undefined) this.waitingTail = request.prev;
          else request.next.prev = request.prev;
          request.prev = undefined;
          request.next = undefined;
          request.queued = false;
        }
        signal?.removeEventListener('abort', request.cancel);
        if (key === undefined) return;
        const entries = this.bySession.get(key)!;
        entries.delete(request);
        if (entries.size === 0) this.bySession.delete(key);
      };
      const request: WaitingEnqueue = {
        queued: true,
        start: () => {
          remove();
          resolve(this.submitEnqueue(submit));
        },
        cancel: () => {
          remove();
          reject(createAbortError());
        }
      };
      request.prev = this.waitingTail;
      if (this.waitingTail === undefined) this.waitingHead = request;
      else this.waitingTail.next = request;
      this.waitingTail = request;
      if (key !== undefined) {
        const entries = this.bySession.get(key) ?? new Set<WaitingEnqueue>();
        entries.add(request);
        this.bySession.set(key, entries);
      }
      signal?.addEventListener('abort', request.cancel, { once: true });
      this.drainEnqueues();
    });
  }

  private async submitEnqueue(submit: () => Promise<unknown>): Promise<AdmissionEnqueueReply> {
    try {
      return readEnqueueReply(await submit());
    } catch (error) {
      this.epoch = undefined;
      throw error;
    } finally {
      this.activeEnqueues -= 1;
      if (this.waitingHead !== undefined) queueMicrotask(() => this.drainEnqueues());
    }
  }

  private drainEnqueues(): void {
    while (this.activeEnqueues < maxConcurrentEnqueues) {
      const next = this.waitingHead;
      if (next === undefined) return;
      this.activeEnqueues += 1;
      next.start();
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
