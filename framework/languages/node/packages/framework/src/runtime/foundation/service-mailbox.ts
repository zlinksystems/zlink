import type { ApplicationJobRecordLease } from '../application-jobs/application-ingress-record-owner';
import type { ReceiveRecord } from './service-runtime-contracts';
import type { ServiceApplicationPayload } from './service-wire-m6a-codec';
import type { RawServiceIngressRecord } from './raw-service-mesh-runtime';

export type ServiceMailboxDomain = 'application' | 'infrastructure';

export interface ServiceMailboxDispatchOwner {
  followSelectedSpot(record: ServiceMailboxRecord): boolean;
  prepareDispatch(record: ServiceMailboxRecord, signal: AbortSignal): boolean | Promise<boolean>;
}

export interface ServiceMailboxRecord {
  receivedAt?: Date;
  readonly sourcePreparationOwner?: ServiceMailboxDispatchOwner;
  readonly ingress?: RawServiceIngressRecord;
  readonly command?: number;
  readonly payloadDescriptor?: Omit<ServiceApplicationPayload, 'payload'>;
  readonly owner: string;
  readonly domain: ServiceMailboxDomain;
  parts: readonly Uint8Array[];
  readonly sourceRoutingId?: string;
  readonly sourceNodeGeneration?: bigint;
  readonly requestSource?: import('../locations/request-source-resolver').ZLinkRequestSourceFence;
  readonly sourceRoute?: Uint8Array;
  readonly requestSequence?: bigint;
  readonly reply?: (
    parts: readonly (Uint8Array | string | import('../../contracts/Common/Message').Message)[]
  ) => void;
  readonly correlation?: bigint;
  readonly localReply?: (
    terminalResult: number,
    failureCode: number,
    payload?: {
      readonly packetName: string;
      readonly contentType: string;
      readonly payload: Uint8Array;
    }
  ) => void;
  readonly stateful?: unknown;
  /** Host queue permit plus its ordinary Framework-owned ingress record. */
  readonly applicationJob?: ApplicationJobRecordLease;
  /** Unregistered raw-pull terminal, retained by the existing mailbox owner. */
  readonly completion?: ReceiveRecord;
}

interface MailboxClaimIdentity {
  readonly owner: string;
  readonly domain: ServiceMailboxDomain;
  serial: bigint;
}

/** Independent claims move one original without allocating a prefix array. */
export type ServiceMailboxClaim = MailboxClaimIdentity &
  (
    | { readonly record: ServiceMailboxRecord; readonly records?: undefined }
    | { readonly record?: undefined; readonly records: readonly ServiceMailboxRecord[] }
  );

export interface ServiceMailboxRelocationSeal {
  readonly owner: string;
  readonly serial: bigint;
  readonly captured: readonly ServiceMailboxRecord[];
}

interface OwnerQueue {
  readonly records: MailboxQueue<ServiceMailboxRecord>;
  bytes: number;
  claimed: boolean;
  claimSerial: bigint;
}

interface DomainState {
  readonly owners: Map<string, OwnerQueue>;
  readonly ready: MailboxQueue<string>;
  readonly indexed: Set<string>;
  messages: number;
  bytes: number;
}

/** Level-triggered queues; only gated owners retain a prefix claim. */
export class ServiceMailbox {
  private readonly application: DomainState;
  private readonly infrastructure: DomainState;
  private readonly relocationSeals = new Map<
    string,
    {
      readonly serial: bigint;
      readonly captured: ServiceMailboxRecord[];
      readonly held: ServiceMailboxRecord[];
      heldBytes: number;
    }
  >();
  private readonly relocatedOwners = new Set<string>();
  private nextClaimSerial = 1n;
  private nextRelocationSerial = 1n;
  private closed = false;

  constructor(
    private readonly onReady?: (domain: ServiceMailboxDomain) => void,
    private readonly receivedAtClock: () => Date = () => new Date()
  ) {
    // Host ApplicationJobQueue permits own ordinary-record admission. The
    // Framework-owned payload lifetime does not retain Core HWM credit. A
    // second mailbox cap would reject already-admitted work before the shared
    // queue can apply cancellable FIFO backpressure.
    this.application = createDomain();
    this.infrastructure = createDomain();
  }

  releaseClaimedPayload(record: ServiceMailboxRecord): void {
    record.parts = [];
  }

  tryEnqueue(record: ServiceMailboxRecord): boolean {
    if (
      record.owner.length === 0 ||
      (record.parts.length === 0 &&
        record.completion === undefined &&
        record.stateful === undefined)
    ) {
      throw new TypeError('Mailbox records require an owner and retained payload.');
    }
    const target = this.domain(record.domain);
    const bytes = retainedBytes(record);
    if (this.closed) return false;
    record.receivedAt ??= this.receivedAtClock();
    if (record.domain === 'application') {
      if (this.relocatedOwners.has(record.owner)) return false;
      const relocation = this.relocationSeals.get(record.owner);
      if (relocation !== undefined) {
        relocation.held.push(retainRecord(record));
        relocation.heldBytes += bytes;
        target.messages++;
        target.bytes += bytes;
        return true;
      }
    }
    let queue = target.owners.get(record.owner);
    if (queue === undefined) {
      queue = { records: new MailboxQueue(), bytes: 0, claimed: false, claimSerial: 0n };
      target.owners.set(record.owner, queue);
    }
    const retained = retainRecord(record);
    queue.records.push(retained);
    queue.bytes += bytes;
    target.messages++;
    target.bytes += bytes;
    this.publishReady(target, record.owner, queue, record.domain);
    return true;
  }

  tryClaim(
    domain: ServiceMailboxDomain,
    messageBudget: number,
    byteBudget: number
  ): ServiceMailboxClaim | undefined {
    requirePositive(messageBudget, 'messageBudget');
    requirePositive(byteBudget, 'byteBudget');
    const source = this.domain(domain);
    for (;;) {
      const owner = source.ready.shift();
      if (owner === undefined) return undefined;
      source.indexed.delete(owner);
      const queue = source.owners.get(owner);
      if (queue === undefined || queue.claimed || queue.records.length === 0) continue;

      // Owner kind is the sole policy decision. An independent take never
      // holds the queue's prefix reservation or revokes a successor's ready.
      if (domain === 'application' && (owner.startsWith('node:') || owner.startsWith('channel:'))) {
        const record = queue.records.shift()!;
        const bytes = retainedBytes(record);
        queue.bytes -= bytes;
        source.messages--;
        source.bytes -= bytes;
        if (queue.records.length === 0) source.owners.delete(owner);
        else this.publishReady(source, owner, queue, domain);
        return { owner, domain, serial: 1n, record };
      }

      queue.claimed = true;
      const serial = this.nextClaimSerial++;
      queue.claimSerial = serial;
      const records: ServiceMailboxRecord[] = [];
      let bytes = 0;
      while (queue.records.length > 0 && records.length < messageBudget) {
        const next = queue.records.peek()!;
        const nextBytes = retainedBytes(next);
        if (records.length > 0 && nextBytes > byteBudget - bytes) break;
        queue.records.shift();
        queue.bytes -= nextBytes;
        source.messages--;
        source.bytes -= nextBytes;
        bytes += nextBytes;
        records.push(next);
      }
      return { owner, domain, serial, records };
    }
  }

  release(claim: ServiceMailboxClaim, remaining?: readonly ServiceMailboxRecord[]): boolean {
    const target = this.domain(claim.domain);
    let queue = target.owners.get(claim.owner);
    if (claim.record !== undefined) {
      // The existing serial is the release token; independent takes need no
      // owner reservation or additional consumed/released state.
      if (claim.serial === 0n) return false;
      claim.serial = 0n;
      if (remaining === undefined || remaining.length === 0) return true;
      if (this.closed) {
        closeRecords(remaining);
        return true;
      }
      if (queue === undefined) {
        queue = { records: new MailboxQueue(), bytes: 0, claimed: false, claimSerial: 0n };
        target.owners.set(claim.owner, queue);
      }
    } else {
      if (queue === undefined || !queue.claimed || queue.claimSerial !== claim.serial) return false;
      queue.claimed = false;
      queue.claimSerial = 0n;
    }
    if (remaining !== undefined && remaining.length > 0) {
      const bytes = remaining.reduce((sum, record) => sum + retainedBytes(record), 0);
      queue.records.prepend(remaining);
      queue.bytes += bytes;
      target.messages += remaining.length;
      target.bytes += bytes;
    }
    if (queue.records.length === 0) target.owners.delete(claim.owner);
    else this.publishReady(target, claim.owner, queue, claim.domain);
    return true;
  }

  private publishReady(
    target: DomainState,
    owner: string,
    queue: OwnerQueue,
    domain: ServiceMailboxDomain
  ): void {
    if (queue.claimed || target.indexed.has(owner)) return;
    target.indexed.add(owner);
    target.ready.push(owner);
    this.onReady?.(domain);
  }

  trySealApplicationOwner(owner: string): ServiceMailboxRelocationSeal | undefined {
    if (owner.length === 0 || this.closed || this.relocatedOwners.has(owner)) return undefined;
    if (this.relocationSeals.has(owner)) return undefined;
    const queue = this.application.owners.get(owner);
    if (queue?.claimed === true) return undefined;
    const captured = queue?.records.drain() ?? [];
    if (queue !== undefined) {
      queue.bytes = 0;
      this.application.owners.delete(owner);
      this.application.indexed.delete(owner);
    }
    const serial = this.nextRelocationSerial++;
    this.relocationSeals.set(owner, { serial, captured, held: [], heldBytes: 0 });
    return { owner, serial, captured };
  }

  abortRelocation(seal: ServiceMailboxRelocationSeal): boolean {
    const current = this.relocationSeals.get(seal.owner);
    if (current === undefined || current.serial !== seal.serial) return false;
    this.relocationSeals.delete(seal.owner);
    const records = [...current.captured, ...current.held];
    if (records.length === 0) return true;
    const bytes = records.reduce((sum, record) => sum + retainedBytes(record), 0);
    const queue = { records: new MailboxQueue(records), bytes, claimed: false, claimSerial: 0n };
    this.application.owners.set(seal.owner, queue);
    this.publishReady(this.application, seal.owner, queue, 'application');
    return true;
  }

  commitRelocation(
    seal: ServiceMailboxRelocationSeal
  ): readonly ServiceMailboxRecord[] | undefined {
    const current = this.relocationSeals.get(seal.owner);
    if (current === undefined || current.serial !== seal.serial) return undefined;
    this.relocationSeals.delete(seal.owner);
    this.relocatedOwners.add(seal.owner);
    const released = [...current.captured, ...current.held];
    this.application.messages -= released.length;
    this.application.bytes -= released.reduce((sum, record) => sum + retainedBytes(record), 0);
    return current.held;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    clearDomain(this.application);
    clearDomain(this.infrastructure);
    for (const relocation of this.relocationSeals.values()) {
      closeRecords(relocation.captured);
      closeRecords(relocation.held);
    }
    this.relocationSeals.clear();
    this.relocatedOwners.clear();
  }

  pendingMessages(domain: ServiceMailboxDomain): number {
    return this.domain(domain).messages;
  }

  pendingBytes(domain: ServiceMailboxDomain): number {
    return this.domain(domain).bytes;
  }

  private domain(domain: ServiceMailboxDomain): DomainState {
    return domain === 'application' ? this.application : this.infrastructure;
  }
}

function createDomain(): DomainState {
  return {
    owners: new Map(),
    ready: new MailboxQueue(),
    indexed: new Set(),
    messages: 0,
    bytes: 0
  };
}

function clearDomain(domain: DomainState): void {
  for (const owner of domain.owners.values()) {
    closeRecords(owner.records.drain());
  }
  domain.owners.clear();
  domain.ready.clear();
  domain.indexed.clear();
  domain.messages = 0;
  domain.bytes = 0;
}

function closeRecords(records: readonly ServiceMailboxRecord[]): void {
  for (const record of records) {
    record.applicationJob?.close();
    record.ingress?.boundSessionReservation?.release();
  }
}

/**
 * Internal FIFO used by the mailbox hot path. Two stacks keep dequeue and
 * prepend operations amortized O(1), avoiding array reindexing from shift and
 * unshift while retaining the queue's existing ordering semantics.
 */
class MailboxQueue<T> {
  private readonly front: T[] = [];
  private readonly back: T[] = [];

  constructor(initial?: readonly T[]) {
    if (initial !== undefined) {
      for (const value of initial) this.back.push(value);
    }
  }

  get length(): number {
    return this.front.length + this.back.length;
  }

  push(value: T): void {
    this.back.push(value);
  }

  peek(): T | undefined {
    this.moveBackToFront();
    return this.front.at(-1);
  }

  shift(): T | undefined {
    this.moveBackToFront();
    return this.front.pop();
  }

  prepend(values: readonly T[]): void {
    for (let index = values.length - 1; index >= 0; index -= 1) {
      this.front.push(values[index]!);
    }
  }

  drain(): T[] {
    this.moveBackToFront();
    const drained: T[] = [];
    while (this.front.length > 0) {
      drained.push(this.front.pop()!);
    }
    return drained;
  }

  clear(): void {
    this.front.length = 0;
    this.back.length = 0;
  }

  private moveBackToFront(): void {
    if (this.front.length > 0 || this.back.length === 0) return;
    for (let index = this.back.length - 1; index >= 0; index -= 1) {
      this.front.push(this.back[index]!);
    }
    this.back.length = 0;
  }
}

function retainRecord(record: ServiceMailboxRecord): ServiceMailboxRecord {
  // Raw binding ingress already transfers owned Buffer values to the
  // framework. Moving the record between mailbox queues must not create a
  // second representation of the same payload.
  return record;
}

function retainedBytes(record: ServiceMailboxRecord): number {
  return partsByteLength(record.parts);
}

export function partsByteLength(parts: readonly Uint8Array[]): number {
  let bytes = 0;
  for (let index = 0; index < parts.length; index += 1) bytes += parts[index]!.byteLength;
  return bytes;
}

function requirePositive(value: number, field: string): void {
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new RangeError(`${field} must be a positive safe integer.`);
  }
}
