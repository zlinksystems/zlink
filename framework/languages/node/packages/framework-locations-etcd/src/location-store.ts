import type {
  ZLinkLocationStore,
  ZLinkStoreCondition,
  ZLinkStoreKey,
  ZLinkStoreReadResult,
  ZLinkStoreValue,
  ZLinkStoreWriteRequest,
  ZLinkStoreWriteResult,
  ZLinkStoreScanRequest,
  ZLinkStoreScanResult,
  ZLinkStoreScanItem,
  ZLinkStoreVersion,
  ZLinkStoreScanCursor
} from '@zlink-systems/framework';
import type { ZLinkEtcdLocationOptions } from './options';
import {
  EtcdClient,
  EtcdCallError,
  Operation,
  KeyValue,
  RangeResponse,
  ReadTxnResponse,
  TxnResponse
} from './internal/client';
import {
  keys,
  decodeClock,
  decodeMetadata,
  encodeClock,
  encodeMetadata,
  encodeVersion,
  validateRecord,
  prefixEnd,
  Metadata,
  MAX_TIME_MS,
  StoreFormatError
} from './internal/encoding';
import { bounds, key, validateScan } from './internal/input';
import { monotonicMs, ScanCursor, Snapshot } from './internal/cursor';

const range = (key: Buffer, revision?: string) => ({
  request_range: { key, revision, serializable: false }
});
const missing = (key: Buffer) => ({ key, target: 'CREATE', result: 'EQUAL', create_revision: '0' });
const same = (key: Buffer, record: KeyValue | undefined) =>
  record === undefined
    ? missing(key)
    : { key, target: 'MOD', result: 'EQUAL', mod_revision: record.mod_revision };
const live = (metadata: Metadata | null, clock: bigint) =>
  metadata !== null && (!metadata.hasExpiry || metadata.expiresAtMs > clock);
const date = (value: bigint) => new Date(Number(value));

interface WriteSubject {
  readonly logical: Buffer;
  readonly condition?: ZLinkStoreCondition;
  counter: boolean;
}

function needsPayload(subject: WriteSubject, metadata: Metadata, clock: bigint) {
  const condition = subject.condition;
  return (
    (subject.counter &&
      live(metadata, clock) &&
      metadata.payloadLength > 0 &&
      metadata.payloadLength <= bounds.STORE_COUNTER_MAX_BYTES) ||
    (condition?.kind === 'value' && metadata.payloadLength === condition.expected.byteLength)
  );
}

function writeSubjects(request: ZLinkStoreWriteRequest): Map<string, WriteSubject> {
  const subjects = new Map<string, WriteSubject>();
  function addCounter(key: ZLinkStoreKey): void {
    const subject = subjects.get(key.value);
    if (subject === undefined)
      subjects.set(key.value, { logical: Buffer.from(key.value), counter: true });
    else subject.counter = true;
  }
  for (const condition of request.conditions) {
    if (condition.kind === 'sumAtMost') {
      for (const key of condition.keys) addCounter(key);
    } else {
      subjects.set(condition.key.value, {
        logical: Buffer.from(condition.key.value),
        condition,
        counter: false
      });
    }
  }
  for (const mutation of request.mutations) {
    if (mutation.kind === 'add') addCounter(mutation.key);
  }
  return subjects;
}

interface Entry {
  settled: boolean;
  request: ZLinkStoreWriteRequest;
  subjects: Map<string, WriteSubject>;
  keys: Set<string>;
  operation: Operation;
  resolve: (result: ZLinkStoreWriteResult) => void;
  reject: (error: unknown) => void;
}

/** Opaque Location Store SPI backed by etcd linearizable transactions. */
export class ZLinkEtcdLocationStore implements ZLinkLocationStore {
  private readonly client: EtcdClient;
  private readonly keys;
  private readonly cursors: ScanCursor;
  private readonly pending = new Set<Promise<unknown>>();
  private disposal: Promise<void> | undefined;

  constructor(options: ZLinkEtcdLocationOptions) {
    this.client = new EtcdClient(options);
    this.keys = keys(options.namespace);
    this.cursors = new ScanCursor(options.namespace);
  }

  async read(subject: ZLinkStoreKey, signal?: AbortSignal): Promise<ZLinkStoreReadResult> {
    const logical = key(subject);
    return this.perform(signal, async (operation) => {
      const response = await this.readTxn(
        [this.keys.clock, this.keys.metadata(logical), this.keys.payload(logical)],
        operation
      );
      const clock = this.clock(response);
      const metadata = response.responses[1].response_range.kvs.at(0);
      const payload = response.responses[2].response_range.kvs.at(0);
      const decoded = validateRecord(
        metadata?.value ?? null,
        payload?.value ?? null,
        metadata?.mod_revision ?? '',
        payload?.mod_revision ?? ''
      );
      if (!live(decoded, clock)) return { kind: 'missing', storeNow: date(clock) };
      return {
        kind: 'found',
        value: this.value(metadata!, payload!, decoded!, clock, response.header.cluster_id)
      };
    });
  }

  async write(
    request: ZLinkStoreWriteRequest,
    signal?: AbortSignal
  ): Promise<ZLinkStoreWriteResult> {
    bounds.validateStoreWriteRequest(request, Number(MAX_TIME_MS));

    return this.perform(
      signal,
      (operation) =>
        new Promise<ZLinkStoreWriteResult>((resolve, reject) => {
          const abort = () => entry.reject(new Error('Store operation stopped'));
          const timeout = setTimeout(
            () => entry.reject(new Error('Location Store operation failed')),
            Math.max(0, operation.deadline.getTime() - Date.now())
          );
          signal?.addEventListener('abort', abort, { once: true });
          const release = () => {
            clearTimeout(timeout);
            signal?.removeEventListener('abort', abort);
          };
          const entry: Entry = {
            settled: false,
            request,
            operation,
            resolve(result) {
              if (entry.settled) return;
              entry.settled = true;
              release();
              resolve(result);
            },
            reject(error) {
              if (entry.settled) return;
              entry.settled = true;
              release();
              reject(error);
            },
            subjects: writeSubjects(request),
            keys: new Set(request.mutations.map((m) => m.key.value))
          };
          for (const k of entry.subjects.keys()) entry.keys.add(k);
          if (!request.mutations.some((m) => m.kind === 'add')) {
            this.track(this.applyGroup([entry]));
            return;
          }
          this.queue.push(entry);
          if (!this.running) {
            this.running = true;
            this.track(Promise.resolve().then(() => this.drain()));
          }
        })
    );
  }
  private running = false;
  private readonly queue: Entry[] = [];

  private takeGroup() {
    // Only counter operations can observe an earlier mutation in this transaction.
    const changed = new Map<string, string>();
    const keys = new Set<string>();
    let size = 0;
    const group: Entry[] = [];
    for (const entry of this.queue) {
      const bytes = bounds.storeWriteRequestSize(entry.request);
      let count = keys.size;
      for (const k of entry.keys) if (!keys.has(k)) count++;
      if (
        count > bounds.ZLINK_PROVIDER_MAX_WRITE_KEYS ||
        size + bytes > bounds.ZLINK_PROVIDER_MAX_WRITE_BYTES
      )
        break;
      const incompatible = (k: string, counter: boolean) =>
        changed.has(k) && (!counter || changed.get(k) !== 'add');
      if (
        entry.request.conditions.some((c) =>
          c.kind === 'sumAtMost'
            ? c.keys.some((k) => incompatible(k.value, true))
            : incompatible(c.key.value, false)
        ) ||
        entry.request.mutations.some((m) => incompatible(m.key.value, m.kind === 'add'))
      )
        break;
      group.push(entry);
      size += bytes;
      for (const k of entry.keys) keys.add(k);
      for (const m of entry.request.mutations) changed.set(m.key.value, m.kind);
    }
    return this.queue.splice(0, group.length);
  }

  private track(task: Promise<void>) {
    this.pending.add(task);
    void task.finally(() => this.pending.delete(task));
  }

  private async drain() {
    while (this.queue.length > 0) {
      await this.applyGroup(this.takeGroup());
    }
    this.running = false;
  }

  private async applyGroup(group: Entry[]) {
    try {
      await this.runGroup(group);
    } catch (error) {
      for (const entry of group) entry.reject(error);
    }
  }

  private async runGroup(group: Entry[]) {
    const active = () =>
      group.filter((entry) => {
        if (entry.settled) return false;
        if (
          entry.operation.signal?.aborted === true ||
          entry.operation.deadline.getTime() <= Date.now()
        ) {
          entry.reject(new Error('Location Store operation failed'));
          return false;
        }
        return true;
      });
    for (;;) {
      group = active();
      if (group.length === 0) return;
      const operation: Operation = {
        cancelsSent: group.length === 1,
        signal: group.length === 1 ? group[0].operation.signal : undefined,
        deadline: new Date(Math.max(...group.map((e) => e.operation.deadline.getTime())))
      };
      const subjects = new Map<string, WriteSubject>();
      for (const entry of group)
        for (const [key, subject] of entry.subjects) subjects.set(key, subject);
      const response = await this.readTxn(
        [this.keys.clock, ...Array.from(subjects.values(), (s) => this.keys.metadata(s.logical))],
        operation
      );
      const clock = this.clock(response);
      const records = new Map(
        Array.from(subjects.keys(), (k, i) => [
          k,
          response.responses[i + 1].response_range.kvs.at(0)
        ])
      );
      const payloadKeys = new Map<string, Buffer>();
      const decoded = new Map<string, Metadata>();
      const errors = new Map<Entry, unknown>();
      for (const entry of group) {
        try {
          for (const [k, subject] of entry.subjects) {
            const record = records.get(k);
            if (record === undefined) continue;
            const metadata = decoded.get(k) ?? decodeMetadata(record.value);
            decoded.set(k, metadata);
            if (needsPayload(subject, metadata, clock))
              payloadKeys.set(k, this.keys.payload(subject.logical));
          }
        } catch (error) {
          errors.set(entry, error);
        }
      }
      const payloads = new Map<string, KeyValue | undefined>();
      if (payloadKeys.size > 0) {
        try {
          const read = await this.readTxn(
            [...payloadKeys.values()],
            operation,
            response.header.revision
          );
          Array.from(payloadKeys.keys()).forEach((k, i) =>
            payloads.set(k, read.responses[i].response_range.kvs.at(0))
          );
        } catch (error) {
          if (error instanceof EtcdCallError && error.kind === 'compaction') continue;
          throw error;
        }
      }
      // Only publish additions after the entire request has passed validation.
      const counters = new Map<string, Buffer>();
      const writes = new Map<string, object[]>();
      const compared = new Map<
        string,
        { subject: WriteSubject; record: KeyValue | undefined; metadata: Metadata | null }
      >();
      const results = new Map<Entry, ZLinkStoreWriteResult>();
      const accepted: Entry[] = [];
      for (const entry of group) {
        if (errors.has(entry)) continue;
        try {
          const result = this.evaluateWrite(
            entry,
            clock,
            response,
            records,
            decoded,
            payloads,
            counters,
            writes
          );
          // A decision that used a staged counter must survive the same CAS as its producer.
          const dependent =
            result === undefined
              ? undefined
              : [...entry.subjects.keys()].some((k) => counters.has(k));
          if (result !== undefined && dependent === false) {
            entry.resolve(result);
            continue;
          }
          for (const [key, subject] of entry.subjects)
            compared.set(key, {
              subject,
              record: records.get(key),
              metadata: decoded.get(key) ?? null
            });
          if (result !== undefined) results.set(entry, result);
          else accepted.push(entry);
        } catch (error) {
          errors.set(entry, error);
        }
      }
      for (const [entry, error] of errors) entry.reject(error);
      if (accepted.length === 0) return;
      const expiries = [];
      const compare: object[] = [
        { key: this.keys.clock, target: 'CREATE', result: 'GREATER', create_revision: '0' }
      ];
      for (const { subject, record, metadata } of compared.values()) {
        compare.push(same(this.keys.metadata(subject.logical), record));
        if (metadata?.hasExpiry === true && live(metadata, clock))
          expiries.push(metadata.expiresAtMs);
      }
      if (expiries.length > 0)
        compare.push({
          key: this.keys.clock,
          target: 'VALUE',
          result: 'LESS',
          value: encodeClock(expiries.reduce((a, b) => (a < b ? a : b)))
        });
      const pendingCount = accepted.length + results.size;
      if (active().length !== pendingCount) continue;
      const success = [...writes.values()].flat();
      const applied = await this.client.rpc<TxnResponse>(
        'KV',
        'txn',
        { compare, success },
        operation
      );
      if (!applied.succeeded) continue;

      for (const [entry, result] of results) entry.resolve(result);
      for (const entry of accepted) {
        const request = entry.request;
        const storeNow = date(clock);
        entry.resolve({
          kind: 'applied',
          storeNow,
          putVersions: request.mutations
            .filter((m) => m.kind !== 'delete')
            .map((m) => ({
              key: { value: m.key.value } as ZLinkStoreKey,
              version: {
                value: encodeVersion(applied.header.cluster_id, applied.header.revision)
              } as ZLinkStoreVersion
            }))
        });
      }
      return;
    }
  }

  // Stage both metadata/payload operations locally. A failed Add discards the
  // whole batch, including any earlier mutations in the same request.
  private evaluateWrite(
    entry: Entry,
    clock: bigint,
    response: ReadTxnResponse,
    records: Map<string, KeyValue | undefined>,
    decoded: Map<string, Metadata>,
    payloads: Map<string, KeyValue | undefined>,
    counters: Map<string, Buffer>,
    writes: Map<string, object[]>
  ): ZLinkStoreWriteResult | undefined {
    const request = entry.request;
    const storeNow = date(clock);
    const observations = new Map(
      Array.from(entry.subjects, ([k, subject]) => {
        const record = records.get(k);
        const metadata = decoded.get(k) ?? null;
        const raw = payloads.get(k);
        let payload: Buffer | undefined;
        if (metadata !== null && needsPayload(subject, metadata, clock)) {
          validateRecord(
            record!.value,
            raw?.value ?? null,
            record!.mod_revision,
            raw?.mod_revision ?? ''
          );
          payload = raw!.value;
        }
        return [k, { record, metadata, subject, payload }] as const;
      })
    );
    const counter = (key: string) => {
      const prior = counters.get(key);
      if (prior !== undefined) return bounds.readStoreCounter(prior);
      const { metadata, payload } = observations.get(key)!;
      if (!live(metadata, clock)) return 0n;
      return payload === undefined ? undefined : bounds.readStoreCounter(payload);
    };
    for (const condition of request.conditions) {
      if (condition.kind === 'sumAtMost') {
        const matched = bounds.sumStoreCounters(condition, counter);
        if (matched === undefined) return { kind: 'corrupt', storeNow, putVersions: [] };
        if (!matched) return { kind: 'conflict', storeNow };
        continue;
      }
      const { record, metadata, payload } = observations.get(condition.key.value)!;
      const present = live(metadata, clock);
      let matches: boolean;
      if (condition.kind === 'missing') matches = !present;
      else if (condition.kind === 'version') {
        matches =
          present &&
          condition.expected.value ===
            encodeVersion(response.header.cluster_id, record!.mod_revision);
      } else {
        matches = present && payload?.equals(Buffer.from(condition.expected)) === true;
      }
      if (!matches) return { kind: 'conflict', storeNow };
    }

    const success: object[] = [];
    const additions = new Map<string, Buffer>();
    for (const mutation of request.mutations) {
      const logical = Buffer.from(mutation.key.value);
      if (mutation.kind === 'delete') {
        success.push(
          { request_delete_range: { key: this.keys.metadata(logical) } },
          { request_delete_range: { key: this.keys.payload(logical) } }
        );
      } else {
        const bytes =
          mutation.kind === 'add'
            ? bounds.addStoreCounter(counter(mutation.key.value), mutation.delta)
            : Buffer.from(mutation.bytes);
        if (bytes === undefined) return { kind: 'corrupt', storeNow, putVersions: [] };
        if (mutation.kind === 'add') additions.set(mutation.key.value, bytes);
        const retention = mutation.kind === 'put' ? mutation.retentionMs : undefined;
        const expiresAtMs =
          retention === undefined ? 0n : clock + BigInt(bounds.roundStoreRetentionMs(retention));
        if (expiresAtMs > MAX_TIME_MS)
          throw new RangeError('Store expiry exceeds its encoding range');
        success.push(
          {
            request_put: {
              key: this.keys.metadata(logical),
              value: encodeMetadata({
                hasExpiry: retention !== undefined,
                expiresAtMs,
                payloadLength: bytes.byteLength
              })
            }
          },
          {
            request_put: { key: this.keys.payload(logical), value: bytes }
          }
        );
      }
    }

    for (const [k, v] of additions) counters.set(k, v);
    request.mutations.forEach((m, i) => writes.set(m.key.value, success.slice(i * 2, i * 2 + 2)));
    return undefined;
  }

  async scan(request: ZLinkStoreScanRequest, signal?: AbortSignal): Promise<ZLinkStoreScanResult> {
    validateScan(request);
    return this.perform(signal, async (operation) => {
      let snapshot: Snapshot | undefined;
      if (request.cursor !== undefined) {
        snapshot = this.cursors.decode(request.cursor.value, request.prefix);
        if (snapshot === undefined) return { kind: 'expired' };
      }
      const started = monotonicMs();
      const observed = await this.readTxn([this.keys.clock], operation);
      const clock = this.clock(observed);
      snapshot ??= {
        cluster: observed.header.cluster_id,
        revision: observed.header.revision,
        clock,
        started,
        last: Buffer.alloc(0)
      };
      if (snapshot.cluster !== observed.header.cluster_id) return { kind: 'expired' };
      try {
        return await this.scanPage(request, snapshot, operation);
      } catch (error) {
        if (error instanceof EtcdCallError && error.kind === 'compaction')
          return { kind: 'expired' };
        throw error;
      }
    });
  }

  dispose(): Promise<void> {
    this.disposal ??= Promise.allSettled([...this.pending]).then(() => this.client.close());
    return this.disposal;
  }

  private async perform<T>(
    signal: AbortSignal | undefined,
    action: (operation: Operation) => Promise<T>
  ): Promise<T> {
    if (this.disposal !== undefined) throw new Error('Location Store is disposed');
    if (signal?.aborted === true) throw new Error('Store operation stopped');
    const pending = action(this.client.operation(signal, true));
    this.pending.add(pending);
    try {
      return await pending;
    } catch (error) {
      if (error instanceof EtcdCallError) throw new Error('Location Store operation failed');
      throw error;
    } finally {
      this.pending.delete(pending);
    }
  }

  private readTxn(
    subjects: Buffer[],
    operation: Operation,
    revision?: string
  ): Promise<ReadTxnResponse> {
    return this.client.rpc(
      'KV',
      'txn',
      { success: subjects.map((subject) => range(subject, revision)) },
      operation
    );
  }

  private clock(response: ReadTxnResponse): bigint {
    const clock = response.responses[0].response_range.kvs.at(0);
    if (clock === undefined) throw new StoreFormatError();
    return decodeClock(clock.value);
  }

  private value(
    metadata: KeyValue,
    payload: KeyValue,
    decoded: Metadata,
    clock: bigint,
    cluster: string
  ): ZLinkStoreValue {
    return {
      bytes: Uint8Array.from(payload.value),
      version: { value: encodeVersion(cluster, metadata.mod_revision) } as ZLinkStoreVersion,
      expiresAt: decoded.hasExpiry ? date(decoded.expiresAtMs) : undefined,
      storeNow: date(clock)
    };
  }

  private async scanPage(
    request: ZLinkStoreScanRequest,
    snapshot: Snapshot,
    operation: Operation
  ): Promise<ZLinkStoreScanResult> {
    const prefix = Buffer.concat([this.keys.metadataPrefix, Buffer.from(request.prefix)]);
    const end = prefixEnd(prefix);
    let start =
      snapshot.last.length === 0
        ? prefix
        : Buffer.concat([this.keys.metadata(snapshot.last), Buffer.from([0])]);
    const selected: { record: KeyValue; decoded: Metadata; logical: Buffer }[] = [];
    let size = 0;
    let more = true;
    let pageFull = false;
    while (more && !pageFull && selected.length < request.limit) {
      if (!this.cursors.valid(snapshot)) return { kind: 'expired' };
      const response = await this.client.rpc<RangeResponse>(
        'KV',
        'range',
        {
          key: start,
          range_end: end,
          limit: '1000',
          revision: snapshot.revision,
          sort_order: 'ASCEND',
          sort_target: 'KEY',
          serializable: false
        },
        operation
      );
      more = response.more;
      for (const record of response.kvs) {
        const decoded = decodeMetadata(record.value);
        const logical = record.key.subarray(this.keys.metadataPrefix.length);
        if (live(decoded, snapshot.clock)) {
          const itemSize =
            logical.length +
            Buffer.byteLength(encodeVersion(snapshot.cluster, record.mod_revision)) +
            decoded.payloadLength;
          if (
            selected.length === request.limit ||
            size + itemSize > bounds.ZLINK_PROVIDER_MAX_ENCODED_PAGE_BYTES
          ) {
            more = true;
            pageFull = true;
            break;
          }
          size += itemSize;
          selected.push({ record, decoded, logical });
        }
        snapshot.last = logical;
      }
      start = Buffer.concat([this.keys.metadata(snapshot.last), Buffer.from([0])]);
    }
    const items: ZLinkStoreScanItem[] = [];
    if (selected.length > 0) {
      const payloads = await this.readTxn(
        selected.map((item) => this.keys.payload(item.logical)),
        operation,
        snapshot.revision
      );
      for (const [index, item] of selected.entries()) {
        const payload = payloads.responses[index].response_range.kvs.at(0);
        validateRecord(
          item.record.value,
          payload?.value ?? null,
          item.record.mod_revision,
          payload?.mod_revision ?? ''
        );
        items.push({
          key: { value: item.logical.toString('utf8') } as ZLinkStoreKey,
          value: this.value(item.record, payload!, item.decoded, snapshot.clock, snapshot.cluster)
        });
      }
    }
    if (!this.cursors.valid(snapshot)) return { kind: 'expired' };
    return {
      kind: 'page',
      value: {
        items,
        storeNow: date(snapshot.clock),
        nextCursor: more
          ? ({ value: this.cursors.encode(snapshot, request.prefix) } as ZLinkStoreScanCursor)
          : undefined
      }
    };
  }
}
