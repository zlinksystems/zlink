import { Socket } from 'node:net';
import { Client, Connection, Pool, Query, types } from 'pg';
import type { ClientConfig, PoolClient, QueryResult, QueryResultRow } from 'pg';
import { date, failure, primaryPredicate, time } from './storage-format';
import { framework } from './framework-internal';

import type { ZLinkPostgresqlLocationOptions } from './options';

const deadlineFailure = Symbol('Store deadline');
const maxTimerDelay = 2_147_483_647;
const stringInt8 = (value: string) => value;
const parsers = {
  getTypeParser(oid: number, format?: 'text' | 'binary') {
    return oid === types.builtins.INT8 && format !== 'binary'
      ? stringInt8
      : types.getTypeParser(oid, format);
  }
};

export function untilAbort<T>(
  pending: Promise<T>,
  signal: AbortSignal,
  onAbort?: () => void
): Promise<T> {
  return new Promise((resolve, reject) => {
    function abort() {
      onAbort?.();
      reject(signal.reason);
    }
    if (signal.aborted) abort();
    else signal.addEventListener('abort', abort, { once: true });
    void pending.then(
      (result) => {
        signal.removeEventListener('abort', abort);
        resolve(result);
      },
      (error: unknown) => {
        signal.removeEventListener('abort', abort);
        reject(error);
      }
    );
  });
}

interface CancelConnection extends Connection {
  connect(port: number | string, host?: string): void;
  cancel(processID: number, secretKey: number): void;
}

function cancelQuery(client: PoolClient): void {
  // The driver serializes a CancelRequest for the checked-out backend on a separate socket.
  const { host, port, processID, secretKey } = client as PoolClient & {
    processID: number;
    secretKey: number;
  };
  const connection = new Connection() as CancelConnection;
  const socket = connection.stream as Socket;
  connection.on('error', () => socket.destroy());
  connection.once('connect', () => {
    connection.cancel(processID, secretKey);
    socket.end();
  });
  socket.unref();
  if (host.startsWith('/')) {
    connection.connect(`${host}/.s.PGSQL.${port}`);
  } else {
    const peer = client.connection.stream as Socket;
    connection.connect(peer.remotePort ?? port, peer.remoteAddress ?? host);
  }
}

export class Session {
  private released = false;
  private disconnected = false;
  private readonly onError = () => {
    this.disconnected = true;
  };

  constructor(private readonly client: PoolClient) {
    client.on('error', this.onError);
  }

  isClosed(): boolean {
    return this.released || this.disconnected;
  }

  async query<Row extends QueryResultRow>(
    signal: AbortSignal,
    sql: string,
    ...values: unknown[]
  ): Promise<QueryResult<Row>> {
    return await this.submit<Row>(signal, sql, values);
  }

  async rows<Row extends QueryResultRow>(
    signal: AbortSignal,
    sql: string,
    values: unknown[],
    observe: (row: Row) => void
  ): Promise<void> {
    await this.submit(signal, sql, values, observe);
  }

  private async submit<Row extends QueryResultRow>(
    signal: AbortSignal,
    sql: string,
    values: unknown[],
    observe?: (row: Row) => void
  ): Promise<QueryResult<Row>> {
    signal.throwIfAborted();
    if (this.isClosed()) throw failure();
    const query = new Query({ text: sql, values, types: parsers });
    const pending = new Promise<QueryResult<Row>>((resolve, reject) => {
      let invalid: unknown;
      if (observe !== undefined) {
        query.on('row', (row: Row) => {
          if (invalid !== undefined) return;
          try {
            observe(row);
          } catch (error) {
            invalid = error;
          }
        });
      }
      query.once('end', (result: QueryResult<Row>) => {
        if (invalid !== undefined) reject(invalid);
        else resolve(result);
      });
      query.once('error', reject);
      this.client.query(query);
    });
    return await untilAbort(pending, signal, () => {
      try {
        cancelQuery(this.client);
      } finally {
        this.release(true);
      }
    });
  }

  async transaction<T>(
    signal: AbortSignal,
    begin: string,
    work: () => Promise<{ commit: boolean; value: T }>
  ): Promise<T> {
    await this.query(signal, begin);
    try {
      const result = await work();
      await this.query(signal, result.commit ? 'COMMIT' : 'ROLLBACK');
      return result.value;
    } catch (error) {
      this.release(true);
      throw error;
    }
  }

  release(discard = false): void {
    if (this.released) return;
    this.released = true;
    this.client.removeListener('error', this.onError);
    this.client.release(discard || this.disconnected);
  }
}

export function commit<T>(value: T): { commit: true; value: T } {
  return { commit: true, value };
}

export function rollback<T>(value: T): { commit: false; value: T } {
  return { commit: false, value };
}

export class StoreConnection {
  readonly namespace: string;
  readonly clock: string;
  readonly records: string;
  readonly blobs: string;
  readonly versions: string;
  private readonly pool: Pool;
  private readonly timeout: number;
  private readonly connecting = new Set<Client>();
  private readonly active = new Set<Promise<unknown>>();
  private disposal?: Promise<void>;

  constructor(options: ZLinkPostgresqlLocationOptions | null | undefined) {
    if (typeof options !== 'object' || options === null)
      throw new TypeError('Store options are required.');
    const { connectionString, namespace, schema = 'zlink', operationTimeoutMs = 5000 } = options;
    if (typeof connectionString !== 'string' || connectionString.trim().length === 0) {
      throw new TypeError('PostgreSQL connection string is required.');
    }
    try {
      const protocol = new URL(connectionString).protocol;
      if (!['postgres:', 'postgresql:', 'socket:'].includes(protocol)) throw new Error();
      // The driver parses the connection options without opening a socket.
      const client = new Client({ connectionString });
      if (
        !Number.isInteger(client.port) ||
        client.port < 1 ||
        client.port > 65535 ||
        client.host.includes('\0')
      )
        throw new Error();
      // Spec 08 section 11: only the operation deadline limits time; the driver must not add a timer per statement.
      const { query_timeout: queryTimeout, statement_timeout: statementTimeout } = (
        client as unknown as {
          connectionParameters: { query_timeout?: unknown; statement_timeout?: unknown };
        }
      ).connectionParameters;
      for (const timeout of [queryTimeout, statementTimeout]) {
        if (timeout !== undefined && timeout !== false) throw new Error();
      }
    } catch {
      throw new TypeError('Invalid PostgreSQL connection string.');
    }
    framework.storeTextSize(namespace, 1, 64);
    framework.storeTextSize(schema, 1, Infinity);
    if (namespace.includes('\0') || schema.includes('\0')) {
      throw new TypeError('Store namespace and schema must not contain NUL.');
    }
    if (typeof operationTimeoutMs !== 'number')
      throw new TypeError('Store timeout must be a number.');
    if (!Number.isFinite(operationTimeoutMs) || operationTimeoutMs <= 0) {
      throw new RangeError('Store timeout must be positive and finite.');
    }
    this.namespace = namespace;
    const identifier = `"${schema.replaceAll('"', '""')}"`;
    this.clock = `${identifier}.zlink_store_clock`;
    this.records = `${identifier}.zlink_location_record`;
    this.blobs = `${identifier}.zlink_relocation_blob`;
    this.versions = `${identifier}.zlink_location_version`;
    this.timeout = operationTimeoutMs;
    const connecting = this.connecting;
    class ConnectingClient extends Client {
      constructor(config?: ClientConfig) {
        super(config);
        connecting.add(this);
        const ready = () => {
          connecting.delete(this);
        };
        this.once('end', ready);
        this.once('connect', ready);
      }
    }
    this.pool = new Pool({ connectionString, types: parsers, Client: ConnectingClient });
    this.pool.on('error', () => {
      // pg removes the failed idle client from the pool before emitting this event.
    });
  }

  async acquire(signal: AbortSignal): Promise<Session> {
    signal.throwIfAborted();
    const pending = this.pool.connect();
    try {
      return new Session(await untilAbort(pending, signal));
    } catch (error) {
      if (signal.aborted) {
        void pending.then(
          (client) => client.release(true),
          () => undefined
        );
      }
      throw error;
    }
  }

  async withSession<T>(signal: AbortSignal, work: (session: Session) => Promise<T>): Promise<T> {
    const session = await this.acquire(signal);
    try {
      return await work(session);
    } finally {
      session.release();
    }
  }

  async checkPrimary(session: Session, signal: AbortSignal): Promise<void> {
    const { rows } = await session.query<{ '?column?': boolean }>(
      signal,
      `SELECT ${primaryPredicate}`
    );
    if (rows.at(0)?.['?column?'] !== true) {
      session.release(true);
      throw failure();
    }
  }

  async now(session: Session, signal: AbortSignal, suffix = ''): Promise<bigint> {
    const { rows } = await session.query<{ now_ms: string }>(
      signal,
      `SELECT now_ms FROM ${this.clock} WHERE namespace=$1${suffix}`,
      this.namespace
    );
    const row = rows.at(0);
    if (row === undefined) throw failure();
    return time(row.now_ms);
  }

  rejectObservation(session: Session): never {
    session.release(true);
    throw failure();
  }

  async run<T>(
    external: AbortSignal | undefined,
    work: (signal: AbortSignal) => Promise<T>
  ): Promise<T> {
    external?.throwIfAborted();
    if (this.disposal !== undefined) throw new Error('PostgreSQL Store is disposed.');
    const controller = new AbortController();
    const signal =
      external !== undefined ? AbortSignal.any([controller.signal, external]) : controller.signal;
    const started = performance.now();
    let timer: ReturnType<typeof setTimeout>;
    const expire = () => {
      const remaining = this.timeout - (performance.now() - started);
      if (remaining <= 0) controller.abort(deadlineFailure);
      else timer = setTimeout(expire, Math.min(maxTimerDelay, Math.ceil(remaining)));
    };
    timer = setTimeout(expire, Math.min(maxTimerDelay, Math.ceil(this.timeout)));
    const operation = work(signal);
    this.active.add(operation);
    try {
      const result = await operation;
      signal.throwIfAborted();
      if (performance.now() - started >= this.timeout) throw deadlineFailure;
      return result;
    } catch (error) {
      if (framework.isLocationStoreCancellation(error, external)) throw error;
      if (error instanceof RangeError) throw error;
      throw failure();
    } finally {
      clearTimeout(timer);
      this.active.delete(operation);
    }
  }

  dispose(closeSnapshots?: () => void): Promise<void> {
    this.disposal ??= Promise.allSettled(this.active).then(async () => {
      closeSnapshots?.();
      const ended = this.pool.end();
      for (const client of this.connecting) client.connection.stream.destroy();
      await ended;
    });
    return this.disposal;
  }
}

export function storeTimes(now: bigint, expires: bigint): { storeNow: Date; expiresAt: Date } {
  return { storeNow: date(now), expiresAt: date(expires) };
}
