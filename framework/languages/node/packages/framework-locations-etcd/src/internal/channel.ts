import * as grpc from '@grpc/grpc-js';
import type { ClientHttp2Session, ClientHttp2Stream, IncomingHttpHeaders } from 'node:http2';
import type { ConnectionOptions } from 'node:tls';
import { Connection } from './connection';

type Call = ReturnType<grpc.ChannelInterface['createCall']>;
type Listener = Parameters<Call['start']>[1];

export const CHANNEL_OPTIONS = {
  'grpc.enable_retries': 0,
  'grpc.service_config_disable_resolution': 1,
  'grpc.initial_reconnect_backoff_ms': 1000,
  'grpc.max_reconnect_backoff_ms': 1000,
  'grpc.max_send_message_length': 16 * 1024 * 1024,
  'grpc.max_receive_message_length': 8 * 1024 * 1024
};

export class EtcdChannel implements grpc.ChannelInterface {
  private connection?: Connection;
  private retry?: NodeJS.Timeout;
  private closed = false;
  private sequence = 0;
  private readonly pending = new Set<() => void>();
  private readonly draining = new Set<Connection>();

  constructor(
    private readonly endpoint: URL,
    private readonly tls: ConnectionOptions
  ) {}

  private connect(): void {
    const connection = new Connection(
      this.endpoint,
      this.tls,
      () => {
        this.draining.delete(connection);
        if (this.connection !== connection) return;
        this.connection = undefined;
        this.retry = setTimeout(() => {
          this.retry = undefined;
          this.connect();
        }, CHANNEL_OPTIONS['grpc.max_reconnect_backoff_ms']);
        this.retry.unref();
        this.flush();
      },
      () => {
        if (this.connection !== connection) return;
        this.connection = undefined;
        this.draining.add(connection);
        if (!this.closed) this.flush();
      }
    );
    this.connection = connection;
    connection.onReady = () => this.flush();
  }

  private flush(): void {
    for (const start of this.pending) start();
  }

  close(): void {
    this.closed = true;
    clearTimeout(this.retry);
    const connection = this.connection;
    this.connection = undefined;
    connection?.close();
    for (const draining of this.draining) draining.close();
    this.draining.clear();
    this.flush();
  }

  getTarget(): string {
    return this.endpoint.origin;
  }

  getConnectivityState(): grpc.connectivityState {
    if (this.closed) return grpc.connectivityState.SHUTDOWN;
    if (this.retry !== undefined) return grpc.connectivityState.TRANSIENT_FAILURE;
    if (this.connection === undefined) return grpc.connectivityState.IDLE;
    return this.connection.ready ? grpc.connectivityState.READY : grpc.connectivityState.CONNECTING;
  }

  watchConnectivityState(): never {
    throw new Error('Unary channel does not support state subscriptions');
  }

  getChannelzRef(): never {
    throw new Error('Unary channel does not expose channelz');
  }

  createCall(method: string, deadline: Date | number): Call {
    const number = ++this.sequence;
    const expires = Number(deadline);
    let listener: Listener;
    let metadata: grpc.Metadata;
    let message: Buffer;
    let stream: ClientHttp2Stream | undefined;
    let timer: NodeJS.Timeout;
    let finished = false;

    const finish = (code: grpc.status, details: string) => {
      if (finished) return;
      finished = true;
      clearTimeout(timer);
      this.pending.delete(dispatch);
      stream?.close();
      process.nextTick(() =>
        listener.onReceiveStatus({ code, details, metadata: new grpc.Metadata() })
      );
    };
    const timeout = () => finish(grpc.status.DEADLINE_EXCEEDED, 'Deadline exceeded');
    const dispatch = () => {
      this.pending.delete(dispatch);
      if (this.closed || this.retry !== undefined) {
        finish(grpc.status.UNAVAILABLE, 'Connection unavailable');
        return;
      }
      if (this.connection === undefined) this.connect();
      const connection = this.connection;
      const session = connection?.acquire();
      if (connection === undefined || session === undefined) {
        this.pending.add(dispatch);
        return;
      }
      const remaining = expires - Date.now();
      if (remaining <= 0) {
        connection.release();
        timeout();
        return;
      }
      try {
        stream = send(session, method, metadata, message, remaining, listener, finish);
        stream.once('close', () => connection.release());
        connection.schedule();
      } catch (error) {
        connection.release();
        finish(grpc.status.UNAVAILABLE, String(error));
        connection.close();
      }
    };

    return {
      getCallNumber: () => number,
      getPeer: () => this.endpoint.host,
      getAuthContext: () => null,
      start(headers, receiver) {
        metadata = headers;
        listener = receiver;
        timer = setTimeout(timeout, Math.max(0, expires - Date.now()));
      },
      sendMessageWithContext(context, bytes) {
        message = bytes;
        context.callback?.();
      },
      startRead() {
        // Unary responses are consumed as a single message.
      },
      halfClose() {
        if (finished) return;
        if (message.length > CHANNEL_OPTIONS['grpc.max_send_message_length'])
          finish(grpc.status.RESOURCE_EXHAUSTED, 'Request exceeds send limit');
        else dispatch();
      },
      cancelWithStatus: finish,
      setCredentials() {
        throw new Error('Use endpoint credentials');
      }
    };
  }
}

function send(
  session: ClientHttp2Session,
  method: string,
  metadata: grpc.Metadata,
  message: Buffer,
  remaining: number,
  listener: Listener,
  finish: (code: grpc.status, details: string) => void
): ClientHttp2Stream {
  const stream = session.request({
    ...metadata.toHttp2Headers(),
    ':method': 'POST',
    ':path': method,
    'content-type': 'application/grpc',
    'grpc-timeout': remaining <= 99999999 ? `${remaining}m` : `${Math.ceil(remaining / 1000)}S`,
    te: 'trailers'
  });
  let status: IncomingHttpHeaders = {};
  const chunks: Buffer[] = [];
  let length = 0;
  stream.on('response', (headers) => {
    status = headers;
    listener.onReceiveMetadata(new grpc.Metadata());
  });
  stream.on('trailers', (headers) => {
    status = headers;
  });
  stream.on('data', (chunk: Buffer) => {
    length += chunk.length;
    if (length > CHANNEL_OPTIONS['grpc.max_receive_message_length'] + 5)
      finish(grpc.status.RESOURCE_EXHAUSTED, 'Response exceeds receive limit');
    else chunks.push(chunk);
  });
  stream.on('error', (error) => finish(grpc.status.UNAVAILABLE, error.message));
  stream.once('close', () => finish(grpc.status.UNAVAILABLE, 'Stream closed'));
  stream.once('end', () => {
    const code = Number(status['grpc-status']);
    if (!Number.isInteger(code)) {
      finish(grpc.status.UNAVAILABLE, 'Missing gRPC status');
      return;
    }
    if (code !== grpc.status.OK) {
      const details = String(status['grpc-message'] ?? '');
      try {
        finish(code, decodeURIComponent(details));
      } catch {
        finish(code, details);
      }
      return;
    }
    const body = Buffer.concat(chunks);
    if (length < 5 || body[0] !== 0 || body.readUInt32BE(1) !== length - 5) {
      finish(grpc.status.INTERNAL, 'Invalid unary response');
      return;
    }
    listener.onReceiveMessage(body.subarray(5));
    finish(code, '');
  });
  const prefix = Buffer.alloc(5);
  prefix.writeUInt32BE(message.length, 1);
  stream.write(prefix);
  stream.end(message);
  return stream;
}
