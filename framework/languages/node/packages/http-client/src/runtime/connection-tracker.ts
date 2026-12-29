/* SPDX-License-Identifier: Apache-2.0 */

import { Socket } from 'node:net';
import { Client, type Dispatcher, type buildConnector } from 'undici';

type Connector = ReturnType<typeof buildConnector>;

/** Each undici Client resumes its own pending requests in dispatch order. */
export class ConnectionTracker {
  private readonly connecting = new Map<Socket, () => void>();
  private readonly tunnels = new WeakMap<AbortSignal, Socket>();
  private closed = false;

  client(origin: string | URL, options: object): Client {
    const pending = new Set<AbortSignal>();
    const { connect } = options as { connect: Connector };
    const client = new Client(origin, {
      ...options,
      connect: (opts, callback) => {
        const signal = pending.values().next().value;
        if (this.closed || signal === undefined) {
          callback(new Error('HTTP connection cancelled'), null);
          return;
        }
        let socket: unknown;
        const done: typeof callback = (...args) => {
          if (socket instanceof Socket) this.release(socket);
          const tunnel = this.tunnels.get(signal);
          if (tunnel !== undefined) {
            this.release(tunnel);
            this.tunnels.delete(signal);
          }
          callback(...args);
        };
        // ProxyAgent forwards this signal to its internal CONNECT dispatch.
        const target = { ...opts, signal };
        socket = connect(target, done);
        if (socket instanceof Socket) this.track(socket, signal);
      }
    });
    const dispatch = client.dispatch.bind(client);
    client.dispatch = (opts, handler) => {
      const signal = (opts as Dispatcher.RequestOptions).signal as AbortSignal;
      const remove = () => {
        pending.delete(signal);
        signal.removeEventListener('abort', remove);
      };
      if (!signal.aborted) {
        pending.add(signal);
        signal.addEventListener('abort', remove, { once: true });
      }
      const { onComplete, onError, onUpgrade } = handler;
      if (onComplete !== undefined) {
        handler.onComplete = (trailers) => {
          remove();
          onComplete.call(handler, trailers);
        };
      }
      handler.onError = (error) => {
        remove();
        onError?.call(handler, error);
      };
      if (onUpgrade !== undefined) {
        handler.onUpgrade = (status, headers, socket) => {
          remove();
          // CONNECT hands the tunnel to ProxyAgent until the target handshake finishes.
          if (socket instanceof Socket) {
            this.tunnels.set(signal, socket);
            this.track(socket, signal);
          }
          onUpgrade.call(handler, status, headers, socket);
        };
      }
      try {
        return dispatch(opts, handler);
      } catch (error) {
        remove();
        throw error;
      }
    };
    return client;
  }

  destroy(reason: Error): void {
    this.closed = true;
    for (const socket of this.connecting.keys()) {
      this.release(socket);
      socket.destroy(reason);
    }
  }

  private release(socket: Socket): void {
    this.connecting.get(socket)?.();
    this.connecting.delete(socket);
  }

  private track(socket: Socket, signal: AbortSignal): void {
    const abort = () => {
      this.release(socket);
      socket.destroy(signal.reason);
    };
    this.connecting.set(socket, () => signal.removeEventListener('abort', abort));
    if (this.closed || signal.aborted) abort();
    else signal.addEventListener('abort', abort, { once: true });
  }
}
