/* SPDX-License-Identifier: Apache-2.0 */

import { AsyncLocalStorage } from 'node:async_hooks';
import type { Socket } from 'node:net';
import type { buildConnector } from 'undici';

interface AttemptContext {
  readonly signal: AbortSignal;
  readonly timeoutMs: number;
}

type ConnectFunction = (
  options: Parameters<ReturnType<typeof buildConnector>>[0] & { signal?: AbortSignal },
  callback: Parameters<ReturnType<typeof buildConnector>>[1]
) => unknown;

/** Owns connection cancellation across undici's synchronous and deferred reconnect paths. */
export class ConnectionTracker {
  private readonly attemptStorage = new AsyncLocalStorage<AttemptContext>();
  private readonly activeAttempts = new Set<AttemptContext>();
  private readonly sockets = new Set<Socket>();
  private readonly abortHandlers = new Map<AbortSignal, Map<Socket, () => void>>();
  private closed = false;

  constructor(private readonly defaultTimeoutMs: number) {}

  async run<T>(signal: AbortSignal, timeoutMs: number, action: () => Promise<T>): Promise<T> {
    const attempt = { signal, timeoutMs };
    if (this.closed) throw new Error('HTTP client is closed');
    this.activeAttempts.add(attempt);
    try {
      return await this.attemptStorage.run(attempt, action);
    } finally {
      this.activeAttempts.delete(attempt);
      const sockets = this.abortHandlers.get(signal);
      if (sockets !== undefined) {
        for (const handler of sockets.values()) signal.removeEventListener('abort', handler);
        this.abortHandlers.delete(signal);
      }
    }
  }

  wrap(connect: ConnectFunction): ReturnType<typeof buildConnector> {
    return ((options, callback) => {
      const context = this.attemptStorage.getStore();
      const explicitSignal = (options as typeof options & { signal?: AbortSignal }).signal;
      const activeAttempts = [...this.activeAttempts].filter((attempt) => !attempt.signal.aborted);
      const activeContext = context !== undefined && !context.signal.aborted ? context : undefined;
      const signals: AbortSignal[] =
        explicitSignal !== undefined && !explicitSignal.aborted
          ? [explicitSignal]
          : activeContext !== undefined
            ? [activeContext.signal]
            : activeAttempts.map((attempt) => attempt.signal);
      const signal = signals.at(0);
      const timeoutMs =
        activeContext?.timeoutMs ?? activeAttempts.at(0)?.timeoutMs ?? this.defaultTimeoutMs;
      let fallbackTimer: ReturnType<typeof setTimeout> | undefined;
      let result: unknown;
      const wrappedCallback: typeof callback = (...args) => {
        const [error, socket] = args;
        if (fallbackTimer !== undefined) clearTimeout(fallbackTimer);
        if (error === null) this.track(socket, signals);
        callback(...args);
      };

      if (this.closed) {
        callback(new Error('HTTP client is closed'), null);
        return;
      }

      result = connect(
        { ...options, ...(signal === undefined ? {} : { signal }) },
        wrappedCallback
      );
      if (isSocket(result)) {
        this.track(result, signals);
        if (signals.length === 0) {
          fallbackTimer = setTimeout(
            () => result.destroy(new Error('HTTP connection attempt timed out')),
            timeoutMs
          );
        }
      }
      return result as void;
    }) as ReturnType<typeof buildConnector>;
  }

  destroy(reason: Error): void {
    this.closed = true;
    for (const socket of this.sockets) socket.destroy(reason);
    this.sockets.clear();
  }

  private track(socket: Socket, signals: readonly AbortSignal[]): void {
    if (!this.sockets.has(socket)) {
      this.sockets.add(socket);
      socket.once('close', () => this.sockets.delete(socket));
      socket.once('error', () => this.sockets.delete(socket));
    }
    for (const signal of signals) {
      if (this.abortHandlers.get(signal)?.has(socket) === true) continue;
      if (signal.aborted) {
        socket.destroy(
          signal.reason instanceof Error ? signal.reason : new Error('HTTP attempt aborted')
        );
        continue;
      }
      const onAbort = () => {
        socket.destroy(
          signal.reason instanceof Error ? signal.reason : new Error('HTTP attempt aborted')
        );
      };
      signal.addEventListener('abort', onAbort, { once: true });
      let attached = this.abortHandlers.get(signal);
      if (attached === undefined) {
        attached = new Map();
        this.abortHandlers.set(signal, attached);
      }
      attached.set(socket, onAbort);
    }
  }
}

function isSocket(value: unknown): value is Socket {
  return (
    value !== null &&
    typeof value === 'object' &&
    'destroy' in value &&
    typeof value.destroy === 'function'
  );
}
