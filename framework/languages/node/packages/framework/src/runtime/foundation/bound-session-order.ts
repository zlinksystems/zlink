import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import { encodeRoutingIdStorageHex, routingIdsEqual } from '../routing-id';
import { startOutsideStateLane } from '../execution/state-lane';
import type { ServiceSessionBinding } from './service-stateful-registry';
import type { ServiceWireOperationId } from './service-stateful-wire-codec';

export type BoundSessionKey = Pick<
  ServiceSessionBinding,
  'sessionOwnerNodeRid' | 'sessionOwnerNodeGeneration' | 'sessionRid' | 'bindingGeneration'
>;

interface OutstandingRelay {
  readonly node: string;
  readonly invalidate?: () => void;
  readonly resend: () => Promise<void>;
}

function bindingKey(binding: BoundSessionKey): string {
  return JSON.stringify([
    encodeRoutingIdStorageHex(binding.sessionOwnerNodeRid),
    binding.sessionOwnerNodeGeneration?.toString(),
    encodeRoutingIdStorageHex(binding.sessionRid),
    binding.bindingGeneration.toString()
  ]);
}

/** Only outstanding submissions hold a lane. The transport owns admission and route loss. */
export class BoundSessionOrder {
  readonly lanes = new Map<string, Promise<void>>();
  private readonly replays = new Map<string, Promise<void>>();
  readonly retained = new Map<string, Map<string, OutstandingRelay>>();
  readonly confirmations = new Map<string, Set<() => void>>();
  readonly ended = new Set<string>();

  watchRoute(node: string, lost: () => void): () => void {
    const key = encodeRoutingIdStorageHex(node);
    const observers = this.confirmations.get(key) ?? new Set<() => void>();
    this.confirmations.set(key, observers);
    observers.add(lost);
    return () => {
      observers.delete(lost);
      if (observers.size === 0 && this.confirmations.get(key) === observers) {
        this.confirmations.delete(key);
      }
    };
  }

  /** The existing pending 33 owns the bytes. Rearm it at the head on route loss. */
  retain(
    binding: BoundSessionKey,
    operation: string,
    resend: () => Promise<void>,
    invalidate?: () => void
  ): () => void {
    const key = bindingKey(binding);
    const outstanding = this.retained.get(key) ?? new Map<string, OutstandingRelay>();
    this.retained.set(key, outstanding);
    outstanding.set(operation, { node: binding.sessionOwnerNodeRid, resend, invalidate });
    return () => {
      outstanding.delete(operation);
      if (outstanding.size === 0) this.retained.delete(key);
    };
  }

  disconnected(node: string): void {
    const route = encodeRoutingIdStorageHex(node);
    const watchers = this.confirmations.get(route);
    this.confirmations.delete(route);
    if (watchers !== undefined) {
      for (const lost of watchers) lost();
    }
    for (const [key, outstanding] of this.retained) {
      const first = outstanding.values().next().value;
      if (first === undefined || !routingIdsEqual(first.node, node)) continue;
      const retained = [...outstanding.values()];
      for (const entry of retained) entry.invalidate?.();
      // A later turn may already be writing its row. Replay independently of that
      // turn and fence its wire submission even if the write finishes first.
      const replay = async () => {
        for (const entry of retained) {
          if (this.replays.get(key) !== head) return;
          await entry.resend();
        }
      };
      const head = Promise.resolve().then(replay);
      this.replays.set(key, head);
      void head.finally(() => {
        if (this.replays.get(key) === head) this.replays.delete(key);
      });
    }
  }

  replayBeforeSubmit(binding: BoundSessionKey): Promise<void> | undefined {
    return this.replays.get(bindingKey(binding));
  }

  close(): void {
    this.replays.clear();
    const routes = [...this.confirmations.values()];
    this.confirmations.clear();
    for (const callbacks of routes) {
      for (const close of callbacks) close();
    }
    this.retained.clear();
    this.lanes.clear();
    this.ended.clear();
  }

  /** Seals an active binding lane after command 57; cleared when the lane drains. */
  seal(binding: BoundSessionKey): void {
    const key = bindingKey(binding);
    if (this.lanes.has(key)) {
      this.ended.add(key);
    }
  }

  /** Reserve during the turn. The first admission releases the lane independently of the ACK. */
  publish<T>(
    binding: BoundSessionKey,
    work: (admitted: () => void) => Promise<T>,
    durable = true
  ): Promise<T> {
    const key = bindingKey(binding);
    let release!: () => void;
    const slot = new Promise<void>((resolve) => {
      release = resolve;
    });
    let result!: Promise<T>;
    const reserve = () => {
      result = work(release);
      void result.then(release, release);
      return slot;
    };
    const admission = durable ? this.enqueue(key, reserve) : this.submit(binding, reserve);
    return admission.then(() => result);
  }

  submit<T>(binding: BoundSessionKey, work: () => Promise<T>): Promise<T> {
    const key = bindingKey(binding);
    // The transport can observe route loss only after the queued turn starts.
    return new Promise<T>((resolve, reject) => {
      let lost = false;
      const unwatch = this.watchRoute(binding.sessionOwnerNodeRid, () => {
        lost = true;
        reject(
          createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RouteNotConnected,
            'The Session route ended before submission.'
          )
        );
      });
      void this.enqueue(key, async () => {
        const replay = this.replayBeforeSubmit(binding);
        if (replay !== undefined) await replay;
        unwatch();
        if (!lost) resolve(await work());
      }).catch((error) => {
        unwatch();
        reject(error);
      });
    });
  }

  private enqueue<T>(key: string, work: () => Promise<T>): Promise<T> {
    if (this.ended.has(key)) {
      return Promise.reject(
        createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RouteNotConnected,
          'The bound Session already ended.'
        )
      );
    }
    const previous = this.lanes.get(key);
    const result = (previous ?? Promise.resolve()).then(() => startOutsideStateLane(work));
    const release = () => {
      if (this.lanes.get(key) === tail) {
        this.lanes.delete(key);
        this.ended.delete(key);
      }
    };
    const tail = result.then(release, release);
    this.lanes.set(key, tail);
    return result;
  }
}

export function operationKey(operation: ServiceWireOperationId): string {
  return `${operation.high}:${operation.low}`;
}
