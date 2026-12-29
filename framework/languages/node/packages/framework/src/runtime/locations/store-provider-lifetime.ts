import { AsyncLocalStorage } from 'node:async_hooks';
import { createAbortError, ZLinkAbortError } from '../abort';
import { RuntimeDisposal } from '../disposal';

type Store = { dispose?(): void | Promise<void> };

// A raw provider promise must not inherit the caller's execution or tracing context.
const outsideRuntime = AsyncLocalStorage.snapshot();

export class StoreHandoffError extends ZLinkAbortError {}

interface PendingProviderCall {
  readonly renewal: boolean;
  detach(reason: unknown): void;
}

interface CloseObserver {
  readonly result: Promise<void>;
  resolve(): void;
  reject(error: unknown): void;
}

export class StoreProviderLifetime {
  private static readonly renewals = new WeakSet<AbortSignal>();
  private renewalStopped = false;

  static markRenewal(signal: AbortSignal): void {
    this.renewals.add(signal);
  }

  stopRenewals(): void {
    this.renewalStopped = true;
    if (this.deadline !== undefined) this.expire(new StoreHandoffError());
  }

  private readonly pending = new Set<PendingProviderCall>();
  private readonly disposal = new RuntimeDisposal();
  private deadline?: { readonly handedOff: boolean };
  private closeRequest?: { observer?: CloseObserver };

  constructor(private readonly provider: Store) {}

  get handedOff(): boolean {
    return this.deadline?.handedOff === true;
  }

  invoke<Args extends unknown[], Result>(
    method: (...args: [...Args, AbortSignal]) => Promise<Result>,
    args: Args,
    signal?: AbortSignal
  ): Promise<Result> {
    const renewal = signal !== undefined && StoreProviderLifetime.renewals.has(signal);
    if ((this.deadline !== undefined && !renewal) || (this.renewalStopped && renewal))
      return Promise.reject(new StoreHandoffError());
    if (signal?.aborted === true) return Promise.reject(createAbortError());
    const call = new ProviderCall<Result>(this.provider, this, args, renewal);
    this.pending.add(call);
    return call.start(method, args, signal);
  }

  expire(reason: unknown): void {
    this.deadline ??= { handedOff: false };
    for (const call of this.pending) {
      if (call.renewal && !this.renewalStopped) continue;
      this.deadline = { handedOff: true };
      call.detach(reason);
    }
    const close = this.closeRequest;
    if (close !== undefined && this.handedOff) {
      const observer = close.observer;
      close.observer = undefined;
      observer?.resolve();
    }
  }

  dispose(): Promise<void> {
    if (this.pending.size === 0) return this.disposeProvider();
    if (this.closeRequest === undefined) {
      this.closeRequest = {};
      if (!this.handedOff) {
        let finish!: Omit<CloseObserver, 'result'>;
        const result = new Promise<void>((resolve, reject) => {
          finish = { resolve, reject };
        });
        this.closeRequest.observer = { result, ...finish };
      }
    }
    return this.closeRequest.observer?.result ?? Promise.resolve();
  }

  providerCompleted(call: PendingProviderCall): void {
    this.pending.delete(call);
    if (this.pending.size !== 0 || this.closeRequest === undefined) return;
    const observer = this.closeRequest.observer;
    this.closeRequest = undefined;
    void this.disposeProvider().then(
      () => observer?.resolve(),
      (error: unknown) => observer?.reject(error)
    );
  }

  private disposeProvider(): Promise<void> {
    return this.disposal.run(async () => this.provider.dispose?.());
  }
}

class ProviderCall<T> {
  private readonly controller = new AbortController();
  private receive?: (
    deliver: (resolve: (value: T) => void, reject: (error: unknown) => void) => void
  ) => void;
  constructor(
    private readonly provider: Store,
    private readonly lifetime: StoreProviderLifetime,
    private readonly inputs: unknown[],
    readonly renewal: boolean
  ) {}

  start<Args extends unknown[]>(
    method: (...args: [...Args, AbortSignal]) => Promise<T>,
    args: Args,
    signal?: AbortSignal
  ): Promise<T> {
    const result = new Promise<T>((resolve, reject) => {
      const abort = () => outsideRuntime(() => this.controller.abort(signal?.reason));
      this.receive = (deliver) => {
        this.receive = undefined;
        signal?.removeEventListener('abort', abort);
        deliver(resolve, reject);
      };
      signal?.addEventListener('abort', abort, { once: true });
    });
    outsideRuntime(() => this.submit(method, args));
    return result;
  }

  detach(reason: unknown): void {
    this.receive?.((_resolve, reject) => reject(new StoreHandoffError()));
    outsideRuntime(() => this.controller.abort(reason));
  }

  private submit<Args extends unknown[]>(
    method: (...args: [...Args, AbortSignal]) => Promise<T>,
    args: Args
  ): void {
    try {
      Promise.resolve(method.call(this.provider, ...args, this.controller.signal)).then(
        (value) => this.complete((resolve) => resolve(value)),
        (error: unknown) => this.complete((_resolve, reject) => reject(error))
      );
    } catch (error) {
      this.complete((_resolve, reject) => reject(error));
    }
  }

  private complete(deliver: Parameters<NonNullable<ProviderCall<T>['receive']>>[0]): void {
    this.receive?.(deliver);
    this.inputs.length = 0;
    this.lifetime.providerCompleted(this);
  }
}
