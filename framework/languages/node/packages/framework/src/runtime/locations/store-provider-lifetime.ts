import { AsyncLocalStorage } from 'node:async_hooks';
import { awaitWithAbort, createAbortError, isAbortError } from '../abort';
import { RuntimeDisposal } from '../disposal';

type Store = { dispose?(): void | Promise<void> };

// A raw provider promise must not inherit the caller's execution or tracing context.
const outsideRuntime = AsyncLocalStorage.snapshot();

interface PendingProviderCall {
  readonly terminal: Promise<void>;
  detach(reason: unknown): void;
}

export class StoreProviderLifetime {
  private readonly pending = new Set<PendingProviderCall>();
  private readonly disposal = new RuntimeDisposal();
  private deadline?: { readonly handedOff: boolean };

  constructor(private readonly provider: Store) {}

  get handedOff(): boolean {
    return this.deadline?.handedOff === true;
  }

  invoke<Args extends unknown[], Result>(
    method: (...args: [...Args, AbortSignal]) => Promise<Result>,
    args: Args,
    signal?: AbortSignal
  ): Promise<Result> {
    if (this.deadline !== undefined || signal?.aborted) return Promise.reject(createAbortError());
    const call = new ProviderCall<Result>(this.provider, this.pending, args);
    this.pending.add(call);
    return call.start(method, args, signal);
  }

  expire(reason: unknown): void {
    this.deadline = { handedOff: this.pending.size !== 0 };
    for (const call of this.pending) call.detach(reason);
  }

  async dispose(signal?: AbortSignal): Promise<void> {
    const pending = [...this.pending];
    if (pending.length === 0) return this.disposeProvider();
    // The provider terminals below carry no runtime continuations. Their final
    // receiver owns disposal even when Shutdown has already returned.
    const disposal = outsideRuntime(() =>
      Promise.all(pending.map((call) => call.terminal)).then(() => this.disposeProvider())
    );
    try {
      await awaitWithAbort(disposal, signal);
    } catch (error) {
      if (!this.handedOff || !isAbortError(error)) throw error;
    }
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
  readonly terminal: Promise<void>;
  private terminalReceived!: () => void;

  constructor(
    private readonly provider: Store,
    private readonly pending: Set<PendingProviderCall>,
    private readonly inputs: unknown[]
  ) {
    this.terminal = outsideRuntime(
      () =>
        new Promise<void>((resolve) => {
          this.terminalReceived = resolve;
        })
    );
  }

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
    this.receive?.((_resolve, reject) => reject(createAbortError()));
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
    this.pending.delete(this);
    this.receive?.(deliver);
    this.inputs.length = 0;
    this.terminalReceived();
  }
}
