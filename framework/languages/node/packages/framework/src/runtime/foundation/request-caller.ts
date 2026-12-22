import { createAbortError } from '../abort';

/**
 * Holds the caller's Promise of one request. Whoever takes it first ends the
 * request, and every later attempt gets false. A request that waits in the
 * Framework takes it through its OperationRegistry entry; an immediately
 * accepted ClientServer request that can be cancelled uses it on its own.
 */
export class RequestCaller<T> {
  promise?: Promise<T>;
  resolve?: (value: T | PromiseLike<T>) => void;
  private reject?: (reason: unknown) => void;
  private callerValue?: (value: unknown) => unknown;
  private callerFailure?: (error: unknown) => unknown;
  private cancellation?: AbortSignal;

  constructor(readonly id: bigint) {}

  open(): Promise<T> {
    return (this.promise = new Promise<T>((resolve, reject) => {
      this.resolve = resolve;
      this.reject = reject;
    }));
  }

  complete(value: T): boolean {
    this.releaseSignal();
    return this.resolveCaller(value);
  }

  fail(reason: unknown): boolean {
    this.releaseSignal();
    return this.rejectCaller(reason);
  }

  setSignal(signal: AbortSignal | undefined): void {
    if (signal === undefined) return;
    if (signal.aborted) this.fail(signal.reason ?? createAbortError());
    else {
      this.cancellation = signal;
      signal.addEventListener('abort', this, { once: true });
    }
  }

  handleEvent(): void {
    this.fail(this.cancellation?.reason ?? createAbortError());
  }

  protected releaseSignal(): void {
    this.cancellation?.removeEventListener('abort', this);
    this.cancellation = undefined;
  }

  mapCaller(onValue: (value: unknown) => unknown, onFailure: (error: unknown) => unknown): boolean {
    if (this.resolve === undefined || this.reject === undefined) return false;
    const value = this.callerValue;
    const failure = this.callerFailure;
    this.callerValue =
      value === undefined
        ? onValue
        : (reply) => {
            let mapped;
            try {
              mapped = value(reply);
            } catch (error) {
              throw onFailure(error);
            }
            return onValue(mapped);
          };
    this.callerFailure =
      failure === undefined
        ? onFailure
        : (error) => {
            let mapped = error;
            try {
              mapped = failure(error);
            } catch (reason) {
              mapped = reason;
            }
            return onFailure(mapped);
          };
    return true;
  }

  resolveCaller(value: T): boolean {
    const resolve = this.resolve,
      reject = this.reject,
      map = this.callerValue;
    this.resolve = undefined;
    this.reject = undefined;
    this.callerValue = undefined;
    this.callerFailure = undefined;
    if (resolve === undefined) return false;
    try {
      resolve(map === undefined ? value : (map(value) as T));
    } catch (error) {
      reject?.(error);
    }
    return true;
  }

  rejectCaller(reason: unknown): boolean {
    const reject = this.reject,
      map = this.callerFailure;
    this.resolve = undefined;
    this.reject = undefined;
    this.callerValue = undefined;
    this.callerFailure = undefined;
    if (reject === undefined) return false;
    let failure = reason;
    try {
      if (map !== undefined) failure = map(reason);
    } catch (error) {
      failure = error;
    }
    reject(failure);
    return true;
  }
}
