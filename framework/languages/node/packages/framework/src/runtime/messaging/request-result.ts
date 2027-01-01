import type { PendingOperation } from '../foundation/operation-registry';
import { currentFlowContext, runWithFlow } from '../diagnostics/flow-context';
import type { ZLinkRequest } from '../../contracts/Handlers/Attributes';

export const completedRequestAdmission = Promise.resolve();
export const ignoreRequestAdmissionFailure = (): void => {};
const REQUEST_ADMISSION = Symbol('zlink.requestAdmission');

/** Admission state shared with the public `admitted` getter on a request Promise. */
export interface ZLinkRequestAdmission {
  confirm(): void;
  fail(error: unknown): void;
  observe(): Promise<void>;
}

// Every public request shares this getter. A getter closure per request gives
// each reply Promise its own hidden class, and V8 then keeps its properties in
// a per-request dictionary.
const ADMITTED_PROPERTY: PropertyDescriptor = {
  get(this: { readonly [REQUEST_ADMISSION]: ZLinkRequestAdmission }): Promise<void> {
    return this[REQUEST_ADMISSION].observe();
  }
};
const COMPLETED_ADMISSION_PROPERTY: PropertyDescriptor = {
  get(): Promise<void> {
    return completedRequestAdmission;
  }
};

/** Transport preparation is separate from typed result delivery. */
export interface ZLinkRequestResult<TReply> {
  readonly operation?: PendingOperation<TReply>;
  readonly pending: Promise<unknown>;
  readonly immediatelyAdmitted?: boolean;
  readonly admission?: ZLinkRequestAdmission;
  decode(value: unknown): TReply;
  readonly mapFailure: (error: unknown) => unknown;
}

export const identityRequestReply = <TReply>(value: TReply): TReply => value;

export function prepareZLinkRequestReply<TSource, TReply>(
  pending: Promise<TSource>,
  decode: (value: TSource) => TReply,
  mapFailure: (error: unknown) => unknown = identityRequestReply
): ZLinkRequestResult<TReply> {
  const flow = currentFlowContext();
  if (flow === undefined) return { pending, decode, mapFailure };
  // The completion reaction is registered after the outbound flow scope returns.
  return {
    pending,
    decode: (value: TSource) => runWithFlow(flow, () => decode(value)),
    mapFailure: (error: unknown) => runWithFlow(flow, () => mapFailure(error))
  };
}

export function rejectZLinkRequestReply<TReply>(error: unknown): ZLinkRequestResult<TReply> {
  return prepareZLinkRequestReply(Promise.reject<TReply>(error), identityRequestReply);
}

class RequestAdmission implements ZLinkRequestAdmission {
  private admitted: Promise<void> | undefined;
  private resolveAdmission: (() => void) | undefined;
  private rejectAdmission: ((error: unknown) => void) | undefined;
  confirm(): void {
    this.admitted ??= completedRequestAdmission;
    const resolve = this.resolveAdmission;
    this.resolveAdmission = undefined;
    this.rejectAdmission = undefined;
    resolve?.();
  }
  fail(error: unknown): void {
    if (this.admitted === undefined) {
      this.admitted = Promise.reject(error);
      // Existing callers may observe only the reply Promise. Observing the
      // rejection here leaves the public admission Promise rejected.
      void this.admitted.catch(ignoreRequestAdmissionFailure);
    } else if (this.rejectAdmission !== undefined) {
      const reject = this.rejectAdmission;
      this.resolveAdmission = undefined;
      this.rejectAdmission = undefined;
      void this.admitted.catch(ignoreRequestAdmissionFailure);
      reject(error);
    }
  }
  observe(): Promise<void> {
    this.admitted ??= new Promise<void>((resolve, reject) => {
      this.resolveAdmission = resolve;
      this.rejectAdmission = reject;
    });
    return this.admitted;
  }
}

function requestFailure<TReply>(result: ZLinkRequestResult<TReply>, error: unknown): unknown {
  try {
    return result.mapFailure(error);
  } catch (mappedError) {
    return mappedError;
  }
}

/** Yield applies the same transport decoding without public admission. */
export function mapZLinkRequestReply<TReply>(result: ZLinkRequestResult<TReply>): Promise<TReply> {
  if (result.decode === identityRequestReply && result.mapFailure === identityRequestReply) {
    return result.pending as Promise<TReply>;
  }
  if (
    result.operation !== undefined &&
    result.operation.mapCaller(result.decode, (error) => requestFailure(result, error))
  )
    return result.operation.promise;
  return result.pending.then(
    (value) => result.decode(value),
    (error: unknown) => {
      throw requestFailure(result, error);
    }
  );
}

/** With `awaitedByShutdown`, the operation counts as a sent request from its admission on. */
export function createZLinkRequest<TReply>(
  start: (onAdmitted: () => void) => ZLinkRequestResult<TReply>,
  deliverReply?: (reply: Promise<TReply>) => Promise<TReply>,
  awaitedByShutdown = false
): ZLinkRequest<TReply> {
  let admission: ZLinkRequestAdmission | undefined;
  let operation: PendingOperation<TReply> | undefined;
  let admittedEarly = false as boolean;
  const confirm = (): void => {
    if (admission !== undefined) {
      // Counted before the caller can hear of the admission.
      operation?.markSent();
      admission.confirm();
    } else admittedEarly = true;
  };
  let pending: Promise<TReply>;
  try {
    const result = start(confirm);
    if (
      result.immediatelyAdmitted === true &&
      result.decode === identityRequestReply &&
      result.mapFailure === identityRequestReply
    ) {
      const reply =
        deliverReply?.(result.pending as Promise<TReply>) ?? (result.pending as Promise<TReply>);
      return Object.defineProperty(
        reply,
        'admitted',
        COMPLETED_ADMISSION_PROPERTY
      ) as ZLinkRequest<TReply>;
    }
    if (
      result.admission !== undefined &&
      result.decode === identityRequestReply &&
      result.mapFailure === identityRequestReply
    ) {
      admission = result.admission;
      if (awaitedByShutdown) operation = result.operation;
      if (admittedEarly) confirm();
      const reply =
        deliverReply?.(result.pending as Promise<TReply>) ?? (result.pending as Promise<TReply>);
      (reply as unknown as { [REQUEST_ADMISSION]?: ZLinkRequestAdmission })[REQUEST_ADMISSION] =
        admission;
      return Object.defineProperty(reply, 'admitted', ADMITTED_PROPERTY) as ZLinkRequest<TReply>;
    }
    admission = new RequestAdmission();
    if (awaitedByShutdown) operation = result.operation;
    if (admittedEarly) confirm();
    const resolvedAdmission = admission;
    const identity =
      result.decode === identityRequestReply && result.mapFailure === identityRequestReply;
    const onValue = identity
      ? (value: unknown): TReply => {
          resolvedAdmission.confirm();
          return value as TReply;
        }
      : (value: unknown): TReply => {
          try {
            const reply = result.decode(value);
            resolvedAdmission.confirm();
            return reply;
          } catch (error) {
            resolvedAdmission.fail(error);
            throw error;
          }
        };
    const onFailure = identity
      ? (error: unknown): never => {
          resolvedAdmission.fail(error);
          throw error;
        }
      : (error: unknown): never => {
          const failure = requestFailure(result, error);
          resolvedAdmission.fail(failure);
          throw failure;
        };
    if (result.operation !== undefined && result.operation.mapCaller(onValue, onFailure)) {
      pending = result.operation.promise;
    } else pending = result.pending.then(onValue, onFailure);
  } catch (error) {
    if (admittedEarly) {
      const reply = deliverReply?.(Promise.reject(error)) ?? Promise.reject(error);
      return Object.defineProperty(
        reply,
        'admitted',
        COMPLETED_ADMISSION_PROPERTY
      ) as ZLinkRequest<TReply>;
    }
    admission ??= new RequestAdmission();
    admission.fail(error);
    pending = Promise.reject(error);
  }
  const reply = deliverReply?.(pending) ?? pending;
  (reply as unknown as { [REQUEST_ADMISSION]?: ZLinkRequestAdmission })[REQUEST_ADMISSION] =
    admission;
  return Object.defineProperty(reply, 'admitted', ADMITTED_PROPERTY) as ZLinkRequest<TReply>;
}
