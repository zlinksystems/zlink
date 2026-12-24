import type { PendingOperation } from '../foundation/operation-registry';
import { currentFlowContext, runWithFlow } from '../diagnostics/flow-context';
import type { ZLinkRequest } from '../../contracts/Handlers/Attributes';

const completedAdmission = Promise.resolve();
const ignoreAdmissionFailure = (): void => {};
const REQUEST_ADMISSION = Symbol('zlink.requestAdmission');
// Every public request shares this getter. A getter closure per request gives
// each reply Promise its own hidden class, and V8 then keeps its properties in
// a per-request dictionary.
const ADMITTED_PROPERTY: PropertyDescriptor = {
  get(this: { readonly [REQUEST_ADMISSION]: RequestAdmission }): Promise<void> {
    return this[REQUEST_ADMISSION].observe();
  }
};
const COMPLETED_ADMISSION_PROPERTY: PropertyDescriptor = {
  get(): Promise<void> {
    return completedAdmission;
  }
};

/** Transport preparation is separate from typed result delivery. */
export interface ZLinkRequestResult<TReply> {
  readonly operation?: PendingOperation<TReply>;
  readonly pending: Promise<unknown>;
  readonly immediatelyAdmitted?: boolean;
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

class RequestAdmission {
  private admitted: Promise<void> | undefined;
  private resolveAdmission: (() => void) | undefined;
  private rejectAdmission: ((error: unknown) => void) | undefined;
  confirm(): void {
    this.admitted ??= completedAdmission;
    this.takeResolver()?.();
  }
  fail(error: unknown): void {
    if (this.admitted === undefined) {
      this.admitted = Promise.reject(error);
      // Existing callers may observe only the reply Promise. Observing the
      // rejection here leaves the public admission Promise rejected.
      void this.admitted.catch(ignoreAdmissionFailure);
    } else {
      const reject = this.rejectAdmission;
      this.takeResolver();
      reject?.(error);
    }
  }
  /** Whoever takes the resolver ends the stage; a later outcome finds nothing to settle. */
  private takeResolver(): (() => void) | undefined {
    const resolve = this.resolveAdmission;
    this.resolveAdmission = undefined;
    this.rejectAdmission = undefined;
    return resolve;
  }
  observe(): Promise<void> {
    if (this.admitted === undefined) {
      this.admitted = new Promise<void>((resolve, reject) => {
        this.resolveAdmission = resolve;
        this.rejectAdmission = reject;
      });
      void this.admitted.catch(ignoreAdmissionFailure);
    }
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

export function createZLinkRequest<TReply>(
  start: (onAdmitted: () => void) => ZLinkRequestResult<TReply>,
  deliverReply?: (reply: Promise<TReply>) => Promise<TReply>
): ZLinkRequest<TReply> {
  let admission: RequestAdmission | undefined;
  const early = { admitted: false };
  const confirm = (): void => {
    if (admission !== undefined) admission.confirm();
    else early.admitted = true;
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
    admission = new RequestAdmission();
    if (early.admitted) admission.confirm();
    const resolvedAdmission = admission;
    const onValue = (value: unknown): TReply => {
      try {
        const reply = result.decode(value);
        resolvedAdmission.confirm();
        return reply;
      } catch (error) {
        resolvedAdmission.fail(error);
        throw error;
      }
    };
    const onFailure = (error: unknown): never => {
      const failure = requestFailure(result, error);
      resolvedAdmission.fail(failure);
      throw failure;
    };
    if (result.operation !== undefined && result.operation.mapCaller(onValue, onFailure)) {
      pending = result.operation.promise;
    } else pending = result.pending.then(onValue, onFailure);
  } catch (error) {
    if (early.admitted) {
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
  Object.defineProperty(reply, REQUEST_ADMISSION, { value: admission });
  return Object.defineProperty(reply, 'admitted', ADMITTED_PROPERTY) as ZLinkRequest<TReply>;
}
