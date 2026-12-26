import type {
  ZLinkEntrySpot,
  ZLinkFrameworkException,
  ZLinkInstanceSpot,
  ZLinkSpot
} from '../../contracts';
import { FrameworkContextField } from '../framework-context';
import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';

interface DeferredActorJoin {
  /** Starts target admission after the handler terminal, before reply admission. */
  readonly prepare?: () => Promise<void> | void;
  readonly execute: () => Promise<void>;
  readonly discard: () => Promise<void> | void;
}

class ActorJoinRegistrationScope {
  private readonly intents: DeferredActorJoin[] = [];
  private open = true;
  private prepared = false;

  // Ledger 2.3: a deferred join runs in registration order right after the
  // handler terminal and before the next queued turn, matching the C++ serial
  // queue's deferred-after-active list.

  ensureOpen(): void {
    if (!this.open) {
      throw closedScopeError();
    }
  }

  register(intent: DeferredActorJoin): void {
    this.ensureOpen();
    this.intents.push(intent);
  }

  sealAfterHandlerTerminal(): void {
    this.open = false;
  }

  prepareSealedJoins(): Promise<void> {
    return this.prepareSealedJoinsCore();
  }

  private async prepareSealedJoinsCore(): Promise<void> {
    if (this.prepared) {
      return;
    }
    this.prepared = true;
    for (let index = 0; index < this.intents.length; index++) {
      await this.intents[index]!.prepare?.();
    }
  }

  async activateSealedJoins(): Promise<void> {
    if (this.intents.length === 0) {
      return;
    }
    await this.prepareSealedJoinsCore();
    for (const intent of this.intents) {
      try {
        await intent.execute();
      } catch {
        // A callback failure cannot replace the reply or strand another Actor's barrier.
      }
    }
  }

  async discard(): Promise<void> {
    this.open = false;
    await Promise.allSettled(this.intents.map((intent) => intent.discard()));
  }
}

const actorJoinScope = new FrameworkContextField<ActorJoinRegistrationScope>();

function currentScope(): ActorJoinRegistrationScope {
  const scope = actorJoinScope.getStore();
  if (scope === undefined) {
    throw closedScopeError();
  }
  return scope;
}

export function ensureActorJoinScope(): void {
  currentScope().ensureOpen();
}

export function deferActorJoin(intent: DeferredActorJoin): void {
  try {
    currentScope().register(intent);
  } catch (error) {
    discardWithoutWaiting(intent);
    throw error;
  }
}

function closedScopeError(): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.InvalidOperation,
    'Actor join defer requires an open Framework handler scope.'
  );
}

/** Only User and Entry contexts own member Actor operations (Actor model §3.1). */
export async function runSpotHandlerWithDeferredJoins<T>(
  spot: ZLinkSpot | ZLinkEntrySpot | ZLinkInstanceSpot,
  handler: () => Promise<T> | T,
  prepareReply?: (result: T) => Promise<void> | void
): Promise<void> {
  const { context } = spot;
  if ('leaveActor' in context || 'destroyActor' in context) {
    await runActorHandlerWithDeferredJoins(handler, () => undefined, prepareReply);
    return;
  }
  const result = await handler();
  await prepareReply?.(result);
}

export function runActorHandlerWithDeferredJoins<T>(
  handler: () => Promise<T> | T,
  afterHandler?: undefined,
  beforeJoins?: (result: T) => Promise<void> | void
): Promise<T>;
export function runActorHandlerWithDeferredJoins<T, TResult>(
  handler: () => Promise<T> | T,
  afterHandler: (result: T) => Promise<TResult> | TResult,
  beforeJoins?: (result: T) => Promise<void> | void
): Promise<TResult>;
export function runActorHandlerWithDeferredJoins<T, TResult = T>(
  handler: () => Promise<T> | T,
  afterHandler?: (result: T) => Promise<TResult> | TResult,
  beforeJoins?: (result: T) => Promise<void> | void
): Promise<TResult> {
  const scope = new ActorJoinRegistrationScope();
  let joinsPrepared = false;
  let replyPrepared = false;
  let result: T | undefined;
  let handlerFailed = false;
  let handlerError: unknown;
  try {
    const value = actorJoinScope.run(scope, handler);
    const then = readThenMethod<T>(value);
    if (then !== undefined) {
      return finishHandler(assimilateThenable(value, then), scope, afterHandler, beforeJoins);
    }
    result = value as T;
    scope.sealAfterHandlerTerminal();
  } catch (error) {
    scope.sealAfterHandlerTerminal();
    handlerFailed = true;
    handlerError = error;
  }

  return finish(result as T, handlerFailed, handlerError);

  async function finishHandler(
    value: PromiseLike<T>,
    handlerScope: ActorJoinRegistrationScope,
    after: ((result: T) => Promise<TResult> | TResult) | undefined,
    before: ((result: T) => Promise<void> | void) | undefined
  ): Promise<TResult> {
    let handlerResult: T;
    try {
      handlerResult = await value;
    } catch (error) {
      handlerScope.sealAfterHandlerTerminal();
      return await finish(undefined as T, true, error, after, before);
    }
    handlerScope.sealAfterHandlerTerminal();
    return finish(handlerResult, false, undefined, after, before);
  }

  async function finish(
    handlerResult: T,
    failed: boolean,
    error: unknown,
    after = afterHandler,
    before = beforeJoins
  ): Promise<TResult> {
    try {
      if (failed) throw error;
      await before?.(handlerResult);
      replyPrepared = before !== undefined;
      await scope.prepareSealedJoins();
      joinsPrepared = true;
      let afterResult!: TResult;
      let afterError: unknown;
      let afterFailed = false;
      try {
        afterResult = (after === undefined ? handlerResult : await after(handlerResult)) as TResult;
      } catch (afterFailure) {
        afterError = afterFailure;
        afterFailed = true;
      }
      if (afterFailed && !replyPrepared) {
        await scope.discard();
        throw afterError;
      }
      await scope.activateSealedJoins();
      if (afterFailed) throw afterError;
      return afterResult;
    } catch (finishError) {
      if (!joinsPrepared) await scope.discard();
      throw finishError;
    }
  }
}

type ThenMethod<T> = (
  this: unknown,
  onFulfilled: (value: T | PromiseLike<T>) => void,
  onRejected: (reason: unknown) => void
) => void;

function readThenMethod<T>(value: unknown): ThenMethod<T> | undefined {
  if ((typeof value !== 'object' || value === null) && typeof value !== 'function') {
    return undefined;
  }
  const then: unknown = Reflect.get(value, 'then');
  return typeof then === 'function' ? (then as ThenMethod<T>) : undefined;
}

function assimilateThenable<T>(value: unknown, then: ThenMethod<T>): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    Reflect.apply(then, value, [resolve, reject]);
  });
}

function discardWithoutWaiting(intent: DeferredActorJoin): void {
  try {
    const discarded = intent.discard();
    if (discarded !== undefined && typeof (discarded as Promise<void>).catch === 'function') {
      void (discarded as Promise<void>).catch(() => undefined);
    }
  } catch {
    // The original registration error is the contract-visible failure. The
    // asynchronous rollback is best effort here because defer() is synchronous.
  }
}
