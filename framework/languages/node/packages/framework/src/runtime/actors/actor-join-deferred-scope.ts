import type {
  ZLinkEntrySpot,
  ZLinkFrameworkException,
  ZLinkInstanceSpot,
  ZLinkSpot
} from '../../contracts';
import { FrameworkContextField } from '../framework-context';
import type { ZLinkSpotSerialExecutor } from '../spots/spot-serial-executor';
import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';

export const RESERVE_ACTOR_JOIN = Symbol('zlink.reserve-actor-join');

type SpotJoinOwner = {
  readonly [RESERVE_ACTOR_JOIN]?: ZLinkSpotSerialExecutor['reserveDeferredJoin'];
};

interface DeferredActorJoin {
  readonly actorId: string;
  readonly reportFailure: (error: unknown) => void;
  readonly prepare?: () => Promise<void> | void;
  readonly execute: () => Promise<void>;
  readonly discard: () => Promise<void> | void;
}

class ActorJoinRegistrationScope {
  private readonly intents: DeferredActorJoin[] = [];
  private open = true;

  constructor(private readonly spot?: SpotJoinOwner) {}

  holdsBarrier(actorId: string): boolean {
    return this.open && this.intents.some((intent) => intent.actorId === actorId);
  }

  ensureOpen(): void {
    if (!this.open) {
      throw closedScopeError();
    }
  }

  register(intent: DeferredActorJoin): void {
    this.ensureOpen();
    const reserve = this.spot?.[RESERVE_ACTOR_JOIN];
    if (reserve === undefined) {
      this.intents.push(intent);
      return;
    }
    const release = reserve(
      intent.actorId,
      () => actorJoinScope.exit(intent.execute).catch(intent.reportFailure),
      (error) => {
        intent.reportFailure(error);
        discardWithoutWaiting(intent);
      }
    );

    // The Actor mailbox owns completion and shutdown drain from registration onwards.
    this.intents.push({
      ...intent,
      execute: async () => release(true),
      discard: () => {
        release(false);
        return intent.discard();
      }
    });
  }

  sealAfterHandlerTerminal(): void {
    this.open = false;
  }

  async prepareSealedJoins(): Promise<void> {
    // Only Actor dispatch starts admission before submitting its reply.
    if (this.spot !== undefined) return;
    for (let i = 0; i < this.intents.length; i++) await this.intents[i]!.prepare?.();
  }

  async activateSealedJoins(): Promise<void> {
    for (let i = 0; i < this.intents.length; i++) {
      const intent = this.intents[i]!;
      try {
        await intent.execute();
      } catch (error) {
        intent.reportFailure(error);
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

export function holdsDeferredJoinBarrier(actorId: string): boolean {
  return actorJoinScope.getStore()?.holdsBarrier(actorId) === true;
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
  spot: { readonly context?: (ZLinkSpot | ZLinkEntrySpot | ZLinkInstanceSpot)['context'] },
  handler: () => Promise<T> | T,
  prepareReply?: (result: T) => Promise<void> | void,
  sendReply?: () => void
): Promise<void> {
  const { context } = spot;
  if (context !== undefined && ('leaveActor' in context || 'destroyActor' in context)) {
    await runHandlerWithDeferredJoins(
      new ActorJoinRegistrationScope(context as SpotJoinOwner),
      handler,
      () => sendReply?.(),
      prepareReply
    );
    return;
  }
  const result = await actorJoinScope.exit(handler);
  await prepareReply?.(result);
  sendReply?.();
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
  return runHandlerWithDeferredJoins(
    new ActorJoinRegistrationScope(),
    handler,
    afterHandler,
    beforeJoins
  );
}

async function runHandlerWithDeferredJoins<T, TResult>(
  scope: ActorJoinRegistrationScope,
  handler: () => Promise<T> | T,
  afterHandler?: (result: T) => Promise<TResult> | TResult,
  beforeJoins?: (result: T) => Promise<void> | void
): Promise<TResult> {
  let result: T;
  try {
    const value = actorJoinScope.run(scope, handler);
    const then = readThenMethod<T>(value);
    result =
      then === undefined
        ? (value as T)
        : await actorJoinScope.run(scope, () => assimilateThenable(value, then));
    scope.sealAfterHandlerTerminal();
    await beforeJoins?.(result);
    await scope.prepareSealedJoins();
  } catch (error) {
    await scope.discard();
    throw error;
  }

  // Without a separate encoder the Actor terminal still owns encoding failure.
  // Once encoding succeeded, even a rejected transport submission activates Join.
  let reply: TResult;
  try {
    reply = (afterHandler === undefined ? result : await afterHandler(result)) as TResult;
  } catch (error) {
    if (beforeJoins === undefined) await scope.discard();
    else await scope.activateSealedJoins();
    throw error;
  }
  await scope.activateSealedJoins();
  return reply;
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
