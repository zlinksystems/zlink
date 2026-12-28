// SPDX-License-Identifier: MPL-2.0

import { Message, type MessageLike } from '../../contracts';
import {
  HandlerError,
  HandlerResult,
  RecvError,
  RecvResult,
  RequestError,
  RequestResult,
  SubmitError,
  SubmitResult,
  ZlinkError,
} from '../../contracts/errors/errors';
import type { ZLinkReadableHandler } from '../../contracts/sockets/socket';
import { consumeSubmittedMessage } from '../../contracts/messaging/message';
import type {
  RequestSubmission,
  SendSubmission,
} from '../../contracts/messaging/operations';
import { allocateReceiveBuffers, normalizeOperationPayload } from '../buffers/message_conversion';
import { consumeAcceptedNativeMessage } from './message_snapshot';
import { createError } from '../errors/error_mapping';
import { withRuntimeErrorMessage } from '../errors/error_state';
import { constants } from 'node:os';
import {
  isWouldBlock,
  nativeErrorMessage,
  submitNativeError,
} from '../errors/native_errors';
import type { NativeHandle } from '../native/binding_types';
import { requireNative } from '../native/native';
import { getNativeHandle } from '../handles/native_handle';
import type { OperationPayloadValue } from './send_operation_base';
import { messagesFromNativeBuffers } from './request_executor';
import { createNativeCompletion, type NativeCompletion } from './native_completion';

const COMPLETION_REQUEST = 2;
const COMPLETION_WRITABLE = 3;
const SEND_ADMITTED = 0;
const SEND_NOT_FOUND = 801;
const SEND_NOT_CONNECTED = 802;
const DONTWAIT = 1;

export interface NativeSubmitResult {
  readonly result: number;
  readonly nativeErrno: number;
  readonly completionId: bigint;
}

export interface NativeSyncRequestResult extends NativeSubmitResult {
  readonly completions: NativeCompletion[];
}

type CompletionKind = 'send' | 'request';
type AdmissionState = 'pending' | 'admitted';

interface RetryState {
  readonly kind: CompletionKind;
  readonly nativePayload: ReturnType<typeof normalizeOperationPayload>;
  readonly routingId: Buffer | null;
  readonly timeoutMs: number;
}

const RESOLVED_SEND = Promise.resolve();

/** Internal Framework hook for withdrawing a submission that waits for room. */
const WITHDRAW_OPERATION = Symbol.for('@zlink-systems/zlink:withdraw-request');

function ignoreUnobservedRejection(): void {}

function snapshotRetryPart(part: MessageLike): Buffer {
  return part instanceof Message ? part.toBytes() : Buffer.from(part);
}

function snapshotRetryPayload(
  payload: OperationPayloadValue<MessageLike>
): ReturnType<typeof normalizeOperationPayload> {
  if (!Array.isArray(payload)) return snapshotRetryPart(payload as MessageLike);
  if (payload.length === 1) return snapshotRetryPart(payload[0]);
  return payload.map(snapshotRetryPart);
}

function submitError(result: number, nativeErrno: number, message: string): SubmitError {
  return withRuntimeErrorMessage(
    new SubmitError(result as SubmitResult, nativeErrno),
    message
  );
}

function rejectedSubmitError(result: NativeSubmitResult, kind: CompletionKind): SubmitError | undefined {
  if (result.result !== SubmitResult.Backpressured || result.completionId === 0n) {
    return submitError(result.result, result.nativeErrno, `${kind} submit failed`);
  }
  if (isWouldBlock(result.nativeErrno)) return undefined;
  return submitError(
    SubmitResult.InternalError,
    constants.errno.EPROTO!,
    `backpressured ${kind} returned a wait token with non-EAGAIN errno`
  );
}

function requestError(result: number, message: string): RequestError {
  return withRuntimeErrorMessage(new RequestError(result as RequestResult), message);
}

export function consumeSubmittedMessages(
  payload: OperationPayloadValue<MessageLike>,
  consume = consumeSubmittedMessage
): void {
  if (payload instanceof Message) {
    consume(payload);
  } else if (Array.isArray(payload)) {
    for (const part of payload) {
      if (part instanceof Message) consume(part);
    }
  }
}

/** Two-phase correlation entry: publish and capture may arrive in either order. */
export class CompletionEntry<T> {
  readonly token: bigint;
  readonly kind: CompletionKind;
  readonly expectsUserContext: boolean;
  readonly promise: Promise<T>;
  readonly admitted: Promise<void>;
  completionId = 0n;
  published = false;
  captured = false;
  settled = false;
  value: T | undefined;
  error: unknown;
  private capturedCompletionId = 0n;
  private resolvePromise!: (value: T) => void;
  private rejectPromise!: (error: unknown) => void;
  private resolveAdmitted?: () => void;
  private rejectAdmitted?: (error: unknown) => void;

  constructor(
    token: bigint,
    kind: CompletionKind,
    expectsUserContext = true,
    admission: AdmissionState = 'pending'
  ) {
    this.token = token;
    this.kind = kind;
    this.expectsUserContext = expectsUserContext;
    this.promise = new Promise<T>((resolve, reject) => {
      this.resolvePromise = resolve;
      this.rejectPromise = reject;
    });
    // Either request stage can be ignored independently. Observe rejection
    // before returning the promises to application code.
    void this.promise.catch(ignoreUnobservedRejection);
    if (kind === 'send') {
      this.admitted = this.promise as Promise<void>;
    } else if (admission === 'admitted') {
      this.admitted = Promise.resolve();
    } else {
      this.admitted = new Promise<void>((resolve, reject) => {
        this.resolveAdmitted = resolve;
        this.rejectAdmitted = reject;
      });
      void this.admitted.catch(ignoreUnobservedRejection);
    }
  }

  admit(): void {
    this.resolveAdmitted?.();
  }

  publish(completionId: bigint): void {
    this.completionId = completionId;
    this.published = true;
    this.validateRequestCorrelation();
    this.settleIfJoined();
  }

  awaitWritable(completionId: bigint): void {
    this.completionId = completionId;
    this.published = true;
    this.captured = false;
  }

  succeed(value: T): void {
    if (this.settled) return;
    this.published = true;
    this.captured = true;
    this.value = value;
    this.settleIfJoined();
  }

  capture(
    kind: number, completionId: bigint, userContext: bigint, requestResult: number, parts?: Buffer[]
  ): void {
    if (this.captured) return;
    this.capturedCompletionId = completionId;
    try {
      if (this.kind !== 'request' || kind !== COMPLETION_REQUEST) {
        throw requestError(RequestResult.InternalError, 'request completion kind mismatch');
      }
      const expectedContext = this.expectsUserContext ? this.token : 0n;
      if (userContext !== expectedContext) {
        throw requestError(RequestResult.InternalError, 'request completion context mismatch');
      }
      if (requestResult !== RequestResult.Ok) {
        throw requestError(requestResult, 'request failed');
      }
      this.value = messagesFromNativeBuffers(parts) as T;
    } catch (error) {
      this.error = error;
    }
    this.captured = true;
    this.validateRequestCorrelation();
    this.settleIfJoined();
  }

  fail(error: unknown, admissionPending = false): void {
    if (this.settled) return;
    if (admissionPending) this.rejectAdmitted?.(error);
    this.published = true;
    this.captured = true;
    this.error = error;
    this.settleIfJoined();
  }

  private settleIfJoined(): void {
    if (!this.published || !this.captured || this.settled) return;
    this.settled = true;
    if (this.error !== undefined) this.rejectPromise(this.error);
    else this.resolvePromise(this.value as T);
  }

  private validateRequestCorrelation(): void {
    if (this.kind !== 'request' || !this.published || !this.captured) return;
    if (this.capturedCompletionId !== this.completionId) {
      this.error = requestError(
        RequestResult.InternalError,
        'request completion id mismatch'
      );
    }
  }
}

const owners = new WeakMap<object, CompletionOwner>();

export class CompletionOwner {
  private readonly native = requireNative();
  private readonly byToken = new Map<bigint, CompletionEntry<unknown>>();
  private readonly byId = new Map<bigint, CompletionEntry<unknown>>();
  private readonly retries = new Map<bigint, RetryState>();
  private readonly writableRetries: CompletionEntry<unknown>[] = [];
  private nextToken = 1n;
  private publicOwner: object | null = null;
  private readableWatch: NativeHandle | null = null;
  private readableHandler: ZLinkReadableHandler | null = null;
  private receiveError: ZlinkError | null = null;
  private readonly readableReady = (status = 0, nativeErrno = 0): void =>
    this.notifyReadable(status, nativeErrno);
  private managedWritableWaitCount = 0;

  constructor(private readonly socket: object) {}

  /** The socket's native handle; a closed socket throws before entering Core. */
  private get handle(): unknown {
    return getNativeHandle(this.socket as import('../handles/native_handle').NativeHandle);
  }

  setReadableHandler(handler: ZLinkReadableHandler): void {
    if (typeof handler !== 'function') {
      throw withRuntimeErrorMessage(
        new HandlerError(HandlerResult.InvalidArgument, 0),
        'readable handler must be a function');
    }
    const previousHandler = this.readableHandler;
    this.readableHandler = handler;
    try {
      this.ensureReadableWatch();
    } catch (error) {
      this.readableHandler = previousHandler;
      throw error;
    }
    // The mailbox fd reports later progress; an initial drain also observes
    // already-queued data and arms an empty receive pipe before waiting.
    queueMicrotask(this.readableReady);
  }

  throwReceiveError(): void {
    const error = this.receiveError;
    this.receiveError = null;
    if (error !== null) throw error;
  }

  submitSend(
    payload: OperationPayloadValue<MessageLike>,
    routingId: Buffer | null
  ): SendSubmission {
    const token = this.nextToken++;
    let nativePayload: ReturnType<typeof normalizeOperationPayload>;
    try {
      nativePayload = normalizeOperationPayload(payload);
    } catch (error) {
      throw submitNativeError(error, 'send submit failed');
    }

    let result: NativeSubmitResult;
    try {
      result = this.native.socketSubmitSend(
        this.handle,
        nativePayload,
        routingId,
        DONTWAIT,
        token
      ) as NativeSubmitResult;
    } catch (error) {
      throw submitNativeError(error, 'send submit failed');
    }

    if (result.result === SubmitResult.Ok) {
      consumeSubmittedMessages(payload, consumeAcceptedNativeMessage);
      if (result.completionId !== 0n) {
        throw submitError(
          SubmitResult.InternalError,
          result.nativeErrno,
          'successful send returned a completion token'
        );
      }
      return { result: SubmitResult.Ok, admitted: RESOLVED_SEND };
    }

    const failure = rejectedSubmitError(result, 'send');
    if (failure) throw failure;

    if (this.publicOwner === null) {
      // Core owns the issued WRITABLE token until it is pulled or the socket
      // closes. Retain only its correlation entry for later public-poller or
      // lifecycle cleanup; the rejected caller keeps ownership of its payload.
      const entry = new CompletionEntry<void>(token, 'send', false);
      entry.awaitWritable(result.completionId);
      this.byToken.set(token, entry as CompletionEntry<unknown>);
      this.byId.set(result.completionId, entry as CompletionEntry<unknown>);
      const error = submitError(
        SubmitResult.InvalidState,
        0,
        'async send requires a PollCompletion owner when backpressured'
      );
      entry.fail(error, true);
      throw error;
    }

    let retryPayload: ReturnType<typeof normalizeOperationPayload>;
    try {
      // Core retains no SEND payload. Copy only after actual rejection, before
      // returning control to user code, so later caller mutation is invisible.
      retryPayload = snapshotRetryPayload(payload);
      consumeSubmittedMessages(payload);
    } catch (error) {
      throw error;
    }

    const entry = new CompletionEntry<void>(token, 'send', false);
    entry.awaitWritable(result.completionId);
    this.byToken.set(token, entry as CompletionEntry<unknown>);
    this.byId.set(result.completionId, entry as CompletionEntry<unknown>);
    this.retries.set(token, {
      kind: 'send',
      nativePayload: retryPayload,
      routingId: routingId === null ? null : Buffer.from(routingId),
      timeoutMs: 0,
    });
    this.managedWritableWaitCount += 1;
    const submission: SendSubmission = {
      result: SubmitResult.Backpressured,
      admitted: entry.admitted
    };
    return Object.defineProperty(submission, WITHDRAW_OPERATION, {
      value: () => this.withdraw(entry)
    });
  }

  submitRequest(
    payload: OperationPayloadValue<MessageLike>,
    target: Buffer | null,
    timeoutMs: number
  ): RequestSubmission {
    const token = this.nextToken++;
    let nativePayload: ReturnType<typeof normalizeOperationPayload>;
    try {
      nativePayload = normalizeOperationPayload(payload);
    } catch (error) {
      throw submitNativeError(error, 'request submit failed');
    }
    this.requirePublicOwner('async request requires a PollCompletion owner');

    let result: NativeSubmitResult;
    try {
      result = this.native.socketSubmitRequest(
        this.handle,
        target,
        nativePayload,
        timeoutMs,
        DONTWAIT,
        token
      ) as NativeSubmitResult;
    } catch (error) {
      throw submitNativeError(error, 'request submit failed');
    }

    if (result.result === SubmitResult.Ok) {
      if (result.completionId === 0n) {
        throw submitError(
          SubmitResult.InternalError,
          result.nativeErrno,
          'successful request returned no completion id'
        );
      }
      consumeSubmittedMessages(payload, consumeAcceptedNativeMessage);
      const entry = this.createEntry<Message[]>('request', token, true, 'admitted');
      this.publish(entry, result.completionId);
      return {
        result: SubmitResult.Ok,
        admitted: entry.admitted,
        reply: entry.promise,
      };
    }

    const failure = rejectedSubmitError(result, 'request');
    if (failure) throw failure;

    let retryPayload: ReturnType<typeof normalizeOperationPayload>;
    try {
      // Core retains no REQUEST payload before admission. Snapshot only after
      // refusal, then release the caller-visible Message wrappers immediately.
      retryPayload = snapshotRetryPayload(payload);
      consumeSubmittedMessages(payload);
    } catch (error) {
      throw error;
    }

    const entry = this.createEntry<Message[]>('request', token);
    entry.awaitWritable(result.completionId);
    this.byId.set(result.completionId, entry as CompletionEntry<unknown>);
    this.retries.set(token, {
      kind: 'request',
      nativePayload: retryPayload,
      routingId: target === null ? null : Buffer.from(target),
      timeoutMs,
    });
    this.managedWritableWaitCount += 1;
    const submission: RequestSubmission = {
      result: SubmitResult.Backpressured,
      admitted: entry.admitted,
      reply: entry.promise,
    };
    return Object.defineProperty(submission, WITHDRAW_OPERATION, {
      value: () => this.withdraw(entry),
    });
  }

  /**
   * True: the operation waited for room and will never be sent. False: retry
   * submission was already accepted or the operation had already ended.
   */
  private withdraw(entry: CompletionEntry<unknown>): boolean {
    if (!this.retries.has(entry.token)) return false;
    entry.fail(new DOMException('operation was withdrawn before it was sent', 'AbortError'), true);
    // Core owns the wait token until its WRITABLE record is taken, so the
    // entry stays registered; that record then removes it.
    this.removeRetry(entry);
    return true;
  }

  requestSync(
    payload: OperationPayloadValue<MessageLike>,
    target: Buffer | null,
    timeoutMs: number
  ): Message[] {
    const entry = this.register<Message[]>('request', false);
    let result: NativeSyncRequestResult;
    try {
      result = this.native.socketRequestSync(
        this.handle,
        target,
        normalizeOperationPayload(payload),
        timeoutMs,
        allocateReceiveBuffers,
        createNativeCompletion
      ) as NativeSyncRequestResult;
    } catch (error) {
      this.failEntry(entry, submitNativeError(error, 'request submit failed'));
      throw entry.error;
    }
    if (result.result !== SubmitResult.Ok) {
      this.failEntry(entry, submitError(result.result, result.nativeErrno, 'request submit failed'));
      throw entry.error;
    }
    consumeSubmittedMessages(payload);
    this.publish(entry, result.completionId);
    for (const record of result.completions) {
      this.capture(record.kind, record.completionId, record.userContext,
        record.sendResult, record.terminalErrno, record.requestResult, record.parts);
    }
    this.drain();
    if (!entry.settled) {
      this.failEntry(entry, requestError(RequestResult.InternalError, 'request completion missing'));
    }
    if (entry.error !== undefined) throw entry.error;
    return entry.value ?? [];
  }

  sendSync(payload: OperationPayloadValue<MessageLike>, routingId: Buffer | null): void {
    let result: NativeSubmitResult;
    try {
      result = this.native.socketSubmitSend(
        this.handle,
        normalizeOperationPayload(payload),
        routingId,
        0,
        0n
      ) as NativeSubmitResult;
    } catch (error) {
      throw submitNativeError(error, 'send failed');
    }
    if (result.result !== SubmitResult.Ok) {
      throw submitError(result.result, result.nativeErrno, 'send failed');
    }
    consumeSubmittedMessages(payload, consumeAcceptedNativeMessage);
    if (result.completionId !== 0n) {
      throw submitError(
        SubmitResult.InternalError,
        result.nativeErrno,
        'successful synchronous send returned a completion token'
      );
    }
  }

  transferToPublic(owner: object): boolean {
    if (this.publicOwner && this.publicOwner !== owner) {
      throw submitError(SubmitResult.InvalidState, 0, 'completion owner already transferred');
    }
    if (this.publicOwner === owner) return false;
    this.publicOwner = owner;
    return true;
  }

  releasePublic(owner: object): void {
    if (this.publicOwner !== owner) return;
    this.publicOwner = null;
  }

  drain(caller?: object): number {
    if (this.publicOwner !== null && this.publicOwner !== caller) return 0;
    const processed = this.native.socketCompletionDrain(
      this.handle, allocateReceiveBuffers, this.captureDrained
    );
    // Resubmission can enqueue another WRITABLE immediately. It belongs to
    // the next drain, after this queue has reached NO_DATA.
    try {
      for (const entry of this.writableRetries) this.attemptRetry(entry);
    } finally {
      this.writableRetries.length = 0;
    }
    return processed;
  }

  private readonly captureDrained = (
    kind: number, completionId: bigint, userContext: bigint, _peer: Buffer | null | undefined,
    sendResult: number, terminalErrno: number, requestResult: number, parts?: Buffer[]
  ): unknown => {
    this.capture(kind, completionId, userContext, sendResult, terminalErrno, requestResult, parts);
    return this.handle;
  };

  hasManagedWritableWait(): boolean {
    return this.managedWritableWaitCount !== 0;
  }

  /**
   * Ends every pending operation with the lifecycle errno. The context
   * shutdown calls it with ETERM, because Core then ends the completion pull
   * with ETERM; a poller wait never ends an operation.
   */
  terminatePending(nativeErrno: number): void {
    for (const entry of this.byToken.values()) {
      const admissionPending = this.retries.has(entry.token);
      const error = entry.kind === 'request' && !admissionPending
        ? withRuntimeErrorMessage(
            new RequestError(RequestResult.Terminated, nativeErrno), 'context was shut down')
        : submitError(SubmitResult.Terminated, nativeErrno, 'context was shut down');
      entry.fail(error, admissionPending);
    }
    this.byToken.clear();
    this.byId.clear();
    this.retries.clear();
    this.writableRetries.length = 0;
    this.managedWritableWaitCount = 0;
  }

  failPublicWaitTerminated(caller: object, nativeErrno: number): void {
    if (this.publicOwner === caller) this.terminatePending(nativeErrno);
  }

  /**
   * Ends every retained operation after the socket's one successful native
   * close. The socket's handle record is the only closed decider; a second
   * call finds nothing left.
   */
  close(): void {
    this.publicOwner = null;
    this.readableHandler = null;
    this.receiveError = null;
    for (const entry of this.byToken.values()) {
      const admissionPending = this.retries.has(entry.token);
      entry.fail(entry.kind === 'request' && !admissionPending
        ? requestError(RequestResult.Terminated, 'socket closed')
        : submitError(SubmitResult.Terminated, 0, 'socket closed'),
      admissionPending);
    }
    this.byToken.clear();
    this.byId.clear();
    this.retries.clear();
    this.writableRetries.length = 0;
    this.managedWritableWaitCount = 0;
  }

  private register<T>(
    kind: CompletionKind,
    expectsUserContext = true
  ): CompletionEntry<T> {
    return this.createEntry<T>(kind, this.nextToken++, expectsUserContext);
  }

  private createEntry<T>(
    kind: CompletionKind,
    token: bigint,
    expectsUserContext = true,
    admission: AdmissionState = 'pending'
  ): CompletionEntry<T> {
    const entry = new CompletionEntry<T>(token, kind, expectsUserContext, admission);
    this.byToken.set(entry.token, entry as CompletionEntry<unknown>);
    return entry;
  }

  private publish(entry: CompletionEntry<unknown>, completionId: bigint): void {
    entry.publish(completionId);
    if (completionId !== 0n) this.byId.set(completionId, entry);
    this.removeIfSettled(entry);
  }

  private capture(
    kind: number, completionId: bigint, userContext: bigint,
    sendResult: number, terminalErrno: number, requestResult: number, parts?: Buffer[]
  ): void {
    const entry = userContext !== 0n ? this.byToken.get(userContext) : this.byId.get(completionId);
    if (!entry) return; // Native already closed the unclaimed completion.
    if (this.retries.has(entry.token)) {
      this.captureWritable(entry, kind, completionId, userContext, sendResult, terminalErrno);
      return;
    }
    entry.capture(kind, completionId, userContext, requestResult, parts);
    this.removeIfSettled(entry);
  }

  private captureWritable(
    entry: CompletionEntry<unknown>,
    kind: number, completionId: bigint, userContext: bigint, sendResult: number, terminalErrno: number
  ): void {
    if (kind !== COMPLETION_WRITABLE
        || completionId !== entry.completionId
        || userContext !== entry.token) {
      this.failEntry(entry, submitError(
        SubmitResult.InternalError,
        terminalErrno,
        'writable completion did not match the pending operation'
      ));
      return;
    }

    this.byId.delete(entry.completionId);
    if (sendResult !== SEND_ADMITTED) {
      const result = sendResult === SEND_NOT_FOUND
        ? SubmitResult.NotFound
        : sendResult === SEND_NOT_CONNECTED
          ? SubmitResult.NotConnected
          : SubmitResult.InternalError;
      const error = submitError(result,
        result === SubmitResult.InternalError
          ? constants.errno.EPROTO!
          : terminalErrno,
        'submit target became unavailable');
      this.failEntry(entry, error);
      return;
    }
    this.writableRetries.push(entry);
  }

  private attemptRetry(entry: CompletionEntry<unknown>): void {
    const retry = this.retries.get(entry.token);
    if (!retry) {
      entry.fail(submitError(
        SubmitResult.InternalError,
        0,
        'pending operation payload is missing'
      ), true);
      this.removeIfSettled(entry);
      return;
    }

    let result: NativeSubmitResult;
    try {
      result = retry.kind === 'send'
        ? this.native.socketSubmitSend(
            this.handle,
            retry.nativePayload,
            retry.routingId,
            DONTWAIT,
            entry.token
          ) as NativeSubmitResult
        : this.native.socketSubmitRequest(
            this.handle,
            retry.routingId,
            retry.nativePayload,
            retry.timeoutMs,
            DONTWAIT,
            entry.token
          ) as NativeSubmitResult;
    } catch (error) {
      this.failEntry(entry, submitNativeError(error, `${retry.kind} submit failed`));
      return;
    }

    if (result.result === SubmitResult.Ok) {
      const validCompletionId = retry.kind === 'send'
        ? result.completionId === 0n
        : result.completionId !== 0n;
      if (!validCompletionId) {
        this.failEntry(entry, submitError(
          SubmitResult.InternalError,
          result.nativeErrno,
          `successful ${retry.kind} returned an invalid completion id`
        ));
        return;
      }
      this.removeRetry(entry);
      if (retry.kind === 'send') {
        entry.succeed(undefined);
        this.removeIfSettled(entry);
      } else {
        entry.admit();
        entry.publish(result.completionId);
        this.byId.set(result.completionId, entry);
      }
      return;
    }

    const failure = rejectedSubmitError(result, retry.kind);
    if (failure) {
      this.failEntry(entry, failure);
      return;
    }
    if (entry.completionId !== 0n) this.byId.delete(entry.completionId);
    entry.awaitWritable(result.completionId);
    this.byId.set(result.completionId, entry);
  }

  private failEntry(entry: CompletionEntry<unknown>, error: unknown): void {
    entry.fail(error, this.retries.has(entry.token));
    this.removeIfSettled(entry);
  }

  private removeIfSettled(entry: CompletionEntry<unknown>): void {
    if (!entry.settled) return;
    this.byToken.delete(entry.token);
    if (entry.completionId !== 0n) this.byId.delete(entry.completionId);
    this.removeRetry(entry);
  }

  private removeRetry(entry: CompletionEntry<unknown>): void {
    if (this.retries.delete(entry.token)) this.managedWritableWaitCount -= 1;
  }

  private requirePublicOwner(message: string): void {
    if (this.publicOwner === null) {
      throw submitError(SubmitResult.InvalidState, 0, message);
    }
  }

  private ensureReadableWatch(): void {
    if (this.readableWatch !== null || this.readableHandler === null) return;
    this.readableWatch = this.native.socketReadableWatchStart(
      this.handle,
      this.readableReady
    ) as NativeHandle;
  }

  private notifyReadable(status: number, watchErrno: number): void {
    if (this.readableWatch === null) return;
    if (status !== 0) {
      const message = watchErrno === 0
        ? `socket readable watch failed (${status})`
        : `socket readable watch acknowledgement failed (${watchErrno})`;
      this.receiveError = status > 0
        ? createError('config', watchErrno, message, status)
        : withRuntimeErrorMessage(new RecvError(RecvResult.InternalError, watchErrno || status), message);
      this.stopReadableWatch();
    }
    // The libuv watch only delivers readiness. The handler's public Poller
    // wait owns any completion drain and may also consume application data.
    this.readableHandler?.();
  }

  /** Restarts the readable watch that a refused native close had stopped. */
  resumeReadableWatch(): void {
    this.ensureReadableWatch();
  }

  /**
   * Stops the libuv readable watch, whose callback enters Core on the socket.
   * The socket stops it before the native close.
   */
  stopReadableWatch(): void {
    const watch = this.readableWatch;
    this.readableWatch = null;
    if (watch === null) return;
    this.native.socketReadableWatchStop(watch);
  }
}

export function installCompletionOwner(socket: object): CompletionOwner {
  const owner = new CompletionOwner(socket);
  owners.set(socket, owner);
  return owner;
}

export function completionOwnerOf(socket: object): CompletionOwner {
  const owner = owners.get(socket);
  if (!owner) throw new TypeError('socket has no completion owner');
  return owner;
}

/** Ends the socket's pending operations; see CompletionOwner.terminatePending. */
export function releaseCompletionOwner(socket: object): void {
  const owner = owners.get(socket);
  if (!owner) return;
  owner.close();
  owners.delete(socket);
}
