// SPDX-License-Identifier: MPL-2.0

import type { BufferLike } from '../core/buffer_like';

const EMPTY_METADATA: Readonly<Map<number, Buffer>> = Object.freeze(new Map<number, Buffer>());
const EMPTY_BUFFER = Buffer.alloc(0);
const MESSAGE_WRAPPER_POOL_CAPACITY = 64;
const messageWrapperPool: Message[] = [];

type MessageLifecycle = 'open' | 'empty' | 'released';

type MutableMessageState = {
  _buffer: Buffer | undefined;
  _refCount: number;
  _metadata: Readonly<Map<number, Buffer>>;
  _nativeMessage?: unknown;
  _nativeReadOnly: boolean;
  _nativeReceiveSize: number | undefined;
  _lifecycle: MessageLifecycle;
  _receiveOwner?: object;
};

/** @internal */
export interface MessageNativeOperations {
  allocate(size: number): { data?: Buffer; nativeMessage: unknown };
  close(nativeMessage: unknown): void;
  copy(nativeMessage: unknown): { data?: Buffer; nativeMessage: unknown };
  data(nativeMessage: unknown): Buffer;
  copyData(nativeMessage: unknown): Buffer;
  copyTo(nativeMessage: unknown, destination: Uint8Array,
    sourceOffset: number, destinationOffset: number, length: number): number;
  fromBuffer(data: Buffer): { data?: Buffer; nativeMessage: unknown };
  move(
    destination: unknown,
    source: unknown,
    destinationData?: Buffer,
    sourceData?: Buffer
  ): void;
  refCount(nativeMessage: unknown): number;
  size(nativeMessage: unknown): number;
}

let nativeOperations: MessageNativeOperations | undefined;

/** @internal Configure the runtime operations hidden behind the Message contract. */
export function configureMessageNativeOperations(operations: MessageNativeOperations): void {
  nativeOperations = operations;
}

function requireMessageNativeOperations(): MessageNativeOperations {
  if (!nativeOperations) {
    throw new Error('Message native operations are not configured');
  }
  return nativeOperations;
}

function normalizeBufferLike(value: BufferLike, label = 'value'): Buffer {
  if (Buffer.isBuffer(value)) {
    return value;
  }
  if (value instanceof Uint8Array) {
    return Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  }
  if (typeof value === 'string') {
    return Buffer.from(value);
  }
  throw new TypeError(`${label} must be Buffer, Uint8Array, or string`);
}

/**
 * A message payload owned by this wrapper. The payload can use a JavaScript
 * Buffer or native storage. A successful synchronous submit consumes the
 * message. Managed async SEND also consumes it after taking a back-pressure
 * snapshot, which can happen before the admission stage resolves. A consumed
 * message reads as empty and cannot be submitted again. The runtime may reuse
 * the wrapper after its owner releases it.
 */
export class Message {
  private _buffer!: Buffer | undefined;
  private _refCount!: number;
  /** Opaque owner when this message uses native storage. */
  private _nativeMessage?: unknown;
  /** True when a received frame remains movable until data() exposes it. */
  private _nativeReadOnly!: boolean;
  private _nativeReceiveSize!: number | undefined;
  private _lifecycle!: MessageLifecycle;
  private _receiveOwner?: object;

  /**
   * Create a message holding an independent copy of `buffer` (a buffer-like
   * value or another {@link Message}); the source may be freely reused
   * afterward.
   */
  static from(buffer: BufferLike | Message): Message {
    const source = buffer instanceof Message
      ? buffer.ensureBuffer()
      : normalizeBufferLike(buffer, 'data');
    const nativeMessage = requireMessageNativeOperations().fromBuffer(source);
    return acquireMessageWrapper(
      nativeMessage.data,
      1,
      nativeMessage.nativeMessage
    );
  }

  /** Allocate a message with `size` bytes of writable payload storage. */
  static allocate(size: number): Message {
    if (!Number.isSafeInteger(size) || size < 0) {
      throw new RangeError('size must be a non-negative safe integer');
    }
    const nativeMessage = requireMessageNativeOperations().allocate(size);
    return acquireMessageWrapper(
      nativeMessage.data,
      1,
      nativeMessage.nativeMessage
    );
  }

  /** Return the payload as a Buffer backed by this message's storage. */
  data(): Buffer {
    return this.ensureBuffer();
  }

  /** Return a new Buffer copying the payload. */
  toBytes(): Buffer {
    return Buffer.from(this.ensureBuffer());
  }

  /** Return a new message sharing this native payload by reference count. */
  copy(): Message {
    if (!isMessageOpen(this)) {
      return Message.allocate(0);
    }
    const operations = requireMessageNativeOperations();
    const nativeMessage = operations.copy(this.ensureNativeMessage());
    const state = this as unknown as MutableMessageState;
    return acquireMessageWrapper(
      nativeMessage.data,
      operations.refCount(nativeMessage.nativeMessage),
      nativeMessage.nativeMessage,
      state._metadata
    );
  }

  /**
   * Move this payload into `destination`, replacing its previous payload and
   * leaving this message empty.
   */
  move(destination: Message): void {
    if (!(destination instanceof Message)) {
      throw new TypeError('destination must be a Message');
    }
    if (destination === this) {
      throw new TypeError('destination must be a different Message');
    }
    const sourceState = this as unknown as MutableMessageState;
    const destinationState = destination as unknown as MutableMessageState;
    if (!isMessageOpen(this) || !isMessageOpen(destination)) {
      throw new Error('cannot move a closed Message');
    }

    const operations = requireMessageNativeOperations();
    const sourceHadNativeStorage = sourceState._nativeMessage !== undefined;
    const destinationHadNativeStorage = destinationState._nativeMessage !== undefined;
    const sourceNative = this.ensureNativeMessage();
    const destinationNative = destination.ensureNativeMessage(true);
    operations.move(
      destinationNative,
      sourceNative,
      destinationHadNativeStorage ? destinationState._buffer : undefined,
      sourceHadNativeStorage ? sourceState._buffer : undefined
    );

    destinationState._buffer = undefined;
    destinationState._refCount = operations.refCount(destinationNative);
    destinationState._metadata = sourceState._metadata;
    destinationState._nativeReadOnly = false;
    sourceState._buffer = undefined;
    sourceState._refCount = operations.refCount(sourceNative);
    sourceState._metadata = EMPTY_METADATA;
    sourceState._nativeReadOnly = false;
  }

  /** Return a new message holding an independent deep copy of this payload. */
  clone(): Message {
    return Message.from(this);
  }

  /** Return the payload size in bytes. */
  size(): number {
    if (this._buffer !== undefined) {
      return this._buffer.length;
    }
    if (this._nativeMessage !== undefined) {
      if (this._nativeReadOnly) {
        // The cached value is also the read signal for empty parts.
        return this._nativeReceiveSize ??=
          requireMessageNativeOperations().size(this._nativeMessage);
      }
      return requireMessageNativeOperations().size(this._nativeMessage);
    }
    return 0;
  }

  /** Return true when the payload is empty. */
  isEmpty(): boolean {
    return this.size() === 0;
  }

  /**
   * Copy the payload (or `length` bytes from `sourceOffset`) into `destination`
   * at `destinationOffset`; return the number of bytes written. Throws
   * {@link RangeError} when the range is out of bounds.
   */
  copyTo(
    destination: Buffer | Uint8Array,
    sourceOffset = 0,
    destinationOffset = 0,
    length = this.size() - sourceOffset
  ): number {
    if (!Buffer.isBuffer(destination) && !(destination instanceof Uint8Array)) {
      throw new TypeError('destination must be a Buffer or Uint8Array');
    }
    if (
      !Number.isSafeInteger(sourceOffset)
      || sourceOffset < 0
      || !Number.isSafeInteger(destinationOffset)
      || destinationOffset < 0
      || !Number.isSafeInteger(length)
      || length < 0
      || sourceOffset + length > this.size()
      || destinationOffset + length > destination.byteLength
    ) {
      throw new RangeError('copy range is out of bounds');
    }
    if (this._buffer === undefined && this._nativeMessage !== undefined) {
      return requireMessageNativeOperations().copyTo(
        this._nativeMessage, destination, sourceOffset, destinationOffset, length
      );
    }
    const target = Buffer.isBuffer(destination)
      ? destination
      : Buffer.from(destination.buffer, destination.byteOffset, destination.byteLength);
    return this.ensureBuffer().copy(
      target,
      destinationOffset,
      sourceOffset,
      sourceOffset + length
    );
  }

  /**
   * Copy the payload into `destination` when it fits; return true on success,
   * or false when `destination` is too small.
   */
  tryCopyTo(destination: Buffer | Uint8Array): boolean {
    if (destination.byteLength < this.size()) {
      return false;
    }
    this.copyTo(destination);
    return true;
  }

  /** Decode the payload as text using `encoding`. */
  getString(encoding: BufferEncoding = 'utf8'): string {
    return this.ensureBuffer().toString(encoding);
  }

  /** Return the native payload reference count (a diagnostic only). */
  refCount(): number {
    return this._nativeMessage === undefined
      ? this._refCount
      : requireMessageNativeOperations().refCount(this._nativeMessage);
  }

  /** Release the payload. The receive envelope may still hold the wrapper. */
  close(): void {
    closeMessageWrapper(this);
  }

  /** Return the payload decoded as a UTF-8 string. */
  toString(): string {
    return this.getString();
  }

  private ensureBuffer(): Buffer {
    if (this._buffer !== undefined) {
      return this._buffer;
    }
    if (this._nativeMessage === undefined) {
      return EMPTY_BUFFER;
    }
    const nativeMessage = this._nativeMessage;
    const operations = requireMessageNativeOperations();
    if (this._nativeReadOnly) {
      // Received storage is movable until JavaScript observes it. Once
      // exposed, materialize a managed Buffer and release the native frame.
      this._buffer = operations.copyData(nativeMessage);
      operations.close(nativeMessage);
      this._nativeMessage = undefined;
      this._nativeReadOnly = false;
      return this._buffer;
    }
    this._buffer = operations.data(nativeMessage);
    return this._buffer;
  }

  private ensureNativeMessage(empty = false): unknown {
    if (this._nativeMessage !== undefined && (empty || !this._nativeReadOnly)) {
      return this._nativeMessage;
    }
    const operations = requireMessageNativeOperations();
    const nativeMessage = empty
      ? operations.allocate(0)
      : operations.fromBuffer(this.ensureBuffer());
    this._buffer = nativeMessage.data;
    this._nativeMessage = nativeMessage.nativeMessage;
    this._nativeReadOnly = false;
    this._refCount = 1;
    return nativeMessage.nativeMessage;
  }
}

/** @internal Acquire a Message facade for runtime-owned receive state. */
export function acquireMessageWrapper(
  buffer: Buffer | undefined,
  refCount = 1,
  nativeMessage?: unknown,
  metadata?: Readonly<Map<number, Buffer>>,
  nativeReadOnly = false
): Message {
  const message = messageWrapperPool.pop()
    ?? Object.create(Message.prototype) as Message;
  const state = message as unknown as MutableMessageState;
  state._buffer = buffer;
  state._refCount = refCount | 0;
  state._metadata = metadata ?? EMPTY_METADATA;
  state._nativeMessage = nativeMessage;
  state._nativeReadOnly = nativeReadOnly;
  state._nativeReceiveSize = undefined;
  state._lifecycle = 'open';
  state._receiveOwner = undefined;
  return message;
}

/** @internal Refill a live receive wrapper or acquire a replacement. */
export function refillNativeMessageWrapper(
  message: Message,
  nativeMessage: unknown
): Message {
  const state = message as unknown as MutableMessageState;
  if (!isMessageOpen(message)) {
    return acquireMessageWrapper(undefined, 1, nativeMessage, undefined, true);
  }
  if (state._nativeMessage !== undefined) {
    requireMessageNativeOperations().close(state._nativeMessage);
  }
  state._buffer = undefined;
  state._refCount = 1;
  state._metadata = EMPTY_METADATA;
  state._nativeMessage = nativeMessage;
  state._nativeReadOnly = true;
  state._nativeReceiveSize = undefined;
  return message;
}

/** @internal Record the receive owner before exposing a borrowed part. */
export function ownMessageWrapper(message: Message, owner: object): Message {
  (message as unknown as MutableMessageState)._receiveOwner = owner;
  return message;
}

/** @internal Close a payload, with pool return reserved for a detached wrapper. */
export function closeMessageWrapper(message: Message, owner?: object): void {
  const state = message as unknown as MutableMessageState;
  const lifecycle = state._receiveOwner === undefined || state._receiveOwner === owner
    ? 'released'
    : 'empty';
  if (state._lifecycle === 'released' || state._lifecycle === lifecycle) {
    return;
  }
  endMessageOwnership(message, lifecycle);
  if (lifecycle === 'released') {
    state._receiveOwner = undefined;
    if (messageWrapperPool.length < MESSAGE_WRAPPER_POOL_CAPACITY) {
      messageWrapperPool.push(message);
    }
  }
}

function endMessageOwnership(message: Message, lifecycle: 'empty' | 'released'): void {
  const state = message as unknown as MutableMessageState;
  if (state._nativeMessage !== undefined) {
    requireMessageNativeOperations().close(state._nativeMessage);
  }
  state._buffer = EMPTY_BUFFER;
  state._refCount = 0;
  state._metadata = EMPTY_METADATA;
  state._nativeMessage = undefined;
  state._nativeReadOnly = false;
  state._lifecycle = lifecycle;
}

/** @internal True while the caller owns the payload. */
export function isMessageOpen(message: Message): boolean {
  const state = message as unknown as MutableMessageState;
  return state._lifecycle === 'open';
}

/** @internal */
export function canShareNativeMessage(message: Message): boolean {
  const state = message as unknown as { _nativeMessage?: unknown };
  return state._nativeMessage !== undefined;
}

/** @internal Return the native handle when this message can share it. */
export function nativeMessageOf(message: Message): unknown | undefined {
  const state = message as unknown as MutableMessageState;
  return canShareNativeMessage(message) ? state._nativeMessage : undefined;
}

/**
 * @internal True when the caller has finished with this received part, so a
 * managed receive would avoid a later native read. Payload access through
 * data() counts. size() counts only when it returned zero: an empty part has
 * nothing left to expose, for any caller. A nonempty part that was only sized,
 * or never touched, stays eligible for native forwarding. The rule is
 * conservative: a caller that skips a part only misses the eager copy.
 */
export function hasReadReceivePart(message: Message): boolean {
  const state = message as unknown as MutableMessageState;
  return state._nativeReadOnly
    ? state._nativeReceiveSize === 0
    : state._buffer !== undefined
      && state._nativeMessage === undefined
      && state._refCount > 0
      && isMessageOpen(message);
}

/** @internal Mark a message whose ownership transferred to an operation empty. */
export function consumeSubmittedMessage(message: Message): void {
  if (isMessageOpen(message)) {
    endMessageOwnership(message, 'empty');
  }
}

/** @internal The native frame was taken by submission, so do not close it. */
export function consumeSubmittedNativeMessage(message: Message): void {
  const state = message as unknown as MutableMessageState;
  state._nativeMessage = undefined;
  consumeSubmittedMessage(message);
}

export type MessageLike = Message | BufferLike;
