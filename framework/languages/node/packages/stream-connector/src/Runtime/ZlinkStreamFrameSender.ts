import type {
  ZlinkStreamConnection,
  ZlinkStreamEncodedPayload,
  ZlinkStreamError,
  ZlinkStreamMetadata
} from '../Contracts';
import { ZlinkStreamErrorCode, ZlinkStreamException, ZlinkStreamMessageKind } from '../Contracts';
import { ZLINK_STREAM_FRAME_PREFIX_BYTES } from '@zlink-systems/stream-wire';
import type { ZlinkStreamFrameProtocol } from './Protocol/ZlinkStreamFrameProtocol';
import { connectorError, throwIfAborted } from './ZlinkStreamSupport';

/**
 * Largest header plus payload of one unreliable message (zlink core/doc/spec/core/socket/08-stream.en.md
 * §4.1, ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY). The connector has no Core under WS, so it keeps
 * Core's check itself (stream-connector spec §4.7, §5.1); a test pins this to Core's value.
 */
export const ZLINK_STREAM_MAX_UNRELIABLE_BODY = 890;

export interface ZlinkStreamWriteOptions {
  readonly signal?: AbortSignal;
  readonly onAccepted?: () => void;
  readonly beforeWrite?: () => void;
  readonly onFailure?: (error: unknown) => void;
}

interface QueuedWrite {
  readonly frame: Uint8Array;
  readonly beforeWrite?: () => void;
  readonly complete: () => void;
  readonly fail: (error: unknown) => void;
}

function ignoreUnreliableCompletion(): void {}

/**
 * The frame write queue of one connection writes accepted frames in order.
 */
export class ZlinkStreamConnectionWriteQueue {
  private readonly queue = new Set<QueuedWrite>();
  // Only the latest unreliable frame per channel waits here; a newer one replaces it.
  private readonly latestByChannel = new Map<number, QueuedWrite>();
  private unreliableTurn = false;
  private active: QueuedWrite | undefined;

  /**
   * @param writeFailed Ends the connection whose transport write failed (spec
   *   stream-connector 32 §9: a transport write failure ends the connection as
   *   `TransportError`).
   */
  constructor(
    private readonly connection: ZlinkStreamConnection,
    private readonly writeFailed: (error: ZlinkStreamError) => void
  ) {}

  enqueue(operation: QueuedWrite): void {
    this.queue.add(operation);
    this.advance();
  }

  enqueueUnreliable(channel: number, operation: QueuedWrite): void {
    this.latestByChannel.set(channel, operation);
    this.advance();
  }

  cancel(operation: QueuedWrite, error: unknown): void {
    if (this.queue.delete(operation) || this.active === operation) operation.fail(error);
  }

  /**
   * Spec stream-connector 32 §7: when the connection ends, frames that have not
   * reached the transport are not written and the frame being written is not
   * waited for. The operations of both fail with `error`.
   */
  failAll(error: unknown): void {
    const operations = Array.from(this.queue);
    if (this.active !== undefined) operations.unshift(this.active);
    this.queue.clear();
    this.latestByChannel.clear();
    this.active = undefined;
    for (const operation of operations) operation.fail(error);
  }

  private advance(): void {
    // Reliable and unreliable frames take turns when both are waiting.
    while (this.active === undefined) {
      const next = this.takeNext();
      if (next === undefined) return;
      try {
        next.beforeWrite?.();
      } catch (error) {
        next.fail(error);
        continue;
      }
      this.start(next);
    }
  }

  private takeNext(): QueuedWrite | undefined {
    if (this.unreliableTurn) {
      const turn = this.takeUnreliable();
      if (turn !== undefined) {
        this.unreliableTurn = false;
        return turn;
      }
    }
    for (const next of this.queue) {
      this.queue.delete(next);
      this.unreliableTurn = true;
      return next;
    }
    return this.takeUnreliable();
  }

  private takeUnreliable(): QueuedWrite | undefined {
    for (const [channel, operation] of this.latestByChannel) {
      this.latestByChannel.delete(channel);
      return operation;
    }
    return undefined;
  }

  private start(next: QueuedWrite): void {
    this.active = next;
    let write: Promise<void>;
    try {
      // Once a frame starts writing, caller cancellation cannot interrupt it.
      write = Promise.resolve(this.connection.write(next.frame));
    } catch (error) {
      write = Promise.reject(error);
    }
    void write
      .then(
        () => next.complete(),
        (cause) => this.failWrite(next, cause)
      )
      .finally(() => {
        if (this.active !== next) return;
        this.active = undefined;
        this.advance();
      });
  }

  /**
   * Spec stream-connector 32 §9: a transport write failure is `SendFailed` for
   * the operation of that write, and it ends the connection. The ending fails
   * every other operation of the connection with `Disconnected`. A write that
   * fails after the connection already ended belongs to that ending, which has
   * already failed its operation with `Disconnected`.
   */
  private failWrite(operation: QueuedWrite, cause: unknown): void {
    if (this.active !== operation) return;
    const error: ZlinkStreamError = {
      code: ZlinkStreamErrorCode.SendFailed,
      message: `Frame write failed: ${cause instanceof Error ? cause.message : String(cause)}`,
      cause
    };
    operation.fail(new ZlinkStreamException(error));
    this.writeFailed(error);
  }
}

export class ZlinkStreamFrameSender {
  private readonly queues = new Map<ZlinkStreamConnection, ZlinkStreamConnectionWriteQueue>();

  constructor(private readonly protocol: ZlinkStreamFrameProtocol) {}

  async send(
    connection: ZlinkStreamConnection,
    kind: ZlinkStreamMessageKind,
    name: string,
    payload: ZlinkStreamEncodedPayload,
    metadata: ZlinkStreamMetadata,
    compress: boolean,
    requestSeq: bigint | undefined,
    correlationId?: string,
    actorSlot?: number,
    options?: ZlinkStreamWriteOptions
  ): Promise<void> {
    throwIfAborted(options?.signal);
    await this.write(
      connection,
      this.protocol.encode(
        kind,
        name,
        payload,
        metadata,
        compress,
        requestSeq,
        correlationId,
        actorSlot
      ),
      options
    );
  }

  /**
   * Accepts one `Unreliable` (kind 6) message into the connection's latest-per-channel queue.
   * Header plus payload over {@link ZLINK_STREAM_MAX_UNRELIABLE_BODY} fails before any write. The
   * call completes on acceptance; nobody waits for the write and a replaced message is dropped.
   */
  sendUnreliable(
    connection: ZlinkStreamConnection,
    name: string,
    payload: ZlinkStreamEncodedPayload,
    metadata: ZlinkStreamMetadata,
    actorSlot: number | undefined,
    channel: number,
    bindingGeneration: number
  ): void {
    const frame = this.protocol.encode(
      ZlinkStreamMessageKind.Unreliable,
      name,
      payload,
      metadata,
      false,
      undefined,
      undefined,
      actorSlot,
      { channel, bindingGeneration }
    );
    const queue = this.queues.get(connection);
    if (queue === undefined) {
      throw connectorError(ZlinkStreamErrorCode.Disconnected, 'Connector is not connected.');
    }
    if (frame.length - ZLINK_STREAM_FRAME_PREFIX_BYTES > ZLINK_STREAM_MAX_UNRELIABLE_BODY) {
      throw connectorError(
        ZlinkStreamErrorCode.ValidationFailed,
        `An unreliable message exceeds ${ZLINK_STREAM_MAX_UNRELIABLE_BODY} bytes of header and payload.`
      );
    }
    queue.enqueueUnreliable(channel, {
      frame,
      complete: ignoreUnreliableCompletion,
      fail: ignoreUnreliableCompletion
    });
  }

  createRequestSender(
    connection: ZlinkStreamConnection,
    name: string,
    payload: ZlinkStreamEncodedPayload,
    metadata: ZlinkStreamMetadata,
    compress: boolean,
    correlationId: string,
    actorSlot?: number
  ): (requestSeq: bigint, options: ZlinkStreamWriteOptions, ticket?: string) => Promise<void> {
    let firstFrame: Uint8Array | undefined;
    return async (requestSeq, options, ticket) => {
      throwIfAborted(options.signal);
      const frame =
        firstFrame === undefined
          ? (firstFrame = this.protocol.encode(
              ZlinkStreamMessageKind.Request,
              name,
              payload,
              metadata,
              compress,
              requestSeq,
              correlationId,
              actorSlot
            ))
          : this.protocol.reencodeRequest(firstFrame, requestSeq, ticket);
      await this.write(connection, frame, options);
    };
  }

  /**
   * Writes a control frame (heartbeat ping or pong). A control frame belongs to
   * no operation: its write failure ends the connection through the write
   * queue like any other write (spec stream-connector 32 §9), and a connection
   * that has already ended does not write it. The promise settles when the
   * write has ended either way.
   */
  sendControl(connection: ZlinkStreamConnection, name: string): Promise<void> {
    const queue = this.queues.get(connection);
    if (queue === undefined) return Promise.resolve();
    const frame = this.protocol.encodeControl(name);
    return new Promise<void>((resolve) => {
      queue.enqueue({ frame, complete: resolve, fail: () => resolve() });
    });
  }

  /**
   * Gives a connection that has just been established its own write queue.
   * `writeFailed` ends that connection when one of its transport writes fails.
   */
  open(connection: ZlinkStreamConnection, writeFailed: (error: ZlinkStreamError) => void): void {
    this.queues.set(connection, new ZlinkStreamConnectionWriteQueue(connection, writeFailed));
  }

  /**
   * Ends the write queue of a connection that has ended, by close and by
   * transport loss alike. Every operation still in it fails with `error`.
   */
  failUnwritten(connection: ZlinkStreamConnection, error: unknown): void {
    const queue = this.queues.get(connection);
    if (queue === undefined) return;
    this.queues.delete(connection);
    queue.failAll(error);
  }

  private write(
    connection: ZlinkStreamConnection,
    frame: Uint8Array,
    options: ZlinkStreamWriteOptions = {}
  ): Promise<void> {
    // Property reads, not destructuring: emscripten JSDCE deletes destructuring declarations.
    const signal = options.signal;
    const beforeWrite = options.beforeWrite;
    const onAccepted = options.onAccepted;
    const onFailure = options.onFailure;
    throwIfAborted(signal);
    const queue = this.queues.get(connection);
    if (queue === undefined) {
      throw connectorError(ZlinkStreamErrorCode.Disconnected, 'Connector is not connected.');
    }
    let operation!: QueuedWrite;
    let settled = false;
    const promise = new Promise<void>((resolve, reject) => {
      const cleanup = () => signal?.removeEventListener('abort', onAbort);
      const onAbort = () =>
        queue.cancel(
          operation,
          connectorError(ZlinkStreamErrorCode.Disconnected, 'Operation canceled.')
        );
      operation = {
        frame,
        beforeWrite,
        complete: () => {
          if (settled) return;
          settled = true;
          cleanup();
          resolve();
        },
        fail: (error) => {
          if (settled) return;
          settled = true;
          cleanup();
          reject(error);
          onFailure?.(error);
        }
      };
      signal?.addEventListener('abort', onAbort, { once: true });
      onAccepted?.();
      queue.enqueue(operation);
    });
    return promise;
  }
}
