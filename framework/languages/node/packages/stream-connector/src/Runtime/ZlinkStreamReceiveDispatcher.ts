import type { ZlinkStreamConnection, ZlinkStreamError } from '../Contracts';
import { ZlinkStreamErrorCode, ZlinkStreamMessageKind } from '../Contracts';
import type { ZlinkStreamHeader } from '../Contracts/ZlinkStreamModels';
import type { ZlinkStreamFrameProtocol } from './Protocol/ZlinkStreamFrameProtocol';
import {
  ZLINK_STREAM_HEARTBEAT_PING,
  ZLINK_STREAM_HEARTBEAT_PONG
} from './Protocol/ZlinkStreamFrameProtocol';
import type { ZlinkStreamConnectorEvents } from './ZlinkStreamConnectorEvents';
import type { ZlinkStreamFrameSender } from './ZlinkStreamFrameSender';
import type { ZlinkStreamPendingRequests } from './ZlinkStreamPendingRequests';
import type { ZlinkStreamReceivedMessages } from './ZlinkStreamReceivedMessages';
import { connectorError, toStreamError, utf8Decode } from './ZlinkStreamSupport';
import { decodeSessionClosing, ZLINK_SESSION_CLOSING } from './Protocol/ZlinkSessionClosing';
import type { ZlinkStreamCloseReason } from '../Contracts';
import {
  zlinkStreamActorBinding,
  type DefaultZlinkStreamActor,
  type ZlinkStreamActors
} from './ZlinkStreamActors';
import {
  ADMISSION_POSITION,
  ADMISSION_QUEUE_REQUIRED,
  ADMISSION_RETRY_AFTER,
  ADMISSION_TICKET
} from './Protocol/ZlinkStreamAdmissionQueue';

/**
 * Spec stream-connector 32 §9: the one mapping from the error that ended a
 * connection to its close reason. A frame or header the connector cannot
 * decode is a protocol violation. Transport read and write failures are
 * transport errors.
 */
export function closeReasonFor(error: ZlinkStreamError): ZlinkStreamCloseReason {
  return error.code === ZlinkStreamErrorCode.FrameDecodeFailed
    ? 'ProtocolError'
    : 'TransportError';
}

/** A receive failure that ends the connection; {@link closeReasonFor} names its reason. */
export class ZlinkStreamConnectionEnd extends Error {
  constructor(readonly error: ZlinkStreamError) {
    super(error.message);
  }
}

/** Counts of unreliable packets dropped without ending the connection (spec 32 §5.6). */
export interface ZlinkStreamUnreliableDrops {
  admissionPush: number;
  unknownActorSlot: number;
  actorGenerationUnavailable: number;
  bindingGenerationMismatch: number;
}

export interface ZlinkStreamReceiveResult {
  readonly available: boolean;
  readonly inbound: boolean;
}

export class ZlinkStreamReceiveDispatcher {
  readonly unreliableDrops: ZlinkStreamUnreliableDrops = {
    admissionPush: 0,
    unknownActorSlot: 0,
    actorGenerationUnavailable: 0,
    bindingGenerationMismatch: 0
  };

  constructor(
    private readonly protocol: ZlinkStreamFrameProtocol,
    private readonly pendingRequests: ZlinkStreamPendingRequests,
    private readonly receivedMessages: ZlinkStreamReceivedMessages,
    private readonly frameSender: ZlinkStreamFrameSender,
    private readonly events: ZlinkStreamConnectorEvents,
    private readonly actors: ZlinkStreamActors,
    private readonly serverClosing?: (reason: ZlinkStreamCloseReason) => Promise<void>
  ) {}

  /**
   * @param isCurrent Tells whether the connection this batch was read from is
   *   still the connector's connection. It is asked again at the head of every
   *   frame, not only after the read: `dispatch` awaits application code —
   *   registered handlers in `Immediate`, the error handler on a failed frame —
   *   and a disconnect and reconnect can complete inside that await. Without
   *   the recheck the rest of a dead connection's batch lands on the new
   *   connection's state, and the §10 arrival counts, which start at 0 when a
   *   connection is established, take the stale frames on top.
   */
  async readAndDispatch(
    connection: ZlinkStreamConnection | undefined,
    signal?: AbortSignal,
    isCurrent?: () => boolean
  ): Promise<ZlinkStreamReceiveResult> {
    if (connection?.read === undefined) {
      return { available: false, inbound: false };
    }
    let frameBytes: Uint8Array | undefined;
    try {
      frameBytes = await connection.read(signal);
    } catch (cause) {
      if (signal?.aborted === true) throw cause;
      // A transport may report a message it could not decode as a frame; any
      // other read failure is the transport's.
      throw new ZlinkStreamConnectionEnd(
        toStreamError(cause, ZlinkStreamErrorCode.Disconnected, 'Transport read failed.')
      );
    }
    if (isCurrent !== undefined && !isCurrent()) {
      return { available: false, inbound: false };
    }
    if (frameBytes === undefined) {
      return { available: false, inbound: false };
    }
    let frames: ReturnType<ZlinkStreamFrameProtocol['decodeFrames']>;
    try {
      frames = this.protocol.decodeFrames(frameBytes);
    } catch (cause) {
      throw new ZlinkStreamConnectionEnd(
        toStreamError(cause, ZlinkStreamErrorCode.FrameDecodeFailed, 'Frame decode failed.')
      );
    }
    for (const frame of frames) {
      if (isCurrent !== undefined && !isCurrent()) {
        break;
      }
      try {
        await this.dispatch(connection, frame.header, frame.payload, signal);
      } catch (cause) {
        if (cause instanceof ZlinkStreamConnectionEnd) throw cause;
        const error = toStreamError(
          cause,
          ZlinkStreamErrorCode.FrameDecodeFailed,
          'Frame dispatch failed.'
        );
        if (error.code === ZlinkStreamErrorCode.FrameDecodeFailed) {
          throw new ZlinkStreamConnectionEnd(error);
        }
        this.events.publishError(error, signal);
      }
    }
    return { available: true, inbound: true };
  }

  private async dispatch(
    connection: ZlinkStreamConnection,
    header: ZlinkStreamHeader,
    payload: Uint8Array,
    signal: AbortSignal | undefined
  ): Promise<void> {
    if (header.kind === ZlinkStreamMessageKind.Control) {
      await this.dispatchControl(connection, header, payload, signal);
      return;
    }
    if (header.kind === ZlinkStreamMessageKind.Unreliable) {
      // An Unreliable (kind 6) packet goes to the Send handlers; its channel and generation come
      // from the header, where UDP carries them in the Core prefix (spec 32 §5.1, §5.6).
      this.dispatchUnreliable(header, payload, signal);
      return;
    }
    if (
      header.kind === ZlinkStreamMessageKind.Send &&
      (header.name === ADMISSION_POSITION || header.name === ADMISSION_TICKET)
    ) {
      this.pendingRequests.receiveQueuePush(header.name, header.codec, () =>
        this.protocol.decodePayload(header, payload)
      );
      return;
    }
    const actor =
      header.actorSlot === undefined ? undefined : this.actors.resolve(header.actorSlot);
    if (header.kind === ZlinkStreamMessageKind.Response && header.requestSeq !== undefined) {
      if (
        this.pendingRequests.resolveEnqueue(header.requestSeq, header.codec, () =>
          this.protocol.decodePayload(header, payload)
        )
      )
        return;
      try {
        this.pendingRequests.resolve(
          header.requestSeq,
          () => ({
            codec: header.codec,
            payload: this.protocol.decodePayload(header, payload)
          }),
          header.metadata
        );
      } catch (cause) {
        if (cause instanceof ZlinkStreamConnectionEnd) throw cause;
        const decodeError = toStreamError(
          cause,
          ZlinkStreamErrorCode.DecompressionFailed,
          'Decompression failed.'
        );
        if (!this.pendingRequests.reject(header.requestSeq, decodeError)) {
          this.events.publishError(decodeError, signal);
        }
      }
      return;
    }
    if (header.kind === ZlinkStreamMessageKind.Error) {
      const receivedAt = performance.now();
      let error: ZlinkStreamError;
      let retryAfter: string | undefined;
      let queueRequired: string | undefined;
      try {
        const remote = decodeRemoteError(this.protocol.decodePayload(header, payload));
        error = remote;
        if (remote.cause.code === 'unavailable') {
          retryAfter = header.metadata.get(ADMISSION_RETRY_AFTER);
          queueRequired = header.metadata.get(ADMISSION_QUEUE_REQUIRED);
        }
      } catch (cause) {
        if (cause instanceof ZlinkStreamConnectionEnd) throw cause;
        error = toStreamError(
          cause,
          ZlinkStreamErrorCode.FrameDecodeFailed,
          'Remote error payload is invalid.'
        );
      }
      if (
        header.requestSeq === undefined ||
        !this.pendingRequests.reject(
          header.requestSeq,
          error,
          retryAfter,
          receivedAt,
          queueRequired
        )
      ) {
        this.events.publishError(error, signal);
      }
      return;
    }
    if (header.kind === ZlinkStreamMessageKind.Send) {
      this.receivedMessages.enqueue(
        {
          name: header.name,
          metadata: header.metadata,
          payload: { codec: header.codec, payload: this.protocol.decodePayload(header, payload) },
          actorId: actor?.actorId,
          [zlinkStreamActorBinding]: actor
        } as import('../Contracts').ZlinkStreamMessage<
          import('../Contracts').ZlinkStreamEncodedPayload
        >,
        signal
      );
    }
  }

  private dispatchUnreliable(
    header: ZlinkStreamHeader,
    payload: Uint8Array,
    signal: AbortSignal | undefined
  ): void {
    if (header.name === ADMISSION_POSITION || header.name === ADMISSION_TICKET) {
      this.unreliableDrops.admissionPush += 1;
      return;
    }
    // Only for equality with the slot's current generation, never by magnitude; a mismatch, a
    // slot without a generation yet and an unknown slot are dropped, the connection stays.
    let actor: DefaultZlinkStreamActor | undefined;
    let generation = 0;
    if (header.actorSlot !== undefined) {
      actor = this.actors.findSlot(header.actorSlot);
      if (actor === undefined) {
        this.unreliableDrops.unknownActorSlot += 1;
        return;
      }
      if (actor.bindingGeneration === undefined) {
        this.unreliableDrops.actorGenerationUnavailable += 1;
        return;
      }
      generation = actor.bindingGeneration;
    }
    if (header.bindingGeneration !== generation) {
      this.unreliableDrops.bindingGenerationMismatch += 1;
      return;
    }
    this.receivedMessages.enqueue(
      {
        name: header.name,
        metadata: header.metadata,
        payload: { codec: header.codec, payload: this.protocol.decodePayload(header, payload) },
        actorId: actor?.actorId,
        unreliableChannel: header.channel,
        [zlinkStreamActorBinding]: actor
      } as import('../Contracts').ZlinkStreamMessage<
        import('../Contracts').ZlinkStreamEncodedPayload
      >,
      signal
    );
  }

  private async dispatchControl(
    connection: ZlinkStreamConnection,
    header: ZlinkStreamHeader,
    payload: Uint8Array,
    signal?: AbortSignal
  ): Promise<void> {
    if (this.actors.processControl(header.name, payload, signal)) {
      return;
    }
    if (header.name === ZLINK_SESSION_CLOSING) {
      const closing = decodeSessionClosing(payload);
      await this.serverClosing?.(closing.closeReason);
      return;
    }
    if (header.name === ZLINK_STREAM_HEARTBEAT_PING) {
      // The pong answers on the connection the ping was read from. A failed
      // write ends that connection through the write queue (§9); a connection
      // that has already ended writes nothing.
      await this.frameSender.sendControl(connection, ZLINK_STREAM_HEARTBEAT_PONG);
      return;
    }
    if (header.name === ZLINK_STREAM_HEARTBEAT_PONG) {
      return;
    }
    if (header.name.startsWith('$zlink.')) {
      return;
    }
    if (header.name !== ZLINK_STREAM_HEARTBEAT_PONG) {
      throw connectorError(ZlinkStreamErrorCode.FrameDecodeFailed, 'Unknown control packet.');
    }
  }
}

function decodeRemoteError(decodedPayload: Uint8Array): {
  readonly code: ZlinkStreamErrorCode;
  readonly message: string;
  readonly cause: { readonly code: string; readonly message: string };
} {
  let decoded: unknown;
  try {
    decoded = JSON.parse(utf8Decode(decodedPayload));
  } catch (cause) {
    throw connectorError(
      ZlinkStreamErrorCode.FrameDecodeFailed,
      'Remote error payload must be a JSON object.',
      cause
    );
  }
  if (
    decoded === null ||
    typeof decoded !== 'object' ||
    Array.isArray(decoded) ||
    typeof (decoded as { code?: unknown }).code !== 'string' ||
    typeof (decoded as { message?: unknown }).message !== 'string'
  ) {
    throw connectorError(
      ZlinkStreamErrorCode.FrameDecodeFailed,
      'Remote error payload must contain string code and message fields.'
    );
  }
  const remote = decoded as { readonly code: string; readonly message: string };
  return { code: ZlinkStreamErrorCode.RemoteError, message: remote.message, cause: remote };
}
