import type {
  ZLinkBoundSessionSendCall,
  ZLinkSessionReplyCall,
  ZLinkSessionSendCall
} from '../../contracts';
import type { Message } from '../../contracts/Common/Message';
import { ZLinkFrameworkInternalErrorKind } from '../framework-errors-internal';
import type { SessionConnectTokens } from './connect-token-verification';
import type { ZLinkStreamFrameMessageFactory } from './stream-frame-factory';
import type { ZLinkManagedStream } from './managed-stream';
import { type ZLinkSubmitResult, requireOneWayCompletion } from '../messaging/submission-result';

import {
  ensureSingleSubmit,
  resolvePacketName,
  type ZLinkStreamFrameHeader,
  ZLinkStreamMessageKind,
  type ZLinkStreamReplyMessageKind
} from './protocol';

export interface ZLinkBoundSessionSendRuntime {
  sendBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal,
    unreliableChannel?: number
  ): Promise<ZLinkSubmitResult>;
}

export interface ZLinkSessionCallContext {
  readonly stream: {
    writeRaw(payload: Message): boolean;
    submitRaw(payload: Message): Promise<ZLinkSubmitResult>;
    submitUnreliableFrame: ZLinkManagedStream['submitUnreliableFrame'];
  };
  readonly tokenLifecycle: Pick<SessionConnectTokens, 'dropUnreliable'>;
  readonly dispatchHeader: ZLinkStreamFrameHeader | undefined;
  createJsonSendFrame: ZLinkStreamFrameMessageFactory['createJsonSendFrame'];
  createJsonFrameMessage(
    kind: ZLinkStreamMessageKind,
    packetName: string,
    metadata: ReadonlyMap<string, string>,
    compressed: boolean,
    requestSeq: bigint | undefined,
    payload: unknown,
    correlationId?: string
  ): Message;
  submitReply(
    requestHeader: ZLinkStreamFrameHeader,
    kind: ZLinkStreamReplyMessageKind,
    metadata: ReadonlyMap<string, string>,
    compressed: boolean,
    payload: unknown
  ): Promise<ZLinkSubmitResult>;
  claimReply(requestHeader: ZLinkStreamFrameHeader): void;
  /**
   * Spec 26 §2.2: the STREAM surface records session-connected sends and the
   * request's terminal reply. The runtime wires this observer so successful
   * writes produce exactly one `sent`/`replied` record.
   */
  traceFrameWritten?(
    kind: ZLinkStreamMessageKind,
    packetName: string,
    correlationId: string | undefined
  ): void;
}

export function requireUnreliableChannel(channel: number): number {
  if (!Number.isInteger(channel) || channel < 0 || channel > 255) {
    throw new RangeError('STREAM unreliable channel must be an integer from 0 to 255.');
  }
  return channel;
}

export class DefaultZLinkBoundSessionSendCall implements ZLinkBoundSessionSendCall {
  private selectedPacketName: string | undefined;
  private unreliableChannel?: number;
  private readonly selectedMetadata = new Map<string, string>();
  private executed = false;

  constructor(
    private readonly runtime: ZLinkBoundSessionSendRuntime,
    private readonly actorId: string,
    private readonly message: unknown
  ) {}

  metadata(key: string, value: string): this {
    this.selectedMetadata.set(key, value);
    return this;
  }

  unreliable(channel: number): this {
    this.unreliableChannel = requireUnreliableChannel(channel);
    return this;
  }

  packetName(packetName: string): this {
    this.selectedPacketName = packetName;
    return this;
  }

  async submit(): Promise<void> {
    ensureSingleSubmit(this.executed);
    const packetName = resolvePacketName(this.message, this.selectedPacketName);
    this.executed = true;
    const result = await this.runtime.sendBoundSession(
      this.actorId,
      this.message,
      packetName,
      this.selectedMetadata,
      undefined,
      this.unreliableChannel
    );
    requireOneWayCompletion(
      result,
      'Bound session send',
      ZLinkFrameworkInternalErrorKind.ActorSessionNotBound
    );
  }
}

export class DefaultZLinkSessionSendCall implements ZLinkSessionSendCall {
  private selectedPacketName: string | undefined;
  private unreliableChannel?: number;
  private readonly selectedMetadata = new Map<string, string>();
  private compressionEnabled = false;
  private executed = false;

  constructor(
    private readonly context: ZLinkSessionCallContext,
    private readonly message: unknown
  ) {}

  metadata(key: string, value: string): this {
    this.selectedMetadata.set(key, value);
    return this;
  }

  unreliable(channel: number): this {
    this.unreliableChannel = requireUnreliableChannel(channel);
    return this;
  }

  packetName(packetName: string): this {
    this.selectedPacketName = packetName;
    return this;
  }

  compress(enabled = true): this {
    this.compressionEnabled = enabled;
    return this;
  }

  async submit(): Promise<void> {
    ensureSingleSubmit(this.executed);
    const packetName = resolvePacketName(this.message, this.selectedPacketName);
    if (this.unreliableChannel !== undefined && this.compressionEnabled) {
      throw new TypeError('A session send cannot combine unreliable delivery with compression.');
    }
    this.executed = true;
    let result: ZLinkSubmitResult;
    if (this.unreliableChannel !== undefined) {
      const frame = this.context.createJsonSendFrame(
        packetName,
        this.selectedMetadata,
        this.message
      );
      if (this.context.tokenLifecycle.dropUnreliable()) return;
      result = await this.context.stream.submitUnreliableFrame(frame, this.unreliableChannel);
    } else {
      const message = this.context.createJsonFrameMessage(
        ZLinkStreamMessageKind.Send,
        packetName,
        this.selectedMetadata,
        this.compressionEnabled,
        undefined,
        this.message
      );
      try {
        result = await this.context.stream.submitRaw(message);
      } finally {
        message.close();
      }
    }
    requireOneWayCompletion(result, 'STREAM session send');
    this.context.traceFrameWritten?.(ZLinkStreamMessageKind.Send, packetName, undefined);
  }
}

export class DefaultZLinkSessionReplyCall implements ZLinkSessionReplyCall {
  private compressionEnabled = false;
  private executed = false;

  constructor(
    private readonly context: ZLinkSessionCallContext,
    private readonly message: unknown
  ) {}

  compress(enabled = true): this {
    this.compressionEnabled = enabled;
    return this;
  }

  async submit(): Promise<void> {
    ensureSingleSubmit(this.executed);
    this.executed = true;
    const requestHeader = this.context.dispatchHeader;
    if (requestHeader?.requestSeq === undefined) {
      throw new Error('Reply is only available while handling a request packet.');
    }
    this.context.claimReply(requestHeader);
    const result = await this.context.submitReply(
      requestHeader,
      ZLinkStreamMessageKind.Response,
      new Map<string, string>(),
      this.compressionEnabled,
      this.message
    );
    requireOneWayCompletion(result, 'STREAM session reply');
    this.context.traceFrameWritten?.(
      ZLinkStreamMessageKind.Response,
      requestHeader.name,
      requestHeader.correlationId
    );
  }
}
