import type { Type } from '../../contracts/Common/CoreTypes';
import type { Message } from '../../contracts/Common/Message';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome,
  type ZLinkRuntimeMessageFlowResult
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import { RequestResult, isZLinkBackendResultError } from '../backend/runtime-values';
import { translateBindingResultError } from '../backend/node/node-backend-adapter-support';
import { requestResultToPublicErrorKind } from '../framework-errors-internal';
import {
  isMessageSizeExceededSubmitFailure,
  submitToRequestResult
} from '../messaging/submission-result';
import { runWithFlow, type ZLinkFlowContextValue } from '../diagnostics/flow-context';
import {
  closeMessages,
  decodeChannelReply,
  type ZLinkChannelEnvelopeCodecRegistry
} from './channel-envelope';
import type { ZLinkChannelDispatchServices } from './channel-dispatch-services';

/** Owns the caller-visible terminal of one ClientServer request. */
export class ChannelRequestTerminal<TReply> {
  private settled = false;

  constructor(
    private readonly channelName: string,
    private readonly packetName: string | undefined,
    private readonly correlationId: string | undefined,
    private readonly codecs: ZLinkChannelEnvelopeCodecRegistry,
    private readonly replyType: Type<unknown> | undefined,
    private readonly signal: AbortSignal | undefined,
    private readonly dispatchServices: ZLinkChannelDispatchServices,
    private readonly ambientFlow: ZLinkFlowContextValue | undefined,
    private readonly counter?: { count: number }
  ) {
    if (counter !== undefined) counter.count += 1;
  }

  /** Decodes and always closes the reply; a reply later than the terminal is only closed. */
  decode(parts: readonly Message[]): TReply {
    try {
      if (this.settled) return undefined as TReply;
      return decodeChannelReply<TReply>(parts, this.codecs, this.replyType, undefined, true);
    } finally {
      closeMessages(parts);
    }
  }

  succeed(value: TReply): TReply {
    if (this.finish()) this.trace('succeeded');
    return value;
  }

  /** Settles the request with `error`; the caller still has to be given the error. */
  end(error: unknown): void {
    if (this.finish() && !isRemoteChannelErrorReply(error))
      this.trace(requestTerminalResult(error, this.signal));
  }

  /** Always throws `error`: the caller must receive it even if the request already ended. */
  fail(error: unknown): never {
    this.end(error);
    throw error;
  }

  /** The terminal of a request that has no registered operation: decodes and settles at once. */
  receive(parts: readonly Message[]): TReply {
    let value: TReply;
    try {
      value = this.decode(parts);
    } catch (error) {
      return this.fail(error);
    }
    return this.succeed(value);
  }

  cancel(): void {
    if (this.finish()) this.trace('cancelled');
  }

  private finish(): boolean {
    if (this.settled) return false;
    this.settled = true;
    if (this.counter !== undefined) this.counter.count -= 1;
    return true;
  }

  private trace(result: ZLinkRuntimeMessageFlowResult): void {
    if (this.ambientFlow !== undefined) runWithFlow(this.ambientFlow, () => this.emit(result));
    else this.emit(result);
  }

  private emit(result: ZLinkRuntimeMessageFlowResult): void {
    this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.ReplyReceived, result)?.trace({
      surface: ZLinkDispatchErrorSurface.Channel,
      messageKind: ZLinkDispatchMessageKind.Request,
      channelName: this.channelName,
      channelRouteKind: 'client_server',
      serverRid: undefined,
      packetName: this.packetName,
      correlationId: this.correlationId,
      result
    });
  }
}

export function requestTerminalResult(
  error: unknown,
  signal: AbortSignal | undefined
): ZLinkRuntimeMessageFlowResult {
  if (signal?.aborted === true) return 'cancelled';
  if (
    error instanceof ZLinkFrameworkException &&
    error.kind === ZLinkFrameworkErrorKind.ShuttingDown
  )
    return 'shutdown';
  return 'failed';
}

export function isRemoteChannelErrorReply(error: unknown): boolean {
  return (
    error instanceof ZLinkFrameworkException &&
    'origin' in error &&
    (error as { readonly origin?: unknown }).origin !== undefined
  );
}

export function mapClientServerRequestError(
  channelName: string,
  error: unknown,
  signal: AbortSignal | undefined
): unknown {
  const translated = translateBindingResultError(error);
  if (signal?.aborted !== true && isZLinkBackendResultError(translated)) {
    const terminal =
      translated.operation === 'request'
        ? translated.result
        : isMessageSizeExceededSubmitFailure(translated.result, translated.nativeErrno)
          ? RequestResult.Rejected
          : submitToRequestResult(translated.result, translated.phase);
    const publicKind =
      terminal === RequestResult.NotFound
        ? ZLinkFrameworkErrorKind.Unavailable
        : requestResultToPublicErrorKind(terminal);
    // Spec 03-client-server-channel.ko.md:505,563: a request to the
    // disconnected Server finishes as Unavailable, without affecting other Servers.
    return new ZLinkFrameworkException(
      publicKind,
      `Channel '${channelName}' request failed with result ${translated.result}.`,
      translated
    );
  }
  return translated;
}
