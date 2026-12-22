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
  private decodeFailed = false;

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

  succeed = (raw: unknown): TReply => {
    const parts = raw as readonly Message[];
    if (!this.finish()) {
      closeMessages(parts);
      return undefined as TReply;
    }
    try {
      const value = decodeChannelReply<TReply>(parts, this.codecs, this.replyType, undefined, true);
      this.trace('succeeded');
      return value;
    } catch (error) {
      this.decodeFailed = true;
      if (!isRemoteChannelErrorReply(error)) this.trace(requestTerminalResult(error, this.signal));
      throw error;
    } finally {
      closeMessages(parts);
    }
  };

  fail = (error: unknown, translateFailure = true): TReply => {
    if (!this.finish()) {
      // RequestRuntime reports the decode failure of `succeed` back here on its way to the caller.
      if (this.decodeFailed) throw error;
      return undefined as TReply;
    }
    const mapped = translateFailure
      ? mapClientServerRequestError(this.channelName, error, this.signal)
      : error;
    if (!isRemoteChannelErrorReply(mapped)) this.trace(requestTerminalResult(mapped, this.signal));
    throw mapped;
  };

  cancel = (): void => {
    if (this.finish()) this.trace('cancelled');
  };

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

function mapClientServerRequestError(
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
