import {
  ZLinkRuntimeDispatchErrorAction as ZLinkDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason as ZLinkDispatchErrorReason,
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome,
  type ZLinkDispatchFailure
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import {
  DEFAULT_ZLINK_DIAGNOSTICS,
  ZLinkMessageFlowTracer,
  type ZLinkDiagnosticsContext
} from '../diagnostics/message-flow';

import { dispatchErrorDetails } from '../diagnostics/dispatch-error-details';
import { isEncoderPayloadFailure, type ZLinkOutboundCall } from '../diagnostics/encode-failure';
import { runWithOutboundFlow } from '../diagnostics/flow-context';
import { METRIC_NAMES, type ZLinkRuntimeMetrics } from '../diagnostics/runtime-metrics';
import { tryResolveFrameworkPacketName } from '../messaging/packet-name';

export type { ZLinkDispatchErrorSink } from '../diagnostics/dispatch-error-port';

type ZLinkRuntimeDispatchFailure = ZLinkDispatchFailure & {
  readonly error?: unknown;
  readonly severity?: 'warning';
  readonly streamSessionId?: string;
};

/** Where an outbound message was going when its payload could not be encoded. */
export type ZLinkEncodeFailureTarget = Omit<
  ZLinkRuntimeDispatchFailure,
  'reason' | 'action' | 'packetName' | 'error' | 'severity'
>;

export class ZLinkDispatchErrorReporter {
  private reportedEvents = 0;
  /**
   * Success-path tracer companion: every surface already receives a reporter, so
   * exposing the flow tracer here wires all dispatch sites without threading a new
   * parameter. Shares the diagnostics context and host submission lease.
   */
  readonly flow: ZLinkMessageFlowTracer;

  constructor(
    ctx?: ZLinkDiagnosticsContext,
    readonly metrics?: ZLinkRuntimeMetrics
  ) {
    const flowCtx: ZLinkDiagnosticsContext = ctx ?? {
      diagnostics: DEFAULT_ZLINK_DIAGNOSTICS,
      liveMode: { mode: 'errors' },
      sourceMeshGeneration: 0n
    };
    this.flow = new ZLinkMessageFlowTracer(flowCtx);
  }

  report(event: ZLinkRuntimeDispatchFailure): void {
    const normalized = normalizeDispatchFailure(event);
    const dropReason = channelDropReason(normalized);
    if (dropReason !== undefined) {
      this.metrics?.count(METRIC_NAMES.MeshNodeMessagesDropped, 1, {
        surface: normalized.surface,
        message_kind: normalized.messageKind,
        reason: dropReason
      });
    }
    const tracePoint = this.flow.begin(ZLinkMessageFlowOutcome.Error);
    if (tracePoint === undefined) return;
    const errorInfo = dispatchErrorDetails(normalized.error);
    this.reportedEvents += 1;
    tracePoint.trace({
      outcome: ZLinkMessageFlowOutcome.Error,
      surface: normalized.surface,
      messageKind: normalized.messageKind,
      packetName: normalized.packetName,
      channelName: normalized.channelName,
      channelRouteKind: normalized.channelRouteKind,
      meshName: normalized.meshName,
      topic: normalized.topic,
      correlationId: normalized.correlationId,
      flowId: normalized.flowId,
      flowOrigin: normalized.flowOrigin,
      sourceRid: normalized.sourceRid,
      targetRid: normalized.targetRid,
      serverRid: normalized.serverRid,
      spotId: normalized.spotId,
      instanceSpotType: normalized.instanceSpotType,
      activationState: normalized.activationState,
      actorId: normalized.actorId,
      streamSessionId: normalized.streamSessionId,
      commandId: normalized.commandId,
      errorReason: normalized.reason,
      errorAction: normalized.action,
      errorType: errorInfo.errorType,
      errorMessage:
        normalized.reason === ZLinkDispatchErrorReason.PayloadEncodeFailed
          ? (errorInfo.errorCauseMessage ?? errorInfo.errorMessage)
          : errorInfo.errorMessage,
      errorCauseType: errorInfo.errorCauseType,
      errorCauseMessage: errorInfo.errorCauseMessage,
      severity: normalized.severity
    });
  }

  /**
   * Records an outbound message whose payload could not be encoded (spec
   * 03-message-flow-tracing §3.1). Call it where the encoder's error is caught;
   * any other error is left to its own record. `call` keeps the layers around the
   * encoder from recording the same failure again.
   */
  reportEncodeFailure(
    error: unknown,
    message: unknown,
    packetName: string | undefined,
    target: ZLinkEncodeFailureTarget,
    call?: ZLinkOutboundCall
  ): void {
    if (!isEncoderPayloadFailure(error)) return;
    if (call !== undefined) call.payloadEncodeFailed = true;
    if (!this.captureEnabled()) return;
    runWithOutboundFlow(this.flow.flowCreationEnabled(), () =>
      this.report({
        ...target,
        packetName: tryResolveFrameworkPacketName(message, packetName),
        reason: ZLinkDispatchErrorReason.PayloadEncodeFailed,
        action: ZLinkDispatchErrorAction.FailCaller,
        error
      })
    );
  }

  captureEnabled(): boolean {
    return this.flow.enabled(ZLinkMessageFlowOutcome.Error);
  }

  get reportedCount(): number {
    return this.reportedEvents;
  }

  get providerFailureCount(): number {
    return this.flow.providerFailureCount;
  }
}

function normalizeDispatchFailure(event: ZLinkRuntimeDispatchFailure): ZLinkRuntimeDispatchFailure {
  if (event.messageKind !== 'publish') return event;
  return {
    ...event,
    surface: ZLinkDispatchErrorSurface.ClassicFanout,
    messageKind: ZLinkDispatchMessageKind.Send,
    channelRouteKind: undefined
  };
}

function channelDropReason(event: ZLinkRuntimeDispatchFailure): string | undefined {
  if (
    event.action !== ZLinkDispatchErrorAction.Drop ||
    (event.surface !== ZLinkDispatchErrorSurface.Channel &&
      event.surface !== ZLinkDispatchErrorSurface.RouteMeshChannel)
  )
    return undefined;
  switch (event.reason) {
    case ZLinkDispatchErrorReason.HandlerMissing:
      return 'no_handler';
    case ZLinkDispatchErrorReason.PayloadDecodeFailed:
    case ZLinkDispatchErrorReason.InvalidFrame:
      return 'decode_error';
    default:
      return undefined;
  }
}
